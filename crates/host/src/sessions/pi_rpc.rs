//! Persistent interactive Pi RPC session runner (`pi --mode rpc --no-session`).

use super::driver::{
    DriverSessionHandle, InitOutcome, InteractiveSpawnEnv, SessionEvent, ThoughtBurstTracker,
};
use super::skills::SessionSkillLaunch;
use crate::driver_io;
use cant_protocol::daemon::{PermissionOption, PermissionRequest};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Instant;
use tempfile::TempDir;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct PiLaunchConfig {
    pub program: OsString,
    pub prefix_args: Vec<OsString>,
}

impl Default for PiLaunchConfig {
    fn default() -> Self {
        Self {
            program: std::env::var_os("CANT_PI_BIN").unwrap_or_else(|| "pi".into()),
            prefix_args: Vec::new(),
        }
    }
}

fn stage_session_skills(
    cmd: &mut Command,
    skills: &SessionSkillLaunch,
) -> std::io::Result<Option<TempDir>> {
    if !skills.suppress_pi_discovery && skills.pi_skills.is_empty() {
        return Ok(None);
    }
    if skills.suppress_pi_discovery {
        cmd.arg("--no-skills");
    }

    let mut staged_root: Option<TempDir> = None;
    if !skills.pi_skills.is_empty() {
        let root = tempfile::Builder::new()
            .prefix("cant-pi-skills-")
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let path = root
            .path()
            .to_str()
            .ok_or_else(|| std::io::Error::other("pi skill directory must be UTF-8"))?;
        for skill in skills
            .pi_skills
            .iter()
            .take(super::skills::MAX_PI_STAGED_SKILLS)
        {
            let dir = root.path().join(&skill.name);
            fs::create_dir(&dir)?;
            fs::write(dir.join("SKILL.md"), &skill.markdown)?;
        }
        cmd.arg("--skill").arg(path);
        staged_root = Some(root);
    }

    if skills.suppress_pi_discovery {
        let remaining = super::skills::MAX_PI_STAGED_SKILLS.saturating_sub(skills.pi_skills.len());
        for pkg_dir in skills.pi_package_dirs.iter().take(remaining) {
            cmd.arg("--skill").arg(pkg_dir);
        }
    }
    Ok(staged_root)
}

pub struct PiRpcProcess {
    pub(super) child: crate::pool::runtime::GroupChild,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr_task: Option<tokio::task::JoinHandle<String>>,
    frame: Vec<u8>,
    next_req_id: u64,
    session_file: Option<std::path::PathBuf>,
    resumed_existing_file: bool,
    // Pi reads skill bodies on demand and re-scans the directory on reload.
    _skill_dir: Option<TempDir>,
}

impl Drop for PiRpcProcess {
    fn drop(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
    }
}

impl PiRpcProcess {
    pub fn spawn(
        launch: &PiLaunchConfig,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
    ) -> Result<Self, String> {
        let abs_cwd =
            std::path::absolute(cwd).map_err(|e| format!("resolving pi working directory: {e}"))?;
        let cwd_str = abs_cwd
            .to_str()
            .ok_or_else(|| "pi working directory must be UTF-8".to_string())?;

        let session_file = match &env.resume_handle {
            Some(DriverSessionHandle::Pi { session_file }) => Some(session_file.clone()),
            _ => env.pi_session_file.clone(),
        };
        let resumed_existing_file = session_file
            .as_ref()
            .is_some_and(|p| p.exists() && std::fs::metadata(p).is_ok_and(|m| m.len() > 0));

        if env.strict_native
            && (!resumed_existing_file
                || env.pi_session_file != session_file
                || !matches!(env.resume_handle, Some(DriverSessionHandle::Pi { .. }))
                || !session_file
                    .as_ref()
                    .is_some_and(|p| p.symlink_metadata().is_ok_and(|m| m.is_file())))
        {
            return Err("Missing or invalid managed Pi fork; refused fresh start".into());
        }
        let mut cmd = Command::new(&launch.program);
        cmd.args(&launch.prefix_args).args(["--mode", "rpc"]);
        if let Some(ref sf) = session_file {
            if let Some(parent) = sf.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            cmd.arg("--session").arg(sf);
        } else {
            cmd.arg("--no-session");
        }
        cmd.current_dir(cwd_str)
            .envs(&env.slot_env)
            .env("CANT_WORKER", "1")
            .env("CANT_WORKER_SESSION_ID", &env.session_id)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(ref ch) = env.room_channel {
            cmd.env("CANT_ROOM_CHANNEL", ch)
                .env("CANT_WORKER_TURNS", "managed");
        }
        if let Some(m) = env
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.args(["--model", m]);
        }
        if let Some(sp) = env
            .system_prompt
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            cmd.args(["--append-system-prompt", sp]);
        }
        let skill_dir = stage_session_skills(&mut cmd, &env.session_skills)
            .map_err(|e| format!("staging pi session skills: {e}"))?;
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd.spawn().map_err(|e| {
            format!(
                "starting interactive pi RPC ({:?}): {e}",
                cmd.as_std().get_program()
            )
        })?;

        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let stderr_task = driver_io::capture_stderr(&mut child);

        Ok(Self {
            child: child.into(),
            stdin: Some(stdin),
            stdout,
            stderr_task: Some(stderr_task),
            frame: Vec::new(),
            next_req_id: 1,
            session_file,
            resumed_existing_file,
            _skill_dir: skill_dir,
        })
    }

    async fn send(&mut self, msg: Value) -> Result<(), String> {
        let stdin = self.stdin.as_mut().ok_or("Driver input closed")?;
        driver_io::write(stdin, &msg, "pi RPC message").await?;
        stdin
            .flush()
            .await
            .map_err(|e| format!("flushing pi RPC message: {e}"))
    }

    /// Strict LF-only JSONL record reader (never splits on U+2028/U+2029 inside strings).
    async fn read_raw_record(&mut self) -> Result<Value, String> {
        loop {
            driver_io::read_frame(&mut self.stdout, &mut self.frame, "pi RPC").await?;
            let slice = self
                .frame
                .strip_suffix(b"\r\n")
                .or_else(|| self.frame.strip_suffix(b"\n"))
                .unwrap_or(&self.frame);
            if slice.is_empty() {
                self.frame.clear();
                continue;
            }
            let msg: Value = serde_json::from_slice(slice)
                .map_err(|e| format!("invalid pi RPC JSON record: {e}"))?;
            self.frame.clear();
            return Ok(msg);
        }
    }

    pub async fn initialize(
        &mut self,
        env: &InteractiveSpawnEnv,
        stop: &CancellationToken,
    ) -> Result<InitOutcome, String> {
        let req_id = format!("init-{}", self.next_req_id);
        self.next_req_id += 1;
        self.send(json!({"id": req_id, "type": "get_state"}))
            .await?;
        loop {
            let msg = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err("session stopped".into()),
                res = self.read_raw_record() => res?,
            };
            if msg["type"] == "response" && msg["id"].as_str() == Some(req_id.as_str()) {
                if msg["success"] == false {
                    let err = msg["error"].as_str().unwrap_or("pi RPC get_state failed");
                    return Err(format!("pi RPC initialize: {err}"));
                }
                let reported_file = msg["data"]["sessionFile"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(std::path::PathBuf::from);
                if env.strict_native
                    && (reported_file != self.session_file
                        || msg["data"]["messageCount"].as_u64().unwrap_or(0) == 0)
                {
                    return Err("Pi did not confirm the managed fork and its history".into());
                }
                let reported_file = reported_file.or_else(|| self.session_file.clone());
                let driver_handle =
                    reported_file.map(|session_file| DriverSessionHandle::Pi { session_file });
                return Ok(InitOutcome {
                    driver_handle,
                    resumed_natively: self.resumed_existing_file,
                    ..Default::default()
                });
            }
        }
    }

    async fn send_extension_ui_reply(
        &mut self,
        rpc_id: Value,
        option_id: Option<&str>,
    ) -> Result<(), String> {
        let req_id = rpc_id["id"].as_str().unwrap_or_default();
        let method = rpc_id["method"].as_str().unwrap_or("confirm");
        let reply = match (method, option_id) {
            ("confirm", Some("allow")) => {
                json!({"type": "extension_ui_response", "id": req_id, "confirmed": true})
            }
            ("confirm", Some("deny")) => {
                json!({"type": "extension_ui_response", "id": req_id, "confirmed": false})
            }
            ("select", Some(val)) if !val.is_empty() && val != "__cancel__" => {
                json!({"type": "extension_ui_response", "id": req_id, "value": val})
            }
            _ => json!({"type": "extension_ui_response", "id": req_id, "cancelled": true}),
        };
        self.send(reply).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_turn<F>(
        &mut self,
        session_id: &str,
        handle: Option<&str>,
        turn_seq: u64,
        prompt: &str,
        perm_reply_rx: &mut mpsc::UnboundedReceiver<(Value, Option<String>)>,
        cancel_rx: &mut mpsc::UnboundedReceiver<()>,
        stop: &CancellationToken,
        mut on_event: F,
    ) -> Result<(), String>
    where
        F: FnMut(SessionEvent),
    {
        let req_id = format!("prompt-{}", self.next_req_id);
        self.next_req_id += 1;

        self.send(json!({
            "id": req_id,
            "type": "prompt",
            "message": prompt,
        }))
        .await?;

        let mut assistant_text = String::new();
        let mut fallback_text = String::new();
        let mut turn_error: Option<String> = None;
        let mut stop_reason = "end_turn".to_string();
        let mut cancelled_sent = false;
        let mut thoughts = ThoughtBurstTracker::new(turn_seq);

        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    let _ = self.send(json!({"id": "abort-stop", "type": "abort"})).await;
                    return Err("session stopped".into());
                }
                Some((perm_rpc_id, option_id)) = perm_reply_rx.recv() => {
                    self.send_extension_ui_reply(perm_rpc_id, option_id.as_deref()).await?;
                }
                Some(()) = cancel_rx.recv() => {
                    if !cancelled_sent {
                        cancelled_sent = true;
                        let abort_id = format!("abort-{}", self.next_req_id);
                        self.next_req_id += 1;
                        let _ = self.send(json!({"id": abort_id, "type": "abort"})).await;
                    }
                }
                rec_res = self.read_raw_record() => {
                    let rec = rec_res?;
                    match rec["type"].as_str() {
                        Some("response") => {
                            if rec["id"].as_str() == Some(req_id.as_str()) {
                                if rec["success"] == false {
                                    if let Some(ev) = thoughts.finalize() {
                                        on_event(ev);
                                    }
                                    let err = rec["error"]
                                        .as_str()
                                        .unwrap_or("pi prompt rejected")
                                        .to_string();
                                    on_event(SessionEvent::TurnComplete {
                                        assistant_text,
                                        stop_reason: "error".into(),
                                        error: Some(err),
                                    });
                                    return Ok(());
                                }
                                if rec["data"]["disposition"].as_str() == Some("handled") {
                                    if let Some(ev) = thoughts.finalize() {
                                        on_event(ev);
                                    }
                                    on_event(SessionEvent::TurnComplete {
                                        assistant_text,
                                        stop_reason: "handled".into(),
                                        error: None,
                                    });
                                    return Ok(());
                                }
                            }
                        }
                        Some("message_update") => {
                            let ev = &rec["assistantMessageEvent"];
                            match ev["type"].as_str() {
                                Some("thinking_delta") => {
                                    if let Some(delta) = ev["delta"].as_str() {
                                        if let Some(act) =
                                            thoughts.push_delta(delta, Instant::now())
                                        {
                                            on_event(act);
                                        }
                                    }
                                }
                                Some("thinking_end") => {
                                    let fallback = ev["content"]
                                        .as_str()
                                        .or_else(|| ev["thinking"].as_str());
                                    if let Some(act) = thoughts.finalize_with_fallback(fallback) {
                                        on_event(act);
                                    }
                                }
                                Some("text_delta") => {
                                    if let Some(delta) = ev["delta"].as_str() {
                                        if !delta.is_empty() {
                                            if let Some(act) = thoughts.finalize() {
                                                on_event(act);
                                            }
                                            assistant_text.push_str(delta);
                                            on_event(SessionEvent::Delta(delta.to_string()));
                                        }
                                    }
                                }
                                Some("text_start") | Some("toolcall_start") => {
                                    if let Some(act) = thoughts.finalize() {
                                        on_event(act);
                                    }
                                }
                                Some("error") => {
                                    if let Some(act) = thoughts.finalize() {
                                        on_event(act);
                                    }
                                    if let Some(msg) = ev["error"]["errorMessage"]
                                        .as_str()
                                        .or_else(|| ev["reason"].as_str())
                                    {
                                        turn_error = Some(msg.to_string());
                                        stop_reason = "error".into();
                                    }
                                }
                                _ => {}
                            }
                        }
                        Some("message_end") => {
                            if let Some(act) = thoughts.finalize() {
                                on_event(act);
                            }
                            let msg = &rec["message"];
                            if msg["role"] == "assistant" {
                                if let Some(sr) = msg["stopReason"].as_str() {
                                    stop_reason = sr.to_string();
                                }
                                if let Some(err) = msg["errorMessage"]
                                    .as_str()
                                    .filter(|s| !s.trim().is_empty())
                                {
                                    turn_error = Some(err.to_string());
                                }
                                if assistant_text.is_empty() {
                                    if let Some(blocks) = msg["content"].as_array() {
                                    let joined: String = blocks
                                        .iter()
                                        .filter(|b| b["type"] == "text")
                                        .filter_map(|b| b["text"].as_str())
                                        .collect();
                                        if !joined.is_empty() {
                                            fallback_text = joined;
                                        }
                                    }
                                }
                            }
                        }
                        Some("tool_execution_start") => {
                            if let Some(act) = thoughts.finalize() {
                                on_event(act);
                            }
                            let tool_name = rec["toolName"].as_str().unwrap_or("tool").to_string();
                            let call_id = rec["toolCallId"].as_str().map(ToString::to_string);
                            let args = &rec["args"];
                            let (code, language, summary) =
                                summarize_pi_tool_start(&tool_name, args);
                            on_event(SessionEvent::Activity {
                                summary,
                                active: true,
                                call_id,
                                tool_name: Some(tool_name),
                                code,
                                language,
                                output: None,
                            });
                        }
                        Some("tool_execution_end") => {
                            let tool_name = rec["toolName"].as_str().unwrap_or("tool").to_string();
                            let call_id = rec["toolCallId"].as_str().map(ToString::to_string);
                            let is_err = rec["isError"] == true;
                            let summary = if is_err {
                                format!("{tool_name} ✗")
                            } else {
                                format!("{tool_name} ✓")
                            };
                            let output = extract_pi_tool_result(&rec["result"]);
                            on_event(SessionEvent::Activity {
                                summary,
                                active: false,
                                call_id,
                                tool_name: Some(tool_name),
                                code: None,
                                language: None,
                                output,
                            });
                        }
                        Some("extension_ui_request") => {
                            let ui_id = rec["id"].as_str().unwrap_or_default().to_string();
                            let method = rec["method"].as_str().unwrap_or_default();
                            match method {
                                "confirm" | "select" if !cancelled_sent => {
                                    let title = rec["title"]
                                        .as_str()
                                        .unwrap_or("Pi confirmation")
                                        .to_string();
                                    let detail = rec["message"].as_str().map(ToString::to_string);
                                    let options = if method == "confirm" {
                                        vec![
                                            PermissionOption {
                                                option_id: "allow".into(),
                                                label: "Confirm".into(),
                                                kind: Some("allow_once".into()),
                                            },
                                            PermissionOption {
                                                option_id: "deny".into(),
                                                label: "Deny".into(),
                                                kind: Some("reject_once".into()),
                                            },
                                        ]
                                    } else {
                                        let mut opts: Vec<PermissionOption> = rec["options"]
                                            .as_array()
                                            .map(|arr| {
                                                arr.iter()
                                                    .filter_map(|v| v.as_str())
                                                    .map(|s| PermissionOption {
                                                        option_id: s.to_string(),
                                                        label: s.to_string(),
                                                        kind: None,
                                                    })
                                                    .collect()
                                            })
                                            .unwrap_or_default();
                                        opts.push(PermissionOption {
                                            option_id: "__cancel__".into(),
                                            label: "Cancel".into(),
                                            kind: Some("reject_once".into()),
                                        });
                                        opts
                                    };
                                    on_event(SessionEvent::PermissionRequested {
                                        rpc_id: json!({"id": ui_id, "method": method}),
                                        request: PermissionRequest {
                                            requested_at_ms: None,
                                            request_id: format!(
                                                "perm_{}",
                                                &Uuid::new_v4().simple().to_string()[..12]
                                            ),
                                            session_id: session_id.to_string(),
                                            handle: handle.map(ToString::to_string),
                                            title,
                                            detail,
                                            options,
                                        },
                                    });
                                }
                                "confirm" | "select" | "input" | "editor" => {
                                    let _ = self
                                        .send(json!({
                                            "type": "extension_ui_response",
                                            "id": ui_id,
                                            "cancelled": true,
                                        }))
                                        .await;
                                }
                                _ => {
                                    // Fire-and-forget UI notifications (notify, setStatus, etc.)
                                }
                            }
                        }
                        Some("auto_retry_end") => {
                            // Pi reports retry success for any non-error assistant stop,
                            // including an abort. Only settle the turn at agent_settled.
                            if rec["success"] == true && stop_reason != "aborted" {
                                turn_error = None;
                            } else if let Some(err) = rec["finalError"]
                                .as_str()
                                .filter(|s| !s.trim().is_empty())
                            {
                                turn_error = Some(err.to_string());
                            }
                        }
                        Some("agent_settled") => {
                            if let Some(act) = thoughts.finalize() {
                                on_event(act);
                            }
                            let final_text = if assistant_text.is_empty() {
                                fallback_text
                            } else {
                                assistant_text
                            };
                            on_event(SessionEvent::TurnComplete {
                                assistant_text: final_text,
                                stop_reason,
                                error: turn_error,
                            });
                            return Ok(());
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    pub async fn shutdown(mut self) -> String {
        super::driver::shutdown_gracefully(
            &mut self.stdin,
            &mut self.stdout,
            &mut self.child,
            &mut self.stderr_task,
        )
        .await
    }
}

fn summarize_pi_tool_start(
    tool_name: &str,
    args: &Value,
) -> (Option<String>, Option<String>, String) {
    if let Some(code) = args["code"].as_str() {
        let lang = args["language"].as_str().unwrap_or("scheme").to_string();
        let summary = args["toolSummary"]
            .as_str()
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("{tool_name} ({lang})"));
        return (Some(code.to_string()), Some(lang), summary);
    }
    if let Some(cmd) = args["command"].as_str() {
        let first = cmd.lines().next().unwrap_or(cmd);
        let short = if first.len() > 72 {
            format!("{}…", &first[..72])
        } else {
            first.to_string()
        };
        return (
            Some(cmd.to_string()),
            Some("bash".into()),
            format!("$ {short}"),
        );
    }
    if let Some(path) = args["path"].as_str() {
        return (None, None, format!("{tool_name} {path}"));
    }
    (None, None, tool_name.to_string())
}

fn extract_pi_tool_result(result: &Value) -> Option<String> {
    if let Some(s) = result.as_str() {
        return (!s.trim().is_empty()).then(|| s.to_string());
    }
    if let Some(blocks) = result["content"].as_array() {
        let text: String = blocks
            .iter()
            .filter(|b| b["type"] == "text")
            .filter_map(|b| b["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        if !text.trim().is_empty() {
            return Some(text);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[test]
    fn unmanaged_empty_skills_need_no_directory_or_arguments() {
        let mut cmd = Command::new("pi");
        let dir = stage_session_skills(&mut cmd, &SessionSkillLaunch::default()).unwrap();
        assert!(dir.is_none());
        assert_eq!(cmd.as_std().get_args().len(), 0);
    }

    #[test]
    fn pi_passes_no_skills_only_when_suppressing_and_stages_validated_snapshots() {
        let mut cmd = Command::new("pi");
        let pkg_dir = std::path::PathBuf::from("/workspace/demo/skills/steel");
        let launch = SessionSkillLaunch {
            suppress_pi_discovery: true,
            pi_skills: vec![
                super::super::skills::StagedSkill {
                    name: "room-guide".into(),
                    markdown: "---\nname: room-guide\ndescription: Room guide.\n---\nBody.\n"
                        .into(),
                },
                super::super::skills::StagedSkill {
                    name: "repo-guide".into(),
                    markdown: "---\nname: repo-guide\ndescription: Repo guide.\n---\nBody.\n"
                        .into(),
                },
            ],
            pi_package_dirs: vec![pkg_dir.clone()],
            ..Default::default()
        };
        let staged = stage_session_skills(&mut cmd, &launch).unwrap().unwrap();
        let args: Vec<String> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            args,
            vec![
                "--no-skills".to_string(),
                "--skill".to_string(),
                staged.path().display().to_string(),
                "--skill".to_string(),
                pkg_dir.display().to_string(),
            ]
        );
        assert!(staged.path().join("room-guide").join("SKILL.md").is_file());
        assert!(staged.path().join("repo-guide").join("SKILL.md").is_file());

        // When no Pi-native skill is suppressed, omit --no-skills and stage only explicit snapshots.
        let mut cmd_keep = Command::new("pi");
        let keep_launch = SessionSkillLaunch {
            suppress_pi_discovery: false,
            pi_skills: vec![super::super::skills::StagedSkill {
                name: "room-guide".into(),
                markdown: "---\nname: room-guide\ndescription: Room guide.\n---\nBody.\n".into(),
            }],
            pi_package_dirs: vec![pkg_dir],
            ..Default::default()
        };
        let staged_keep = stage_session_skills(&mut cmd_keep, &keep_launch)
            .unwrap()
            .unwrap();
        let keep_args: Vec<String> = cmd_keep
            .as_std()
            .get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            keep_args,
            vec![
                "--skill".to_string(),
                staged_keep.path().display().to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn pi_owns_a_private_skill_directory_until_shutdown() {
        let cwd = tempfile::tempdir().unwrap();
        let launch = PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![
                "-c".into(),
                r#"[ "$#" = 5 ] && [ "$4" = --skill ] && printf '%s' "$5""#.into(),
                "pi".into(),
            ],
        };
        let guide_md = "---\nname: demo-guide\ndescription: Read the guide.\n---\n# Guide\n";
        let table_md = "---\nname: demo-table\ndescription: Read the table.\n---\n# Table\n";
        let env = InteractiveSpawnEnv {
            slot_env: Default::default(),
            session_id: "demo".into(),
            room_channel: None,
            model: None,
            system_prompt: None,
            session_skills: SessionSkillLaunch {
                suppress_pi_discovery: false,
                pi_skills: vec![
                    super::super::skills::StagedSkill {
                        name: "demo-guide".into(),
                        markdown: guide_md.into(),
                    },
                    super::super::skills::StagedSkill {
                        name: "demo-table".into(),
                        markdown: table_md.into(),
                    },
                ],
                ..Default::default()
            },
            pi_session_file: None,
            resume_handle: None,
            strict_native: false,
        };
        use crate::sessions::driver::{InteractiveBackend, InteractiveLaunchConfig};
        let launch = InteractiveLaunchConfig {
            pi: launch,
            ..Default::default()
        };
        assert_eq!(
            InteractiveBackend::harness_kind("pi"),
            cant_protocol::daemon::HarnessKind::Pi
        );
        let InteractiveBackend::Pi(mut pi) =
            InteractiveBackend::spawn("pi", &launch, cwd.path(), &env).unwrap()
        else {
            panic!("expected Pi")
        };
        let mut arg = String::new();
        pi.stdout.read_to_string(&mut arg).await.unwrap();
        let root = Path::new(&arg);
        assert!(root.is_absolute());
        assert_eq!(root.metadata().unwrap().permissions().mode() & 0o077, 0);
        assert_eq!(
            fs::read_to_string(root.join("demo-guide").join("SKILL.md")).unwrap(),
            guide_md
        );
        assert_eq!(
            fs::read_to_string(root.join("demo-table").join("SKILL.md")).unwrap(),
            table_md
        );
        pi.shutdown().await;
        assert!(!root.exists());
    }
}
