//! Persistent interactive Pi RPC session runner (`pi --mode rpc --no-session`).

use super::driver::{
    extract_wire_compaction_ceiling, json_u64_field, observe_model, DriverSessionHandle,
    InitOutcome, InteractiveSpawnEnv, SessionEvent, ThoughtBurstTracker,
};
use super::skills::SessionSkillLaunch;
use crate::config::{GuestId, SessionGuest};
use crate::driver_io;
use cant_protocol::daemon::{
    CompactionCeilingSource, ContextUsage, ContextUsageSource, PermissionOption, PermissionRequest,
};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};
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

const PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(30);

// Pi suffixes colliding invocation names with :N. This is a readiness marker,
// not authentication; only the separate live launch can authorize attachment.
fn has_managed_marker(commands: &Value, guest: SessionGuest) -> bool {
    const JANET: &str = "cant-janet-v1";
    const PSYCHOSCRIPT: &str = "cant-psychoscript-v1";
    const LUA: &str = "cant-lua-v1";
    const MONTY: &str = "cant-monty-v1";
    const NATIVE: &str = "cant-native-v1";
    let (marker, description) = match guest {
        SessionGuest::Native => (NATIVE, "Cant managed Native v1"),
        SessionGuest::Repl(GuestId::Janet) => (JANET, "Cant managed Janet v1"),
        SessionGuest::Repl(GuestId::PsychoScript) => (PSYCHOSCRIPT, "Cant managed PsychoScript v1"),
        SessionGuest::Repl(GuestId::Lua) => (LUA, "Cant managed Lua v1"),
        SessionGuest::Repl(GuestId::Monty) => (MONTY, "Cant managed Monty v1"),
    };
    let Some(commands) = commands.as_array() else {
        return false;
    };
    let mut found = false;
    for command in commands {
        let Some(name) = command["name"].as_str() else {
            return false;
        };
        if !matches!(
            name.split(':').next(),
            Some(JANET | PSYCHOSCRIPT | MONTY | LUA | NATIVE)
        ) {
            continue;
        }
        let info = &command["sourceInfo"];
        if found
            || name != marker
            || command["description"] != description
            || command["source"] != "extension"
            || !info["path"]
                .as_str()
                .is_some_and(|path| Path::new(path).is_absolute())
            || !info["source"]
                .as_str()
                .is_some_and(|source| !source.trim().is_empty())
            || !matches!(
                info["scope"].as_str(),
                Some("user" | "project" | "temporary")
            )
            || !matches!(info["origin"].as_str(), Some("package" | "top-level"))
            || info.get("baseDir").is_some_and(|dir| !dir.is_string())
        {
            return false;
        }
        found = true;
    }
    found
}

pub struct PiRpcProcess {
    managed_guest: Option<SessionGuest>,
    // Aborting a tool may retire the managed extension even if Pi settles normally.
    pub(super) retired: bool,
    pub(super) child: crate::pool::runtime::GroupChild,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr_task: Option<tokio::task::JoinHandle<String>>,
    frame: Vec<u8>,
    next_req_id: u64,
    session_file: Option<std::path::PathBuf>,
    resumed_existing_file: bool,
    context_window: Option<u64>,
    observed_model: Option<String>,
    supports_session_stats: bool,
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
        let managed_guest = env.launch.as_ref().map(|_| env.repl_guest);
        if managed_guest.is_some() {
            use rustix::fs::{accessat, Access, AtFlags, CWD};
            // Pi reports its physical cwd, but the launch is bound to the
            // original spelling. Even Path equality ignores a trailing slash.
            if !cwd.is_absolute()
                || !cwd
                    .canonicalize()
                    .is_ok_and(|path| path.as_os_str() == cwd.as_os_str())
                || !cwd.is_dir()
                || accessat(CWD, cwd, Access::EXEC_OK, AtFlags::EACCESS).is_err()
            {
                return Err(
                    "managed Pi requires an accessible, absolute, canonical working directory"
                        .into(),
                );
            }
        }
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
        env.apply_to(&mut cmd);
        if managed_guest == Some(SessionGuest::Native) {
            env.apply_managed_mcp(&mut cmd, cwd);
        } else if let Some(guest) = managed_guest {
            cmd.env("CANT_REPL_GUEST", guest.as_str());
        }
        cmd.args(&launch.prefix_args).args(["--mode", "rpc"]);
        if let Some(ref sf) = session_file {
            if let Some(parent) = sf.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            cmd.arg("--session").arg(sf);
        } else {
            cmd.arg("--no-session");
        }
        if matches!(managed_guest, Some(SessionGuest::Repl(_))) {
            // Keep strict managed REPL sessions isolated from Pi's built-in codemode
            // even when the user enables it in ~/.pi/agent/settings.json.
            cmd.args(["--exclude-tools", "codemode"]);
        }
        cmd.current_dir(cwd_str)
            .env("CANT_WORKER_TURNS", "managed")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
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
            managed_guest,
            retired: false,
            session_file,
            resumed_existing_file,
            context_window: None,
            observed_model: None,
            supports_session_stats: false,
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
            let parsed = serde_json::from_slice(slice)
                .map_err(|e| format!("invalid pi RPC JSON record: {e}"));
            self.frame.clear();
            return parsed;
        }
    }

    // These exchanges finish before normal event streaming. A timeout, stop or
    // cancel drops the whole exchange (including a blocked write); the caller
    // tears down the process rather than reusing a possibly partial frame.
    async fn stamped_request(&mut self, request: Value) -> Result<Value, String> {
        let id = request["id"].clone();
        let command = request["type"].clone();
        self.send(request).await?;
        loop {
            let mut msg = self.read_raw_record().await?;
            match msg["type"].as_str() {
                Some("response") if msg["id"] == id => {
                    if msg["command"] != command
                        || msg["success"] != true
                        || !msg["data"].is_object()
                    {
                        return Err(format!("managed Pi {command} failed"));
                    }
                    return Ok(msg["data"].take());
                }
                Some("agent_settled") => return Err("Pi settled before preflight".into()),
                // Never discard turn data while waiting for the prompt ACK.
                // Queue updates, notifications and other chatter can precede it.
                Some(
                    "message_start"
                    | "message_update"
                    | "message_end"
                    | "tool_execution_start"
                    | "tool_execution_update"
                    | "tool_execution_end"
                    | "turn_end"
                    | "agent_end"
                    | "auto_retry_start"
                    | "auto_retry_end"
                    | "auto_compaction_end"
                    | "compaction_end"
                    | "summarization_retry_scheduled"
                    | "extension_error",
                ) if command == "prompt" => {
                    return Err("managed Pi sent turn data before prompt preflight".into());
                }
                Some("extension_ui_request")
                    if matches!(
                        msg["method"].as_str(),
                        Some("select" | "confirm" | "input" | "editor")
                    ) =>
                {
                    self.send_extension_ui_reply(msg, None).await?;
                }
                _ => {}
            }
            // Let stop and the shared deadline win even under continuous noise.
            tokio::task::yield_now().await;
        }
    }

    async fn stamped_startup(
        &mut self,
        request: Value,
        guest: SessionGuest,
    ) -> Result<Value, String> {
        let state = self.stamped_request(request).await?;
        let file = self.session_file.as_deref().and_then(Path::to_str);
        if file.is_none()
            || state["sessionFile"].as_str() != file
            || !state["sessionId"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
        {
            return Err("Pi did not confirm the managed session".into());
        }
        let id = format!("commands-{}", self.next_req_id);
        self.next_req_id += 1;
        let data = self
            .stamped_request(json!({"id":id,"type":"get_commands"}))
            .await?;
        if !has_managed_marker(&data["commands"], guest) {
            return Err(format!(
                "Missing or ambiguous managed {} extension",
                guest.language().name
            ));
        }
        Ok(state)
    }

    async fn initial_state(&mut self, stop: &CancellationToken) -> Result<Value, String> {
        let req_id = format!("init-{}", self.next_req_id);
        self.next_req_id += 1;
        let request = json!({"id": req_id, "type": "get_state"});
        if let Some(guest) = self.managed_guest {
            return tokio::select! {
                biased;
                _ = stop.cancelled() => Err("session stopped".into()),
                _ = tokio::time::sleep(PREFLIGHT_TIMEOUT) => Err("managed Pi startup timed out".into()),
                result = self.stamped_startup(request, guest) => result,
            };
        }
        self.send(request).await?;
        loop {
            let mut msg = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err("session stopped".into()),
                res = self.read_raw_record() => res?,
            };
            if msg["type"] == "response" && msg["id"].as_str() == Some(req_id.as_str()) {
                if msg["success"] == false {
                    let err = msg["error"].as_str().unwrap_or("pi RPC get_state failed");
                    return Err(format!("pi RPC initialize: {err}"));
                }
                return Ok(msg["data"].take());
            }
        }
    }

    pub async fn initialize(
        &mut self,
        env: &InteractiveSpawnEnv,
        stop: &CancellationToken,
    ) -> Result<InitOutcome, String> {
        let data = self.initial_state(stop).await?;
        let reported_file = data["sessionFile"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(std::path::PathBuf::from);
        if env.strict_native
            && (reported_file != self.session_file
                || data["messageCount"].as_u64().unwrap_or(0) == 0)
        {
            return Err("Pi did not confirm the managed fork and its history".into());
        }
        self.context_window =
            json_u64_field(&data["model"], &["contextWindow", "context_window"]).filter(|&w| w > 0);
        let observed_model = extract_pi_observed_model(&data["model"]);
        self.observed_model = observed_model.clone();
        self.supports_session_stats = data.get("model").is_some_and(Value::is_object)
            || data
                .get("sessionId")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
        let reported_file = reported_file.or_else(|| self.session_file.clone());
        let driver_handle =
            reported_file.map(|session_file| DriverSessionHandle::Pi { session_file });
        let driver_version = data["version"]
            .as_str()
            .or_else(|| data["piVersion"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let auto_compaction_enabled = data["autoCompactionEnabled"]
            .as_bool()
            .or_else(|| data["auto_compaction_enabled"].as_bool());
        Ok(InitOutcome {
            driver_handle,
            resumed_natively: self.resumed_existing_file,
            observed_model,
            observed_context_window: self.context_window,
            driver_version,
            auto_compaction_enabled,
            ..Default::default()
        })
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

        let request = json!({"id": req_id, "type": "prompt", "message": prompt});
        if self.managed_guest.is_some() {
            // Extension commands run before the RPC input gate. A successful
            // `handled` reply likewise means no agent run was started.
            if prompt.trim_start().starts_with('/') {
                return Err("managed Pi requires an ordinary prompt".into());
            }
            let data = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err("session stopped".into()),
                Some(()) = cancel_rx.recv() => return Err("managed Pi preflight cancelled".into()),
                _ = tokio::time::sleep(PREFLIGHT_TIMEOUT) => return Err("managed Pi preflight timed out".into()),
                result = self.stamped_request(request) => result?,
            };
            match data["disposition"].as_str() {
                Some("started") => {}
                Some("handled") => {
                    return Err("managed Pi prompt did not start (handled by input gate)".into())
                }
                Some("queued") => {
                    return Err("managed Pi prompt did not start (queued, outcome unknown)".into())
                }
                _ => return Err("managed Pi prompt did not start (unknown disposition)".into()),
            }
        } else {
            self.send(request).await?;
        }

        let mut state = PiTurnState {
            assistant_text: String::new(),
            turn_error: None,
            stop_reason: "end_turn".to_string(),
            cancelled_sent: false,
            last_exact: None,
            thoughts: ThoughtBurstTracker::new(turn_seq),
        };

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
                    if !state.cancelled_sent {
                        state.cancelled_sent = true;
                        self.retired = self.managed_guest.is_some();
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
                                if self.managed_guest.is_some() {
                                    return Err("duplicate managed Pi prompt response".into());
                                }

                                if rec["success"] == false {
                                    if let Some(ev) = state.thoughts.finalize() {
                                        on_event(ev);
                                    }
                                    let err = rec["error"]
                                        .as_str()
                                        .unwrap_or("pi prompt rejected")
                                        .to_string();
                                    on_event(SessionEvent::TurnComplete {
                                        assistant_text: state.assistant_text,
                                        stop_reason: "error".into(),
                                        error: Some(err),
                                    });
                                    return Ok(());
                                }
                                if rec["data"]["disposition"].as_str() == Some("handled") {
                                    if let Some(ev) = state.thoughts.finalize() {
                                        on_event(ev);
                                    }
                                    on_event(SessionEvent::TurnComplete {
                                        assistant_text: state.assistant_text,
                                        stop_reason: "handled".into(),
                                        error: None,
                                    });
                                    return Ok(());
                                }
                            }
                        }
                        Some("agent_settled") => {
                            // Seal turn A's reply/error/activity before any post-settle stats
                            // exchange so deferred extension-triggered runs cannot mutate or
                            // stream into the already-settled turn.
                            if let Some(act) = state.thoughts.finalize() {
                                on_event(act);
                            }
                            let final_text = state.assistant_text;
                            let final_stop_reason = state.stop_reason;
                            let final_error = state.turn_error;
                            if self.supports_session_stats {
                                match self.query_session_stats(turn_seq, state.last_exact, stop, &mut on_event).await {
                                    PiStatsContextOutcome::Usage(usage) => {
                                        on_event(SessionEvent::ContextUsage(Some(usage)));
                                    }
                                    PiStatsContextOutcome::Clear => {
                                        on_event(SessionEvent::ContextUsage(None));
                                    }
                                    PiStatsContextOutcome::Ignore => {}
                                }
                            }
                            on_event(SessionEvent::TurnComplete {
                                assistant_text: final_text,
                                stop_reason: final_stop_reason,
                                error: final_error,
                            });
                            return Ok(());
                        }
                        _ => {
                            self.dispatch_record(
                                &rec,
                                session_id,
                                handle,
                                turn_seq,
                                &mut state,
                                &mut on_event,
                            )
                            .await;
                        }
                    }
                }
            }
        }
    }

    async fn dispatch_record<F>(
        &mut self,
        rec: &Value,
        session_id: &str,
        handle: Option<&str>,
        turn_seq: u64,
        state: &mut PiTurnState,
        on_event: &mut F,
    ) where
        F: FnMut(SessionEvent),
    {
        match rec["type"].as_str() {
            Some("message_update") => {
                let ev = &rec["assistantMessageEvent"];
                match ev["type"].as_str() {
                    Some("thinking_delta") => {
                        if let Some(delta) = ev["delta"].as_str() {
                            if let Some(act) = state.thoughts.push_delta(delta, Instant::now()) {
                                on_event(act);
                            }
                        }
                    }
                    Some("thinking_end") => {
                        let fallback = ev["content"].as_str().or_else(|| ev["thinking"].as_str());
                        if let Some(act) = state.thoughts.finalize_with_fallback(fallback) {
                            on_event(act);
                        }
                    }
                    Some("text_delta") => {
                        if let Some(delta) = ev["delta"].as_str() {
                            if !delta.is_empty() {
                                if let Some(act) = state.thoughts.finalize() {
                                    on_event(act);
                                }
                                state.assistant_text.push_str(delta);
                                on_event(SessionEvent::Delta(delta.to_string()));
                            }
                        }
                    }
                    Some("text_start") | Some("toolcall_start") => {
                        if let Some(act) = state.thoughts.finalize() {
                            on_event(act);
                        }
                    }
                    Some("error") => {
                        if let Some(act) = state.thoughts.finalize() {
                            on_event(act);
                        }
                        if let Some(msg) = ev["error"]["errorMessage"]
                            .as_str()
                            .or_else(|| ev["reason"].as_str())
                        {
                            state.turn_error = Some(msg.to_string());
                            state.stop_reason = "error".into();
                        }
                    }
                    _ => {}
                }
            }
            Some("message_end") => {
                if let Some(act) = state.thoughts.finalize() {
                    on_event(act);
                }
                let msg = &rec["message"];
                if msg["role"] == "assistant" {
                    if let Some(sr) = msg["stopReason"].as_str() {
                        state.stop_reason = sr.to_string();
                        if self.managed_guest.is_some() && matches!(sr, "aborted" | "cancelled") {
                            self.retired = true;
                        }
                    }
                    if let Some(err) = msg["errorMessage"]
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                    {
                        state.turn_error = Some(err.to_string());
                    }
                    // Even a failed overflow identifies the model whose context was compacted.
                    if observe_model(
                        &mut self.observed_model,
                        &mut self.context_window,
                        extract_pi_message_model(msg),
                        on_event,
                    ) {
                        state.last_exact = None;
                    }
                    if let Some(billed) = parse_pi_turn_token_usage(&msg["usage"]) {
                        on_event(SessionEvent::TurnTokenUsage(billed));
                    }
                    if !matches!(msg["stopReason"].as_str(), Some("aborted" | "error")) {
                        if let Some(w) =
                            json_u64_field(&msg["usage"], &["contextWindow", "context_window"])
                                .or_else(|| {
                                    json_u64_field(msg, &["contextWindow", "context_window"])
                                })
                                .filter(|&w| w > 0)
                        {
                            self.context_window = Some(w);
                        }
                        if let Some(tokens) = parse_pi_message_usage_tokens(&msg["usage"]) {
                            let wire = extract_wire_compaction_ceiling(&[&msg["usage"], msg]);
                            state.last_exact = Some(PiExact {
                                tokens,
                                window: self.context_window,
                                wire,
                            });
                            if let Some(mut usage) = self.context_window.and_then(|window| {
                                ContextUsage::new(
                                    tokens,
                                    window,
                                    ContextUsageSource::Exact,
                                    crate::now_ms(),
                                    Some(turn_seq),
                                )
                            }) {
                                usage.model.clone_from(&self.observed_model);
                                usage.set_compaction_ceiling(
                                    wire.map(|c| (c, CompactionCeilingSource::Wire)),
                                );
                                on_event(SessionEvent::ContextUsage(Some(usage)));
                            }
                        }
                    }
                    if state.assistant_text.is_empty() {
                        state.assistant_text = msg["content"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter(|b| b["type"] == "text")
                            .filter_map(|b| b["text"].as_str())
                            .collect();
                    }
                    // Only the assistant boundary closes progress, not a delta,
                    // text block or tool event. Settlement owns the last message.
                    if msg["stopReason"] == "toolUse" {
                        let text = std::mem::take(&mut state.assistant_text);
                        if !state.cancelled_sent && !text.is_empty() {
                            on_event(SessionEvent::Progress(text));
                        }
                    }
                }
            }
            Some("tool_execution_start") => {
                if let Some(act) = state.thoughts.finalize() {
                    on_event(act);
                }
                let tool_name = rec["toolName"].as_str().unwrap_or("tool").to_string();
                let call_id = rec["toolCallId"].as_str().map(ToString::to_string);
                let args = &rec["args"];
                let (code, language, summary) = summarize_pi_tool_start(&tool_name, args);
                on_event(SessionEvent::Activity {
                    is_error: false,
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
                    is_error: is_err,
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
                    "confirm" | "select" if !state.cancelled_sent => {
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
            Some("auto_retry_start") => state.discard_partial(on_event),
            Some("auto_retry_end") => {
                // Pi reports retry success for any non-error assistant stop,
                // including an abort. Only settle the turn at agent_settled.
                if rec["success"] == true && state.stop_reason != "aborted" {
                    state.turn_error = None;
                } else if let Some(err) =
                    rec["finalError"].as_str().filter(|s| !s.trim().is_empty())
                {
                    state.turn_error = Some(err.to_string());
                }
            }
            Some("auto_compaction_end") | Some("compaction_end") => {
                let will_retry = handle_compaction(rec, &mut state.last_exact, on_event);
                if will_retry {
                    state.discard_partial(on_event);
                    state.turn_error = None;
                }
            }
            _ => {}
        }
    }

    /// Write a message before `deadline`, honouring `stop`. If the write times out or
    /// fails (potentially leaving a partially written JSONL line), drop `self.stdin` so
    /// subsequent turns fail cleanly rather than corrupting the wire.
    async fn send_before(
        &mut self,
        msg: Value,
        deadline: tokio::time::Instant,
        stop: &CancellationToken,
    ) -> bool {
        tokio::select! {
            biased;
            _ = stop.cancelled() => false,
            res = tokio::time::timeout_at(deadline, self.send(msg)) => {
                match res {
                    Ok(Ok(())) => true,
                    Ok(Err(_)) | Err(_) => {
                        self.stdin = None;
                        false
                    }
                }
            }
        }
    }

    /// Best-effort post-settle `get_session_stats` query.
    ///
    /// Turn A is already sealed before this runs: deltas, messages, tool events, and
    /// errors from any deferred run (`agent_start`) are ignored here and can never
    /// mutate Turn A. One shared 500 ms deadline and `stop` token cover every read and
    /// write (including answering late `extension_ui_request` frames with `cancelled: true`
    /// so Pi callers are never left waiting). Malformed JSON lines are cleared and skipped.
    async fn query_session_stats(
        &mut self,
        turn_seq: u64,
        mut last_exact: Option<PiExact>,
        stop: &CancellationToken,
        on_event: &mut impl FnMut(SessionEvent),
    ) -> PiStatsContextOutcome {
        let stats_id = format!("stats-{}", self.next_req_id);
        self.next_req_id += 1;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        if !self
            .send_before(
                json!({"id": stats_id, "type": "get_session_stats"}),
                deadline,
                stop,
            )
            .await
        {
            return PiStatsContextOutcome::Ignore;
        }
        let mut next_run_started = false;
        loop {
            let rec = tokio::select! {
                biased;
                _ = stop.cancelled() => return PiStatsContextOutcome::Ignore,
                res = tokio::time::timeout_at(deadline, self.read_raw_record()) => {
                    match res {
                        Ok(Ok(rec)) => rec,
                        // Malformed JSON line was already cleared from `self.frame`; keep reading.
                        Ok(Err(err)) if err.starts_with("invalid pi RPC JSON record:") => continue,
                        // Timeout (partial read preserved in `self.frame`) or EOF/IO failure.
                        _ => return PiStatsContextOutcome::Ignore,
                    }
                }
            };
            if rec["type"] == "response" && rec["id"].as_str() == Some(stats_id.as_str()) {
                if rec["success"] != true {
                    return PiStatsContextOutcome::Ignore;
                }
                let data = &rec["data"];
                let model = data
                    .get("contextUsage")
                    .or_else(|| data.get("context_usage"))
                    .and_then(extract_pi_message_model)
                    .or_else(|| extract_pi_message_model(data));
                if observe_model(
                    &mut self.observed_model,
                    &mut self.context_window,
                    model,
                    on_event,
                ) {
                    last_exact = None;
                }
                let mut parsed = parse_pi_session_stats_usage(
                    data,
                    &mut self.context_window,
                    last_exact,
                    turn_seq,
                );
                if let PiStatsContextOutcome::Usage(usage) = &mut parsed {
                    usage.model.clone_from(&self.observed_model);
                }
                return parsed;
            }
            match rec["type"].as_str() {
                Some("agent_start") => {
                    // Deferred run B started after Turn A settled; stop attributing
                    // any subsequent events to Turn A while still waiting for stats-A.
                    next_run_started = true;
                }
                Some("extension_ui_request") => {
                    let ui_id = rec["id"].as_str().unwrap_or_default().to_string();
                    let method = rec["method"].as_str().unwrap_or_default();
                    if matches!(method, "confirm" | "select" | "input" | "editor")
                        && !self
                            .send_before(
                                json!({
                                    "type": "extension_ui_response",
                                    "id": ui_id,
                                    "cancelled": true,
                                }),
                                deadline,
                                stop,
                            )
                            .await
                    {
                        return PiStatsContextOutcome::Ignore;
                    }
                }
                Some("auto_compaction_end") | Some("compaction_end") if !next_run_started => {
                    handle_compaction(&rec, &mut last_exact, on_event);
                }
                // Deliberately ignore post-settle message/delta/error/tool events so
                // deferred runs never corrupt or stream into the sealed reply.
                _ => {}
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

fn extract_pi_observed_model(model: &Value) -> Option<String> {
    let id = model["id"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let provider = model["provider"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    Some(match provider {
        Some(p) => format!("{p}/{id}"),
        None => id.to_string(),
    })
}

pub(super) fn extract_pi_message_model(container: &Value) -> Option<String> {
    if !container.is_object() {
        return None;
    }
    if let Some(m) = container.get("model") {
        if m.is_object() {
            return extract_pi_observed_model(m);
        }
        if let Some(id) = m.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            let provider = container["provider"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            return Some(match provider {
                Some(p) => format!("{p}/{id}"),
                None => id.to_string(),
            });
        }
    }
    None
}

/// Scoped to one turn and invalidated on every model change or compaction.
/// Pi normally supplies the window separately, in get_session_stats.
#[derive(Clone, Copy)]
pub(super) struct PiExact {
    tokens: u64,
    window: Option<u64>,
    wire: Option<std::num::NonZeroU64>,
}

struct PiTurnState {
    assistant_text: String,
    turn_error: Option<String>,
    stop_reason: String,
    cancelled_sent: bool,
    last_exact: Option<PiExact>,
    thoughts: ThoughtBurstTracker,
}

impl PiTurnState {
    fn discard_partial(&mut self, on_event: &mut impl FnMut(SessionEvent)) {
        if !self.assistant_text.is_empty() {
            self.assistant_text.clear();
            on_event(SessionEvent::DiscardPartial);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PiCompactionOutcome {
    /// Confirmed harness auto-compaction (`auto_compaction_end` or `compaction_end` with
    /// `reason == "threshold" | "overflow"`).
    AutoCompacted { will_retry: bool },
    /// Confirmed manual or unspecified-reason compaction: clear stale usage/peak only.
    ManualOrUnknown,
    /// Aborted, errored, missing/null result, or non-compaction record.
    Ignored,
}

/// Requires positive success evidence (non-null `result` object, `aborted != true`, no error).
pub(super) fn is_successful_compaction(rec: &Value) -> bool {
    if rec["aborted"].as_bool() == Some(true) {
        return false;
    }
    if rec["errorMessage"]
        .as_str()
        .is_some_and(|s| !s.trim().is_empty())
    {
        return false;
    }
    if rec["error"].as_str().is_some_and(|s| !s.trim().is_empty()) {
        return false;
    }
    rec.get("result").is_some_and(Value::is_object)
}

/// Shared classifier for both legacy `auto_compaction_end` and Pi 1.10+ `compaction_end` records.
pub(super) fn classify_pi_compaction_end(rec: &Value) -> PiCompactionOutcome {
    let kind = rec["type"].as_str();
    if !matches!(kind, Some("auto_compaction_end" | "compaction_end")) {
        return PiCompactionOutcome::Ignored;
    }
    if !is_successful_compaction(rec) {
        return PiCompactionOutcome::Ignored;
    }
    let will_retry = rec["willRetry"].as_bool().unwrap_or(false);
    if kind == Some("auto_compaction_end") {
        return PiCompactionOutcome::AutoCompacted { will_retry };
    }
    match rec["reason"]
        .as_str()
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("threshold" | "overflow") => PiCompactionOutcome::AutoCompacted { will_retry },
        _ => PiCompactionOutcome::ManualOrUnknown,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PiStatsContextOutcome {
    /// Authoritative context usage sample.
    Usage(ContextUsage),
    /// Authoritative unknown occupancy (e.g. post-compaction `contextUsage.tokens: null`).
    Clear,
    /// Missing/unusable stats payload; preserve prior sample.
    Ignore,
}

/// Active context tokens from a single Pi assistant `message_end` usage block.
/// Matches Pi's `calculateContextTokens`: `totalTokens || input + output + cacheRead + cacheWrite`.
pub(super) fn parse_pi_turn_token_usage(usage: &Value) -> Option<crate::usage_log::TurnTokenUsage> {
    if !usage.is_object() {
        return None;
    }
    let input = json_u64_field(usage, &["input", "inputTokens", "input_tokens"]).unwrap_or(0);
    let output = json_u64_field(usage, &["output", "outputTokens", "output_tokens"]).unwrap_or(0);
    let thinking = json_u64_field(
        usage,
        &[
            "thinking",
            "thinkingTokens",
            "thinking_tokens",
            "reasoning",
            "reasoningTokens",
            "reasoning_tokens",
        ],
    )
    .unwrap_or(0);
    let cache_read = json_u64_field(
        usage,
        &[
            "cacheRead",
            "cache_read",
            "cacheReadTokens",
            "cache_read_tokens",
        ],
    )
    .unwrap_or(0);
    let cache_write = json_u64_field(
        usage,
        &[
            "cacheWrite",
            "cache_write",
            "cacheWriteTokens",
            "cache_write_tokens",
        ],
    )
    .unwrap_or(0);
    let total = json_u64_field(usage, &["totalTokens", "total_tokens"])
        .filter(|&t| t > 0)
        .unwrap_or_else(|| {
            input
                .saturating_add(output)
                .saturating_add(thinking)
                .saturating_add(cache_read)
                .saturating_add(cache_write)
        });
    let cost_usd = usage
        .get("cost")
        .and_then(|c| {
            c.get("total")
                .and_then(Value::as_f64)
                .or_else(|| c.as_f64())
        })
        .filter(|c| c.is_finite() && *c >= 0.0);
    let parsed = crate::usage_log::TurnTokenUsage {
        input_tokens: input,
        output_tokens: output,
        thinking_tokens: thinking,
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        total_tokens: total,
        cost_usd,
    };
    parsed.has_activity().then_some(parsed)
}

pub(super) fn parse_pi_message_usage_tokens(usage: &Value) -> Option<u64> {
    if !usage.is_object() {
        return None;
    }
    if let Some(total) = json_u64_field(usage, &["totalTokens", "total_tokens"]).filter(|&t| t > 0)
    {
        return Some(total);
    }
    let input = json_u64_field(usage, &["input", "inputTokens", "input_tokens"]).unwrap_or(0);
    let output = json_u64_field(usage, &["output", "outputTokens", "output_tokens"]).unwrap_or(0);
    let cache_read = json_u64_field(usage, &["cacheRead", "cache_read"]).unwrap_or(0);
    let cache_write = json_u64_field(usage, &["cacheWrite", "cache_write"]).unwrap_or(0);
    let sum = input
        .saturating_add(output)
        .saturating_add(cache_read)
        .saturating_add(cache_write);
    (sum > 0).then_some(sum)
}

/// Publish in wire order, including events interleaved with the stats reply.
/// Returns whether Pi will retry the failed request.
fn handle_compaction(
    rec: &Value,
    last_exact: &mut Option<PiExact>,
    on_event: &mut impl FnMut(SessionEvent),
) -> bool {
    let retry = match classify_pi_compaction_end(rec) {
        PiCompactionOutcome::Ignored => return false,
        PiCompactionOutcome::ManualOrUnknown => false,
        PiCompactionOutcome::AutoCompacted { will_retry } => {
            on_event(SessionEvent::HarnessAutoCompacted);
            will_retry
        }
    };
    *last_exact = None;
    on_event(SessionEvent::ContextUsage(None));
    retry
}

/// Parse Pi `get_session_stats` `data.contextUsage` (never cumulative `data.tokens`).
pub(super) fn parse_pi_session_stats_usage(
    data: &Value,
    cached_window: &mut Option<u64>,
    last_exact: Option<PiExact>,
    turn_seq: u64,
) -> PiStatsContextOutcome {
    let Some(cu) = data
        .get("contextUsage")
        .or_else(|| data.get("context_usage"))
        .filter(|v| v.is_object())
    else {
        return PiStatsContextOutcome::Ignore;
    };
    if let Some(window) =
        json_u64_field(cu, &["contextWindow", "context_window"]).filter(|&w| w > 0)
    {
        *cached_window = Some(window);
    }
    // Authoritative null tokens (e.g. immediately after compaction) explicitly clears stale usage.
    let explicit_null = ["tokens", "usedTokens", "used_tokens"]
        .iter()
        .any(|k| cu.get(*k).is_some_and(Value::is_null));
    if explicit_null {
        return PiStatsContextOutcome::Clear;
    }
    let Some(window) = *cached_window else {
        return PiStatsContextOutcome::Ignore;
    };
    let Some(tokens) = json_u64_field(cu, &["tokens", "usedTokens", "used_tokens"])
        .or_else(|| last_exact.filter(|s| s.window.is_none()).map(|s| s.tokens))
    else {
        return PiStatsContextOutcome::Ignore;
    };
    let confirmed =
        last_exact.filter(|s| s.tokens == tokens && s.window.is_none_or(|w| w == window));
    let source = if confirmed.is_some() {
        ContextUsageSource::Exact
    } else {
        ContextUsageSource::Estimated
    };
    let mut usage = match ContextUsage::new(tokens, window, source, crate::now_ms(), Some(turn_seq))
    {
        Some(usage) => usage,
        None => return PiStatsContextOutcome::Ignore,
    };
    usage.model = extract_pi_message_model(cu).or_else(|| extract_pi_message_model(data));
    if let Some(ceiling) = extract_wire_compaction_ceiling(&[cu, data])
        .or_else(|| confirmed.and_then(|sample| sample.wire))
    {
        usage = usage.with_compaction_ceiling(ceiling, CompactionCeilingSource::Wire);
    }
    PiStatsContextOutcome::Usage(usage)
}

fn summarize_pi_tool_start(
    tool_name: &str,
    args: &Value,
) -> (Option<String>, Option<String>, String) {
    if let Some(code) = args["code"].as_str() {
        let language = args["language"].as_str().map(str::to_owned);
        let summary = args["toolSummary"].as_str().unwrap_or(tool_name);
        return (Some(code.to_string()), language, summary.to_owned());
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
mod managed;

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[test]
    fn only_identical_stats_inherit_wire_and_explicit_stats_win() {
        let mut exact = Some(PiExact {
            tokens: 100_000,
            window: Some(200_000),
            wire: std::num::NonZeroU64::new(120_000),
        });
        let ceiling = |cu: Value, exact| {
            let PiStatsContextOutcome::Usage(u) =
                parse_pi_session_stats_usage(&json!({"contextUsage":cu}), &mut None, exact, 1)
            else {
                panic!("expected usage")
            };
            u.compaction_ceiling.map(|v| v.get())
        };
        let matching = json!({"tokens":100000,"contextWindow":200000});
        assert_eq!(ceiling(matching.clone(), exact), Some(120_000));
        assert_eq!(
            ceiling(
                json!({"tokens":100000,"contextWindow":200000,"effectiveLimit":135000}),
                exact
            ),
            Some(135_000)
        );
        assert_eq!(
            ceiling(json!({"tokens":100001,"contextWindow":200000}), exact),
            None
        );
        assert_eq!(
            ceiling(json!({"tokens":100000,"contextWindow":300000}), exact),
            None
        );
        handle_compaction(
            &json!({"type":"compaction_end","reason":"threshold","result":{},"aborted":false,"willRetry":false}),
            &mut exact,
            &mut |_| {},
        );
        assert_eq!(ceiling(matching, exact), None);
    }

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
        let pkg_dir = std::path::PathBuf::from("/workspace/demo/skills/janet");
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
            repl_guest: GuestId::Janet.into(),
            launch: None,
            daemon_socket: None,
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
            isolate_node_env: false,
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

    #[test]
    fn pi_turn_token_usage_sums_multi_step_assistant_messages() {
        let mut total = crate::usage_log::TurnTokenUsage::default();
        let step1 = parse_pi_turn_token_usage(&json!({
            "input": 1000,
            "output": 150,
            "cacheRead": 400,
            "cacheWrite": 50,
            "totalTokens": 1600,
            "cost": { "total": 0.002 }
        }))
        .unwrap();
        let step2 = parse_pi_turn_token_usage(&json!({
            "input": 1200,
            "output": 250,
            "thinking": 80,
            "cacheRead": 600,
            "cacheWrite": 0,
            "totalTokens": 2130,
            "cost": { "total": 0.003 }
        }))
        .unwrap();
        total.saturating_add_assign(step1);
        total.saturating_add_assign(step2);
        assert_eq!(total.input_tokens, 2200);
        assert_eq!(total.output_tokens, 400);
        assert_eq!(total.thinking_tokens, 80);
        assert_eq!(total.cache_read_tokens, 1000);
        assert_eq!(total.cache_write_tokens, 50);
        assert_eq!(total.total_tokens, 3730);
        assert!((total.cost_usd.unwrap() - 0.005).abs() < 1e-9);
    }
}
