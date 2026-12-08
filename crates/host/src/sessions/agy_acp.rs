//! Interactive Antigravity ACP v1 session runner (multi-turn, interactive permissions).

use cant_protocol::daemon::{PermissionOption, PermissionRequest};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_FRAME: usize = 8 * 1024 * 1024;
const CLOSED_STDOUT: &str = "agy ACP closed stdout before replying";

#[derive(Debug, Clone)]
pub struct AgyLaunchConfig {
    pub program: OsString,
    pub prefix_args: Vec<OsString>,
}

impl Default for AgyLaunchConfig {
    fn default() -> Self {
        Self {
            program: std::env::var_os("CANT_AGY_BIN").unwrap_or_else(|| "agy".into()),
            prefix_args: Vec::new(),
        }
    }
}

pub enum AcpEvent {
    Delta(String),
    Activity {
        summary: String,
        active: bool,
    },
    PermissionRequested {
        rpc_id: Value,
        request: PermissionRequest,
    },
    TurnComplete {
        assistant_text: String,
        stop_reason: String,
        error: Option<String>,
    },
}

pub struct AgyInteractiveProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    stderr_task: Option<tokio::task::JoinHandle<String>>,
    frame: Vec<u8>,
    acp_session_id: Option<String>,
    next_rpc_id: u64,
}

impl Drop for AgyInteractiveProcess {
    fn drop(&mut self) {
        if let Some(pid) = self.child.id() {
            kill_pg(pid);
        }
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
    }
}

impl AgyInteractiveProcess {
    pub fn spawn(launch: &AgyLaunchConfig, cwd: &Path) -> Result<Self, String> {
        let abs_cwd = std::path::absolute(cwd)
            .map_err(|e| format!("resolving agy ACP working directory: {e}"))?;
        let cwd_str = abs_cwd
            .to_str()
            .ok_or_else(|| "agy ACP working directory must be UTF-8".to_string())?;

        let mut cmd = Command::new(&launch.program);
        cmd.args(&launch.prefix_args)
            .args(["acp", "--stdio"])
            .current_dir(cwd_str)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd.spawn().map_err(|e| {
            format!(
                "starting interactive agy ACP ({:?}): {e}",
                cmd.as_std().get_program()
            )
        })?;

        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
        let mut stderr = child.stderr.take().expect("piped stderr");
        let stderr_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let mut captured = Vec::new();
            while let Ok(n) = stderr.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                let room = 4096usize.saturating_sub(captured.len());
                if room > 0 {
                    captured.extend_from_slice(&buf[..n.min(room)]);
                }
            }
            String::from_utf8_lossy(&captured).trim().to_owned()
        });

        Ok(Self {
            child,
            stdin,
            stdout,
            stderr_task: Some(stderr_task),
            frame: Vec::new(),
            acp_session_id: None,
            next_rpc_id: 10,
        })
    }

    async fn send(&mut self, mut message: Value) -> Result<(), String> {
        message["jsonrpc"] = json!("2.0");
        let mut bytes = serde_json::to_vec(&message).map_err(|e| e.to_string())?;
        bytes.push(b'\n');
        self.stdin
            .write_all(&bytes)
            .await
            .map_err(|e| format!("writing agy ACP message: {e}"))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("flushing agy ACP message: {e}"))
    }

    async fn read_raw_message(&mut self) -> Result<Value, String> {
        (&mut self.stdout)
            .take((MAX_FRAME - self.frame.len()) as u64)
            .read_until(b'\n', &mut self.frame)
            .await
            .map_err(|e| format!("reading agy ACP message: {e}"))?;
        if self.frame.last() != Some(&b'\n') {
            return Err(if self.frame.len() == MAX_FRAME {
                "agy ACP exceeded frame limit".into()
            } else {
                CLOSED_STDOUT.into()
            });
        }
        let msg: Value = serde_json::from_slice(&self.frame)
            .map_err(|e| format!("invalid agy ACP message: {e}"))?;
        self.frame.clear();
        if msg["jsonrpc"] != "2.0" {
            return Err("agy ACP message is missing JSON-RPC 2.0 version".into());
        }
        Ok(msg)
    }

    async fn init_request(
        &mut self,
        id: u64,
        method: &str,
        params: Value,
        stop: &CancellationToken,
    ) -> Result<Value, String> {
        self.send(json!({"id": id, "method": method, "params": params}))
            .await?;
        loop {
            let msg = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err("session stopped".into()),
                res = self.read_raw_message() => res?,
            };
            match (msg.get("id"), msg["method"].as_str()) {
                (Some(req_id), Some("session/request_permission")) => {
                    self.send(
                        json!({"id": req_id, "result": {"outcome": {"outcome": "cancelled"}}}),
                    )
                    .await?;
                }
                (Some(req_id), Some(_)) => {
                    self.send(json!({
                        "id": req_id,
                        "error": {"code": -32601, "message": "Unsupported during session initialization"}
                    }))
                    .await?;
                }
                (None, Some(_)) => {
                    // Ignore notifications during handshake.
                }
                _ => {
                    if msg["id"].as_u64() != Some(id) {
                        return Err(format!("unexpected response waiting for agy ACP {method}"));
                    }
                    if let Some(error) = msg.get("error") {
                        let code = error["code"].as_i64().unwrap_or_default();
                        let message = error["message"].as_str().unwrap_or("unknown error");
                        return Err(format!("agy ACP {method}: {message} ({code})"));
                    }
                    let mut msg = msg;
                    return msg
                        .as_object_mut()
                        .and_then(|obj| obj.remove("result"))
                        .ok_or_else(|| format!("agy ACP {method} response missing result"));
                }
            }
        }
    }

    pub async fn initialize(
        &mut self,
        cwd: &Path,
        model: Option<&str>,
        stop: &CancellationToken,
    ) -> Result<(), String> {
        let abs_cwd = std::path::absolute(cwd)
            .map_err(|e| format!("resolving agy ACP working directory: {e}"))?;
        let cwd_str = abs_cwd
            .to_str()
            .ok_or_else(|| "agy ACP working directory must be UTF-8".to_string())?;

        let init = self
            .init_request(
                1,
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": {
                        "name": "cant",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
                stop,
            )
            .await?;
        if init["protocolVersion"] != 1 {
            return Err("agy ACP did not negotiate protocol v1".into());
        }

        let config = self
            .init_request(
                2,
                "session/new",
                json!({"cwd": cwd_str, "mcpServers": []}),
                stop,
            )
            .await?;
        let acp_sid = config["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| "agy ACP session/new: missing session id".to_string())?
            .to_string();

        if let Some(model) = model.map(str::trim).filter(|m| !m.is_empty()) {
            if !has_config(&config, "model", model) {
                let res = self
                    .init_request(
                        3,
                        "session/set_config_option",
                        json!({"sessionId": acp_sid, "configId": "model", "value": model}),
                        stop,
                    )
                    .await?;
                if !has_config(&res, "model", model) {
                    return Err(format!("agy ACP did not confirm model={model}"));
                }
            }
        }

        if has_config_key(&config, "mode") && !has_config(&config, "mode", "default") {
            let res = self
                .init_request(
                    4,
                    "session/set_config_option",
                    json!({"sessionId": acp_sid, "configId": "mode", "value": "default"}),
                    stop,
                )
                .await?;
            if !has_config(&res, "mode", "default") {
                return Err("agy ACP did not confirm mode=default".into());
            }
        }

        self.acp_session_id = Some(acp_sid);
        Ok(())
    }

    pub async fn send_permission_outcome(
        &mut self,
        rpc_id: Value,
        option_id: Option<&str>,
    ) -> Result<(), String> {
        let outcome = match option_id {
            Some(opt) if !opt.is_empty() => json!({
                "outcome": "selected",
                "optionId": opt
            }),
            _ => json!({
                "outcome": "cancelled"
            }),
        };
        self.send(json!({
            "id": rpc_id,
            "result": { "outcome": outcome }
        }))
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_turn<F>(
        &mut self,
        session_id: &str,
        handle: Option<&str>,
        prompt: &str,
        perm_reply_rx: &mut mpsc::UnboundedReceiver<(Value, Option<String>)>,
        cancel_rx: &mut mpsc::UnboundedReceiver<()>,
        stop: &CancellationToken,
        mut on_event: F,
    ) -> Result<(), String>
    where
        F: FnMut(AcpEvent),
    {
        let acp_sid = self
            .acp_session_id
            .clone()
            .ok_or_else(|| "agy ACP session not initialized".to_string())?;
        let rpc_id = self.next_rpc_id;
        self.next_rpc_id += 1;

        self.send(json!({
            "id": rpc_id,
            "method": "session/prompt",
            "params": {
                "sessionId": acp_sid,
                "prompt": [{"type": "text", "text": prompt}]
            }
        }))
        .await?;

        let mut assistant_text = String::new();
        let mut cancelled_sent = false;

        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    let _ = self
                        .send(json!({"method": "session/cancel", "params": {"sessionId": acp_sid}}))
                        .await;
                    return Err("session stopped".into());
                }
                Some((perm_rpc_id, option_id)) = perm_reply_rx.recv() => {
                    self.send_permission_outcome(perm_rpc_id, option_id.as_deref())
                        .await?;
                }
                Some(()) = cancel_rx.recv() => {
                    if !cancelled_sent {
                        cancelled_sent = true;
                        let _ = self
                            .send(json!({"method": "session/cancel", "params": {"sessionId": acp_sid}}))
                            .await;
                    }
                }
                msg_res = self.read_raw_message() => {
                    let msg = msg_res?;
                    match (msg.get("id"), msg["method"].as_str()) {
                        (Some(req_id), Some("session/request_permission")) => {
                            let params = &msg["params"];
                            if params["sessionId"].as_str() != Some(acp_sid.as_str()) || cancelled_sent {
                                self.send_permission_outcome(req_id.clone(), None).await?;
                            } else {
                                let req = parse_permission_request(session_id, handle, params);
                                on_event(AcpEvent::PermissionRequested {
                                    rpc_id: req_id.clone(),
                                    request: req,
                                });
                            }
                        }
                        (Some(req_id), Some(_)) => {
                            self.send(json!({
                                "id": req_id,
                                "error": {"code": -32601, "message": "Unsupported client request"}
                            }))
                            .await?;
                        }
                        (None, Some("session/update")) => {
                            let params = &msg["params"];
                            if params["sessionId"].as_str() != Some(acp_sid.as_str()) {
                                continue;
                            }
                            let update = &params["update"];
                            match update["sessionUpdate"].as_str() {
                                Some("agent_message_chunk") => {
                                    if update["content"]["type"] == "text" {
                                        if let Some(delta) = update["content"]["text"].as_str() {
                                            if !delta.is_empty() {
                                                assistant_text.push_str(delta);
                                                on_event(AcpEvent::Delta(delta.to_string()));
                                            }
                                        }
                                    }
                                }
                                Some("agent_thought_chunk") => {
                                    on_event(AcpEvent::Activity {
                                        summary: "Thinking...".into(),
                                        active: true,
                                    });
                                }
                                Some("tool_call") | Some("tool_call_update") => {
                                    let title = update["title"]
                                        .as_str()
                                        .or_else(|| update["kind"].as_str())
                                        .unwrap_or("Running tool");
                                    let status = update["status"].as_str().unwrap_or("in_progress");
                                    let active = !matches!(status, "completed" | "failed" | "cancelled");
                                    on_event(AcpEvent::Activity {
                                        summary: format!("{title} ({status})"),
                                        active,
                                    });
                                }
                                Some("plan") => {
                                    let summary = update["entries"]
                                        .as_array()
                                        .and_then(|arr| {
                                            arr.iter()
                                                .find(|e| e["status"] == "in_progress")
                                                .or_else(|| arr.first())
                                                .and_then(|e| e["content"].as_str())
                                        })
                                        .unwrap_or("Updating plan");
                                    on_event(AcpEvent::Activity {
                                        summary: summary.to_string(),
                                        active: true,
                                    });
                                }
                                _ => {}
                            }
                        }
                        (None, Some(_)) => {}
                        _ => {
                            if msg["id"].as_u64() != Some(rpc_id) {
                                continue;
                            }
                            on_event(AcpEvent::Activity {
                                summary: String::new(),
                                active: false,
                            });
                            if let Some(error) = msg.get("error") {
                                let code = error["code"].as_i64().unwrap_or_default();
                                let message = error["message"].as_str().unwrap_or("unknown error");
                                on_event(AcpEvent::TurnComplete {
                                    assistant_text: assistant_text.trim().to_owned(),
                                    stop_reason: "error".into(),
                                    error: Some(format!("agy ACP session/prompt: {message} ({code})")),
                                });
                            } else {
                                let reason = msg["result"]["stopReason"]
                                    .as_str()
                                    .unwrap_or("end_turn")
                                    .to_string();
                                on_event(AcpEvent::TurnComplete {
                                    assistant_text: assistant_text.trim().to_owned(),
                                    stop_reason: reason,
                                    error: None,
                                });
                            }
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    pub async fn shutdown(mut self) -> String {
        if let Some(pid) = self.child.id() {
            kill_pg(pid);
        }
        let _ = self.child.kill().await;
        if let Some(mut task) = self.stderr_task.take() {
            match timeout(Duration::from_millis(250), &mut task).await {
                Ok(Ok(log)) => log,
                _ => {
                    task.abort();
                    String::new()
                }
            }
        } else {
            String::new()
        }
    }
}

pub fn enrich_error(err: String, stderr: &str) -> String {
    if err == CLOSED_STDOUT && !stderr.is_empty() {
        format!("{err}: {stderr}")
    } else {
        err
    }
}

fn has_config_key(config: &Value, key: &str) -> bool {
    config["configOptions"]
        .as_array()
        .is_some_and(|options| options.iter().any(|o| o["id"] == key))
}

fn has_config(config: &Value, key: &str, value: &str) -> bool {
    config["configOptions"].as_array().is_some_and(|options| {
        options
            .iter()
            .any(|o| o["id"] == key && o["currentValue"] == value)
    })
}

fn parse_permission_request(
    session_id: &str,
    handle: Option<&str>,
    params: &Value,
) -> PermissionRequest {
    let tool_call = &params["toolCall"];
    let title = tool_call["title"]
        .as_str()
        .or_else(|| params["title"].as_str())
        .or_else(|| tool_call["kind"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Permission requested")
        .to_string();

    let detail = params["detail"]
        .as_str()
        .or_else(|| params["description"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            let raw = &tool_call["rawInput"];
            if raw.is_null() {
                None
            } else if let Some(s) = raw.as_str() {
                let t = s.trim();
                (!t.is_empty()).then(|| t.to_string())
            } else {
                serde_json::to_string(raw).ok()
            }
        });

    let options = params["options"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|opt| {
                    let option_id = opt["optionId"].as_str()?.trim();
                    if option_id.is_empty() {
                        return None;
                    }
                    let label = opt["name"]
                        .as_str()
                        .or_else(|| opt["label"].as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(option_id)
                        .to_string();
                    let kind = opt["kind"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string);
                    Some(PermissionOption {
                        option_id: option_id.to_string(),
                        label,
                        kind,
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    PermissionRequest {
        request_id: format!("perm_{}", &Uuid::new_v4().simple().to_string()[..12]),
        session_id: session_id.to_string(),
        handle: handle.map(ToString::to_string),
        title,
        detail,
        options,
    }
}

#[cfg(unix)]
fn kill_pg(pid: u32) {
    if let Ok(pgid) = i32::try_from(pid) {
        unsafe {
            libc::killpg(pgid, libc::SIGTERM);
        }
    }
}

#[cfg(not(unix))]
fn kill_pg(_pid: u32) {}
