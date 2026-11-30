//! One private Antigravity ACP v1 session per delegated worker.

#[cfg(all(test, unix))]
mod tests;

use super::{
    build_worker_prompt, kill_pg, ProgressCallback, WorkerDriver, WorkerOutcome, WorkerSpec,
};
use async_trait::async_trait;
use serde::Serialize;
use serde_json::{json, Value};
use std::{ffi::OsString, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const PROMPT_ID: u32 = 5;
const MAX_FRAME: usize = 8 * 1024 * 1024;
const CLOSED_STDOUT: &str = "agy ACP closed stdout before replying";

pub struct AgyWorkerDriver {
    executable: OsString,
    default_model: Option<String>,
}

impl AgyWorkerDriver {
    pub fn new(default_model: Option<String>) -> Self {
        Self {
            executable: std::env::var_os("CANT_AGY_BIN").unwrap_or_else(|| "agy".into()),
            default_model,
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Denial<'a> {
    Selected {
        #[serde(rename = "optionId")]
        option_id: &'a str,
    },
    Cancelled,
}

impl<'a> Denial<'a> {
    fn for_request(params: &'a Value, active_session: Option<&str>) -> Self {
        if active_session.is_none() || params["sessionId"].as_str() != active_session {
            return Self::Cancelled;
        }
        let Some(options) = params["options"].as_array() else {
            return Self::Cancelled;
        };
        for option in options {
            if option["kind"] == "reject_once" {
                if let Some(id) = option["optionId"].as_str().filter(|id| !id.is_empty()) {
                    // A malformed duplicate ID must not select an approval option.
                    if options.iter().filter(|o| o["optionId"] == id).count() == 1 {
                        return Self::Selected { option_id: id };
                    }
                }
            }
        }
        Self::Cancelled
    }
}

struct Connection {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    frame: Vec<u8>,
    active_session: Option<String>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        // Flow siblings may be aborted without going through cooperative cancellation.
        if let Some(pid) = self.child.id() {
            kill_pg(pid);
        }
    }
}

impl Connection {
    async fn send(&mut self, mut message: Value) -> Result<(), String> {
        message["jsonrpc"] = json!("2.0");
        let mut bytes = serde_json::to_vec(&message).map_err(|e| e.to_string())?;
        bytes.push(b'\n');
        self.stdin
            .write_all(&bytes)
            .await
            .map_err(|e| format!("writing agy ACP message: {e}"))
    }

    async fn message(&mut self, progress: &ProgressCallback) -> Result<Value, String> {
        loop {
            // Keep partial reads on Connection so cancellation can resume framing.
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
            match (msg.get("id"), msg["method"].as_str()) {
                (Some(id), Some("session/request_permission")) => {
                    let denial =
                        Denial::for_request(&msg["params"], self.active_session.as_deref());
                    self.send(json!({"id": id, "result": {"outcome": denial}}))
                        .await?;
                    progress("[Antigravity tool permission denied: unattended worker]\n".into());
                }
                (Some(id), Some(_)) => {
                    self.send(json!({"id": id, "error": {
                        "code": -32601, "message": "Unsupported by Cant's unattended worker"
                    }}))
                    .await?;
                }
                _ => return Ok(msg),
            }
        }
    }

    async fn response(
        &mut self,
        id: u32,
        method: &str,
        progress: &ProgressCallback,
        mut notify: impl FnMut(Value),
    ) -> Result<Value, String> {
        loop {
            let mut msg = self.message(progress).await?;
            if msg["method"].is_string() {
                notify(msg);
                continue;
            }
            if msg["id"].as_u64() != Some(id.into()) {
                return Err(format!("unexpected response waiting for agy ACP {method}"));
            }
            if let Some(error) = msg.get("error") {
                let code = error["code"].as_i64().unwrap_or_default();
                let message = error["message"].as_str().unwrap_or("unknown error");
                return Err(format!("agy ACP {method}: {message} ({code})"));
            }
            return msg
                .as_object_mut()
                .and_then(|msg| msg.remove("result"))
                .ok_or_else(|| format!("agy ACP {method} response missing result"));
        }
    }

    async fn request(
        &mut self,
        id: u32,
        method: &str,
        params: Value,
        progress: &ProgressCallback,
    ) -> Result<Value, String> {
        self.send(json!({"id": id, "method": method, "params": params}))
            .await?;
        self.response(id, method, progress, |_| {}).await
    }

    async fn set_config(
        &mut self,
        id: u32,
        session: &str,
        option: (&str, &str),
        progress: &ProgressCallback,
    ) -> Result<(), String> {
        let (key, value) = option;
        let result = self
            .request(
                id,
                "session/set_config_option",
                json!({"sessionId": session, "configId": key, "value": value}),
                progress,
            )
            .await?;
        if !has_config(&result, key, value) {
            return Err(format!("agy ACP did not confirm {key}={value}"));
        }
        Ok(())
    }

    async fn execute(
        &mut self,
        spec: &WorkerSpec,
        cwd: &str,
        default_model: Option<&str>,
        progress: &ProgressCallback,
    ) -> Result<WorkerOutcome, String> {
        let init = self
            .request(
                1,
                "initialize",
                json!({"protocolVersion": 1, "clientCapabilities": {}, "clientInfo": {
                    "name": "cant", "version": env!("CARGO_PKG_VERSION")
                }}),
                progress,
            )
            .await?;
        if init["protocolVersion"] != 1 {
            return Err("agy ACP did not negotiate protocol v1".into());
        }
        let config = self
            .request(
                2,
                "session/new",
                json!({"cwd": cwd, "mcpServers": []}),
                progress,
            )
            .await?;
        let session = config["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or("agy ACP session/new: missing session id")?;
        if let Some(model) = spec.effective_model(default_model) {
            if !has_config(&config, "model", model) {
                self.set_config(3, session, ("model", model), progress)
                    .await?;
            }
        }
        // Set this after model selection: inherited modes can approve without asking.
        self.set_config(4, session, ("mode", "default"), progress)
            .await?;

        self.active_session = Some(session.into());
        self.send(json!({"id": PROMPT_ID, "method": "session/prompt", "params": {
            "sessionId": session, "prompt": [{"type": "text", "text": build_worker_prompt(spec)}]
        }}))
        .await?;
        let mut text = String::new();
        let response = self
            .response(PROMPT_ID, "session/prompt", progress, |msg| {
                let params = &msg["params"];
                let update = &params["update"];
                if msg["method"] == "session/update"
                    && params["sessionId"] == session
                    && update["sessionUpdate"] == "agent_message_chunk"
                    && update["content"]["type"] == "text"
                {
                    if let Some(delta) = update["content"]["text"].as_str() {
                        text.push_str(delta);
                        progress(delta.into());
                    }
                }
            })
            .await?;
        self.active_session = None;
        let reason = response["stopReason"]
            .as_str()
            .unwrap_or("missing stopReason");
        if reason != "end_turn" {
            return Err(format!("agy ACP turn stopped: {reason}"));
        }
        let text = text.trim().to_owned();
        Ok(WorkerOutcome {
            data: serde_json::from_str(&text).ok(),
            text,
            usage: response
                .get("usage")
                .filter(|usage| !usage.is_null())
                .cloned(),
        })
    }

    async fn interrupt(&mut self, progress: &ProgressCallback) {
        let Some(session) = self.active_session.take() else {
            return;
        };
        // Requests arriving during cancellation get a cancelled permission outcome.
        let _ = timeout(Duration::from_millis(500), async {
            self.send(json!({"method": "session/cancel", "params": {"sessionId": session}}))
                .await?;
            self.response(PROMPT_ID, "session/prompt", progress, |_| {})
                .await
        })
        .await;
    }
}

fn has_config(config: &Value, key: &str, value: &str) -> bool {
    config["configOptions"].as_array().is_some_and(|options| {
        options
            .iter()
            .any(|o| o["id"] == key && o["currentValue"] == value)
    })
}

#[async_trait]
impl WorkerDriver for AgyWorkerDriver {
    fn id(&self) -> &'static str {
        "agy"
    }

    async fn run(
        &self,
        spec: WorkerSpec,
        progress: ProgressCallback,
        cancel: CancellationToken,
    ) -> Result<WorkerOutcome, String> {
        self.run_command(Command::new(&self.executable), spec, progress, cancel)
            .await
    }
}

impl AgyWorkerDriver {
    async fn run_command(
        &self,
        mut cmd: Command,
        spec: WorkerSpec,
        progress: ProgressCallback,
        cancel: CancellationToken,
    ) -> Result<WorkerOutcome, String> {
        if spec.capabilities.is_some() {
            return Err("agy ACP workers do not support explicit Cant capabilities (including an empty lease)".into());
        }
        if spec.output_schema.is_some() {
            return Err("agy ACP workers do not support outputSchema; choose a schema-capable driver explicitly".into());
        }
        if cancel.is_cancelled() {
            return Err("agy ACP worker cancelled".into());
        }
        let cwd = std::path::absolute(&spec.cwd)
            .map_err(|e| format!("resolving agy ACP working directory: {e}"))?;
        let cwd = cwd
            .to_str()
            .ok_or("agy ACP working directory must be UTF-8")?;
        cmd.args(["acp", "--stdio"])
            .current_dir(cwd)
            .env("CANT_WORKER", "1")
            .env_remove("CANT_WORKER_SESSION_ID")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(session) = &spec.session_id {
            cmd.env("CANT_WORKER_SESSION_ID", session);
        }
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("starting agy ACP ({:?}): {e}", cmd.as_std().get_program()))?;
        let mut stderr = child.stderr.take().expect("piped stderr");
        let mut diagnostics = tokio::spawn(async move {
            let mut buf = [0; 4096];
            let mut first = Vec::new();
            while let Ok(n) = stderr.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                first.extend_from_slice(&buf[..n.min(4096 - first.len())]);
            }
            String::from_utf8_lossy(&first).trim().to_owned()
        });
        let mut conn = Connection {
            stdin: child.stdin.take().expect("piped stdin"),
            stdout: BufReader::new(child.stdout.take().expect("piped stdout")),
            child,
            frame: Vec::new(),
            active_session: None,
        };
        let deadline = async {
            match spec.timeout_secs.filter(|n| *n > 0) {
                Some(n) => tokio::time::sleep(Duration::from_secs(n)).await,
                None => std::future::pending().await,
            }
        };
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                conn.interrupt(&progress).await;
                Err("agy ACP worker cancelled".into())
            }
            _ = deadline => {
                conn.interrupt(&progress).await;
                Err("agy ACP worker timed out".into())
            }
            result = conn.execute(&spec, cwd, self.default_model.as_deref(), &progress) => result,
        };
        if let Some(pid) = conn.child.id() {
            kill_pg(pid);
        }
        let _ = conn.child.kill().await;
        let stderr = match timeout(Duration::from_millis(250), &mut diagnostics).await {
            Ok(log) => log.unwrap_or_default(),
            Err(_) => {
                diagnostics.abort();
                String::new()
            }
        };
        result.map_err(|err| {
            if err == CLOSED_STDOUT && !stderr.is_empty() {
                format!("{err}: {stderr}")
            } else {
                err
            }
        })
    }
}
