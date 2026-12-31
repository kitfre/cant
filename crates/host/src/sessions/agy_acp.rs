//! Interactive Antigravity ACP v1 session runner (multi-turn, interactive permissions).

use super::driver::{
    extract_wire_compaction_ceiling, json_u64_field, observe_model, DriverSessionHandle,
    InitOutcome, InteractiveSpawnEnv, SetModelError, SetModelOutcome, ThoughtBurstTracker,
};
use crate::driver_io;
use cant_protocol::daemon::{
    CompactionCeilingSource, ContextUsage, ContextUsageSource, ModelOption, PermissionOption,
    PermissionRequest,
};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use super::driver::SessionEvent as AcpEvent;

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

pub struct AgyInteractiveProcess {
    pub(super) child: crate::pool::runtime::GroupChild,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr_task: Option<tokio::task::JoinHandle<String>>,
    frame: Vec<u8>,
    acp_session_id: Option<String>,
    next_rpc_id: u64,
    last_context_window: Option<u64>,
    observed_model: Option<String>,
}

impl Drop for AgyInteractiveProcess {
    fn drop(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
    }
}

impl AgyInteractiveProcess {
    pub fn spawn(
        launch: &AgyLaunchConfig,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
    ) -> Result<Self, String> {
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
        env.apply_to(&mut cmd);
        // Both MCP routes need the session key, not ACP's normalized path.
        if matches!(
            env.repl_guest,
            crate::config::GuestId::PsychoScript
                | crate::config::GuestId::Monty
                | crate::config::GuestId::Lua
        ) {
            env.apply_managed_mcp(&mut cmd, cwd);
        } else if env.launch.is_some() {
            cmd.env("CANT_AGY_CWD", cwd);
        }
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
        let stderr_task = driver_io::capture_stderr(&mut child);

        Ok(Self {
            child: child.into(),
            stdin: Some(stdin),
            stdout,
            stderr_task: Some(stderr_task),
            frame: Vec::new(),
            acp_session_id: None,
            next_rpc_id: 10,
            last_context_window: None,
            observed_model: None,
        })
    }

    async fn send(&mut self, mut message: Value) -> Result<(), String> {
        message["jsonrpc"] = json!("2.0");
        let stdin = self.stdin.as_mut().ok_or("Driver input closed")?;
        driver_io::write(stdin, &message, "agy ACP message").await?;
        stdin
            .flush()
            .await
            .map_err(|e| format!("flushing agy ACP message: {e}"))
    }

    async fn read_raw_message(&mut self) -> Result<Value, String> {
        driver_io::read_acp(&mut self.stdout, &mut self.frame).await
    }

    async fn send_rpc(
        &mut self,
        id: u64,
        method: &str,
        params: Value,
        stop: &CancellationToken,
    ) -> Result<Value, SetModelError> {
        self.send(json!({"id": id, "method": method, "params": params}))
            .await
            .map_err(SetModelError::Transport)?;
        loop {
            let msg = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(SetModelError::Transport("session stopped".into())),
                res = self.read_raw_message() => res.map_err(SetModelError::Transport)?,
            };
            match (msg.get("id"), msg["method"].as_str()) {
                (Some(req_id), Some("session/request_permission")) => {
                    self.send(
                        json!({"id": req_id, "result": {"outcome": {"outcome": "cancelled"}}}),
                    )
                    .await
                    .map_err(SetModelError::Transport)?;
                }
                (Some(req_id), Some(_)) => {
                    self.send(json!({
                        "id": req_id,
                        "error": {"code": -32601, "message": "Unsupported while awaiting ACP control response"}
                    }))
                    .await
                    .map_err(SetModelError::Transport)?;
                }
                (None, Some(_)) => {
                    // Ignore notifications while waiting for the control reply.
                }
                _ => {
                    if msg["id"].as_u64() != Some(id) {
                        return Err(SetModelError::Transport(format!(
                            "unexpected response waiting for agy ACP {method}"
                        )));
                    }
                    if let Some(error) = msg.get("error") {
                        let code = error["code"].as_i64().unwrap_or_default();
                        let message = error["message"].as_str().unwrap_or("unknown error");
                        return Err(SetModelError::Rejected(format!(
                            "agy ACP {method}: {message} ({code})"
                        )));
                    }
                    let mut msg = msg;
                    return msg
                        .as_object_mut()
                        .and_then(|obj| obj.remove("result"))
                        .ok_or_else(|| {
                            SetModelError::Rejected(format!(
                                "agy ACP {method} response missing result"
                            ))
                        });
                }
            }
        }
    }

    async fn init_request(
        &mut self,
        id: u64,
        method: &str,
        params: Value,
        stop: &CancellationToken,
    ) -> Result<Value, String> {
        self.send_rpc(id, method, params, stop)
            .await
            .map_err(|e| match e {
                SetModelError::Rejected(m) | SetModelError::Transport(m) => m,
            })
    }

    async fn negotiate(&mut self, stop: &CancellationToken) -> Result<Value, String> {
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
        Ok(init)
    }

    pub async fn initialize(
        &mut self,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
        stop: &CancellationToken,
    ) -> Result<InitOutcome, String> {
        let model = env.model.as_deref();
        let abs_cwd = std::path::absolute(cwd)
            .map_err(|e| format!("resolving agy ACP working directory: {e}"))?;
        let cwd_str = abs_cwd
            .to_str()
            .ok_or_else(|| "agy ACP working directory must be UTF-8".to_string())?;

        let init = self.negotiate(stop).await?;
        let driver_version = init["agentInfo"]["version"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);
        let supports_load = init["agentCapabilities"]["loadSession"]
            .as_bool()
            .unwrap_or(false);
        if env.strict_native
            && (!supports_load
                || !matches!(env.resume_handle, Some(DriverSessionHandle::Agy { .. })))
        {
            return Err("Native load unavailable for imported Antigravity conversation".into());
        }
        let mut resumed_natively = false;
        let (config, acp_sid) = if supports_load {
            if let Some(DriverSessionHandle::Agy { acp_session_id, .. }) = &env.resume_handle {
                if let Ok(loaded) = self
                    .init_request(
                        2,
                        "session/load",
                        json!({"sessionId": acp_session_id, "cwd": cwd_str, "mcpServers": []}),
                        stop,
                    )
                    .await
                {
                    resumed_natively = true;
                    let sid = loaded["sessionId"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .unwrap_or(acp_session_id.as_str())
                        .to_string();
                    if env.strict_native
                        && (!loaded.is_object()
                            || loaded
                                .get("sessionId")
                                .is_some_and(|id| id != acp_session_id))
                    {
                        return Err("Antigravity loaded a different conversation".into());
                    }
                    (loaded, sid)
                } else if env.strict_native {
                    return Err(
                        "Cannot load the imported Antigravity conversation; refused fresh start"
                            .into(),
                    );
                } else {
                    let cfg = self
                        .init_request(
                            2,
                            "session/new",
                            json!({"cwd": cwd_str, "mcpServers": []}),
                            stop,
                        )
                        .await?;
                    let sid = cfg["sessionId"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| "agy ACP session/new: missing session id".to_string())?
                        .to_string();
                    (cfg, sid)
                }
            } else {
                let cfg = self
                    .init_request(
                        2,
                        "session/new",
                        json!({"cwd": cwd_str, "mcpServers": []}),
                        stop,
                    )
                    .await?;
                let sid = cfg["sessionId"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| "agy ACP session/new: missing session id".to_string())?
                    .to_string();
                (cfg, sid)
            }
        } else {
            let cfg = self
                .init_request(
                    2,
                    "session/new",
                    json!({"cwd": cwd_str, "mcpServers": []}),
                    stop,
                )
                .await?;
            let sid = cfg["sessionId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| "agy ACP session/new: missing session id".to_string())?
                .to_string();
            (cfg, sid)
        };

        let mut available_models = extract_available_models(&config);
        let mut active_model = extract_current_model(&config);

        if let Some(model) = model.map(str::trim).filter(|m| !m.is_empty()) {
            if !confirm_model_config(&config, model) {
                let res = self
                    .init_request(
                        3,
                        "session/set_config_option",
                        json!({"sessionId": acp_sid, "configId": "model", "value": model}),
                        stop,
                    )
                    .await?;
                if !confirm_model_config(&res, model) {
                    return Err(format!("agy ACP did not confirm model={model}"));
                }
                let refreshed = extract_available_models(&res);
                if !refreshed.is_empty() {
                    available_models = refreshed;
                }
            }
            active_model = Some(model.to_string());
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

        self.acp_session_id = Some(acp_sid.clone());
        self.observed_model = active_model.clone();
        Ok(InitOutcome {
            driver_handle: Some(DriverSessionHandle::Agy {
                acp_session_id: acp_sid,
                supports_load,
            }),
            resumed_natively,
            model: active_model,
            driver_version,
            available_models,
            ..Default::default()
        })
    }

    pub async fn set_model(
        &mut self,
        model: &str,
        stop: &CancellationToken,
    ) -> Result<SetModelOutcome, SetModelError> {
        let acp_sid = self
            .acp_session_id
            .clone()
            .ok_or_else(|| SetModelError::Rejected("agy ACP session is not initialized".into()))?;
        let rpc_id = self.next_rpc_id;
        self.next_rpc_id += 1;
        let res = self
            .send_rpc(
                rpc_id,
                "session/set_config_option",
                json!({"sessionId": acp_sid, "configId": "model", "value": model}),
                stop,
            )
            .await?;
        if !confirm_model_config(&res, model) {
            return Err(SetModelError::Rejected(format!(
                "agy ACP did not confirm model={model}"
            )));
        }
        self.last_context_window = None;
        self.observed_model = Some(model.to_string());
        Ok(SetModelOutcome {
            model: model.to_string(),
            available_models: extract_available_models(&res),
        })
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
        turn_seq: u64,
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
        let mut thoughts = ThoughtBurstTracker::new(turn_seq);

        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    if !cancelled_sent {
                        self.cancel_active(&acp_sid).await;
                    }
                    return Err("session stopped".into());
                }
                Some((perm_rpc_id, option_id)) = perm_reply_rx.recv() => {
                    self.send_permission_outcome(perm_rpc_id, option_id.as_deref())
                        .await?;
                }
                Some(()) = cancel_rx.recv() => {
                    if !cancelled_sent {
                        cancelled_sent = true;
                        self.cancel_active(&acp_sid).await;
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
                                                if let Some(ev) = thoughts.finalize() {
                                                    on_event(ev);
                                                }
                                                assistant_text.push_str(delta);
                                                on_event(AcpEvent::Delta(delta.to_string()));
                                            }
                                        }
                                    }
                                }
                                Some("agent_thought_chunk") => {
                                    let is_text = update["content"]["type"].is_null()
                                        || update["content"]["type"] == "text";
                                    if is_text {
                                        if let Some(delta) = update["content"]["text"].as_str() {
                                            if let Some(ev) =
                                                thoughts.push_delta(delta, Instant::now())
                                            {
                                                on_event(ev);
                                            }
                                        }
                                    }
                                }
                                Some("tool_call") | Some("tool_call_update") => {
                                    if let Some(ev) = thoughts.finalize() {
                                        on_event(ev);
                                    }
                                    if let Some(ev) = parse_tool_call_activity(update) {
                                        on_event(ev);
                                    }
                                }
                                Some("plan") => {
                                    if let Some(ev) = thoughts.finalize() {
                                        on_event(ev);
                                    }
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
                                        is_error: false,
                                        summary: summary.to_string(),
                                        active: true,
                                        call_id: Some("plan".into()),
                                        tool_name: Some("plan".into()),
                                        code: None,
                                        language: None,
                                        output: None,
                                    });
                                }
                                Some("config_option_update") => {
                                    observe_model(&mut self.observed_model, &mut self.last_context_window,
                                        config_current_value(update, "model").map(str::to_owned), &mut on_event);
                                }
                                Some("usage_update") => self.emit_usage(update, turn_seq, &mut on_event),
                                _ => {}
                            }
                        }
                        (None, Some(_)) => {}
                        _ => {
                            if msg["id"].as_u64() != Some(rpc_id) {
                                continue;
                            }
                            if let Some(ev) = thoughts.finalize() {
                                on_event(ev);
                            }
                            on_event(AcpEvent::Activity {
                                is_error: false,
                                summary: String::new(),
                                active: false,
                                call_id: None,
                                tool_name: None,
                                code: None,
                                language: None,
                                output: None,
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
                                // Only update occupancy if `result.usage` carries explicit
                                // active-context fields (`used`/`size`), never cumulative
                                // billing totals (`totalTokens`/`inputTokens`).
                                self.emit_usage(&msg["result"]["usage"], turn_seq, &mut on_event);
                                if let Some(turn_usage) =
                                    parse_acp_turn_token_usage(&msg["result"]["usage"])
                                {
                                    on_event(AcpEvent::TurnTokenUsage(turn_usage));
                                }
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

    fn emit_usage(&mut self, update: &Value, turn_seq: u64, on_event: &mut impl FnMut(AcpEvent)) {
        observe_model(
            &mut self.observed_model,
            &mut self.last_context_window,
            extract_acp_usage_model(update),
            on_event,
        );
        if let Some(mut usage) =
            parse_acp_usage_update(update, &mut self.last_context_window, turn_seq)
        {
            usage.model.clone_from(&self.observed_model);
            on_event(AcpEvent::ContextUsage(Some(usage)));
        }
    }

    async fn cancel_active(&mut self, sid: &str) {
        let _ = timeout(
            Duration::from_millis(250),
            self.send(json!({
                "method": "session/cancel", "params": {"sessionId": sid}
            })),
        )
        .await;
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

pub(super) fn parse_acp_usage_update(
    update: &Value,
    cached_window: &mut Option<u64>,
    turn_seq: u64,
) -> Option<ContextUsage> {
    if !update.is_object() {
        return None;
    }
    if let Some(size) = json_u64_field(
        update,
        &[
            "size",
            "contextWindow",
            "context_window",
            "limit",
            "maxTokens",
            "max_tokens",
        ],
    )
    .filter(|&w| w > 0)
    {
        *cached_window = Some(size);
    }
    let window = (*cached_window)?;
    let used = json_u64_field(
        update,
        &[
            "used",
            "usedTokens",
            "used_tokens",
            "contextUsed",
            "context_used",
        ],
    )?;
    let mut usage = ContextUsage::new(
        used,
        window,
        ContextUsageSource::Exact,
        crate::now_ms(),
        Some(turn_seq),
    )?;
    usage.model = extract_acp_usage_model(update);
    if let Some(ceiling) = extract_wire_compaction_ceiling(&[update]) {
        usage = usage.with_compaction_ceiling(ceiling, CompactionCeilingSource::Wire);
    }
    Some(usage)
}

fn extract_acp_usage_model(update: &Value) -> Option<String> {
    update["model"]
        .as_str()
        .or_else(|| update["modelId"].as_str())
        .or_else(|| update["model_id"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

pub(super) fn parse_acp_turn_token_usage(
    usage: &Value,
) -> Option<crate::usage_log::TurnTokenUsage> {
    if !usage.is_object() {
        return None;
    }
    let input = json_u64_field(usage, &["inputTokens", "input_tokens"]).unwrap_or(0);
    let output = json_u64_field(usage, &["outputTokens", "output_tokens"]).unwrap_or(0);
    let thinking = json_u64_field(
        usage,
        &[
            "thoughtTokens",
            "thought_tokens",
            "thinkingTokens",
            "thinking_tokens",
            "reasoningTokens",
            "reasoning_tokens",
        ],
    )
    .unwrap_or(0);
    let cache_read = json_u64_field(
        usage,
        &[
            "cachedReadTokens",
            "cached_read_tokens",
            "cacheReadTokens",
            "cache_read_tokens",
        ],
    )
    .unwrap_or(0);
    let cache_write = json_u64_field(
        usage,
        &[
            "cachedWriteTokens",
            "cached_write_tokens",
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
                .or_else(|| c.get("amount"))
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

fn config_current_value<'a>(config: &'a Value, key: &str) -> Option<&'a str> {
    config["configOptions"].as_array().and_then(|options| {
        options.iter().find_map(|o| {
            let matches_key = o["id"].as_str() == Some(key)
                || (key == "model" && o["category"].as_str() == Some("model"));
            matches_key
                .then(|| o["currentValue"].as_str())
                .flatten()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
    })
}

fn confirm_model_config(config: &Value, requested: &str) -> bool {
    let Some(current_model) = config_current_value(config, "model") else {
        return false;
    };
    if current_model == requested {
        return true;
    }
    if let Some(thought) = config_current_value(config, "thought_level") {
        if let Some(rest) = requested.strip_prefix(current_model) {
            if rest.strip_prefix('-') == Some(thought) {
                return true;
            }
        }
    }
    false
}

fn extract_current_model(config: &Value) -> Option<String> {
    config_current_value(config, "model")
        .or_else(|| {
            config["models"]["currentModelId"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .map(ToString::to_string)
}

fn parse_model_option_entry(entry: &Value, out: &mut Vec<ModelOption>) {
    if let Some(sub_options) = entry.get("options").and_then(Value::as_array) {
        for sub in sub_options {
            parse_model_option_entry(sub, out);
        }
        return;
    }
    let Some(id) = entry
        .get("value")
        .or_else(|| entry.get("modelId"))
        .or_else(|| entry.get("id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    if out.iter().any(|existing| existing.id == id) {
        return;
    }
    let label = entry
        .get("name")
        .or_else(|| entry.get("label"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(id)
        .to_string();
    let description = entry
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    out.push(ModelOption {
        id: id.to_string(),
        label,
        description,
    });
}

pub(crate) fn extract_available_models(config: &Value) -> Vec<ModelOption> {
    let mut out = Vec::new();
    if let Some(options) = config["configOptions"].as_array() {
        for opt in options {
            let is_model =
                opt["id"].as_str() == Some("model") || opt["category"].as_str() == Some("model");
            if is_model {
                if let Some(choices) = opt["options"].as_array() {
                    for choice in choices {
                        parse_model_option_entry(choice, &mut out);
                    }
                }
            }
        }
    }
    if out.is_empty() {
        if let Some(models) = config["models"]["availableModels"].as_array() {
            for entry in models {
                parse_model_option_entry(entry, &mut out);
            }
        }
    }
    out
}

const MAX_TOOL_OUTPUT_BYTES: usize = 16 * 1024;

fn truncate_utf8(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n… (truncated)", &raw[..end])
}

fn extract_tool_output(update: &Value) -> Option<String> {
    if let Some(raw) = update.get("rawOutput") {
        if let Some(s) = raw.as_str() {
            if !s.trim().is_empty() {
                return Some(truncate_utf8(s.trim(), MAX_TOOL_OUTPUT_BYTES));
            }
        } else if !raw.is_null() {
            if let Ok(pretty) = serde_json::to_string_pretty(raw) {
                if !pretty.trim().is_empty() {
                    return Some(truncate_utf8(&pretty, MAX_TOOL_OUTPUT_BYTES));
                }
            }
        }
    }
    if let Some(arr) = update.get("content").and_then(Value::as_array) {
        let mut parts = Vec::new();
        for item in arr {
            if let Some(text) = item
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                .or_else(|| item.get("text").and_then(Value::as_str))
            {
                if !text.trim().is_empty() {
                    parts.push(text.trim());
                }
            }
        }
        if !parts.is_empty() {
            return Some(truncate_utf8(&parts.join("\n"), MAX_TOOL_OUTPUT_BYTES));
        }
    }
    None
}

fn parse_tool_call_activity(update: &Value) -> Option<AcpEvent> {
    let call_id = update
        .get("toolCallId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let raw_title = update["title"]
        .as_str()
        .or_else(|| update["kind"].as_str())
        .unwrap_or("tool");
    let status = update["status"].as_str().unwrap_or("in_progress");
    let is_error = status == "failed" || update["rawOutput"]["isError"] == true;
    let active = !matches!(status, "completed" | "failed" | "cancelled");

    let raw_input_val = update
        .get("rawInput")
        .or_else(|| update.get("input"))
        .or_else(|| update.get("arguments"))
        .or_else(|| update.get("params"));
    let parsed_str_input: Option<Value> = raw_input_val
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    let input_obj = parsed_str_input.as_ref().or(raw_input_val);

    // Unwrap lazy call_mcp_tool wrappers if present.
    let effective_input = input_obj.and_then(|v| v.get("Arguments")).or(input_obj);
    let looks_like_cant_repl = raw_title.contains("cant_repl")
        || raw_title.eq_ignore_ascii_case("repl")
        || input_obj
            .and_then(|v| v.get("ToolName").and_then(Value::as_str))
            .is_some_and(|t| t == "repl");

    let output = extract_tool_output(update);

    // If this is a Cant REPL call, suppress bare ACP stubs when DaemonRequest::Repl
    // already emits the full live REPL code & result.
    if looks_like_cant_repl {
        let has_code = effective_input
            .and_then(|v| v.get("code").and_then(Value::as_str))
            .is_some_and(|s| !s.trim().is_empty());
        if !has_code && output.is_none() {
            return None;
        }
        let op = effective_input
            .and_then(|v| v.get("op").and_then(Value::as_str))
            .unwrap_or("eval");
        let tool_summary = effective_input
            .and_then(|v| v.get("toolSummary").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let code = effective_input
            .and_then(|v| v.get("code").and_then(Value::as_str))
            .map(|c| truncate_utf8(c, MAX_TOOL_OUTPUT_BYTES));
        let language = effective_input
            .and_then(|v| v.get("language").and_then(Value::as_str))
            .map(str::to_owned);
        let tool_name = format!("repl {op}");
        let summary = match tool_summary {
            Some(s) => format!("{s} ({status})"),
            None => format!("{tool_name} ({status})"),
        };
        return Some(AcpEvent::Activity {
            is_error,
            summary,
            active,
            call_id,
            tool_name: Some(tool_name),
            code,
            language,
            output,
        });
    }

    // Non-REPL tool / MCP call: surface clean command or pretty JSON arguments.
    let (code, language) = if let Some(inp) = effective_input {
        if let Some(cmd) = inp
            .get("CommandLine")
            .or_else(|| inp.get("command"))
            .or_else(|| inp.get("script"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            (
                Some(truncate_utf8(cmd, MAX_TOOL_OUTPUT_BYTES)),
                Some("sh".into()),
            )
        } else if inp.as_object().is_some_and(|m| !m.is_empty()) {
            (
                serde_json::to_string_pretty(inp)
                    .ok()
                    .map(|s| truncate_utf8(&s, MAX_TOOL_OUTPUT_BYTES)),
                Some("json".into()),
            )
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    Some(AcpEvent::Activity {
        is_error,
        summary: format!("{raw_title} ({status})"),
        active,
        call_id,
        tool_name: Some(raw_title.to_string()),
        code,
        language,
        output,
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
        requested_at_ms: None,
        request_id: format!("perm_{}", &Uuid::new_v4().simple().to_string()[..12]),
        session_id: session_id.to_string(),
        handle: handle.map(ToString::to_string),
        title,
        detail,
        options,
    }
}

#[cfg(test)]
#[tokio::test]
async fn agy_exports_only_the_stamped_guests_mcp_route() {
    use crate::config::GuestId::{Janet, Lua, Monty, PsychoScript};
    use cant_protocol::daemon::ReplLaunchId;

    let script = r#"printf '%s|%s|%s' "${CANT_REPL_GUEST-unset}" "${CANT_MCP_CWD-unset}" "${CANT_AGY_CWD-unset}" > route"#;
    let launch = AgyLaunchConfig {
        program: "/bin/sh".into(),
        prefix_args: vec!["-c".into(), script.into()],
    };
    for (repl_guest, stamped) in [
        (Lua, true),
        (Lua, false),
        (PsychoScript, true),
        (PsychoScript, false),
        (Janet, true),
        (Monty, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().join(".");
        let env = InteractiveSpawnEnv {
            repl_guest,
            launch: stamped.then(|| ReplLaunchId(Uuid::new_v4().to_string())),
            daemon_socket: Some(dir.path().join("daemon.sock")),
            slot_env: ["CANT_REPL_GUEST", "CANT_MCP_CWD", "CANT_AGY_CWD"]
                .map(|key| (key.into(), "stale".into()))
                .into(),
            session_id: "demo".into(),
            room_channel: None,
            model: None,
            system_prompt: None,
            session_skills: Default::default(),
            pi_session_file: None,
            resume_handle: None,
            strict_native: false,
        };
        let agy = AgyInteractiveProcess::spawn(&launch, &cwd, &env).unwrap();
        agy.shutdown().await;
        let expected = match (repl_guest, stamped) {
            (_, false) => "unset|unset|unset".to_owned(),
            (PsychoScript, true) => format!("psychoscript|{}|unset", cwd.display()),
            (Lua, true) => format!("lua|{}|unset", cwd.display()),
            (Monty, true) => format!("monty|{}|unset", cwd.display()),
            (Janet, true) => format!("unset|unset|{}", cwd.display()),
        };
        assert_eq!(
            std::fs::read_to_string(cwd.join("route")).unwrap(),
            expected
        );
    }
}

#[cfg(test)]
#[test]
fn agy_failed_tool_update_marks_error() {
    for status in ["failed", "completed", "cancelled"] {
        let update = json!({"toolCallId":"sample","title":"error","status":status});
        assert!(
            matches!(parse_tool_call_activity(&update),Some(AcpEvent::Activity{active:false,is_error,..}) if is_error == (status == "failed"))
        );
    }
}

#[test]
fn agy_parse_acp_turn_token_usage_extracts_billed_fields() {
    let parsed = parse_acp_turn_token_usage(&json!({
        "inputTokens": 1200,
        "outputTokens": 340,
        "thoughtTokens": 60,
        "cachedReadTokens": 800,
        "cachedWriteTokens": 50,
        "totalTokens": 1600
    }))
    .unwrap();
    assert_eq!(parsed.input_tokens, 1200);
    assert_eq!(parsed.output_tokens, 340);
    assert_eq!(parsed.thinking_tokens, 60);
    assert_eq!(parsed.cache_read_tokens, 800);
    assert_eq!(parsed.cache_write_tokens, 50);
    assert_eq!(parsed.total_tokens, 1600);
    assert!(parse_acp_turn_token_usage(&json!({"used": 1000, "size": 200000})).is_none());
}
