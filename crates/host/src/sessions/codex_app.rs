//! Persistent interactive Codex app-server session runner (`codex app-server`).

mod managed;

use super::driver::{
    extract_wire_compaction_ceiling, json_u64_field, observe_model, DriverSessionHandle,
    InitOutcome, InteractiveSpawnEnv, SessionEvent, ThoughtBurstTracker,
};
use crate::driver_io;
use cant_protocol::daemon::{
    CompactionCeilingSource, ContextUsage, ContextUsageSource, PermissionOption, PermissionRequest,
};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::ffi::OsString;
use std::path::Path;
use std::process::Stdio;
use std::time::Instant;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct CodexLaunchConfig {
    pub program: OsString,
    pub prefix_args: Vec<OsString>,
}

impl Default for CodexLaunchConfig {
    fn default() -> Self {
        Self {
            program: std::env::var_os("CANT_CODEX_BIN").unwrap_or_else(|| "codex".into()),
            prefix_args: Vec::new(),
        }
    }
}

pub struct CodexAppProcess {
    pub(super) child: crate::pool::runtime::GroupChild,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    stderr_task: Option<tokio::task::JoinHandle<String>>,
    frame: Vec<u8>,
    managed_cant: Option<String>,
    thread_id: Option<String>,
    next_rpc_id: u64,
    last_context_window: Option<u64>,
    last_logged_total: Option<crate::usage_log::TurnTokenUsage>,
    resumed_natively: bool,
    observed_model: Option<String>,
}

impl Drop for CodexAppProcess {
    fn drop(&mut self) {
        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
    }
}

impl CodexAppProcess {
    pub fn spawn(
        launch: &CodexLaunchConfig,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
    ) -> Result<Self, String> {
        let abs_cwd = std::path::absolute(cwd)
            .map_err(|e| format!("resolving codex working directory: {e}"))?;
        let cwd_str = abs_cwd
            .to_str()
            .ok_or_else(|| "codex working directory must be UTF-8".to_string())?;

        let mut cmd = Command::new(&launch.program);
        cmd.args(&launch.prefix_args)
            .arg("app-server")
            .current_dir(cwd_str)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        env.apply_to(&mut cmd);
        let managed_cant = if env.launch.is_some()
            && matches!(
                env.repl_guest,
                crate::config::SessionGuest::Repl(
                    crate::config::GuestId::PsychoScript | crate::config::GuestId::Lua
                ) | crate::config::SessionGuest::Native
            ) {
            env.apply_managed_mcp(&mut cmd, cwd);
            Some(managed::configure(&mut cmd)?)
        } else {
            None
        };
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd.spawn().map_err(|e| {
            format!(
                "starting interactive codex app-server ({:?}): {e}",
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
            managed_cant,
            thread_id: None,
            next_rpc_id: 1,
            last_context_window: None,
            last_logged_total: None,
            resumed_natively: false,
            observed_model: None,
        })
    }

    async fn send(&mut self, msg: Value) -> Result<(), String> {
        let stdin = self.stdin.as_mut().ok_or("Driver input closed")?;
        driver_io::write(stdin, &msg, "codex app-server message").await?;
        stdin
            .flush()
            .await
            .map_err(|e| format!("flushing codex app-server message: {e}"))
    }

    async fn read_raw_message(&mut self) -> Result<Value, String> {
        driver_io::read_message(&mut self.stdout, &mut self.frame, "codex app-server").await
    }

    async fn request_with_early(
        &mut self,
        method: &str,
        params: Value,
        stop: &CancellationToken,
        early: &mut VecDeque<Value>,
    ) -> Result<Value, String> {
        let id = self.next_rpc_id;
        self.next_rpc_id += 1;
        self.send(json!({"id": id, "method": method, "params": params}))
            .await?;
        loop {
            let msg = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err("session stopped".into()),
                res = self.read_raw_message() => res?,
            };
            match (msg.get("id"), msg["method"].as_str()) {
                (Some(req_id), Some(_)) => {
                    // Reject unexpected server requests during handshake/turn-start.
                    self.send(json!({
                        "id": req_id,
                        "error": {"code": -32601, "message": "Unsupported during request setup"}
                    }))
                    .await?;
                }
                (None, Some(_)) => {
                    if early.len() < 64 {
                        early.push_back(msg);
                    }
                }
                _ => {
                    if msg["id"].as_u64() != Some(id) {
                        continue;
                    }
                    if let Some(err) = msg.get("error") {
                        return Err(format!("codex {method}: {err}"));
                    }
                    return msg
                        .get("result")
                        .cloned()
                        .ok_or_else(|| format!("codex {method}: missing result"));
                }
            }
        }
    }

    async fn negotiate(&mut self, stop: &CancellationToken) -> Result<Value, String> {
        let mut early = VecDeque::new();
        let client = json!({
            "name": "cant",
            "title": "Cant",
            "version": env!("CARGO_PKG_VERSION"),
        });
        let init = self
            .request_with_early(
                "initialize",
                json!({"clientInfo": client, "capabilities": {"experimentalApi": true}}),
                stop,
                &mut early,
            )
            .await?;
        self.send(json!({"method": "initialized"})).await?;
        Ok(init)
    }

    pub async fn initialize(
        &mut self,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
        stop: &CancellationToken,
    ) -> Result<InitOutcome, String> {
        let abs_cwd = std::path::absolute(cwd)
            .map_err(|e| format!("resolving codex working directory: {e}"))?;
        let cwd_str = abs_cwd
            .to_str()
            .ok_or_else(|| "codex working directory must be UTF-8".to_string())?;

        let init = self.negotiate(stop).await?;
        let driver_version = extract_codex_driver_version(&init);
        let mut early = VecDeque::new();
        if let Some(command) = self.managed_cant.clone() {
            let result = self
                .request_with_early(
                    "config/read",
                    json!({"cwd": cwd_str, "includeLayers": false}),
                    stop,
                    &mut early,
                )
                .await
                .map_err(|_| "Codex could not read managed MCP configuration")?;
            managed::verify(&result["config"]["mcp_servers"], &command)?;
        }
        let mut thread_params = json!({
            "cwd": cwd_str,
            "approvalPolicy": "on-request",
            "sandbox": "workspace-write",
        });
        if let Some(m) = env
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            thread_params["model"] = json!(m);
        }
        if let Some(sp) = env
            .system_prompt
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            thread_params["developerInstructions"] = json!(sp);
        }
        if let Some(DriverSessionHandle::Codex { thread_id }) = &env.resume_handle {
            let mut resume_params = thread_params.clone();
            resume_params["threadId"] = json!(thread_id);
            if env.strict_native {
                // We already imported the paged history. Returning it again in
                // one resume response can exceed the app-server frame limit.
                resume_params["excludeTurns"] = json!(true);
            }
            if let Ok(res) = self
                .request_with_early("thread/resume", resume_params, stop, &mut early)
                .await
            {
                if env.strict_native && res["thread"]["id"].as_str() != Some(thread_id.as_str()) {
                    return Err("Codex did not confirm the imported thread ID".into());
                }
                let tid = res["thread"]["id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(thread_id.as_str())
                    .to_string();
                let observed_model = extract_codex_model(&res);
                let observed_context_window = extract_codex_context_window(&res);
                if let Some(w) = observed_context_window {
                    self.last_context_window = Some(w);
                }
                self.observed_model = observed_model.clone();
                self.thread_id = Some(tid.clone());
                self.resumed_natively = true;
                for msg in &early {
                    if msg["method"].as_str() == Some("thread/tokenUsage/updated") {
                        let p = &msg["params"];
                        let same_thread =
                            p["threadId"].as_str().or_else(|| p["thread_id"].as_str())
                                == Some(tid.as_str());
                        if same_thread {
                            if let Some(tot) = parse_codex_cumulative_usage(p) {
                                self.last_logged_total = Some(tot);
                            }
                        }
                    }
                }
                return Ok(InitOutcome {
                    driver_handle: Some(DriverSessionHandle::Codex { thread_id: tid }),
                    resumed_natively: true,
                    observed_model,
                    observed_context_window,
                    driver_version,
                    ..Default::default()
                });
            }
        }
        if env.strict_native {
            return Err("Cannot resume the imported Codex thread; refused fresh start".into());
        }
        let res = self
            .request_with_early("thread/start", thread_params, stop, &mut early)
            .await?;
        let tid = res["thread"]["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "codex thread/start: missing thread id".to_string())?
            .to_string();
        let observed_model = extract_codex_model(&res);
        let observed_context_window = extract_codex_context_window(&res);
        if let Some(w) = observed_context_window {
            self.last_context_window = Some(w);
        }
        self.observed_model = observed_model.clone();
        self.thread_id = Some(tid.clone());
        Ok(InitOutcome {
            driver_handle: Some(DriverSessionHandle::Codex { thread_id: tid }),
            resumed_natively: false,
            observed_model,
            observed_context_window,
            driver_version,
            ..Default::default()
        })
    }

    async fn send_approval_reply(
        &mut self,
        rpc_id: Value,
        option_id: Option<&str>,
    ) -> Result<(), String> {
        let decision = match option_id {
            Some("accept_session") => "acceptForSession",
            Some(opt) if !opt.is_empty() && opt != "decline" && opt != "deny" => "accept",
            _ => "decline",
        };
        self.send(json!({
            "id": rpc_id,
            "result": { "decision": decision }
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
        F: FnMut(SessionEvent),
    {
        let thread_id = self
            .thread_id
            .clone()
            .ok_or_else(|| "codex app-server thread not initialized".to_string())?;
        let mut early = VecDeque::new();
        let res = self
            .request_with_early(
                "turn/start",
                json!({
                    "threadId": thread_id,
                    "input": [{"type": "text", "text": prompt}],
                }),
                stop,
                &mut early,
            )
            .await?;
        let turn_id = res["turn"]["id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "codex turn/start: missing turn id".to_string())?
            .to_string();

        let mut assistant_text = String::new();
        let mut final_fallback: Option<String> = None;
        let mut cancelled_sent = false;
        let mut thoughts = ThoughtBurstTracker::new(turn_seq);

        loop {
            let msg = if let Some(queued) = early.pop_front() {
                queued
            } else {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => {
                        let _ = self.send(json!({
                            "id": self.next_rpc_id,
                            "method": "turn/interrupt",
                            "params": {"threadId": thread_id, "turnId": turn_id}
                        })).await;
                        return Err("session stopped".into());
                    }
                    Some((perm_rpc_id, option_id)) = perm_reply_rx.recv() => {
                        self.send_approval_reply(perm_rpc_id, option_id.as_deref()).await?;
                        continue;
                    }
                    Some(()) = cancel_rx.recv() => {
                        if !cancelled_sent {
                            cancelled_sent = true;
                            let id = self.next_rpc_id;
                            self.next_rpc_id += 1;
                            let _ = self.send(json!({
                                "id": id,
                                "method": "turn/interrupt",
                                "params": {"threadId": thread_id, "turnId": turn_id}
                            })).await;
                        }
                        continue;
                    }
                    res = self.read_raw_message() => res?,
                }
            };

            match (msg.get("id"), msg["method"].as_str()) {
                (Some(req_id), Some(method))
                    if method.ends_with("/requestApproval") || method == "requestApproval" =>
                {
                    if cancelled_sent {
                        self.send_approval_reply(req_id.clone(), None).await?;
                    } else {
                        let params = &msg["params"];
                        let req = parse_codex_approval(session_id, handle, method, params);
                        on_event(SessionEvent::PermissionRequested {
                            rpc_id: req_id.clone(),
                            request: req,
                        });
                    }
                }
                (Some(req_id), Some(_)) => {
                    self.send(json!({
                        "id": req_id,
                        "error": {"code": -32601, "message": "Unsupported codex client request"}
                    }))
                    .await?;
                }
                (None, Some(method)) => {
                    let params = &msg["params"];
                    match method {
                        "item/reasoning/summaryTextDelta" | "item/reasoning/textDelta" => {
                            if params["threadId"].as_str() == Some(&thread_id)
                                && params["turnId"].as_str() == Some(&turn_id)
                            {
                                if let Some(delta) = params["delta"].as_str() {
                                    if let Some(act) = thoughts.push_delta(delta, Instant::now()) {
                                        on_event(act);
                                    }
                                }
                            }
                        }
                        "item/reasoning/summaryPartAdded" => {
                            if params["threadId"].as_str() == Some(&thread_id)
                                && params["turnId"].as_str() == Some(&turn_id)
                            {
                                thoughts.push_separator();
                            }
                        }
                        "item/agentMessage/delta" => {
                            if params["threadId"].as_str() == Some(&thread_id)
                                && params["turnId"].as_str() == Some(&turn_id)
                            {
                                if let Some(delta) = params["delta"].as_str() {
                                    if !delta.is_empty() {
                                        if let Some(act) = thoughts.finalize() {
                                            on_event(act);
                                        }
                                        assistant_text.push_str(delta);
                                        on_event(SessionEvent::Delta(delta.to_string()));
                                    }
                                }
                            }
                        }
                        "item/started" => {
                            if params["threadId"].as_str() == Some(&thread_id) {
                                let item = &params["item"];
                                if item["type"] != "reasoning" {
                                    if let Some(act) = thoughts.finalize() {
                                        on_event(act);
                                    }
                                    if let Some(act) = parse_codex_item_activity(item, true) {
                                        on_event(act);
                                    }
                                }
                            }
                        }
                        "item/completed" => {
                            if params["threadId"].as_str() == Some(&thread_id) {
                                let item = &params["item"];
                                if item["type"] == "reasoning" {
                                    let fallback = extract_codex_reasoning_text(item);
                                    if let Some(act) =
                                        thoughts.finalize_with_fallback(fallback.as_deref())
                                    {
                                        on_event(act);
                                    }
                                } else if item["type"] == "agentMessage" {
                                    if let Some(act) = thoughts.finalize() {
                                        on_event(act);
                                    }
                                    if let Some(text) = item["text"].as_str() {
                                        if !text.is_empty() {
                                            final_fallback = Some(text.to_string());
                                        }
                                    }
                                } else {
                                    if let Some(act) = thoughts.finalize() {
                                        on_event(act);
                                    }
                                    if let Some(act) = parse_codex_item_activity(item, false) {
                                        on_event(act);
                                    }
                                }
                            }
                        }
                        "error" if params["willRetry"] != true => {
                            if let Some(act) = thoughts.finalize() {
                                on_event(act);
                            }
                            let err = turn_error(&params["error"], "Codex turn error");
                            on_event(SessionEvent::TurnComplete {
                                assistant_text,
                                stop_reason: "error".into(),
                                error: Some(err),
                            });
                            return Ok(());
                        }
                        "thread/tokenUsage/updated" => {
                            let matches_thread = params["threadId"]
                                .as_str()
                                .or_else(|| params["thread_id"].as_str())
                                == Some(thread_id.as_str());
                            let matches_turn = params["turnId"]
                                .as_str()
                                .or_else(|| params["turn_id"].as_str())
                                == Some(turn_id.as_str());
                            if matches_thread && matches_turn {
                                observe_model(
                                    &mut self.observed_model,
                                    &mut self.last_context_window,
                                    extract_codex_params_model(params),
                                    &mut on_event,
                                );
                                if let Some(tot) = parse_codex_cumulative_usage(params) {
                                    if self.resumed_natively && self.last_logged_total.is_none() {
                                        let baseline = parse_codex_last_usage(params)
                                            .map(|last| {
                                                crate::usage_log::TurnTokenUsage::delta_from_cumulative(
                                                    Some(last),
                                                    tot,
                                                )
                                            })
                                            .unwrap_or(tot);
                                        self.last_logged_total = Some(baseline);
                                    }
                                    let delta =
                                        crate::usage_log::TurnTokenUsage::delta_from_cumulative(
                                            self.last_logged_total,
                                            tot,
                                        );
                                    self.last_logged_total = Some(tot);
                                    if delta.has_activity() {
                                        on_event(SessionEvent::TurnTokenUsage(delta));
                                    }
                                }
                                if let Some(mut usage) = parse_codex_token_usage(
                                    params,
                                    &mut self.last_context_window,
                                    turn_seq,
                                ) {
                                    usage.model.clone_from(&self.observed_model);
                                    on_event(SessionEvent::ContextUsage(Some(usage)));
                                }
                            }
                        }
                        "turn/completed" => {
                            let turn = &params["turn"];
                            if params["threadId"].as_str() != Some(&thread_id)
                                || turn["id"].as_str() != Some(&turn_id)
                            {
                                continue;
                            }
                            if let Some(act) = thoughts.finalize() {
                                on_event(act);
                            }
                            if let Some(items) = turn["items"].as_array() {
                                for item in items {
                                    if item["type"] == "agentMessage" {
                                        if let Some(t) = item["text"].as_str() {
                                            if !t.is_empty() {
                                                final_fallback = Some(t.to_string());
                                            }
                                        }
                                    }
                                }
                            }
                            let status = turn["status"].as_str().unwrap_or("completed").to_string();
                            let err = if status != "completed" && status != "interrupted" {
                                Some(turn_error(&turn["error"], &format!("Codex turn {status}")))
                            } else {
                                None
                            };
                            let final_text = if assistant_text.is_empty() {
                                final_fallback.unwrap_or_default()
                            } else {
                                assistant_text
                            };
                            on_event(SessionEvent::TurnComplete {
                                assistant_text: final_text,
                                stop_reason: status,
                                error: err,
                            });
                            return Ok(());
                        }
                        _ => {}
                    }
                }
                _ => {
                    // Responses to turn/interrupt or unrelated RPC ids are ignored.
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

fn extract_codex_model(res: &Value) -> Option<String> {
    res["model"]
        .as_str()
        .or_else(|| res["thread"]["model"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn extract_codex_context_window(res: &Value) -> Option<u64> {
    json_u64_field(res, &["modelContextWindow", "model_context_window"])
        .or_else(|| {
            json_u64_field(
                &res["thread"],
                &["modelContextWindow", "model_context_window"],
            )
        })
        .filter(|&w| w > 0)
}

fn parse_codex_usage_breakdown(obj: &Value) -> Option<crate::usage_log::TurnTokenUsage> {
    if !obj.is_object() {
        return None;
    }
    let input = json_u64_field(obj, &["inputTokens", "input_tokens"]).unwrap_or(0);
    let output = json_u64_field(obj, &["outputTokens", "output_tokens"]).unwrap_or(0);
    let thinking = json_u64_field(
        obj,
        &[
            "reasoningOutputTokens",
            "reasoning_output_tokens",
            "thinkingTokens",
            "thinking_tokens",
        ],
    )
    .unwrap_or(0);
    let cache_read = json_u64_field(
        obj,
        &[
            "cachedInputTokens",
            "cached_input_tokens",
            "cacheReadTokens",
            "cache_read_tokens",
        ],
    )
    .unwrap_or(0);
    let total = json_u64_field(obj, &["totalTokens", "total_tokens"])
        .filter(|&t| t > 0)
        .unwrap_or_else(|| input.saturating_add(output));
    let parsed = crate::usage_log::TurnTokenUsage {
        input_tokens: input,
        output_tokens: output,
        thinking_tokens: thinking,
        cache_read_tokens: cache_read,
        cache_write_tokens: 0,
        total_tokens: total,
        cost_usd: None,
    };
    parsed.has_activity().then_some(parsed)
}

pub(super) fn parse_codex_cumulative_usage(
    params: &Value,
) -> Option<crate::usage_log::TurnTokenUsage> {
    let token_usage = params
        .get("tokenUsage")
        .or_else(|| params.get("token_usage"))?;
    let total_obj = token_usage
        .get("total")
        .or_else(|| token_usage.get("total_token_usage"))?;
    parse_codex_usage_breakdown(total_obj)
}

fn parse_codex_last_usage(params: &Value) -> Option<crate::usage_log::TurnTokenUsage> {
    let token_usage = params
        .get("tokenUsage")
        .or_else(|| params.get("token_usage"))?;
    let last_obj = token_usage
        .get("last")
        .or_else(|| token_usage.get("last_token_usage"))?;
    parse_codex_usage_breakdown(last_obj)
}

/// Parse Codex `thread/tokenUsage/updated` notifications into active context-window occupancy.
///
/// Strictly reads `tokenUsage.last` (the most recent model turn's active context), never
/// `tokenUsage.total` (cumulative across the entire thread). In Codex `TokenUsageBreakdown`,
/// `inputTokens` already includes `cachedInputTokens`, and `totalTokens` equals the tokens
/// occupying the context window (`TokenUsage::tokens_in_context_window`).
pub(super) fn parse_codex_token_usage(
    params: &Value,
    cached_window: &mut Option<u64>,
    turn_seq: u64,
) -> Option<ContextUsage> {
    let token_usage = params
        .get("tokenUsage")
        .or_else(|| params.get("token_usage"))?;
    if !token_usage.is_object() {
        return None;
    }
    if let Some(window) =
        json_u64_field(token_usage, &["modelContextWindow", "model_context_window"])
            .filter(|&w| w > 0)
    {
        *cached_window = Some(window);
    }
    let window = (*cached_window)?;
    let last = token_usage
        .get("last")
        .or_else(|| token_usage.get("last_token_usage"))?;
    if !last.is_object() {
        return None;
    }
    let input = json_u64_field(last, &["inputTokens", "input_tokens"]);
    let output = json_u64_field(last, &["outputTokens", "output_tokens"]).unwrap_or(0);
    let total = json_u64_field(last, &["totalTokens", "total_tokens"]);
    let used = match (total, input) {
        (Some(t), _) if t > 0 => t,
        (_, Some(i)) if i > 0 => i.saturating_add(output),
        (Some(t), _) => t,
        (None, Some(i)) => i.saturating_add(output),
        (None, None) => return None,
    };
    let mut usage = ContextUsage::new(
        used,
        window,
        ContextUsageSource::Exact,
        crate::now_ms(),
        Some(turn_seq),
    )?;
    usage.model = extract_codex_usage_model(params, token_usage, last);
    if let Some(ceiling) = extract_wire_compaction_ceiling(&[token_usage, last, params]) {
        usage = usage.with_compaction_ceiling(ceiling, CompactionCeilingSource::Wire);
    }
    Some(usage)
}

fn extract_codex_usage_model(params: &Value, token_usage: &Value, last: &Value) -> Option<String> {
    token_usage["model"]
        .as_str()
        .or_else(|| last["model"].as_str())
        .or_else(|| params["model"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn extract_codex_params_model(params: &Value) -> Option<String> {
    let token_usage = params
        .get("tokenUsage")
        .or_else(|| params.get("token_usage"))
        .unwrap_or(&Value::Null);
    let last = token_usage
        .get("last")
        .or_else(|| token_usage.get("last_token_usage"))
        .unwrap_or(&Value::Null);
    extract_codex_usage_model(params, token_usage, last)
}

fn extract_codex_driver_version(init: &Value) -> Option<String> {
    init["version"]
        .as_str()
        .or_else(|| init["serverInfo"]["version"].as_str())
        .or_else(|| init["agentInfo"]["version"].as_str())
        .or_else(|| init["userAgent"].as_str())
        .or_else(|| init["user_agent"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

// Keep provider categories that can be more specific than the message.
fn turn_error(error: &Value, prefix: &str) -> String {
    let info = &error["codexErrorInfo"];
    let suffix = if error["code"] == 429
        || info["httpConnectionFailed"]["httpStatusCode"] == 429
        || info["responseStreamDisconnected"]["httpStatusCode"] == 429
    {
        " (429)"
    } else if info == "usageLimitExceeded" || error["code"] == "usage_limit_exceeded" {
        " (usageLimitExceeded)"
    } else {
        ""
    };
    let message = error["message"].as_str().unwrap_or("unknown error");
    format!("{prefix}: {message}{suffix}")
}

fn parse_codex_approval(
    session_id: &str,
    handle: Option<&str>,
    method: &str,
    params: &Value,
) -> PermissionRequest {
    let title = if method.contains("commandExecution") {
        params["command"]
            .as_str()
            .map(|c| format!("Run command: {c}"))
            .or_else(|| {
                params["parsedCmd"]
                    .as_str()
                    .map(|c| format!("Run command: {c}"))
            })
            .unwrap_or_else(|| "Approve command execution".into())
    } else if method.contains("fileChange") {
        "Approve file changes".into()
    } else {
        format!("Codex approval: {method}")
    };
    let detail = params["reason"]
        .as_str()
        .map(ToString::to_string)
        .or_else(|| {
            serde_json::to_string_pretty(params)
                .ok()
                .filter(|s| s.len() <= 600)
        });
    PermissionRequest {
        requested_at_ms: None,
        request_id: format!("perm_{}", &Uuid::new_v4().simple().to_string()[..12]),
        session_id: session_id.to_string(),
        handle: handle.map(ToString::to_string),
        title,
        detail,
        options: vec![
            PermissionOption {
                option_id: "accept".into(),
                label: "Allow once".into(),
                kind: Some("allow_once".into()),
            },
            PermissionOption {
                option_id: "accept_session".into(),
                label: "Allow for session".into(),
                kind: Some("allow_always".into()),
            },
            PermissionOption {
                option_id: "decline".into(),
                label: "Deny".into(),
                kind: Some("reject_once".into()),
            },
        ],
    }
}

fn extract_codex_reasoning_text(item: &Value) -> Option<String> {
    fn collect_parts(val: &Value) -> Vec<&str> {
        if let Some(s) = val.as_str() {
            return (!s.trim().is_empty()).then_some(s).into_iter().collect();
        }
        let Some(arr) = val.as_array() else {
            return Vec::new();
        };
        arr.iter()
            .filter_map(|entry| {
                entry
                    .as_str()
                    .or_else(|| entry["text"].as_str())
                    .filter(|s| !s.trim().is_empty())
            })
            .collect()
    }
    for key in ["summary", "content", "text"] {
        let parts = collect_parts(&item[key]);
        if !parts.is_empty() {
            return Some(parts.join("\n"));
        }
    }
    None
}

fn parse_codex_item_activity(item: &Value, active: bool) -> Option<SessionEvent> {
    let kind = item["type"].as_str()?;
    let call_id = item["id"].as_str().map(ToString::to_string);
    let is_error = !active
        && (matches!(item["status"].as_str(), Some("failed" | "declined"))
            || !item["error"].is_null()
            || item["result"]["isError"] == true
            || item["exitCode"].as_i64().is_some_and(|code| code != 0));
    match kind {
        "commandExecution" => {
            let cmd = item["command"].as_str().unwrap_or("command");
            let summary = if active {
                format!("$ {cmd}")
            } else {
                let code = item["exitCode"].as_i64().unwrap_or(0);
                format!("$ {cmd} (exit {code})")
            };
            let output = item["aggregatedOutput"]
                .as_str()
                .or_else(|| item["output"].as_str())
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            Some(SessionEvent::Activity {
                is_error,
                summary,
                active,
                call_id,
                tool_name: Some("shell".into()),
                code: Some(cmd.to_string()),
                language: Some("bash".into()),
                output,
            })
        }
        "fileChange" => {
            let summary = if active {
                "Editing files…".into()
            } else {
                "Updated files".into()
            };
            Some(SessionEvent::Activity {
                is_error,
                summary,
                active,
                call_id,
                tool_name: Some("file_change".into()),
                code: None,
                language: None,
                output: None,
            })
        }
        "mcpToolCall" => {
            let tool = item["tool"].as_str().unwrap_or("mcp_tool");
            let server = item["server"].as_str().unwrap_or("mcp");
            let code = item["arguments"]["code"].as_str().map(ToString::to_string);
            let language = item["arguments"]["language"].as_str().map(str::to_owned);
            let summary = if active {
                format!("{server}/{tool}")
            } else if is_error {
                format!("{server}/{tool} ✗")
            } else {
                format!("{server}/{tool} ✓")
            };
            let output = item["result"]
                .as_str()
                .map(ToString::to_string)
                .or_else(|| {
                    item.get("result")
                        .filter(|v| !v.is_null())
                        .and_then(|v| serde_json::to_string_pretty(v).ok())
                });
            Some(SessionEvent::Activity {
                is_error,
                summary,
                active,
                call_id,
                tool_name: Some(format!("{server}/{tool}")),
                code,
                language,
                output,
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::usage_log::TurnTokenUsage;

    #[tokio::test]
    async fn native_codex_registers_control_bridge_and_passes_launch_only_in_env() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let launch = CodexLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![
                "-euc".into(),
                r#"
                test "$CANT_REPL_GUEST" = native
                test "$CANT_MCP_CWD" = "$PWD"
                test "$CANT_STRICT" = 0
                test -n "$CANT_REPL_LAUNCH"
                case "$*" in *"$CANT_REPL_LAUNCH"*) exit 1;; esac
                printf '%s' "$*" > registration
            "#
                .into(),
                "fixture".into(),
            ],
        };
        let env = InteractiveSpawnEnv {
            repl_guest: crate::config::SessionGuest::Native,
            launch: Some(cant_protocol::daemon::ReplLaunchId(
                Uuid::new_v4().to_string(),
            )),
            daemon_socket: Some(cwd.join("demo.sock")),
            slot_env: [("CANT_STRICT".into(), "1".into())].into(),
            session_id: "sess_demo".into(),
            room_channel: None,
            model: None,
            system_prompt: None,
            session_skills: Default::default(),
            pi_session_file: None,
            resume_handle: None,
            strict_native: false,
            isolate_node_env: false,
        };
        CodexAppProcess::spawn(&launch, &cwd, &env)
            .unwrap()
            .shutdown()
            .await;
        let config = std::fs::read_to_string(cwd.join("registration")).unwrap();
        for field in [
            "mcp_servers.cant_managed",
            "CANT_REPL_LAUNCH",
            "CANT_REPL_GUEST",
            "CANT_MCP_CWD",
            "CANT_STRICT",
        ] {
            assert!(config.contains(field), "missing {field}");
        }
    }

    #[test]
    fn codex_tool_failures_use_structured_completion_fields() {
        for item in [
            json!({"type":"commandExecution","exitCode":1}),
            json!({"type":"fileChange","status":"failed"}),
            json!({"type":"mcpToolCall","result":{"isError":true}}),
            json!({"type":"mcpToolCall","error":{"message":"unavailable"}}),
        ] {
            assert!(matches!(
                parse_codex_item_activity(&item, false),
                Some(SessionEvent::Activity { is_error: true, .. })
            ));
        }
        assert!(matches!(
            parse_codex_item_activity(&json!({"type":"mcpToolCall","result":"error"}), false),
            Some(SessionEvent::Activity {
                is_error: false,
                ..
            })
        ));
    }

    #[test]
    fn codex_cumulative_and_resumed_baseline_deltas() {
        let resumed_first = json!({
            "tokenUsage": {
                "total": {
                    "inputTokens": 11200,
                    "outputTokens": 1300,
                    "reasoningOutputTokens": 200,
                    "cachedInputTokens": 6500,
                    "totalTokens": 12500
                },
                "last": {
                    "inputTokens": 1200,
                    "outputTokens": 300,
                    "reasoningOutputTokens": 50,
                    "cachedInputTokens": 500,
                    "totalTokens": 1500
                }
            }
        });
        let tot1 = parse_codex_cumulative_usage(&resumed_first).unwrap();
        let last1 = parse_codex_last_usage(&resumed_first).unwrap();
        let baseline = TurnTokenUsage::delta_from_cumulative(Some(last1), tot1);
        assert_eq!(baseline.total_tokens, 11000);
        assert_eq!(baseline.input_tokens, 10000);

        // Second step in the same resumed turn adds another 2000 total tokens.
        let resumed_second = json!({
            "tokenUsage": {
                "total": {
                    "inputTokens": 12800,
                    "outputTokens": 1700,
                    "reasoningOutputTokens": 260,
                    "cachedInputTokens": 7500,
                    "totalTokens": 14500
                },
                "last": {
                    "inputTokens": 1600,
                    "outputTokens": 400,
                    "reasoningOutputTokens": 60,
                    "cachedInputTokens": 1000,
                    "totalTokens": 2000
                }
            }
        });
        let tot2 = parse_codex_cumulative_usage(&resumed_second).unwrap();
        let turn_delta = TurnTokenUsage::delta_from_cumulative(Some(baseline), tot2);
        assert_eq!(turn_delta.input_tokens, 2800);
        assert_eq!(turn_delta.output_tokens, 700);
        assert_eq!(turn_delta.thinking_tokens, 110);
        assert_eq!(turn_delta.cache_read_tokens, 1500);
        assert_eq!(turn_delta.total_tokens, 3500);
    }
}
