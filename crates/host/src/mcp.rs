//! Stdio MCP server bridge (`cant mcp`).
//!
//! Speaks MCP JSON-RPC 2.0 over stdin/stdout (newline-delimited) and forwards tool calls
//! to the local `cant` daemon (auto-started only for legacy guests). When running with
//! `--driver codex`, also serves the Codex CLI custom statusline resource (`ui://cant/statusline`).

use crate::capability::is_path_disabled;
use crate::comms::infer_harness;
use crate::config::GuestId;
use crate::daemon::{pong_guest, send_daemon_request_if_running, send_guest_request};
use crate::jobs::unified::{
    background_tool_entry, format_job_tail, format_status_markdown, format_watched_notices,
    is_active_status, jobs_tool_entry, BackgroundToolRequest, JobsToolRequest, DEFAULT_TAIL_BYTES,
};
use crate::statusline::{
    codex_statusline_session, render_statusline, CantStatusSnapshot, STATUSLINE_META_KEY,
    STATUSLINE_RESOURCE_URI,
};
use cant_protocol::daemon::{
    forwarded_env, DaemonEvent, DaemonRequest, DaemonResponse, ReplRequest, WorkspaceKey,
    SUB_LLM_ENV,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_util::sync::CancellationToken;

const MCP_PROTOCOL_VERSION: &str = "2025-03-26";
const STATUSLINE_QUERY_TIMEOUT: Duration = Duration::from_millis(400);

/// Pin the first observed guest for a CLI session or MCP process. A daemon
/// replacement must reject stale requests, never reinterpret their source.
/// Resolve lazily so jobs/statusline-only clients still don't start a daemon.
#[derive(Debug, Clone, Default)]
pub struct GuestPin {
    expected: Option<GuestId>,
    active: tokio::sync::OnceCell<GuestId>,
}

impl GuestPin {
    pub fn new(expected: Option<GuestId>) -> Self {
        Self {
            expected,
            ..Self::default()
        }
    }

    pub async fn resolve(&self, socket: &Path, guest: GuestId) -> Result<GuestId, String> {
        self.resolve_with(
            socket,
            send_guest_request(socket, guest, &DaemonRequest::Ping),
        )
        .await
    }

    /// Resolve an explicit guest against a running daemon only. Starting the
    /// configured guest on a mismatch could open the wrong store.
    pub async fn resolve_running(&self, socket: &Path) -> Result<GuestId, String> {
        tokio::time::timeout(
            DISCOVERY_TIMEOUT,
            self.resolve_with(socket, async {
                send_daemon_request_if_running(socket, &DaemonRequest::Ping)
                    .await?
                    .ok_or_else(|| "Cant daemon is not running.".to_owned())
            }),
        )
        .await
        .map_err(|_| "Timed out verifying Cant daemon.")?
    }

    async fn resolve_with(
        &self,
        socket: &Path,
        ping: impl std::future::Future<Output = Result<DaemonResponse, String>>,
    ) -> Result<GuestId, String> {
        let active = *self
            .active
            .get_or_try_init(|| async { pong_guest(ping.await?) })
            .await?;
        self.check(socket, active)?;
        Ok(active)
    }

    /// Resolve a CLI REPL request, returning `(daemon_primary, active_guest)`
    /// while allowing secondary guests enabled on a mixed-guest daemon and
    /// keeping strict primary-guest pinning for MCP bridges.
    pub async fn resolve_repl(
        &self,
        socket: &Path,
        autostart: Option<GuestId>,
    ) -> Result<(GuestId, GuestId), String> {
        let primary = tokio::time::timeout(DISCOVERY_TIMEOUT, async {
            let reply = match autostart {
                Some(guest) => send_guest_request(socket, guest, &DaemonRequest::Ping).await?,
                None => send_daemon_request_if_running(socket, &DaemonRequest::Ping)
                    .await?
                    .ok_or_else(|| "Cant daemon is not running.".to_owned())?,
            };
            pong_guest(reply)
        })
        .await
        .map_err(|_| "Timed out verifying Cant daemon language.".to_owned())??;

        let Some(expected) = self.expected else {
            return Ok((primary, primary));
        };
        if expected == primary {
            return Ok((primary, primary));
        }
        let want = match expected {
            GuestId::Janet => cant_protocol::daemon::Backend::Janet,
            GuestId::Lua => cant_protocol::daemon::Backend::Lua,
            GuestId::Monty => cant_protocol::daemon::Backend::Monty,
            GuestId::PsychoScript => cant_protocol::daemon::Backend::PsychoScript,
        };
        let settings = tokio::time::timeout(
            DISCOVERY_TIMEOUT,
            send_daemon_request_if_running(
                socket,
                &DaemonRequest::BackendSettings { channel_id: None },
            ),
        )
        .await
        .map_err(|_| "Timed out checking daemon mixed-guest languages.".to_owned())??
        .ok_or_else(|| "Cant daemon is no longer running.".to_owned())?;
        if let DaemonResponse::BackendSettings { settings } = settings {
            if settings.available.contains(&want) {
                return Ok((primary, expected));
            }
            let available: Vec<&str> = settings.available.iter().map(|b| b.as_str()).collect();
            return Err(format!(
                "Daemon on {} uses {} (available: {}), not {}. Enable mixedGuests or set 'language' in the Cant config and restart Cant.",
                socket.display(),
                primary.as_str(),
                available.join(", "),
                expected.as_str()
            ));
        }
        Err(format!(
            "Daemon on {} uses {}, not {}. Enable mixedGuests or set 'language' in the Cant config, restart the daemon and reload the client to switch.",
            socket.display(),
            primary.as_str(),
            expected.as_str()
        ))
    }

    fn check(&self, socket: &Path, active: GuestId) -> Result<(), String> {
        if let Some(expected) = self.expected {
            if active != expected {
                return Err(format!("Daemon on {} uses {}, not {}. Set 'language' in the Cant config, restart the daemon and reload the client to switch.", socket.display(), active.as_str(), expected.as_str()));
            }
        }
        Ok(())
    }
}

mod agy;
mod control;
mod durable;
pub use durable::Direct;
mod legacy;
mod managed;
use legacy::Endpoint;

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);

/// Interactive `:jobs` has no wire language. Check the original REPL guest on
/// the same connection before sending its session ID, never starting a daemon.
pub async fn interactive_jobs(
    socket: &Path,
    guest: GuestId,
    sid: &str,
) -> Result<DaemonResponse, String> {
    if guest != GuestId::Monty {
        return Err(format!(":jobs is unavailable under {}.", guest.name()));
    }
    let pin = GuestPin::new(Some(guest));
    let endpoint = Endpoint::Legacy {
        path: socket,
        pin: &pin,
        autostart: false,
    };
    tokio::time::timeout(
        DISCOVERY_TIMEOUT,
        endpoint.send(&DaemonRequest::ListJobs {
            session_id: Some(sid.to_owned()),
        }),
    )
    .await
    .map_err(|_| "Timed out querying Cant jobs.")?
}

#[derive(Debug, Clone)]
pub struct McpTarget(Route);

#[derive(Debug, Clone)]
enum Route {
    Control(control::Target),
    Legacy { pin: GuestPin, autostart: bool },
    Janet(durable::Client),
}

impl Default for McpTarget {
    fn default() -> Self {
        Self(Route::Legacy {
            pin: GuestPin::default(),
            autostart: true,
        })
    }
}

fn check_launch(launch: Option<std::ffi::OsString>) -> Result<(), String> {
    if launch.is_some() {
        return Err("A managed launch cannot be used for standalone MCP or REPL access.".into());
    }
    Ok(())
}

fn reject_managed_hints() -> Result<(), String> {
    if std::env::var_os("CANT_MCP_CWD").is_some() || std::env::var_os("CANT_REPL_GUEST").is_some() {
        return Err("Managed PsychoScript MCP requires its own launch binding.".into());
    }
    Ok(())
}

fn check_mcp_guest(guest: GuestId) -> Result<(), String> {
    match guest {
        GuestId::Lua | GuestId::Janet | GuestId::Monty => Ok(()),
        GuestId::PsychoScript => Err("PsychoScript MCP requires a managed launch.".into()),
    }
}

impl McpTarget {
    pub fn managed_guest(driver: &str, socket: &Path) -> Result<Self, String> {
        let target = managed::Target::from_env(driver, socket)?;
        Ok(Self(Route::Janet(durable::Client::managed(target))))
    }

    pub fn managed_guest_id(&self) -> Option<GuestId> {
        match &self.0 {
            Route::Janet(client) => client.managed_guest_id(),
            Route::Legacy { .. } | Route::Control(_) => None,
        }
    }

    pub fn agy() -> Result<Self, String> {
        Self::agy_for(GuestId::Janet)
    }

    pub fn agy_for(guest: GuestId) -> Result<Self, String> {
        reject_managed_hints()?;
        check_mcp_guest(guest)?;
        Ok(Self(Route::Janet(durable::Client::agy(guest)?)))
    }

    pub fn select(
        configured: GuestId,
        language: Option<GuestId>,
        session: Option<String>,
    ) -> Result<Self, String> {
        reject_managed_hints()?;
        check_launch(std::env::var_os("CANT_REPL_LAUNCH"))?;
        check_mcp_guest(configured)?;
        if let Some(guest) = language {
            check_mcp_guest(guest)?;
        }
        match (configured, language, session) {
            (GuestId::Janet, Some(GuestId::Monty), Some(_)) => {
                Err("MCP --language monty conflicts with configured Janet.".into())
            }
            (_, Some(guest), Some(sid)) => Ok(Self(Route::Janet(durable::Client::new(
                guest,
                Direct::new(sid)?,
            )?))),
            (guest, None, Some(sid)) => Ok(Self(Route::Janet(durable::Client::new(
                guest,
                Direct::new(sid)?,
            )?))),
            (GuestId::Lua, None, None) | (_, Some(GuestId::Lua), None) => {
                Err("Lua MCP requires an explicit --session.".into())
            }
            (_, Some(GuestId::Janet), None) => {
                Err("Janet MCP requires an explicit --session.".into())
            }
            (_, expected, None) => Ok(Self(Route::Legacy {
                pin: GuestPin::new(expected),
                autostart: configured == GuestId::Monty,
            })),
        }
    }
}

#[derive(Debug, Clone)]
pub struct McpOptions {
    pub target: McpTarget,
    pub disabled_namespaces: Vec<String>,
    pub worker_driver: String,
    pub enable_background_tool: bool,
}

impl McpOptions {
    fn background_enabled(&self) -> bool {
        self.enable_background_tool
            && !is_path_disabled(&["background".into()], &self.disabled_namespaces)
    }

    fn tools(&self, repl: Value) -> Vec<Value> {
        let mut tools = vec![
            repl,
            jobs_tool_entry(&self.disabled_namespaces, &self.worker_driver),
        ];
        if matches!(&self.target.0, Route::Janet(_)) {
            let jobs = &mut tools[1];
            jobs["inputSchema"]["properties"]
                .as_object_mut()
                .unwrap()
                .remove("allSessions");
            jobs["description"] = json!("List, tail or cancel Cant jobs for the current session.");
        }
        if self.background_enabled() {
            tools.push(background_tool_entry(&self.worker_driver));
        }
        tools
    }
}

impl Default for McpOptions {
    fn default() -> Self {
        Self {
            target: McpTarget::default(),
            disabled_namespaces: Vec::new(),
            worker_driver: "agy".into(),
            enable_background_tool: false,
        }
    }
}

fn request_id_key(id: &Value) -> Option<String> {
    match id {
        Value::String(s) => Some(format!("s:{s}")),
        Value::Number(n) => Some(format!("n:{n}")),
        _ => None,
    }
}

pub async fn run_mcp_stdio(socket_path: &Path, options: McpOptions) -> Result<(), String> {
    if std::env::var_os(SUB_LLM_ENV).is_some_and(|v| !v.is_empty()) {
        return Err(format!(
            "cant mcp is disabled inside a sub-LM process ({SUB_LLM_ENV} is set)."
        ));
    }
    run_mcp_io(
        tokio::io::stdin(),
        tokio::io::stdout(),
        socket_path,
        options,
    )
    .await
}

async fn run_mcp_io<R, W>(
    input: R,
    output: W,
    socket_path: &Path,
    options: McpOptions,
) -> Result<(), String>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    match &options.target.0 {
        Route::Control(_) => {}
        Route::Janet(client) => client.check_environment(&options.worker_driver, socket_path)?,
        Route::Legacy { .. } => {
            reject_managed_hints()?;
            check_launch(std::env::var_os("CANT_REPL_LAUNCH"))?;
        }
    }
    let mut reader = BufReader::new(input);
    let mut line = String::new();
    let output = std::sync::Arc::new(tokio::sync::Mutex::new(output));
    let socket_path = socket_path.to_path_buf();
    let options = std::sync::Arc::new(options);
    let fallback = matches!(options.target.0, Route::Legacy { .. }).then(|| {
        Arc::new((
            format!("mcp-{}", std::process::id()),
            std::env::current_dir()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_else(|_| "/tmp".into()),
        ))
    });
    let background = CancellationToken::new();
    let mut in_flight: tokio::task::JoinSet<Result<(), String>> = tokio::task::JoinSet::new();
    let in_flight_cancels: Arc<Mutex<HashMap<String, CancellationToken>>> =
        Arc::new(Mutex::new(HashMap::new()));

    loop {
        // Reap any completed tasks without blocking reads.
        while let Some(res) = in_flight.try_join_next() {
            if let Ok(Err(e)) = res {
                return Err(e);
            }
        }

        line.clear();
        let n = reader
            .read_line(&mut line)
            .await
            .map_err(|e| format!("MCP stdin error: {e}"))?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                });
                let mut out = output.lock().await;
                write_json_line(&mut *out, &err).await?;
                continue;
            }
        };

        if matches!(&options.target.0, Route::Janet(client)
            if matches!(msg["method"].as_str(), Some("tools/call" | "tools/list"))
            && !client.valid_envelope(trimmed, &msg))
        {
            let id = msg
                .get("id")
                .filter(|id| request_id_key(id).is_some())
                .cloned()
                .unwrap_or(Value::Null);
            let mut out = output.lock().await;
            write_json_line(
                &mut *out,
                &jsonrpc_error(id, -32602, "Invalid MCP envelope."),
            )
            .await?;
            continue;
        }

        if msg.get("method").and_then(Value::as_str) == Some("notifications/cancelled") {
            if let Some(key) = msg
                .get("params")
                .and_then(|p| p.get("requestId"))
                .and_then(request_id_key)
            {
                if let Some(tok) = in_flight_cancels.lock().unwrap().remove(&key) {
                    tok.cancel();
                }
            }
            continue;
        }

        let req_key = msg.get("id").and_then(request_id_key);
        let cancel = if msg["method"] == "tools/call" && msg["params"]["name"] == "background" {
            background.child_token()
        } else {
            CancellationToken::new()
        };
        if let Some(ref key) = req_key {
            in_flight_cancels
                .lock()
                .unwrap()
                .insert(key.clone(), cancel.clone());
        }

        let sock = socket_path.clone();
        let opts = std::sync::Arc::clone(&options);
        let fallback = fallback.clone();
        let out_handle = std::sync::Arc::clone(&output);
        let cancels = Arc::clone(&in_flight_cancels);
        in_flight.spawn(async move {
            let response = handle_mcp_request_with_cancel(
                &sock,
                &opts,
                fallback
                    .as_deref()
                    .map(|(sid, cwd)| (sid.as_str(), cwd.as_str())),
                &msg,
                cancel.clone(),
            )
            .await;
            if let Some(ref key) = req_key {
                cancels.lock().unwrap().remove(key);
            }
            if let Some(response) = response {
                let mut out = out_handle.lock().await;
                write_json_line(&mut *out, &response).await?;
            }
            Ok(())
        });
    }

    // EOF ends open-ended watches, but piped Janet REPL calls still get their replies.
    background.cancel();
    if matches!(options.target.0, Route::Legacy { .. }) {
        for (_, tok) in in_flight_cancels.lock().unwrap().drain() {
            tok.cancel();
        }
    }

    while let Some(res) = in_flight.join_next().await {
        if let Ok(Err(e)) = res {
            return Err(e);
        }
    }
    Ok(())
}

#[cfg(test)]
async fn handle_mcp_request(
    socket_path: &Path,
    options: &McpOptions,
    fallback_session: &str,
    fallback_cwd: &str,
    msg: &Value,
) -> Option<Value> {
    handle_mcp_request_with_cancel(
        socket_path,
        options,
        Some((fallback_session, fallback_cwd)),
        msg,
        CancellationToken::new(),
    )
    .await
}

async fn handle_mcp_request_with_cancel(
    socket_path: &Path,
    options: &McpOptions,
    fallback: Option<(&str, &str)>,
    msg: &Value,
    cancel: CancellationToken,
) -> Option<Value> {
    let id = msg.get("id")?.clone();
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let params = msg.get("params").cloned().unwrap_or(Value::Null);

    let endpoint = match &options.target.0 {
        Route::Control(client) => {
            return Some(
                client
                    .request(socket_path, options, id, method, params, cancel)
                    .await,
            )
        }
        Route::Legacy { pin, autostart } => Endpoint::Legacy {
            path: socket_path,
            pin,
            autostart: *autostart,
        },
        Route::Janet(client) => {
            return Some(match method {
                "initialize" => initialize(id, &params, false),
                "ping" => json!({"jsonrpc":"2.0", "id":id, "result":{}}),
                _ => {
                    client
                        .tool(socket_path, options, id, method, params, cancel)
                        .await
                }
            });
        }
    };
    let (fallback_session, fallback_cwd) = fallback?;
    let response = match method {
        "initialize" => initialize(id, &params, true),
        "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
        "tools/list" => {
            let language = match endpoint.language().await {
                Ok(guest) => guest,
                Err(message) => return Some(jsonrpc_error(id, -32603, &message)),
            };
            match endpoint
                .tagged(&DaemonRequest::ToolInfo {
                    language: language.into(),
                    disabled_namespaces: options.disabled_namespaces.clone(),
                    session_id: None,
                })
                .await
            {
                Ok(DaemonResponse::ToolInfo {
                    name,
                    description,
                    input_schema,
                }) => {
                    let tools = options.tools(build_tool_entry(
                        name,
                        description,
                        input_schema,
                        &options.worker_driver,
                    ));
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "tools": tools }
                    })
                }
                Ok(DaemonResponse::Error { message }) => jsonrpc_error(id, -32603, &message),
                Ok(_) => jsonrpc_error(id, -32603, "Unexpected daemon response for tools/list"),
                Err(e) => jsonrpc_error(id, -32603, &e),
            }
        }
        method if method.starts_with("resources/") => {
            statusline_resource(Some(endpoint), id, method, &params).await
        }
        "tools/call" => {
            let tool_name = params.get("name").and_then(Value::as_str).unwrap_or("");
            match tool_name {
                "repl" => {
                    let mut args = params
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let session_id = take_string_field(&mut args, "sessionId")
                        .or_else(|| codex_session(&params))
                        .unwrap_or_else(|| fallback_session.to_string());
                    let cwd = take_string_field(&mut args, "cwd")
                        .unwrap_or_else(|| fallback_cwd.to_string());
                    let language = match endpoint.language().await {
                        Ok(guest) => guest,
                        Err(message) => return Some(mcp_tool_result(id, message, true)),
                    };
                    if args
                        .as_object_mut()
                        .and_then(|args| args.remove("language"))
                        .is_some_and(|lang| lang != language)
                    {
                        return Some(mcp_tool_result(
                            id,
                            format!("This MCP process is pinned to language: {language}."),
                            true,
                        ));
                    }
                    let tool_summary = take_string_field(&mut args, "toolSummary");
                    strip_host_ui_fields(&mut args);

                    match serde_json::from_value::<ReplRequest>(args) {
                        Err(e) => mcp_tool_result(id, format!("Invalid repl arguments: {e}"), true),
                        Ok(mut request) => {
                            if let ReplRequest::Eval {
                                tool_summary: ref mut ts,
                                ..
                            } = request
                            {
                                if ts.is_none() {
                                    *ts = tool_summary;
                                }
                            }
                            let req = DaemonRequest::Repl {
                                key: WorkspaceKey {
                                    session_id,
                                    cwd,
                                    language: language.into(),
                                    disabled_namespaces: options.disabled_namespaces.clone(),
                                    worker_driver: options.worker_driver.clone(),
                                    env: forwarded_env(),
                                },
                                request,
                            };
                            repl_result(id, endpoint.tagged(&req).await)
                        }
                    }
                }
                "jobs" => {
                    let mut args = params
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let session_id = take_string_field(&mut args, "sessionId")
                        .or_else(|| codex_session(&params))
                        .unwrap_or_else(|| fallback_session.to_string());
                    let _ = take_string_field(&mut args, "cwd");
                    strip_host_ui_fields(&mut args);
                    handle_jobs_tool_call(endpoint, id, session_id, args).await
                }
                "background" => {
                    if !options.background_enabled() {
                        return Some(jsonrpc_error(id, -32602, "Unknown tool: background"));
                    }
                    let mut args = params
                        .get("arguments")
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    let session_id = take_string_field(&mut args, "sessionId")
                        .or_else(|| codex_session(&params))
                        .unwrap_or_else(|| fallback_session.to_string());
                    let cwd = take_string_field(&mut args, "cwd")
                        .unwrap_or_else(|| fallback_cwd.to_string());
                    strip_host_ui_fields(&mut args);
                    handle_background_tool_call(endpoint, id, session_id, cwd, args, cancel).await
                }
                _ => jsonrpc_error(id, -32602, &format!("Unknown tool: {tool_name}")),
            }
        }
        other => jsonrpc_error(id, -32601, &format!("Method not found: {other}")),
    };

    Some(response)
}

async fn statusline_resource(
    endpoint: Option<Endpoint<'_>>,
    id: Value,
    method: &str,
    params: &Value,
) -> Value {
    match method {
        "resources/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "resources": [
                    {
                        "name": "footer",
                        "uri": STATUSLINE_RESOURCE_URI,
                        "mimeType": "application/json"
                    }
                ]
            }
        }),
        "resources/templates/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "resourceTemplates": [] }
        }),
        "resources/read" => {
            let uri = params.get("uri").and_then(Value::as_str).unwrap_or("");
            if uri != STATUSLINE_RESOURCE_URI {
                jsonrpc_error(id, -32602, &format!("Unknown resource URI: {uri}"))
            } else {
                let state = params
                    .get("_meta")
                    .and_then(|m| m.get(STATUSLINE_META_KEY))
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let snapshot = match endpoint {
                    Some(endpoint) => query_cant_status_snapshot(endpoint, &state).await,
                    None => CantStatusSnapshot::default(),
                };
                let tree = render_statusline(&state, &snapshot);
                let text = serde_json::to_string(&tree).unwrap_or_else(|_| "null".into());
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "contents": [
                            {
                                "uri": STATUSLINE_RESOURCE_URI,
                                "mimeType": "application/json",
                                "text": text
                            }
                        ]
                    }
                })
            }
        }
        _ => jsonrpc_error(id, -32601, "Method not found"),
    }
}

fn initialize(id: Value, params: &Value, resources: bool) -> Value {
    let client_proto = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or(MCP_PROTOCOL_VERSION);
    let mut capabilities = json!({"tools":{"listChanged":false}});
    if resources {
        capabilities["resources"] = json!({});
    }
    json!({"jsonrpc":"2.0", "id":id, "result":{
        "protocolVersion":client_proto, "capabilities":capabilities,
        "serverInfo":{"name":"cant", "version":env!("CARGO_PKG_VERSION")}
    }})
}

fn repl_result(id: Value, reply: Result<DaemonResponse, String>) -> Value {
    match reply {
        Ok(DaemonResponse::Repl(reply)) => mcp_tool_result(id, reply.text, reply.is_error),
        Ok(DaemonResponse::Error { message }) => mcp_tool_result(id, message, true),
        Ok(_) => jsonrpc_error(id, -32603, "Unexpected daemon response"),
        Err(e) => mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
    }
}

fn mcp_tool_result(id: Value, text: String, is_error: bool) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": text }],
            "isError": is_error
        }
    })
}

async fn fetch_job_tail_response(
    endpoint: Endpoint<'_>,
    id: Value,
    session_id: &str,
    job_id: &str,
    max_bytes: usize,
    completion: Option<&cant_protocol::daemon::CompletionNotice>,
) -> Value {
    let req = DaemonRequest::JobTail {
        id: job_id.to_string(),
        max_bytes,
        session_id: Some(session_id.to_string()),
    };
    match endpoint.send(&req).await {
        Ok(DaemonResponse::JobTail {
            id: jid,
            kind,
            status,
            output,
            summary,
        }) => {
            let is_err = !matches!(status.as_str(), "succeeded" | "completed");
            let tail = format_job_tail(summary.as_ref(), &jid, &kind, &status, &output);
            let text = match completion {
                Some(n) => format!(
                    "{}\n\n{tail}",
                    format_watched_notices(std::slice::from_ref(n), &[])
                ),
                None => tail,
            };
            mcp_tool_result(id, text, is_err)
        }
        Ok(DaemonResponse::Error { message }) => mcp_tool_result(id, message, true),
        Ok(_) => jsonrpc_error(id, -32603, "Unexpected daemon response"),
        Err(e) => mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
    }
}

fn resolve_background_workdir(session_cwd: &str, workdir: Option<&str>) -> Result<String, String> {
    let Some(raw) = workdir else {
        return Ok(session_cwd.to_owned());
    };
    if raw.trim().is_empty() || raw.contains('\0') || raw.len() > 4096 {
        return Err("Invalid background workdir: expected a non-empty directory path.".into());
    }
    let candidate = if Path::new(raw).is_absolute() {
        std::path::PathBuf::from(raw)
    } else {
        Path::new(session_cwd).join(raw)
    };
    let canonical = std::fs::canonicalize(&candidate)
        .map_err(|e| format!("Invalid background workdir '{raw}': {e}"))?;
    if !canonical.is_dir() {
        return Err(format!(
            "Invalid background workdir '{raw}': path is not a directory."
        ));
    }
    let resolved = canonical
        .into_os_string()
        .into_string()
        .map_err(|_| format!("Invalid background workdir '{raw}': path is not valid UTF-8."))?;
    if resolved.len() > 4096 {
        return Err(format!(
            "Invalid background workdir '{raw}': path too long."
        ));
    }
    Ok(resolved)
}

async fn handle_background_tool_call(
    endpoint: Endpoint<'_>,
    id: Value,
    session_id: String,
    cwd: String,
    args: Value,
    cancel: CancellationToken,
) -> Value {
    let req = match BackgroundToolRequest::from_value(args) {
        Ok(r) => r,
        Err(e) => return mcp_tool_result(id, format!("Invalid background arguments: {e}"), true),
    };

    match req {
        BackgroundToolRequest::Run {
            script,
            args,
            env,
            workdir,
            max_bytes,
        } => {
            let run_cwd = match resolve_background_workdir(&cwd, workdir.as_deref()) {
                Ok(dir) => dir,
                Err(e) => return mcp_tool_result(id, e, true),
            };
            let max_bytes = max_bytes
                .map(|n| n.clamp(256, crate::jobs::MAX_OUTPUT_REPLY_BYTES))
                .unwrap_or(DEFAULT_TAIL_BYTES);

            // Subscribe before spawning so fast-exiting commands cannot race ahead of the waiter.
            let mut sub = match endpoint.subscribe(&session_id, false, &cancel).await {
                Ok(sub) => sub,
                Err(e) => return mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            };

            let mut merged_env = forwarded_env();
            merged_env.extend(env);
            let start_req = DaemonRequest::StartScriptJob {
                session_id: session_id.clone(),
                cwd: run_cwd,
                script,
                args,
                env: merged_env,
                // The MCP call itself wakes the host with the result; avoid duplicate hook notices.
                notify: "off".into(),
            };
            let job_id = match endpoint.before_cancel(&start_req, &cancel).await {
                Ok(DaemonResponse::ScriptJobStarted { job, .. }) => job.id,
                Ok(DaemonResponse::Error { message }) => return mcp_tool_result(id, message, true),
                Ok(_) => return jsonrpc_error(id, -32603, "Unexpected daemon response"),
                Err(e) => return mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            };

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        let result = endpoint.if_running(&DaemonRequest::CancelJob {
                            id: job_id.clone(), session_id: Some(session_id.clone()),
                        }).await;
                        let message = if matches!(result, Ok(Some(DaemonResponse::Ok))) {
                            format!("Cancelled background job `{job_id}`.")
                        } else {
                            format!("Could not confirm cancellation of background job `{job_id}`.")
                        };
                        return mcp_tool_result(id, message, true);
                    }
                    ev = sub.next_event() => match ev {
                        Ok(Some(DaemonEvent::JobUpdated { job }))
                            if job.id == job_id && !is_active_status(&job.status) =>
                        {
                            break;
                        }
                        Ok(Some(_)) => continue,
                        Ok(None) => {
                            return mcp_tool_result(
                                id,
                                format!("Cant daemon closed connection while waiting for `{job_id}`."),
                                true,
                            );
                        }
                        Err(e) => {
                            return mcp_tool_result(id, format!("Cant daemon error: {e}"), true);
                        }
                    }
                }
            }

            drop(sub);
            fetch_job_tail_response(endpoint, id, &session_id, &job_id, max_bytes, None).await
        }
        BackgroundToolRequest::Watch {
            id: Some(job_id),
            channels: _,
            max_bytes,
        } => {
            let max_bytes = max_bytes
                .map(|n| n.clamp(256, crate::jobs::MAX_OUTPUT_REPLY_BYTES))
                .unwrap_or(DEFAULT_TAIL_BYTES);

            let mut sub = match endpoint.subscribe(&session_id, false, &cancel).await {
                Ok(sub) => sub,
                Err(e) => return mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            };

            let tail_req = DaemonRequest::JobTail {
                id: job_id.clone(),
                max_bytes,
                session_id: Some(session_id.clone()),
            };
            match endpoint.send(&tail_req).await {
                Ok(DaemonResponse::JobTail {
                    id: jid,
                    kind,
                    status,
                    output,
                    summary,
                }) if !is_active_status(&status) => {
                    let is_err = !matches!(status.as_str(), "succeeded" | "completed");
                    return mcp_tool_result(
                        id,
                        format_job_tail(summary.as_ref(), &jid, &kind, &status, &output),
                        is_err,
                    );
                }
                Ok(DaemonResponse::JobTail { .. }) => {}
                Ok(DaemonResponse::Error { message }) => return mcp_tool_result(id, message, true),
                Ok(_) => return jsonrpc_error(id, -32603, "Unexpected daemon response"),
                Err(e) => return mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            }

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return mcp_tool_result(
                            id,
                            format!("Stopped watching job `{job_id}`."),
                            false,
                        );
                    }
                    ev = sub.next_event() => match ev {
                        Ok(Some(DaemonEvent::JobUpdated { job }))
                            if job.id == job_id && !is_active_status(&job.status) =>
                        {
                            break;
                        }
                        Ok(Some(_)) => continue,
                        Ok(None) => {
                            return mcp_tool_result(
                                id,
                                format!("Cant daemon closed connection while watching `{job_id}`."),
                                true,
                            );
                        }
                        Err(e) => {
                            return mcp_tool_result(id, format!("Cant daemon error: {e}"), true);
                        }
                    }
                }
            }

            drop(sub);
            fetch_job_tail_response(endpoint, id, &session_id, &job_id, max_bytes, None).await
        }
        BackgroundToolRequest::Watch {
            id: None,
            channels,
            max_bytes,
        } => {
            let max_bytes = max_bytes
                .map(|n| n.clamp(256, crate::jobs::MAX_OUTPUT_REPLY_BYTES))
                .unwrap_or(DEFAULT_TAIL_BYTES);

            if channels {
                let drain_req = DaemonRequest::DrainNotices {
                    session_id: session_id.clone(),
                    include_passive: false,
                    cwd: Some(cwd.clone()),
                    harness: Some(infer_harness(&session_id)),
                };
                match endpoint.before_cancel(&drain_req, &cancel).await {
                    Ok(DaemonResponse::Notices {
                        notices,
                        channel_messages,
                    }) => {
                        if !notices.is_empty() || !channel_messages.is_empty() {
                            return mcp_tool_result(
                                id,
                                format_watched_notices(&notices, &channel_messages),
                                false,
                            );
                        }
                    }
                    Ok(DaemonResponse::Error { message }) | Err(message) => {
                        return mcp_tool_result(id, message, true)
                    }
                    _ => return jsonrpc_error(id, -32603, "Unexpected daemon response"),
                }
            }

            let mut sub = match endpoint.subscribe(&session_id, channels, &cancel).await {
                Ok(sub) => sub,
                Err(e) => return mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            };

            if !channels {
                let list_req = DaemonRequest::ListJobs {
                    session_id: Some(session_id.clone()),
                };
                match endpoint.send(&list_req).await {
                    Ok(DaemonResponse::Jobs { jobs }) => {
                        if !jobs.iter().any(|j| is_active_status(&j.status)) {
                            return mcp_tool_result(
                                id,
                                "No active background jobs to watch.".into(),
                                false,
                            );
                        }
                    }
                    Ok(DaemonResponse::Error { message }) | Err(message) => {
                        return mcp_tool_result(id, message, true)
                    }
                    _ => return jsonrpc_error(id, -32603, "Unexpected daemon response"),
                }
            }

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return mcp_tool_result(
                            id,
                            "Stopped watching Cant background events.".into(),
                            false,
                        );
                    }
                    ev = sub.next_event() => match ev {
                        Ok(Some(DaemonEvent::ChannelMessage { notice })) if channels => {
                            return mcp_tool_result(
                                id,
                                format_watched_notices(&[], &[notice]),
                                false,
                            );
                        }
                        Ok(Some(DaemonEvent::JobCompleted { notice }))
                            if notice.notify == "active" =>
                        {
                            drop(sub);
                            return fetch_job_tail_response(
                                endpoint,
                                id,
                                &session_id,
                                &notice.job_id,
                                max_bytes,
                                Some(&notice),
                            )
                            .await;
                        }
                        Ok(Some(_)) => continue,
                        Ok(None) => {
                            return mcp_tool_result(
                                id,
                                "Cant daemon closed connection while watching background events."
                                    .into(),
                                true,
                            );
                        }
                        Err(e) => {
                            return mcp_tool_result(id, format!("Cant daemon error: {e}"), true);
                        }
                    }
                }
            }
        }
    }
}

fn enrich_cross_session_hint(
    endpoint: Endpoint<'_>,
    message: String,
    all_sessions: bool,
) -> String {
    if matches!(endpoint, Endpoint::Legacy { .. })
        && !all_sessions
        && message.contains("belongs to another session")
    {
        format!("{message} Pass allSessions: true to access jobs from other sessions.")
    } else {
        message
    }
}

async fn handle_jobs_tool_call(
    endpoint: Endpoint<'_>,
    id: Value,
    session_id: String,
    args: Value,
) -> Value {
    let req = match JobsToolRequest::from_value(args) {
        Ok(r) => r,
        Err(e) => return mcp_tool_result(id, format!("Invalid jobs arguments: {e}"), true),
    };

    match req {
        JobsToolRequest::List {
            active_only,
            kind,
            all_sessions,
        } => {
            let session_filter = (!all_sessions).then_some(session_id.clone());
            let jobs_req = DaemonRequest::ListJobs {
                session_id: session_filter.clone(),
            };
            let ws_req = DaemonRequest::ListWorkspaces;
            let (jobs_res, ws_res) =
                tokio::join!(endpoint.if_running(&jobs_req), endpoint.if_running(&ws_req));
            let jobs = match jobs_res {
                Ok(None) => {
                    return mcp_tool_result(
                        id,
                        "Cant daemon is not running (no active workspaces or jobs).".into(),
                        false,
                    );
                }
                Ok(Some(DaemonResponse::Jobs { jobs })) => jobs,
                Ok(Some(DaemonResponse::Error { message })) => {
                    return mcp_tool_result(id, message, true);
                }
                Ok(Some(_)) => return jsonrpc_error(id, -32603, "Unexpected daemon response"),
                Err(e) => return mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            };
            let workspaces = match ws_res {
                Ok(Some(DaemonResponse::Workspaces { workspaces })) => workspaces,
                _ => Vec::new(),
            };
            let text = format_status_markdown(
                &workspaces,
                &jobs,
                session_filter.as_deref(),
                active_only,
                kind,
            );
            mcp_tool_result(id, text, false)
        }
        JobsToolRequest::Tail {
            id: job_id,
            max_bytes,
            all_sessions,
        } => {
            let session_filter = (!all_sessions).then_some(session_id);
            let max_bytes = max_bytes
                .map(|n| n.clamp(256, crate::jobs::MAX_OUTPUT_REPLY_BYTES))
                .unwrap_or(DEFAULT_TAIL_BYTES);
            let req = DaemonRequest::JobTail {
                id: job_id,
                max_bytes,
                session_id: session_filter,
            };
            match endpoint.if_running(&req).await {
                Ok(None) => mcp_tool_result(
                    id,
                    "Cant daemon is not running (no active jobs).".into(),
                    true,
                ),
                Ok(Some(DaemonResponse::JobTail {
                    id: jid,
                    kind,
                    status,
                    output,
                    summary,
                })) => mcp_tool_result(
                    id,
                    format_job_tail(summary.as_ref(), &jid, &kind, &status, &output),
                    false,
                ),
                Ok(Some(DaemonResponse::Error { message })) => mcp_tool_result(
                    id,
                    enrich_cross_session_hint(endpoint, message, all_sessions),
                    true,
                ),
                Ok(Some(_)) => jsonrpc_error(id, -32603, "Unexpected daemon response"),
                Err(e) => mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            }
        }
        JobsToolRequest::Cancel {
            id: job_id,
            all_sessions,
        } => {
            let session_filter = (!all_sessions).then_some(session_id);
            let req = DaemonRequest::CancelJob {
                id: job_id.clone(),
                session_id: session_filter,
            };
            match endpoint.if_running(&req).await {
                Ok(None) => mcp_tool_result(
                    id,
                    "Cant daemon is not running (no active jobs to cancel).".into(),
                    true,
                ),
                Ok(Some(DaemonResponse::Ok)) => {
                    mcp_tool_result(id, format!("Cancelled job `{job_id}`."), false)
                }
                Ok(Some(DaemonResponse::Error { message })) => mcp_tool_result(
                    id,
                    enrich_cross_session_hint(endpoint, message, all_sessions),
                    true,
                ),
                Ok(Some(_)) => jsonrpc_error(id, -32603, "Unexpected daemon response"),
                Err(e) => mcp_tool_result(id, format!("Cant daemon error: {e}"), true),
            }
        }
    }
}

fn build_tool_entry(
    name: String,
    description: String,
    mut input_schema: Value,
    worker_driver: &str,
) -> Value {
    if worker_driver == "codex" {
        json!({
            "name": name,
            "title": "Cant",
            "description": description,
            "inputSchema": input_schema,
            "_meta": {
                "openai/ui": {
                    "entrypoints": [
                        { "type": "statusline", "resourceUri": STATUSLINE_RESOURCE_URI }
                    ]
                }
            }
        })
    } else {
        if worker_driver == "agy" {
            if let Some(props) = input_schema
                .get_mut("properties")
                .and_then(Value::as_object_mut)
            {
                props.entry("toolSummary".to_string()).or_insert_with(|| {
                    json!({
                        "type": "string",
                        "description": "Brief 2-5 word noun phrase summarizing this REPL step (e.g. 'Read adapter configs', 'Run unit tests')."
                    })
                });
            }
        }
        json!({
            "name": name,
            "title": "Cant REPL",
            "description": description,
            "inputSchema": input_schema
        })
    }
}

async fn query_cant_status_snapshot(endpoint: Endpoint<'_>, state: &Value) -> CantStatusSnapshot {
    let Some(session_id) = codex_statusline_session(state) else {
        return CantStatusSnapshot::default();
    };
    let jobs_req = DaemonRequest::ListJobs {
        session_id: Some(session_id.clone()),
    };
    let ws_req = DaemonRequest::ListWorkspaces;
    let jobs_fut = endpoint.if_running(&jobs_req);
    let ws_fut = endpoint.if_running(&ws_req);

    let (jobs_res, ws_res) = match tokio::time::timeout(STATUSLINE_QUERY_TIMEOUT, async {
        tokio::join!(jobs_fut, ws_fut)
    })
    .await
    {
        Ok(pair) => pair,
        Err(_) => return CantStatusSnapshot::default(),
    };

    let jobs = match jobs_res {
        Ok(Some(DaemonResponse::Jobs { jobs })) => jobs,
        _ => Vec::new(),
    };
    let workspace = match ws_res {
        Ok(Some(DaemonResponse::Workspaces { workspaces })) => {
            workspaces.into_iter().find(|w| w.session_id == session_id)
        }
        _ => None,
    };

    CantStatusSnapshot { workspace, jobs }
}

// Codex sends this per tools/call; a single stdio transport is not necessarily
// one conversation. Other MCP clients keep the existing process-scoped fallback.
fn codex_session(params: &Value) -> Option<String> {
    let meta = params.pointer("/_meta/x-codex-turn-metadata")?;
    let decoded;
    let meta = if let Some(s) = meta.as_str() {
        decoded = serde_json::from_str::<Value>(s).ok()?;
        &decoded
    } else {
        meta
    };
    let thread = meta.get("thread_id")?.as_str()?.trim();
    (!thread.is_empty()).then(|| format!("codex-{thread}"))
}

const AGY_HOST_UI_FIELDS: &[&str] = &[
    "toolSummary",
    "toolAction",
    "explanation",
    "waitForPreviousTools",
];

/// Strip host-injected UI metadata keys before deserializing typed tool requests.
fn strip_host_ui_fields(value: &mut Value) {
    if let Some(map) = value.as_object_mut() {
        for key in AGY_HOST_UI_FIELDS {
            map.remove(*key);
        }
    }
}

fn take_string_field(value: &mut Value, key: &str) -> Option<String> {
    value
        .as_object_mut()
        .and_then(|map| map.remove(key))
        .and_then(|v| v.as_str().map(ToString::to_string))
        .filter(|s| !s.trim().is_empty())
}

fn jsonrpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message }
    })
}

async fn write_json_line<W: tokio::io::AsyncWrite + Unpin>(
    stdout: &mut W,
    value: &Value,
) -> Result<(), String> {
    let mut encoded = serde_json::to_string(value).map_err(|e| e.to_string())?;
    encoded.push('\n');
    stdout
        .write_all(encoded.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stdout.flush().await.map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    mod guarded;
    use super::*;
    use crate::daemon::{run_daemon, send_daemon_request};
    use crate::repl::ReplManager;
    use std::path::PathBuf;

    #[test]
    fn codex_tool_entry_advertises_statusline_entrypoint_only_for_codex_driver() {
        let codex_tool = build_tool_entry(
            "repl".into(),
            "desc".into(),
            json!({"type": "object"}),
            "codex",
        );
        assert_eq!(codex_tool["title"], "Cant");
        let entry = &codex_tool["_meta"]["openai/ui"]["entrypoints"][0];
        assert_eq!(entry["type"], "statusline");
        assert_eq!(
            entry["resourceUri"],
            crate::statusline::STATUSLINE_RESOURCE_URI
        );

        let agy_tool = build_tool_entry(
            "repl".into(),
            "desc".into(),
            json!({"type": "object"}),
            "agy",
        );
        assert!(agy_tool.get("_meta").is_none());
    }

    #[tokio::test]
    async fn initialize_and_resources_methods_serve_codex_statusline_contract() {
        let missing_sock = PathBuf::from("/tmp/cant-nonexistent-test-statusline.sock");
        let opts = McpOptions {
            worker_driver: "codex".into(),
            ..McpOptions::default()
        };

        let init = handle_mcp_request(
            &missing_sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18"}}),
        )
        .await
        .unwrap();
        assert!(init["result"]["capabilities"]["resources"].is_object());

        let list = handle_mcp_request(
            &missing_sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({"jsonrpc": "2.0", "id": 2, "method": "resources/list", "params": {}}),
        )
        .await
        .unwrap();
        assert_eq!(
            list["result"]["resources"][0]["uri"],
            crate::statusline::STATUSLINE_RESOURCE_URI
        );

        let templates = handle_mcp_request(
            &missing_sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({"jsonrpc": "2.0", "id": 3, "method": "resources/templates/list", "params": {}}),
        )
        .await
        .unwrap();
        assert_eq!(templates["result"]["resourceTemplates"], json!([]));

        let read = handle_mcp_request(
            &missing_sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "resources/read",
                "params": {
                    "uri": crate::statusline::STATUSLINE_RESOURCE_URI,
                    "_meta": {
                        "com.openai/codex-statusline-state": {
                            "thread": {
                                "id": "t-123",
                                "model": { "display_name": "GPT-6.2" },
                                "workspace": { "cwd": "/repo/cant" }
                            }
                        }
                    }
                }
            }),
        )
        .await
        .unwrap();
        let item = &read["result"]["contents"][0];
        assert_eq!(item["uri"], crate::statusline::STATUSLINE_RESOURCE_URI);
        assert_eq!(item["mimeType"], "application/json");
        let parsed: Value = serde_json::from_str(item["text"].as_str().unwrap()).unwrap();
        assert_eq!(parsed["type"], "row");

        let bad_read = handle_mcp_request(
            &missing_sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({"jsonrpc": "2.0", "id": 5, "method": "resources/read", "params": {"uri": "ui://cant/unknown"}}),
        )
        .await
        .unwrap();
        assert_eq!(bad_read["error"]["code"], -32602);
    }

    #[test]
    fn codex_workspace_follows_the_thread_not_the_turn_or_mcp_process() {
        let session = |thread: &str, turn: &str| {
            codex_session(&json!({"_meta": {"x-codex-turn-metadata": {
                "thread_id": thread, "turn_id": turn
            }}}))
            .unwrap()
        };
        assert_eq!(session("a", "one"), session("a", "two"));
        assert_ne!(session("a", "one"), session("b", "one"));
        assert!(
            codex_session(&json!({"_meta":{"x-codex-turn-metadata":{"thread_id":""}}})).is_none()
        );
        assert!(codex_session(&json!({})).is_none());
    }

    #[tokio::test]
    async fn jobs_tool_does_not_autostart_daemon_when_not_running() {
        let dir = tempfile::tempdir().unwrap();
        let missing_sock = dir.path().join("missing.sock");
        let opts = McpOptions::default();

        let resp = handle_mcp_request(
            &missing_sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": {}
                }
            }),
        )
        .await
        .unwrap();

        assert_eq!(resp["result"]["isError"], false);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.to_ascii_lowercase().contains("not running")
                || text.to_ascii_lowercase().contains("no active"),
            "unexpected text: {text}"
        );
        assert!(
            !missing_sock.exists(),
            "jobs tool must not auto-start daemon"
        );
    }

    #[tokio::test]
    async fn mcp_exposes_jobs_tool_and_supports_list_tail_and_cancel() {
        use crate::jobs::agents::{DelegateJob, WorkerStatus};
        use crate::jobs::{JobTiming, NotifyMode};

        let manager = Arc::new(ReplManager::for_test_monty());
        let jobs = Arc::clone(manager.jobs());

        // Seed jobs across two sessions.
        jobs.delegates.lock().unwrap().insert(
            "del-a".into(),
            Arc::new(Mutex::new(DelegateJob {
                id: "del-a".into(),
                session_id: "sess-a".into(),
                name: "audit".into(),
                task: "Review repo".into(),
                cwd: PathBuf::from("/workspace/demo"),
                notify: NotifyMode::Active,
                status: WorkerStatus::Running,
                monitor: "analyzing module...\n".into(),
                timing: JobTiming::start(),
                cancel_token: CancellationToken::new(),
            })),
        );

        jobs.delegates.lock().unwrap().insert(
            "del-b".into(),
            Arc::new(Mutex::new(DelegateJob {
                id: "del-b".into(),
                session_id: "sess-b".into(),
                name: "other-review".into(),
                task: "Review other repo".into(),
                cwd: PathBuf::from("/workspace/other"),
                notify: NotifyMode::Active,
                status: WorkerStatus::Running,
                monitor: "other session log\n".into(),
                timing: JobTiming::start(),
                cancel_token: CancellationToken::new(),
            })),
        );

        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cant-test.sock");
        let sock_for_daemon = sock.clone();
        let daemon_handle = tokio::spawn(async move {
            let _ = run_daemon(&sock_for_daemon, manager).await;
        });

        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(sock.exists());

        let opts = McpOptions::default();

        // 1. tools/list advertises both repl and jobs.
        let listed = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
        )
        .await
        .unwrap();
        let tools = listed["result"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert!(names.contains(&"repl"));
        assert!(names.contains(&"jobs"));

        // 2. jobs with omitted op defaults to list scoped to sessionId.
        let list_a = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "jobs", "arguments": { "sessionId": "sess-a" } }
            }),
        )
        .await
        .unwrap();
        assert_eq!(list_a["result"]["isError"], false);
        let text_a = list_a["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text_a.contains("del-a"), "expected del-a in: {text_a}");
        assert!(
            !text_a.contains("del-b"),
            "did not expect del-b in: {text_a}"
        );

        // 3. list with allSessions: true includes both sessions.
        let list_all = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": { "op": "list", "allSessions": true, "sessionId": "sess-a" }
                }
            }),
        )
        .await
        .unwrap();
        let text_all = list_all["result"]["content"][0]["text"].as_str().unwrap();
        assert!(text_all.contains("del-a") && text_all.contains("del-b"));

        // 4. tail returns header + live node output for own session.
        let tail_a = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": { "op": "tail", "id": "del-a", "sessionId": "sess-a" }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(tail_a["result"]["isError"], false);
        let tail_text = tail_a["result"]["content"][0]["text"].as_str().unwrap();
        assert!(tail_text.contains("del-a"));
        assert!(tail_text.contains("audit"));
        assert!(tail_text.contains("analyzing module..."));

        // 5. cross-session tail & cancel blocked by default, allowed with allSessions: true.
        let cross_tail = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": { "op": "tail", "id": "del-b", "sessionId": "sess-a" }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(cross_tail["result"]["isError"], true);
        assert!(cross_tail["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("allSessions"));

        let cross_cancel = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": { "op": "cancel", "id": "del-b", "sessionId": "sess-a" }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(cross_cancel["result"]["isError"], true);
        assert_eq!(
            jobs.delegates.lock().unwrap()["del-b"]
                .lock()
                .unwrap()
                .status,
            WorkerStatus::Running
        );

        let override_cancel = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": {
                        "op": "cancel",
                        "id": "del-b",
                        "allSessions": true,
                        "sessionId": "sess-a"
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(override_cancel["result"]["isError"], false);
        assert_eq!(
            jobs.delegates.lock().unwrap()["del-b"]
                .lock()
                .unwrap()
                .status,
            WorkerStatus::Cancelled
        );

        // An operator peek and a denied read leave a failure outstanding;
        // only the owner's terminal MCP tail acknowledges it before a retry.
        jobs.delegates.lock().unwrap()["del-a"]
            .lock()
            .unwrap()
            .status = WorkerStatus::Failed("demo failure".into());
        let mut notice = cant_protocol::daemon::CompletionNotice {
            job_id: "del-a".into(),
            kind: "delegate".into(),
            name: "audit".into(),
            status: "failed".into(),
            notify: "active".into(),
            summary: "demo failure".into(),
            exit_code: None,
            log_hint: Some(crate::jobs::log_hint("del-a")),
            revision: None,
            finished_at_ms: Some(1),
        };
        jobs.push_notice("sess-a".into(), notice.clone());
        for (sid, all, denied) in [
            ("sess-b", false, true),
            ("sess-b", true, false),
            ("sess-a", false, false),
        ] {
            let reply=handle_mcp_request(&sock,&opts,"fallback",dir.path().to_str().unwrap(),&json!({"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"jobs","arguments":{"op":"tail","id":"del-a","sessionId":sid,"allSessions":all}}})).await.unwrap();
            assert_eq!(reply["result"]["isError"], denied);
            if sid != "sess-a" {
                let pending = jobs.drain_notices("sess-a", true);
                assert_eq!(pending.len(), 1);
                jobs.push_notice("sess-a".into(), pending[0].clone());
            }
        }
        notice.job_id = "retry".into();
        notice.status = "completed".into();
        notice.summary = "verified".into();
        jobs.push_notice("sess-a".into(), notice);
        let notices = jobs.drain_notices("sess-a", true);
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].job_id, "retry");

        let _ = send_daemon_request(&sock, &DaemonRequest::Shutdown).await;
        let _ = daemon_handle.await;
    }

    #[test]
    fn agy_tool_entry_sets_title_and_optional_tool_summary_without_affecting_codex() {
        let base_schema = || {
            json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["op"],
                "properties": {
                    "op": { "type": "string" }
                }
            })
        };

        let agy_tool = build_tool_entry("repl".into(), "desc".into(), base_schema(), "agy");
        assert_eq!(agy_tool["title"], "Cant REPL");
        assert_eq!(
            agy_tool["inputSchema"]["properties"]["toolSummary"]["type"],
            "string"
        );
        assert!(agy_tool.get("_meta").is_none());

        let codex_tool = build_tool_entry("repl".into(), "desc".into(), base_schema(), "codex");
        assert_eq!(codex_tool["title"], "Cant");
        assert!(codex_tool["inputSchema"]["properties"]
            .get("toolSummary")
            .is_none());
    }

    #[tokio::test]
    async fn mcp_repl_strips_agy_ui_fields_before_deserializing_request() {
        let manager = Arc::new(ReplManager::for_test_monty());

        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cant-agy-ui.sock");
        let sock_for_daemon = sock.clone();
        let daemon_handle = tokio::spawn(async move {
            let _ = run_daemon(&sock_for_daemon, manager).await;
        });
        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(sock.exists());

        let opts = McpOptions::default();
        let resp = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "repl",
                    "arguments": {
                        "op": "history",
                        "sessionId": "sess-ui",
                        "language": "monty",
                        "cwd": "/tmp",
                        "toolSummary": "Check recent history",
                        "toolAction": "Checking history",
                        "explanation": "Inspecting REPL history",
                        "waitForPreviousTools": false
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            resp["result"]["isError"], false,
            "unexpected response: {resp}"
        );

        let jobs_resp = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "jobs",
                    "arguments": {
                        "op": "list",
                        "sessionId": "sess-ui",
                        "cwd": "/tmp",
                        "toolSummary": "List active jobs",
                        "toolAction": "Listing jobs",
                        "explanation": "Inspecting workspace jobs",
                        "waitForPreviousTools": false
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            jobs_resp["result"]["isError"], false,
            "unexpected jobs response: {jobs_resp}"
        );

        let list_agy = handle_mcp_request(
            &sock,
            &opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/list",
                "params": {}
            }),
        )
        .await
        .unwrap();
        let agy_jobs = list_agy["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "jobs")
            .unwrap();
        assert_eq!(
            agy_jobs["inputSchema"]["properties"]["toolSummary"]["type"],
            "string"
        );

        let codex_opts = McpOptions {
            worker_driver: "codex".into(),
            ..McpOptions::default()
        };
        let list_codex = handle_mcp_request(
            &sock,
            &codex_opts,
            "fallback",
            "/tmp",
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/list",
                "params": {}
            }),
        )
        .await
        .unwrap();
        let codex_jobs = list_codex["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "jobs")
            .unwrap();
        assert!(codex_jobs["inputSchema"]["properties"]
            .get("toolSummary")
            .is_none());

        let _ = send_daemon_request(&sock, &DaemonRequest::Shutdown).await;
        let _ = daemon_handle.await;
    }

    async fn exchange(listener: &tokio::net::UnixListener, response: Value) -> Value {
        use crate::transport::client::test_http;
        let (mut stream, _) = listener.accept().await.unwrap();
        let req = test_http::read_http_rpc(&mut stream).await;
        test_http::write_http_json(&mut stream, &response).await;
        req
    }

    fn pong(languages: &[&str]) -> Value {
        json!({"type":"pong", "languages":languages, "version":"test", "pid":1, "drivers":[]})
    }

    #[tokio::test]
    async fn pin_requires_one_known_guest_and_honors_assertions() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("cant.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        for ids in [&[][..], &["janet", "monty"], &["python"], &["janet"]] {
            let pin = GuestPin::new(Some(GuestId::Monty));
            let (request, pinned) = tokio::join!(
                exchange(&listener, pong(ids)),
                pin.resolve(&socket, GuestId::Monty)
            );
            assert_eq!(request["type"], "ping");
            assert!(pinned.is_err(), "{ids:?}");
        }
    }

    #[tokio::test]
    async fn mcp_pins_help_and_calls_across_a_daemon_language_switch() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("cant.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let options = McpOptions::default();
        let server = async {
            assert_eq!(exchange(&listener, pong(&["monty"])).await["type"], "ping");
            let info = exchange(&listener, json!({"type":"tool_info", "name":"repl", "description":"Monty", "input_schema":{}})).await;
            assert_eq!(info["type"], "tool_info");
            assert_eq!(info["language"], "monty");
            // A replacement daemon rejects the old key. No retry or renegotiation.
            let call = exchange(
                &listener,
                json!({"type":"error", "message":"guest changed"}),
            )
            .await;
            assert_eq!(call["type"], "repl");
            assert_eq!(call["key"]["language"], "monty");
            assert_eq!(call["request"]["op"], "eval");
        };
        let client = async {
            let request = async |params: &Value| {
                handle_mcp_request(&socket, &options, "demo", "/workspace/demo", params)
                    .await
                    .unwrap()
            };
            let list = request(&json!({"jsonrpc":"2.0", "id":1, "method":"tools/list"})).await;
            assert_eq!(list["result"]["tools"][0]["description"], "Monty");
            let mut call = json!({"jsonrpc":"2.0", "id":2, "method":"tools/call", "params":{"name":"repl", "arguments":{"op":"eval", "code":"1 + 1"}}});
            for bad in [json!("janet"), json!(null), json!(42)] {
                call["params"]["arguments"]["language"] = bad;
                let err = request(&call).await;
                assert_eq!(err["result"]["isError"], true);
                assert!(err["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("pinned"));
            }
            call["params"]["arguments"]
                .as_object_mut()
                .unwrap()
                .remove("language");
            let err = request(&call).await;
            assert_eq!(err["result"]["content"][0]["text"], "guest changed");
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(server, client)
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn mcp_io_handles_concurrent_requests_without_head_of_line_blocking() {
        use std::sync::Arc;
        use tokio::net::UnixListener;
        use tokio::sync::Notify;

        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cant-conc.sock");
        let listener = UnixListener::bind(&sock).unwrap();
        let gate = Arc::new(Notify::new());
        let gate_srv = Arc::clone(&gate);

        let server = tokio::spawn(async move {
            // Both concurrent call-before-list requests share one ping.
            assert_eq!(exchange(&listener, pong(&["monty"])).await["type"], "ping");
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let g = Arc::clone(&gate_srv);
                tokio::spawn(async move {
                    use crate::transport::client::test_http::{read_http_rpc, write_http_json};
                    let mut stream = stream;
                    let req = read_http_rpc(&mut stream).await;
                    assert_eq!(req["key"]["language"], "monty");
                    let sid = req["key"]["sessionId"].as_str().unwrap_or("");
                    if sid == "s1" {
                        // s1 blocks until s2 arrives concurrently!
                        g.notified().await;
                    } else if sid == "s2" {
                        g.notify_one();
                    }
                    let resp = DaemonResponse::Repl(cant_protocol::daemon::ReplToolResponse {
                        text: "ok".into(),
                        is_error: false,
                        workspace_id: "ws".into(),
                        generation: 1,
                        submission_id: None,
                        status: "ok".into(),
                        raw_value: None,
                        completion_names: Vec::new(),
                    });
                    write_http_json(&mut stream, &serde_json::to_value(resp).unwrap()).await;
                });
            }
        });

        let (mut client_in, server_in) = tokio::io::duplex(4096);
        let (server_out, client_out) = tokio::io::duplex(4096);
        let sock_c = sock.clone();
        let mcp_task = tokio::spawn(async move {
            run_mcp_io(server_in, server_out, &sock_c, McpOptions::default()).await
        });

        let req1 = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"repl","arguments":{"op":"history","sessionId":"s1","cwd":"/tmp"}}});
        let req2 = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"repl","arguments":{"op":"history","sessionId":"s2","cwd":"/tmp"}}});
        let payload = format!("{}\n{}\n", req1, req2);
        client_in.write_all(payload.as_bytes()).await.unwrap();
        client_in.flush().await.unwrap();
        drop(client_in);

        let mut out_reader = BufReader::new(client_out);
        let mut ids = Vec::new();
        for _ in 0..2 {
            let mut line = String::new();
            let n = tokio::time::timeout(
                Duration::from_millis(500),
                out_reader.read_line(&mut line),
            )
            .await
            .expect(
                "head-of-line blocked: second MCP request could not run while first was in flight",
            )
            .unwrap();
            assert!(n > 0);
            let v: Value = serde_json::from_str(line.trim()).unwrap();
            assert_eq!(v["result"]["isError"], false, "unexpected MCP error: {v}");
            ids.push(v["id"].as_i64().unwrap());
        }
        ids.sort();
        assert_eq!(ids, vec![1, 2]);
        let _ = mcp_task.await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn mcp_background_tool_run_watch_and_cancel() {
        use cant_protocol::daemon::HarnessKind;

        let manager = Arc::new(ReplManager::for_test_monty());

        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("cant-bg-test.sock");
        let sock_for_daemon = sock.clone();
        let daemon_handle = tokio::spawn(async move {
            let _ = run_daemon(&sock_for_daemon, Arc::clone(&manager)).await;
        });
        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(sock.exists());

        let workdir = dir.path().to_string_lossy().into_owned();

        // 1. Default McpOptions omits `background`; enabling it with `background.start` disabled advertises it.
        let default_list = handle_mcp_request(
            &sock,
            &McpOptions::default(),
            "fallback",
            &workdir,
            &json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
        )
        .await
        .unwrap();
        let default_names: Vec<&str> = default_list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert!(!default_names.contains(&"background"));

        let agy_opts = McpOptions {
            target: McpTarget::default(),
            disabled_namespaces: vec!["background.start".into()],
            worker_driver: "agy".into(),
            enable_background_tool: true,
        };
        let agy_list = handle_mcp_request(
            &sock,
            &agy_opts,
            "fallback",
            &workdir,
            &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        )
        .await
        .unwrap();
        let agy_tools = agy_list["result"]["tools"].as_array().unwrap();
        let bg_tool = agy_tools
            .iter()
            .find(|t| t["name"] == "background")
            .expect("expected background tool in tools/list");
        assert_eq!(
            bg_tool["inputSchema"]["properties"]["toolSummary"]["type"],
            "string"
        );
        assert_eq!(
            bg_tool["inputSchema"]["properties"]["workdir"]["type"],
            "string"
        );

        // Disabling the entire `background` namespace hides the tool even if flag is set.
        let disabled_opts = McpOptions {
            disabled_namespaces: vec!["background".into()],
            enable_background_tool: true,
            ..McpOptions::default()
        };
        let disabled_list = handle_mcp_request(
            &sock,
            &disabled_opts,
            "fallback",
            &workdir,
            &json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}),
        )
        .await
        .unwrap();
        assert!(disabled_list["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["name"] != "background"));

        // 2. op='run' executes a command in the daemon, returns output, and leaves no duplicate hook notice.
        let run_ok = handle_mcp_request(
            &sock,
            &agy_opts,
            "fallback",
            &workdir,
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "background",
                    "arguments": {
                        "script": "sh",
                        "args": ["-c", "echo bg-hello"],
                        "sessionId": "agy-bg-1",
                        "cwd": workdir,
                        "toolSummary": "Echo hello"
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(run_ok["result"]["isError"], false, "resp={run_ok}");
        let ok_text = run_ok["result"]["content"][0]["text"].as_str().unwrap();
        assert!(ok_text.contains("bg-hello"), "unexpected text: {ok_text}");
        assert!(ok_text.contains("succeeded"), "unexpected text: {ok_text}");

        // 2b. op='run' with workdir runs in the target sibling directory (both absolute and relative).
        let sibling_dir = tempfile::tempdir().unwrap();
        let canonical_sibling = std::fs::canonicalize(sibling_dir.path())
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let run_workdir = handle_mcp_request(
            &sock,
            &agy_opts,
            "fallback",
            &workdir,
            &json!({
                "jsonrpc": "2.0",
                "id": 401,
                "method": "tools/call",
                "params": {
                    "name": "background",
                    "arguments": {
                        "op": "run",
                        "script": "pwd",
                        "sessionId": "agy-bg-1",
                        "cwd": workdir,
                        "workdir": sibling_dir.path().to_string_lossy()
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            run_workdir["result"]["isError"], false,
            "resp={run_workdir}"
        );
        let wd_text = run_workdir["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(
            wd_text.contains(&canonical_sibling),
            "expected pwd in sibling dir {canonical_sibling}, got: {wd_text}"
        );

        let sub_dir = Path::new(&workdir).join("nested-sub");
        std::fs::create_dir_all(&sub_dir).unwrap();
        let canonical_sub = std::fs::canonicalize(&sub_dir)
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let run_rel_workdir = handle_mcp_request(
            &sock,
            &agy_opts,
            "fallback",
            &workdir,
            &json!({
                "jsonrpc": "2.0",
                "id": 402,
                "method": "tools/call",
                "params": {
                    "name": "background",
                    "arguments": {
                        "op": "run",
                        "script": "pwd",
                        "sessionId": "agy-bg-1",
                        "cwd": workdir,
                        "workdir": "nested-sub"
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            run_rel_workdir["result"]["isError"], false,
            "resp={run_rel_workdir}"
        );
        let rel_text = run_rel_workdir["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(
            rel_text.contains(&canonical_sub),
            "expected pwd in relative subdir {canonical_sub}, got: {rel_text}"
        );

        // 2c. Invalid/non-string workdir rejects cleanly without starting a job.
        for bad_workdir in [json!(42), json!(""), json!("/nonexistent/cant-workdir-xyz")] {
            let bad_resp = handle_mcp_request(
                &sock,
                &agy_opts,
                "fallback",
                &workdir,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 403,
                    "method": "tools/call",
                    "params": {
                        "name": "background",
                        "arguments": {
                            "op": "run",
                            "script": "pwd",
                            "sessionId": "agy-bg-1",
                            "cwd": workdir,
                            "workdir": bad_workdir
                        }
                    }
                }),
            )
            .await
            .unwrap();
            assert_eq!(
                bad_resp["result"]["isError"], true,
                "expected error for workdir={bad_workdir}, got {bad_resp}"
            );
        }

        let drained = send_daemon_request(
            &sock,
            &DaemonRequest::DrainNotices {
                session_id: "agy-bg-1".into(),
                include_passive: true,
                cwd: Some(workdir.clone()),
                harness: Some(HarnessKind::Antigravity),
            },
        )
        .await
        .unwrap();
        match drained {
            DaemonResponse::Notices { notices, .. } => {
                assert!(
                    notices.is_empty(),
                    "expected no duplicate notices: {notices:?}"
                );
            }
            other => panic!("unexpected drain response: {other:?}"),
        }

        // 3. Failing script returns isError=true with tail output.
        let run_fail = handle_mcp_request(
            &sock,
            &agy_opts,
            "fallback",
            &workdir,
            &json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "background",
                    "arguments": {
                        "op": "run",
                        "script": "sh",
                        "args": ["-c", "echo bg-boom; exit 7"],
                        "sessionId": "agy-bg-1",
                        "cwd": workdir
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(run_fail["result"]["isError"], true, "resp={run_fail}");
        let fail_text = run_fail["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            fail_text.contains("bg-boom"),
            "unexpected text: {fail_text}"
        );

        // 4. notifications/cancelled cancels an in-flight op='run' job in the daemon.
        let (mut client_in, server_in) = tokio::io::duplex(4096);
        let (server_out, client_out) = tokio::io::duplex(4096);
        let sock_c = sock.clone();
        let opts_c = agy_opts.clone();
        let mcp_task =
            tokio::spawn(async move { run_mcp_io(server_in, server_out, &sock_c, opts_c).await });

        let start_sleep = json!({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "tools/call",
            "params": {
                "name": "background",
                "arguments": {
                    "op": "run",
                    "script": "sleep",
                    "args": ["30"],
                    "sessionId": "agy-cancel-1",
                    "cwd": workdir
                }
            }
        });
        client_in
            .write_all(format!("{start_sleep}\n").as_bytes())
            .await
            .unwrap();
        client_in.flush().await.unwrap();

        let mut sleep_job_id = None;
        for _ in 0..50 {
            if let Ok(DaemonResponse::Jobs { jobs }) = send_daemon_request(
                &sock,
                &DaemonRequest::ListJobs {
                    session_id: Some("agy-cancel-1".into()),
                },
            )
            .await
            {
                if let Some(j) = jobs.first() {
                    sleep_job_id = Some(j.id.clone());
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let sleep_job_id = sleep_job_id.expect("sleep job should have started");

        let cancel_notif = json!({
            "jsonrpc": "2.0",
            "method": "notifications/cancelled",
            "params": { "requestId": 42, "reason": "user killed task" }
        });
        client_in
            .write_all(format!("{cancel_notif}\n").as_bytes())
            .await
            .unwrap();
        client_in.flush().await.unwrap();

        let mut out_reader = BufReader::new(client_out);
        let mut resp_line = String::new();
        tokio::time::timeout(Duration::from_secs(3), out_reader.read_line(&mut resp_line))
            .await
            .expect("cancelled background call should return promptly")
            .unwrap();
        let cancel_resp: Value = serde_json::from_str(resp_line.trim()).unwrap();
        assert_eq!(cancel_resp["id"], 42);
        assert_eq!(cancel_resp["result"]["isError"], true);
        assert!(cancel_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&sleep_job_id));

        drop(client_in);
        let _ = mcp_task.await;

        let mut cancelled_in_daemon = false;
        for _ in 0..50 {
            if let Ok(DaemonResponse::JobTail { status, .. }) = send_daemon_request(
                &sock,
                &DaemonRequest::JobTail {
                    id: sleep_job_id.clone(),
                    max_bytes: 1024,
                    session_id: Some("agy-cancel-1".into()),
                },
            )
            .await
            {
                if status == "cancelled" {
                    cancelled_in_daemon = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            cancelled_in_daemon,
            "expected daemon script job to be cancelled"
        );

        // 5. op='watch' wakes when another peer sends a channel message.
        let _ = send_daemon_request(
            &sock,
            &DaemonRequest::DrainNotices {
                session_id: "agy-watch-1".into(),
                include_passive: true,
                cwd: Some(workdir.clone()),
                harness: Some(HarnessKind::Antigravity),
            },
        )
        .await
        .unwrap();

        let sock_watch = sock.clone();
        let opts_watch = agy_opts.clone();
        let workdir_watch = workdir.clone();
        let watch_task = tokio::spawn(async move {
            handle_mcp_request(
                &sock_watch,
                &opts_watch,
                "fallback",
                &workdir_watch,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "tools/call",
                    "params": {
                        "name": "background",
                        "arguments": {
                            "op": "watch",
                            "sessionId": "agy-watch-1",
                            "cwd": workdir_watch
                        }
                    }
                }),
            )
            .await
            .unwrap()
        });

        for _ in 0..50 {
            if let Ok(DaemonResponse::Peers { peers }) = send_daemon_request(
                &sock,
                &DaemonRequest::ListPeers {
                    include_stale: true,
                },
            )
            .await
            {
                if peers.iter().any(|p| {
                    p.id == "agy-watch-1"
                        && p.reachability == cant_protocol::daemon::PeerReachability::Push
                }) {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let _ = send_daemon_request(
            &sock,
            &DaemonRequest::ChannelSend {
                reply_capabilities: vec![],
                target: "agy-watch-1".into(),
                body: "wake up from peer".into(),
                session_id: Some("peer-sender".into()),
                handle: Some("pi-peer".into()),
                cwd: Some(workdir.clone()),
            },
        )
        .await
        .unwrap();

        let watch_resp = tokio::time::timeout(Duration::from_secs(3), watch_task)
            .await
            .expect("watch should wake on channel message")
            .unwrap();
        assert_eq!(watch_resp["result"]["isError"], false, "resp={watch_resp}");
        let watch_text = watch_resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            watch_text.contains("wake up from peer"),
            "unexpected watch text: {watch_text}"
        );

        let _ = send_daemon_request(&sock, &DaemonRequest::Shutdown).await;
        let _ = daemon_handle.await;
    }

    #[test]
    fn repl_request_threads_tool_summary_only_on_eval_and_remains_backwards_compatible() {
        let mut eval_args = json!({
            "op": "eval",
            "code": "(+ 1 2)",
            "toolSummary": "Add two numbers",
            "toolAction": "ignored-ui-field"
        });
        let tool_summary = take_string_field(&mut eval_args, "toolSummary");
        strip_host_ui_fields(&mut eval_args);
        let mut req = serde_json::from_value::<ReplRequest>(eval_args).unwrap();
        if let ReplRequest::Eval {
            tool_summary: ref mut ts,
            ..
        } = req
        {
            if ts.is_none() {
                *ts = tool_summary;
            }
        }
        match req {
            ReplRequest::Eval {
                code, tool_summary, ..
            } => {
                assert_eq!(code, "(+ 1 2)");
                assert_eq!(tool_summary.as_deref(), Some("Add two numbers"));
            }
            other => panic!("expected Eval, got {other:?}"),
        }

        // Legacy clients omitting toolSummary deserialize cleanly with None.
        let legacy: ReplRequest =
            serde_json::from_value(json!({"op": "eval", "code": "42"})).unwrap();
        match legacy {
            ReplRequest::Eval { tool_summary, .. } => assert_eq!(tool_summary, None),
            other => panic!("expected Eval, got {other:?}"),
        }

        // Non-Eval ops still strip toolSummary cleanly.
        let mut hist_args = json!({"op": "history", "toolSummary": "Inspect history"});
        let _ = take_string_field(&mut hist_args, "toolSummary");
        strip_host_ui_fields(&mut hist_args);
        assert!(matches!(
            serde_json::from_value::<ReplRequest>(hist_args).unwrap(),
            ReplRequest::History { .. }
        ));
    }
}
