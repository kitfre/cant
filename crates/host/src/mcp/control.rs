//! Native MCP uses the existing JSON-RPC loop, but never negotiates a guest
//! or auto-starts a daemon. Identity comes from the bridge, not tool arguments.
use super::*;
use cant_protocol::daemon::ReplLaunchId;

#[derive(Clone, Debug)]
pub(super) struct Target {
    session_id: Option<String>,
    launch: Option<ReplLaunchId>,
    cwd: Option<String>,
}

impl McpTarget {
    pub fn native(socket: &Path, session: Option<String>) -> Result<Self, String> {
        let env = |key| {
            std::env::var_os(key)
                .map(|v| v.into_string().map_err(|_| format!("Invalid {key}")))
                .transpose()
        };
        let launch = env("CANT_REPL_LAUNCH")?.map(ReplLaunchId);
        let worker = env("CANT_WORKER_SESSION_ID")?;
        let mut cwd = env("CANT_MCP_CWD")?;
        let agy_cwd = env("CANT_AGY_CWD")?;
        let session_id = if launch.is_some() {
            if std::env::var_os("CANT_SOCKET").is_some_and(|s| s != socket.as_os_str())
                || matches!((&session, &worker), (Some(a), Some(b)) if a != b)
                || matches!((&cwd, &agy_cwd), (Some(a), Some(b)) if a != b)
            {
                return Err("Conflicting managed control launch".into());
            }
            cwd = cwd.or(agy_cwd);
            session.or(worker)
        } else {
            if worker.is_some()
                || agy_cwd.is_some()
                || std::env::var_os("CANT_WORKER").is_some()
                || std::env::var_os("CANT_REPL_GUEST").is_some()
            {
                return Err("Managed control requires CANT_REPL_LAUNCH".into());
            }
            if cwd.is_none() {
                cwd = Some(
                    std::env::current_dir()
                        .map_err(|e| e.to_string())?
                        .to_string_lossy()
                        .into_owned(),
                );
            }
            Some(session.unwrap_or_else(|| format!("native-{}", std::process::id())))
        };
        Ok(Self(Route::Control(Target {
            session_id,
            launch,
            cwd,
        })))
    }
}

impl Target {
    pub(super) async fn request(
        &self,
        socket: &Path,
        options: &McpOptions,
        id: Value,
        method: &str,
        params: Value,
        cancel: CancellationToken,
    ) -> Value {
        let codex = options.worker_driver == "codex";
        let session_id = self.session_id.clone();
        let launch = self.launch.clone();
        let cwd = self.cwd.clone();
        let disabled_namespaces = options.disabled_namespaces.clone();
        let request = match method {
            "initialize" => return initialize(id, &params, codex),
            "ping" => return json!({"jsonrpc":"2.0","id":id,"result":{}}),
            m if codex && m.starts_with("resources/") => {
                return statusline_resource(None, id, method, &params).await
            }
            "tools/list" => DaemonRequest::ControlTools {
                session_id,
                launch,
                cwd,
                disabled_namespaces,
            },
            "tools/call" => {
                let Some(tool) = params["name"].as_str() else {
                    return jsonrpc_error(id, -32602, "Expected tool name");
                };
                let mut arguments = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                if options.worker_driver == "agy" {
                    strip_host_ui_fields(&mut arguments);
                }
                DaemonRequest::ControlCall {
                    session_id,
                    launch,
                    cwd,
                    disabled_namespaces,
                    tool: tool.into(),
                    arguments,
                }
            }
            _ => return jsonrpc_error(id, -32601, "Method not found"),
        };
        let result = tokio::select! {
            _ = cancel.cancelled() => return jsonrpc_error(id, -32800, "Request cancelled"),
            response = send_daemon_request_if_running(socket, &request) => response,
        };
        let message = match result {
            Ok(Some(DaemonResponse::ControlTools { tools })) => {
                let tools = tools.into_iter().enumerate().map(|(i, t)| {
                    if codex && i == 0 {
                        build_tool_entry(t.name, t.description, t.input_schema, "codex")
                    } else {
                        json!({"name":t.name,"description":t.description,"inputSchema":t.input_schema})
                    }
                }).collect::<Vec<_>>();
                return json!({"jsonrpc":"2.0","id":id,"result":{"tools":tools}});
            }
            Ok(Some(DaemonResponse::ControlCall { ok, value, error })) => {
                let body = if ok {
                    value.unwrap_or(Value::Null)
                } else {
                    json!({"error":error})
                };
                return mcp_tool_result(id, body.to_string(), !ok);
            }
            Ok(Some(DaemonResponse::Error { message })) | Err(message) => message,
            Ok(None) => "Cant daemon is not running".into(),
            _ => "Unexpected control response".into(),
        };
        jsonrpc_error(id, -32603, &message)
    }
}
