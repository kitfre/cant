//! A managed MCP process is bound to one launch. Neither the
//! schema hint nor the MCP caller can authorize it; the daemon checks each op.
use super::*;
use cant_protocol::daemon::ReplLaunchId;
use std::ffi::OsString;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct Target {
    pub driver: &'static str,
    pub guest: GuestId,
    socket: OsString,
    session_id: String,
    cwd: String,
    pub launch: ReplLaunchId,
}

impl Target {
    pub(super) fn from_env(driver: &str, socket: &Path) -> Result<Self, String> {
        Self::select(driver, socket, |key| std::env::var_os(key))
    }

    fn select(
        driver: &str,
        socket: &Path,
        get: impl Fn(&str) -> Option<OsString>,
    ) -> Result<Self, String> {
        const INVALID: &str = "Invalid managed MCP launch.";
        let driver = match driver {
            "agy" => "agy",
            "codex" => "codex",
            _ => return Err(INVALID.into()),
        };
        let required = |key| get(key).and_then(|s| s.into_string().ok()).ok_or(INVALID);
        let session_id = required("CANT_WORKER_SESSION_ID")?;
        let cwd = required("CANT_MCP_CWD")?;
        let launch = required("CANT_REPL_LAUNCH")?;
        let uuid = uuid::Uuid::parse_str(&launch).map_err(|_| INVALID)?;
        let guest = match required("CANT_REPL_GUEST")?.as_str() {
            "psychoscript" => GuestId::PsychoScript,
            "lua" => GuestId::Lua,
            "monty" if driver == "agy" => GuestId::Monty,
            _ => return Err(INVALID.into()),
        };
        if required("CANT_WORKER")? != "1"
            || !socket.is_absolute()
            || get("CANT_SOCKET").as_deref() != Some(socket.as_os_str())
            || [
                "CANT_AGY_CWD",
                "CANT_WORKER_TURNS",
                "CANT_SESSION_ID",
                "CANT_CHANNEL",
            ]
            .iter()
            .any(|key| get(key).is_some())
            || (driver == "agy" && get("CODEX_THREAD_ID").is_some())
            || session_id.is_empty()
            || session_id.trim() != session_id
            || session_id.len() > 512
            || session_id.chars().any(char::is_control)
            || !Path::new(&cwd).is_absolute()
            || cwd.len() > 4096
            || cwd.contains('\0')
            || uuid.to_string() != launch
            || uuid.get_version_num() != 4
            || uuid.get_variant() != uuid::Variant::RFC4122
        {
            return Err(INVALID.into());
        }
        Ok(Self {
            driver,
            guest,
            socket: socket.as_os_str().to_owned(),
            session_id,
            cwd,
            launch: ReplLaunchId(launch),
        })
    }

    pub(super) fn check(&self) -> DaemonRequest {
        DaemonRequest::CheckManagedLaunchV1 {
            driver: self.driver.into(),
            session_id: self.session_id.clone(),
            cwd: self.cwd.clone(),
            launch: self.launch.clone(),
        }
    }

    pub(super) fn scope(&self, args: &mut Value) -> Option<(String, String)> {
        if self.driver == "agy" {
            strip_host_ui_fields(args);
        }
        let fields = args.as_object_mut()?;
        for (name, expected) in [
            ("language", self.guest.as_str()),
            ("sessionId", self.session_id.as_str()),
            ("cwd", self.cwd.as_str()),
        ] {
            if fields
                .remove(name)
                .is_some_and(|v| v.as_str() != Some(expected))
            {
                return None;
            }
        }
        if fields.contains_key("toolSummary") {
            return None;
        }
        Some((self.session_id.clone(), self.cwd.clone()))
    }
}

fn job_enabled(disabled: &[String], op: &str) -> bool {
    !is_path_disabled(&["jobs".into(), op.into()], disabled)
}

// The shared jobs parser tolerates extra fields and allSessions for legacy
// callers. Neither routing overrides nor a wider scope exist on this bridge.
pub(super) fn valid_jobs(args: &Value, disabled: &[String]) -> bool {
    args.as_object().is_some_and(|fields| {
        fields.keys().all(|key| {
            matches!(
                key.as_str(),
                "op" | "id" | "kind" | "activeOnly" | "maxBytes"
            )
        }) && job_enabled(disabled, args["op"].as_str().unwrap_or("list"))
    })
}

// Managed room posts arrive as turns, not ChannelMessage events. Don't let
// the shared parser default an empty call to an indefinite unkeyed watch.
pub(super) fn valid_background(args: &Value) -> bool {
    if args.get("channels").is_some() {
        return false;
    }
    if args["script"].is_string() {
        return args.get("op").is_none_or(|op| op == "run");
    }
    args["id"].as_str().is_some_and(|id| !id.trim().is_empty())
}

pub(super) fn tools(options: &McpOptions, repl: Value) -> Vec<Value> {
    let mut tools = options.tools(repl);
    tools.retain_mut(|tool| {
        if tool["name"] == "repl" {
            return true;
        }
        let jobs = tool["name"] == "jobs";
        let props = tool["inputSchema"]["properties"].as_object_mut().unwrap();
        props.remove("sessionId");
        props.remove("cwd");
        if jobs {
            let ops = props["op"]["enum"].as_array_mut().unwrap();
            ops.retain(|op| job_enabled(&options.disabled_namespaces, op.as_str().unwrap()));
            return !ops.is_empty();
        }
        props.remove("channels");
        props["op"]["description"] = json!("Run a script (default with script) or watch a job by id.");
        props["id"]["description"] = json!("Existing Cant job ID (required for watch).");
        if let Some(summary) = props.get_mut("toolSummary") {
            summary["description"] = json!("Brief summary of the background task.");
        }
        tool["description"] = json!("Run a background command or watch an existing job by id. Returns status and bounded output on completion. Room messages arrive as managed turns.");
        true
    });
    tools
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::{UnixListener, UnixStream};

    const LAUNCH: &str = "12345678-90ab-4cde-8123-456789abcdef";

    fn env(socket: &Path, key: &str) -> Option<OsString> {
        Some(match key {
            "CANT_SOCKET" => socket.as_os_str().to_owned(),
            "CANT_REPL_GUEST" => "psychoscript".into(),
            "CANT_WORKER" => "1".into(),
            "CANT_WORKER_SESSION_ID" => "sess_demo".into(),
            "CANT_MCP_CWD" => "/workspace/demo".into(),
            "CANT_REPL_LAUNCH" => LAUNCH.into(),
            _ => return None,
        })
    }

    #[test]
    fn launch_is_complete_and_exact() {
        let socket = Path::new("/workspace/demo/rpc");
        let launch = |key: &str| env(socket, key);
        assert!(Target::select("pi", socket, launch).is_err());
        assert!(Target::select("agy", Path::new("/workspace/demo/./rpc"), launch).is_err());
        for key in [
            "CANT_SOCKET",
            "CANT_REPL_GUEST",
            "CANT_WORKER",
            "CANT_WORKER_SESSION_ID",
            "CANT_MCP_CWD",
            "CANT_REPL_LAUNCH",
        ] {
            assert!(
                Target::select("codex", socket, |k| if k == key { None } else { launch(k) })
                    .is_err(),
                "{key}"
            );
        }
        for (key, value) in [
            ("CANT_REPL_GUEST", "janet"),
            ("CANT_WORKER", "0"),
            ("CANT_WORKER_SESSION_ID", ""),
            ("CANT_MCP_CWD", "relative"),
            ("CANT_REPL_LAUNCH", "not-uuid"),
            ("CANT_AGY_CWD", ""),
        ] {
            assert!(
                Target::select("agy", socket, |k| if k == key {
                    Some(value.into())
                } else {
                    launch(k)
                })
                .is_err(),
                "{key}"
            );
        }
        for driver in ["agy", "codex"] {
            let lua = Target::select(driver, socket, |k| {
                if k == "CANT_REPL_GUEST" {
                    Some("lua".into())
                } else {
                    launch(k)
                }
            })
            .unwrap();
            assert_eq!(lua.guest, GuestId::Lua);
            assert!(lua
                .scope(&mut json!({"op":"history","language":"lua"}))
                .is_some());
            assert!(lua
                .scope(&mut json!({"op":"history","language":"janet"}))
                .is_none());
        }
        // Monty managed MCP is accepted for agy and rejected for codex.
        let monty_env = |k: &str| {
            if k == "CANT_REPL_GUEST" {
                Some(OsString::from("monty"))
            } else {
                launch(k)
            }
        };
        let monty = Target::select("agy", socket, monty_env).unwrap();
        assert_eq!(monty.guest, GuestId::Monty);
        assert!(Target::select("codex", socket, monty_env).is_err());
        let mut monty_args = json!({"sessionId":"sess_demo", "cwd":"/workspace/demo", "language":"monty", "op":"history"});
        assert!(monty.scope(&mut monty_args).is_some());
        let mut wrong_lang = json!({"sessionId":"sess_demo", "cwd":"/workspace/demo", "language":"psychoscript", "op":"history"});
        assert!(monty.scope(&mut wrong_lang).is_none());
    }

    #[test]
    fn hook_fields_are_assertions_and_metadata_is_not_a_route() {
        let socket = Path::new("/workspace/demo/rpc");
        for driver in ["agy", "codex"] {
            let target = Target::select(driver, socket, |k| env(socket, k)).unwrap();
            for mut bad in [
                json!({"sessionId":"other"}),
                json!({"cwd":"/workspace/demo/."}),
                json!({"language":"janet"}),
                json!({"language":null}),
            ] {
                assert!(target.scope(&mut bad).is_none());
            }
            let mut args = json!({"sessionId":"sess_demo", "cwd":"/workspace/demo", "language":"psychoscript", "op":"history"});
            if driver == "agy" {
                args["toolSummary"] = json!("Read history");
            }
            assert!(target.scope(&mut args).is_some());
            assert_eq!(args, json!({"op":"history"}));
            let client = durable::Client::managed(target);
            let valid = |raw: &str| client.valid_envelope(raw, &serde_json::from_str(raw).unwrap());
            let raw = r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"repl","_meta":{"progressToken":1},"arguments":{"op":"history"}}}"#;
            assert!(valid(raw));
            assert!(valid(
                &raw.replace("repl", "jobs").replace("history", "list")
            ));
            assert!(valid(
                &raw.replace("repl", "background")
                    .replace("history", "watch")
            ));
            for bad in [
                raw.replace("repl", "unknown"),
                raw.replace(r#""progressToken":1"#, r#""x":1,"\u0078":2"#),
                raw.replace(r#""op":"#, r#""op":"eval","op":"#),
            ] {
                assert!(!valid(&bad));
            }
        }
    }

    fn options(driver: &str, socket: &Path) -> McpOptions {
        let target = Target::select(driver, socket, |k| env(socket, k)).unwrap();
        McpOptions {
            target: McpTarget(Route::Janet(durable::Client::managed(target))),
            worker_driver: driver.into(),
            enable_background_tool: driver == "agy",
            ..Default::default()
        }
    }

    async fn discover(listener: &UnixListener, language: &str) -> UnixStream {
        use crate::transport::client::test_http;
        let mut io = listener.accept().await.unwrap().0;
        assert_eq!(
            test_http::read_http_rpc(&mut io).await,
            json!({"type":"ping"})
        );
        test_http::write_http_json(
            &mut io,
            &json!({"type":"pong","languages":["janet"],"version":"test","pid":1,"drivers":[]}),
        )
        .await;
        assert_eq!(
            test_http::read_http_rpc(&mut io).await,
            json!({"type":"tool_info","language":"psychoscript","disabled_namespaces":[]})
        );
        let info = json!({"type":"tool_info","name":"repl","description":"Demo","input_schema":{
            "type":"object","additionalProperties":false,"required":["op"],"properties":{
                "op":{"type":"string","enum":["eval","inspect","search","describe","history","reset","close"]},
                "language":{"type":"string","enum":[language]},"code":{"type":"string"},
                "inputs":{"type":"object","additionalProperties":{"type":"string"}},
                "sessionId":{"type":"string"},"cwd":{"type":"string"}
            }
        }});
        test_http::write_http_json(&mut io, &info).await;
        io
    }

    fn call(name: &str, args: Value) -> Value {
        json!({"id":1,"method":"tools/call","params":{"name":name,"arguments":args,
            "_meta":{"x-codex-turn-metadata":{"thread_id":"other"}}}})
    }

    #[tokio::test]
    async fn auxiliary_calls_reject_overrides_and_respect_disabled_paths() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("rpc");
        for driver in ["agy", "codex"] {
            let mut opts = options(driver, &socket);
            opts.disabled_namespaces = vec!["jobs.cancel".into(), "background".into()];
            let entries = tools(&opts, json!({"name":"repl"}));
            assert_eq!(entries.len(), 2);
            assert_eq!(
                entries[1]["inputSchema"]["properties"]["op"]["enum"],
                json!(["list", "tail"])
            );
            for msg in [
                call("jobs", json!({"sessionId":"other"})),
                call("jobs", json!({"language":"janet"})),
                call("jobs", json!({"launch":"other"})),
                call("jobs", json!({"allSessions":true})),
                call("jobs", json!({"op":"cancel", "id":"demo"})),
                call("background", json!({"script":"pwd"})),
            ] {
                let reply = handle_mcp_request(&socket, &opts, "other", "/workspace/other", &msg)
                    .await
                    .unwrap();
                assert_eq!(reply["error"]["code"], -32602, "{reply}");
            }
            opts.disabled_namespaces = vec!["jobs".into(), "background.start".into()];
            let entries = tools(&opts, json!({"name":"repl"}));
            assert!(entries.iter().all(|tool| tool["name"] != "jobs"));
            assert_eq!(
                entries.iter().any(|tool| tool["name"] == "background"),
                driver == "agy"
            );
        }
    }

    #[tokio::test]
    async fn background_needs_a_script_or_job_and_rechecks_after_subscribe() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("rpc");
        let opts = options("agy", &socket);
        let send = async |args| {
            let msg = call("background", args);
            handle_mcp_request(&socket, &opts, "other", "/workspace/other", &msg)
                .await
                .unwrap()
        };
        for args in [
            json!({}),
            json!({"op":"watch"}),
            json!({"op":"watch", "script":"pwd"}),
            json!({"op":"watch", "id":" "}),
            json!({"id":null}),
            json!({"id":"demo","channels":true}),
        ] {
            let reply = send(args).await;
            assert_eq!(reply["error"]["code"], -32602, "{reply}");
        }

        let listener = UnixListener::bind(&socket).unwrap();
        for args in [
            json!({"script":"pwd"}),
            json!({"id":"demo"}),
            json!({"op":"watch", "id":"demo"}),
        ] {
            let server = async {
                use crate::transport::client::test_http;
                let mut sub = discover(&listener, "psychoscript").await;
                assert_eq!(
                    test_http::read_http_rpc(&mut sub).await["type"],
                    "check_managed_launch_v1"
                );
                test_http::write_http_json(&mut sub, &json!({"type":"ok"})).await;
                let (mut ws, sync) = test_http::accept_ws_sync(sub).await;
                assert_eq!(sync["kind"], "sync");
                assert_eq!(sync["session_id"], "sess_demo");
                assert_eq!(sync["include_channels"], false);

                // Stale before start or tail: send neither, drop the subscription.
                let mut io = discover(&listener, "psychoscript").await;
                assert_eq!(
                    test_http::read_http_rpc(&mut io).await["type"],
                    "check_managed_launch_v1"
                );
                test_http::write_http_json(&mut io, &json!({"type":"error","message":"stale"}))
                    .await;
                test_http::assert_eof(&mut io).await;
                test_http::assert_ws_closed(&mut ws).await;
            };
            let (reply, ()) = tokio::time::timeout(DISCOVERY_TIMEOUT, async {
                tokio::join!(send(args), server)
            })
            .await
            .unwrap();
            assert_eq!(reply["result"]["isError"], true, "{reply}");
        }
    }

    #[tokio::test]
    async fn each_auxiliary_call_requires_a_fresh_same_stream_launch_ack() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("rpc");
        let listener = UnixListener::bind(&socket).unwrap();
        for driver in ["agy", "codex"] {
            let opts = options(driver, &socket);
            let msg = call("jobs", json!({"op":"cancel", "id":"demo"}));
            let request = || handle_mcp_request(&socket, &opts, "other", "/workspace/other", &msg);
            let server = async {
                use crate::transport::client::test_http;
                for accepted in [true, false] {
                    let mut io = discover(&listener, "psychoscript").await;
                    assert_eq!(
                        test_http::read_http_rpc(&mut io).await,
                        json!({"type":"check_managed_launch_v1",
                        "driver":driver,"launch":LAUNCH,"session_id":"sess_demo","cwd":"/workspace/demo"})
                    );
                    if accepted {
                        test_http::write_http_json(&mut io, &json!({"type":"ok"})).await;
                        assert_eq!(
                            test_http::read_http_rpc(&mut io).await,
                            json!({"type":"cancel_job","session_id":"sess_demo","id":"demo"})
                        );
                        test_http::write_http_json(&mut io, &json!({"type":"ok"})).await;
                    } else {
                        test_http::write_http_json(
                            &mut io,
                            &json!({"type":"error","message":"stale"}),
                        )
                        .await;
                    }
                    test_http::assert_eof(&mut io).await;
                }
                // A replacement that speaks Janet but not JS must not see the launch.
                let mut io = discover(&listener, "janet").await;
                test_http::assert_eof(&mut io).await;
            };
            let client = async {
                for denied in [false, true, true] {
                    let reply = request().await.unwrap();
                    assert_eq!(reply["result"]["isError"], denied, "{reply}");
                }
            };
            tokio::time::timeout(DISCOVERY_TIMEOUT, async { tokio::join!(server, client) })
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn only_a_verified_mixed_stream_gets_a_managed_request() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("rpc");
        let listener = UnixListener::bind(&socket).unwrap();
        for driver in ["agy", "codex"] {
            let opts = options(driver, &socket);
            let list = json!({"id":1,"method":"tools/list"});
            let call = json!({"id":2,"method":"tools/call","params":{"name":"repl","_meta":{"x-codex-turn-metadata":{"thread_id":"other"}},"arguments":{"op":"history"}}});
            let server = async {
                use crate::transport::client::test_http;
                for (execute, language) in [
                    (false, "psychoscript"),
                    (true, "psychoscript"),
                    (false, "janet"),
                ] {
                    let mut io = discover(&listener, language).await;
                    if execute {
                        assert_eq!(
                            test_http::read_http_rpc(&mut io).await,
                            json!({"type":"repl_managed_v1", "launch":LAUNCH,
                            "key":{"sessionId":"sess_demo","cwd":"/workspace/demo","language":"psychoscript","workerDriver":driver},
                            "request":{"op":"history"}})
                        );
                        test_http::write_http_json(
                            &mut io,
                            &json!({"type":"error","message":"stale"}),
                        )
                        .await;
                    }
                    test_http::assert_eof(&mut io).await;
                }
            };
            let client = async {
                let request =
                    |msg| handle_mcp_request(&socket, &opts, "other", "/workspace/other", msg);
                let reply = request(&list).await.unwrap();
                let tools = reply["result"]["tools"].as_array().unwrap();
                assert_eq!(tools.len(), if driver == "agy" { 3 } else { 2 });
                assert_eq!(tools[0]["name"], "repl");
                assert_eq!(tools[0]["inputSchema"]["required"], json!(["op"]));
                assert_eq!(tools[1]["name"], "jobs");
                if driver == "agy" {
                    assert_eq!(tools[2]["name"], "background");
                    let background = &tools[2]["inputSchema"]["properties"];
                    assert!(background.get("channels").is_none());
                    assert!(background["id"]["description"]
                        .as_str()
                        .unwrap()
                        .contains("required"));
                }
                for tool in tools {
                    let props = &tool["inputSchema"]["properties"];
                    assert!(props.get("sessionId").is_none() && props.get("cwd").is_none());
                    assert!(props.get("allSessions").is_none());
                    assert_eq!(props.get("toolSummary").is_some(), driver == "agy");
                }
                assert_eq!(
                    request(&call).await.unwrap()["result"]["content"][0]["text"],
                    "stale"
                );
                assert!(request(&call).await.unwrap()["error"].is_object());
            };
            tokio::time::timeout(DISCOVERY_TIMEOUT, async { tokio::join!(server, client) })
                .await
                .unwrap();
        }
    }
}
