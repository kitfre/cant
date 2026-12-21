//! Synthetic listeners only. Each second frame must use the stream we pinged.
use super::*;
use tokio::net::{UnixListener, UnixStream};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(3);

fn listener() -> (tempfile::TempDir, PathBuf, UnixListener) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpc");
    let sock = UnixListener::bind(&path).unwrap();
    (dir, path, sock)
}

async fn read<R: tokio::io::AsyncBufRead + Unpin>(io: &mut R) -> Value {
    let mut line = String::new();
    io.read_line(&mut line).await.unwrap();
    serde_json::from_str(&line).unwrap()
}

async fn ping(sock: &UnixListener, guest: &str) -> BufReader<UnixStream> {
    let mut io = BufReader::new(sock.accept().await.unwrap().0);
    assert_eq!(read(&mut io).await["type"], "ping");
    write_json_line(io.get_mut(), &pong(&[guest]))
        .await
        .unwrap();
    io
}

async fn denied(sock: &UnixListener, guest: &str) {
    eof(ping(sock, guest).await).await;
}

async fn eof(mut io: BufReader<UnixStream>) {
    let mut line = String::new();
    assert_eq!(io.read_line(&mut line).await.unwrap(), 0, "{line}");
}

#[tokio::test]
async fn running_probe_never_starts_or_reselects_a_daemon() {
    let (_dir, path, sock) = listener();
    timeout(WAIT, async {
        let absent = path.with_extension("absent");
        let pin = GuestPin::new(Some(GuestId::Steel));
        assert!(pin
            .resolve_running(&absent)
            .await
            .unwrap_err()
            .contains("not running"));
        assert!(interactive_jobs(&absent, GuestId::Steel, "demo")
            .await
            .unwrap_err()
            .contains("not running"));
        for reply in [pong(&["steel", "monty"]), json!({"type":"ok"})] {
            let (request, result) =
                tokio::join!(exchange(&sock, reply), pin.resolve_running(&path));
            assert_eq!(request, json!({"type":"ping"}));
            assert!(result.is_err());
        }
        let ((), result) = tokio::join!(denied(&sock, "steel"), pin.resolve_running(&path));
        assert_eq!(result.unwrap(), GuestId::Steel);
        assert_eq!(pin.resolve_running(&path).await.unwrap(), GuestId::Steel);
        let other = GuestPin::new(Some(GuestId::Monty));
        let ((), result) = tokio::join!(denied(&sock, "steel"), other.resolve_running(&path));
        assert!(result.unwrap_err().contains("steel, not monty"));
        let janet = "janet".parse::<GuestId>().ok();
        let pin = GuestPin::new(janet);
        let ((), result) = tokio::join!(denied(&sock, "janet"), pin.resolve_running(&path));
        assert_eq!(result.ok(), janet);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn interactive_jobs_sends_sid_only_on_the_verified_legacy_stream() {
    let (_dir, path, sock) = listener();
    timeout(WAIT, async {
        if let Ok(janet) = "janet".parse::<GuestId>() {
            assert!(interactive_jobs(&path, janet, "demo")
                .await
                .unwrap_err()
                .contains("unavailable"));
        }
        for replacement in ["janet", "monty"] {
            let ((), result) = tokio::join!(
                denied(&sock, replacement),
                interactive_jobs(&path, GuestId::Steel, "demo")
            );
            assert!(!result.unwrap_err().contains("MCP"));
        }
        for guest in [GuestId::Steel, GuestId::Monty] {
            let server = async {
                let mut io = ping(&sock, guest.as_str()).await;
                assert_eq!(
                    read(&mut io).await,
                    json!({"type":"list_jobs","session_id":"demo-42"})
                );
                write_json_line(io.get_mut(), &json!({"type":"jobs","jobs":[]}))
                    .await
                    .unwrap();
                eof(io).await;
            };
            let ((), response) = tokio::join!(server, interactive_jobs(&path, guest, "demo-42"));
            assert!(matches!(response, Ok(DaemonResponse::Jobs { jobs }) if jobs.is_empty()));
        }
    })
    .await
    .unwrap();
    assert_eq!(
        sock.into_std().unwrap().accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[tokio::test]
async fn running_probe_and_list_jobs_bound_stalled_replies() {
    let (_a, path, sock) = listener();
    let (_b, jobs_path, jobs_sock) = listener();
    let pin = GuestPin::new(Some(GuestId::Steel));
    timeout(DISCOVERY_TIMEOUT + WAIT, async {
        let (probe, jobs, (), ()) = tokio::join!(
            pin.resolve_running(&path),
            interactive_jobs(&jobs_path, GuestId::Steel, "demo"),
            async {
                let mut io = BufReader::new(sock.accept().await.unwrap().0);
                assert_eq!(read(&mut io).await["type"], "ping");
                eof(io).await;
            },
            async {
                let mut io = ping(&jobs_sock, "steel").await;
                assert_eq!(read(&mut io).await["type"], "list_jobs");
                eof(io).await;
            }
        );
        assert!(probe.unwrap_err().contains("Timed out"));
        assert!(jobs.unwrap_err().contains("Timed out"));
    })
    .await
    .unwrap();
}

fn call(tool: &str, args: Value) -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":tool,"arguments":args}})
}

async fn request(path: &Path, options: &McpOptions, msg: &Value) -> Value {
    handle_mcp_request(path, options, "demo", "/workspace/demo", msg)
        .await
        .unwrap()
}

#[tokio::test]
async fn legacy_rejects_janet_even_before_list_and_checks_each_status_query() {
    let (_dir, path, sock) = listener();
    let opts = McpOptions {
        enable_background_tool: true,
        ..Default::default()
    };
    let status = json!({"jsonrpc":"2.0","id":2,"method":"resources/read","params":{"uri":STATUSLINE_RESOURCE_URI,
        "_meta":{STATUSLINE_META_KEY:{"thread":{"id":"demo"}}}}});
    timeout(WAIT, async {
        for msg in [
            call("jobs", json!({"op":"cancel","id":"demo"})),
            call("background", json!({"script":"demo"})),
            call("background", json!({"op":"watch","channels":true})),
            call("repl", json!({"op":"reset"})),
        ] {
            let (reply, ()) = tokio::join!(request(&path, &opts, &msg), denied(&sock, "janet"));
            assert_eq!(reply["result"]["isError"], true, "{reply}");
        }
        // No implicit Janet routing even on builds where GuestId supports it.
        let (_, (), ()) = tokio::join!(
            request(&path, &opts, &status),
            denied(&sock, "janet"),
            denied(&sock, "janet")
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn auxiliary_calls_check_explicit_pin_but_do_not_select_a_guest() {
    let (_dir, path, sock) = listener();
    let msg = call("jobs", json!({"op":"cancel","id":"job"}));
    let opts = McpOptions::default();
    timeout(WAIT, async {
        for guest in ["steel", "monty"] {
            let (reply, ()) = tokio::join!(request(&path, &opts, &msg), async {
                let mut io = ping(&sock, guest).await;
                assert_eq!(read(&mut io).await["type"], "cancel_job");
                write_json_line(io.get_mut(), &json!({"type":"ok"}))
                    .await
                    .unwrap();
            });
            assert_eq!(reply["result"]["isError"], false);
        }
        let pinned = McpOptions {
            target: McpTarget::select(GuestId::Steel, Some(GuestId::Monty), None).unwrap(),
            ..opts
        };
        let (reply, ()) = tokio::join!(request(&path, &pinned, &msg), denied(&sock, "steel"));
        assert_eq!(reply["result"]["isError"], true);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subscription_rechecks_after_drain_and_cancel_stops_preflight() {
    let (_dir, path, sock) = listener();
    let opts = McpOptions {
        enable_background_tool: true,
        ..Default::default()
    };
    let msg = call("background", json!({"op":"watch","channels":true}));
    timeout(WAIT, async {
        for cancel in [false, true] {
            let stop = CancellationToken::new();
            let (reply, ()) = tokio::join!(
                handle_mcp_request_with_cancel(
                    &path,
                    &opts,
                    Some(("demo", "/workspace/demo")),
                    &msg,
                    stop.clone()
                ),
                async {
                    let mut io = ping(&sock, "steel").await;
                    assert_eq!(read(&mut io).await["type"], "drain_notices");
                    write_json_line(io.get_mut(), &json!({"type":"notices","notices":[]}))
                        .await
                        .unwrap();
                    if cancel {
                        let mut next = BufReader::new(sock.accept().await.unwrap().0);
                        assert_eq!(read(&mut next).await["type"], "ping");
                        stop.cancel();
                        assert_eq!(next.read_line(&mut String::new()).await.unwrap(), 0);
                    } else {
                        denied(&sock, "janet").await;
                    }
                }
            );
            assert_eq!(reply.unwrap()["result"]["isError"], true);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancellation_cannot_reach_a_replacement_janet_listener() {
    let (_dir, path, sock) = listener();
    let opts = McpOptions {
        enable_background_tool: true,
        ..Default::default()
    };
    let msg = call("background", json!({"script":"demo"}));
    let stop = CancellationToken::new();
    let (reply, ()) = timeout(WAIT,async {
        tokio::join!(handle_mcp_request_with_cancel(&path,&opts,Some(("demo","/workspace/demo")),&msg,stop.clone()),async {
            let mut sub = ping(&sock,"monty").await;
            assert_eq!(read(&mut sub).await["type"],"subscribe");
            write_json_line(sub.get_mut(),&json!({"type":"ok"})).await.unwrap();
            let mut start = ping(&sock,"monty").await;
            assert_eq!(read(&mut start).await["type"],"start_script_job");
            write_json_line(start.get_mut(),&json!({"type":"script_job_started","job":{
                "id":"job","kind":"script","name":"demo","sessionId":"demo","status":"running","elapsedMs":1,"summary":"test"}})).await.unwrap();
            stop.cancel();
            denied(&sock,"janet").await;
        })
    }).await.unwrap();
    let reply = reply.unwrap();
    assert!(reply["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("Could not confirm"));
}

#[cfg(not(all(target_os = "linux", feature = "janet-images")))]
#[test]
fn session_never_falls_back_on_a_legacy_build() {
    assert!(McpTarget::select(GuestId::Steel, None, Some("demo".into())).is_err());
}

#[cfg(all(target_os = "linux", feature = "janet-images"))]
mod direct {
    use super::*;

    fn options() -> McpOptions {
        McpOptions {
            target: McpTarget::select(GuestId::Steel, None, Some("demo".into())).unwrap(),
            disabled_namespaces: vec!["files.write".into()],
            ..Default::default()
        }
    }

    fn info() -> Value {
        json!({"type":"tool_info","name":"repl","description":"Janet","input_schema":{
            "type":"object","additionalProperties":false,"required":["op"],"properties":{
                "op":{"type":"string","enum":["eval","inspect","search","describe","history","reset","close"]},
                "language":{"type":"string","enum":["janet"]},"code":{"type":"string"},
                "inputs":{"type":"object","additionalProperties":{"type":"string"}},
                "sessionId":{"type":"string"},"cwd":{"type":"string"},"name":{"type":"string"},
                "query":{"type":"string"},"origin":{"type":"string"},"id":{"type":"integer"},
                "offset":{"type":"integer"},"limit":{"type":"integer"}
            }
        }})
    }

    async fn discover(sock: &UnixListener, reply: Value) {
        let mut io = ping(sock, "janet").await;
        let request = read(&mut io).await;
        assert_eq!(request["type"], "tool_info");
        assert_eq!(request["language"], "janet");
        assert_eq!(request["disabled_namespaces"], json!(["files.write"]));
        assert!(request["session_id"].is_null());
        write_json_line(io.get_mut(), &reply).await.unwrap();
    }

    #[test]
    fn selection_is_explicit_and_never_rewrites_an_id() {
        for id in [
            "",
            " ",
            "demo ",
            "bad\nname",
            "sess_demo",
            "pi-worker-x",
            "codex-x",
            "worker-x",
            "mcp-42",
            &"é".repeat(257),
        ] {
            assert!(Direct::new(id.into()).is_err());
        }
        assert_eq!(
            Direct::new("demo".into()).unwrap().into_session_id(),
            "demo"
        );
        assert!(McpTarget::select(GuestId::Janet, Some(GuestId::Janet), None).is_err());
        assert!(
            McpTarget::select(GuestId::Janet, Some(GuestId::Steel), Some("demo".into())).is_err()
        );
        assert!(matches!(
            McpTarget::select(GuestId::Janet, None, None).unwrap().0,
            Route::Legacy {
                autostart: false,
                ..
            }
        ));
        assert!(
            McpTarget::select(GuestId::Steel, Some(GuestId::Janet), Some("demo".into())).is_ok()
        );
    }

    #[tokio::test]
    async fn concurrent_list_and_all_ops_share_one_negotiation_and_fixed_route() {
        let (_dir, path, sock) = listener();
        let (mut input, server_in) = tokio::io::duplex(8192);
        let (server_out, output) = tokio::io::duplex(8192);
        let mut out = BufReader::new(output);
        let ops = [
            json!({"op":"eval","code":"1","inputs":{"sessionId":"literal"}}),
            json!({"op":"describe","name":"files/read"}),
            json!({"op":"inspect"}),
            json!({"op":"search","query":"demo"}),
            json!({"op":"history"}),
            json!({"op":"reset"}),
            json!({"op":"close"}),
        ];
        let copied = ops.clone();
        let server = async {
            discover(&sock, info()).await;
            for op in &ops {
                let req = exchange(&sock, json!({"type":"error","message":"guest changed"})).await;
                assert_eq!(req["type"], "repl");
                assert_eq!(
                    req["key"],
                    json!({"sessionId":"demo","language":"janet","cwd":std::env::current_dir().unwrap(),"workerDriver":"agy","disabledNamespaces":["files.write"]})
                );
                assert_eq!(&req["request"], op);
            }
        };
        let client = async move {
            for (i, mut op) in copied.into_iter().enumerate() {
                op["language"] = json!("janet");
                write_json_line(&mut input, &call("repl", op))
                    .await
                    .unwrap();
                if i == 0 {
                    write_json_line(
                        &mut input,
                        &json!({"jsonrpc":"2.0","method":"tools/list","id":2}),
                    )
                    .await
                    .unwrap();
                }
                for _ in 0..if i == 0 { 2 } else { 1 } {
                    let reply = read(&mut out).await;
                    if reply["id"] == 2 {
                        let tools = reply["result"]["tools"].as_array().unwrap();
                        assert_eq!(tools.len(), 1);
                        let schema = &tools[0]["inputSchema"];
                        assert_eq!(schema["required"], json!(["op", "language"]));
                        for name in ["cwd", "sessionId", "toolSummary"] {
                            assert!(schema["properties"].get(name).is_none());
                        }
                        assert!(tools[0].get("_meta").is_none());
                    } else {
                        assert_eq!(reply["result"]["content"][0]["text"], "guest changed");
                    }
                }
            }
        };
        let (result, (), ()) = timeout(WAIT, async {
            tokio::join!(
                run_mcp_io(server_in, server_out, &path, options()),
                server,
                client
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn piped_request_finishes_after_eof_but_never_autostarts() {
        let (dir, path, sock) = listener();
        let msg = call("repl", json!({"language":"janet","op":"history"}));
        let input = format!("{msg}\n");
        let (output, reader) = tokio::io::duplex(4096);
        let (result, ()) = timeout(WAIT, async {
            tokio::join!(
                run_mcp_io(input.as_bytes(), output, &path, options()),
                async {
                    discover(&sock, info()).await;
                    let req =
                        exchange(&sock, json!({"type":"error","message":"stale daemon"})).await;
                    assert_eq!(req["request"]["op"], "history");
                }
            )
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(
            read(&mut BufReader::new(reader)).await["result"]["content"][0]["text"],
            "stale daemon"
        );
        let missing = dir.path().join("missing");
        let failed = request(&missing, &options(), &msg).await;
        assert!(failed["error"]["message"]
            .as_str()
            .unwrap()
            .contains("running daemon"));
        assert!(!missing.exists());
    }

    #[tokio::test]
    async fn malformed_mixed_or_untagged_calls_do_not_even_discover() {
        let (_dir, path, sock) = listener();
        let (mut input, server_in) = tokio::io::duplex(8192);
        let (server_out, output) = tokio::io::duplex(8192);
        let mut out = BufReader::new(output);
        let valid = call("repl", json!({"op":"reset","language":"janet"}));
        let mut bad = vec![
            call("jobs", json!({})),
            call("background", json!({})),
            call("repl", json!({"op":"close"})),
            call("repl", json!({"op":"reset","language":"steel"})),
        ];
        for key in [
            "sessionId",
            "cwd",
            "launch",
            "channel",
            "toolSummary",
            "code",
            "_meta",
        ] {
            let mut mixed = valid.clone();
            mixed["params"]["arguments"][key] = Value::Null;
            bad.push(mixed);
        }
        for meta in [
            json!({"sessionId":"masked"}),
            json!("{\"sessionId\":\"masked\"}"),
        ] {
            let mut mixed = valid.clone();
            mixed["params"]["_meta"] = json!({"x-codex-turn-metadata":meta});
            bad.push(mixed);
        }
        let client = async move {
            let mut lines = bad.iter().map(Value::to_string).collect::<Vec<_>>();
            for (key, duplicate) in [
                ("method", "method"),
                ("name", "name"),
                ("language", "langu\\u0061ge"),
                ("op", "op"),
            ] {
                lines.push(valid.to_string().replace(
                    &format!("\"{key}\":"),
                    &format!("\"{duplicate}\":null,\"{key}\":"),
                ));
            }
            lines.push(r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"repl","arguments":{"language":"janet","op":"eval","code":"1","inputs":{"x":"1","x":"2"}}}}"#.into());
            for raw in lines {
                input
                    .write_all(format!("{raw}\n").as_bytes())
                    .await
                    .unwrap();
                assert_eq!(read(&mut out).await["error"]["code"], -32602, "{raw}");
            }
        };
        tokio::select! {
            _ = sock.accept() => panic!("invalid envelope reached the daemon"),
            result = timeout(WAIT,async {tokio::join!(run_mcp_io(server_in,server_out,&path,options()),client)}) => result.unwrap().0.unwrap(),
        }
    }

    #[tokio::test]
    async fn discovery_failures_are_sticky_and_no_resources_or_legacy_fallback_exist() {
        let (_dir, path, sock) = listener();
        let list = json!({"jsonrpc":"2.0","id":1,"method":"tools/list"});
        let init = request(&path, &options(), &json!({"id":0,"method":"initialize"})).await;
        assert!(init["result"]["capabilities"].get("resources").is_none());
        for method in ["resources/list", "resources/read"] {
            assert!(
                request(&path, &options(), &json!({"id":1,"method":method})).await["error"]
                    .is_object()
            );
        }
        let mut malformed = info();
        malformed["input_schema"]["properties"]["language"]["enum"] = json!(["monty"]);
        let mut worker = pong(&["janet"]);
        worker["drivers"] = json!(["pi"]);
        timeout(WAIT, async {
            for bad in [
                malformed,
                worker,
                pong(&["steel"]),
                pong(&["janet", "steel"]),
            ] {
                let opts = options();
                let (err, ()) = tokio::join!(request(&path, &opts, &list), async {
                    if bad["type"] == "pong" {
                        assert_eq!(exchange(&sock, bad).await["type"], "ping");
                    } else {
                        discover(&sock, bad).await;
                    }
                });
                assert!(err["error"].is_object());
                assert_eq!(request(&path, &opts, &list).await, err);
            }
        })
        .await
        .unwrap();
    }
}
