//! End-to-end integration test verifying Monty as a secondary guest in a
//! Janet-primary mixed host (`ReplManager::with_mixed_guests_list`), using real
//! `cant-janet-runner` and `cant-monty-runner` binaries, including cold restore.

use cant_host::{
    adapter::AdapterHub,
    capabilities,
    capability::CapabilityCatalog,
    config::{GuestId, PersistenceConfig},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    repl::ReplManager,
    runner_process::RunnerExecutable,
    sessions::driver::InteractiveLaunchConfig,
    store::StateStore,
};
use cant_lang_janet::JanetLanguage;
use cant_lang_monty::MontyLanguage;
use cant_protocol::daemon::{ReplRequest, WorkspaceKey};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

fn open_mixed(state: &Path, launch: InteractiveLaunchConfig) -> Arc<ReplManager> {
    let cfg = PersistenceConfig {
        data_dir: Some(state.to_path_buf()),
        ..Default::default()
    };
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none() && store.is_persistent());

    let catalog = Arc::new(CapabilityCatalog::new());
    capabilities::register_builtin_capabilities(&catalog);
    let adapters = Arc::new(AdapterHub::new());
    let jobs = Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new())));
    let store = Arc::new(store);

    let janet = Arc::new(JanetLanguage::new(PathBuf::from(env!(
        "CARGO_BIN_EXE_cant-janet-runner"
    ))));
    let monty = Arc::new(MontyLanguage::with_runner(RunnerExecutable::from(
        PathBuf::from(env!("CARGO_BIN_EXE_cant-monty-runner")),
    )));

    Arc::new(
        ReplManager::with_mixed_guests_list(
            janet,
            vec![monty],
            catalog,
            adapters,
            jobs,
            store,
            launch,
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn mixed_host_boots_with_monty_and_evaluates_both_janet_and_monty() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let work = dir.path().join("work");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&work).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();

    let cwd = work.canonicalize().unwrap().display().to_string();
    let eval = |code: &str| ReplRequest::Eval {
        code: code.into(),
        inputs: Default::default(),
        tool_summary: None,
    };
    let make_key = |guest: GuestId| WorkspaceKey {
        session_id: "demo".into(),
        cwd: cwd.clone(),
        language: guest.as_str().into(),
        disabled_namespaces: vec![],
        worker_driver: String::new(),
        env: Default::default(),
    };

    let mgr = open_mixed(&state, Default::default());

    // ToolInfo succeeds for Monty on a Janet-primary mixed host.
    let (_desc, monty_schema) = mgr.tool_info("monty", &[], None).await.unwrap();
    assert!(
        monty_schema
            .get("properties")
            .and_then(|p| p.get("language"))
            .and_then(|l| l.get("enum"))
            .is_some_and(|e| e == &serde_json::json!(["monty"])),
        "unexpected monty tool_info schema: {monty_schema}"
    );

    // Plain `run` on a mixed host routes registered secondary guest `monty` cleanly,
    // while an unregistered guest (`psychoscript`) still fails closed.
    let plain_monty = mgr
        .run(make_key(GuestId::Monty), eval("1 + 1"))
        .await
        .unwrap();
    assert!(
        !plain_monty.is_error && plain_monty.text.contains("2"),
        "{}",
        plain_monty.text
    );
    assert!(mgr
        .run(make_key(GuestId::PsychoScript), eval("1 + 1"))
        .await
        .is_err());

    // Real cant-janet-runner and cant-monty-runner evals succeed and stay isolated.
    let janet_res = mgr
        .run_guest(
            GuestId::Janet,
            make_key(GuestId::Janet),
            eval("(def n 40) n"),
        )
        .await
        .unwrap();
    assert!(!janet_res.is_error, "janet eval failed: {}", janet_res.text);
    assert!(janet_res.text.contains("40"), "{}", janet_res.text);

    let monty_res = mgr
        .run_guest(GuestId::Monty, make_key(GuestId::Monty), eval("n = 100\nn"))
        .await
        .unwrap();
    assert!(!monty_res.is_error, "monty eval failed: {}", monty_res.text);
    assert!(monty_res.text.contains("100"), "{}", monty_res.text);

    // Cold restore preserves both Janet and Monty durable checkpoints independently.
    mgr.shutdown().await;
    drop(mgr);

    let mgr = open_mixed(&state, Default::default());
    let janet_after = mgr
        .run_guest(GuestId::Janet, make_key(GuestId::Janet), eval("(+ n 2)"))
        .await
        .unwrap();
    assert!(!janet_after.is_error, "{}", janet_after.text);
    assert!(janet_after.text.contains("42"), "{}", janet_after.text);

    let monty_after = mgr
        .run_guest(GuestId::Monty, make_key(GuestId::Monty), eval("n + 2"))
        .await
        .unwrap();
    assert!(!monty_after.is_error, "{}", monty_after.text);
    assert!(monty_after.text.contains("102"), "{}", monty_after.text);

    mgr.shutdown().await;
}

#[tokio::test]
async fn guest_policy_rotates_live_workspaces_only_on_a_different_vote() {
    use cant_host::{
        daemon::{run_daemon_with_guard, shutdown_daemon, DaemonSocketGuard},
        sessions::{agy_acp::AgyLaunchConfig, StartSessionOpts},
        transport::{
            client::{http_rpc, WsClient},
            DaemonEndpoint,
        },
    };
    use cant_protocol::daemon::{
        AdapterScope, AgentRole, Backend, DaemonRequest as Request, DaemonResponse as Response,
        ReplLaunchId, SessionStatus, WsClientFrame, WsServerFrame,
    };
    use serde_json::json;
    use std::time::Duration;
    use tokio::time::timeout;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("cant.sock");
    let endpoint = DaemonEndpoint::Unix(socket.clone());
    let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
    let launch = InteractiveLaunchConfig {
        agy: AgyLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec!["-euc".into(), r#"
                printf '%s' "$CANT_REPL_LAUNCH" > "launch.$CANT_WORKER_SESSION_ID.${CANT_REPL_GUEST:-janet}"
                if [ "${CANT_REPL_GUEST:-}" = native ]; then
                    test "$CANT_STRICT" = 0 && test "$CANT_MCP_CWD" = "$PWD" || exit 1
                else
                    test -z "${CANT_STRICT:-}"
                fi
                read -r init
                echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
                read -r new
                echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"demo"}}'
                while read -r line; do
                    printf '%s\n' "$line" > prompt.tmp && mv prompt.tmp prompt
                    echo '{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn","usage":{"inputTokens":22}}}'
                done
            "#.into()],
        },
        ..Default::default()
    };
    let mgr = open_mixed(&root, launch);
    let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
    let mut ws = WsClient::connect(&endpoint).await.unwrap();
    ws.send_frame(&WsClientFrame::Request {
        id: "attach".into(),
        idempotency_key: None,
        request: Request::AttachAdapter {
            workbench_skills: vec![
                "---\nname: orchard\ndescription: Demo guide\n---\nPick apples.\n".into(),
            ],
            adapter_id: "policy".into(),
            session_id: "demo".into(),
            scope: AdapterScope::Global,
            private_room_aware: false,
            rotation_policy_v1: false,
            guest_policy_v1: true,
            capabilities: vec![cant_protocol::daemon::ExternalCapabilitySpec {
                tool_name: "demo/state".into(),
                api_path: vec!["demo".into(), "state".into()],
                description: "Demo state".into(),
                params_schema: json!({"type":"object"}),
                result_schema: json!({}),
                positional: None,
            }],
            worker_driver: None,
        },
    })
    .await
    .unwrap();
    assert!(matches!(
        ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Response {
            response: Response::AdapterAttached {
                guest_policy_v1: true,
                ..
            },
            ..
        }
    ));
    let vote = async |ws: &mut WsClient, response: Option<serde_json::Value>| {
        let frame = timeout(Duration::from_secs(5), ws.recv_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let WsServerFrame::GuestPolicyV1 {
            call_id,
            available,
            role,
            driver,
            ..
        } = frame
        else {
            panic!("{frame:?}")
        };
        assert_eq!(driver, "agy");
        assert_eq!(role, AgentRole::Steward);
        assert_eq!(available, [Backend::Janet, Backend::Monty, Backend::Native]);
        if let Some(guest) = response {
            ws.send_frame(&WsClientFrame::AdapterResult {
                call_id,
                ok: true,
                value: Some(json!({"guest":guest})),
                error: None,
            })
            .await
            .unwrap();
        }
    };
    let sessions = mgr.sessions();
    let opts = StartSessionOpts {
        driver: "agy".into(),
        cwd: root.display().to_string(),
        ..Default::default()
    };
    let (started, ()) = tokio::join!(
        sessions.start_session(StartSessionOpts {
            role: AgentRole::Steward,
            channel: Some("#orchard".into()),
            ..opts.clone()
        }),
        vote(&mut ws, Some(json!("janet")))
    );
    let sid = started.unwrap().id;
    let wait = async |id: &str, status| {
        timeout(Duration::from_secs(8), async {
            loop {
                let s = sessions.session_history(id).unwrap().0;
                assert_ne!(s.status, SessionStatus::Error, "{s:?}");
                if s.status == status {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    };
    let call = async |id: &str, language: &str, request| {
        let launch = fs::read_to_string(root.join(format!("launch.{id}.{language}"))).unwrap();
        let request = Request::ReplManagedV1 {
            launch: ReplLaunchId(launch),
            key: WorkspaceKey {
                session_id: id.into(),
                cwd: root.display().to_string(),
                language: language.into(),
                disabled_namespaces: vec![],
                worker_driver: "agy".into(),
                env: Default::default(),
            },
            request,
        };
        let reply = http_rpc(&endpoint, &request, None).await.unwrap();
        let Response::Repl(reply) = reply else {
            panic!("{reply:?}")
        };
        assert!(!reply.is_error, "{}", reply.text);
        reply
    };
    let eval = async |id: &str, language: &str, code: &str| {
        call(
            id,
            language,
            ReplRequest::Eval {
                code: code.into(),
                inputs: Default::default(),
                tool_summary: None,
            },
        )
        .await
    };
    wait(&sid, SessionStatus::Idle).await;
    let original = eval(
        &sid,
        "janet",
        r#"(def apples 42) (workspace/pin "fruit" {"count" apples})"#,
    )
    .await;
    // A repeated vote, an abstention and an unanswered call all retain the same worker.
    for choice in [Some(json!("janet")), Some(json!(null)), None] {
        eval(&sid, "janet", "(ctx/checkpoint :rotate true)").await;
        vote(&mut ws, choice).await;
        wait(&sid, SessionStatus::Hibernated).await;
        sessions.wake_session(&sid, false).await.unwrap();
        wait(&sid, SessionStatus::Idle).await;
        let warm = eval(&sid, "janet", "apples").await;
        assert_eq!(warm.workspace_id, original.workspace_id);
        assert!(
            warm.text.contains("42") && !warm.text.contains("Restored Janet"),
            "{}",
            warm.text
        );
    }
    eval(&sid, "janet", "(ctx/checkpoint :rotate true)").await;
    vote(&mut ws, Some(json!("monty"))).await;
    wait(&sid, SessionStatus::Hibernated).await;
    let saved = |id: &str| {
        mgr.store()
            .load_sessions_snapshot()
            .unwrap()
            .sessions
            .into_iter()
            .find(|s| s.row.summary.id == id)
            .unwrap()
            .row
    };
    assert_eq!(saved(&sid).repl_guest, Some(GuestId::Monty.into()));
    assert!(!saved(&sid).guest_pinned);
    sessions.wake_session(&sid, false).await.unwrap();
    wait(&sid, SessionStatus::Idle).await;
    let switched = eval(
        &sid,
        "monty",
        "assert workspace.pins()['fruit']['count'] == 42",
    )
    .await;
    assert_ne!(switched.workspace_id, original.workspace_id);
    sessions.prompt(&sid, "continue".into()).await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !root.join("prompt").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let prompt = fs::read_to_string(root.join("prompt")).unwrap();
    assert!(
        prompt.contains(
            "[context recovery · Monty] REPL switched janet → monty; cleared old bindings: apples"
        ),
        "{prompt}"
    );

    // Returning to Janet must not restore a stale image of the cleared bindings.
    wait(&sid, SessionStatus::Idle).await;
    eval(&sid, "monty", "ctx.checkpoint(rotate=True)").await;
    vote(&mut ws, Some(json!("janet"))).await;
    wait(&sid, SessionStatus::Hibernated).await;
    sessions.wake_session(&sid, false).await.unwrap();
    wait(&sid, SessionStatus::Idle).await;
    let fresh = call(
        &sid,
        "janet",
        ReplRequest::Inspect {
            name: None,
            origin: None,
            offset: None,
            limit: None,
        },
    )
    .await;
    assert_eq!(fresh.raw_value.unwrap()["items"], json!([]));
    let carried = eval(
        &sid,
        "janet",
        r#"(get-in (workspace/pins) ["fruit" "count"])"#,
    )
    .await;
    assert_eq!(carried.raw_value.unwrap()["preview"], "42");

    // The same policy can retire a real Janet workspace into native, then back.
    eval(&sid, "janet", "(def oranges 23)").await;
    eval(&sid, "janet", "(ctx/checkpoint :rotate true)").await;
    vote(&mut ws, Some(json!("native"))).await;
    wait(&sid, SessionStatus::Hibernated).await;
    assert_eq!(
        saved(&sid).repl_guest,
        Some(cant_host::config::SessionGuest::Native)
    );
    sessions.wake_session(&sid, false).await.unwrap();
    wait(&sid, SessionStatus::Idle).await;
    let native =
        ReplLaunchId(fs::read_to_string(root.join(format!("launch.{sid}.native"))).unwrap());
    let cwd = root.display().to_string();
    let control = async |tool: &str, arguments| {
        let request = Request::ControlCall {
            session_id: Some(sid.clone()),
            launch: Some(native.clone()),
            cwd: Some(cwd.clone()),
            disabled_namespaces: vec![],
            tool: tool.into(),
            arguments,
        };
        let reply = http_rpc(&endpoint, &request, None).await.unwrap();
        let Response::ControlCall {
            ok: true,
            value: Some(value),
            ..
        } = reply
        else {
            panic!("{reply:?}")
        };
        value
    };
    assert!(
        control("cant_skills", json!({"action":"read","name":"orchard"})).await["markdown"]
            .as_str()
            .unwrap()
            .contains("Pick apples")
    );
    let (value, ()) = tokio::join!(control("demo_state", json!({})), async {
        let Some(WsServerFrame::InvokeCapability {
            call_id,
            caller_session_id,
            ..
        }) = timeout(Duration::from_secs(3), ws.recv_frame())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("missing adapter call")
        };
        assert_eq!(caller_session_id.as_deref(), Some(sid.as_str()));
        ws.send_frame(&WsClientFrame::AdapterResult {
            call_id,
            ok: true,
            value: Some(json!(42)),
            error: None,
        })
        .await
        .unwrap();
    });
    assert_eq!(value, 42);
    check_native_mcp(&socket, &sid, &native.0, &root).await;
    let key = WorkspaceKey {
        session_id: sid.clone(),
        cwd: cwd.clone(),
        language: "janet".into(),
        worker_driver: "agy".into(),
        disabled_namespaces: vec![],
        env: Default::default(),
    };
    let request = ReplRequest::Eval {
        code: "42".into(),
        inputs: Default::default(),
        tool_summary: None,
    };
    let channel_id = sessions
        .session_history(&sid)
        .unwrap()
        .0
        .channel_id
        .unwrap();
    let Response::BackendSettings { settings } = http_rpc(
        &endpoint,
        &Request::BackendSettings {
            channel_id: Some(channel_id.clone()),
        },
        None,
    )
    .await
    .unwrap() else {
        panic!("missing mixed settings")
    };
    for denied in [
        Request::CheckAgyLaunchV1 {
            session_id: sid.clone(),
            cwd: cwd.clone(),
            launch: native.clone(),
        },
        Request::CheckManagedLaunchV1 {
            session_id: sid.clone(),
            cwd: cwd.clone(),
            driver: "agy".into(),
            launch: native.clone(),
        },
        Request::ReplManagedV1 {
            key: key.clone(),
            request: request.clone(),
            launch: native.clone(),
        },
        Request::ReplRoomV1 {
            key: key.clone(),
            request: request.clone(),
            route: cant_protocol::daemon::ReplRoomRoute {
                channel_id,
                epoch: settings.route.unwrap(),
            },
        },
        Request::Repl { key, request },
    ] {
        assert!(matches!(
            http_rpc(&endpoint, &denied, None).await.unwrap(),
            Response::Error { .. }
        ));
    }
    assert!(mgr.list_workspaces().await.is_empty());
    let next_prompt = async || {
        fs::remove_file(root.join("prompt")).unwrap();
        sessions.prompt(&sid, "continue".into()).await.unwrap();
        timeout(Duration::from_secs(5), async {
            while !root.join("prompt").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        wait(&sid, SessionStatus::Idle).await;
        fs::read_to_string(root.join("prompt")).unwrap()
    };
    let prompt = next_prompt().await;
    assert!(prompt.contains("[context recovery · native] REPL switched janet → native; cleared old bindings: oranges"), "{prompt}");
    assert!(
        prompt.contains("cant_room")
            && prompt.contains("cant_sessions")
            && prompt.contains("cant_skills")
    );
    assert!(fs::read_dir(root.join("session-usage"))
        .unwrap()
        .any(|f| fs::read_to_string(f.unwrap().path())
            .unwrap()
            .lines()
            .any(|line| {
                let row: serde_json::Value = serde_json::from_str(line).unwrap();
                row["language"] == "native"
                    && row["session_id"] == sid
                    && row["usage"]["input_tokens"] == 22
            })));
    assert_eq!(
        control("cant_ctx", json!({"action":"checkpoint","rotate":true})).await
            ["rotationScheduled"],
        true
    );
    vote(&mut ws, Some(json!("janet"))).await;
    wait(&sid, SessionStatus::Hibernated).await;
    sessions.wake_session(&sid, false).await.unwrap();
    wait(&sid, SessionStatus::Idle).await;
    let prompt = next_prompt().await;
    let stale = Request::ControlTools {
        session_id: Some(sid.clone()),
        launch: Some(native),
        cwd: Some(cwd),
        disabled_namespaces: vec![],
    };
    assert!(matches!(
        http_rpc(&endpoint, &stale, None).await.unwrap(),
        Response::Error { .. }
    ));
    let note = prompt.split("[context recovery · Janet]").last().unwrap();
    assert!(
        note.contains("native → janet") && !note.contains("cleared old bindings"),
        "{note}"
    );
    let fresh = call(
        &sid,
        "janet",
        ReplRequest::Inspect {
            name: None,
            origin: None,
            offset: None,
            limit: None,
        },
    )
    .await;
    assert_eq!(fresh.raw_value.unwrap()["items"], json!([]));

    let pinned = sessions
        .start_session(StartSessionOpts {
            guest: Some(Backend::Monty),
            ..opts
        })
        .await
        .unwrap()
        .id;
    wait(&pinned, SessionStatus::Idle).await;
    let parked = eval(&pinned, "monty", "workspace.pin('fruit', 'pear')").await;
    eval(&pinned, "monty", "ctx.checkpoint(rotate=True)").await;
    wait(&pinned, SessionStatus::Hibernated).await;
    assert!(mgr
        .list_workspaces()
        .await
        .iter()
        .all(|slot| slot.workspace_id != parked.workspace_id));
    // A parked runner must not reappear even if the next launch returns
    // to its original directory without ever starting in the other one.
    let other = root.join("other");
    fs::create_dir(&other).unwrap();
    sessions
        .set_cwd(&pinned, other.to_str().unwrap())
        .await
        .unwrap();
    sessions
        .set_cwd(&pinned, root.to_str().unwrap())
        .await
        .unwrap();
    sessions.wake_session(&pinned, false).await.unwrap();
    wait(&pinned, SessionStatus::Idle).await;
    let fresh = eval(&pinned, "monty", "assert 'fruit' not in workspace.pins()").await;
    assert_ne!(fresh.workspace_id, parked.workspace_id);
    assert!(saved(&pinned).guest_pinned);
    assert_eq!(saved(&pinned).repl_guest, Some(GuestId::Monty.into()));
    assert!(timeout(Duration::from_millis(100), ws.recv_frame())
        .await
        .is_err());
    ws.close().await;
    shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
}

// Simulate the static Agy plugin: no explicit --mode or language.
async fn check_native_mcp(socket: &Path, sid: &str, launch: &str, cwd: &Path) {
    use serde_json::{json, Value};
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let plugin: Value = serde_json::from_str(include_str!(
        "../../../adapters/antigravity/mcp_config.json"
    ))
    .unwrap();
    let args = plugin["mcpServers"]["cant"]["args"].as_array().unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_cant"))
        .args(args.iter().map(|arg| arg.as_str().unwrap()))
        .env("CANT_SOCKET", socket)
        .env("CANT_MCP_CWD", cwd)
        .env("CANT_WORKER", "1")
        .env("CANT_WORKER_SESSION_ID", sid)
        .env("CANT_REPL_GUEST", "native")
        .env("CANT_REPL_LAUNCH", launch)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut rpc = async |id, method: &str, params: Value| {
        let msg = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        stdin
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], id);
        assert!(reply.get("error").is_none(), "{reply}");
        reply["result"].clone()
    };
    rpc(1, "initialize", json!({})).await;
    let listed = rpc(2, "tools/list", json!({})).await;
    let tools = listed["tools"].as_array().unwrap();
    for name in ["cant_room", "cant_skills", "demo_state"] {
        assert!(tools.iter().any(|t| t["name"] == name));
    }
    for name in ["repl", "background", "jobs", "cant_background", "cant_jobs"] {
        assert!(
            !tools.iter().any(|t| t["name"] == name),
            "unexpected tool: {name}"
        );
    }
    let result = rpc(
        3,
        "tools/call",
        json!({
            "name": "cant_room",
            "arguments": {
                "action": "list", "toolSummary": "summary", "toolAction": "list",
                "explanation": "demo", "waitForPreviousTools": true
            }
        }),
    )
    .await;
    assert_eq!(result["isError"], false, "{result}");
    drop(stdin);
    assert!(child.wait().await.unwrap().success());
}
