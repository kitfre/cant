//! Opt in with `just test-psychoscript`.
use cant_host::{
    adapter::AdapterHub,
    capabilities,
    capability::CapabilityCatalog,
    config::{GuestId, PersistenceConfig},
    daemon::{run_daemon_with_guard, shutdown_daemon, DaemonSocketGuard},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    language::GuestLanguage,
    repl::ReplManager,
    runner_process::RunnerExecutable,
    sessions::{driver::InteractiveLaunchConfig, pi_rpc::PiLaunchConfig, StartSessionOpts},
    store::StateStore,
};
use cant_lang_janet::JanetLanguage;
use cant_lang_psychoscript::PsychoScriptLanguage;
use cant_protocol::daemon::{
    AdapterScope, BounceAction, DaemonEvent, DaemonRequest as Request, DaemonResponse as Response,
    ReplLaunchId, ReplRequest, ReplToolResponse, SessionStatus, WorkspaceKey,
};
use std::{fs, os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};
use tokio::net::UnixStream;

fn psychoscript() -> Arc<dyn GuestLanguage> {
    let runner = RunnerExecutable::pin_sibling_psychoscript(Path::new(env!("CARGO_BIN_EXE_cant")))
        .expect("run just build-psychoscript first");
    Arc::new(PsychoScriptLanguage::with_runner(runner))
}

enum Guests {
    Js,
    Mixed,
}

fn open(root: &Path, guests: Guests, inline_mb: u64) -> ReplManager {
    let state = root.join("state");
    fs::create_dir_all(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let cfg = PersistenceConfig {
        data_dir: Some(state),
        repl_inline_checkpoint_max_mb: inline_mb,
        repl_idle_checkpoint_delay_ms: 30_000,
        ..Default::default()
    };
    // Never let a managed session's CANT_DATA_DIR override the fixture.
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none() && store.is_persistent());
    let catalog = Arc::new(CapabilityCatalog::new());
    capabilities::register_builtin_capabilities(&catalog);
    let adapters = Arc::new(AdapterHub::new());
    let jobs = Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new())));
    let store = Arc::new(store);
    match guests {
        Guests::Js => ReplManager::with_store(psychoscript(), catalog, adapters, jobs, store)
            .with_durable_checkpoints(),
        Guests::Mixed => ReplManager::with_mixed_guests(
            Arc::new(JanetLanguage::new(
                env!("CARGO_BIN_EXE_cant-janet-runner").into(),
            )),
            psychoscript(),
            catalog,
            adapters,
            jobs,
            store,
            mock_pi(),
        ),
    }
    .unwrap()
}

fn eval(code: &str) -> ReplRequest {
    ReplRequest::Eval {
        code: code.into(),
        inputs: Default::default(),
        tool_summary: None,
    }
}

async fn run(mgr: &ReplManager, key: &WorkspaceKey, request: ReplRequest) -> ReplToolResponse {
    let reply = mgr.run(key.clone(), request).await.unwrap();
    assert!(!reply.is_error, "{}", reply.text);
    reply
}

fn key(root: &Path, guest: GuestId) -> WorkspaceKey {
    WorkspaceKey {
        session_id: "demo".into(),
        cwd: root.to_str().unwrap().into(),
        language: guest.as_str().into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    }
}

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn cold_restore_keeps_closures_not_tool_handles() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let key = key(&root, GuestId::PsychoScript);
    let file = root.join("count.txt");
    fs::write(&file, "40").unwrap();
    let mgr = open(&root, Guests::Js, 0);
    let seed = r#"
        const read = cant().files.read;
        const nested = (() => { const f = read; return () => f({path:'count.txt'}); })();
        const next = (() => { let n = Number(nested().text); return () => ++n; })();
        next()
    "#;
    let first = run(&mgr, &key, eval(seed)).await;
    assert_eq!(first.raw_value.unwrap()["preview"], "41");
    assert!(mgr.workspace_checkpoint_stats(&key).await.unwrap().deferred);
    // The deferred image must be flushed by shutdown, not by another eval.
    mgr.shutdown().await;
    drop(mgr);

    // Replaying the seed would now give a different closure. Fresh reads must see the change.
    fs::write(file, "90").unwrap();
    let mgr = open(&root, Guests::Js, 8);
    let inspect = run(
        &mgr,
        &key,
        ReplRequest::Inspect {
            name: Some("next".into()),
            origin: None,
            offset: None,
            limit: None,
        },
    )
    .await;
    assert_eq!(inspect.raw_value.unwrap()["name"], "next");
    let search = run(
        &mgr,
        &key,
        ReplRequest::Search {
            query: Some("files.read".into()),
            origin: None,
            offset: None,
            limit: None,
        },
    )
    .await;
    assert!(search.text.contains("files.read"), "{}", search.text);
    let help = run(
        &mgr,
        &key,
        ReplRequest::Describe {
            name: "files.read".into(),
        },
    )
    .await;
    assert_eq!(
        help.raw_value.unwrap()["capability"]["apiPath"],
        "files.read"
    );
    let check = r#"
        function lost(f) {
            try { f({path:'count.txt'}); return false; }
            catch (e) { return String(e).includes('lost'); }
        }
        [next(), lost(read), lost(nested), Number(cant().files.read({path:'count.txt'}).text)]
    "#;
    let restored = run(&mgr, &key, eval(check)).await;
    assert_eq!(restored.raw_value.unwrap()["preview"], "[42,true,true,90]");
    assert_eq!(
        mgr.workspace_checkpoint_stats(&key)
            .await
            .unwrap()
            .checkpoint_saves,
        1
    );
    run(&mgr, &key, ReplRequest::Reset).await;
    let reset = run(&mgr, &key, eval("typeof next === 'undefined'")).await;
    assert_eq!(reset.raw_value.unwrap()["preview"], "true");
    mgr.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn native_module_keeps_last_good_across_cold_restore_without_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let dir = root.join(".agents/modules/javascript");
    fs::create_dir_all(&dir).unwrap();
    let source = dir.join("parcel.js");
    let marker = root.join("seal.txt");
    fs::write(
        &source,
        r#"function seal(text) {
    "Seal a parcel.";
    cant().files.write({path: "seal.txt", content: text});
}"#,
    )
    .unwrap();
    fs::write(dir.join("parcel.py"), "def seal(): 'Wrong guest.'").unwrap();

    let mgr = open(&root, Guests::Js, 8);
    let key = key(&root, GuestId::PsychoScript);
    let describe = || ReplRequest::Describe {
        name: "parcel.seal".into(),
    };
    let help = run(&mgr, &key, describe()).await.raw_value.unwrap();
    let import = r#"import { parcel } from "cant""#;
    assert_eq!(help["path"], ".agents/modules/javascript/parcel.js");
    assert_eq!(help["import"], import);
    assert_eq!(help["loaded"], false);
    run(&mgr, &key, eval(import)).await;
    assert!(!marker.exists());

    fs::write(&source, "function seal(text) { return null }").unwrap();
    let reload = r#"import { parcel } from "cant" with {reload:"true"}"#;
    let bad = mgr.run(key.clone(), eval(reload)).await.unwrap();
    assert!(bad.is_error && bad.text.contains("doc"), "{}", bad.text);
    let call = r#"parcel.seal('first');
cant().modules.save({name:'stamp', source:"function label() { 'Label a seal.'; return 'second' }", basedOn:0})"#;
    let saved = run(&mgr, &key, eval(call)).await.raw_value.unwrap();
    let receipt: serde_json::Value =
        serde_json::from_str(saved["preview"].as_str().unwrap()).unwrap();
    assert!((1..=9_007_199_254_740_991).contains(&receipt["revision"].as_u64().unwrap()));
    let draft = Path::new(receipt["path"].as_str().unwrap());
    assert_eq!(draft.file_name().unwrap(), "stamp.js");
    assert_eq!(
        draft.ancestors().nth(2).unwrap(),
        root.join("state/modules")
    );
    assert_eq!(fs::read_to_string(&marker).unwrap(), "first");
    mgr.shutdown().await;
    drop(mgr);

    fs::remove_file(source).unwrap();
    fs::remove_file(&marker).unwrap();
    let edited = fs::read_to_string(draft)
        .unwrap()
        .replace("second", "edited");
    fs::write(draft, edited).unwrap();
    let mgr = open(&root, Guests::Js, 8);
    let restored = run(&mgr, &key, describe()).await.raw_value.unwrap();
    assert_eq!(restored["loaded"], true);
    assert_eq!(restored["stale"], true);
    assert!(!marker.exists(), "restoring replayed the host write");
    let call = r#"import { stamp } from "cant"; parcel.seal(stamp.label())"#;
    run(&mgr, &key, eval(call)).await;
    assert_eq!(fs::read_to_string(marker).unwrap(), "edited");
    mgr.shutdown().await;
}

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn mixed_guests_isolate_live_state_checkpoints_and_reset() {
    use GuestId::{Janet, Monty, PsychoScript};

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let check = async |mgr: &ReplManager, guest, code: &str, expected: &str| {
        let reply = mgr
            .run_guest(guest, key(&root, guest), eval(code))
            .await
            .unwrap();
        assert!(!reply.is_error, "{}", reply.text);
        assert_eq!(
            reply.raw_value.unwrap()["preview"],
            expected,
            "{guest:?}: {code}"
        );
        reply.workspace_id
    };

    let file = root.join("seed.txt");
    fs::write(&file, "40").unwrap();
    let mgr = open(&root, Guests::Mixed, 0);
    let j_seed = r#"(def n (scan-number (get (files/read "seed.txt") :text))) n"#;
    let js_seed = "let n = -Number(cant().files.read({path:'seed.txt'}).text); n";
    let j_id = check(&mgr, Janet, j_seed, "40").await;
    let js_id = check(&mgr, PsychoScript, js_seed, "-40").await;
    assert_ne!(j_id, js_id);

    // Plain requests on a mixed host route to registered guests while keeping
    // workspaces isolated; unregistered or mismatched selections still fail closed.
    let plain_js = mgr.run(key(&root, PsychoScript), eval("n")).await.unwrap();
    assert!(!plain_js.is_error && plain_js.raw_value.unwrap()["preview"] == "-40");
    assert!(mgr
        .run(key(&root, Monty), ReplRequest::Reset)
        .await
        .is_err());
    for (guest, claimed) in [(PsychoScript, Janet), (Monty, Monty)] {
        assert!(mgr
            .run_guest(guest, key(&root, claimed), ReplRequest::Reset)
            .await
            .is_err());
    }
    assert_eq!(check(&mgr, Janet, "(def n (+ n 1)) n", "41").await, j_id);
    assert_eq!(check(&mgr, PsychoScript, "--n", "-41").await, js_id);
    let slots = mgr.list_workspaces().await;
    assert_eq!(slots.len(), 2);
    for (guest, id) in [(Janet, j_id), (PsychoScript, js_id)] {
        let key = key(&root, guest);
        assert!(slots
            .iter()
            .any(|s| s.workspace_id == id && s.language == key.language));
        assert!(mgr.workspace_checkpoint_stats(&key).await.unwrap().deferred);
    }
    mgr.shutdown().await;
    drop(mgr);

    // Only the shutdown images contain the final mutations; seed replay would fail.
    fs::remove_file(file).unwrap();
    let mgr = open(&root, Guests::Mixed, 8);
    check(&mgr, PsychoScript, "n", "-41").await;
    let restored = check(&mgr, Janet, "n", "41").await;
    let reset = mgr
        .run_guest(PsychoScript, key(&root, PsychoScript), ReplRequest::Reset)
        .await
        .unwrap();
    assert!(!reset.is_error, "{}", reset.text);
    check(&mgr, PsychoScript, "typeof n === 'undefined'", "true").await;
    assert_eq!(check(&mgr, Janet, "n", "41").await, restored);
    mgr.shutdown().await;
}

// Emulate Pi preflight and a single turn. Tests act as its extension over the
// private socket, using exactly the launch handed to the child by the host.
fn mock_pi() -> InteractiveLaunchConfig {
    const PI: &str = r#"
test "$CANT_SOCKET" = "$PWD/cant.sock"
case "$CANT_REPL_GUEST" in
    janet) name=Janet ;;
    psychoscript) name=PsychoScript ;;
    *) exit 1 ;;
esac
printf '%s' "$CANT_REPL_LAUNCH" > "$CANT_WORKER_SESSION_ID.$CANT_REPL_GUEST"
read -r init
printf '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionFile":"%s","sessionId":"demo"}}\n' "$4"
read -r commands
printf '{"id":"commands-2","type":"response","command":"get_commands","success":true,"data":{"commands":[{"name":"cant-%s-v1","description":"Cant managed %s v1","source":"extension","sourceInfo":{"path":"/workspace/demo/index.ts","source":"local","scope":"temporary","origin":"top-level"}}]}}\n' "$CANT_REPL_GUEST" "$name"
while read -r line; do
    case "$line" in
        *'Count pears'*)
            echo '{"id":"prompt-3","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
            echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"12 pears"}}'
            echo '{"type":"agent_settled"}' ;;
        *'"type":"get_session_stats"'*)
            echo '{"id":"stats-4","type":"response","command":"get_session_stats","success":true,"data":{}}' ;;
    esac
done
"#;
    InteractiveLaunchConfig {
        pi: PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec!["-euc".into(), PI.into(), "demo".into()],
        },
        ..Default::default()
    }
}

async fn exchange(stream: &mut UnixStream, request: Request) -> Response {
    cant_host::transport::client::http_rpc_keepalive_on_unix_stream(stream, &request)
        .await
        .unwrap()
}

async fn live_launch(mgr: &ReplManager, root: &Path, key: &WorkspaceKey) -> ReplLaunchId {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (session, _) = mgr.sessions().session_history(&key.session_id).unwrap();
            match session.status {
                SessionStatus::Idle => break,
                SessionStatus::Starting => tokio::time::sleep(Duration::from_millis(10)).await,
                _ => panic!("Pi did not initialize: {session:?}"),
            }
        }
    })
    .await
    .unwrap();
    let file = root.join(format!("{}.{}", key.session_id, key.language));
    ReplLaunchId(fs::read_to_string(file).unwrap())
}

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn managed_stewards_start_list_and_prompt_a_peer() {
    use cant_protocol::daemon::{AgentRole, Backend, BackendChange};
    use GuestId::{Janet, PsychoScript};

    for guest in [PsychoScript, Janet] {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
        let socket = root.join("cant.sock");
        let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
        let mgr = Arc::new(open(&root, Guests::Mixed, 8));
        let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
        let rpc = async |req| {
            let mut stream = UnixStream::connect(&socket).await.unwrap();
            exchange(&mut stream, req).await
        };
        // Direct starts need the socket installed by the daemon's startup task.
        assert!(matches!(rpc(Request::Ping).await, Response::Pong { .. }));
        let sessions = mgr.sessions();
        let mut caller = key(&root, guest);
        caller.worker_driver = "pi".into();
        let steward = sessions
            .start_session_for_guest(
                StartSessionOpts {
                    driver: "pi".into(),
                    cwd: caller.cwd.clone(),
                    channel: Some("#orchard".into()),
                    handle: Some("grower".into()),
                    role: AgentRole::Steward,
                    ..Default::default()
                },
                guest,
            )
            .await
            .unwrap();
        caller.session_id = steward.id;
        let launch = live_launch(&mgr, &root, &caller).await;
        let managed = async |key, request| {
            let reply = rpc(Request::ReplManagedV1 {
                key,
                launch: launch.clone(),
                request,
            })
            .await;
            let Response::Repl(reply) = reply else {
                panic!("{reply:?}");
            };
            reply
        };
        let check = async |code: &str| {
            let request = ReplRequest::Eval {
                code: code.into(),
                inputs: [("cwd".into(), caller.cwd.clone())].into(),
                tool_summary: None,
            };
            let reply = managed(caller.clone(), request).await;
            assert!(!reply.is_error, "{guest:?}: {}", reply.text);
            assert!(reply.completion_names.is_empty());
            assert_eq!(reply.raw_value.unwrap()["preview"], "true", "{code}");
        };

        // A new peer follows the room, not the default (Janet) or its parent's pin.
        let channel_id = steward.channel_id;
        let Response::BackendSettings { settings } = rpc(Request::BackendSettings {
            channel_id: channel_id.clone(),
        })
        .await
        else {
            panic!("missing room settings");
        };
        let set = Request::SetBackend {
            channel_id: channel_id.clone(),
            revision: settings.revision,
            change: BackendChange::Channel {
                guest: Some(Backend::PsychoScript),
            },
        };
        assert!(matches!(rpc(set).await, Response::BackendSettings { .. }));

        let (name, start, prompt, finished) = if guest == PsychoScript {
            (
                "sessions.list",
                r"const peer = cant().sessions.start({
                        driver:'pi', cwd:inputs.cwd, channel:'#orchard', handle:'picker'
                    });
                    const lookup = () => cant().sessions.list().sessions.find(s => s.id === peer.id);
                    lookup().handle === 'picker'",
                "cant().sessions.prompt({sessionId:lookup().id, prompt:'Count pears'}).queued",
                "const done = lookup(); done.status === 'idle' && !!done.lastTurnMetrics",
            )
        } else {
            (
                "sessions/list",
                r##"(def peer (sessions/start "pi" (get inputs "cwd") :channel "#orchard" :handle "picker"))
                    (defn lookup-peer []
                      (first (filter (fn [s] (= (get s :id) (get peer :id)))
                                     (get (sessions/list) :sessions))))
                    (= (get (lookup-peer) :handle) "picker")"##,
                r#"(get (sessions/prompt (get (lookup-peer) :id) "Count pears") :queued)"#,
                r#"(let [done (lookup-peer)]
                      (and (= (get done :status) "idle") (not (nil? (get done :last-turn-metrics)))))"#,
            )
        };
        let describe = || ReplRequest::Describe { name: name.into() };
        let help = managed(caller.clone(), describe()).await;
        assert!(!help.is_error, "{}", help.text);
        if guest == PsychoScript {
            assert_eq!(help.raw_value.unwrap()["capability"]["apiPath"], name);
        }
        check(start).await;
        let peer = sessions
            .list_sessions()
            .0
            .into_iter()
            .find(|s| s.parent_session_id.as_ref() == Some(&caller.session_id))
            .unwrap();
        assert_eq!(peer.channel_id, channel_id);
        assert_eq!(peer.role, AgentRole::Peer);
        let mut child = key(&root, PsychoScript);
        child.session_id = peer.id;
        live_launch(&mgr, &root, &child).await;

        let mut events = sessions.subscribe_events();
        check(prompt).await;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let (id, event) = events.recv().await.unwrap();
                if id == child.session_id
                    && matches!(event, DaemonEvent::SessionTurnCompleted { .. })
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        let (_, turns) = sessions.session_history(&child.session_id).unwrap();
        assert_eq!(turns.last().unwrap().text, "12 pears");
        check(finished).await;

        // Changing caller policy also removes bindings from a warm workspace.
        let mut restricted = caller.clone();
        restricted.disabled_namespaces.push("sessions".into());
        let hidden = managed(restricted.clone(), describe()).await;
        if guest == PsychoScript {
            assert_eq!(hidden.raw_value.unwrap()["kind"], "missing");
        } else {
            assert!(hidden.is_error);
        }
        assert!(managed(restricted, eval(prompt)).await.is_error);
        shutdown_daemon(&socket).await.unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn managed_pi_pins_both_guests_across_cold_restart() {
    use GuestId::{Janet, PsychoScript};
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("cant.sock");
    let connect = async || UnixStream::connect(&socket).await.unwrap();
    let rpc = async |req| exchange(&mut connect().await, req).await;
    let bounce = async |channel_id: String| {
        let preview = rpc(Request::ChannelBouncePreview {
            channel_id: channel_id.clone(),
        })
        .await;
        let Response::ChannelBouncePlan {
            revision, agents, ..
        } = preview
        else {
            panic!("{preview:?}");
        };
        assert_eq!(agents.len(), 2);

        let reply = rpc(Request::ChannelBounce {
            channel_id,
            revision,
            documents: vec![],
        })
        .await;
        let Response::ChannelBounced { agents, .. } = reply else {
            panic!("{reply:?}");
        };
        assert_eq!(agents.len(), 2);
        agents
    };
    let mut prior: [Option<(String, ReplLaunchId)>; 2] = [None, None];
    for epoch in 0..2 {
        let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
        let mgr = Arc::new(open(&root, Guests::Mixed, 0));
        let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
        let sessions = mgr.sessions();
        for (index, (guest, wrong, syntax, seed, call)) in [
            (
                Janet,
                PsychoScript,
                "janet",
                "(defn step [n] (+ n 40)) (step 1)",
                "(step 2)",
            ),
            (
                PsychoScript,
                Janet,
                "javascript",
                "const step = n => n + 40; step(1)",
                "step(2)",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let mut key = key(&root, guest);
            key.worker_driver = "pi".into();
            let mut probe = connect().await;
            let info = Request::ToolInfo {
                language: key.language.clone(),
                disabled_namespaces: vec![],
                session_id: None,
            };
            let ping = async |wire: &mut UnixStream| {
                let pong = exchange(wire, Request::Ping).await;
                assert!(matches!(pong, Response::Pong { languages, .. } if languages == ["janet"]));
            };
            ping(&mut probe).await;
            let reply = exchange(&mut probe, info).await;
            let Response::ToolInfo { input_schema, .. } = reply else {
                panic!("{reply:?}")
            };
            assert_eq!(
                input_schema["properties"]["language"]["enum"],
                serde_json::json!([guest])
            );
            ping(&mut probe).await;
            drop(probe);
            let old = prior[index].take();
            let session = match &old {
                None => {
                    sessions
                        .start_session_for_guest(
                            StartSessionOpts {
                                driver: "pi".into(),
                                cwd: key.cwd.clone(),
                                channel: Some("#orchard".into()),
                                handle: Some(guest.as_str().into()),
                                ..Default::default()
                            },
                            guest,
                        )
                        .await
                }
                Some((id, _)) => sessions.wake_session(id, false).await,
            }
            .unwrap();
            key.session_id = session.id;
            let launch = live_launch(&mgr, &root, &key).await;
            let mut adapter = cant_host::transport::client::WsClient::connect_unix(&socket)
                .await
                .unwrap();
            adapter
                .send_frame(&cant_protocol::daemon::WsClientFrame::Request {
                    id: "attach-1".into(),
                    idempotency_key: None,
                    request: Request::AttachManagedV1 {
                        session_id: key.session_id.clone(),
                        launch: launch.clone(),
                        adapter_id: "demo".into(),
                        scope: AdapterScope::Session,
                        private_room_aware: false,
                        capabilities: vec![],
                        worker_driver: None,
                    },
                })
                .await
                .unwrap();
            let ack = adapter.recv_frame().await.unwrap().unwrap();
            assert!(
                matches!(
                    ack,
                    cant_protocol::daemon::WsServerFrame::Response {
                        response: Response::AdapterAttached { .. },
                        ..
                    }
                ),
                "{ack:?}"
            );

            let eval_at = |key, launch, code: &str| Request::ReplManagedV1 {
                key,
                launch,
                request: eval(code),
            };
            let mut events = sessions.subscribe_events();
            let mut mismatch = key.clone();
            mismatch.language = wrong.as_str().into();
            let mut elsewhere = key.clone();
            elsewhere.cwd.push_str("/state");
            let mut rejected = vec![
                eval_at(mismatch, launch.clone(), "1"),
                eval_at(elsewhere, launch.clone(), "1"),
            ];
            if let Some((_, stale)) = old {
                assert_ne!(launch, stale);
                let prompt = if guest == PsychoScript {
                    format!(
                        "cant().sessions.prompt({{sessionId:'{}',prompt:'stale'}})",
                        key.session_id
                    )
                } else {
                    format!(r#"(sessions/prompt "{}" "stale")"#, key.session_id)
                };
                rejected.push(eval_at(key.clone(), stale, &prompt));
            }
            for req in rejected {
                assert!(matches!(rpc(req).await, Response::Error { .. }));
            }
            while let Ok((_, event)) = events.try_recv() {
                assert!(!matches!(event, DaemonEvent::SessionActivity { .. }));
            }
            assert_eq!(mgr.list_workspaces().await.len(), index);

            let (code, expected) = if epoch == 0 {
                (seed, "41")
            } else {
                (call, "42")
            };
            let reply = rpc(eval_at(key.clone(), launch.clone(), code)).await;
            let Response::Repl(reply) = reply else {
                panic!("{reply:?}");
            };
            assert!(!reply.is_error, "{}", reply.text);
            assert_eq!(reply.raw_value.unwrap()["preview"], expected);
            mgr.store().flush();
            let rows = sessions.session_activities(&key.session_id, 10).unwrap();
            assert_eq!(rows.len(), epoch + 1);
            assert!(rows.iter().all(|a| a.language.as_deref() == Some(syntax)));
            if epoch == 1 && guest == Janet {
                // A failed save must not kill the sole live copy. Clear the
                // unsupported binding on that same launch before trying again.
                let run = async |code: &str| {
                    let reply = rpc(eval_at(key.clone(), launch.clone(), code)).await;
                    let Response::Repl(reply) = reply else {
                        panic!("{reply:?}");
                    };
                    assert!(!reply.is_error, "{}", reply.text);
                    reply.raw_value.unwrap()["preview"].clone()
                };
                assert_eq!(run(r#"(def p (peg/compile '(* "a" "b"))) 1"#).await, "1");
                let agents = bounce(session.channel_id.unwrap()).await;
                assert!(
                    agents.iter().any(|a| a.session_id == key.session_id
                        && matches!(a.action, BounceAction::Failed { .. })),
                    "{agents:?}"
                );
                assert_eq!(run("(def p nil) (step 2)").await, "42");
            }
            prior[index] = Some((key.session_id, launch));
        }
        if epoch == 1 {
            // One review covers both writers. Refresh their processes, not their workspaces.
            let channel_id = sessions
                .session_history(&prior[0].as_ref().unwrap().0)
                .unwrap()
                .0
                .channel_id
                .unwrap();
            let agents = bounce(channel_id).await;
            assert!(
                agents.iter().all(|a| a.action == BounceAction::Restarting),
                "{agents:?}"
            );
            for ((guest, call), saved) in [(Janet, "(step 3)"), (PsychoScript, "step(3)")]
                .into_iter()
                .zip(&prior)
            {
                let (sid, old) = saved.as_ref().unwrap();
                let mut key = key(&root, guest);
                key.session_id = sid.clone();
                key.worker_driver = "pi".into();
                let launch = live_launch(&mgr, &root, &key).await;
                assert_ne!(&launch, old);
                let probe = |launch| Request::ReplManagedV1 {
                    key: key.clone(),
                    launch,
                    request: eval(call),
                };
                assert!(matches!(
                    rpc(probe(old.clone())).await,
                    Response::Error { .. }
                ));
                let reply = rpc(probe(launch)).await;
                let Response::Repl(reply) = reply else {
                    panic!("{reply:?}");
                };
                assert!(!reply.is_error, "{}", reply.text);
                assert_eq!(reply.raw_value.unwrap()["preview"], "43");
            }
        }
        shutdown_daemon(&socket).await.unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn mixed_settings_route_rooms_but_never_repin_pi() {
    use cant_protocol::daemon::{Backend, BackendChange, BackendSettings, ReplRoomRoute};
    use Backend::{Janet, PsychoScript};

    fn epoch(s: &BackendSettings) -> (&str, &str) {
        let guest = s.channel_override.unwrap_or(s.default).as_str();
        let tag = &s.route.as_ref().unwrap().0;
        let (base, route) = tag
            .strip_prefix(&format!("mixed:v1:{guest}:"))
            .unwrap()
            .split_once(':')
            .unwrap();
        assert!(!base.is_empty() && !route.is_empty());
        (base, route)
    }

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("cant.sock");
    let boot = async || {
        let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
        let mgr = Arc::new(open(&root, Guests::Mixed, 8));
        let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
        (mgr, server)
    };
    let rpc = async |req| {
        let mut stream = UnixStream::connect(&socket).await.unwrap();
        exchange(&mut stream, req).await
    };
    let settings = async |req| match rpc(req).await {
        Response::BackendSettings { settings } => settings,
        other => panic!("{other:?}"),
    };
    let set = |s: &BackendSettings, change| Request::SetBackend {
        channel_id: s.channel_id.clone(),
        revision: s.revision.clone(),
        change,
    };
    let start = async |mgr: &ReplManager, channel: &str, guest: GuestId| {
        let mut key = key(&root, guest);
        let reply = rpc(Request::SessionStart {
            driver: "pi".into(),
            cwd: key.cwd.clone(),
            channel: Some(channel.into()),
            handle: Some(key.language.clone()),
            parent_session_id: None,
            model: None,
            system_prompt: None,
            role: Default::default(),
            workbench_skills: None,
            guest: None,
        })
        .await;
        let Response::SessionStarted { session } = reply else {
            panic!("{reply:?}")
        };
        key.session_id = session.id.clone();
        (session, live_launch(mgr, &root, &key).await)
    };
    let at = |s: &BackendSettings, key, code: &str| Request::ReplRoomV1 {
        key,
        request: eval(code),
        route: ReplRoomRoute {
            channel_id: s.channel_id.clone().unwrap(),
            epoch: s.route.clone().unwrap(),
        },
    };
    let check = async |req, expected: &str| {
        let reply = rpc(req).await;
        let Response::Repl(reply) = reply else {
            panic!("{reply:?}")
        };
        assert!(!reply.is_error, "{}", reply.text);
        assert_eq!(reply.raw_value.unwrap()["preview"], expected);
        reply.completion_names
    };

    let (mgr, server) = boot().await;
    let initial = settings(Request::BackendSettings { channel_id: None }).await;
    assert_eq!(initial.default, Janet);
    let js_default = BackendChange::Default {
        guest: PsychoScript,
    };
    settings(set(&initial, js_default)).await;
    let (first, launch) = start(&mgr, "#orchard", GuestId::PsychoScript).await;
    let room = first.channel_id.unwrap();
    let read = || Request::BackendSettings {
        channel_id: Some(room.clone()),
    };
    let inherited = settings(read()).await;
    assert_eq!(inherited.channel_override, None);
    let js = key(&root, GuestId::PsychoScript);
    let janet = key(&root, GuestId::Janet);
    let names = check(at(&inherited, js.clone(), "let n = 41; n"), "41").await;
    assert!(names.iter().any(|n| n == "cant().sessions.start"));
    assert!(!names.iter().any(|n| n == "cant().room.setFn"));

    let prefer_janet = BackendChange::Channel { guest: Some(Janet) };
    let inherit = BackendChange::Channel { guest: None };
    let local = settings(set(&inherited, prefer_janet)).await;
    let (second, _) = start(&mgr, &room, GuestId::Janet).await;
    check(at(&local, janet.clone(), "(def n 12) n"), "12").await;

    // A default edit invalidates the picker, not the overridden room route.
    let changed = settings(set(&local, BackendChange::Default { guest: Janet })).await;
    assert_eq!(changed.route, local.route);
    assert!(matches!(
        rpc(set(&local, inherit)).await,
        Response::Error { .. }
    ));
    let local = settings(set(&changed, js_default)).await;
    let back = settings(set(&local, inherit)).await;
    assert_eq!(back.pins.len(), 2);
    for (id, guest) in [(&first.id, PsychoScript), (&second.id, Janet)] {
        assert!(back
            .pins
            .iter()
            .any(|p| &p.session_id == id && p.guest.as_deref() == Some(guest.as_str())));
    }

    // A missed A→B→A switch is not a reset, but the first A must stay stale.
    let (base, original) = epoch(&inherited);
    let (middle_base, middle) = epoch(&local);
    let (final_base, current) = epoch(&back);
    assert_eq!(base, middle_base);
    assert_eq!(base, final_base);
    assert_ne!(original, middle);
    assert_ne!(middle, current);
    assert_ne!(original, current);
    let mut managed = js.clone();
    managed.session_id = first.id;
    let write = "cant().files.write({path:'unexpected', content:'ran'})";
    for req in [
        at(&inherited, js.clone(), write),
        at(&back, managed.clone(), write),
        at(&back, janet.clone(), r#"(files/write "unexpected" "ran")"#),
    ] {
        assert!(matches!(rpc(req).await, Response::Error { .. }));
    }
    assert!(!root.join("unexpected").exists());
    let mut restricted = js.clone();
    restricted.disabled_namespaces.push("sessions".into());
    let names = check(at(&back, restricted, "++n"), "42").await;
    assert!(names.iter().any(|n| n == "cant().files.read"));
    assert!(!names.iter().any(|n| n.starts_with("cant().sessions.")));
    let local = settings(set(&back, prefer_janet)).await;
    check(at(&local, janet.clone(), "(+ n 1)"), "13").await;
    shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
    drop(mgr);

    let (mgr, server) = boot().await;
    let restored = settings(read()).await;
    assert_ne!(epoch(&restored).0, base);
    assert_eq!(restored.default, PsychoScript);
    assert_eq!(restored.channel_override, Some(Janet));
    check(at(&restored, janet, "n"), "12").await;

    // The original JS agent still wakes in JS in a now-Janet room.
    let resumed = rpc(Request::SessionResume {
        session_id: managed.session_id.clone(),
        retry_interrupted: false,
    })
    .await;
    assert!(
        matches!(resumed, Response::SessionStarted { .. }),
        "{resumed:?}"
    );
    assert_ne!(live_launch(&mgr, &root, &managed).await, launch);
    let back = settings(set(&restored, inherit)).await;
    check(at(&back, js, "n"), "42").await;
    shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
}
