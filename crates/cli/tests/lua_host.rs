//! Real Lua workers with private sockets, storage and module roots.
use cant_host::{
    adapter::AdapterHub,
    capabilities,
    capability::CapabilityCatalog,
    config::{GuestId, PersistenceConfig},
    daemon::{run_daemon_with_guard, shutdown_daemon, DaemonSocketGuard},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    repl::ReplManager,
    runner_process::RunnerExecutable,
    sessions::{driver::InteractiveLaunchConfig, pi_rpc::PiLaunchConfig, StartSessionOpts},
    store::StateStore,
};
use cant_lang_lua::LuaLanguage;
use cant_protocol::daemon::{
    AgentRole, DaemonRequest as Request, DaemonResponse as Response, ReplLaunchId, ReplRequest,
    WorkspaceKey,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
const WORKER: &str = env!("CARGO_BIN_EXE_cant-lua-runner");
fn open(root: &Path, worker: &Path, mixed: bool) -> ReplManager {
    let state = root.join("state");
    fs::create_dir_all(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let cfg = PersistenceConfig {
        data_dir: Some(state),
        ..Default::default()
    };
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none() && store.is_persistent());
    let catalog = Arc::new(CapabilityCatalog::new());
    capabilities::register_builtin_capabilities(&catalog);
    let hub = Arc::new(AdapterHub::new());
    let jobs = Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new())));
    let lua = Arc::new(LuaLanguage::with_runner(
        RunnerExecutable::pin(worker, None, "cant-lua").unwrap(),
    ));
    if mixed {
        ReplManager::with_mixed_guests_list(
            Arc::new(cant_lang_janet::JanetLanguage::new(
                env!("CARGO_BIN_EXE_cant-janet-runner").into(),
            )),
            vec![lua],
            catalog,
            hub,
            jobs,
            Arc::new(store),
            mock_pi(),
        )
        .unwrap()
    } else {
        ReplManager::with_store(lua, catalog, hub, jobs, Arc::new(store))
            .with_durable_checkpoints()
            .unwrap()
    }
}
fn eval(code: &str) -> ReplRequest {
    ReplRequest::Eval {
        code: code.into(),
        inputs: Default::default(),
        tool_summary: None,
    }
}
fn key(root: &Path) -> WorkspaceKey {
    WorkspaceKey {
        session_id: "demo".into(),
        cwd: root.to_str().unwrap().into(),
        language: "lua".into(),
        disabled_namespaces: vec![],
        worker_driver: "pi".into(),
        env: Default::default(),
    }
}
#[tokio::test]
async fn shared_cells_survive_rebuilt_worker_but_bad_hmac_is_lost() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let key = key(&root);
    let a = open(&root, Path::new(WORKER), false);
    let program = "local n=0; function inc() n=n+1; return n end;
        function get() return n end; saved=files.read; answer=41; return inc()";
    let r = a.run(key.clone(), eval(program)).await.unwrap();
    assert!(!r.is_error, "{}", r.text);
    a.shutdown().await;
    drop(a);
    // Check candidate admission independently of restoring the VM.
    let check = || {
        Command::new(env!("CARGO_BIN_EXE_cant"))
            .args(["checkpoint-check", "--data-dir"])
            .arg(root.join("state"))
            .output()
            .unwrap()
    };
    let report = check();
    assert!(
        report.status.success(),
        "{}",
        String::from_utf8_lossy(&report.stderr)
    );
    let worker = root.join("rebuilt");
    fs::copy(WORKER, &worker).unwrap();
    // Modifying a signed Mach-O binary invalidates its signature.
    #[cfg(target_os = "linux")]
    fs::OpenOptions::new()
        .append(true)
        .open(&worker)
        .unwrap()
        .write_all(&[0])
        .unwrap();
    let b = open(&root, &worker, false);
    let r = b
        .run(key.clone(), eval("{inc(),get(),answer+1}"))
        .await
        .unwrap();
    assert!(!r.is_error, "{}", r.text);
    assert_eq!(r.raw_value.unwrap()["preview"], "[2,2,42]");
    let r = b.run(key.clone(), eval("saved({})")).await.unwrap();
    assert!(r.is_error && r.text.contains("retired-tool"), "{}", r.text);
    b.shutdown().await;
    drop(b);
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute(
        "ATTACH DATABASE ?1 AS fixture",
        [root.join("state/cant.db").to_str().unwrap()],
    )
    .unwrap();
    assert_eq!(
        db.execute("UPDATE fixture.repl_checkpoints SET tag=zeroblob(32)", [])
            .unwrap(),
        1
    );
    drop(db);
    assert!(!check().status.success());
    let c = open(&root, &worker, false);
    let r = c.run(key.clone(), eval("answer")).await.unwrap();
    assert_eq!(r.status, "lost", "{}", r.text);
    assert!(!c.run(key, ReplRequest::Reset).await.unwrap().is_error);
    c.shutdown().await;
}

#[tokio::test]
async fn unsupported_globals_are_live_only_until_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let manager = open(&root, Path::new(WORKER), false);
    let run = async |source: &str| manager.run(key(&root), eval(source)).await.unwrap();
    let live = run("job=coroutine.create(function() return 9 end)").await;
    assert!(
        !live.is_error && live.text.contains("job = nil"),
        "{}",
        live.text
    );
    let fixed = run("local ok,n=coroutine.resume(job); job=nil; return n").await;
    assert!(!fixed.is_error, "{}", fixed.text);
    assert_eq!(fixed.raw_value.unwrap()["preview"], "9");
    manager.shutdown().await;
}

#[test]
fn mounted_tools_and_pure_computation() {
    let source="local resolve=...; return {twice=function(n) return n*2 end, reader=function() return resolve('files.read') end}";
    let exports = json!([{"name":"demo.twice","signature":"demo.twice(n)"},{"name":"demo.reader","signature":"demo.reader()"}]);
    let sha = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&json!(["lua", [], source, exports])).unwrap())
    );
    let mount =
        json!({"name":"helpers","language":"lua","source":source,"exports":exports,"sha256":sha});
    let run = |flag: &str, input: &Value| {
        let mut cmd = Command::new(WORKER)
            .arg(flag)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        serde_json::to_writer(cmd.stdin.take().unwrap(), input).unwrap();
        cmd.wait_with_output().unwrap()
    };
    let r = run("--check-prelude", &mount);
    assert_eq!(r.stdout, b"true");
    let compute = |s: &str| {
        run(
            "--room-compute",
            &json!({"language":"lua","source":s,"state":{"n":21},"preludes":[mount]}),
        )
    };
    assert_eq!(
        compute("function(s) return demo.twice(s.n) end").stdout,
        b"42"
    );
    assert!(!compute("function(s) pcall(demo.reader);return s end")
        .status
        .success());
    let mut proc = Command::new(WORKER)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = proc.stdin.take().unwrap();
    for (i, code) in [
        "saved=demo.reader(); return demo.twice(21)",
        "saved{}",
        "demo.twice=1",
    ]
    .iter()
    .enumerate()
    {
        let req = json!({
            "type":"execute","runId":format!("r{i}"),"inputs":{},
            "bindings": {"apiPaths":[["files","read"]],"languageBindings":[{
                "path":["files","read"],"name":"files.read","signature":"files.read(args)",
                "doc":"read","kind":"object"
            }]},
            "program":{"format":"lua","source":code,"repl":{"op":"eval"}},"preludes":[mount]
        });
        writeln!(out, "{req}").unwrap();
    }
    writeln!(out, "{}", json!({"type":"shutdown"})).unwrap();
    drop(out);
    let frames: Vec<Value> =
        serde_json::Deserializer::from_slice(&proc.wait_with_output().unwrap().stdout)
            .into_iter()
            .map(Result::unwrap)
            .collect();
    assert_eq!(frames.len(), 4, "{frames:?}");
    assert_eq!(frames[1]["value"]["preview"], "42");
    assert!(frames[2]["error"]["message"]
        .as_str()
        .unwrap()
        .contains("retired-tool"));
    assert_eq!(frames[3]["ok"], false);
}

#[test]
fn modules_use_explicit_atomic_reload_and_no_restore_replay() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path().canonicalize().unwrap();
    let work = home.join("work");
    let state = home.join("state");
    fs::create_dir(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let repo = work.join(".agents/modules/lua");
    let global = home.join(".agents/modules/lua");
    fs::create_dir_all(&repo).unwrap();
    fs::create_dir_all(&global).unwrap();
    fs::write(
        global.join("base.lua"),
        "return {n=function() return 3 end}",
    )
    .unwrap();
    let path = repo.join("card.lua");
    fs::write(
        &path,
        "return {label=function() return files.read{path='note'}.text end}",
    )
    .unwrap();
    fs::write(work.join("note"), "before").unwrap();
    let config = home.join("config.json");
    fs::write(&config, r#"{"language":"lua"}"#).unwrap();
    let cmd = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_cant"))
            .env_clear()
            .env("HOME", &home)
            .env("PATH", "/usr/bin:/bin")
            .env("CANT_CONFIG", &config)
            .env("CANT_SOCKET", home.join("cant.sock"))
            .env("CANT_DATA_DIR", &state)
            .current_dir(&work)
            .args(args)
            .output()
            .unwrap()
    };
    let call = |code: &str| {
        let r = cmd(&["repl", "--language", "lua", code]);
        let text = String::from_utf8(r.stdout).unwrap();
        assert!(
            r.status.success(),
            "{text} {}",
            String::from_utf8_lossy(&r.stderr)
        );
        text
    };
    let result = std::panic::catch_unwind(|| {
        assert!(
            call("cant.import('card'); cant.import('base'); saved=card.label(); return saved")
                .contains("before")
        );
        call("rev=modules.save{name='draft',source='return {n=function() return 2 end}',basedOn=0}.revision");
        assert!(call("cant.import('draft');return base.n()+draft.n()").contains("⇒ 5"));
        call("modules.save{name='draft',source='return {n=function() return 7 end}',basedOn=rev}");
        assert!(call("cant.reload('draft');return draft.n()").contains("⇒ 7"));
        assert!(cmd(&["shutdown"]).status.success());
        fs::write(work.join("note"), "after").unwrap();
        fs::write(&path, "return {label=42}").unwrap();
        assert!(call(
            "assert(not pcall(cant.reload,'card'));return {saved,card.label(),draft.n(),base.n()}"
        )
        .contains(r#"["before","after",7,3]"#));
        fs::write(path, "return {label=function() return 'new' end}").unwrap();
        assert!(call("cant.reload('card');return card.label()").contains("new"));
    });
    let _ = cmd(&["shutdown"]);
    if let Err(e) = result {
        std::panic::resume_unwind(e)
    }
}

fn mock_pi() -> InteractiveLaunchConfig {
    const PI: &str = r#"
test "$CANT_SOCKET" = "$PWD/cant.sock"
case "$CANT_REPL_GUEST" in
    janet) name=Janet ;;
    lua) name=Lua ;;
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

async fn launch(root: &Path, sid: &str, guest: &str) -> ReplLaunchId {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(id) = fs::read_to_string(root.join(format!("{sid}.{guest}"))) {
                if !id.is_empty() {
                    return ReplLaunchId(id);
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn rpc(socket: &Path, request: Request) -> Response {
    let mut stream = tokio::net::UnixStream::connect(socket).await.unwrap();
    cant_host::transport::client::http_rpc_keepalive_on_unix_stream(&mut stream, &request)
        .await
        .unwrap()
}

#[tokio::test]
async fn late_adapter_cannot_displace_a_durable_user_root() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("cant.sock");
    let mut key = key(&root);
    for cold in [false, true] {
        let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
        let mgr = Arc::new(open(&root, Path::new(WORKER), true));
        let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
        assert!(matches!(
            rpc(&socket, Request::Ping).await,
            Response::Pong { .. }
        ));
        if cold {
            mgr.sessions()
                .wake_session(&key.session_id, false)
                .await
                .unwrap();
        } else {
            key.session_id = mgr
                .sessions()
                .start_session_for_guest(
                    StartSessionOpts {
                        driver: "pi".into(),
                        cwd: key.cwd.clone(),
                        channel: Some("#orchard".into()),
                        handle: Some("picker".into()),
                        ..Default::default()
                    },
                    GuestId::Lua,
                )
                .await
                .unwrap()
                .id;
        }
        let id = launch(&root, &key.session_id, "lua").await;
        fs::remove_file(root.join(format!("{}.lua", key.session_id))).unwrap();
        let run = async |request| {
            let reply = rpc(
                &socket,
                Request::ReplManagedV1 {
                    key: key.clone(),
                    launch: id.clone(),
                    request,
                },
            )
            .await;
            let Response::Repl(r) = reply else {
                panic!("{reply:?}")
            };
            assert!(!r.is_error, "{}", r.text);
            r.raw_value.unwrap()
        };
        if !cold {
            run(eval("card = 1; kept = 40")).await;
        }
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (_, rejected) = mgr.adapters().attach(
            "demo".into(),
            key.session_id.clone(),
            cant_protocol::daemon::AdapterScope::Global,
            false,
            None,
            serde_json::from_value(json!([{
                "toolName":"card/open", "apiPath":["card","open"],
                "description":"Open card", "paramsSchema":{"type":"object"}
            }]))
            .unwrap(),
            tx,
        );
        assert!(rejected.is_empty(), "{rejected:?}");
        if cold {
            let inspect = run(ReplRequest::Inspect {
                name: Some("card".into()),
                origin: None,
                offset: None,
                limit: None,
            })
            .await;
            assert_eq!(inspect["origin"], "user");
            assert_eq!(run(eval("card = nil; return kept")).await["preview"], "41");
            assert_eq!(run(eval("type(card.open)")).await["value"], "function");
        } else {
            // Only the checkpoint taken *after* the collision contains 41.
            assert_eq!(
                run(eval("kept = kept + card; return kept")).await["preview"],
                "41"
            );
        }
        shutdown_daemon(&socket).await.unwrap();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn janet_starts_lua_peer_with_exact_managed_route() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("cant.sock");
    let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
    let mgr = Arc::new(open(&root, Path::new(WORKER), true));
    let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
    let call = |request| rpc(&socket, request);
    assert!(matches!(call(Request::Ping).await, Response::Pong { .. }));
    let mut parent = key(&root);
    parent.language = "janet".into();
    parent.session_id = mgr
        .sessions()
        .start_session_for_guest(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: parent.cwd.clone(),
                channel: Some("#orchard".into()),
                handle: Some("grower".into()),
                role: AgentRole::Steward,
                ..Default::default()
            },
            GuestId::Janet,
        )
        .await
        .unwrap()
        .id;
    let stamp = launch(&root, &parent.session_id, "janet").await;
    let start = r##"(sessions/start "pi" (get inputs "cwd")
                       :guest "lua" :channel "#orchard" :handle "picker")"##;
    let started = call(Request::ReplManagedV1 {
        key: parent.clone(),
        launch: stamp.clone(),
        request: ReplRequest::Eval {
            code: start.into(),
            inputs: [("cwd".into(), parent.cwd.clone())].into(),
            tool_summary: None,
        },
    })
    .await;
    assert!(
        matches!(&started,Response::Repl(r) if !r.is_error),
        "{started:?}"
    );
    let mut child = key(&root);
    child.session_id = mgr
        .sessions()
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.parent_session_id.as_ref() == Some(&parent.session_id))
        .unwrap()
        .id;
    let id = launch(&root, &child.session_id, "lua").await;
    let check = async |stamp| {
        call(Request::ReplManagedV1 {
            key: child.clone(),
            launch: stamp,
            request: eval("files.list{path='.'} ~= nil"),
        })
        .await
    };
    let result = check(id).await;
    assert!(
        matches!(&result,Response::Repl(r) if !r.is_error&&r.raw_value.as_ref().unwrap()["preview"]=="true"),
        "{result:?}"
    );
    assert!(!matches!(check(stamp).await,Response::Repl(r) if !r.is_error));
    shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
}
