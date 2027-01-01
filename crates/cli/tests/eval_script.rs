//! End-to-end integration tests for stateless `DaemonRequest::EvalScript`
//! across Janet, Monty, and (opt-in) PsychoScript guests.

use cant_host::{
    adapter::AdapterHub,
    capabilities,
    capability::CapabilityCatalog,
    config::PersistenceConfig,
    daemon::{run_daemon_with_guard, shutdown_daemon, DaemonSocketGuard},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    language::GuestLanguage,
    repl::ReplManager,
    runner_process::RunnerExecutable,
    store::StateStore,
    transport::{client::http_rpc, DaemonEndpoint},
};
use cant_lang_janet::JanetLanguage;
use cant_lang_monty::MontyLanguage;
use cant_lang_psychoscript::PsychoScriptLanguage;
use cant_protocol::daemon::{CodeBackend, DaemonRequest, DaemonResponse, EvalBinding};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixStream},
};

fn open_mixed(state: &Path, extra: Vec<Arc<dyn GuestLanguage>>) -> Arc<ReplManager> {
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

    let mut additional: Vec<Arc<dyn GuestLanguage>> = vec![
        monty,
        Arc::new(cant_lang_lua::LuaLanguage::with_runner(
            RunnerExecutable::from(PathBuf::from(env!("CARGO_BIN_EXE_cant-lua-runner"))),
        )),
    ];
    additional.extend(extra);

    Arc::new(
        ReplManager::with_mixed_guests_list(
            janet,
            additional,
            catalog,
            adapters,
            jobs,
            store,
            Default::default(),
        )
        .unwrap(),
    )
}

async fn spawn_http_echo() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"ok":true,"source":"local-http"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://127.0.0.1:{}", addr.port()), handle)
}

fn preflight_disabled() -> Vec<String> {
    [
        "llm",
        "sessions",
        "workspaces",
        "channels",
        "daemon",
        "ctx",
        "room",
        "peers",
        "jobs",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

#[tokio::test]
async fn eval_script_native_guests_return_json_with_stateless_caps_and_disabled_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let work = dir.path().join("work");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&work).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(work.join("note.txt"), "hello-eval-script\n").unwrap();

    let (http_url, http_task) = spawn_http_echo().await;
    let mgr = open_mixed(&state, vec![]);
    let cwd = work.canonicalize().unwrap().display().to_string();
    let sock = dir.path().join("cant.sock");
    let guard = DaemonSocketGuard::bind(&sock).await.unwrap();
    let daemon = tokio::spawn(run_daemon_with_guard(guard, Arc::clone(&mgr)));
    let endpoint = DaemonEndpoint::Unix(sock.clone());

    let rpc = |req: DaemonRequest| {
        let ep = endpoint.clone();
        async move { http_rpc(&ep, &req, None).await.unwrap() }
    };

    let lua_code = r#"
        print('checking')
        return {note=files.read{path=inputs.path}.text, denied=sessions==nil,
                empty=json.array{}, missing=cant.null}
    "#;
    let lua = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Lua,
        code: lua_code.into(),
        inputs: BTreeMap::from([("path".into(), "note.txt".into())]),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(10000),
    })
    .await;
    let DaemonResponse::EvalScript {
        ok: true,
        value: Some(value),
        console,
        ..
    } = lua
    else {
        panic!("{lua:?}")
    };
    assert_eq!(
        value,
        json!({"note":"hello-eval-script\n","denied":true,"empty":[],"missing":null})
    );
    assert!(console.iter().any(|s| s.contains("checking")));

    // 1. Janet: native JSON (keyword keys, mutable table & array, nil/cant/null),
    // stateless files/read, system/run (with env), http/request, inputs, console.
    let janet_code = r#"
(print "janet-preflight-log")
(def txt (string/trim (get (files/read "note.txt") :text)))
(def env-val (string/trim (get (system/run ["sh" "-c" "printf '%s' \"$BEAVER_TAG\""]) :stdout)))
(def http-resp (get (http/request (get inputs "url")) :body))
@{:run true
  :reason txt
  :env env-val
  :http (get http-resp "source")
  :items @[1 2 3]
  :explicit_null cant/null}
"#;
    let resp = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Janet,
        code: janet_code.into(),
        inputs: BTreeMap::from([("url".into(), http_url.clone())]),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: BTreeMap::from([("BEAVER_TAG".into(), "preflight-42".into())]),
        timeout_ms: Some(15_000),
    })
    .await;
    match resp {
        DaemonResponse::EvalScript {
            ok,
            value,
            error,
            console,
            ..
        } => {
            assert!(ok, "janet eval failed: {error:?}");
            assert_eq!(
                value,
                Some(json!({
                    "run": true,
                    "reason": "hello-eval-script",
                    "env": "preflight-42",
                    "http": "local-http",
                    "items": [1, 2, 3],
                    "explicit_null": null
                }))
            );
            assert!(
                console.iter().any(|l| l.contains("janet-preflight-log")),
                "expected console capture, got: {console:?}"
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // Top-level nil in Janet maps cleanly to JSON null.
    let nil_resp = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Janet,
        code: "nil".into(),
        inputs: Default::default(),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(10_000),
    })
    .await;
    assert!(matches!(
        nil_resp,
        DaemonResponse::EvalScript {
            ok: true,
            value: Some(serde_json::Value::Null),
            ..
        }
    ));

    // 2. Janet: disabled namespaces structurally unavailable + non-JSON return rejected cleanly.
    let blocked = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Janet,
        code: "(sessions/list)".into(),
        inputs: Default::default(),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(10_000),
    })
    .await;
    assert!(matches!(
        blocked,
        DaemonResponse::EvalScript {
            ok: false,
            value: None,
            error: Some(_),
            ..
        }
    ));

    let bad_janet = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Janet,
        code: "(fn [x] x)".into(),
        inputs: Default::default(),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(10_000),
    })
    .await;
    assert!(matches!(
        bad_janet,
        DaemonResponse::EvalScript {
            ok: false,
            value: None,
            error: Some(_),
            ..
        }
    ));

    // 3. Monty: native JSON, datetime (DateTimeSource::System), files.read,
    // system.run (with env), http.request, inputs, None -> null.
    let monty_code = r#"
import datetime
from cant import files, system, http
print("monty-preflight-log")
today = datetime.date.today().isoformat()
now_utc = datetime.datetime.now(datetime.timezone.utc)
assert len(today) == 10 and now_utc.year >= 2025
txt = files.read("note.txt").text.strip()
env_val = system.run(["sh", "-c", 'printf "%s" "$BEAVER_TAG"']).stdout.strip()
http_resp = http.request(inputs["url"]).body
{"run": True, "reason": txt, "env": env_val, "http": http_resp["source"], "items": [1, 2], "empty": None}
"#;
    let resp = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Monty,
        code: monty_code.into(),
        inputs: BTreeMap::from([("url".into(), http_url.clone())]),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: BTreeMap::from([("BEAVER_TAG".into(), "py-99".into())]),
        timeout_ms: Some(15_000),
    })
    .await;
    match resp {
        DaemonResponse::EvalScript {
            ok,
            value,
            error,
            console,
            ..
        } => {
            assert!(ok, "monty eval failed: {error:?}");
            assert_eq!(
                value,
                Some(json!({
                    "run": true,
                    "reason": "hello-eval-script",
                    "env": "py-99",
                    "http": "local-http",
                    "items": [1, 2],
                    "empty": null
                }))
            );
            assert!(
                console.iter().any(|l| l.contains("monty-preflight-log")),
                "expected console capture, got: {console:?}"
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 4. Monty: disabled namespace fails cleanly + non-JSON return rejected with JsonValueError.
    let blocked_py = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Monty,
        code: "from cant import llm\nllm.ask('hi')".into(),
        inputs: Default::default(),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(10_000),
    })
    .await;
    assert!(matches!(
        blocked_py,
        DaemonResponse::EvalScript {
            ok: false,
            value: None,
            error: Some(_),
            ..
        }
    ));

    let bad_py = rpc(DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Monty,
        code: "def f():\n    return 1\nf".into(),
        inputs: Default::default(),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(10_000),
    })
    .await;
    match bad_py {
        DaemonResponse::EvalScript {
            ok, value, error, ..
        } => {
            assert!(!ok && value.is_none());
            assert!(
                error.as_deref().unwrap_or("").contains("JsonValueError"),
                "expected JsonValueError, got {error:?}"
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 5. Stateless guarantee: zero REPL workspaces created in ReplManager or SQLite.
    assert!(mgr.list_workspaces().await.is_empty());

    // 6. Plain DaemonRequest::Repl works in both Janet and Monty on the same mixed daemon
    //    with isolated persistent bindings, and Monty datetime works in stateful workspaces too.
    let key_for = |lang: &str| cant_protocol::daemon::WorkspaceKey {
        session_id: "cli".into(),
        cwd: cwd.clone(),
        language: lang.into(),
        disabled_namespaces: vec![],
        worker_driver: "agy".into(),
        env: BTreeMap::new(),
    };
    let eval_req = |code: &str| cant_protocol::daemon::ReplRequest::Eval {
        code: code.into(),
        inputs: BTreeMap::new(),
        tool_summary: None,
    };
    let janet_r1 = rpc(DaemonRequest::Repl {
        key: key_for("janet"),
        request: eval_req("(def shared-x 41) shared-x"),
    })
    .await;
    assert!(
        matches!(janet_r1, DaemonResponse::Repl(ref r) if !r.is_error && r.text.contains("41"))
    );
    let monty_r1 = rpc(DaemonRequest::Repl {
        key: key_for("monty"),
        request: eval_req(
            "import datetime\nshared_x = datetime.date.today().year\nshared_x >= 2025",
        ),
    })
    .await;
    assert!(
        matches!(monty_r1, DaemonResponse::Repl(ref r) if !r.is_error && r.text.contains("True"))
    );
    let janet_r2 = rpc(DaemonRequest::Repl {
        key: key_for("janet"),
        request: eval_req("(+ shared-x 1)"),
    })
    .await;
    assert!(
        matches!(janet_r2, DaemonResponse::Repl(ref r) if !r.is_error && r.text.contains("42"))
    );
    let monty_r2 = rpc(DaemonRequest::Repl {
        key: key_for("monty"),
        request: eval_req("shared_x >= 2025"),
    })
    .await;
    assert!(
        matches!(monty_r2, DaemonResponse::Repl(ref r) if !r.is_error && r.text.contains("True"))
    );
    assert_eq!(mgr.list_workspaces().await.len(), 2);

    shutdown_daemon(&sock).await.unwrap();
    daemon.await.unwrap().unwrap();
    http_task.abort();
}

#[tokio::test]
async fn eval_script_timeout_and_http_disconnect_cancel_promptly() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let work = dir.path().join("work");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&work).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();

    let mgr = open_mixed(&state, vec![]);
    let cwd = work.canonicalize().unwrap().display().to_string();
    let sock = dir.path().join("cant.sock");
    let guard = DaemonSocketGuard::bind(&sock).await.unwrap();
    let daemon = tokio::spawn(run_daemon_with_guard(guard, Arc::clone(&mgr)));
    let endpoint = DaemonEndpoint::Unix(sock.clone());

    let lua = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Lua,
            code: "while true do end".into(),
            inputs: Default::default(),
            bindings: Default::default(),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(500),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        matches!(&lua,DaemonResponse::EvalScript{ok:false,error:Some(e),..} if e.contains("TimeoutError")),
        "{lua:?}"
    );
    // 1. Timeout enforcement (1s) kills slow script promptly.
    let t0 = Instant::now();
    let resp = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Janet,
            code: r#"(system/run ["sleep" "30"])"#.into(),
            inputs: Default::default(),
            bindings: Default::default(),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(1_000),
        },
        None,
    )
    .await
    .unwrap();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "timeout took too long: {elapsed:?}"
    );
    match resp {
        DaemonResponse::EvalScript {
            ok, value, error, ..
        } => {
            assert!(!ok && value.is_none());
            assert!(
                error.as_deref().unwrap_or("").contains("TimeoutError"),
                "expected TimeoutError, got {error:?}"
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 2. HTTP/1.1 client disconnect cancels an in-flight EvalScript cleanly without hanging daemon shutdown.
    let payload = serde_json::to_string(&DaemonRequest::EvalScript {
        cwd: cwd.clone(),
        language: CodeBackend::Janet,
        code: r#"(system/run ["sleep" "30"])"#.into(),
        inputs: Default::default(),
        bindings: Default::default(),
        disabled_namespaces: preflight_disabled(),
        env: Default::default(),
        timeout_ms: Some(60_000),
    })
    .unwrap();
    let req = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    let mut client = UnixStream::connect(&sock).await.unwrap();
    client.write_all(req.as_bytes()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    drop(client);

    // Follow-up fast request & daemon shutdown succeed promptly (in-flight script did not wedge anything).
    let t_after = Instant::now();
    let fast = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd,
            language: CodeBackend::Janet,
            code: "true".into(),
            inputs: Default::default(),
            bindings: Default::default(),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(5_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        fast,
        DaemonResponse::EvalScript {
            ok: true,
            value: Some(v),
            ..
        } if v == json!(true)
    ));
    shutdown_daemon(&sock).await.unwrap();
    daemon.await.unwrap().unwrap();
    assert!(
        t_after.elapsed() < Duration::from_secs(5),
        "daemon shutdown hung after disconnected EvalScript: {:?}",
        t_after.elapsed()
    );
}

#[tokio::test]
#[ignore = "requires cant-psychoscript-runner (run `just build-psychoscript`)"]
async fn eval_script_psychoscript_returns_native_json() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let work = dir.path().join("work");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&work).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(work.join("note.txt"), "hello-js\n").unwrap();

    let runner = RunnerExecutable::pin_sibling_psychoscript(Path::new(env!("CARGO_BIN_EXE_cant")))
        .expect("run just build-psychoscript first");
    let ps: Arc<dyn GuestLanguage> = Arc::new(PsychoScriptLanguage::with_runner(runner));
    let mgr = open_mixed(&state, vec![ps]);
    let cwd = work.canonicalize().unwrap().display().to_string();
    let sock = dir.path().join("cant.sock");
    let guard = DaemonSocketGuard::bind(&sock).await.unwrap();
    let daemon = tokio::spawn(run_daemon_with_guard(guard, Arc::clone(&mgr)));
    let endpoint = DaemonEndpoint::Unix(sock.clone());

    let js_code = r#"
console.log("js-preflight-log");
const txt = cant().files.read({ path: "note.txt" }).text.trim();
const envVal = cant().system.exec({ command: "sh", args: ["-c", 'printf "%s" "$BEAVER_TAG"'] }).stdout.trim();
({ run: true, reason: txt, env: envVal, tag: inputs.tag, title: event.title, author: event.author.name, envData: event.data.env, extra: data.limit, empty: null })
"#;
    let resp = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::PsychoScript,
            code: js_code.into(),
            inputs: BTreeMap::from([("tag".into(), "js-ok".into())]),
            bindings: BTreeMap::from([
                (
                    "event".into(),
                    EvalBinding {
                        value: rss_event_value(),
                        schema: Some(rss_event_schema()),
                    },
                ),
                (
                    "data".into(),
                    EvalBinding {
                        value: json!({ "limit": 5 }),
                        schema: None,
                    },
                ),
            ]),
            disabled_namespaces: preflight_disabled(),
            env: BTreeMap::from([("BEAVER_TAG".into(), "js-7".into())]),
            timeout_ms: Some(15_000),
        },
        None,
    )
    .await
    .unwrap();
    match resp {
        DaemonResponse::EvalScript {
            ok,
            value,
            error,
            console,
            ..
        } => {
            assert!(ok, "psychoscript eval failed: {error:?}");
            assert_eq!(
                value,
                Some(json!({
                    "run": true,
                    "reason": "hello-js",
                    "env": "js-7",
                    "tag": "js-ok",
                    "title": "Release v2",
                    "author": "Alice",
                    "envData": "prod",
                    "extra": 5,
                    "empty": null
                }))
            );
            assert!(
                console.iter().any(|l| l.contains("js-preflight-log")),
                "expected console capture, got: {console:?}"
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // Disabled namespace check in PsychoScript.
    let blocked = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd,
            language: CodeBackend::PsychoScript,
            code: "cant().sessions.list()".into(),
            inputs: Default::default(),
            bindings: Default::default(),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        blocked,
        DaemonResponse::EvalScript {
            ok: false,
            value: None,
            error: Some(_),
            ..
        }
    ));

    shutdown_daemon(&sock).await.unwrap();
    daemon.await.unwrap().unwrap();
}

fn rss_event_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "title": "RssEvent",
        "properties": {
            "title": { "type": "string" },
            "link": { "type": "string" },
            "published_at": { "type": "string" },
            "summary": { "type": ["string", "null"] },
            "author": {
                "type": "object",
                "title": "EventAuthor",
                "properties": {
                    "name": { "type": "string" }
                },
                "required": ["name"]
            },
            "data": {}
        },
        "required": ["title", "link", "published_at", "author"]
    })
}

fn rss_event_value() -> serde_json::Value {
    json!({
        "title": "Release v2",
        "link": "https://example.com/v2",
        "published_at": "2026-12-31T00:00:00Z",
        "author": { "name": "Alice" },
        "data": { "env": "prod", "tags": ["a", "b"] }
    })
}

#[tokio::test]
async fn eval_script_typed_and_untyped_bindings_across_native_guests() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state");
    let work = dir.path().join("work");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&work).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();

    let mgr = open_mixed(&state, vec![]);
    let cwd = work.canonicalize().unwrap().display().to_string();
    let sock = dir.path().join("cant.sock");
    let guard = DaemonSocketGuard::bind(&sock).await.unwrap();
    let daemon = tokio::spawn(run_daemon_with_guard(guard, Arc::clone(&mgr)));
    let endpoint = DaemonEndpoint::Unix(sock.clone());

    let bindings = BTreeMap::from([
        (
            "event".into(),
            EvalBinding {
                value: rss_event_value(),
                schema: Some(rss_event_schema()),
            },
        ),
        (
            "data".into(),
            EvalBinding {
                value: json!({ "env": "staging", "limit": 5 }),
                schema: None,
            },
        ),
    ]);

    let lua_code = "return {author=event.author.name, limit=data.limit, title=event.title}";
    let lua = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Lua,
            code: lua_code.into(),
            inputs: Default::default(),
            bindings: bindings.clone(),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10000),
        },
        None,
    )
    .await
    .unwrap();
    let DaemonResponse::EvalScript {
        ok: true,
        value: Some(value),
        ..
    } = lua
    else {
        panic!("{lua:?}")
    };
    assert_eq!(
        value,
        json!({"author":"Alice","limit":5,"title":bindings["event"].value["title"]})
    );
    // 1. Monty: typed frozen dataclass (`RssEvent`, `EventAuthor`), optional None,
    //    open `data: {}` leaf, `cant.to_wire(event)`, and untyped dict `data`.
    let monty_code = r#"
import cant
wire = cant.to_wire(event)
{
    "type_name": type(event).__name__,
    "author_type": type(event.author).__name__,
    "title": event.title,
    "published_at": event.published_at,
    "author": event.author.name,
    "summary": event.summary,
    "event_env": event.data["env"],
    "data_limit": data["limit"],
    "wire_title": wire["title"],
}
"#;
    let resp = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Monty,
            code: monty_code.into(),
            inputs: Default::default(),
            bindings: bindings.clone(),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(15_000),
        },
        None,
    )
    .await
    .unwrap();
    match resp {
        DaemonResponse::EvalScript {
            ok, value, error, ..
        } => {
            assert!(ok, "monty typed bindings failed: {error:?}");
            assert_eq!(
                value,
                Some(json!({
                    "type_name": "RssEvent",
                    "author_type": "EventAuthor",
                    "title": "Release v2",
                    "published_at": "2026-12-31T00:00:00Z",
                    "author": "Alice",
                    "summary": null,
                    "event_env": "prod",
                    "data_limit": 5,
                    "wire_title": "Release v2",
                }))
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 2. Janet: typed keyword-keyed struct (`:published-at`), nested record,
    //    open string-keyed `data` leaf, and untyped string-keyed `data` binding.
    let janet_code = r#"
@{:title (event :title)
  :published_at (event :published-at)
  :author ((event :author) :name)
  :summary_is_nil (nil? (event :summary))
  :event_env (get (event :data) "env")
  :data_limit (get data "limit")}
"#;
    let resp = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Janet,
            code: janet_code.into(),
            inputs: Default::default(),
            bindings,
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(15_000),
        },
        None,
    )
    .await
    .unwrap();
    match resp {
        DaemonResponse::EvalScript {
            ok, value, error, ..
        } => {
            assert!(ok, "janet typed bindings failed: {error:?}");
            assert_eq!(
                value,
                Some(json!({
                    "title": "Release v2",
                    "published_at": "2026-12-31T00:00:00Z",
                    "author": "Alice",
                    "summary_is_nil": true,
                    "event_env": "prod",
                    "data_limit": 5,
                }))
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }

    // 3. Host-side validation rejects schema violations, reserved names, and builtin title collisions.
    let bad_value = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Monty,
            code: "True".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([(
                "event".into(),
                EvalBinding {
                    value: json!({ "title": 123 }),
                    schema: Some(rss_event_schema()),
                },
            )]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        bad_value,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("failed schema validation")
    ));

    let reserved_name = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Janet,
            code: "true".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([(
                "inputs".into(),
                EvalBinding {
                    value: json!({}),
                    schema: None,
                },
            )]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        reserved_name,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("Invalid or reserved")
    ));

    let builtin_collision = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Monty,
            code: "True".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([(
                "event".into(),
                EvalBinding {
                    value: json!({ "text": "x" }),
                    schema: Some(json!({
                        "type": "object",
                        "title": "FileRead",
                        "properties": { "text": { "type": "string" } },
                        "required": ["text"]
                    })),
                },
            )]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        builtin_collision,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("built-in SDK type")
    ));

    // Cross-binding title collision (two bindings sharing title "Item" with different shapes).
    let cross_collision = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Monty,
            code: "True".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([
                (
                    "a".into(),
                    EvalBinding {
                        value: json!({ "x": "hi" }),
                        schema: Some(json!({
                            "type": "object",
                            "title": "Item",
                            "properties": { "x": { "type": "string" } },
                            "required": ["x"]
                        })),
                    },
                ),
                (
                    "b".into(),
                    EvalBinding {
                        value: json!({ "y": 1 }),
                        schema: Some(json!({
                            "type": "object",
                            "title": "Item",
                            "properties": { "y": { "type": "integer" } },
                            "required": ["y"]
                        })),
                    },
                ),
            ]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        cross_collision,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("Conflicting schema definitions")
    ));

    // Duplicate normalized property name (fooBar vs foo_bar) fails fast host-side.
    let dup_field = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Janet,
            code: "true".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([(
                "event".into(),
                EvalBinding {
                    value: json!({ "fooBar": "a", "foo_bar": "b" }),
                    schema: Some(json!({
                        "type": "object",
                        "properties": {
                            "fooBar": { "type": "string" },
                            "foo_bar": { "type": "string" }
                        },
                        "required": ["fooBar", "foo_bar"]
                    })),
                },
            )]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        dup_field,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("Duplicate normalized property")
    ));

    // Unsafe integer (> 2^53 - 1) and excessive nesting (> 64) fail fast host-side.
    let unsafe_num = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd: cwd.clone(),
            language: CodeBackend::Monty,
            code: "True".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([(
                "data".into(),
                EvalBinding {
                    value: json!({ "n": 9_007_199_254_740_992_i64 }),
                    schema: None,
                },
            )]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        unsafe_num,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("safe JSON integer")
    ));

    let mut deep = json!(1);
    for _ in 0..70 {
        deep = json!([deep]);
    }
    let too_deep = http_rpc(
        &endpoint,
        &DaemonRequest::EvalScript {
            cwd,
            language: CodeBackend::Janet,
            code: "true".into(),
            inputs: Default::default(),
            bindings: BTreeMap::from([(
                "data".into(),
                EvalBinding {
                    value: deep,
                    schema: None,
                },
            )]),
            disabled_namespaces: preflight_disabled(),
            env: Default::default(),
            timeout_ms: Some(10_000),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        too_deep,
        DaemonResponse::EvalScript {
            ok: false,
            error: Some(ref msg),
            ..
        } if msg.contains("nesting depth")
    ));

    // Zero persistent workspaces created.
    assert!(mgr.list_workspaces().await.is_empty());

    shutdown_daemon(&sock).await.unwrap();
    daemon.await.unwrap().unwrap();
}
