//! Opt in with `just build-psychoscript` then `just test --test psychoscript_host -- --ignored`.
use cant_host::{
    adapter::AdapterHub,
    capabilities,
    capability::CapabilityCatalog,
    config::PersistenceConfig,
    jobs::{driver::WorkerDriverRegistry, JobManager},
    repl::ReplManager,
    runner_process::RunnerExecutable,
    store::StateStore,
};
use cant_lang_psychoscript::PsychoScriptLanguage;
use cant_protocol::daemon::{ReplRequest, ReplToolResponse, WorkspaceKey};
use std::{fs, os::unix::fs::PermissionsExt, path::Path, sync::Arc};

fn open(root: &Path, runner: &RunnerExecutable, inline_mb: u64) -> ReplManager {
    let cfg = PersistenceConfig {
        data_dir: Some(root.join("state")),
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
    ReplManager::with_store(
        Arc::new(PsychoScriptLanguage::with_runner(runner.clone())),
        catalog,
        Arc::new(AdapterHub::new()),
        Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        Arc::new(store),
    )
    .with_durable_checkpoints()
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

#[tokio::test]
#[ignore = "requires the Bun-compiled cant-psychoscript-runner sibling"]
async fn cold_restore_keeps_closures_not_tool_handles() {
    let runner = RunnerExecutable::pin_sibling_psychoscript(Path::new(env!("CARGO_BIN_EXE_cant")))
        .expect("run just build-psychoscript first");
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let state = root.join("state");
    fs::create_dir(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let key = WorkspaceKey {
        session_id: "demo".into(),
        cwd: root.to_str().unwrap().into(),
        language: "psychoscript".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };
    let file = root.join("count.txt");
    fs::write(&file, "40").unwrap();
    let mgr = open(&root, &runner, 0);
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
    let mgr = open(&root, &runner, 8);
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
