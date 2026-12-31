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

fn open_mixed(state: &Path) -> Arc<ReplManager> {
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
            Default::default(),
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

    let mgr = open_mixed(&state);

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

    let mgr = open_mixed(&state);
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
