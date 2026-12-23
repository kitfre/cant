//! Integration tests for N29 Milestone 3:
//! 1. Burst coalescing + idle flush + graceful drain flush
//! 2. Crash during `Deferred` window fails closed (ZERO stale resurrection)
//! 3. Read-only ops while `Deferred` + stale debounce timer after `op="reset"`
//! 4. Clean idle worker reaping vs `live_only` protection
use super::*;
use cant_host::config::ReplBudgets;
use std::time::{Duration, Instant};

fn open_with_budgets(root: &Path, sid: &str, budgets: ReplBudgets) -> Disk {
    let mut disk = Disk::with_spec_for(root, spec(), sid, JanetLanguage::new(WORKER.into()));
    disk.mgr = disk.mgr.with_repl_budgets(budgets);
    disk
}

fn budgets(inline_bytes: u64, delay_ms: u64, reap_ms: Option<u64>) -> ReplBudgets {
    ReplBudgets {
        max_snapshot_bytes: 64 * 1024 * 1024,
        inline_checkpoint_max_bytes: inline_bytes,
        idle_checkpoint_delay: Duration::from_millis(delay_ms),
        idle_reap_after: reap_ms.map(Duration::from_millis),
        live_memory_mb: 512,
    }
}

async fn wait_for(timeout: Duration, mut predicate: impl AsyncFnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    predicate().await
}

#[tokio::test]
async fn burst_coalescing_saves_once_after_idle_and_restores_all_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = budgets(1024, 150, None);
    let mut disk = open_with_budgets(dir.path(), "burst-sid", cfg);

    // First eval seeds >4 KiB state synchronously (inline save #1).
    let seed = disk
        .run(eval(r#"(def big (string/repeat "a" 8192)) (length big)"#))
        .await;
    assert_eq!(envelope(&seed)["preview"], "8192");
    let stats = disk
        .mgr
        .workspace_checkpoint_stats(&disk.key)
        .await
        .unwrap();
    assert_eq!(stats.checkpoint_saves, 1);
    assert!(!stats.deferred);
    assert!(stats.approx_bytes.unwrap_or(0) > 4096);

    // Run 5 back-to-back mutating evals rapidly (each coalesces into the same deferred flight).
    for i in 1..=5 {
        let reply = disk.run(eval(&format!("(def m{i} {i}) m{i}"))).await;
        assert_eq!(envelope(&reply)["preview"], i.to_string());
    }
    let mid = disk
        .mgr
        .workspace_checkpoint_stats(&disk.key)
        .await
        .unwrap();
    assert!(
        mid.deferred,
        "expected workspace to be in Phase::Deferred after burst"
    );
    assert_eq!(
        mid.checkpoint_saves, 1,
        "expected ZERO synchronous saves during deferred burst"
    );

    // Wait for the 150ms idle debounce timer to fire and flush exactly ONCE.
    let flushed = wait_for(Duration::from_secs(3), async || {
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .is_some_and(|s| !s.deferred && s.checkpoint_saves == 2)
    })
    .await;
    assert!(
        flushed,
        "deferred checkpoint did not flush after idle delay"
    );

    let settled = disk
        .mgr
        .workspace_checkpoint_stats(&disk.key)
        .await
        .unwrap();
    assert_eq!(settled.checkpoint_saves, 2);
    assert!(!settled.deferred && !settled.lost && !settled.live_only);

    // Restart / reopen from disk and verify ALL 5 mutations + big payload cold-restore intact.
    disk.close().await;
    let mut reopened = open_with_budgets(dir.path(), "burst-sid", cfg);
    let check = reopened.run(eval("[(length big) m1 m2 m3 m4 m5]")).await;
    assert!(!check.is_error, "{}", check.text);
    assert_eq!(envelope(&check)["preview"], "(8192 1 2 3 4 5)");
    reopened.close().await;
}

#[tokio::test]
async fn graceful_drain_flushes_deferred_checkpoint_to_clean() {
    let dir = tempfile::tempdir().unwrap();
    // Long idle delay (30s) ensures ONLY graceful shutdown/drain can flush it.
    let cfg = budgets(1024, 30_000, None);
    let mut disk = open_with_budgets(dir.path(), "drain-sid", cfg);

    let seed = disk
        .run(eval(r#"(def big (string/repeat "d" 8192)) (def v 1) v"#))
        .await;
    assert_eq!(envelope(&seed)["preview"], "1");

    let mutated = disk.run(eval("(def v 42) v")).await;
    assert_eq!(envelope(&mutated)["preview"], "42");
    let stats = disk
        .mgr
        .workspace_checkpoint_stats(&disk.key)
        .await
        .unwrap();
    assert!(stats.deferred);
    assert_eq!(stats.checkpoint_saves, 1);

    // Graceful shutdown triggers `flush_deferred_checkpoints` before tearing down runners.
    disk.close().await;

    let mut reopened = open_with_budgets(dir.path(), "drain-sid", cfg);
    let check = reopened.run(eval("[(length big) v]")).await;
    assert!(!check.is_error, "{}", check.text);
    assert_eq!(envelope(&check)["preview"], "(8192 42)");
    reopened.close().await;
}

#[tokio::test]
async fn crash_during_deferred_window_fails_closed_without_stale_resurrection() {
    // Subcase A: abrupt runner death during deferred window -> next warm op fails closed.
    let dir_a = tempfile::tempdir().unwrap();
    let cfg = budgets(1024, 30_000, None);
    let mut disk = open_with_budgets(dir_a.path(), "crash-warm", cfg);

    let e1 = disk
        .run(eval(r#"(def big (string/repeat "x" 8192)) (def x 1) x"#))
        .await;
    assert_eq!(envelope(&e1)["preview"], "1");
    let e2 = disk.run(eval("(def x 2) x")).await;
    assert_eq!(envelope(&e2)["preview"], "2");
    assert!(
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .unwrap()
            .deferred
    );

    assert!(disk.mgr.kill_workspace_runner_for_test(&disk.key).await);
    let after = disk.run(eval("x")).await;
    assert!(
        after.is_error && after.status == "lost",
        "expected fail-closed lost status, got: {}",
        after.text
    );
    assert!(!after.text.contains("preview"), "{}", after.text);
    disk.close().await;

    // Subcase B: cold reopen after abrupt death before flush -> Load::Lost(Reason::InFlight).
    let dir_b = tempfile::tempdir().unwrap();
    let mut disk_b = open_with_budgets(dir_b.path(), "crash-cold", cfg);
    let b1 = disk_b
        .run(eval(r#"(def big (string/repeat "y" 8192)) (def x 1) x"#))
        .await;
    assert_eq!(envelope(&b1)["preview"], "1");
    let b2 = disk_b.run(eval("(def x 2) x")).await;
    assert_eq!(envelope(&b2)["preview"], "2");
    assert!(
        disk_b
            .mgr
            .workspace_checkpoint_stats(&disk_b.key)
            .await
            .unwrap()
            .deferred
    );

    // Kill runner first so graceful shutdown cannot flush the dead runner; DB stays phase='flight'.
    assert!(disk_b.mgr.kill_workspace_runner_for_test(&disk_b.key).await);
    disk_b.close().await;

    let mut reopened = open_with_budgets(dir_b.path(), "crash-cold", cfg);
    let probe = reopened.run(eval("x")).await;
    assert!(
        probe.is_error && probe.status == "lost",
        "expected fail-closed InFlight on reopen, got: {}",
        probe.text
    );
    assert!(
        probe.text.contains("did not commit a checkpoint"),
        "expected InFlight reason, got: {}",
        probe.text
    );
    reopened.close().await;
}

#[tokio::test]
async fn readonly_ops_preserve_deferred_flush_and_stale_timer_after_reset_is_noop() {
    // Subcase A: inspect while Deferred returns live bindings AND pending flush still commits.
    let dir_a = tempfile::tempdir().unwrap();
    let cfg = budgets(1024, 200, None);
    let mut disk = open_with_budgets(dir_a.path(), "ro-deferred", cfg);

    let seed = disk
        .run(eval(
            r#"(def big (string/repeat "r" 8192)) (def live_v 10) live_v"#,
        ))
        .await;
    assert_eq!(envelope(&seed)["preview"], "10");

    let mutated = disk.run(eval("(def live_v 777) live_v")).await;
    assert_eq!(envelope(&mutated)["preview"], "777");
    assert!(
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .unwrap()
            .deferred
    );

    let inspect = disk
        .run(ReplRequest::Inspect {
            name: Some("live_v".into()),
            origin: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(!inspect.is_error, "{}", inspect.text);
    assert!(
        inspect.text.contains("777"),
        "inspect should see fresh live binding while Deferred: {}",
        inspect.text
    );
    assert!(
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .unwrap()
            .deferred,
        "read-only inspect must NOT lose Deferred state"
    );

    let flushed = wait_for(Duration::from_secs(3), async || {
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .is_some_and(|s| !s.deferred && s.checkpoint_saves == 2)
    })
    .await;
    assert!(flushed, "pending flush must still complete after inspect");

    disk.close().await;
    let mut reopened = open_with_budgets(dir_a.path(), "ro-deferred", cfg);
    let check = reopened.run(eval("live_v")).await;
    assert!(!check.is_error, "{}", check.text);
    assert_eq!(envelope(&check)["preview"], "777");
    reopened.close().await;

    // Subcase B: arm Deferred timer, call op="reset" before it fires -> stale timer is safe no-op.
    let dir_b = tempfile::tempdir().unwrap();
    let cfg_b = budgets(1024, 150, None);
    let mut disk_b = open_with_budgets(dir_b.path(), "stale-timer", cfg_b);

    let _ = disk_b
        .run(eval(r#"(def big (string/repeat "s" 8192)) 1"#))
        .await;
    let _ = disk_b.run(eval("(def stale_val 111) stale_val")).await;
    assert!(
        disk_b
            .mgr
            .workspace_checkpoint_stats(&disk_b.key)
            .await
            .unwrap()
            .deferred
    );

    // Immediately reset BEFORE the 150ms timer fires.
    let reset = disk_b.run(ReplRequest::Reset).await;
    assert!(!reset.is_error, "{}", reset.text);

    // Start a fresh workspace in the new epoch.
    let fresh = disk_b.run(eval("(def fresh_val 222) fresh_val")).await;
    assert!(!fresh.is_error, "{}", fresh.text);
    assert_eq!(envelope(&fresh)["preview"], "222");

    // Sleep past the stale timer's firing deadline.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let verify = disk_b.run(eval("fresh_val")).await;
    assert!(!verify.is_error, "{}", verify.text);
    assert_eq!(envelope(&verify)["preview"], "222");
    let missing_stale = disk_b.run(eval("stale_val")).await;
    assert!(missing_stale.is_error && missing_stale.status == "error");

    disk_b.close().await;
    let mut reopened_b = open_with_budgets(dir_b.path(), "stale-timer", cfg_b);
    let restored = reopened_b.run(eval("fresh_val")).await;
    assert!(!restored.is_error, "{}", restored.text);
    assert_eq!(envelope(&restored)["preview"], "222");
    reopened_b.close().await;
}

#[tokio::test]
async fn clean_idle_worker_is_reaped_and_restored_while_live_only_is_protected() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let state_dir = state_dir.canonicalize().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(state_dir),
        ..Default::default()
    };
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none());

    let mgr = Arc::new(
        ReplManager::with_store(
            Arc::new(JanetLanguage::new(WORKER.into())),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(store),
        )
        .with_repl_budgets(budgets(8 * 1024 * 1024, 1500, Some(100)))
        .with_durable_checkpoints()
        .unwrap(),
    );
    capabilities::register_builtin_capabilities(mgr.catalog());

    let key_a = WorkspaceKey {
        session_id: "reap-clean".into(),
        cwd: dir.path().to_str().unwrap().into(),
        language: "janet".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };
    let key_b = WorkspaceKey {
        session_id: "reap-live-only".into(),
        cwd: dir.path().to_str().unwrap().into(),
        language: "janet".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };

    // Workspace A: Clean on disk with user def + workspace/pin.
    let a1 = mgr
        .run(
            key_a.clone(),
            eval(r#"(def keep_a 42) (workspace/pin "pin_k" "pin_v") keep_a"#),
        )
        .await
        .unwrap();
    assert!(!a1.is_error, "{}", a1.text);
    assert_eq!(envelope(&a1)["preview"], "42");

    // Workspace B: live_only: true (unsupported PEG value).
    let b1 = mgr
        .run(
            key_b.clone(),
            eval(r#"(def my_peg (peg/compile '(* "a" "b"))) (def keep_b 99) keep_b"#),
        )
        .await
        .unwrap();
    assert!(!b1.is_error, "{}", b1.text);
    assert_eq!(envelope(&b1)["preview"], "99");

    let sa0 = mgr.workspace_checkpoint_stats(&key_a).await.unwrap();
    let sb0 = mgr.workspace_checkpoint_stats(&key_b).await.unwrap();
    assert!(sa0.alive && !sa0.cold && !sa0.live_only);
    assert!(sb0.alive && !sb0.cold && sb0.live_only);

    // Start background reaper and wait >100ms for it to reap Clean Workspace A while sparing live_only Workspace B.
    let reaper = mgr.start_idle_reaper_for_test().unwrap();
    let reaped_a = wait_for(Duration::from_secs(3), async || {
        mgr.workspace_checkpoint_stats(&key_a)
            .await
            .is_some_and(|s| !s.alive && s.cold && !s.lost)
    })
    .await;
    assert!(
        reaped_a,
        "Clean idle Workspace A should have been reaped to Cold"
    );

    // Extra wait to be doubly sure Workspace B is NEVER reaped.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let sb1 = mgr.workspace_checkpoint_stats(&key_b).await.unwrap();
    assert!(
        sb1.alive && !sb1.cold && sb1.live_only && !sb1.lost,
        "live_only Workspace B must NOT be reaped: {sb1:?}"
    );

    // Next eval on Workspace A transparently cold-restores both defs and workspace/pin!
    let a2 = mgr
        .run(
            key_a.clone(),
            eval(r#"[keep_a (get (workspace/pins) "pin_k")]"#),
        )
        .await
        .unwrap();
    assert!(!a2.is_error, "{}", a2.text);
    assert_eq!(envelope(&a2)["preview"], r#"(42 "pin_v")"#);

    // Next eval on Workspace B still runs on its live worker with intact state!
    let b2 = mgr.run(key_b.clone(), eval("keep_b")).await.unwrap();
    assert!(!b2.is_error, "{}", b2.text);
    assert_eq!(envelope(&b2)["preview"], "99");

    drop(reaper);
    mgr.shutdown().await;
}

#[tokio::test]
async fn deferred_flush_entering_live_only_emits_warning_on_next_inline_eval() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = budgets(1024, 150, None);
    let mut disk = open_with_budgets(dir.path(), "deferred-live-only", cfg);

    // Seed >4 KiB clean checkpoint (inline save #1).
    let seed = disk
        .run(eval(r#"(def big (string/repeat "w" 8192)) (length big)"#))
        .await;
    assert_eq!(envelope(&seed)["preview"], "8192");
    assert!(!seed.text.contains("Warning:"), "{}", seed.text);

    // Deferred eval introduces an unsupported PEG binding; returns immediately before flush.
    let e2 = disk
        .run(eval(r#"(def my_peg (peg/compile '(* "a" "b"))) 2"#))
        .await;
    assert_eq!(envelope(&e2)["preview"], "2");
    assert!(
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .unwrap()
            .deferred
    );

    // Wait for background idle flush to run and transition to live_only.
    let became_live_only = wait_for(Duration::from_secs(3), async || {
        disk.mgr
            .workspace_checkpoint_stats(&disk.key)
            .await
            .is_some_and(|s| !s.deferred && s.live_only && s.checkpoint_saves == 2)
    })
    .await;
    assert!(
        became_live_only,
        "background deferred flush should transition workspace to live_only"
    );

    // Next user eval runs inline (same unsupported reason) and MUST deliver the warning.
    let e3 = disk.run(eval("(+ 1 2)")).await;
    assert_eq!(envelope(&e3)["preview"], "3");
    assert!(
        e3.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        e3.text
    );
    assert!(
        e3.text.contains("Warning: this workspace is live only"),
        "background deferred live_only warning must not be swallowed: {}",
        e3.text
    );
    assert!(
        e3.text.contains("my_peg") && e3.text.contains("core/peg"),
        "{}",
        e3.text
    );

    // Following eval with the SAME reason suppresses duplicate warning while keeping pill.
    let e4 = disk.run(eval("(+ 2 3)")).await;
    assert_eq!(envelope(&e4)["preview"], "5");
    assert!(
        e4.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        e4.text
    );
    assert!(!e4.text.contains("Warning:"), "{}", e4.text);

    // Clearing the unsupported binding restores durability and emits the recovery notice.
    let e5 = disk.run(eval("(def my_peg nil) 5")).await;
    assert_eq!(envelope(&e5)["preview"], "5");
    assert!(
        e5.text.contains("Workspace durability restored."),
        "{}",
        e5.text
    );
    assert!(
        !e5.text.lines().next().unwrap().contains("live-only"),
        "{}",
        e5.text
    );

    disk.close().await;
}

#[tokio::test]
async fn attached_workspace_transparently_cold_restores_after_clean_idle_reap() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("state");
    fs::create_dir_all(&state_dir).unwrap();
    fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let state_dir = state_dir.canonicalize().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(state_dir),
        ..Default::default()
    };
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none());

    let mgr = Arc::new(
        ReplManager::with_store(
            Arc::new(JanetLanguage::new(WORKER.into())),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(store),
        )
        .with_repl_budgets(budgets(8 * 1024 * 1024, 1500, Some(100)))
        .with_durable_checkpoints()
        .unwrap(),
    );
    capabilities::register_builtin_capabilities(mgr.catalog());

    let key = WorkspaceKey {
        session_id: "reap-attached".into(),
        cwd: dir.path().to_str().unwrap().into(),
        language: "janet".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };

    let first = mgr
        .run(
            key.clone(),
            eval(r#"(def attached_val 123) (workspace/pin "ak" "av") attached_val"#),
        )
        .await
        .unwrap();
    assert!(!first.is_error, "{}", first.text);
    let ws_id = first.workspace_id.clone();

    let reaper = mgr.start_idle_reaper_for_test().unwrap();
    let reaped = wait_for(Duration::from_secs(3), async || {
        mgr.workspace_checkpoint_stats(&key)
            .await
            .is_some_and(|s| !s.alive && s.cold && !s.lost)
    })
    .await;
    assert!(reaped, "Clean workspace should be reaped to Cold");
    drop(reaper);

    // An attached request using the original workspace_id must cold-restore transparently (not STALE).
    let attached = mgr
        .run_attached(
            key.clone(),
            &ws_id,
            eval(r#"[attached_val (get (workspace/pins) "ak")]"#),
        )
        .await
        .expect("Attached request on cleanly reaped workspace must cold-restore");
    assert!(!attached.is_error, "{}", attached.text);
    assert_eq!(attached.workspace_id, ws_id);
    assert_eq!(envelope(&attached)["preview"], r#"(123 "av")"#);
    let stats = mgr.workspace_checkpoint_stats(&key).await.unwrap();
    assert!(stats.alive && !stats.cold && !stats.lost);

    // By contrast, killing a live_only worker (NOT cleanly reaped) still rejects Attached as STALE.
    let live_key = WorkspaceKey {
        session_id: "dead-live-only-attached".into(),
        ..key.clone()
    };
    let lo = mgr
        .run(
            live_key.clone(),
            eval(r#"(def p (peg/compile '(* "a" "b"))) 1"#),
        )
        .await
        .unwrap();
    assert!(!lo.is_error, "{}", lo.text);
    assert!(mgr.kill_workspace_runner_for_test(&live_key).await);
    let err = mgr
        .run_attached(live_key.clone(), &lo.workspace_id, eval("1"))
        .await
        .unwrap_err();
    assert!(err.contains("expired"), "expected STALE error, got: {err}");

    mgr.shutdown().await;
}
