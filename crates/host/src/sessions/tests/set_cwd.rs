use super::*;
use crate::config::PersistenceConfig;
use crate::store::context::{FrameKind, NewContextFrame};
use cant_protocol::daemon::{CwdSwitchMode, ReplLaunchId};

#[tokio::test]
async fn running_self_migration_keeps_active_launch_cwd_then_rotates_and_wakes_in_new_cwd() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("dir-a");
    let dir_b = root.path().join("dir-b");
    let data_dir = root.path().join("data");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    let dir_a_canon = fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_b_canon = fs::canonicalize(&dir_b)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let log_file = root.path().join("spawn_log.txt");
    let gate_file = root.path().join("release_turn");

    // Mock ACP script records every spawn's pwd and first prompt, blocks turn 1 on gate_file,
    // and answers turn 2 immediately.
    let fixture = MockAcpFixture::new(&format!(
        r#"printf 'SPAWN %s\n' "$(pwd)" >> '{log}'
{HANDSHAKE}
read -r p1
printf 'PROMPT %s %s\n' "$(pwd)" "$p1" >> '{log}'
if [ ! -f '{gate}' ]; then
  echo 'started' > '{started}'
  while [ ! -f '{gate}' ]; do sleep 0.02; done
fi
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"turn-ok"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#,
        log = log_file.display(),
        gate = gate_file.display(),
        started = root.path().join("turn_started").display(),
    ));

    let cfg = PersistenceConfig {
        data_dir: Some(data_dir.clone()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::build_with_languages(
        Arc::clone(&comms),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        Some(Arc::clone(&store)),
        Arc::new(JobManager::new(Default::default())),
        crate::language::TEST_JANET,
        vec![crate::language::TEST_MONTY],
    ));
    mgr.daemon_socket
        .set(root.path().join("cant.sock"))
        .unwrap();
    mgr.enable_janet_launches();
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir_a_canon.clone(),
            handle: Some("steward".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    comms.peer_me(&started.id, &dir_a);
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let launch_v1: ReplLaunchId = {
        let inner = mgr.inner.lock().unwrap();
        inner.sessions[&started.id]
            .runtime
            .janet_launch
            .as_ref()
            .expect("launch published on init")
            .active_id()
            .unwrap()
            .clone()
    };
    assert!(mgr
        .managed_launch_language(&started.id, &dir_a_canon, "agy", &launch_v1)
        .is_ok());

    // Begin a running turn.
    mgr.prompt(&started.id, "migrate yourself".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;
    while !root.path().join("turn_started").exists() {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Make a different guest available and arm the policy after startup. A
    // deferred cwd checkpoint is not a request to reconsider the guest.
    let (tx, policy) = tokio::sync::mpsc::channel(1);
    let (adapter, _) = mgr.adapters.attach(
        "policy".into(),
        "host".into(),
        cant_protocol::daemon::AdapterScope::Global,
        false,
        None,
        vec![],
        tx,
    );
    assert!(mgr.adapters.claim_guest_policy(&adapter));
    assert!(!mgr.inner.lock().unwrap().sessions[&started.id].guest_pinned);
    assert_eq!(
        mgr.available_backends_for_driver(InteractiveDriver::Agy),
        [Backend::Janet, Backend::Monty, Backend::Native]
    );
    store.enable_janet().unwrap();
    let scope = mgr
        .checkpoint_scope(
            "janet",
            &started.id,
            &dir_a_canon,
            None,
            &Default::default(),
            &JanetObservation::Managed(launch_v1.clone()),
        )
        .unwrap();

    // Self-migrate while the turn is Running.
    let (mid, mode) = mgr.set_cwd(&started.id, &dir_b_canon).await.unwrap();
    assert_eq!(mode, CwdSwitchMode::DeferredAfterTurn);
    assert_eq!(mid.cwd, dir_b_canon);
    assert_eq!(mid.status, SessionStatus::Running);
    assert!(mid.active_checkpoint_id.is_some());

    // Peer registry immediately reports the new cwd.
    let peer = comms
        .list_peers(None, None, true)
        .into_iter()
        .find(|p| p.id == started.id)
        .unwrap();
    assert_eq!(peer.cwd, dir_b_canon);

    // Crucial invariant: the in-flight launch STILL accepts dir_a (the running process's cwd)
    // and rejects dir_b so the current turn can finish REPL tool calls without Fault::Stale!
    assert!(
        mgr.managed_launch_language(&started.id, &dir_a_canon, "agy", &launch_v1)
            .is_ok(),
        "active launch must remain valid for its bound cwd during running turn"
    );
    assert!(
        mgr.managed_launch_language(&started.id, &dir_b_canon, "agy", &launch_v1)
            .is_err(),
        "active launch must not accept new cwd before rotation"
    );

    assert!(!scope.is_revoked());
    // Release the running turn; it finishes cleanly and rotates to Hibernated.
    fs::write(&gate_file, "go").unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Hibernated).await;

    assert!(policy.is_empty(), "cwd-only restart called guest policy");
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&started.id].repl_guest,
        Some(GuestId::Janet.into())
    );
    assert!(scope.authority_revoked().is_cancelled());
    // Old launch is now revoked; SQLite holds new cwd, cleared driver handle, and pending seed.
    assert!(mgr
        .managed_launch_language(&started.id, &dir_a_canon, "agy", &launch_v1)
        .is_err());
    {
        let conn = rusqlite::Connection::open(data_dir.join("cant.db")).unwrap();
        let (db_cwd, db_handle, db_seed, db_pending): (
            String,
            Option<String>,
            i64,
            Option<String>,
        ) = conn
            .query_row(
                "SELECT cwd, driver_handle_json, checkpoint_seed_pending, pending_rotation_cp_id FROM sessions WHERE id = ?1",
                rusqlite::params![&started.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(db_cwd, dir_b_canon);
        assert!(db_handle.is_none());
        assert_eq!(db_seed, 1);
        assert!(db_pending.is_none());
    }

    // Next wake spawns a fresh harness in dir_b with the checkpoint seed and new launch bound to dir_b!
    mgr.prompt(&started.id, "after migration".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let launch_v2: ReplLaunchId = {
        let inner = mgr.inner.lock().unwrap();
        inner.sessions[&started.id]
            .runtime
            .janet_launch
            .as_ref()
            .expect("new launch published")
            .active_id()
            .unwrap()
            .clone()
    };
    assert_ne!(launch_v1, launch_v2);
    assert!(mgr
        .managed_launch_language(&started.id, &dir_b_canon, "agy", &launch_v2)
        .is_ok());
    assert!(mgr
        .managed_launch_language(&started.id, &dir_a_canon, "agy", &launch_v2)
        .is_err());

    let log_text = fs::read_to_string(&log_file).unwrap();
    let spawns: Vec<&str> = log_text
        .lines()
        .filter(|l| l.starts_with("SPAWN "))
        .collect();
    assert_eq!(spawns.len(), 2, "log:\n{log_text}");
    assert_eq!(spawns[0], format!("SPAWN {dir_a_canon}"));
    assert_eq!(spawns[1], format!("SPAWN {dir_b_canon}"));
    let second_prompt = log_text
        .lines()
        .filter(|l| l.starts_with("PROMPT "))
        .nth(1)
        .expect("second prompt logged");
    assert!(
        second_prompt.contains(&dir_b_canon) && second_prompt.contains("context-checkpoint"),
        "expected second turn in new cwd with checkpoint seed, got: {second_prompt}"
    );

    mgr.stop_session(&started.id).unwrap();
    mgr.shutdown_all();
    store.shutdown();
}

#[tokio::test]
async fn set_cwd_rejects_invalid_paths_stopped_and_returns_unchanged_noop() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("dir-a");
    let file_path = root.path().join("plain.txt");
    let link_a = root.path().join("link-a");
    fs::create_dir_all(&dir_a).unwrap();
    fs::write(&file_path, "hello").unwrap();
    std::os::unix::fs::symlink(&dir_a, &link_a).unwrap();
    let dir_a_canon = fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}\nexec sleep 30"));
    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir_a_canon.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    // Missing path rejected.
    let err = mgr
        .set_cwd(&started.id, &root.path().join("missing").to_string_lossy())
        .await
        .unwrap_err();
    assert!(err.contains("does not exist"), "err={err}");

    // Regular file rejected.
    let err = mgr
        .set_cwd(&started.id, &file_path.to_string_lossy())
        .await
        .unwrap_err();
    assert!(err.contains("not a directory"), "err={err}");

    // Relative path rejected.
    let err = mgr.set_cwd(&started.id, "relative/dir").await.unwrap_err();
    assert!(err.contains("absolute"), "err={err}");

    // Same canonical path (including via symlink) returns Unchanged without detaching.
    let (same, mode) = mgr
        .set_cwd(&started.id, &link_a.to_string_lossy())
        .await
        .unwrap();
    assert_eq!(mode, CwdSwitchMode::Unchanged);
    assert_eq!(same.cwd, dir_a_canon);
    assert_eq!(same.status, SessionStatus::Idle);

    // Stopped session rejected.
    mgr.stop_session(&started.id).unwrap();
    let dir_b = root.path().join("dir-b");
    fs::create_dir_all(&dir_b).unwrap();
    let err = mgr
        .set_cwd(&started.id, &dir_b.to_string_lossy())
        .await
        .unwrap_err();
    assert!(err.contains("stopped"), "err={err}");
}

#[tokio::test]
async fn set_cwd_detaches_live_idle_and_migrates_hibernated_error_interrupted_and_large_pins() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("dir-a");
    let dir_b = root.path().join("dir-b");
    let data_dir = root.path().join("data");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    let dir_a_canon = fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_b_canon = fs::canonicalize(&dir_b)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}\nexec sleep 30"));
    let cfg = PersistenceConfig {
        data_dir: Some(data_dir.clone()),
        ..PersistenceConfig::default()
    };

    let (idle_id, err_id, int_id, big_id) = {
        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        let mut events = mgr.subscribe_events();

        // 1. Live Idle session detaches immediately on set_cwd.
        let idle = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir_a_canon.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &idle.id, SessionStatus::Idle).await;
        let (migrated_idle, mode) = mgr.set_cwd(&idle.id, &dir_b_canon).await.unwrap();
        assert_eq!(mode, CwdSwitchMode::DeferredOnWake);
        assert_eq!(migrated_idle.cwd, dir_b_canon);
        assert_eq!(migrated_idle.status, SessionStatus::Hibernated);
        assert!(migrated_idle.active_checkpoint_id.is_some());

        // 2. Seed Error, Interrupted, and large-pinned Hibernated sessions.
        let seed_row = |id: &str, status: SessionStatus, err: Option<&str>, intr: Option<u64>| {
            store
                .commit(StoreOp::UpsertSession(Box::new(SessionRow {
                    summary: SessionSummary {
                        id: id.into(),
                        channel_id: None,
                        parent_session_id: None,
                        driver: "agy".into(),
                        cwd: dir_a_canon.clone(),
                        model: None,
                        available_models: Vec::new(),
                        handle: None,
                        role: AgentRole::Peer,
                        status,
                        last_error: err.map(str::to_owned),
                        resume_mode: None,
                        interrupted_turn_seq: intr,
                        last_turn_metrics: None,
                        context_usage: None,
                        active_checkpoint_id: None,
                        auto_rotate_percent: None,
                        last_checkpoint_stats: None,
                        node_id: None,
                        node_name: None,
                    },
                    daemon_epoch_id: Some(store.daemon_epoch_id().into()),
                    driver_handle_json: Some(r#"{"kind":"agy","session_id":"stale"}"#.into()),
                    in_flight_turn_seq: None,
                    interrupted_turn_seq: intr,
                    resume_mode: None,
                    system_prompt: None,
                    next_turn_seq: 2,
                    created_at: 100,
                    updated_at: 100,
                    checkpoint_seed_pending: false,
                    guest_pinned: false,
                    repl_guest: Some(GuestId::Janet.into()),
                })))
                .unwrap();
        };
        seed_row("sess_err_cwd", SessionStatus::Error, Some("boom"), None);
        seed_row("sess_int_cwd", SessionStatus::Interrupted, None, Some(2));
        seed_row("sess_big_cwd", SessionStatus::Hibernated, None, None);

        // Add >12k tokens of pinned frames to sess_big_cwd so default 12k budget would fail.
        for i in 0..8 {
            store
                .append_context_frame(NewContextFrame {
                    session_id: "sess_big_cwd".into(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: None,
                    body: format!("pinned-{i} {}", "x".repeat(8000)),
                    pinned: true,
                    refs: None,
                    created_at_ms: 100 + i,
                })
                .unwrap();
        }

        // Reload into a fresh SessionManager to exercise restored Error/Interrupted/Hibernated rows.
        mgr.shutdown_all();
        let comms2 = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr2 = Arc::new(SessionManager::with_store(
            Arc::clone(&comms2),
            InteractiveLaunchConfig {
                agy: fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));

        for sid in ["sess_err_cwd", "sess_int_cwd", "sess_big_cwd"] {
            let (s, m) = mgr2.set_cwd(sid, &dir_b_canon).await.unwrap();
            assert_eq!(m, CwdSwitchMode::DeferredOnWake, "{sid}");
            assert_eq!(s.cwd, dir_b_canon, "{sid}");
            assert_eq!(s.status, SessionStatus::Hibernated, "{sid}");
            assert!(s.last_error.is_none(), "{sid}");
            assert!(s.interrupted_turn_seq.is_none(), "{sid}");
            assert!(s.active_checkpoint_id.is_some(), "{sid}");
        }

        // Also exercise the `sessions/set-cwd` capability directly.
        let catalog = Arc::new(CapabilityCatalog::new());
        super::capabilities::register(&catalog);
        let cap = catalog
            .get_by_api_path(&["sessions".into(), "setCwd".into()])
            .expect("sessions/set-cwd registered");
        let ctx = CallContext {
            cwd: PathBuf::from(&dir_b_canon),
            session_id: "sess_err_cwd".into(),
            worker_driver: "agy".into(),
            disabled_namespaces: Vec::new(),
            env: Default::default(),
            file_coverage: Arc::new(FileCoverageLedger::default()),
            outputs: Default::default(),
            pins: Default::default(),
            origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
                workspace: Default::default(),
                bindings: StubLang::empty_plan(),
            }),
            catalog: Arc::clone(&catalog),
            extra_capabilities: Vec::new(),
            jobs: Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            comms: Arc::clone(&comms2),
            sessions: Arc::clone(&mgr2),
        };
        let cap_res = cap
            .call(
                &ctx,
                json!({ "sessionId": "sess_err_cwd", "cwd": dir_b_canon }),
            )
            .await
            .unwrap();
        assert_eq!(cap_res["mode"], "unchanged");
        assert_eq!(cap_res["session"]["cwd"], dir_b_canon);

        mgr2.shutdown_all();
        store.shutdown();
        (idle.id, "sess_err_cwd", "sess_int_cwd", "sess_big_cwd")
    };

    // Reopen fresh from SQLite and verify all 4 migrated sessions persisted.
    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        comms,
        InteractiveLaunchConfig::default(),
        Arc::clone(&store),
    ));
    let listed = mgr.list_sessions().0;
    for sid in [idle_id.as_str(), err_id, int_id, big_id] {
        let s = listed.iter().find(|s| s.id == sid).unwrap();
        assert_eq!(s.cwd, dir_b_canon, "{sid}");
        assert!(s.active_checkpoint_id.is_some(), "{sid}");
    }
    mgr.shutdown_all();
    store.shutdown();
}

#[tokio::test]
async fn running_set_cwd_followed_by_quota_pause_detaches_to_new_cwd_and_preserves_pause() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("dir-a");
    let dir_b = root.path().join("dir-b");
    let data_dir = root.path().join("data");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    let dir_a_canon = fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_b_canon = fs::canonicalize(&dir_b)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let log_file = root.path().join("spawn_log.txt");
    let gate_file = root.path().join("release_quota");

    // Turn 1 (in dir_a) blocks until gate_file, then completes with a quota-exhausted message.
    // Turn 2 (in dir_b) succeeds normally.
    let fixture = MockAcpFixture::new(&format!(
        r#"printf 'SPAWN %s\n' "$(pwd)" >> '{log}'
{HANDSHAKE}
read -r p1
if [ ! -f '{gate}' ]; then
  echo 'started' > '{started}'
  while [ ! -f '{gate}' ]; do sleep 0.02; done
  echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"HTTP 429 Too Many Requests"}}}}}}}}'
  echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
  exec sleep 30
fi
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"recovered-in-b"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#,
        log = log_file.display(),
        gate = gate_file.display(),
        started = root.path().join("turn_started").display(),
    ));

    let cfg = PersistenceConfig {
        data_dir: Some(data_dir.clone()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        comms,
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        Arc::clone(&store),
    ));
    mgr.set_config_path_override(Some(root.path().join("empty-config.json")));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir_a_canon.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "hit quota".into()).await.unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;
    while !root.path().join("turn_started").exists() {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let (_, mode) = mgr.set_cwd(&started.id, &dir_b_canon).await.unwrap();
    assert_eq!(mode, CwdSwitchMode::DeferredAfterTurn);

    // Release turn 1 -> quota pause triggers AND detaches dir_a to Hibernated.
    fs::write(&gate_file, "go").unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Hibernated).await;

    // Auto-pause and last_error remain preserved while detached at dir_b.
    assert!(mgr.coordination_paused(&started.id));
    let paused = mgr
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == started.id)
        .unwrap();
    assert_eq!(paused.cwd, dir_b_canon);
    assert_eq!(paused.status, SessionStatus::Hibernated);
    assert!(paused.last_error.is_some());

    // Explicit resume clears pause and wakes fresh in dir_b (never stranded in dir_a).
    mgr.wake_session(&started.id, false).await.unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    mgr.prompt(&started.id, "manual wake".into()).await.unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let log_text = fs::read_to_string(&log_file).unwrap();
    let spawns: Vec<&str> = log_text
        .lines()
        .filter(|l| l.starts_with("SPAWN "))
        .collect();
    assert_eq!(
        spawns,
        vec![
            format!("SPAWN {dir_a_canon}"),
            format!("SPAWN {dir_b_canon}")
        ]
    );

    mgr.stop_session(&started.id).unwrap();
    mgr.shutdown_all();
    store.shutdown();
}

#[tokio::test]
async fn running_set_cwd_followed_by_turn_failure_clears_pending_rotation_before_resume() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("dir-a");
    let dir_b = root.path().join("dir-b");
    let data_dir = root.path().join("data");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    let dir_a_canon = fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_b_canon = fs::canonicalize(&dir_b)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let gate_file = root.path().join("fail_turn");

    // Turn 1 fails with an ACP RPC error; turn 2 (after resume in dir_b) succeeds cleanly.
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r p1
if [ ! -f '{gate}' ]; then
  echo 'started' > '{started}'
  while [ ! -f '{gate}' ]; do sleep 0.02; done
  exit 1
fi
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"dir-b-ok"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#,
        gate = gate_file.display(),
        started = root.path().join("turn_started").display(),
    ));

    let cfg = PersistenceConfig {
        data_dir: Some(data_dir.clone()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        comms,
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        Arc::clone(&store),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir_a_canon.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "will fail".into()).await.unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;
    while !root.path().join("turn_started").exists() {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let (_, mode) = mgr.set_cwd(&started.id, &dir_b_canon).await.unwrap();
    assert_eq!(mode, CwdSwitchMode::DeferredAfterTurn);

    // Trigger failure -> finish_runtime clears pending_rotation.
    fs::write(&gate_file, "fail").unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Error).await;

    {
        let inner = mgr.inner.lock().unwrap();
        assert!(
            inner.sessions[&started.id].pending_rotation.is_none(),
            "finish_runtime must clear stale pending_rotation"
        );
    }

    // Resume in dir_b and complete a turn -> must stay Idle (NOT spuriously rotate to Hibernated).
    mgr.wake_session(&started.id, false).await.unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    mgr.prompt(&started.id, "fresh turn in b".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let after = mgr
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == started.id)
        .unwrap();
    assert_eq!(after.cwd, dir_b_canon);
    assert_eq!(after.status, SessionStatus::Idle);

    mgr.stop_session(&started.id).unwrap();
    mgr.shutdown_all();
    store.shutdown();
}

#[tokio::test]
async fn live_idle_set_cwd_captures_raced_ahead_prompt_and_coalesces_concurrent_set_cwd() {
    let root = tempfile::tempdir().unwrap();
    let dir_a = root.path().join("dir-a");
    let dir_b = root.path().join("dir-b");
    let dir_c = root.path().join("dir-c");
    let data_dir = root.path().join("data");
    fs::create_dir_all(&dir_a).unwrap();
    fs::create_dir_all(&dir_b).unwrap();
    fs::create_dir_all(&dir_c).unwrap();
    let dir_a_canon = fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_b_canon = fs::canonicalize(&dir_b)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_c_canon = fs::canonicalize(&dir_c)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let log_file = root.path().join("spawn_log.txt");

    let fixture = MockAcpFixture::new(&format!(
        r#"printf 'SPAWN %s\n' "$(pwd)" >> '{log}'
{HANDSHAKE}
read -r p1
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"raced-turn-answer"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#,
        log = log_file.display(),
    ));

    let cfg = PersistenceConfig {
        data_dir: Some(data_dir.clone()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        comms,
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        Arc::clone(&store),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir_a_canon.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    // Enqueue two concurrent set_cwd calls directly behind a prompt on the live inbox
    // to exercise both prompt-ahead freshness and concurrent SetCwd coalescing without a
    // throwaway process spawn in dir_b.
    let (r1_tx, r1_rx) = oneshot::channel();
    let (r2_tx, r2_rx) = oneshot::channel();
    {
        let inner = mgr.inner.lock().unwrap();
        let live = inner.sessions[&started.id].runtime.live.as_ref().unwrap();
        live.cmd_tx
            .try_send(mgr.admitted(
                &started.id,
                SessionCommand::Prompt {
                    source_seq: None,
                    prompt: "raced-ahead-prompt".into(),
                    audience: TurnAudience::Direct,
                    failover_retry: None,
                },
            ))
            .unwrap();
        live.cmd_tx
            .try_send(mgr.admitted(
                &started.id,
                SessionCommand::SetCwd {
                    cwd: dir_b_canon.clone(),
                    reply: r1_tx,
                },
            ))
            .unwrap();
        live.cmd_tx
            .try_send(mgr.admitted(
                &started.id,
                SessionCommand::SetCwd {
                    cwd: dir_c_canon.clone(),
                    reply: r2_tx,
                },
            ))
            .unwrap();
    }

    let (res1, res2) = tokio::join!(r1_rx, r2_rx);
    let (_, mode1) = res1.unwrap().unwrap();
    let (s2, mode2) = res2.unwrap().unwrap();
    assert_eq!(mode1, CwdSwitchMode::DeferredOnWake);
    assert_eq!(mode2, CwdSwitchMode::DeferredOnWake);
    assert_eq!(s2.cwd, dir_c_canon);
    assert_eq!(s2.status, SessionStatus::Hibernated);

    // The checkpoint materialized at the idle boundary captured the raced-ahead turn!
    let cp_id = s2.active_checkpoint_id.expect("checkpoint created");
    let cp = store.get_context_checkpoint(&cp_id).unwrap().unwrap();
    assert!(
        cp.projected_seed.contains("raced-ahead-prompt")
            && cp.projected_seed.contains("raced-turn-answer"),
        "expected raced turn in checkpoint seed, got:\n{}",
        cp.projected_seed
    );

    // Zero throwaway process spawn in dir_b occurred!
    let log_text = fs::read_to_string(&log_file).unwrap();
    let spawns: Vec<&str> = log_text
        .lines()
        .filter(|l| l.starts_with("SPAWN "))
        .collect();
    assert_eq!(spawns, vec![format!("SPAWN {dir_a_canon}")]);

    mgr.stop_session(&started.id).unwrap();
    mgr.shutdown_all();
    store.shutdown();
}
