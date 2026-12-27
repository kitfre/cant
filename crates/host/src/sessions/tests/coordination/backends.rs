use super::*;
use crate::language::{TEST_JANET, TEST_MONTY, TEST_PSYCHOSCRIPT};
use cant_protocol::daemon::AdapterScope;

fn mixed(w: &World) -> Arc<SessionManager> {
    let store = Arc::new(World::open(&w.cfg, &w.dir));
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    hub.enable_mixed_backends(store.backend_policy().unwrap());
    let mgr = Arc::new(SessionManager::build_with_languages(
        hub,
        InteractiveLaunchConfig {
            agy: w.fixture.launch_config(),
            codex: codex_app::CodexLaunchConfig {
                program: w.dir.join("missing").into(),
                ..Default::default()
            },
            ..Default::default()
        },
        Some(store),
        Arc::new(JobManager::new(Default::default())),
        TEST_JANET,
        Some(TEST_PSYCHOSCRIPT),
    ));
    mgr.enable_janet_launches();
    mgr.daemon_socket.set(w.dir.join("fixture.sock")).unwrap();
    mgr
}

#[test]
fn managed_js_requires_the_exact_published_driver_without_granting_auxiliary_access() {
    let w = World::new(false, false);
    let sessions = [(CHIEF, "agy"), (CHILD, "codex"), ("sess_fern", "pi")];
    for (sid, driver) in sessions {
        w.db()
            .execute(
                "UPDATE sessions SET repl_guest='psychoscript', driver=?2 WHERE id=?1",
                [sid, driver],
            )
            .unwrap();
    }
    let mgr = mixed(&w);
    let cwd = w.fixture.dir.path().to_str().unwrap();
    for (sid, driver) in sessions {
        let writer = attach(&mgr, sid);
        let launch = ReplLaunchId(Uuid::new_v4().to_string());
        let check = |key_driver| mgr.managed_launch_language(sid, cwd, key_driver, &launch);
        assert!(check(driver).is_err());
        {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(sid).unwrap();
            mgr.check_janet_entry(entry, None).unwrap();
            entry.runtime.janet_launch = Some(durable::Published::new(
                launch.clone(),
                entry.summary.cwd.clone(),
                &writer.stop,
            ));
        }
        assert_eq!(check(driver).unwrap().guest(), Some(GuestId::PsychoScript));
        assert!(mgr
            .managed_launch_language(sid, "/workspace/other", driver, &launch)
            .is_err());
        for other in ["agy", "codex", "pi", "AGY", ""] {
            if other != driver {
                assert!(check(other).is_err());
            }
        }
        assert!(mgr.check_agy_launch(sid, cwd, &launch).is_err());
        assert_eq!(mgr.with_pi(sid, &launch, |_| ()).is_ok(), driver == "pi");
        let can_call = |guest, target| {
            mgr.with_adapter_caller(sid, &launch, guest, target, |_| ())
                .is_ok()
        };
        assert!(can_call(TEST_PSYCHOSCRIPT, AdapterScope::Global));
        assert!(!can_call(TEST_JANET, AdapterScope::Global));
        assert_eq!(
            can_call(TEST_PSYCHOSCRIPT, AdapterScope::Session),
            driver == "pi"
        );
        writer.stop.cancel();
        assert!(check(driver).is_err());
        assert!(!can_call(TEST_PSYCHOSCRIPT, AdapterScope::Global));
    }
    w.close(mgr);
}

#[tokio::test]
async fn plain_adapter_calls_cannot_claim_a_managed_identity() {
    use crate::adapter::AdapterHub;
    use cant_protocol::daemon::ExternalCapabilitySpec;

    let w = World::with_language(false, false, TEST_MONTY);
    let mgr = w.boot_with_language(TEST_MONTY);
    assert!(!mgr.janet_launches_enabled());
    let _writer = attach(&mgr, CHIEF);
    let mut ctx = session_context(&w.fixture);
    ctx.sessions = mgr.clone();
    let hub = AdapterHub::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    hub.attach(
        "demo".into(),
        "workbench".into(),
        AdapterScope::Global,
        false,
        None,
        vec![ExternalCapabilitySpec {
            tool_name: "demo/read".into(),
            api_path: vec!["demo".into(), "read".into()],
            description: "Read a demo".into(),
            params_schema: json!({}),
            result_schema: json!({}),
            positional: None,
        }],
        tx,
    );
    let cap = hub.capabilities_for_session(CHIEF).pop().unwrap();
    for (guest, sid, allowed) in [
        (TEST_MONTY, CHIEF, false),
        (TEST_PSYCHOSCRIPT, "visitor", false),
        (TEST_MONTY, "visitor", true),
    ] {
        Arc::get_mut(&mut ctx.workspace).unwrap().language = guest;
        ctx.session_id = sid.into();
        tokio::select! {
            result = cap.call(&ctx, json!({})) => assert!(!allowed && result.is_err()),
            message = rx.recv() => assert!(allowed && message.is_some()),
        }
    }
    w.close(mgr);
}

#[tokio::test]
async fn room_choice_is_checked_before_invite_or_branch_even_after_pooled_preflight() {
    let w = World::new(false, false);
    w.db()
        .execute("UPDATE sessions SET repl_guest=NULL WHERE id=?1", [CHILD])
        .unwrap();
    let mgr = mixed(&w);
    mgr.stop_session("sess_fern").unwrap();
    let opts = StartSessionOpts {
        cwd: w.dir.display().to_string(),
        driver: "codex".into(),
        parent_session_id: Some(CHIEF.into()),
        channel: Some(w.room.clone()),
        ..Default::default()
    };
    // Model a policy change while waiting for a pool grant.
    let room = Some(w.room.as_str());
    let current = mgr.backend_settings(room, None).unwrap();
    let change = BackendChange::Channel {
        guest: Some(Backend::PsychoScript),
    };
    let before = mgr
        .backend_settings(room, Some((&current.revision, change)))
        .unwrap();
    let backend = mgr.comms.new_session_backend(room).unwrap();
    let driver = InteractiveDriver::Codex;
    assert_eq!(
        mgr.new_session_guest(&opts, driver, backend, None).unwrap(),
        GuestId::PsychoScript
    );
    let change = BackendChange::Channel { guest: None };
    let after = mgr
        .backend_settings(room, Some((&before.revision, change)))
        .unwrap();
    assert_eq!(
        after.pins,
        vec![
            BackendPin {
                session_id: CHIEF.into(),
                guest: Some("janet".into())
            },
            BackendPin {
                session_id: CHILD.into(),
                guest: None
            },
        ]
    );
    let updates = mgr.comms.subscribe_channel_updates();
    let admission = SessionAdmission::Agent;
    let pooled = mgr.start_prepared(
        opts.clone(),
        driver,
        admission,
        PreparedSession::Pooled("sess_grant".into()),
        None,
    );
    let by_name = StartSessionOpts {
        channel: Some(" #Orchard ".into()),
        ..opts
    };
    let child = mgr.start_with_admission(by_name.clone(), admission);
    let branch = mgr.start_with_checkpoint(by_name, admission, "missing".into(), CHIEF.into());
    for result in [pooled, child, branch] {
        let error = result.unwrap_err();
        assert!(
            error.contains("Janet") && error.contains("Pi or agy"),
            "{error}"
        );
    }
    assert!(updates.is_empty(), "no transient membership or revocation");
    assert_eq!(mgr.backend_settings(room, None).unwrap(), after);
    w.close(mgr);
}

fn use_js_default_with_janet_room(mgr: &SessionManager, id: &str) {
    let room = Some(id);
    let current = mgr.backend_settings(room, None).unwrap();
    let pin = BackendChange::Channel {
        guest: Some(Backend::Janet),
    };
    let pinned = mgr
        .backend_settings(room, Some((&current.revision, pin)))
        .unwrap();
    let change = BackendChange::Default {
        guest: Backend::PsychoScript,
    };
    mgr.backend_settings(room, Some((&pinned.revision, change)))
        .unwrap();
}

#[tokio::test]
async fn private_room_denial_precedes_guest_specific_driver_diagnostics() {
    let w = World::new(false, false);
    let mgr = mixed(&w);
    let private = mgr
        .comms
        .open_private_room(
            "owner",
            "editor",
            &w.dir,
            Some("design"),
            Default::default(),
        )
        .unwrap();
    use_js_default_with_janet_room(&mgr, &private.id);
    let start = |channel: &str, admission| {
        mgr.start_with_admission(
            StartSessionOpts {
                driver: "codex".into(),
                cwd: w.dir.display().to_string(),
                channel: Some(channel.into()),
                ..Default::default()
            },
            admission,
        )
        .unwrap_err()
    };
    let denied = "Unknown or inaccessible room.";
    assert_eq!(start(&private.id, SessionAdmission::Agent), denied);
    assert_eq!(start("#design", SessionAdmission::Agent), denied);
    assert_eq!(start("#design", SessionAdmission::LocalAdmin), denied);
    assert!(start(&private.id, SessionAdmission::LocalAdmin).contains("Managed Janet"));
    w.close(mgr);
}

#[tokio::test]
async fn unbound_and_create_use_default_but_delegated_name_uses_room_override() {
    let w = World::new(false, false);
    let mgr = mixed(&w);
    let opts = StartSessionOpts {
        cwd: w.dir.display().to_string(),
        driver: "agy".into(),
        ..Default::default()
    };
    // Reject unsupported launches before creating a missing room.
    let updates = mgr.comms.subscribe_channel_updates();
    for channel in [None, Some("#greenhouse".into())] {
        let err = mgr
            .start_session(StartSessionOpts {
                driver: "codex".into(),
                channel,
                ..opts.clone()
            })
            .await
            .unwrap_err();
        assert!(err.contains("Managed Janet"), "{err}");
    }
    assert!(updates.is_empty());
    use_js_default_with_janet_room(&mgr, &w.room);
    assert!(mgr.backend_settings(None, None).unwrap().pins.is_empty());
    let mut events = mgr.subscribe_events();
    for channel in [None, Some("#greenhouse".into())] {
        let session = mgr
            .start_session(StartSessionOpts {
                channel,
                ..opts.clone()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
        let inner = mgr.inner.lock().unwrap();
        let entry = &inner.sessions[&session.id];
        assert_eq!(entry.repl_guest, Some(GuestId::PsychoScript));
        assert!(entry.runtime.janet_launch.is_some());
    }
    let child = mgr
        .start_with_admission(
            StartSessionOpts {
                channel: Some("#orchard".into()),
                parent_session_id: Some(CHIEF.into()),
                ..opts
            },
            SessionAdmission::Agent,
        )
        .unwrap();
    wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;
    let pins = mgr.backend_settings(Some(&w.room), None).unwrap().pins;
    assert!(pins.contains(&BackendPin {
        session_id: child.id,
        guest: Some("janet".into())
    }));
    w.close(mgr);
}
