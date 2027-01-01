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
        vec![TEST_PSYCHOSCRIPT],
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
        ctx.set_test_language(guest);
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
        GuestId::PsychoScript.into()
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
        PreparedSession::Pooled("sess_grant".into(), None),
        None,
    );
    let by_name = StartSessionOpts {
        channel: Some(" #Orchard ".into()),
        ..opts
    };
    let child = mgr.start_with_admission(by_name.clone(), admission).await;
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
    let start = async |channel: &str, admission| {
        mgr.start_with_admission(
            StartSessionOpts {
                driver: "codex".into(),
                cwd: w.dir.display().to_string(),
                channel: Some(channel.into()),
                ..Default::default()
            },
            admission,
        )
        .await
        .unwrap_err()
    };
    let denied = "Unknown or inaccessible room.";
    assert_eq!(start(&private.id, SessionAdmission::Agent).await, denied);
    assert_eq!(start("#design", SessionAdmission::Agent).await, denied);
    assert_eq!(start("#design", SessionAdmission::LocalAdmin).await, denied);
    assert!(start(&private.id, SessionAdmission::LocalAdmin)
        .await
        .contains("Managed Janet"));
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
        assert_eq!(entry.repl_guest, Some(GuestId::PsychoScript.into()));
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
        .await
        .unwrap();
    wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;
    let pins = mgr.backend_settings(Some(&w.room), None).unwrap().pins;
    assert!(pins.contains(&BackendPin {
        session_id: child.id,
        guest: Some("janet".into())
    }));
    w.close(mgr);
}

#[tokio::test]
async fn explicit_guest_override_and_guest_policy_v1_routing() {
    use cant_protocol::daemon::{AdapterScope, Backend, WsServerFrame};
    use serde_json::json;

    let w = World::new(false, false);
    let mgr = mixed(&w);
    let mut events = mgr.subscribe_events();
    let opts = StartSessionOpts {
        cwd: w.dir.display().to_string(),
        driver: "agy".into(),
        channel: Some(w.room.clone()),
        role: AgentRole::Peer,
        ..Default::default()
    };

    // Room default is Janet; attach a global guest_policy_v1 adapter voting PsychoScript.
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let (session, _) = mgr.adapters.attach(
        "guest-ab".into(),
        "host".into(),
        AdapterScope::Global,
        false,
        None,
        vec![],
        tx,
    );
    assert!(mgr.adapters.claim_guest_policy(&session));

    // 1. Omitted guest invokes guest_policy_v1 and pins the voted guest (PsychoScript).
    let expected_room = w.room.clone();
    let responder = tokio::spawn(async move {
        let frame = rx.recv().await.unwrap();
        let call_id = match frame {
            WsServerFrame::GuestPolicyV1 {
                call_id,
                channel_id,
                role,
                driver,
                available,
            } => {
                assert_eq!(channel_id.as_deref(), Some(expected_room.as_str()));
                assert_eq!(role, AgentRole::Peer);
                assert_eq!(driver, "agy");
                assert_eq!(
                    available,
                    vec![Backend::Janet, Backend::PsychoScript, Backend::Native]
                );
                call_id
            }
            other => panic!("expected GuestPolicyV1, got {other:?}"),
        };
        session.resolve_result(
            &call_id,
            true,
            Some(json!({ "guest": "psychoscript" })),
            None,
        );
        (session, rx)
    });
    let via_policy = mgr
        .start_with_admission(opts.clone(), SessionAdmission::LocalAdmin)
        .await
        .unwrap();
    let (_session, mut rx) = responder.await.unwrap();
    wait_for_status(&mut events, &via_policy.id, SessionStatus::Idle).await;
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&via_policy.id].repl_guest,
        Some(GuestId::PsychoScript.into())
    );

    // 2. Explicit guest wins without calling the adapter.
    let explicit = mgr
        .start_with_admission(
            StartSessionOpts {
                guest: Some(Backend::Janet),
                ..opts.clone()
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &explicit.id, SessionStatus::Idle).await;
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&explicit.id].repl_guest,
        Some(GuestId::Janet.into())
    );
    assert!(rx.try_recv().is_err());

    // 3. Explicit guest unsupported by the driver fails cleanly without calling the adapter.
    let unsupported = mgr
        .start_with_admission(
            StartSessionOpts {
                driver: "codex".into(),
                guest: Some(Backend::Janet),
                ..opts.clone()
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap_err();
    assert!(unsupported.contains("Managed Janet"), "{unsupported}");
    assert!(rx.try_recv().is_err());

    // 4. Private room skips non-private_room_aware guest_policy_v1 adapter.
    let private = mgr
        .comms
        .open_private_room(
            "owner",
            "editor",
            &w.dir,
            Some("secret"),
            Default::default(),
        )
        .unwrap();
    let in_private = mgr
        .start_with_admission(
            StartSessionOpts {
                channel: Some(private.id),
                ..opts.clone()
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &in_private.id, SessionStatus::Idle).await;
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&in_private.id].repl_guest,
        Some(GuestId::Janet.into())
    );
    assert!(rx.try_recv().is_err());

    let cp = mgr
        .materialize_auto_checkpoint(&in_private.id, in_private.channel_id.as_deref())
        .unwrap();
    assert!(mgr.schedule_rotation(&in_private.id, cp.id).unwrap());
    wait_for_status(&mut events, &in_private.id, SessionStatus::Hibernated).await;
    assert!(!mgr.inner.lock().unwrap().sessions[&in_private.id].guest_pinned);
    assert!(rx.try_recv().is_err());

    // 5. Closed public room whose #name is reused by an open private room must never
    // shadow the private room or emit GuestPolicyV1 before admission denial.
    let old_public = mgr
        .comms
        .open_channel(
            "owner",
            &w.dir,
            crate::comms::OpenChannelOpts {
                name: Some("reused".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    mgr.comms
        .close_channel("owner", &old_public.id, None)
        .unwrap();
    let new_private = mgr
        .comms
        .open_channel(
            "owner",
            &w.dir,
            crate::comms::OpenChannelOpts {
                name: Some("reused".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    mgr.comms
        .update_channel(
            None,
            None,
            crate::comms::ChannelUpdate {
                group: None,
                channel: new_private.id.clone(),
                name: None,
                topic: None,
                visibility: Some(cant_protocol::daemon::ChannelVisibility::Private),
                pinned: None,
                hub: None,
                ephemeral: None,
            },
            |_| 0,
        )
        .unwrap();
    for target in ["#reused", "#Reused", old_public.id.as_str()] {
        for admission in [SessionAdmission::Agent, SessionAdmission::LocalAdmin] {
            let err = mgr
                .start_with_admission(
                    StartSessionOpts {
                        channel: Some(target.into()),
                        ..opts.clone()
                    },
                    admission,
                )
                .await
                .unwrap_err();
            assert_eq!(err, "Unknown or inaccessible room.");
            assert!(
                rx.try_recv().is_err(),
                "GuestPolicyV1 must not fire for {target}"
            );
        }
    }

    w.close(mgr);
}

#[tokio::test]
async fn four_guest_mixed_host_votes_lua_and_routes_explicit_monty() {
    use crate::config::GuestId;
    use cant_protocol::daemon::{AdapterScope, Backend, WsServerFrame};
    use serde_json::json;

    let w = World::new(false, false);
    let store = Arc::new(World::open(&w.cfg, &w.dir));
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    hub.enable_mixed_backends_with(
        store.backend_policy().unwrap(),
        vec![
            Backend::Janet,
            Backend::PsychoScript,
            Backend::Monty,
            Backend::Lua,
            Backend::Native,
        ],
    );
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
        vec![TEST_PSYCHOSCRIPT, TEST_MONTY, GuestId::Lua.language()],
    ));
    mgr.enable_janet_launches();
    mgr.daemon_socket.set(w.dir.join("fixture.sock")).unwrap();
    let mut events = mgr.subscribe_events();
    let opts = StartSessionOpts {
        cwd: w.dir.display().to_string(),
        driver: "agy".into(),
        channel: Some(w.room.clone()),
        role: AgentRole::Peer,
        ..Default::default()
    };

    // Backend settings expose four guests and native.
    let settings = mgr.backend_settings(Some(&w.room), None).unwrap();
    assert_eq!(
        settings.available,
        vec![
            Backend::Janet,
            Backend::PsychoScript,
            Backend::Monty,
            Backend::Lua,
            Backend::Native
        ]
    );

    // Attach guest_policy_v1 adapter and verify it sees four guests and native and can vote Lua.
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let (session, _) = mgr.adapters.attach(
        "ab-3way".into(),
        "host".into(),
        AdapterScope::Global,
        false,
        None,
        vec![],
        tx,
    );
    assert!(mgr.adapters.claim_guest_policy(&session));
    let responder = tokio::spawn(async move {
        let frame = rx.recv().await.unwrap();
        let call_id = match frame {
            WsServerFrame::GuestPolicyV1 {
                call_id, available, ..
            } => {
                assert_eq!(
                    available,
                    vec![
                        Backend::Janet,
                        Backend::PsychoScript,
                        Backend::Monty,
                        Backend::Lua,
                        Backend::Native
                    ]
                );
                call_id
            }
            other => panic!("expected GuestPolicyV1, got {other:?}"),
        };
        session.resolve_result(&call_id, true, Some(json!({ "guest": "lua" })), None);
        (session, rx)
    });
    let voted = mgr
        .start_with_admission(opts.clone(), SessionAdmission::LocalAdmin)
        .await
        .unwrap();
    let (_session, mut rx) = responder.await.unwrap();
    wait_for_status(&mut events, &voted.id, SessionStatus::Idle).await;
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&voted.id].repl_guest,
        Some(GuestId::Lua.into())
    );

    // Pi driver advertises four guests and native; explicit guest: Some(Backend::Monty)
    // wins on agy without calling policy, and rejects codex (Managed::Primary).
    assert_eq!(
        mgr.available_backends_for_driver(InteractiveDriver::Pi),
        vec![
            Backend::Janet,
            Backend::PsychoScript,
            Backend::Monty,
            Backend::Lua,
            Backend::Native
        ]
    );
    assert_eq!(
        mgr.available_backends_for_driver(InteractiveDriver::Codex),
        vec![Backend::PsychoScript, Backend::Lua, Backend::Native]
    );
    let mut codex = voted.clone();
    codex.driver = "codex".into();
    let codex_responder = tokio::spawn(async move {
        let frame = rx.recv().await.unwrap();
        let call_id = match frame {
            WsServerFrame::GuestPolicyV1 {
                call_id, available, ..
            } => {
                assert_eq!(
                    available,
                    vec![Backend::PsychoScript, Backend::Lua, Backend::Native]
                );
                call_id
            }
            other => panic!("expected GuestPolicyV1, got {other:?}"),
        };
        _session.resolve_result(&call_id, true, Some(json!({ "guest": "monty" })), None);
        (_session, rx)
    });
    assert_eq!(
        mgr.rotation_guest(
            &codex,
            GuestId::PsychoScript.into(),
            &CancellationToken::new()
        )
        .await,
        None
    );
    let (_session, mut rx) = codex_responder.await.unwrap();
    assert!(rx.try_recv().is_err());
    let explicit_monty = mgr
        .start_with_admission(
            StartSessionOpts {
                guest: Some(Backend::Monty),
                ..opts.clone()
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &explicit_monty.id, SessionStatus::Idle).await;
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&explicit_monty.id].repl_guest,
        Some(GuestId::Monty.into())
    );
    let codex_err = mgr
        .start_with_admission(
            StartSessionOpts {
                driver: "codex".into(),
                guest: Some(Backend::Monty),
                ..opts
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap_err();
    assert!(codex_err.contains("Monty"), "{codex_err}");
    assert!(rx.try_recv().is_err());

    w.close(mgr);
}
#[test]
fn native_pi_launch_authorizes_control_but_not_managed_adapter_attachment() {
    let w = World::new(false, false);
    w.db()
        .execute(
            "UPDATE sessions SET repl_guest='native' WHERE id=?1",
            [CHIEF],
        )
        .unwrap();
    let mgr = mixed(&w);
    let (_writer, launch) = publish_pi(&mgr, CHIEF);
    mgr.control_context(
        &Default::default(),
        Some(CHIEF.into()),
        Some(launch.clone()),
        None,
        vec![],
    )
    .unwrap();
    assert!(mgr.with_pi(CHIEF, &launch, |_| unreachable!()).is_err());
    w.close(mgr);
}

#[tokio::test]
async fn native_defaults_and_overrides_persist_and_launch_without_a_code_guest() {
    assert!(
        durable::resolve_guest(TEST_JANET, &[], Some(crate::config::SessionGuest::Native)).is_err()
    );
    let w = World::new(false, false);
    let mgr = mixed(&w);
    let room = Some(w.room.as_str());
    let initial = mgr.backend_settings(room, None).unwrap();
    let settings = mgr
        .backend_settings(
            room,
            Some((
                &initial.revision,
                BackendChange::Default {
                    guest: Backend::Native,
                },
            )),
        )
        .unwrap();
    mgr.backend_settings(
        room,
        Some((
            &settings.revision,
            BackendChange::Channel {
                guest: Some(Backend::Native),
            },
        )),
    )
    .unwrap();
    let stored = mgr.store().unwrap().backend_policy().unwrap();
    assert_eq!(stored.default, Backend::Native);
    assert_eq!(stored.overrides.get(&w.room), Some(&Backend::Native));
    let mut events = mgr.subscribe_events();
    for (channel, guest) in [
        (None, None),
        (Some(w.room.clone()), None),
        (None, Some(Backend::Native)),
    ] {
        let started = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: w.dir.display().to_string(),
                channel,
                guest,
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
        let inner = mgr.inner.lock().unwrap();
        let entry = &inner.sessions[&started.id];
        assert_eq!(entry.repl_guest, Some(crate::config::SessionGuest::Native));
        assert_eq!(entry.guest_pinned, guest.is_some());
        assert!(entry.runtime.janet_launch.is_some());
    }
    w.close(mgr);
}
