use super::*;
use crate::capability::{CallContext, CapabilityCatalog, FileCoverageLedger};
use crate::jobs::driver::WorkerDriverRegistry;
use crate::jobs::JobManager;
use crate::language::StubLang;
use cant_protocol::daemon::{ChannelKind, DaemonEvent, HarnessKind, PeerReachability};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

fn test_ctx(comms: Arc<CommsHub>, session_id: &str, cwd: &str) -> CallContext {
    let catalog = Arc::new(CapabilityCatalog::new());
    register_comms_capabilities(&catalog);
    CallContext {
        cwd: PathBuf::from(cwd),
        session_id: session_id.into(),
        worker_driver: "agy".into(),
        disabled_namespaces: Vec::new(),
        env: std::collections::BTreeMap::new(),
        file_coverage: Arc::new(FileCoverageLedger::default()),
        outputs: Default::default(),
        pins: Default::default(),
        origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
            workspace: Default::default(),
            bindings: StubLang::empty_plan(),
        }),
        catalog,
        extra_capabilities: Vec::new(),
        jobs: Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        sessions: Arc::new(crate::sessions::SessionManager::new(Arc::clone(&comms))),
        comms,
    }
}

#[test]
fn auto_handles_disambiguate_same_repo_and_announce_updates_metadata() {
    let hub = Arc::new(CommsHub::new());
    let a = hub.touch_peer(
        "sess-a",
        Path::new("/code/frontend"),
        HarnessKind::Antigravity,
    );
    let b = hub.touch_peer("sess-b", Path::new("/code/frontend"), HarnessKind::Pi);
    assert_eq!(a.handle, "frontend");
    assert_eq!(b.handle, "frontend-2");

    let updated = hub
        .announce(
            "sess-b",
            Path::new("/code/frontend"),
            Some("ui-reviewer"),
            Some("reviewing login form"),
            Some(vec!["ui".into(), "auth".into()]),
        )
        .unwrap();
    assert_eq!(updated.handle, "ui-reviewer");
    assert_eq!(updated.topic.as_deref(), Some("reviewing login form"));
    assert_eq!(updated.tags, vec!["ui", "auth"]);

    // Claiming another live peer's handle fails cleanly
    let conflict = hub.announce(
        "sess-a",
        Path::new("/code/frontend"),
        Some("ui-reviewer"),
        None,
        None,
    );
    assert!(conflict.is_err());

    // Filtering by query and tag works
    let by_tag = hub.list_peers(None, Some("auth"), false);
    assert_eq!(by_tag.len(), 1);
    assert_eq!(by_tag[0].id, "sess-b");

    let by_query = hub.list_peers(Some("login"), None, false);
    assert_eq!(by_query.len(), 1);
    assert_eq!(by_query[0].id, "sess-b");
}

#[test]
fn reachability_raii_guards_enforce_precedence_and_cleanup() {
    let hub = Arc::new(CommsHub::new());
    let p = hub.touch_peer("sess-1", Path::new("/repo/cant"), HarnessKind::Antigravity);
    assert_eq!(p.reachability, PeerReachability::Idle);

    {
        let _active = hub.acquire_active("sess-1");
        assert_eq!(
            hub.peer_me("sess-1", Path::new("/repo/cant")).reachability,
            PeerReachability::Active
        );
        {
            let _listen = hub.acquire_listen("sess-1", None);
            assert_eq!(
                hub.peer_me("sess-1", Path::new("/repo/cant")).reachability,
                PeerReachability::Listening
            );
            {
                let _push = hub.acquire_push("sess-1", None);
                assert_eq!(
                    hub.peer_me("sess-1", Path::new("/repo/cant")).reachability,
                    PeerReachability::Push
                );
            }
            assert_eq!(
                hub.peer_me("sess-1", Path::new("/repo/cant")).reachability,
                PeerReachability::Listening
            );
        }
        assert_eq!(
            hub.peer_me("sess-1", Path::new("/repo/cant")).reachability,
            PeerReachability::Active
        );
    }
    assert_eq!(
        hub.peer_me("sess-1", Path::new("/repo/cant")).reachability,
        PeerReachability::Idle
    );
}

#[test]
fn old_guards_cannot_change_a_replacement_peers_reachability() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    let acquire = || {
        (
            hub.acquire_push("agent", None),
            hub.acquire_listen("agent", None),
            hub.acquire_active("agent"),
        )
    };
    let old = acquire();
    hub.detach_peer("agent");
    let (push, listen, active) = acquire();
    drop(old);

    let sent = hub
        .send_to_target("sender", cwd, None, "agent", "hello".into())
        .unwrap();
    assert_eq!(sent.deliveries[0].status, DeliveryStatus::Pushed);
    drop(push);
    assert_eq!(
        hub.peer_me("agent", cwd).reachability,
        PeerReachability::Listening
    );
    drop(listen);
    assert_eq!(
        hub.peer_me("agent", cwd).reachability,
        PeerReachability::Active
    );
    drop(active);
    assert_eq!(
        hub.peer_me("agent", cwd).reachability,
        PeerReachability::Idle
    );
}

#[test]
fn recovery_never_displaces_a_stale_room_handle() {
    let hub = Arc::new(CommsHub::with_stale_after(Duration::ZERO));
    let cwd = Path::new("/workspace/demo");
    let room = hub
        .open_channel(
            "original",
            cwd,
            OpenChannelOpts {
                name: Some("canopy".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    hub.detach_peer("original");
    hub.join_channel("visitor", Path::new("/workspace/oak"), &room)
        .unwrap();
    assert!(hub
        .restore_recovery_peer("original", &room, "oak", cwd, HarnessKind::Pi)
        .is_err());
    let peers = hub.list_peers(None, None, true);
    assert_eq!(peers.len(), 1);
    assert!(peers[0].stale);
    assert_eq!(peers[0].handle, "oak");
}

#[test]
fn stale_peers_are_hidden_by_default_unless_push_or_include_stale() {
    let hub = Arc::new(CommsHub::with_stale_after(Duration::from_millis(10)));
    hub.touch_peer("idle-agy", Path::new("/repo/a"), HarnessKind::Antigravity);
    hub.touch_peer("live-pi", Path::new("/repo/b"), HarnessKind::Pi);
    let _push = hub.acquire_push("live-pi", None);

    std::thread::sleep(Duration::from_millis(25));

    let visible = hub.list_peers(None, None, false);
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].id, "live-pi");
    assert!(!visible[0].stale);

    let all = hub.list_peers(None, None, true);
    assert_eq!(all.len(), 2);
    let agy = all.iter().find(|p| p.id == "idle-agy").unwrap();
    assert!(agy.stale);
}

#[test]
fn repl_route_access_is_exact_and_managed_owners_cannot_lend_membership() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    let public = hub
        .open_channel(
            "owner",
            cwd,
            OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(public.repl_route_epoch.is_none());
    hub.enable_repl_routes();
    let id = &public.id;
    let epoch = hub
        .channel_summary(Some("visitor"), id)
        .unwrap()
        .repl_route_epoch
        .unwrap();
    let permit = hub.check_repl_route("visitor", id, &epoch).unwrap();
    assert!(hub.inner.try_lock().is_err());
    drop(permit);
    assert!(hub.check_repl_route("visitor", "#garden", &epoch).is_err());
    assert!(hub.check_managed_repl_home("alias", "owner", id).is_ok());
    assert!(hub.check_managed_repl_home("alias", "visitor", id).is_err());
    hub.leave_channel("owner", id).unwrap();
    assert!(hub.check_managed_repl_home("alias", "owner", id).is_err());
    assert!(hub.check_repl_route("visitor", id, &epoch).is_ok());

    let private = hub
        .open_private_room("owner", "editor", cwd, None, RoomPrompts::default())
        .unwrap();
    let private_epoch = private.repl_route_epoch.unwrap();
    assert!(hub.check_repl_route("owner", &private.id, &epoch).is_err());
    assert!(hub
        .check_repl_route("owner", &private.id, &private_epoch)
        .is_ok());
    assert!(hub
        .check_repl_route("visitor", &private.id, &private_epoch)
        .is_err());
    assert!(hub
        .check_managed_repl_home("alias", "owner", &private.id)
        .is_err());
    assert!(hub
        .check_managed_repl_home("owner", "owner", &private.id)
        .is_ok());

    hub.announce("peer", cwd, Some("peer"), None, None).unwrap();
    let direct = hub
        .open_channel(
            "owner",
            cwd,
            OpenChannelOpts {
                to: Some("peer".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    let direct_epoch = direct.repl_route_epoch.unwrap();
    assert_eq!(direct.kind, ChannelKind::Direct);
    assert_eq!(direct.visibility, ChannelVisibility::Public);
    assert!(hub
        .check_repl_route("visitor", &direct.id, &direct_epoch)
        .is_err());
    assert!(hub
        .check_repl_route("owner", &direct.id, &direct_epoch)
        .is_ok());
    hub.leave_channel("peer", &direct.id).unwrap();
    assert!(hub
        .check_repl_route("owner", &direct.id, &direct_epoch)
        .is_err());
    hub.remove_peer("owner");
    assert_ne!(
        hub.channel_summary(None, &private.id)
            .unwrap()
            .repl_route_epoch
            .unwrap(),
        private_epoch
    );
    assert!(hub
        .check_repl_route("owner", &private.id, &private_epoch)
        .is_err());
    assert!(hub.check_repl_route("visitor", id, &epoch).is_ok());
}

#[test]
fn repl_route_changes_only_after_successful_transitions() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    // CANT_DATA_DIR takes precedence over the fixture path. Check before any open.
    assert!(cfg.resolved_data_dir().as_deref() == Some(dir.path()));
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none() && store.is_persistent());
    assert_eq!(store.data_dir(), Some(dir.path()));
    let store = Arc::new(store);
    let hub = CommsHub::with_store(store.clone());
    hub.enable_repl_routes();
    let cwd = Path::new("/workspace/demo");
    let room = hub
        .open_channel(
            "owner",
            cwd,
            OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    let id = &room.id;
    let current = || {
        hub.channel_summary(Some("owner"), id)
            .unwrap()
            .repl_route_epoch
            .unwrap()
    };
    let mut epoch = room.repl_route_epoch.unwrap();
    hub.send_message("owner", cwd, id, "hello".into()).unwrap();
    let update = |patch| {
        hub.update_channel(None, None, serde_json::from_value(patch).unwrap(), |_| 0)
            .unwrap()
    };
    update(json!({"channel": id, "name": "grove"}));
    assert_eq!(current(), epoch);
    hub.room_env_set(
        "owner",
        Some(id),
        env::RoomSetOpts {
            name: "notes".into(),
            shared: true,
            doc: None,
            kind: cant_protocol::daemon::RoomBindingKind::Value {
                value: json!("saved"),
            },
            expectation: env::CasExpectation::Any,
        },
    )
    .unwrap();
    store.flush();
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_retain BEFORE UPDATE ON room_env_bindings
        BEGIN SELECT RAISE(ABORT, 'retain rejected'); END;",
    )
    .unwrap();
    let reset = |keep| hub.reset_channel("owner", id, keep, &[], &[], SessionStatus::Hibernated);
    assert!(reset(Some("room/notes"))
        .unwrap_err()
        .contains("retain rejected"));
    assert_eq!(current(), epoch);
    db.execute_batch("DROP TRIGGER fail_retain").unwrap();
    for keep in [Some("room/notes"), None] {
        let reset = reset(keep).unwrap();
        assert!(hub.check_repl_route("owner", id, &epoch).is_err());
        epoch = reset.repl_route_epoch.unwrap();
        assert!(hub.check_repl_route("owner", id, &epoch).is_ok());
    }
    for visibility in ["private", "public"] {
        update(json!({"channel": id, "visibility": visibility}));
        assert_ne!(current(), epoch);
        epoch = current();
    }
    hub.set_workspaces(None, id, vec![], None).unwrap();
    assert_ne!(current(), epoch);
    epoch = current();
    hub.archive_channel(None, id, true).unwrap();
    assert!(hub.check_repl_route("owner", id, &current()).is_err());
    hub.archive_channel(None, id, false).unwrap();
    assert_ne!(current(), epoch);
    hub.close_channel("owner", id, None).unwrap();
    assert!(hub.check_repl_route("owner", id, &current()).is_err());
    store.shutdown();
}

fn queued_post(update: Option<DaemonEvent>) -> (ChannelSummary, ChannelMessage) {
    match update {
        Some(DaemonEvent::ChannelUpdated {
            channel,
            last_message: Some(post),
        }) => (channel, post),
        _ => panic!("expected a channel update with a post"),
    }
}

#[test]
fn queued_channel_update_drops_cleared_posts_not_newer_summaries() {
    let hub = CommsHub::new();
    hub.enable_repl_routes();
    let cwd = Path::new("/workspace/demo");
    let room = hub
        .open_private_room("owner", "editor", cwd, None, RoomPrompts::default())
        .unwrap();
    let id = &room.id;
    let post = |text: &str| hub.send_message("owner", cwd, id, text.into()).unwrap();
    for keep in [None, Some("room/notes")] {
        let mut updates = hub.subscribe_channel_updates();
        let mut next = || hub.project_channel_update(Some("owner"), updates.try_recv().unwrap());
        post("cleared");
        let reset = hub
            .reset_channel("owner", id, keep, &[], &[], SessionStatus::Hibernated)
            .unwrap();
        post("first");
        post("second");
        assert!(next().is_none());
        let (channel, first) = queued_post(next());
        assert_eq!(first.body, "first");
        assert_eq!(channel.message_count, 2);
        assert_eq!(channel.repl_route_epoch, reset.repl_route_epoch);

        // A mount edit rotates the epoch without clearing the queued post.
        let edited = hub.set_workspaces(None, id, vec![], None).unwrap();
        assert_ne!(edited.repl_route_epoch, reset.repl_route_epoch);
        let (channel, second) = queued_post(next());
        assert_eq!(second.body, "second");
        assert_eq!(channel.repl_route_epoch, edited.repl_route_epoch);
        assert!(matches!(
            next(),
            Some(DaemonEvent::ChannelUpdated {
                last_message: None,
                ..
            })
        ));
    }
}

#[test]
fn queued_channel_update_preserves_legacy_coalescing_and_rechecks_access() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    let room = hub
        .open_private_room("owner", "editor", cwd, None, RoomPrompts::default())
        .unwrap();
    let id = &room.id;
    let mut updates = hub.subscribe_channel_updates();
    hub.send_message("owner", cwd, id, "previous".into())
        .unwrap();
    hub.reset_channel("owner", id, None, &[], &[], SessionStatus::Hibernated)
        .unwrap();
    let (channel, post) =
        queued_post(hub.project_channel_update(Some("owner"), updates.try_recv().unwrap()));
    assert_eq!(post.body, "previous");
    assert_eq!(channel.message_count, 0);
    assert!(channel.repl_route_epoch.is_none());

    hub.enable_repl_routes();
    hub.send_message("owner", cwd, id, "private".into())
        .unwrap();
    hub.remove_peer("owner");
    assert!(hub
        .project_channel_update(Some("owner"), updates.try_recv().unwrap())
        .is_none());
}

#[test]
fn direct_channel_and_named_room_with_dual_watermarks() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer(
        "backend",
        Path::new("/code/backend"),
        HarnessKind::Antigravity,
    );
    hub.touch_peer(
        "frontend",
        Path::new("/code/frontend"),
        HarnessKind::Antigravity,
    );

    // Open direct channel with initial message
    let opened = hub
        .open_channel(
            "backend",
            Path::new("/code/backend"),
            OpenChannelOpts {
                to: Some("frontend".into()),
                topic: Some("login payload".into()),
                message: Some("Does /login expect access_token?".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(opened.channel.kind, ChannelKind::Direct);
    assert_eq!(opened.channel.member_ids.len(), 2);
    assert_eq!(opened.deliveries.len(), 1);
    assert_eq!(opened.deliveries[0].status, DeliveryStatus::Queued);

    // Sender never gets notified of their own message
    assert!(hub.drain_notices("backend").is_empty());

    // Recipient drains notice once, not twice
    let notices = hub.drain_notices("frontend");
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].body, "Does /login expect access_token?");
    assert!(hub.drain_notices("frontend").is_empty());

    // Even after notice drain, explicit unread read still sees the message until read
    let (_, unread) = hub
        .read_channel(Some("frontend"), &opened.channel.id, true, 50)
        .unwrap();
    assert_eq!(unread.len(), 1);
    let (_, unread_after) = hub
        .read_channel(Some("frontend"), &opened.channel.id, true, 50)
        .unwrap();
    assert!(unread_after.is_empty());

    // Reading before draining also advances notified_seq so hooks don't double-deliver!
    hub.send_message(
        "frontend",
        Path::new("/code/frontend"),
        &opened.channel.id,
        "Yes, access_token.".into(),
    )
    .unwrap();
    let (_, got) = hub
        .read_channel(Some("backend"), &opened.channel.id, true, 50)
        .unwrap();
    assert_eq!(got.len(), 1);
    assert!(hub.drain_notices("backend").is_empty());

    // Named room is idempotent on open and discoverable by name with or without '#'
    let r1 = hub
        .open_channel(
            "backend",
            Path::new("/code/backend"),
            OpenChannelOpts {
                name: Some("#api-v2".into()),
                topic: Some("v2 migration".into()),
                ..Default::default()
            },
        )
        .unwrap();
    let r2 = hub
        .open_channel(
            "frontend",
            Path::new("/code/frontend"),
            OpenChannelOpts {
                name: Some("api-v2".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(r1.channel.id, r2.channel.id);
    assert_eq!(r2.channel.member_ids.len(), 2);

    // Closing prevents further sends
    let closed = hub
        .close_channel("backend", "#api-v2", Some("Done".into()))
        .unwrap();
    assert!(closed.closed);
    assert_eq!(closed.summary.as_deref(), Some("Done"));
    assert!(hub
        .send_message(
            "frontend",
            Path::new("/code/frontend"),
            "#api-v2",
            "late".into()
        )
        .is_err());
}

fn persistent_manager(dir: &tempfile::TempDir) -> Arc<crate::repl::ReplManager> {
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir().as_deref(), Some(dir.path()));
    Arc::new(crate::repl::ReplManager::with_store(
        Arc::new(StubLang),
        Arc::new(CapabilityCatalog::new()),
        Arc::new(crate::adapter::AdapterHub::new()),
        Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        Arc::new(StateStore::open(&cfg).unwrap().0),
    ))
}

#[test]
fn rotation_policy_never_enqueues_for_private_or_unbound_rooms() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    let private = hub
        .open_private_room("agent", "fern", cwd, None, RoomPrompts::default())
        .unwrap();
    let public = hub
        .open_channel(
            "agent",
            cwd,
            OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.register_managed("agent", Some(&private.id));
    for room in [private, public] {
        assert!(hub
            .with_public_home::<()>("agent", &room.id, || panic!("unexpected disclosure"))
            .is_none());
    }
}

#[test]
fn forget_channel_member_requires_exact_absent_id_and_active_public_room() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    hub.announce("guest", cwd, Some("fern"), None, None)
        .unwrap();
    let direct = hub
        .send_to_target("owner", cwd, None, "fern", "hi".into())
        .unwrap();
    let room = hub
        .open_channel(
            "owner",
            cwd,
            OpenChannelOpts {
                name: Some("garden".into()),
                members: vec!["guest".into()],
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    let private = hub
        .open_private_room("guest", "fern", cwd, None, RoomPrompts::default())
        .unwrap();
    let id = room.id.as_str();
    hub.join_channel("sleeper", cwd, id).unwrap();
    hub.register_managed("sleeper", Some(id));
    hub.detach_peer("sleeper");
    hub.detach_peer("guest");
    for member in ["owner", "sleeper", "fern", "missing", "guest "] {
        assert!(hub.forget_channel_member(id, member).is_err());
    }
    for channel in ["#garden", "garden", &private.id, &direct.channel_id] {
        assert!(hub.forget_channel_member(channel, "guest").is_err());
    }
    hub.archive_channel(None, id, true).unwrap();
    assert!(hub.forget_channel_member(id, "guest").is_err());
    hub.archive_channel(None, id, false).unwrap();
    hub.close_channel("owner", id, None).unwrap();
    assert!(hub.forget_channel_member(id, "guest").is_err());
    assert_eq!(
        hub.channel_summary(None, id).unwrap().member_ids,
        ["guest", "owner", "sleeper"]
    );
}

#[tokio::test]
async fn forget_channel_member_refuses_persisted_only_session() {
    let dir = tempfile::tempdir().unwrap();
    let manager = persistent_manager(&dir);
    let hub = manager.comms();
    let room = hub
        .open_channel(
            "guest",
            Path::new("/workspace/demo"),
            OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.detach_peer("guest");
    manager.store().flush();
    // Stand in for a session whose row survived but failed to hydrate.
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    db.execute(
        "INSERT INTO sessions(id, channel_id, driver, cwd, status, created_at, updated_at)
         VALUES ('guest',?1,'pi','/workspace/demo','hibernated',1,1)",
        [&room.id],
    )
    .unwrap();
    assert!(hub
        .forget_channel_member(&room.id, "guest")
        .unwrap_err()
        .contains("managed session"));
    assert_eq!(
        hub.channel_summary(None, &room.id).unwrap().member_ids,
        ["guest"]
    );
    assert!(!manager.store().load_sessions_snapshot().unwrap().sessions[0].left_room);
    manager.store().shutdown();
}

#[tokio::test]
async fn forget_channel_member_commits_before_removal_and_changes_next_delivery() {
    use crate::daemon::tests::rpc;
    use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
    let dir = tempfile::tempdir().unwrap();
    let manager = persistent_manager(&dir);
    let hub = manager.comms();
    let cwd = Path::new("/workspace/demo");
    let open = |name: &str| {
        hub.open_channel(
            "guest",
            cwd,
            OpenChannelOpts {
                name: Some(name.into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id
    };
    let room = open("garden");
    let other = open("grove");
    hub.join_channel("guest-2", cwd, &room).unwrap();
    hub.join_channel("owner", cwd, &room).unwrap();
    hub.detach_peer("guest");
    let send = |body: &str| {
        hub.send_message("owner", cwd, &room, body.into())
            .unwrap()
            .deliveries
    };
    assert!(send("before").iter().any(|r| r.peer == "guest"
        && r.delivery == DeliveryOutcome::Unmanaged(UnmanagedDelivery::Queued)));
    let request = DaemonRequest::ChannelForget {
        channel_id: room.clone(),
        member_id: "guest".into(),
    };
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_leave BEFORE UPDATE OF members_json ON channels
         BEGIN SELECT RAISE(ABORT, 'leave rejected'); END;",
    )
    .unwrap();
    assert!(
        matches!(rpc(&manager, &request).await, DaemonResponse::Error { message } if message.contains("leave rejected"))
    );
    assert_eq!(
        hub.channel_summary(None, &room).unwrap().member_ids,
        ["guest", "guest-2", "owner"]
    );
    db.execute_batch("DROP TRIGGER reject_leave").unwrap();
    assert!(matches!(rpc(&manager, &request).await, DaemonResponse::Ok));
    let next = send("after");
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].peer, "guest-2");
    let restored = CommsHub::with_store(manager.store().clone());
    let (summary, messages) = restored.peek_channel(None, &room, 10).unwrap();
    assert_eq!(summary.member_ids, ["guest-2", "owner"]);
    assert_eq!(
        messages.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
        ["before", "after"]
    );
    assert_eq!(
        restored.channel_summary(None, &other).unwrap().member_ids,
        ["guest"]
    );
    manager.store().shutdown();
}

#[tokio::test]
async fn failed_post_rpcs_restore_new_and_existing_senders_and_displaced_handles() {
    use crate::daemon::tests::rpc;
    use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
    let dir = tempfile::tempdir().unwrap();
    let manager = persistent_manager(&dir);
    let hub = manager.comms();
    let cwd = Path::new("/workspace/demo");
    hub.announce("host", cwd, Some("garden"), None, None)
        .unwrap();
    let room = hub
        .open_channel(
            "host",
            cwd,
            OpenChannelOpts {
                name: Some("orchard".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    hub.announce("outside", cwd, Some("grove"), None, None)
        .unwrap();
    hub.announce("existing", Path::new(""), Some("original"), None, None)
        .unwrap();
    {
        let mut inner = hub.inner.lock().unwrap();
        for id in ["host", "outside", "existing"] {
            inner.peers.get_mut(id).unwrap().last_seen_ms = 0;
        }
    }
    manager.store().flush();
    rusqlite::Connection::open(dir.path().join("cant.db")).unwrap().execute_batch(
        "CREATE TRIGGER reject_post BEFORE INSERT ON channel_messages BEGIN SELECT RAISE(ABORT, 'rejected'); END;"
    ).unwrap();
    for id in ["new", "existing"] {
        for req in [
            DaemonRequest::ChannelSend {
                session_id: Some(id.into()),
                handle: Some("grove".into()),
                cwd: Some("/workspace/demo".into()),
                target: room.clone(),
                body: "draft".into(),
                reply_capabilities: vec![],
            },
            DaemonRequest::ChannelOpen {
                session_id: Some(id.into()),
                handle: Some("garden".into()),
                cwd: Some("/workspace/demo".into()),
                name: Some("orchard".into()),
                message: Some("draft".into()),
                group: None,
                topic: None,
                workspaces: vec![],
                prompts: None,
                ephemeral: false,
            },
        ] {
            assert!(
                matches!(rpc(&manager, &req).await, DaemonResponse::Error { message } if message.contains("rejected"))
            );
            let inner = hub.inner.lock().unwrap();
            assert!(!inner.peers.contains_key("new"));
            assert_eq!(inner.peers["existing"].handle, "original");
            assert!(inner.peers["existing"].cwd.as_os_str().is_empty());
            assert_eq!(inner.peers["existing"].last_seen_ms, 0);
            assert_eq!(inner.peers["outside"].handle, "grove");
            assert_eq!(inner.peers["host"].handle, "garden");
            assert_eq!(inner.channels[&room].members.len(), 1);
        }
    }
    manager.store().shutdown();
}

#[test]
fn unmanaged_receipts_keep_transport_and_cursor_semantics() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    let _push = hub.acquire_push("push", None);
    let _listen = hub.acquire_listen("listen", None);
    let _active = hub.acquire_active("active");
    hub.peer_me("idle", cwd);
    for (id, transport, delivery) in [
        ("push", TransportHint::Push, UnmanagedDelivery::Pushed),
        ("listen", TransportHint::Listening, UnmanagedDelivery::Woken),
        ("active", TransportHint::Active, UnmanagedDelivery::Queued),
        ("idle", TransportHint::Idle, UnmanagedDelivery::Queued),
    ] {
        let sent = hub
            .send_to_target("sender", cwd, None, id, "hello".into())
            .unwrap();
        let report = &sent.deliveries[0];
        assert_eq!(report.transport, transport);
        assert_eq!(report.delivery, DeliveryOutcome::Unmanaged(delivery));
        assert_eq!(report.status, report.delivery.status());
        assert_eq!(
            hub.drain_notices(id).is_empty(),
            transport == TransportHint::Push
        );
    }
}

#[tokio::test]
async fn push_subscriber_receives_channel_event_and_waiter_wakes_immediately() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer("pi-peer", Path::new("/code/pi"), HarnessKind::Pi);
    hub.touch_peer("agy-peer", Path::new("/code/agy"), HarnessKind::Antigravity);

    let _push_guard = hub.acquire_push("pi-peer", None);
    let mut events = hub.subscribe_events();

    let opened = hub
        .open_channel(
            "agy-peer",
            Path::new("/code/agy"),
            OpenChannelOpts {
                to: Some("pi".into()),
                message: Some("ping pi".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(opened.deliveries[0].status, DeliveryStatus::Pushed);

    let (target_sid, ev) = events.recv().await.unwrap();
    assert_eq!(target_sid, "pi-peer");
    match ev {
        DaemonEvent::ChannelMessage { notice } => {
            assert_eq!(notice.body, "ping pi");
            assert_eq!(notice.channel_id, opened.channel.id);
        }
        other => panic!("expected ChannelMessage, got {other:?}"),
    }

    // Now agy-peer waits for reply while pi-peer sends it asynchronously
    let hub_clone = Arc::clone(&hub);
    let ch_id = opened.channel.id.clone();
    let waiter = tokio::spawn(async move {
        hub_clone
            .wait_for_messages(
                "agy-peer",
                Path::new("/code/agy"),
                Some(&ch_id),
                Duration::from_secs(5),
            )
            .await
            .unwrap()
    });

    // Give waiter a moment to enter listening state
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(
        hub.peer_me("agy-peer", Path::new("/code/agy")).reachability,
        PeerReachability::Listening
    );

    let send_res = hub
        .send_message(
            "pi-peer",
            Path::new("/code/pi"),
            &opened.channel.id,
            "pong agy".into(),
        )
        .unwrap();
    assert_eq!(send_res.deliveries[0].status, DeliveryStatus::Woken);

    let waited = waiter.await.unwrap();
    assert!(!waited.timed_out);
    assert_eq!(waited.messages.len(), 1);
    assert_eq!(waited.messages[0].body, "pong agy");
    // Wait advanced notified_seq so Stop hook won't duplicate it
    assert!(hub.drain_notices("agy-peer").is_empty());
}

#[tokio::test]
async fn capabilities_round_trip_peers_and_channels() {
    let hub = Arc::new(CommsHub::new());
    let ctx_a = test_ctx(Arc::clone(&hub), "sess-a", "/code/alpha");
    let ctx_b = test_ctx(Arc::clone(&hub), "sess-b", "/code/beta");

    let announce = ctx_a
        .catalog
        .get_by_api_path(&["peers".into(), "announce".into()])
        .expect("peers/announce registered");
    let me_a = announce
        .call(&ctx_a, json!({ "name": "alpha", "topic": "api" }))
        .await
        .unwrap();
    assert_eq!(me_a["handle"], "alpha");

    let peers_me = ctx_b
        .catalog
        .get_by_api_path(&["peers".into(), "me".into()])
        .expect("peers/me registered");
    let me_b = peers_me.call(&ctx_b, json!({})).await.unwrap();
    assert_eq!(me_b["handle"], "beta");

    let peers_list = ctx_a
        .catalog
        .get_by_api_path(&["peers".into(), "list".into()])
        .expect("peers/list registered");
    let listed = peers_list.call(&ctx_a, json!({})).await.unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 2);

    let open = ctx_a
        .catalog
        .get_by_api_path(&["channels".into(), "open".into()])
        .expect("channels/open registered");
    let opened = open
        .call(&ctx_a, json!({ "to": "beta", "message": "hello beta" }))
        .await
        .unwrap();
    let ch_id = opened["channel"]["id"].as_str().unwrap().to_string();

    let read = ctx_b
        .catalog
        .get_by_api_path(&["channels".into(), "read".into()])
        .expect("channels/read registered");
    let got = read
        .call(&ctx_b, json!({ "channel": ch_id }))
        .await
        .unwrap();
    assert_eq!(got["messages"].as_array().unwrap().len(), 1);
    assert_eq!(got["messages"][0]["body"], "hello beta");
}

#[tokio::test]
async fn channels_open_without_join_leaves_the_handle_free_in_the_new_room() {
    let hub = Arc::new(CommsHub::new());
    let north = test_ctx(Arc::clone(&hub), "north", "/workspace/demo");
    let south = test_ctx(Arc::clone(&hub), "south", "/workspace/demo");
    let open = north
        .catalog
        .get_by_api_path(&["channels".into(), "open".into()])
        .unwrap();
    hub.announce("north", &north.cwd, Some("guide"), None, None)
        .unwrap();
    let original = open.call(&north, json!({"name": "ridge"})).await.unwrap();
    assert_eq!(original["channel"]["memberIds"], json!(["north"]));

    let maps = tempfile::tempdir().unwrap();
    let args = json!({
        "name": "valley", "join": false, "topic": "Trail map",
        "workspaces": [{"path": maps.path(), "label": "Maps"}]
    });
    let created = open.call(&north, args).await.unwrap();
    let room = &created["channel"];
    let id = room["id"].as_str().unwrap();
    assert_ne!(room["id"], original["channel"]["id"]);
    assert_eq!(room["kind"], "room");
    assert_eq!(room["visibility"], "public");
    assert_eq!(room["memberIds"], json!([]));
    assert_eq!(room["topic"], "Trail map");
    assert_eq!(
        room["workspaces"][0]["path"],
        json!(maps.path().canonicalize().unwrap())
    );
    assert_eq!(room["workspaces"][0]["label"], "Maps");
    let send = north
        .catalog
        .get_by_api_path(&["channels".into(), "send".into()])
        .unwrap();
    assert!(send
        .call(&north, json!({"channel":id, "body":"hello"}))
        .await
        .is_err());
    let stored = hub.channel_summary(Some("south"), id).unwrap();
    assert!(stored.member_ids.is_empty());

    hub.claim_handle("south", &south.cwd, "guide", HandleScope::Room(id))
        .unwrap();
    let joined = open
        .call(&south, json!({"name": "#valley", "join": true}))
        .await
        .unwrap();
    assert_eq!(joined["channel"]["id"], id);
    assert_eq!(joined["channel"]["memberIds"], json!(["south"]));
    assert_eq!(joined["channel"]["members"], json!(["guide"]));
    let err = hub.join_channel("north", &north.cwd, id).unwrap_err();
    assert!(err.contains("already in use"), "{err}");
    assert_eq!(hub.channel_summary(None, id).unwrap().member_ids, ["south"]);
}

#[tokio::test]
async fn channels_open_without_join_rejects_invalid_requests_atomically() {
    let hub = Arc::new(CommsHub::new());
    let ctx = test_ctx(Arc::clone(&hub), "caller", "/workspace/demo");
    let other = test_ctx(Arc::clone(&hub), "other", "/workspace/maps");
    let open = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "open".into()])
        .unwrap();
    open.call(&other, json!({"name": "ridge"})).await.unwrap();
    hub.open_private_room(
        "owner",
        "guide",
        &ctx.cwd,
        Some("cove"),
        RoomPrompts::default(),
    )
    .unwrap();

    // The owner sees the private room; the caller would see any unintended direct thread.
    let snapshot = || {
        json!([
            hub.list_channels(Some("owner"), true),
            hub.list_channels(Some("caller"), true)
        ])
    };
    let before = snapshot();
    let mut updates = hub.subscribe_channel_updates();
    for args in [
        json!({"join": "false", "name": "new"}),
        json!({"join": 0, "name": "new"}),
        json!({"join": null, "name": "new"}),
        json!({"join": false, "name": "#"}),
        json!({"join": false, "topic": "Unnamed"}),
        json!({"join": false, "to": "other"}),
        json!({"join": false, "name": "new", "to": "other"}),
        json!({"join": false, "name": "new", "members": ["other"]}),
        json!({"join": false, "name": "new", "members": []}),
        json!({"join": false, "name": "new", "message": "Hello"}),
        json!({"join": false, "name": "#ridge", "topic": "Changed", "workspaces": ["/workspace/x"]}),
        json!({"join": false, "name": "#cove", "topic": "Changed", "workspaces": ["/workspace/x"]}),
    ] {
        assert!(open.call(&ctx, args.clone()).await.is_err(), "{args}");
        assert_eq!(snapshot(), before, "{args}");
        assert!(updates.try_recv().is_err(), "{args}");
    }
}

#[test]
fn concurrent_reply_positions_preserve_start_order_without_reserving_sequences() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    let room = hub
        .open_channel(
            "user",
            cwd,
            OpenChannelOpts {
                name: Some("#demo".into()),
                message: Some("First question".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(room.message.unwrap().reply_position.is_none());
    let id = &room.channel.id;
    let first = hub.start_reply("alpha", id).unwrap();
    let second = hub.start_reply("beta", id).unwrap();
    assert_eq!((first.after_seq, second.after_seq), (1, 1));
    assert!(first.ordinal < second.ordinal);

    let note = hub
        .send_message("user", cwd, id, "Follow-up".into())
        .unwrap()
        .message;
    assert_eq!(note.seq, 2);
    assert_eq!(note.reply_position, None);
    for (peer, position) in [("beta", second), ("alpha", first)] {
        hub.send_message_with_position(
            peer,
            cwd,
            id,
            "Done".into(),
            Some(position),
            Recipients::default(),
        )
        .unwrap();
    }
    let notices = hub.drain_notices("user");
    assert_eq!(
        notices
            .iter()
            .map(|n| (n.seq, n.reply_position))
            .collect::<Vec<_>>(),
        [(3, Some(second)), (4, Some(first))]
    );
}

#[test]
fn sending_before_reading_preserves_unread_messages_and_queued_notices() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer("alice", Path::new("/code/alice"), HarnessKind::Antigravity);
    hub.touch_peer("bob", Path::new("/code/bob"), HarnessKind::Antigravity);

    let opened = hub
        .open_channel(
            "alice",
            Path::new("/code/alice"),
            OpenChannelOpts {
                to: Some("bob".into()),
                message: Some("first from alice".into()),
                ..Default::default()
            },
        )
        .unwrap();
    let ch_id = opened.channel.id;

    // Bob replies before reading or draining notices, then Alice sends another message.
    hub.send_message("bob", Path::new("/code/bob"), &ch_id, "bob reply".into())
        .unwrap();
    hub.send_message(
        "alice",
        Path::new("/code/alice"),
        &ch_id,
        "second from alice".into(),
    )
    .unwrap();

    // Unread count reflects both of Alice's messages and excludes Bob's own reply.
    let bob_summary = hub
        .list_channels(Some("bob"), false)
        .into_iter()
        .find(|c| c.id == ch_id)
        .unwrap();
    assert_eq!(bob_summary.unread, 2);

    // Queued notices still include the message that arrived before Bob's reply.
    let notices = hub.drain_notices("bob");
    let notice_bodies: Vec<&str> = notices.iter().map(|n| n.body.as_str()).collect();
    assert_eq!(notice_bodies, vec!["first from alice", "second from alice"]);
    assert!(hub.drain_notices("bob").is_empty());

    // Unread paging skips Bob's own message before applying limit=1.
    let (s1, page1) = hub.read_channel(Some("bob"), &ch_id, true, 1).unwrap();
    assert_eq!(
        page1.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
        vec!["first from alice"]
    );
    assert_eq!(s1.unread, 1);

    let (s2, page2) = hub.read_channel(Some("bob"), &ch_id, true, 1).unwrap();
    assert_eq!(
        page2.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
        vec!["second from alice"]
    );
    assert_eq!(s2.unread, 0);

    let (_, empty) = hub.read_channel(Some("bob"), &ch_id, true, 50).unwrap();
    assert!(empty.is_empty());

    // Full history still contains both sides in order.
    let (_, history) = hub.read_channel(Some("bob"), &ch_id, false, 50).unwrap();
    assert_eq!(
        history.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
        vec!["first from alice", "bob reply", "second from alice"]
    );

    // Reading an incoming message after replying still suppresses its queued notice.
    hub.send_message(
        "alice",
        Path::new("/code/alice"),
        &ch_id,
        "third from alice".into(),
    )
    .unwrap();
    hub.send_message(
        "bob",
        Path::new("/code/bob"),
        &ch_id,
        "bob second reply".into(),
    )
    .unwrap();
    let (s3, page3) = hub.read_channel(Some("bob"), &ch_id, true, 50).unwrap();
    assert_eq!(
        page3.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
        vec!["third from alice"]
    );
    assert_eq!(s3.unread, 0);
    assert!(hub.drain_notices("bob").is_empty());
}

#[test]
fn reopened_room_moves_alias_while_preserving_closed_history_by_id() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer("alice", Path::new("/code/alice"), HarnessKind::Antigravity);
    hub.touch_peer("bob", Path::new("/code/bob"), HarnessKind::Antigravity);

    let r1 = hub
        .open_channel(
            "alice",
            Path::new("/code/alice"),
            OpenChannelOpts {
                name: Some("#api-v2".into()),
                message: Some("v1 message".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(r1.channel.id.starts_with("ch-"));
    assert_eq!(r1.channel.name.as_deref(), Some("api-v2"));

    // Idempotent open while still active reuses the same ID.
    let r1_again = hub
        .open_channel(
            "bob",
            Path::new("/code/bob"),
            OpenChannelOpts {
                name: Some("api-v2".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(r1_again.channel.id, r1.channel.id);

    hub.close_channel("alice", "#api-v2", Some("v1 done".into()))
        .unwrap();

    // Reopening creates a fresh channel ID and repoints the #api-v2 alias.
    let r2 = hub
        .open_channel(
            "alice",
            Path::new("/code/alice"),
            OpenChannelOpts {
                name: Some("api-v2".into()),
                message: Some("v2 message".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(r2.channel.id.starts_with("ch-"));
    assert_ne!(r2.channel.id, r1.channel.id);

    let (alias_summary, alias_msgs) = hub.read_channel(Some("bob"), "#api-v2", false, 50).unwrap();
    assert_eq!(alias_summary.id, r2.channel.id);
    assert!(!alias_summary.closed);
    assert_eq!(
        alias_msgs
            .iter()
            .map(|m| m.body.as_str())
            .collect::<Vec<_>>(),
        vec!["v2 message"]
    );

    // Closed room history remains addressable by its original stable ID.
    let (old_summary, old_msgs) = hub
        .read_channel(Some("bob"), &r1.channel.id, false, 50)
        .unwrap();
    assert_eq!(old_summary.id, r1.channel.id);
    assert!(old_summary.closed);
    assert_eq!(
        old_msgs.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
        vec!["v1 message"]
    );

    let err = hub
        .send_message("bob", Path::new("/code/bob"), &r1.channel.id, "late".into())
        .unwrap_err();
    assert!(err.contains("is closed"), "unexpected error: {err}");
}

#[test]
fn send_to_target_reports_closed_room_and_unknown_hash_room_without_peer_fallback() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer("alice", Path::new("/code/alice"), HarnessKind::Antigravity);

    let opened = hub
        .open_channel(
            "alice",
            Path::new("/code/alice"),
            OpenChannelOpts {
                name: Some("ops".into()),
                ..Default::default()
            },
        )
        .unwrap();
    hub.close_channel("alice", "#ops", None).unwrap();

    // Closed room by #alias must report closed, not fall back to peer lookup.
    let err_alias = hub
        .send_to_target(
            "cli",
            Path::new("/code/cli"),
            Some("human"),
            "#ops",
            "late".into(),
        )
        .unwrap_err();
    assert!(err_alias.contains("is closed"), "got: {err_alias}");

    // Closed room by ID must also report closed.
    let err_id = hub
        .send_to_target(
            "cli",
            Path::new("/code/cli"),
            Some("human"),
            &opened.channel.id,
            "late".into(),
        )
        .unwrap_err();
    assert!(err_id.contains("is closed"), "got: {err_id}");

    // Explicit #room that does not exist must report Unknown channel, not Unknown peer.
    let err_hash = hub
        .send_to_target(
            "cli",
            Path::new("/code/cli"),
            Some("human"),
            "#does-not-exist",
            "hello".into(),
        )
        .unwrap_err();
    assert!(err_hash.contains("Unknown channel"), "got: {err_hash}");

    // Plain target matching a peer still opens a direct channel.
    let sent = hub
        .send_to_target(
            "cli",
            Path::new("/code/cli"),
            Some("human"),
            "alice",
            "hi alice".into(),
        )
        .unwrap();
    assert!(sent.channel_id.starts_with("ch-"));
    assert_eq!(sent.message.body, "hi alice");

    // Plain target matching neither channel nor peer reports Unknown peer.
    let err_peer = hub
        .send_to_target(
            "cli",
            Path::new("/code/cli"),
            Some("human"),
            "ghost-peer",
            "hello".into(),
        )
        .unwrap_err();
    assert!(err_peer.contains("Unknown peer"), "got: {err_peer}");
}

#[tokio::test]
async fn direct_threads_enforce_membership_across_all_operations() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer("alice", Path::new("/code/alice"), HarnessKind::Antigravity);
    hub.touch_peer("bob", Path::new("/code/bob"), HarnessKind::Antigravity);
    hub.touch_peer(
        "charlie",
        Path::new("/code/charlie"),
        HarnessKind::Antigravity,
    );

    let dm = hub
        .open_channel(
            "alice",
            Path::new("/code/alice"),
            OpenChannelOpts {
                to: Some("bob".into()),
                message: Some("secret dm".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let room = hub
        .open_channel(
            "alice",
            Path::new("/code/alice"),
            OpenChannelOpts {
                name: Some("public".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    // Nonmember and sessionless callers only see named rooms, even with include_all=true.
    for viewer in [Some("charlie"), None] {
        for include_all in [false, true] {
            let ids: Vec<String> = hub
                .list_channels(viewer, include_all)
                .into_iter()
                .map(|c| c.id)
                .collect();
            assert!(ids.contains(&room), "viewer={viewer:?} should see room");
            assert!(
                !ids.contains(&dm),
                "viewer={viewer:?} include_all={include_all} must not see DM"
            );
        }
    }

    // Nonmember and sessionless callers cannot read, join, leave, send, wait, close, or attach workers to a DM.
    assert!(hub.read_channel(Some("charlie"), &dm, false, 50).is_err());
    assert!(hub.read_channel(None, &dm, false, 50).is_err());
    assert!(hub
        .join_channel("charlie", Path::new("/code/charlie"), &dm)
        .is_err());
    assert!(hub.leave_channel("charlie", &dm).is_err());
    assert!(hub
        .send_message("charlie", Path::new("/code/charlie"), &dm, "intrude".into())
        .is_err());
    let say_err = hub
        .send_to_target(
            "charlie",
            Path::new("/code/charlie"),
            None,
            &dm,
            "intrude".into(),
        )
        .unwrap_err();
    assert!(
        !say_err.contains("Unknown peer"),
        "direct thread denial must not fall back to peer lookup: {say_err}"
    );
    assert!(hub
        .wait_for_messages(
            "charlie",
            Path::new("/code/charlie"),
            Some(&dm),
            Duration::from_millis(20),
        )
        .await
        .is_err());
    assert!(hub.close_channel("charlie", &dm, None).is_err());

    let refs = ChannelArg::Refs(vec![dm.clone()]);
    assert!(hub
        .attach_worker_to_channels(
            "charlie",
            Path::new("/code/charlie"),
            "worker-snoop",
            "snoop",
            Path::new("/code/charlie"),
            &refs,
        )
        .is_err());
    // Failed worker attachment must not leak a zombie peer record.
    assert!(hub
        .list_peers(None, None, true)
        .iter()
        .all(|p| p.id != "worker-snoop"));

    // Original participants can still list, read, reply, and close the DM.
    assert!(hub
        .list_channels(Some("alice"), false)
        .iter()
        .any(|c| c.id == dm));
    assert!(hub
        .list_channels(Some("bob"), false)
        .iter()
        .any(|c| c.id == dm));
    let (_, msgs) = hub.read_channel(Some("bob"), &dm, true, 50).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].body, "secret dm");

    hub.send_message("bob", Path::new("/code/bob"), &dm, "reply".into())
        .unwrap();
    let (_, alice_msgs) = hub.read_channel(Some("alice"), &dm, true, 50).unwrap();
    assert_eq!(alice_msgs.len(), 1);
    assert_eq!(alice_msgs[0].body, "reply");

    hub.close_channel("alice", &dm, Some("done".into()))
        .unwrap();
    assert!(hub
        .list_channels(Some("alice"), true)
        .iter()
        .any(|c| c.id == dm));
    assert!(!hub
        .list_channels(Some("charlie"), true)
        .iter()
        .any(|c| c.id == dm));
    // Re-attaching a closed DM by ID must fail instead of creating a room named #ch-N.
    assert!(hub
        .attach_worker_to_channels(
            "alice",
            Path::new("/code/alice"),
            "worker",
            "helper",
            Path::new("/code/alice"),
            &refs
        )
        .is_err());
}

#[tokio::test]
async fn channel_workspaces_deduplicate_normalize_and_emit_updates() {
    use cant_protocol::daemon::ChannelWorkspace;

    let root = tempfile::tempdir().unwrap();
    let path = |name: &str| {
        root.path()
            .canonicalize()
            .unwrap()
            .join(name)
            .display()
            .to_string()
    };
    let demo = path("demo");
    let api = path("api");
    std::fs::create_dir(&demo).unwrap();
    std::fs::create_dir(&api).unwrap();
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer("alice", Path::new(&demo), HarnessKind::Antigravity);
    let mut updates = hub.subscribe_channel_updates();

    let opened = hub
        .open_channel(
            "alice",
            Path::new(&demo),
            OpenChannelOpts {
                name: Some("#multi".into()),
                workspaces: vec![
                    ChannelWorkspace {
                        path: format!("{demo}/"),
                        label: Some("demo".into()),
                        added_by: None,
                    },
                    ChannelWorkspace {
                        path: path("api/../demo"),
                        label: None,
                        added_by: None,
                    },
                ],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(opened.channel.workspaces.len(), 1);
    assert_eq!(opened.channel.workspaces[0].path, demo);
    assert_eq!(opened.channel.workspaces[0].label.as_deref(), Some("demo"));
    assert_eq!(
        opened.channel.workspaces[0].added_by.as_deref(),
        Some("demo")
    );
    assert_eq!(updates.try_recv().unwrap().0, opened.channel.id);

    // Add second workspace via capability and deduplicate first with updated label.
    let ctx = test_ctx(Arc::clone(&hub), "alice", &demo);
    let add_cap = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "addWorkspace".into()])
        .expect("channels/add-workspace registered");
    let rm_cap = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "removeWorkspace".into()])
        .expect("channels/remove-workspace registered");

    let after_add = add_cap
        .call(
            &ctx,
            json!({
                "channel": "#multi",
                "path": format!("{api}/"),
                "label": "backend"
            }),
        )
        .await
        .unwrap();
    assert_eq!(after_add["workspaces"].as_array().unwrap().len(), 2);
    assert_eq!(after_add["workspaces"][1]["path"], api);
    assert_eq!(after_add["workspaces"][1]["label"], "backend");
    assert_eq!(updates.try_recv().unwrap().0, opened.channel.id);

    // Duplicate path with different trailing slash updates in place without duplicating.
    let after_dedup = add_cap
        .call(
            &ctx,
            json!({
                "channel": "#multi",
                "path": format!("{api}/./"),
                "label": "api-v2"
            }),
        )
        .await
        .unwrap();
    assert_eq!(after_dedup["workspaces"].as_array().unwrap().len(), 2);
    assert_eq!(after_dedup["workspaces"][1]["label"], "api-v2");
    assert_eq!(updates.try_recv().unwrap().0, opened.channel.id);

    // Remove normalized path.
    let after_rm = rm_cap
        .call(
            &ctx,
            json!({
                "channel": "#multi",
                "path": format!("{api}/")
            }),
        )
        .await
        .unwrap();
    assert_eq!(after_rm["workspaces"].as_array().unwrap().len(), 1);
    assert_eq!(after_rm["workspaces"][0]["path"], demo);
    assert_eq!(updates.try_recv().unwrap().0, opened.channel.id);

    // channels/open with string and object workspaces.
    let open_cap = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "open".into()])
        .expect("channels/open registered");
    let opened2 = open_cap
        .call(
            &ctx,
            json!({
                "name": "#second",
                "workspaces": [demo, { "path": api, "label": "two" }]
            }),
        )
        .await
        .unwrap();
    let ws2 = opened2["channel"]["workspaces"].as_array().unwrap();
    assert_eq!(ws2.len(), 2);
    assert_eq!(ws2[0]["path"], demo);
    assert_eq!(ws2[1]["path"], api);
    assert_eq!(ws2[1]["label"], "two");
}

#[test]
fn legacy_private_mount_upserts_by_identity_not_spelling() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let source = root.join("source");
    let alias = root.join("link");
    std::fs::create_dir(&source).unwrap();
    std::os::unix::fs::symlink(&source, &alias).unwrap();
    let hub = CommsHub::new();
    let room = hub
        .open_private_room("owner", "guide", &alias, None, Default::default())
        .unwrap();
    assert_eq!(room.workspaces[0].path, source.to_str().unwrap());
    hub.bind_new_session(
        "writer",
        &root,
        HarnessKind::Pi,
        Some("writer"),
        &room.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    for path in [&source, &alias] {
        let edited = hub
            .add_workspace(
                Some("writer"),
                &room.id,
                path.to_str().unwrap(),
                Some("API".into()),
            )
            .unwrap();
        assert_eq!(edited.workspaces.len(), 1);
        assert_eq!(edited.workspaces[0].added_by.as_deref(), Some("guide"));
        assert_eq!(edited.workspaces[0].label.as_deref(), Some("API"));
    }
}

#[test]
fn removing_symlink_parent_uses_the_real_parent_and_vanished_mounts_are_removable() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let a = root.join("a");
    let b = root.join("b");
    std::fs::create_dir(&a).unwrap();
    std::fs::create_dir_all(b.join("sub")).unwrap();
    std::os::unix::fs::symlink(b.join("sub"), a.join("link")).unwrap();
    let hub = CommsHub::new();
    let room = hub
        .open_private_room("owner", "guide", &a, None, Default::default())
        .unwrap();
    hub.add_workspace(None, &room.id, b.to_str().unwrap(), None)
        .unwrap();
    let edited = hub
        .remove_workspace(None, &room.id, a.join("link/..").to_str().unwrap())
        .unwrap();
    assert_eq!(edited.workspaces, room.workspaces);
    std::fs::remove_dir_all(&a).unwrap();
    assert!(hub
        .remove_workspace(None, &room.id, a.to_str().unwrap())
        .unwrap()
        .workspaces
        .is_empty());
}

#[test]
fn ordered_mounts_keep_attribution_and_reject_partial_or_unauthorized_edits() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let mount = |name: &str| ChannelWorkspaceInput {
        path: root.join(name).display().to_string(),
        label: None,
    };
    let a = mount("a");
    let b = mount("b");
    let c = mount("c");
    for ws in [&a, &b, &c] {
        std::fs::create_dir(&ws.path).unwrap();
    }
    std::os::unix::fs::symlink(&a.path, root.join("alias")).unwrap();
    std::fs::write(root.join("file"), "demo").unwrap();
    let hub = CommsHub::new();
    hub.announce("owner", &root, Some("guide"), None, None)
        .unwrap();
    let room = hub
        .open_channel(
            "owner",
            &root,
            OpenChannelOpts {
                name: Some("demo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    hub.set_workspaces(Some("owner"), &room, vec![a.clone(), b.clone()], Some(0))
        .unwrap();
    let visitor = Some("visitor");
    let mut updates = hub.subscribe_channel_updates();
    assert!(hub.add_workspace(visitor, &room, &c.path, None).is_err());
    assert!(hub.remove_workspace(visitor, &room, &a.path).is_err());
    assert!(hub.set_workspaces(visitor, &room, vec![], None).is_err());
    assert!(hub
        .open_channel(
            "visitor",
            &root,
            OpenChannelOpts {
                name: Some("demo".into()),
                group: Some("Other".into()),
                ..Default::default()
            }
        )
        .is_err());
    for invalid in [mount("missing"), mount("file"), mount("alias")] {
        assert!(hub
            .set_workspaces(None, &room, vec![a.clone(), invalid], Some(1))
            .is_err());
    }
    assert!(hub.set_workspaces(None, &room, vec![], Some(0)).is_err());
    assert!(updates.try_recv().is_err());
    assert_eq!(
        hub.channel_summary(None, &room).unwrap().workspaces.len(),
        2
    );
    hub.announce("visitor", &root, Some("guest"), None, None)
        .unwrap();
    hub.join_channel("visitor", &root, &room).unwrap();
    let changed = hub
        .set_workspaces(
            visitor,
            &room,
            vec![b.clone(), c.clone(), mount("alias")],
            Some(1),
        )
        .unwrap();
    assert_eq!(changed.workspaces_rev, 2);
    assert_eq!(
        changed
            .workspaces
            .iter()
            .map(|m| (&m.path, m.added_by.as_deref()))
            .collect::<Vec<_>>(),
        [
            (&b.path, Some("guide")),
            (&c.path, Some("guest")),
            (&a.path, Some("guide"))
        ]
    );
    hub.archive_channel(None, &room, true).unwrap();
    assert!(hub.set_workspaces(None, &room, vec![], None).is_err());
    hub.archive_channel(None, &room, false).unwrap();
    assert!(hub
        .set_workspaces(visitor, &room, vec![], Some(2))
        .unwrap()
        .workspaces
        .is_empty());
    hub.close_channel("owner", &room, None).unwrap();
    assert!(hub.add_workspace(None, &room, &a.path, None).is_err());
}

#[tokio::test]
async fn guest_boundary_rejected_function_reads_do_not_create_or_advance_cursors() {
    let hub = Arc::new(CommsHub::new());
    let cwd = "/workspace/demo";
    let room = hub
        .open_channel(
            "writer",
            Path::new(cwd),
            OpenChannelOpts {
                name: Some("demo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.join_channel("reader", Path::new(cwd), &room.id)
        .unwrap();
    let mut writer = test_ctx(hub.clone(), "writer", cwd);
    let reader = test_ctx(hub.clone(), "reader", cwd);
    let set_fn = writer
        .catalog
        .get_by_api_path(&["room".into(), "setFn".into()])
        .unwrap();
    let get = reader
        .catalog
        .get_by_api_path(&["room".into(), "get".into()])
        .unwrap();
    set_fn
        .call(
            &writer,
            json!({"name":"room/seen","source":"(lambda (x) x)"}),
        )
        .await
        .unwrap();
    get.call(&reader, json!({"key":"room/seen","meta":true}))
        .await
        .unwrap();
    writer.set_test_language(crate::language::TEST_MONTY);
    for key in ["room/seen", "room/unseen"] {
        let args = json!({"name":key, "source":"lambda x: x"});
        set_fn.call(&writer, args.clone()).await.unwrap();
        // Both ordinary reads and the metadata used by room/use and room/import must fail.
        for meta in [false, true] {
            let err = get
                .call(&reader, json!({"key":key,"meta":meta}))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("requires monty"));
        }
        set_fn.call(&writer, args).await.unwrap();
    }
    let delta = hub.take_env_delta_for_session("reader").unwrap();
    assert!(!delta.contains("! stale-read: room/unseen"), "{delta}");
    assert!(
        delta.contains("! stale-read: room/seen (r1 → r3"),
        "{delta}"
    );
}

#[tokio::test]
async fn room_functions_keep_their_guest_across_restart_and_cas() {
    use crate::{
        config::PersistenceConfig,
        language::{TEST_JANET, TEST_MONTY},
        store::StateStore,
    };
    let dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let boot = |language| {
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let hub = Arc::new(CommsHub::with_store(store.clone()));
        let mut ctx = test_ctx(hub, "author", dir.path().to_str().unwrap());
        ctx.set_test_language(language);
        (store, ctx)
    };
    let (store, janet) = boot(TEST_JANET);
    let room = janet
        .comms
        .open_private_room("author", "writer", dir.path(), None, Default::default())
        .unwrap();
    let cap = |name: &str| {
        janet
            .catalog
            .get_by_api_path(&["room".into(), name.into()])
            .unwrap()
    };
    let (set, set_fn, get) = (cap("set"), cap("setFn"), cap("get"));
    let data = json!({"kind":"fn", "source":"not code"});
    set.call(&janet, json!({"name":"room/data", "value":data}))
        .await
        .unwrap();
    let first = set_fn
        .call(
            &janet,
            json!({"name":"room/f", "source":"(fn [x] x)", "language":"monty"}),
        )
        .await
        .unwrap();
    assert_eq!(
        get.call(&janet, json!({"key":"room/f", "meta":true}))
            .await
            .unwrap()["language"],
        "janet"
    );
    store.shutdown();
    // Historical rows have no language field. They must never inherit the current guest.
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    let changed = db.execute(
        "UPDATE room_env_bindings SET kind_json=json_remove(kind_json,'$.language') WHERE key='room/f'",
        [],
    ).unwrap();
    assert_eq!(changed, 1);
    drop(db);
    let (store, monty) = boot(TEST_MONTY);
    assert_eq!(
        get.call(&monty, json!({"key":"room/data", "channel":room.id}))
            .await
            .unwrap(),
        data
    );
    for meta in [false, true] {
        let err = get
            .call(
                &monty,
                json!({"key":"room/f", "meta":meta, "default":"fallback"}),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("requires janet"));
    }
    let update = json!({"name":"room/f", "source":"lambda x: x", "basedOn":first["rev"], "language":"janet"});
    let second = set_fn.call(&monty, update.clone()).await.unwrap();
    assert!(set_fn.call(&monty, update).await.is_err());
    assert_eq!(
        get.call(&monty, json!({"key":"room/f"})).await.unwrap()["language"],
        "monty"
    );
    store.shutdown();
    let (store, janet) = boot(TEST_JANET);
    let err = get
        .call(&janet, json!({"key":"room/f", "meta":true}))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("requires monty"));
    let pin = cant_protocol::daemon::RoomBindingRevision {
        key: "room/f".into(),
        revision: second["rev"].as_u64().unwrap(),
    };
    assert!(janet
        .comms
        .room_computation("author", &room.id, &pin, None, "janet")
        .is_err());
    assert_eq!(
        janet
            .comms
            .room_computation("author", &room.id, &pin, None, "monty")
            .unwrap()
            .0,
        "lambda x: x"
    );
    store.shutdown();
}

#[tokio::test]
async fn room_env_public_only_checks_the_exact_room_at_read_time() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    let open = || {
        hub.open_channel(
            "author",
            cwd,
            OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id
    };
    let id = open();
    let mut reader = test_ctx(hub.clone(), "reader", "/workspace/demo");
    reader.env.insert("CANT_ROOM_CHANNEL".into(), id.clone());
    let get = reader
        .catalog
        .get_by_api_path(&["room".into(), "get".into()])
        .unwrap();
    assert_eq!(
        get.meta().params_schema["properties"]["publicOnly"]["type"],
        "boolean"
    );
    let write = |key: &str| {
        hub.room_env_set(
            "author",
            Some(&id),
            env::RoomSetOpts {
                name: key.into(),
                kind: cant_protocol::daemon::RoomBindingKind::Value {
                    value: json!("sample"),
                },
                doc: None,
                shared: true,
                expectation: env::CasExpectation::Any,
            },
        )
        .unwrap()
    };
    write("visible");
    let read = json!({"key":"visible","publicOnly":true,"channel":id,"default":false});
    // A public room does not require membership. Only a missing binding gets the default.
    assert_eq!(get.call(&reader, read.clone()).await.unwrap(), "sample");
    let mut missing = read.clone();
    missing["key"] = json!("missing");
    assert_eq!(get.call(&reader, missing.clone()).await.unwrap(), false);
    for flag in [json!(null), json!(1), json!("true")] {
        let err = get
            .call(
                &reader,
                json!({"key":"visible","channel":id,"publicOnly":flag}),
            )
            .await
            .unwrap_err();
        assert_eq!(err.name(), "ToolArgumentError");
    }
    let denied = async |ctx: &CallContext, args| {
        let err = get.call(ctx, args).await.unwrap_err();
        assert_eq!(err.name(), "RoomEnvError");
        assert_eq!(
            err.message(),
            "Expected the exact ID of an accessible, open, unarchived public room."
        );
    };
    denied(
        &reader,
        json!({"key":"visible","publicOnly":true,"default":false}),
    )
    .await;
    for channel in [
        json!("#garden"),
        json!("garden"),
        json!(format!(" {id}")),
        json!(""),
        json!(null),
        json!(4),
        json!("ch-999"),
    ] {
        denied(
            &reader,
            json!({"key":"visible","publicOnly":true,"channel":channel,"default":false}),
        )
        .await;
    }
    hub.join_channel("reader", cwd, &id).unwrap();
    let direct = hub
        .send_to_target("author", cwd, None, "reader", "hello".into())
        .unwrap()
        .channel_id;
    denied(
        &reader,
        json!({"key":"visible","publicOnly":true,"channel":direct,"default":false}),
    )
    .await;
    let visibility = |value: &str| {
        hub.update_channel(
            None,
            None,
            serde_json::from_value(json!({"channel":id,"visibility":value})).unwrap(),
            |_| 0,
        )
        .unwrap()
    };
    assert!(hub
        .list_channels(Some("reader"), false)
        .iter()
        .any(|ch| ch.id == id && ch.visibility == ChannelVisibility::Public));
    visibility("private");
    write("hidden");
    denied(
        &reader,
        json!({"key":"hidden","meta":true,"channel":id,"publicOnly":true,"default":false}),
    )
    .await;
    denied(&reader, missing).await;
    denied(
        &test_ctx(hub.clone(), "visitor", "/workspace/demo"),
        read.clone(),
    )
    .await;
    write("hidden");
    write("visible");
    let delta = hub.take_env_delta_for_channel("reader", &id).unwrap();
    assert!(delta.contains("! stale-read: room/visible"));
    assert!(!delta.contains("! stale-read: room/hidden"));
    for args in [
        json!({"key":"hidden"}),
        json!({"key":"hidden","channel":"#garden","publicOnly":false}),
    ] {
        assert_eq!(get.call(&reader, args).await.unwrap(), "sample");
    }
    visibility("public");
    hub.archive_channel(None, &id, true).unwrap();
    denied(&reader, read.clone()).await;
    hub.archive_channel(None, &id, false).unwrap();
    hub.close_channel("author", &id, None).unwrap();
    assert_ne!(open(), id);
    denied(&reader, read).await;
}

#[tokio::test]
async fn room_env_only_janet_revision_mismatches_are_typed_conflicts() {
    use crate::language::{TEST_JANET, TEST_MONTY};
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let room = hub
        .open_private_room("author", "writer", dir.path(), None, Default::default())
        .unwrap();
    let mut ctx = test_ctx(hub.clone(), "author", dir.path().to_str().unwrap());
    let cap = |method: &str| {
        ctx.catalog
            .get_by_api_path(&["room".into(), method.into()])
            .unwrap()
    };
    let (set, set_fn) = (cap("set"), cap("setFn"));
    let write = |rev: u64| json!({"name":"room/item","value":rev,"basedOn":rev});
    set.call(&ctx, write(0)).await.unwrap();
    set.call(&ctx, write(1)).await.unwrap();
    let snapshot = || hub.room_env_snapshot(Some("author"), &room.id).unwrap();
    let before = snapshot();
    let updates = hub.subscribe_env_updates();
    for language in [TEST_MONTY, TEST_JANET] {
        ctx.set_test_language(language);
        let expected = if language.id == "janet" {
            "RoomRevisionConflict"
        } else {
            "RoomEnvError"
        };
        for rev in [0, 1] {
            let err = set.call(&ctx, write(rev)).await.unwrap_err();
            assert_eq!(err.name(), expected);
            let other = set_fn
                .call(
                    &ctx,
                    json!({"name":"room/item","source":"sample","basedOn":rev}),
                )
                .await
                .unwrap_err();
            assert_eq!(other.name(), expected);
            assert_eq!(other.message(), err.message());
        }
    }
    let err = set
        .call(&ctx, json!({"name":"room/bad/key","value":0,"basedOn":1}))
        .await
        .unwrap_err();
    assert_eq!(err.name(), "RoomEnvError");
    // Even conflict-shaped storage prose is an ordinary failure, never a retry signal.
    store.flush();
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_write BEFORE INSERT ON room_env_bindings
        BEGIN SELECT RAISE(ABORT, 'Conflict writing ''room/item'': expected r2, current is r3. Re-read before overwriting.'); END;").unwrap();
    let err = set.call(&ctx, write(2)).await.unwrap_err();
    assert_eq!(err.name(), "RoomEnvError");
    assert!(err.message().contains("Conflict writing 'room/item'"));
    assert!(updates.is_empty());
    assert_eq!(snapshot(), before);
    store.shutdown();
}

#[tokio::test]
async fn room_env_capabilities_emit_updates_track_deltas_and_fire_watches() {
    let hub = Arc::new(CommsHub::new());
    hub.touch_peer(
        "s-scout",
        Path::new("/repo/scout"),
        HarnessKind::Antigravity,
    );
    hub.touch_peer("s-rev", Path::new("/repo/rev"), HarnessKind::Antigravity);
    let _ = hub.announce(
        "s-scout",
        Path::new("/repo/scout"),
        Some("scout"),
        None,
        None,
    );
    let _ = hub.announce(
        "s-rev",
        Path::new("/repo/rev"),
        Some("reviewer"),
        None,
        None,
    );

    let room = hub
        .open_channel(
            "s-scout",
            Path::new("/repo/scout"),
            OpenChannelOpts {
                name: Some("#env-demo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    hub.join_channel("s-rev", Path::new("/repo/rev"), &room)
        .unwrap();

    let mut env_rx = hub.subscribe_env_updates();
    let mut ev_rx = hub.subscribe_events();

    let scout_ctx = test_ctx(Arc::clone(&hub), "s-scout", "/repo/scout");
    let rev_ctx = test_ctx(Arc::clone(&hub), "s-rev", "/repo/rev");

    let set_cap = scout_ctx
        .catalog
        .get_by_api_path(&["room".into(), "set".into()])
        .expect("room/set registered");
    let set_fn_cap = scout_ctx
        .catalog
        .get_by_api_path(&["room".into(), "setFn".into()])
        .expect("room/set-fn registered");
    let get_cap = rev_ctx
        .catalog
        .get_by_api_path(&["room".into(), "get".into()])
        .expect("room/get registered");
    let list_cap = rev_ctx
        .catalog
        .get_by_api_path(&["room".into(), "list".into()])
        .expect("room/list registered");
    let watch_cap = rev_ctx
        .catalog
        .get_by_api_path(&["room".into(), "watch".into()])
        .expect("room/watch registered");
    let del_cap = scout_ctx
        .catalog
        .get_by_api_path(&["room".into(), "del".into()])
        .expect("room/del registered");

    // Reviewer registers a one-shot field watch on room/verify remaining == 0.
    let w = watch_cap
        .call(
            &rev_ctx,
            json!({
                "key": "room/verify",
                "whenField": "remaining",
                "equals": 0,
                "once": true,
                "note": "all sites migrated"
            }),
        )
        .await
        .unwrap();
    assert_eq!(w["watchId"], "w-1");

    // Scout publishes a value and a source-backed function.
    let res1 = set_cap
        .call(
            &scout_ctx,
            json!({
                "name": "verify",
                "value": { "remaining": 2, "ok": false },
                "shared": true,
                "doc": "migration progress"
            }),
        )
        .await
        .unwrap();
    assert_eq!(res1["key"], "room/verify");
    assert_eq!(res1["rev"], 1);
    assert!(matches!(
        env_rx.try_recv().unwrap().1,
        DaemonEvent::RoomEnvUpdated { rev: 1, .. }
    ));
    // remaining == 2 did not trigger the watch.
    assert!(ev_rx.try_recv().is_err());

    let fn_res = set_fn_cap
        .call(
            &scout_ctx,
            json!({
                "name": "double",
                "source": "(lambda (x) (* x 2))",
                "params": ["x"]
            }),
        )
        .await
        .unwrap();
    assert_eq!(fn_res["key"], "scout/double");
    assert_eq!(fn_res["rev"], 2);
    let _ = env_rx.try_recv().unwrap();

    // Reviewer sees delta, reads room/verify@r1, and lists bindings.
    let delta1 = hub.take_env_delta_for_session("s-rev").unwrap();
    assert!(delta1.contains("room/verify"));
    assert!(delta1.contains("scout/double"));
    let val = get_cap
        .call(&rev_ctx, json!({ "key": "verify" }))
        .await
        .unwrap();
    assert_eq!(val["remaining"], 2);
    let manifest = list_cap.call(&rev_ctx, json!({})).await.unwrap();
    assert_eq!(manifest["bindings"].as_array().unwrap().len(), 2);

    // Scout updates room/verify to remaining == 0 with basedOn=1 -> triggers watch & stale-read!
    let res3 = set_cap
        .call(
            &scout_ctx,
            json!({
                "name": "room/verify",
                "value": { "remaining": 0, "ok": true },
                "basedOn": 1
            }),
        )
        .await
        .unwrap();
    assert_eq!(res3["rev"], 3);
    let _ = env_rx.try_recv().unwrap();

    let (target_sid, triggered) = ev_rx.try_recv().unwrap();
    assert_eq!(target_sid, "s-rev");
    match triggered {
        DaemonEvent::RoomWatchTriggered {
            watch_id,
            change,
            note,
            ..
        } => {
            assert_eq!(watch_id, "w-1");
            assert_eq!(change.key, "room/verify");
            assert_eq!(note.as_deref(), Some("all sites migrated"));
        }
        other => panic!("expected RoomWatchTriggered, got {other:?}"),
    }

    let delta2 = hub.take_env_delta_for_session("s-rev").unwrap();
    assert!(delta2.contains("! stale-read: room/verify (r1 → r3 by scout)"));

    // Scout deletes scout/double cleanly.
    let del_res = del_cap
        .call(&scout_ctx, json!({ "key": "double" }))
        .await
        .unwrap();
    assert_eq!(del_res["op"], "removed");
    let snap = hub.room_env_snapshot(Some("s-rev"), "#env-demo").unwrap();
    assert_eq!(snap.bindings.len(), 1);

    // room/get #:default returns fallback for absent keys (including null/false),
    // returns live value when present, and still errors on invalid keys or unknown channels.
    assert_eq!(
        get_cap
            .call(&rev_ctx, json!({ "key": "scout/status", "default": false }))
            .await
            .unwrap(),
        json!(false)
    );
    assert_eq!(
        get_cap
            .call(&rev_ctx, json!({ "key": "scout/status", "default": null }))
            .await
            .unwrap(),
        json!(null)
    );
    assert_eq!(
        get_cap
            .call(
                &rev_ctx,
                json!({ "key": "room/verify", "default": "unused" })
            )
            .await
            .unwrap()["remaining"],
        json!(0)
    );
    assert!(
        get_cap
            .call(&rev_ctx, json!({ "key": "scout/status" }))
            .await
            .is_err(),
        "missing key without default must still error"
    );
    assert!(
        get_cap
            .call(&rev_ctx, json!({ "key": "", "default": null }))
            .await
            .is_err(),
        "invalid empty key must error even with default"
    );
    assert!(
        get_cap
            .call(
                &rev_ctx,
                json!({ "key": "scout/status", "channel": "#no-such-room", "default": null })
            )
            .await
            .is_err(),
        "unknown channel must error even with default"
    );
}

#[test]
fn malformed_and_null_origins_preserve_rooms_and_allocator_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(store.clone());
    let open = |hub: &CommsHub, name: &str| {
        hub.open_channel(
            "cli",
            dir.path(),
            OpenChannelOpts {
                name: Some(name.into()),
                group: Some(name.into()),
                message: Some(format!("hello {name}")),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
    };
    let rooms = [open(&hub, "apple"), open(&hub, "daisy")];
    // Keep the high-water mark distinct from the largest surviving room ID.
    store.commit(StoreOp::SetNextChannelNum(8)).unwrap();
    store.shutdown();
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    for (room, raw) in rooms.iter().zip(["{broken", "  null  "]) {
        assert_eq!(
            db.execute(
                "UPDATE channel_messages SET origin_json=?1 WHERE channel_id=?2",
                (raw, &room.id),
            )
            .unwrap(),
            1
        );
    }
    drop(db);

    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let restored = CommsHub::with_store(store.clone());
    for room in rooms {
        let (summary, messages) = restored.peek_channel(None, &room.id, 10).unwrap();
        assert_eq!(summary.id, room.id);
        assert!(summary.hub);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].body, format!("hello {}", room.name.unwrap()));
        assert!(messages[0].origin.is_none());
    }
    assert_eq!(open(&restored, "mint").id, "ch-9");
    store.shutdown();
}

#[test]
fn hub_transfers_commit_before_broadcast_and_cover_both_groups() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(store.clone());
    let open = |name: &str, group: &str| {
        hub.open_channel(
            "cli",
            dir.path(),
            OpenChannelOpts {
                name: Some(name.into()),
                group: Some(group.into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
    };
    let a = open("apple", "Fruit");
    let b = open("berry", "Fruit");
    let c = open("cherry", "Fruit");
    let d = open("daisy", "Flowers");
    assert!(a.hub && !b.hub && !c.hub && d.hub);
    let patch = |args| hub.update_channel(None, None, serde_json::from_value(args).unwrap(), |_| 0);
    let is_hub = |id: &str| hub.channel_summary(None, id).unwrap().hub;
    let mut events = hub.subscribe_channel_updates();
    let mut changed = |expected: &[&str]| {
        let mut ids = BTreeSet::new();
        while let Ok((id, message)) = events.try_recv() {
            assert!(message.is_none() && ids.insert(id));
        }
        assert_eq!(ids, expected.iter().map(|id| id.to_string()).collect());
    };
    assert!(patch(json!({"channel":d.id,"hub":false})).is_err());
    changed(&[]);
    assert!(patch(json!({"channel":c.id,"hub":true})).unwrap().hub);
    changed(&[&a.id, &c.id]);
    assert!(!is_hub(&a.id));
    assert!(!patch(json!({"channel":c.id,"hub":false})).unwrap().hub);
    changed(&[&a.id, &c.id]);
    assert!(is_hub(&a.id));

    // The destination incumbent must be demoted before the move. A failed
    // replacement in the old group must roll back all three writes.
    let db = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_successor BEFORE UPDATE OF is_hub ON channels
        WHEN NEW.name='berry' AND NEW.is_hub=1 BEGIN SELECT RAISE(ABORT, 'rejected'); END;",
    )
    .unwrap();
    let movement = json!({"channel":a.id,"group":"Flowers","hub":true});
    assert!(patch(movement.clone()).unwrap_err().contains("rejected"));
    changed(&[]);
    for view in [&hub, &CommsHub::with_store(store.clone())] {
        let apple = view.channel_summary(None, &a.id).unwrap();
        assert!(apple.hub && apple.group == a.group);
        assert!(view.channel_summary(None, &d.id).unwrap().hub);
    }
    db.execute_batch("DROP TRIGGER reject_successor").unwrap();
    assert!(patch(movement).unwrap().hub);
    changed(&[&a.id, &b.id, &d.id]);
    assert!(is_hub(&b.id) && !is_hub(&d.id));
    assert!(!patch(json!({"channel":a.id,"group":null})).unwrap().hub);
    changed(&[&a.id, &d.id]);
    assert!(is_hub(&d.id));
    assert!(!hub.archive_channel(None, &b.id, true).unwrap().hub);
    changed(&[&b.id, &c.id]);
    assert!(is_hub(&c.id));
    assert!(patch(json!({"channel":b.id,"hub":true})).is_err());
    assert!(!hub.archive_channel(None, &b.id, false).unwrap().hub);
    changed(&[&b.id]);
    assert!(!hub.close_channel("cli", &c.id, None).unwrap().hub);
    changed(&[&b.id, &c.id]);
    assert!(is_hub(&b.id));
    hub.archive_channel(None, &b.id, true).unwrap();
    assert!(hub.archive_channel(None, &b.id, false).unwrap().hub);
    let restored = CommsHub::with_store(store.clone());
    for room in [&a, &b, &c, &d] {
        assert_eq!(
            restored.channel_summary(None, &room.id).unwrap().hub,
            is_hub(&room.id)
        );
    }
    store.shutdown();
}

#[tokio::test]
async fn channel_update_failed_watch_revocation_rolls_back_the_entire_patch() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let room = hub
        .open_channel(
            "cli",
            dir.path(),
            OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.room_env_watch(
        "visitor",
        Some(&room.id),
        "*",
        env::RoomWatchFilter::AnyChange,
        false,
        None,
    )
    .unwrap();
    store.flush();
    // Fail the second statement, after the channel upsert has already run.
    let conn = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_revoke BEFORE DELETE ON room_env_watches
        BEGIN SELECT RAISE(ABORT, 'watch deletion rejected'); END;",
    )
    .unwrap();
    let events = hub.subscribe_channel_updates();
    let mgr = Arc::new(crate::sessions::SessionManager::new(hub.clone()));
    let err = mgr
        .update_channel(
            None,
            ChannelUpdate {
                group: None,
                hub: None,
                channel: room.id.clone(),
                name: Some("grove".into()),
                topic: Some("draft".into()),
                pinned: Some(true),
                visibility: Some(ChannelVisibility::Private),
                ephemeral: None,
            },
        )
        .await
        .unwrap_err();
    assert!(err.contains("watch deletion rejected"), "{err}");
    assert!(events.is_empty());
    let check = |hub: &CommsHub| {
        assert!(hub.peek_channel(None, "#grove", 1).is_err());
        let current = hub.peek_channel(Some("visitor"), "#garden", 1).unwrap().0;
        assert_eq!(current.id, room.id);
        assert_eq!(current.visibility, ChannelVisibility::Public);
        assert!(!current.pinned && current.topic.is_none());
        let (_, watches) = hub.room_env_watches("visitor", Some(&room.id)).unwrap();
        assert_eq!(watches.len(), 1);
        assert_eq!(watches[0].watcher_session_id, "visitor");
    };
    check(&hub);
    check(&CommsHub::with_store(store.clone()));
    store.shutdown();
}

#[tokio::test]
async fn channel_update_rejects_invalid_patches_atomically() {
    let hub = Arc::new(CommsHub::new());
    let ctx = test_ctx(hub.clone(), "cli", "/workspace/demo");
    let update = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "update".into()])
        .unwrap();
    let open = |name: &str| {
        hub.open_channel(
            "cli",
            &ctx.cwd,
            OpenChannelOpts {
                name: Some(name.into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
    };
    let room = open("garden");
    let taken = open("orchard");
    let mut events = hub.subscribe_channel_updates();
    for args in [
        json!({"channel":room.id}),
        json!({"channel":room.id,"hub":true}),
        json!({"channel":room.id,"group":"   ","pinned":true}),
        json!({"channel":room.id,"group":"  #room"}),
        json!({"channel":room.id,"group":"bad\n"}),
        json!({"channel":room.id,"group":"x".repeat(49)}),
        json!({"channel":room.id, "name":"###", "pinned":true}),
        json!({"channel":room.id, "visibility":"hidden", "pinned":true}),
        json!({"channel":room.id, "pinned":"false", "name":"moved"}),
        json!({"channel":room.id, "name":"#Orchard", "pinned":true, "topic":"new", "visibility":"private"}),
    ] {
        assert!(update.call(&ctx, args.clone()).await.is_err(), "{args}");
    }
    assert!(events.try_recv().is_err());
    let current = hub.peek_channel(None, "#garden", 1).unwrap().0;
    assert_eq!(json!(current), json!(room));
    assert_eq!(
        hub.peek_channel(None, "#orchard", 1).unwrap().0.id,
        taken.id
    );
    hub.close_channel("cli", &room.id, None).unwrap();
    hub.touch_peer("guest", &ctx.cwd, HarnessKind::Pi);
    let dm = hub
        .open_channel(
            "cli",
            &ctx.cwd,
            OpenChannelOpts {
                to: Some("guest".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    for channel in [room.id, dm.id] {
        assert!(update
            .call(&ctx, json!({"channel":channel,"pinned":true,"hub":true}))
            .await
            .is_err());
    }
}

fn rename(
    hub: &CommsHub,
    caller: &str,
    channel: &str,
    name: &str,
) -> Result<ChannelSummary, String> {
    let update = serde_json::from_value(json!({"channel":channel, "name":name})).unwrap();
    hub.update_channel(Some(caller), None, update, |_| 0)
}

#[test]
fn rename_channel_updates_lookup_and_rejects_collisions() {
    let hub = CommsHub::new();
    hub.touch_peer("alice", Path::new("/repo"), HarnessKind::Cli);
    let room_a = hub
        .open_channel(
            "alice",
            Path::new("/repo"),
            OpenChannelOpts {
                name: Some("alpha".into()),
                ..Default::default()
            },
        )
        .unwrap();
    let _room_b = hub
        .open_channel(
            "alice",
            Path::new("/repo"),
            OpenChannelOpts {
                name: Some("beta".into()),
                ..Default::default()
            },
        )
        .unwrap();

    let renamed = rename(&hub, "alice", &room_a.channel.id, "#gamma").unwrap();
    assert_eq!(renamed.name.as_deref(), Some("gamma"));

    // New name resolves; old name no longer resolves.
    let (resolved, _) = hub.peek_channel(Some("alice"), "#gamma", 10).unwrap();
    assert_eq!(resolved.id, room_a.channel.id);
    assert!(hub.peek_channel(Some("alice"), "#alpha", 10).is_err());

    // Collision with an existing open room is rejected.
    let err = rename(&hub, "alice", &room_a.channel.id, "beta").unwrap_err();
    assert!(err.contains("already exists"), "unexpected error: {err}");
}

#[tokio::test]
async fn room_watch_in_filter_matches_handoff_statuses_and_validates_args() {
    let hub = Arc::new(CommsHub::new());
    hub.announce(
        "s-steward",
        Path::new("/workspace/demo"),
        Some("steward"),
        None,
        None,
    )
    .unwrap();
    hub.announce(
        "s-peer",
        Path::new("/workspace/demo"),
        Some("peer"),
        None,
        None,
    )
    .unwrap();
    let opened = hub
        .open_channel(
            "s-steward",
            Path::new("/workspace/demo"),
            OpenChannelOpts {
                name: Some("handoff".into()),
                ..Default::default()
            },
        )
        .unwrap();
    hub.join_channel("s-peer", Path::new("/workspace/demo"), "#handoff")
        .unwrap();

    let steward_ctx = test_ctx(Arc::clone(&hub), "s-steward", "/workspace/demo");
    let peer_ctx = test_ctx(Arc::clone(&hub), "s-peer", "/workspace/demo");
    let watch_cap = steward_ctx
        .catalog
        .get_by_api_path(&["room".into(), "watch".into()])
        .expect("room/watch registered");
    let set_cap = peer_ctx
        .catalog
        .get_by_api_path(&["room".into(), "set".into()])
        .expect("room/set registered");

    // Validation errors: empty list, non-list, combining equals+in, whenField alone.
    assert!(watch_cap
        .call(
            &steward_ctx,
            json!({ "key": "peer/status", "whenField": "status", "in": [] }),
        )
        .await
        .is_err());
    assert!(watch_cap
        .call(
            &steward_ctx,
            json!({ "key": "peer/status", "whenField": "status", "in": "done" }),
        )
        .await
        .is_err());
    assert!(watch_cap
        .call(
            &steward_ctx,
            json!({
                "key": "peer/status",
                "whenField": "status",
                "equals": "done",
                "in": ["done"]
            }),
        )
        .await
        .is_err());
    assert!(watch_cap
        .call(
            &steward_ctx,
            json!({ "key": "peer/status", "whenField": "status" }),
        )
        .await
        .is_err());

    let mut ev_rx = hub.subscribe_events();
    let w = watch_cap
        .call(
            &steward_ctx,
            json!({
                "key": "peer/status",
                "whenField": "status",
                "in": ["done", "blocked", "proposal", "question"],
                "once": true,
                "note": "review peer handoff",
                "channel": opened.channel.id,
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        w["filter"],
        ".status in [\"done\", \"blocked\", \"proposal\", \"question\"]"
    );

    // Active status does NOT wake steward.
    set_cap
        .call(
            &peer_ctx,
            json!({
                "name": "status",
                "value": { "status": "active", "summary": "working" },
                "channel": opened.channel.id,
            }),
        )
        .await
        .unwrap();
    assert!(ev_rx.try_recv().is_err());

    // Question status wakes steward and auto-removes because once=true.
    set_cap
        .call(
            &peer_ctx,
            json!({
                "name": "status",
                "value": { "status": "question", "summary": "confirm API" },
                "channel": opened.channel.id,
            }),
        )
        .await
        .unwrap();
    let (recipient, ev) = ev_rx.try_recv().expect("watch should fire");
    assert_eq!(recipient, "s-steward");
    assert!(matches!(
        ev,
        DaemonEvent::RoomWatchTriggered {
            note: Some(ref n),
            ..
        } if n == "review peer handoff"
    ));
}

#[test]
fn handles_are_unique_per_room_and_multi_room_joins_are_guarded() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/lobby");
    let alpha = hub
        .open_channel(
            "human",
            cwd,
            OpenChannelOpts {
                name: Some("alpha".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let beta = hub
        .open_channel(
            "human",
            cwd,
            OpenChannelOpts {
                name: Some("beta".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    // Each room gets its own @steward.
    hub.claim_handle("s-alpha", cwd, "steward", HandleScope::Room("#alpha"))
        .unwrap();
    hub.join_channel("s-alpha", cwd, "#alpha").unwrap();
    hub.claim_handle("s-beta", cwd, "steward", HandleScope::Room("#beta"))
        .unwrap();
    hub.join_channel("s-beta", cwd, "#beta").unwrap();

    // A second live @steward in the same room is rejected, both up front and on join.
    let err = hub
        .claim_handle("s-dup", cwd, "steward", HandleScope::Room("#alpha"))
        .unwrap_err();
    assert!(err.contains("in #alpha"), "{err}");
    hub.announce("s-dup", cwd, Some("steward"), None, None)
        .expect("unattached pool is separate from rooms");
    let err = hub.join_channel("s-dup", cwd, &alpha).unwrap_err();
    assert!(err.contains("already in use"), "{err}");

    // A multi-room agent joins both rooms, but not one that already has its handle.
    hub.claim_handle("s-scout", cwd, "scout", HandleScope::Room(&alpha))
        .unwrap();
    hub.join_channel("s-scout", cwd, &alpha).unwrap();
    hub.join_channel("s-scout", cwd, &beta).unwrap();
    let err = hub
        .announce("s-scout", cwd, Some("steward"), None, None)
        .unwrap_err();
    assert!(err.contains("already in use"), "{err}");
    hub.open_channel(
        "human",
        cwd,
        OpenChannelOpts {
            name: Some("gamma".into()),
            ..Default::default()
        },
    )
    .unwrap();
    hub.claim_handle("s-scout-2", cwd, "scout", HandleScope::Room("#gamma"))
        .unwrap();
    hub.join_channel("s-scout-2", cwd, "#gamma").unwrap();
    assert!(hub.join_channel("s-scout", cwd, "#gamma").is_err());
    hub.join_channel("s-scout", cwd, &beta)
        .expect("rejoining a room it already belongs to is a no-op");

    // An auto-derived handle is renamed on join instead of rejected.
    let auto = hub.touch_peer("s-auto", Path::new("/other/demo"), HarnessKind::Pi);
    assert_eq!(auto.handle, "demo");
    hub.claim_handle("s-demo", cwd, "demo", HandleScope::Room(&alpha))
        .unwrap();
    hub.join_channel("s-demo", cwd, &alpha).unwrap();
    hub.join_channel("s-auto", cwd, &alpha).unwrap();
    assert_ne!(hub.peer_me("s-auto", cwd).handle, "demo");
}

#[test]
fn resolve_peer_supports_handle_at_room_and_reports_cross_room_ambiguity() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    for room in ["alpha", "beta"] {
        hub.open_channel(
            "human",
            cwd,
            OpenChannelOpts {
                name: Some(room.into()),
                ..Default::default()
            },
        )
        .unwrap();
    }
    let beta = hub
        .list_channels(None, false)
        .into_iter()
        .find(|c| c.name.as_deref() == Some("beta"))
        .unwrap()
        .id;
    for (sid, room) in [("s-alpha", "#alpha"), ("s-beta", "#beta")] {
        hub.claim_handle(sid, cwd, "steward", HandleScope::Room(room))
            .unwrap();
        hub.join_channel(sid, cwd, room).unwrap();
    }
    hub.announce("s-ui", cwd, Some("ui"), None, None).unwrap();

    let inner = hub.inner.lock().unwrap();
    let resolve =
        |target: &str| resolve_peer_locked(&inner, "viewer", target, now_ms(), hub.stale_after_ms);
    assert_eq!(resolve("ui").unwrap(), "s-ui");
    assert_eq!(resolve("@ui").unwrap(), "s-ui");
    assert_eq!(resolve("s-beta").unwrap(), "s-beta");
    assert_eq!(resolve("steward@alpha").unwrap(), "s-alpha");
    assert_eq!(resolve("steward@#beta").unwrap(), "s-beta");
    assert_eq!(resolve(&format!("steward@{beta}")).unwrap(), "s-beta");
    assert!(resolve("ui@alpha").unwrap_err().contains("#alpha"));
    assert!(resolve("steward@nowhere").is_err());
    let err = resolve("steward").unwrap_err();
    assert!(
        err.contains("steward@#alpha") && err.contains("steward@#beta"),
        "{err}"
    );
}

#[tokio::test]
async fn private_room_checks_membership_before_lookup_mutation_and_worker_admission() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    let create = |name| hub.open_private_room("owner", "editor", cwd, name, RoomPrompts::default());
    let room = create(Some("Project Green")).unwrap();
    assert_eq!(room.visibility, ChannelVisibility::Private);
    assert_eq!(room.workspaces[0].path, "/workspace/demo");
    assert!(create(Some("#project-green")).is_err());
    assert!(room.last_activity_ms > 0);
    let sid = "kea-impostor";
    assert!(hub.start_reply(sid, &room.id).is_none());
    hub.announce(sid, cwd, Some("editor"), None, None).unwrap();
    let ctx = test_ctx(Arc::clone(&hub), sid, "/workspace/demo");
    let peer_list = ctx
        .catalog
        .get_by_api_path(&["peers".into(), "list".into()])
        .unwrap();
    let peers = peer_list.call(&ctx, json!({"all":true})).await.unwrap();
    assert_eq!(peers.as_array().unwrap().len(), 1);
    assert_eq!(peers[0]["id"], sid);
    assert!(hub.list_channels(Some(sid), true).is_empty());
    for target in ["owner", "editor@#project-green"] {
        assert!(hub
            .open_channel(
                sid,
                cwd,
                OpenChannelOpts {
                    to: Some(target.into()),
                    ..Default::default()
                }
            )
            .is_err());
    }
    for caller in [sid, "owner"] {
        assert!(hub
            .open_channel(
                caller,
                cwd,
                OpenChannelOpts {
                    name: room.name.clone(),
                    members: vec![sid.into()],
                    ..Default::default()
                }
            )
            .is_err());
        let arg = ChannelArg::Refs(vec!["unused".into(), "#project-green".into()]);
        assert!(hub
            .attach_worker_to_channels(caller, cwd, "worker", "helper", cwd, &arg)
            .is_err());
    }
    hub.send_message("owner", cwd, &room.id, "design notes".into())
        .unwrap();
    for ch in [&*room.id, "#project-green", "project-green"] {
        assert!(hub.join_channel(sid, cwd, ch).is_err());
        assert!(hub.read_channel(Some(sid), ch, false, 50).is_err());
        assert!(hub
            .wait_for_messages(sid, cwd, Some(ch), Duration::ZERO)
            .await
            .is_err());
        assert!(hub.send_message(sid, cwd, ch, "test".into()).is_err());
        assert!(hub
            .add_workspace(Some(sid), ch, "/workspace/other", None)
            .is_err());
        assert!(hub.pin_channel(Some(sid), ch, true).is_err());
        assert!(hub.archive_channel(Some(sid), ch, true).is_err());
        assert!(rename(&hub, sid, ch, "renamed").is_err());
        assert!(hub.close_channel(sid, ch, None).is_err());
        assert!(hub.room_env_snapshot(Some(sid), ch).is_err());
        assert!(hub
            .room_env_get(sid, Some(ch), "room/goal", "janet")
            .is_err());
        assert!(hub.room_env_history(sid, Some(ch), 5).is_err());
        assert!(hub
            .room_env_watch(
                sid,
                Some(ch),
                "*",
                env::RoomWatchFilter::AnyChange,
                false,
                None
            )
            .is_err());
        let set = ctx
            .catalog
            .get_by_api_path(&["room".into(), "set".into()])
            .unwrap();
        assert!(set
            .call(&ctx, json!({"channel":ch,"name":"goal","value":1}))
            .await
            .is_err());
    }
    assert!(hub.drain_notices(sid).is_empty());
    assert!(hub.take_env_delta_for_channel(sid, &room.id).is_none());
    assert_eq!(hub.list_channels(Some("owner"), true).len(), 1);
    let (summary, history) = hub.peek_channel(Some("owner"), &room.id, 5).unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(summary.member_ids, ["owner"]);
    assert_eq!(summary.last_activity_ms, history[0].timestamp_ms);
    assert_ne!(create(None).unwrap().name, create(None).unwrap().name);
}

#[test]
fn private_room_owner_and_invitation_survive_detach_and_store_reload() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(Arc::clone(&store));
    let room = hub
        .open_private_room("owner", "editor", dir.path(), None, RoomPrompts::default())
        .unwrap();
    hub.bind_new_session(
        "peer",
        dir.path(),
        HarnessKind::Pi,
        Some("reviewer"),
        &room.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.detach_peer("peer");
    hub.detach_peer("owner");
    hub.pin_channel(Some("owner"), &room.id, true).unwrap();
    hub.archive_channel(Some("owner"), &room.id, true).unwrap();
    store.flush();
    store.shutdown();
    drop(hub);
    drop(store);
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(Arc::clone(&store));
    assert!(hub.list_channels(Some("stranger"), true).is_empty());
    for id in ["owner", "peer"] {
        let reopened = hub.channel_summary(Some(id), &room.id).unwrap();
        assert!(reopened.pinned && reopened.archived_at.is_some());
        assert_eq!(reopened.visibility, ChannelVisibility::Private);
        assert_eq!(reopened.last_activity_ms, room.last_activity_ms);
    }
    hub.remove_peer("peer");
    assert!(!hub.can_access_channel(Some("peer"), &room.id));
    store.shutdown();
}

#[tokio::test]
async fn private_room_ui_requires_aware_adapter_and_sends_trusted_context_id() {
    use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};
    let hub = crate::adapter::AdapterHub::new();
    let ctx = test_ctx(Arc::new(CommsHub::new()), "viewer", "/workspace/demo");
    let spec = ExternalCapabilitySpec {
        tool_name: "ui/read-pane".into(),
        api_path: vec!["ui".into(), "readPane".into()],
        description: "Read pane".into(),
        params_schema: json!({}),
        result_schema: json!({}),
        positional: None,
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (legacy, rejected) = hub.attach(
        "legacy".into(),
        "owner".into(),
        AdapterScope::Global,
        false,
        None,
        vec![spec.clone()],
        tx.clone(),
    );
    assert_eq!(rejected.len(), 1);
    assert_eq!(legacy.set_capabilities(vec![spec.clone()]).len(), 1);
    assert!(hub.capabilities_for_session(&ctx.session_id).is_empty());
    let (adapter, rejected) = hub.attach(
        "desktop".into(),
        "owner".into(),
        AdapterScope::Global,
        true,
        None,
        vec![spec],
        tx,
    );
    assert!(rejected.is_empty());
    let cap = hub.capabilities_for_session(&ctx.session_id).pop().unwrap();
    let call = cap.call(&ctx, json!({"caller_session_id":"owner"}));
    let receive = async {
        let Some(cant_protocol::daemon::WsServerFrame::InvokeCapability {
            caller_session_id,
            call_id,
            ..
        }) = rx.recv().await
        else {
            panic!("expected a call")
        };
        assert_eq!(caller_session_id.as_deref(), Some("viewer"));
        adapter.resolve_result(&call_id, true, None, None);
    };
    let (result, ()) = tokio::join!(call, receive);
    result.unwrap();
}

#[test]
fn private_room_does_not_break_owner_routing_in_other_rooms() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    hub.open_channel(
        "owner",
        cwd,
        OpenChannelOpts {
            name: Some("public".into()),
            ..Default::default()
        },
    )
    .unwrap();
    hub.open_private_room(
        "owner",
        "editor",
        cwd,
        Some("draft"),
        RoomPrompts::default(),
    )
    .unwrap();
    hub.announce("owner", cwd, None, Some("draft topic"), None)
        .unwrap();
    let viewer = Some("viewer");
    let peers = hub.visible_peers(viewer, Some("editor"), None, false);
    assert_eq!(peers.len(), 1);
    assert!(peers[0].cwd.is_empty() && peers[0].topic.is_none());
    assert!(hub
        .visible_peers(viewer, Some("draft topic"), None, false)
        .is_empty());
    let inner = hub.inner.lock().unwrap();
    let resolve =
        |target| resolve_peer_locked(&inner, "viewer", target, now_ms(), hub.stale_after_ms);
    assert_eq!(resolve("editor").unwrap(), "owner");
    assert_eq!(resolve("editor@#public").unwrap(), "owner");
    assert!(resolve("editor@#draft").is_err());
}

#[tokio::test]
async fn legacy_history_is_paged_but_never_delivered() {
    use cant_protocol::conversation::{Request, Response, Role};
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    StateStore::open(&cfg).unwrap().0.shutdown();
    rusqlite::Connection::open(dir.path().join("cant.db")).unwrap().execute_batch(r#"
        INSERT INTO channels(id, kind, private, members_json, next_seq, created_at, updated_at)
        VALUES ('ch-1','room',1,'["owner","worker"]',2,100,101);
        INSERT INTO sessions(id, channel_id, driver, cwd, status, resume_mode, created_at, updated_at)
        VALUES ('worker','ch-1','pi','/workspace/demo','hibernated','native',100,101);
        INSERT INTO conversation_imports VALUES ('request','intent','source',1,'sample','ch-1','worker',1,2);
        INSERT INTO channel_messages(channel_id, seq, from_id, from_handle, body, timestamp_ms, history_json)
        VALUES ('ch-1',1,'source','author','@worker earlier note',100,'{"importId":"sample","role":"user","timestampKnown":true}'),
               ('ch-1',2,'reply','helper','Earlier reply',0,'{"importId":"sample","role":"assistant","timestampKnown":false}');
    "#).unwrap();
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none());
    let session = store
        .load_sessions_snapshot()
        .unwrap()
        .sessions
        .pop()
        .unwrap();
    assert_eq!(session.imported_through, Some(2));
    assert_eq!(
        session.row.summary.resume_mode,
        Some(cant_protocol::daemon::ResumeMode::Native)
    );
    let store = Arc::new(store);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let page = |caller, before_seq| {
        hub.history_page(
            caller,
            "reader",
            Request::HistoryPage {
                channel_id: "ch-1".into(),
                before_seq,
                limit: 1,
            },
        )
    };
    assert!(page("outsider", None).is_err());
    let Response::HistoryPage {
        messages,
        next_before_seq,
    } = page("owner", None).unwrap();
    assert_eq!(next_before_seq, Some(2));
    assert_eq!(messages[0].from_handle, "helper");
    let origin = messages[0].history.as_ref().unwrap();
    assert_eq!(origin.role, Role::Assistant);
    assert!(!origin.timestamp_known);
    let Response::HistoryPage {
        messages,
        next_before_seq,
    } = page("owner", next_before_seq).unwrap();
    assert_eq!(next_before_seq, None);
    assert_eq!(messages[0].history.as_ref().unwrap().import_id, "sample");
    let (summary, unread) = hub.read_channel(Some("worker"), "ch-1", true, 10).unwrap();
    assert_eq!(summary.unread, 0);
    assert!(unread.is_empty());
    assert!(hub.drain_notices("worker").is_empty());
    assert!(hub
        .wait_for_messages("worker", dir.path(), Some("ch-1"), Duration::ZERO)
        .await
        .unwrap()
        .messages
        .is_empty());
    store.shutdown();
}

#[tokio::test]
async fn wait_and_push_reachability_respect_room_scope_and_wildcards() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    let room = |name: &str| {
        let id = hub
            .open_channel(
                "sender",
                cwd,
                OpenChannelOpts {
                    name: Some(name.into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        hub.join_channel("reader", cwd, &id).unwrap();
        id
    };
    let a = room("orchard");
    let b = room("grove");
    let check = |room: &str, transport, delivery| {
        let sent = hub
            .send_message("sender", cwd, room, "update".into())
            .unwrap();
        let report = &sent.deliveries[0];
        assert_eq!(report.transport, transport);
        assert_eq!(report.delivery, DeliveryOutcome::Unmanaged(delivery));
    };
    for scoped in [true, false] {
        let wait = hub.wait_for_messages(
            "reader",
            cwd,
            scoped.then_some("#orchard"),
            Duration::from_secs(2),
        );
        tokio::pin!(wait);
        tokio::select! { biased; _ = &mut wait => panic!("no message yet"), _ = tokio::task::yield_now() => {} }
        if scoped {
            check(&b, TransportHint::Idle, UnmanagedDelivery::Queued);
        } else {
            check(&b, TransportHint::Listening, UnmanagedDelivery::Woken);
        }
        check(&a, TransportHint::Listening, UnmanagedDelivery::Woken);
        assert!(!wait.await.unwrap().timed_out);
        let _guard = hub.acquire_push("reader", scoped.then_some(&a));
        if scoped {
            check(&b, TransportHint::Idle, UnmanagedDelivery::Queued);
        } else {
            check(&b, TransportHint::Push, UnmanagedDelivery::Pushed);
        }
        check(&a, TransportHint::Push, UnmanagedDelivery::Pushed);
        for room in [&a, &b] {
            hub.read_channel(Some("reader"), room, false, 20).unwrap();
        }
    }
}

#[test]
fn watches_reject_direct_archived_and_closed_sources() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    hub.peer_me("reader", cwd);
    let direct = hub
        .send_to_target("sender", cwd, None, "reader", "hello".into())
        .unwrap()
        .channel_id;
    let room = hub
        .open_channel(
            "sender",
            cwd,
            OpenChannelOpts {
                name: Some("orchard".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let reject = |id: &str| {
        let err = hub
            .room_env_watch(
                "sender",
                Some(id),
                "*",
                env::RoomWatchFilter::AnyChange,
                true,
                None,
            )
            .unwrap_err();
        assert!(err.contains("open, unarchived room"), "{err}");
    };
    reject(&direct);
    hub.archive_channel(None, &room, true).unwrap();
    reject(&room);
    hub.archive_channel(None, &room, false).unwrap();
    hub.close_channel("sender", &room, None).unwrap();
    reject(&room);
}

fn sample_prompts(tag: &str) -> RoomPrompts {
    RoomPrompts {
        common: Some(format!("{tag} common")),
        steward: Some(format!("{tag} steward")),
        peer: Some(format!("{tag} peer")),
    }
}

#[test]
fn new_rooms_inherit_prompts_from_group_hub_or_bound_room() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    let orchard_prompts = sample_prompts("orchard");
    let harbor_prompts = sample_prompts("harbor");
    let explicit_prompts = sample_prompts("explicit");

    // Hub in group "orchard" with prompts.
    let orchard_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("orchard-hub".into()),
                group: Some("orchard".into()),
                prompts: Some(orchard_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(orchard_hub.hub);
    assert_eq!(orchard_hub.prompts.as_ref(), Some(&orchard_prompts));

    // Caller bound to an active room in group "harbor" with different prompts.
    let harbor_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("harbor-hub".into()),
                group: Some("harbor".into()),
                prompts: Some(harbor_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.bind_new_session(
        "steward-harbor",
        cwd,
        HarnessKind::Pi,
        Some("steward"),
        &harbor_hub.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("steward-harbor", Some(&harbor_hub.id));

    // Priority (a) beats (b): opening a room in "orchard" (even with surrounding whitespace)
    // inherits orchard's Hub prompts, not the caller's harbor prompts.
    let in_orchard = hub
        .open_channel(
            "steward-harbor",
            cwd,
            OpenChannelOpts {
                name: Some("pruning".into()),
                group: Some("  orchard  ".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(in_orchard.group.as_deref(), Some("orchard"));
    assert_eq!(in_orchard.prompts.as_ref(), Some(&orchard_prompts));

    // Private room in "orchard" with empty/whitespace-only explicit prompts also inherits Hub prompts.
    let private_in_orchard = hub
        .create_private_room(
            "steward-harbor",
            "steward",
            cwd,
            PrivateRoomOpts {
                name: Some("private-orchard".into()),
                group: Some("orchard".into()),
                prompts: RoomPrompts {
                    common: Some("   ".into()),
                    steward: None,
                    peer: None,
                },
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(private_in_orchard.prompts.as_ref(), Some(&orchard_prompts));

    // Explicit prompts always take precedence on public and private rooms.
    let explicit_pub = hub
        .open_channel(
            "steward-harbor",
            cwd,
            OpenChannelOpts {
                name: Some("explicit-pub".into()),
                group: Some("orchard".into()),
                prompts: Some(explicit_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(explicit_pub.prompts.as_ref(), Some(&explicit_prompts));

    let explicit_priv = hub
        .create_private_room(
            "steward-harbor",
            "steward",
            cwd,
            PrivateRoomOpts {
                name: Some("explicit-priv".into()),
                group: Some("orchard".into()),
                prompts: explicit_prompts.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(explicit_priv.prompts.as_ref(), Some(&explicit_prompts));

    // Whitespace-only opts.prompts on a public room normalizes to None and falls back to inheritance.
    let blank_explicit = hub
        .open_channel(
            "steward-harbor",
            cwd,
            OpenChannelOpts {
                name: Some("blank-explicit".into()),
                group: Some("orchard".into()),
                prompts: Some(RoomPrompts {
                    common: Some(" \t\n ".into()),
                    steward: Some(String::new()),
                    peer: None,
                }),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(blank_explicit.prompts.as_ref(), Some(&orchard_prompts));

    // Priority (b) for ungrouped room: managed caller inherits from its bound room.
    let ungrouped_pub = hub
        .open_channel(
            "steward-harbor",
            cwd,
            OpenChannelOpts {
                name: Some("scratch-pub".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(ungrouped_pub.prompts.as_ref(), Some(&harbor_prompts));

    let ungrouped_priv = hub
        .create_private_room(
            "steward-harbor",
            "steward",
            cwd,
            PrivateRoomOpts {
                name: Some("scratch-priv".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(ungrouped_priv.prompts.as_ref(), Some(&harbor_prompts));

    // Priority (a) -> (b) fallback within the same group when the group's Hub has no prompts.
    let quiet_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("meadow-hub".into()),
                group: Some("meadow".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(quiet_hub.hub && quiet_hub.prompts.is_none());

    let meadow_prompts = sample_prompts("meadow-spoke");
    let meadow_spoke = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("meadow-spoke".into()),
                group: Some("meadow".into()),
                prompts: Some(meadow_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(!meadow_spoke.hub);
    hub.bind_new_session(
        "peer-meadow",
        cwd,
        HarnessKind::Pi,
        Some("botanist"),
        &meadow_spoke.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("peer-meadow", Some(&meadow_spoke.id));

    let meadow_child = hub
        .open_channel(
            "peer-meadow",
            cwd,
            OpenChannelOpts {
                name: Some("meadow-child".into()),
                group: Some("meadow".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(meadow_child.prompts.as_ref(), Some(&meadow_prompts));

    // Unmanaged peer (not registered via register_managed) does NOT inherit via rule (b).
    let unmanaged_ungrouped = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("unmanaged-room".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(unmanaged_ungrouped.prompts, None);
}

#[test]
fn prompt_inheritance_blocks_direct_existing_inactive_private_and_cross_group() {
    let hub = CommsHub::new();
    let cwd = Path::new("/workspace/demo");
    let alpha_prompts = sample_prompts("alpha");
    let existing_prompts = sample_prompts("existing");

    // Set up Group A Hub with prompts and a managed caller bound to it.
    let alpha_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("alpha-hub".into()),
                group: Some("alpha".into()),
                prompts: Some(alpha_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.bind_new_session(
        "agent-alpha",
        cwd,
        HarnessKind::Pi,
        Some("alpha-agent"),
        &alpha_hub.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("agent-alpha", Some(&alpha_hub.id));
    hub.peer_me("other-peer", cwd);

    // 1. Direct channels never inherit prompts.
    let direct = hub
        .open_channel(
            "agent-alpha",
            cwd,
            OpenChannelOpts {
                to: Some("other-peer".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(direct.kind, ChannelKind::Direct);
    assert_eq!(direct.prompts, None);

    // 2. Existing rooms are never mutated or clobbered on open/join.
    let bare_existing = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("bare-existing".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(bare_existing.prompts, None);

    let joined_bare = hub
        .open_channel(
            "agent-alpha",
            cwd,
            OpenChannelOpts {
                name: Some("bare-existing".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(joined_bare.id, bare_existing.id);
    assert_eq!(joined_bare.prompts, None);

    let custom_existing = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("custom-existing".into()),
                prompts: Some(existing_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    let joined_custom = hub
        .open_channel(
            "agent-alpha",
            cwd,
            OpenChannelOpts {
                name: Some("custom-existing".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(joined_custom.id, custom_existing.id);
    assert_eq!(joined_custom.prompts.as_ref(), Some(&existing_prompts));

    // 3. No cross-group leakage: caller bound to Group A opening a room in Group B (no Hub)
    // must NOT inherit Group A's prompts.
    let beta_room = hub
        .open_channel(
            "agent-alpha",
            cwd,
            OpenChannelOpts {
                name: Some("beta-room".into()),
                group: Some("beta".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(beta_room.prompts, None);

    let beta_private = hub
        .create_private_room(
            "agent-alpha",
            "alpha-agent",
            cwd,
            PrivateRoomOpts {
                name: Some("beta-private".into()),
                group: Some("beta".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(beta_private.prompts, None);

    // Case-sensitive normalized group mismatch ("Alpha" != "alpha") must NOT inherit
    // from either the "alpha" Hub or a caller bound to "alpha".
    let alpha_case_mismatch = hub
        .open_channel(
            "agent-alpha",
            cwd,
            OpenChannelOpts {
                name: Some("alpha-case-mismatch".into()),
                group: Some("Alpha".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(alpha_case_mismatch.group.as_deref(), Some("Alpha"));
    assert_eq!(alpha_case_mismatch.prompts, None);

    // Caller bound to an ungrouped room opening a room in Group C (no Hub) must NOT inherit.
    let ungrouped_home = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("solo-home".into()),
                prompts: Some(sample_prompts("solo")),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.bind_new_session(
        "agent-solo",
        cwd,
        HarnessKind::Pi,
        Some("solo"),
        &ungrouped_home.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("agent-solo", Some(&ungrouped_home.id));

    let gamma_room = hub
        .open_channel(
            "agent-solo",
            cwd,
            OpenChannelOpts {
                name: Some("gamma-room".into()),
                group: Some("gamma".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(gamma_room.prompts, None);

    // 4. Archived and closed Hub/caller rooms are ignored as prompt sources.
    hub.archive_channel(None, &alpha_hub.id, true).unwrap();
    let after_archive_group = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("alpha-after-archive".into()),
                group: Some("alpha".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(after_archive_group.prompts, None);

    let after_archive_caller = hub
        .open_channel(
            "agent-alpha",
            cwd,
            OpenChannelOpts {
                name: Some("caller-after-archive".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(after_archive_caller.prompts, None);

    // Close the ungrouped home room -> caller bound to it must no longer inherit.
    hub.close_channel("operator", &ungrouped_home.id, None)
        .unwrap();
    let after_close_caller = hub
        .open_channel(
            "agent-solo",
            cwd,
            OpenChannelOpts {
                name: Some("caller-after-close".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(after_close_caller.prompts, None);

    // Closed Hub room in group "delta" is ignored.
    let delta_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("delta-hub".into()),
                group: Some("delta".into()),
                prompts: Some(sample_prompts("delta")),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.close_channel("operator", &delta_hub.id, None).unwrap();
    let after_close_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("delta-next".into()),
                group: Some("delta".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(after_close_hub.prompts, None);

    // 5. Stopped managed session (revoked membership, still in managed registry) does not inherit.
    let live_home = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("live-home".into()),
                prompts: Some(sample_prompts("live")),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.bind_new_session(
        "stopped-agent",
        cwd,
        HarnessKind::Pi,
        Some("worker"),
        &live_home.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("stopped-agent", Some(&live_home.id));
    hub.revoke_managed("stopped-agent", ManagedExit::Stop)
        .unwrap();
    let from_stopped = hub
        .open_channel(
            "stopped-agent",
            cwd,
            OpenChannelOpts {
                name: Some("from-stopped".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(from_stopped.prompts, None);

    // 6. Private source prompts must never declassify into public rooms, and remain
    // restricted to authorized members for Private -> Private inheritance.
    let secret_prompts = sample_prompts("vault");
    let private_hub = hub
        .create_private_room(
            "vault-owner",
            "owner",
            cwd,
            PrivateRoomOpts {
                name: Some("vault-hub".into()),
                group: Some("vault".into()),
                prompts: secret_prompts.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(private_hub.hub);

    // (a) Private Hub -> Public blocked for both outsiders and members.
    let outsider_pub = hub
        .open_channel(
            "outsider",
            cwd,
            OpenChannelOpts {
                name: Some("vault-outsider-pub".into()),
                group: Some("vault".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(outsider_pub.prompts, None);

    let member_pub = hub
        .open_channel(
            "vault-owner",
            cwd,
            OpenChannelOpts {
                name: Some("vault-member-pub".into()),
                group: Some("vault".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(member_pub.prompts, None);

    // (b) Private Hub -> Private allowed for member, blocked for outsider.
    let outsider_priv = hub
        .create_private_room(
            "outsider",
            "outsider",
            cwd,
            PrivateRoomOpts {
                name: Some("vault-outsider-priv".into()),
                group: Some("vault".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(outsider_priv.prompts, None);

    let member_priv = hub
        .create_private_room(
            "vault-owner",
            "owner",
            cwd,
            PrivateRoomOpts {
                name: Some("vault-member-priv".into()),
                group: Some("vault".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(member_priv.prompts.as_ref(), Some(&secret_prompts));

    // (c) Managed session bound to a Private room: Public creation blocked, Private allowed.
    let private_home_prompts = sample_prompts("private-home");
    let private_home = hub
        .create_private_room(
            "home-owner",
            "owner",
            cwd,
            PrivateRoomOpts {
                name: Some("private-home".into()),
                prompts: private_home_prompts.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    hub.bind_new_session(
        "private-steward",
        cwd,
        HarnessKind::Pi,
        Some("steward"),
        &private_home.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("private-steward", Some(&private_home.id));

    let declassified_pub = hub
        .open_channel(
            "private-steward",
            cwd,
            OpenChannelOpts {
                name: Some("private-steward-pub".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert_eq!(declassified_pub.prompts, None);

    let inherited_priv = hub
        .create_private_room(
            "private-steward",
            "steward",
            cwd,
            PrivateRoomOpts {
                name: Some("private-steward-priv".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(inherited_priv.prompts.as_ref(), Some(&private_home_prompts));
}

#[tokio::test]
async fn channels_open_capability_inherits_prompts_without_accepting_agent_prompts() {
    let hub = Arc::new(CommsHub::new());
    let cwd = Path::new("/workspace/demo");
    let hub_prompts = sample_prompts("hub-cap");

    let group_hub = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("cap-hub".into()),
                group: Some("studio".into()),
                prompts: Some(hub_prompts.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    hub.bind_new_session(
        "steward-cap",
        cwd,
        HarnessKind::Pi,
        Some("steward"),
        &group_hub.id,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    hub.register_managed("steward-cap", Some(&group_hub.id));

    let ctx = test_ctx(Arc::clone(&hub), "steward-cap", "/workspace/demo");
    let open = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "open".into()])
        .expect("channels/open registered");

    // Verify channels/open schema stays injection-safe (no prompts parameter).
    let props = open.meta().params_schema["properties"].as_object().unwrap();
    assert!(!props.contains_key("prompts"));
    assert_eq!(open.meta().params_schema["additionalProperties"], false);

    // Public room created with join=false inherits group Hub prompts; any extra prompts field is ignored.
    let created = open
        .call(
            &ctx,
            json!({
                "name": "topic-one",
                "group": "studio",
                "join": false,
                "prompts": { "common": "injected", "steward": "injected" }
            }),
        )
        .await
        .unwrap();
    let topic_id = created["channel"]["id"].as_str().unwrap();
    let topic = hub.channel_summary(Some("steward-cap"), topic_id).unwrap();
    assert_eq!(topic.prompts.as_ref(), Some(&hub_prompts));

    // Private ungrouped room created via channels/open inherits from caller's bound room.
    let priv_created = open
        .call(
            &ctx,
            json!({
                "name": "private-scratch",
                "visibility": "private",
                "prompts": { "common": "injected" }
            }),
        )
        .await
        .unwrap();
    let priv_id = priv_created["channel"]["id"].as_str().unwrap();
    let priv_room = hub.channel_summary(Some("steward-cap"), priv_id).unwrap();
    assert_eq!(priv_room.visibility, ChannelVisibility::Private);
    assert_eq!(priv_room.prompts.as_ref(), Some(&hub_prompts));

    // Opening an existing room with prompts=None via channels/open does not mutate its prompts.
    let bare = hub
        .open_channel(
            "operator",
            cwd,
            OpenChannelOpts {
                name: Some("preexisting-bare".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    let joined = open
        .call(&ctx, json!({ "name": "preexisting-bare" }))
        .await
        .unwrap();
    assert_eq!(joined["channel"]["id"], bare.id);
    assert_eq!(
        hub.channel_summary(Some("steward-cap"), &bare.id)
            .unwrap()
            .prompts,
        None
    );
}

#[test]
fn inherited_prompts_persist_across_store_reload() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().into()),
        ..Default::default()
    };
    let expected = sample_prompts("persisted");

    let (pub_id, pub_msg_id, priv_id) = {
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let hub = CommsHub::with_store(Arc::clone(&store));
        let group_hub = hub
            .open_channel(
                "operator",
                dir.path(),
                OpenChannelOpts {
                    name: Some("persist-hub".into()),
                    group: Some("persist-group".into()),
                    prompts: Some(expected.clone()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        hub.bind_new_session(
            "steward-persist",
            dir.path(),
            HarnessKind::Pi,
            Some("steward"),
            &group_hub.id,
            SessionAdmission::LocalAdmin,
        )
        .unwrap();
        hub.register_managed("steward-persist", Some(&group_hub.id));

        // 1. New public room inheriting from group Hub (no initial message).
        let pub_room = hub
            .open_channel(
                "steward-persist",
                dir.path(),
                OpenChannelOpts {
                    name: Some("persist-topic".into()),
                    group: Some("persist-group".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        assert_eq!(pub_room.prompts.as_ref(), Some(&expected));

        // 2. New public room inheriting from group Hub with initial message (post_locked path).
        let pub_with_msg = hub
            .open_channel(
                "steward-persist",
                dir.path(),
                OpenChannelOpts {
                    name: Some("persist-topic-msg".into()),
                    group: Some("persist-group".into()),
                    message: Some("kickoff".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        assert_eq!(pub_with_msg.prompts.as_ref(), Some(&expected));

        // 3. New private room inheriting from managed caller's bound room.
        let priv_room = hub
            .create_private_room(
                "steward-persist",
                "steward",
                dir.path(),
                PrivateRoomOpts {
                    name: Some("persist-private".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(priv_room.prompts.as_ref(), Some(&expected));

        store.flush();
        store.shutdown();
        (pub_room.id, pub_with_msg.id, priv_room.id)
    };

    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(Arc::clone(&store));
    for id in [&pub_id, &pub_msg_id, &priv_id] {
        let reloaded = hub.channel_summary(Some("steward-persist"), id).unwrap();
        assert_eq!(
            reloaded.prompts.as_ref(),
            Some(&expected),
            "reloaded room {id} should preserve inherited prompts"
        );
    }
    store.shutdown();
}

#[tokio::test]
async fn room_set_and_get_hint_name_vs_key_mismatch() {
    let hub = Arc::new(CommsHub::new());
    let ctx = test_ctx(Arc::clone(&hub), "s-peer", "/workspace/demo");

    let set_cap = ctx
        .catalog
        .get_by_api_path(&["room".into(), "set".into()])
        .expect("room/set registered");
    let set_err = set_cap
        .call(&ctx, json!({ "key": "status", "value": "active" }))
        .await
        .unwrap_err()
        .to_string();
    assert!(set_err.contains("missing non-empty 'name'"), "{set_err}");
    assert!(
        set_err.contains("takes 'name'") && set_err.contains("room/get takes 'key'"),
        "{set_err}"
    );
    let set_desc = &set_cap.meta().description;
    assert!(
        set_desc.contains("name") && set_desc.contains("room/get"),
        "{set_desc}"
    );

    let set_fn_cap = ctx
        .catalog
        .get_by_api_path(&["room".into(), "setFn".into()])
        .expect("room/set-fn registered");
    let set_fn_err = set_fn_cap
        .call(&ctx, json!({ "key": "helper", "source": "() => 1" }))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        set_fn_err.contains("missing non-empty 'name'")
            && set_fn_err.contains("room/get takes 'key'"),
        "{set_fn_err}"
    );

    let get_cap = ctx
        .catalog
        .get_by_api_path(&["room".into(), "get".into()])
        .expect("room/get registered");
    let get_err = get_cap
        .call(&ctx, json!({ "name": "status" }))
        .await
        .unwrap_err()
        .to_string();
    assert!(get_err.contains("missing non-empty 'key'"), "{get_err}");
    assert!(
        get_err.contains("room/get takes 'key'") && get_err.contains("takes 'name'"),
        "{get_err}"
    );
}
