use super::*;
use crate::adapter::AdapterHub;
use crate::capability::CapabilityCatalog;
use crate::config::{CantConfig, GuestId};
use crate::jobs::driver::WorkerDriverRegistry;
use crate::jobs::JobManager;
use crate::language::StubLang;
use cant_protocol::daemon::{
    CompletionNotice, DaemonEvent, DaemonRequest, DaemonResponse, JobSummary,
};
use tokio::time::timeout;

#[tokio::test]
async fn restart_pong_must_match_without_restopping_a_competing_listener() {
    if crate::daemon::launch_tests::run_isolated(
        "daemon::tests::restart_pong_must_match_without_restopping_a_competing_listener",
    ) {
        return;
    }
    for (languages, accepted) in [
        (vec!["janet"], true),
        (vec!["monty"], false),
        (vec!["psychoscript"], false),
        (vec!["janet", "monty"], false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rpc");
        let old = UnixListener::bind(&path).unwrap();
        let serve = async {
            use crate::transport::client::test_http::{read_http_rpc, write_http_json};
            let mut original = old.accept().await.unwrap().0;
            let req = read_http_rpc(&mut original).await;
            assert!(matches!(
                serde_json::from_value::<DaemonRequest>(req),
                Ok(DaemonRequest::Ping)
            ));
            write_http_json(
                &mut original,
                &serde_json::to_value(DaemonResponse::Pong {
                    version: "test".into(),
                    pid: 1,
                    languages: vec!["janet".into()],
                    drivers: vec![],
                    supervised: false,
                })
                .unwrap(),
            )
            .await;
            let mut original = old.accept().await.unwrap().0;
            let req = read_http_rpc(&mut original).await;
            assert!(matches!(
                serde_json::from_value::<DaemonRequest>(req),
                Ok(DaemonRequest::Shutdown)
            ));
            std::fs::remove_file(&path).unwrap();
            let winner = UnixListener::bind(&path).unwrap();
            write_http_json(
                &mut original,
                &serde_json::to_value(DaemonResponse::Ok).unwrap(),
            )
            .await;
            let mut replacement = winner.accept().await.unwrap().0;
            let req = read_http_rpc(&mut replacement).await;
            assert!(matches!(
                serde_json::from_value::<DaemonRequest>(req),
                Ok(DaemonRequest::Ping)
            ));
            write_http_json(
                &mut replacement,
                &serde_json::to_value(DaemonResponse::Pong {
                    version: "test".into(),
                    pid: 1,
                    languages: languages.into_iter().map(String::from).collect(),
                    drivers: vec![],
                    supervised: false,
                })
                .unwrap(),
            )
            .await;
            winner
        };
        let (result, _winner) = timeout(Duration::from_secs(3), async {
            tokio::join!(
                restart_daemon(&path, StopMode::Immediate, GuestId::Janet),
                serve
            )
        })
        .await
        .unwrap();
        assert_eq!(result.is_ok(), accepted);
    }
}

#[tokio::test]
async fn restart_recovery_yields_to_a_live_listener() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("demo.sock");
    let guard = DaemonSocketGuard::bind(&path).await.unwrap();
    let server = tokio::spawn(run_daemon_with_guard(guard, test_manager()));
    assert!(reclaim_socket(&path).await.unwrap().is_none());
    assert!(ping_running(&path).await);
    shutdown_daemon(&path).await.unwrap();
    server.await.unwrap().unwrap();
}

#[test]
fn resolves_replaced_binary_without_changing_an_existing_filename() {
    let dir = tempfile::tempdir().unwrap();
    let binary = dir.path().join("demo");
    let marked = dir.path().join("demo (deleted)");
    assert_eq!(strip_deleted_exe_path(&marked), binary);
    assert_eq!(strip_deleted_exe_path(&binary), binary);
    assert!(checked_executable(&marked).is_err());
    std::fs::write(&binary, "").unwrap();
    assert!(checked_executable(&marked).is_err());
    std::fs::write(&marked, "").unwrap();
    assert_eq!(strip_deleted_exe_path(&marked), marked);
}

fn test_manager() -> Arc<ReplManager> {
    Arc::new(ReplManager::for_test())
}

pub(crate) async fn rpc(manager: &Arc<ReplManager>, req: &DaemonRequest) -> DaemonResponse {
    raw_rpc(manager, &serde_json::to_string(req).unwrap()).await
}

async fn raw_rpc(manager: &Arc<ReplManager>, payload: &str) -> DaemonResponse {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (server, mut client) = UnixStream::pair().unwrap();
    let sd = CancellationToken::new();
    let task = tokio::spawn(handle_client(server, Arc::clone(manager), sd));
    let req = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        payload.len(),
        payload
    );
    client.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    client.read_to_end(&mut buf).await.unwrap();
    task.await.unwrap();
    let body_start = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("missing HTTP response header delimiter")
        + 4;
    serde_json::from_slice(&buf[body_start..]).unwrap()
}

async fn raw_ws_rpc(manager: &Arc<ReplManager>, raw_req_json: &str) -> DaemonResponse {
    use cant_protocol::daemon::WsServerFrame;
    let (server, client) = UnixStream::pair().unwrap();
    let sd = CancellationToken::new();
    let task = tokio::spawn(handle_client(server, Arc::clone(manager), sd.clone()));
    let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
        .await
        .unwrap();
    ws.send_raw_text(format!(
        r#"{{"kind":"request","id":"raw-1","request":{raw_req_json}}}"#
    ))
    .await
    .unwrap();
    let resp = match ws.recv_frame().await.unwrap().expect("expected WS reply") {
        WsServerFrame::Response { response, .. } => response,
        WsServerFrame::Error { message, .. } => DaemonResponse::Error { message },
        other => panic!("unexpected WS frame: {other:?}"),
    };
    ws.close().await;
    sd.cancel();
    let _ = task.await;
    resp
}

struct TestSub {
    ws: crate::transport::client::WsClient,
    pre_synced: std::collections::VecDeque<DaemonEvent>,
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl TestSub {
    async fn connect(
        manager: &Arc<ReplManager>,
        session_id: Option<String>,
        include_channels: bool,
        include_channel_updates: bool,
        include_workspace_pool: bool,
        include_output: bool,
    ) -> Self {
        use cant_protocol::daemon::{WsClientFrame, WsServerFrame};
        let (server, client) = UnixStream::pair().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(handle_client(server, Arc::clone(manager), shutdown.clone()));
        let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
            .await
            .unwrap();
        ws.send_frame(&WsClientFrame::Sync {
            epoch: None,
            since: None,
            session_id,
            include_channels,
            include_channel_updates,
            include_workspace_pool,
            include_output,
        })
        .await
        .unwrap();
        let mut pre_synced = std::collections::VecDeque::new();
        loop {
            match ws
                .recv_frame()
                .await
                .unwrap()
                .expect("ws closed before synced")
            {
                WsServerFrame::Synced { .. } => break,
                WsServerFrame::Event { event, .. } => pre_synced.push_back(event),
                other => panic!("unexpected frame before Synced: {other:?}"),
            }
        }
        Self {
            ws,
            pre_synced,
            shutdown,
            task,
        }
    }

    async fn all(manager: &Arc<ReplManager>, session_id: Option<&str>) -> Self {
        Self::connect(
            manager,
            session_id.map(String::from),
            true,
            true,
            true,
            true,
        )
        .await
    }

    async fn channel_updates(manager: &Arc<ReplManager>, session_id: Option<&str>) -> Self {
        Self::connect(
            manager,
            session_id.map(String::from),
            false,
            true,
            false,
            false,
        )
        .await
    }

    async fn next_event(&mut self) -> DaemonEvent {
        if let Some(ev) = self.pre_synced.pop_front() {
            return ev;
        }
        match self
            .ws
            .recv_frame()
            .await
            .unwrap()
            .expect("subscription closed prematurely")
        {
            cant_protocol::daemon::WsServerFrame::Event { event, .. } => event,
            other => panic!("expected Event frame, got {other:?}"),
        }
    }

    async fn stop(mut self) {
        self.shutdown.cancel();
        self.ws.close().await;
        let _ = self.task.await;
    }
}

fn summary(session_id: &str, id: &str, status: &str) -> JobSummary {
    JobSummary {
        id: id.into(),
        kind: "script".into(),
        name: "build".into(),
        session_id: session_id.into(),
        status: status.into(),
        elapsed_ms: 10,
        started_at_ms: None,
        finished_at_ms: None,
        summary: String::new(),
        cwd: None,
    }
}

#[tokio::test]
async fn agy_preflight_requires_managed_janet() {
    let request = DaemonRequest::CheckAgyLaunchV1 {
        session_id: "sess_demo".into(),
        cwd: "/workspace/demo".into(),
        launch: cant_protocol::daemon::ReplLaunchId("demo".into()),
    };
    assert!(matches!(
        rpc(&test_manager(), &request).await,
        DaemonResponse::Error { .. }
    ));
}

#[tokio::test]
async fn noisy_output_never_drops_lifecycle_events() {
    let manager = test_manager();
    let mut sub = TestSub::all(&manager, Some("s1")).await;

    // Emit job start, then flood >256 output chunks before finishing.
    manager.jobs().emit_event(
        "s1",
        DaemonEvent::JobUpdated {
            job: summary("s1", "job-1", "running"),
        },
    );
    for i in 0..400 {
        manager.jobs().emit_event(
            "s1",
            DaemonEvent::JobOutput {
                id: "job-1".into(),
                chunk: format!("line {i}\n"),
            },
        );
    }
    manager.jobs().emit_event(
        "s1",
        DaemonEvent::JobUpdated {
            job: summary("s1", "job-1", "succeeded"),
        },
    );
    manager.jobs().emit_event(
        "s1",
        DaemonEvent::JobCompleted {
            notice: CompletionNotice {
                job_id: "job-1".into(),
                kind: "script".into(),
                name: "build".into(),
                status: "succeeded".into(),
                notify: "active".into(),
                summary: "done".into(),
                exit_code: Some(0),
                log_hint: None,
                revision: None,
                finished_at_ms: None,
            },
        },
    );

    let mut statuses = Vec::new();
    let mut saw_completed = false;
    while !saw_completed {
        let ev = timeout(Duration::from_secs(2), sub.next_event())
            .await
            .expect("timed out waiting for lifecycle event");
        match ev {
            DaemonEvent::JobUpdated { job } => statuses.push(job.status),
            DaemonEvent::JobCompleted { .. } => saw_completed = true,
            _ => {}
        }
    }

    assert_eq!(
        statuses,
        vec!["running".to_string(), "succeeded".to_string()],
        "noisy JobOutput must never evict JobUpdated lifecycle events"
    );

    sub.stop().await;
}

#[tokio::test]
async fn lifecycle_lag_resyncs_current_jobs() {
    let manager = test_manager();
    let mut sub = TestSub::all(&manager, Some("s1")).await;

    // Insert a real tracked job for s1 and emit its start, then overflow the lifecycle buffer with other sessions.
    manager.jobs().delegates.lock().unwrap().insert(
        "del-1".into(),
        Arc::new(std::sync::Mutex::new(crate::jobs::agents::DelegateJob {
            id: "del-1".into(),
            session_id: "s1".into(),
            name: "tracked".into(),
            cwd: std::path::PathBuf::from("/workspace/demo"),
            notify: crate::jobs::NotifyMode::Active,
            status: crate::jobs::agents::WorkerStatus::Running,
            timing: crate::jobs::JobTiming::start(),
            cancel_token: CancellationToken::new(),
            task: "review".into(),
            monitor: String::new(),
        })),
    );
    manager.jobs().emit_event(
        "s1",
        DaemonEvent::JobUpdated {
            job: summary("s1", "del-1", "running"),
        },
    );
    for i in 0..300 {
        manager.jobs().emit_event(
            "other-session",
            DaemonEvent::JobUpdated {
                job: summary("other-session", &format!("other-{i}"), "running"),
            },
        );
    }

    let ev = timeout(Duration::from_secs(1), sub.next_event())
        .await
        .expect("expected lagged subscriber to resync current jobs");
    match ev {
        DaemonEvent::JobUpdated { job } => {
            assert_eq!(job.id, "del-1");
            assert_eq!(job.status, "running");
        }
        other => panic!("expected resynced JobUpdated for del-1, got {other:?}"),
    }

    sub.stop().await;
}

#[tokio::test]
async fn subscription_pushes_channel_messages_and_tracks_push_reachability() {
    use crate::comms::OpenChannelOpts;
    use cant_protocol::daemon::{HarnessKind, PeerReachability};

    let manager = test_manager();
    manager
        .comms()
        .touch_peer("pi-1", Path::new("/repo/pi"), HarnessKind::Pi);
    manager
        .comms()
        .touch_peer("agy-1", Path::new("/repo/agy"), HarnessKind::Antigravity);

    let mut sub = TestSub::all(&manager, Some("pi-1")).await;

    assert_eq!(
        manager
            .comms()
            .peer_me("pi-1", Path::new("/repo/pi"))
            .reachability,
        PeerReachability::Push
    );

    manager
        .comms()
        .open_channel(
            "agy-1",
            Path::new("/repo/agy"),
            OpenChannelOpts {
                to: Some("pi".into()),
                message: Some("hello from agy".into()),
                ..Default::default()
            },
        )
        .unwrap();

    let ev = timeout(Duration::from_secs(1), sub.next_event())
        .await
        .expect("expected pushed ChannelMessage event");
    match ev {
        DaemonEvent::ChannelMessage { notice } => {
            assert_eq!(notice.body, "hello from agy");
            assert_eq!(notice.from_handle, "agy");
        }
        other => panic!("expected ChannelMessage, got {other:?}"),
    }

    sub.stop().await;
    assert_eq!(
        manager
            .comms()
            .peer_me("pi-1", Path::new("/repo/pi"))
            .reachability,
        PeerReachability::Idle
    );
}

#[tokio::test]
async fn queued_channel_message_survives_job_only_subscription_for_next_channel_subscriber() {
    use crate::comms::OpenChannelOpts;
    use cant_protocol::daemon::HarnessKind;

    let manager = test_manager();
    manager
        .comms()
        .touch_peer("pi-2", Path::new("/repo/pi"), HarnessKind::Pi);
    manager
        .comms()
        .touch_peer("agy-2", Path::new("/repo/agy"), HarnessKind::Antigravity);

    // Message arrives before pi-2 subscribes
    manager
        .comms()
        .open_channel(
            "agy-2",
            Path::new("/repo/agy"),
            OpenChannelOpts {
                to: Some("pi".into()),
                message: Some("queued before connect".into()),
                ..Default::default()
            },
        )
        .unwrap();

    // A background job waiter for the same session connects and leaves first.
    let waiter = TestSub::connect(&manager, Some("pi-2".into()), false, false, false, false).await;
    waiter.stop().await;

    let mut sub = TestSub::all(&manager, Some("pi-2")).await;
    let ev = timeout(Duration::from_secs(1), sub.next_event())
        .await
        .expect("expected flushed ChannelMessage");
    match ev {
        DaemonEvent::ChannelMessage { notice } => {
            assert_eq!(notice.body, "queued before connect");
        }
        other => panic!("expected flushed ChannelMessage, got {other:?}"),
    }

    sub.stop().await;
}

#[tokio::test]
async fn sessionless_subscription_does_not_receive_channel_messages() {
    use crate::comms::OpenChannelOpts;
    use cant_protocol::daemon::HarnessKind;

    let manager = test_manager();
    manager
        .comms()
        .touch_peer("pi-1", Path::new("/repo/pi"), HarnessKind::Pi);
    manager
        .comms()
        .touch_peer("agy-1", Path::new("/repo/agy"), HarnessKind::Antigravity);

    // Session-scoped subscriber (pi-1) and sessionless subscriber (None)
    let mut scoped = TestSub::all(&manager, Some("pi-1")).await;
    let mut global = TestSub::all(&manager, None).await;

    manager
        .comms()
        .open_channel(
            "agy-1",
            Path::new("/repo/agy"),
            OpenChannelOpts {
                to: Some("pi".into()),
                message: Some("private dm".into()),
                ..Default::default()
            },
        )
        .unwrap();

    // Session-scoped subscriber receives the DM event.
    let ev = timeout(Duration::from_secs(1), scoped.next_event())
        .await
        .expect("scoped subscriber should receive ChannelMessage");
    assert!(matches!(ev, DaemonEvent::ChannelMessage { .. }));

    // Sessionless subscriber must NOT receive channel messages.
    let got_dm = timeout(Duration::from_millis(100), async {
        loop {
            let ev = global.next_event().await;
            if matches!(ev, DaemonEvent::ChannelMessage { .. }) {
                return ev;
            }
        }
    })
    .await;
    assert!(
        got_dm.is_err(),
        "sessionless subscriber unexpectedly received ChannelMessage: {got_dm:?}"
    );

    scoped.stop().await;
    global.stop().await;
}

#[tokio::test]
async fn cli_channel_read_requires_member_session_for_dm_and_peeks_without_consuming() {
    use crate::comms::OpenChannelOpts;
    use cant_protocol::daemon::HarnessKind;

    let manager = test_manager();
    manager
        .comms()
        .touch_peer("alice", Path::new("/repo/alice"), HarnessKind::Antigravity);
    manager
        .comms()
        .touch_peer("bob", Path::new("/repo/bob"), HarnessKind::Antigravity);
    manager.comms().touch_peer(
        "charlie",
        Path::new("/repo/charlie"),
        HarnessKind::Antigravity,
    );

    let dm = manager
        .comms()
        .open_channel(
            "alice",
            Path::new("/repo/alice"),
            OpenChannelOpts {
                to: Some("bob".into()),
                message: Some("hello bob".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    async fn send_req(manager: &Arc<ReplManager>, req: &DaemonRequest) -> DaemonResponse {
        rpc(manager, req).await
    }

    // Sessionless and nonmember reads are rejected for a DM.
    let resp_none = send_req(
        &manager,
        &DaemonRequest::ChannelRead {
            channel: dm.clone(),
            session_id: None,
            limit: 50,
        },
    )
    .await;
    assert!(
        matches!(resp_none, DaemonResponse::Error { .. }),
        "got {resp_none:?}"
    );

    let resp_charlie = send_req(
        &manager,
        &DaemonRequest::ChannelRead {
            channel: dm.clone(),
            session_id: Some("charlie".into()),
            limit: 50,
        },
    )
    .await;
    assert!(
        matches!(resp_charlie, DaemonResponse::Error { .. }),
        "got {resp_charlie:?}"
    );

    // Member read succeeds and peeks without advancing Bob's unread or notice cursors.
    let resp_bob = send_req(
        &manager,
        &DaemonRequest::ChannelRead {
            channel: dm.clone(),
            session_id: Some("bob".into()),
            limit: 50,
        },
    )
    .await;
    match resp_bob {
        DaemonResponse::ChannelMessages { channel, messages } => {
            assert_eq!(channel.id, dm);
            assert_eq!(channel.unread, 1);
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].body, "hello bob");
        }
        other => panic!("expected ChannelMessages, got {other:?}"),
    }

    // Bob's queued notice and unread message must still be available.
    let notices = manager.comms().drain_notices("bob");
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].body, "hello bob");
    let (_, unread) = manager
        .comms()
        .read_channel(Some("bob"), &dm, true, 50)
        .unwrap();
    assert_eq!(unread.len(), 1);
}

#[test]
fn absolutize_path_resolves_relative_and_strips_curdir_segments() {
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(
        absolutize_path(Path::new("./cant.sock")).unwrap(),
        cwd.join("cant.sock")
    );
    assert_eq!(
        absolutize_path(Path::new("nested/./cant.sock")).unwrap(),
        cwd.join("nested/cant.sock")
    );
    assert_eq!(
        absolutize_path(Path::new("/tmp/cant.sock")).unwrap(),
        PathBuf::from("/tmp/cant.sock")
    );
}

#[tokio::test]
async fn room_env_cas_guards_create_and_update_over_the_socket() {
    use crate::comms::SessionAdmission;
    use cant_protocol::daemon::{HarnessKind, RoomBindingKind, RoomEnvSnapshot};
    use serde_json::json;

    let manager = test_manager();
    let hub = manager.comms();
    let cwd = Path::new("/workspace/demo");
    let room = hub
        .open_private_room("editor", "author", cwd, Some("drafts"), Default::default())
        .unwrap()
        .id;
    hub.bind_new_session(
        "publisher",
        cwd,
        HarnessKind::Pi,
        None,
        &room,
        SessionAdmission::LocalAdmin,
    )
    .unwrap();
    let snapshot = || hub.room_env_snapshot(Some("editor"), &room).unwrap();
    let cas = |session: &str, expected_rev, text: &str| DaemonRequest::RoomEnvCompareAndSet {
        channel: room.clone(),
        name: "notes".into(),
        value: json!([text]),
        doc: None,
        shared: true,
        expected_rev,
        session_id: Some(session.into()),
    };
    let saved = |response| -> RoomEnvSnapshot {
        match response {
            DaemonResponse::RoomEnv { snapshot } => snapshot,
            other => panic!("expected RoomEnv, got {other:?}"),
        }
    };

    let empty = snapshot();
    for invalid in [
        cas("outsider", None, "denied"),
        cas("editor", Some(0), "zero"),
        cas("editor", Some(1), "missing"),
    ] {
        assert!(matches!(
            rpc(&manager, &invalid).await,
            DaemonResponse::Error { .. }
        ));
        assert_eq!(snapshot(), empty);
    }
    let created = saved(rpc(&manager, &cas("editor", None, "draft")).await);
    let first = &created.bindings[0];
    assert_eq!(first.key, "room/notes");
    assert_eq!(first.owner_session_id, "editor");
    let updated = saved(rpc(&manager, &cas("editor", Some(first.rev), "ready")).await);
    let second = &updated.bindings[0];
    assert_eq!(second.rev, first.rev + 1);
    assert_eq!(
        second.kind,
        RoomBindingKind::Value {
            value: json!(["ready"])
        }
    );

    // An unconditional write from another session invalidates both stale and create-only edits.
    let other = saved(
        rpc(
            &manager,
            &DaemonRequest::RoomEnvSet {
                channel: room.clone(),
                name: "notes".into(),
                value: json!(["published"]),
                doc: None,
                shared: true,
                session_id: Some("publisher".into()),
            },
        )
        .await,
    );
    assert_eq!(other.bindings[0].rev, second.rev + 1);
    for expected in [None, Some(second.rev)] {
        let result = rpc(&manager, &cas("editor", expected, "lost update")).await;
        assert!(
            matches!(result, DaemonResponse::Error { message } if message.contains("Conflict writing 'room/notes'"))
        );
        assert_eq!(snapshot(), other);
    }
}

#[tokio::test]
async fn public_and_private_rooms_create_with_exact_initial_mounts() {
    use cant_protocol::daemon::{ChannelVisibility, ChannelWorkspace};
    let manager = test_manager();
    let neutral = tempfile::tempdir().unwrap();
    let cwd = neutral.path().display().to_string();
    let mut workspaces = Vec::new();
    for n in 0..=2 {
        for private in [false, true] {
            let name = Some(format!("notes-{private}-{n}"));
            let group = Some("  Ideas  ".to_owned());
            let request = if private {
                DaemonRequest::ChannelOpenPrivate {
                    session_id: "cli-demo".into(),
                    handle: "guide".into(),
                    cwd: cwd.clone(),
                    name,
                    prompts: Default::default(),
                    group,
                    workspaces: Some(workspaces.clone()),
                    ephemeral: false,
                }
            } else {
                DaemonRequest::ChannelOpen {
                    session_id: Some("cli-demo".into()),
                    handle: Some("guide".into()),
                    cwd: Some(cwd.clone()),
                    name,
                    prompts: None,
                    group,
                    workspaces: workspaces.clone(),
                    topic: None,
                    message: None,
                    ephemeral: false,
                }
            };
            let DaemonResponse::ChannelOpened { channel, .. } = rpc(&manager, &request).await
            else {
                panic!("open failed")
            };
            assert_eq!(channel.visibility == ChannelVisibility::Private, private);
            assert_eq!(channel.group.as_deref(), Some("Ideas"));
            assert_eq!(channel.workspaces, workspaces);
            assert_eq!(channel.workspaces_rev, 0);
        }
        let path = neutral.path().join(format!("repo-{n}"));
        std::fs::create_dir(&path).unwrap();
        workspaces.push(ChannelWorkspace {
            path: path.canonicalize().unwrap().display().to_string(),
            label: Some(format!("Source {n}")),
            added_by: Some("guide".into()),
        });
    }
}

#[tokio::test]
async fn repl_selectors_never_downgrade_or_mix() {
    let manager = test_manager();
    // Send raw keys: going through Value would collapse duplicates.
    for fields in [
        r#""type":"repl", "launch":"demo-launch""#,
        r#""type":"repl", "la\u0075nch":null"#,
        r#""type":"repl", "route":{}"#,
        r#""type":"repl", "workspace_id":"live""#,
        r#""type":"repl_managed_v1""#,
        r#""type":"repl_managed_v1", "launch":"demo-launch", "launch":"other""#,
        r#""type":"repl_managed_v1", "launch":"demo-launch", "route":null"#,
        r#""type":"repl_managed_v1", "launch":"demo-launch", "workspace_id":"live""#,
        r#""type":"repl_room_v1", "route":{"channelId":"ch-1","epoch":"old"}, "launch":"demo-launch""#,
        r#""type":"repl_attached", "workspace_id":"live", "launch":"demo-launch""#,
        r#""type":"repl_attached", "workspace_id":"live", "route":null"#,
    ] {
        let frame = format!(
            r#"{{{fields},"key":{{"sessionId":"visitor","cwd":"/workspace/demo"}},"request":{{"op":"history"}}}}"#
        );
        let DaemonResponse::Error { message } = raw_rpc(&manager, &frame).await else {
            panic!("accepted {fields}");
        };
        assert!(
            message.starts_with("Invalid request:") || message == "Conflicting REPL selectors.",
            "{message}"
        );
        assert!(!message.contains("demo-launch"));
    }
    assert!(manager.list_workspaces().await.is_empty());
}

#[tokio::test]
async fn repl_managed_v1_routes_every_op_even_without_opt_in() {
    let manager = test_manager();
    for op in [
        "eval", "inspect", "search", "describe", "history", "reset", "close",
    ] {
        let mut frame = serde_json::json!({
            "type":"repl_managed_v1", "launch":"demo-launch",
            "key":{"sessionId":"visitor", "cwd":"/workspace/demo"}, "request":{"op":op}
        });
        match op {
            "eval" => frame["request"]["code"] = "21".into(),
            "describe" => frame["request"]["name"] = "demo".into(),
            _ => {}
        }
        assert!(matches!(raw_rpc(&manager, &frame.to_string()).await,
            DaemonResponse::Error { message } if message == "Managed REPL routing is unavailable."));
    }
    assert!(manager.list_workspaces().await.is_empty());
}

#[tokio::test]
async fn repl_room_v1_fails_closed_without_opt_in() {
    use cant_protocol::daemon::{ReplRequest, ReplRoomRoute, ReplRouteEpoch, WorkspaceKey};
    let manager = test_manager();
    let key = WorkspaceKey {
        session_id: "visitor".into(),
        cwd: "/workspace/demo".into(),
        language: "janet".into(),
        disabled_namespaces: vec![],
        worker_driver: "pi".into(),
        env: Default::default(),
    };
    let request = ReplRequest::History {
        id: None,
        offset: None,
        limit: None,
    };
    let scoped = DaemonRequest::ReplRoomV1 {
        key: key.clone(),
        request: request.clone(),
        route: ReplRoomRoute {
            channel_id: "ch-1".into(),
            epoch: ReplRouteEpoch("old".into()),
        },
    };
    assert!(matches!(
        rpc(&manager, &scoped).await,
        DaemonResponse::Error { .. }
    ));
    assert!(manager.list_workspaces().await.is_empty());
    assert!(matches!(
        rpc(&manager, &DaemonRequest::Repl { key, request }).await,
        DaemonResponse::Repl(_)
    ));
}

#[tokio::test]
async fn stale_workspace_id_never_resolves_to_a_replacement_alias() {
    let manager = test_manager();
    let hub = manager.comms();
    let dir = tempfile::tempdir().unwrap();
    let open = |name: &str| {
        hub.open_channel(
            "cli",
            dir.path(),
            crate::comms::OpenChannelOpts {
                name: Some(name.into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
    };
    let original = open("garden");
    let at = hub
        .archive_channel(None, &original.id, true)
        .unwrap()
        .archived_at
        .unwrap();
    hub.delete_archived("cli", &original.id, "garden", at)
        .unwrap();
    let replacement = open(&original.id);
    assert_ne!(replacement.id, original.id);
    assert_eq!(replacement.workspaces_rev, original.workspaces_rev);
    let updates = hub.subscribe_channel_updates();
    for channel_id in [original.id.clone(), format!("#{}", original.id)] {
        let request = DaemonRequest::ChannelSetWorkspaces {
            channel_id,
            session_id: None,
            workspaces: vec![],
            expected_workspaces_rev: Some(original.workspaces_rev),
        };
        assert!(matches!(
            rpc(&manager, &request).await,
            DaemonResponse::Error { .. }
        ));
    }
    assert!(updates.is_empty());
    assert_eq!(
        hub.channel_summary(None, &replacement.id)
            .unwrap()
            .workspaces_rev,
        0
    );
}

#[tokio::test]
async fn daemon_room_update_and_workspace_rpcs_emit_channel_updated_events() {
    use cant_protocol::daemon::{ChannelVisibility, ChannelWorkspace};

    let manager = test_manager();
    let mut sub = TestSub::channel_updates(&manager, None).await;

    let root = tempfile::tempdir().unwrap();
    let demo = root.path().canonicalize().unwrap().display().to_string();
    let service = format!("{demo}/service");
    std::fs::create_dir(&service).unwrap();
    let open_resp = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: Some("Workbench".into()),
            name: Some("#ws-room".into()),
            topic: Some("multi workspace".into()),
            workspaces: vec![ChannelWorkspace {
                path: demo.clone(),
                label: Some("demo".into()),
                added_by: None,
            }],
            prompts: None,
            message: None,
            session_id: Some("cli-1".into()),
            handle: Some("coord".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: false,
        },
    )
    .await;
    match open_resp {
        DaemonResponse::ChannelOpened { channel, .. } => {
            assert_eq!(channel.workspaces.len(), 1);
            assert_eq!(channel.workspaces[0].path, demo);
            assert_eq!(channel.group.as_deref(), Some("Workbench"));
        }
        other => panic!("expected ChannelOpened, got {other:?}"),
    }

    // Expect ChannelUpdated event from open.
    match timeout(Duration::from_secs(1), sub.next_event())
        .await
        .unwrap()
    {
        DaemonEvent::ChannelUpdated { channel, .. } => {
            assert_eq!(channel.workspaces.len(), 1);
        }
        other => panic!("expected ChannelUpdated, got {other:?}"),
    }

    let patch = |session_id| DaemonRequest::ChannelUpdate {
        group: Some(None),
        hub: None,
        channel: "#ws-room".into(),
        session_id,
        name: None,
        topic: Some("".into()),
        visibility: Some(ChannelVisibility::Private),
        pinned: Some(true),
        ephemeral: None,
    };
    assert!(matches!(
        rpc(&manager, &patch(Some("visitor".into()))).await,
        DaemonResponse::Error { .. }
    ));
    let DaemonResponse::ChannelUpdatedResp { channel: updated } = rpc(&manager, &patch(None)).await
    else {
        panic!("local admin update failed");
    };
    assert_eq!(updated.visibility, ChannelVisibility::Private);
    assert!(updated.pinned && updated.topic.is_none() && updated.group.is_none());
    let DaemonEvent::ChannelUpdated {
        channel,
        last_message: None,
    } = timeout(Duration::from_secs(1), sub.next_event())
        .await
        .unwrap()
    else {
        panic!("expected a room update without a message");
    };
    assert_eq!(
        serde_json::to_value(channel).unwrap(),
        serde_json::to_value(&updated).unwrap()
    );

    let add_resp = rpc(
        &manager,
        &DaemonRequest::ChannelAddWorkspace {
            channel: "#ws-room".into(),
            path: service.clone(),
            label: Some("svc".into()),
            session_id: Some("cli-1".into()),
        },
    )
    .await;
    match add_resp {
        DaemonResponse::ChannelUpdatedResp { channel } => {
            assert_eq!(channel.workspaces.len(), 2);
        }
        other => panic!("expected ChannelUpdatedResp, got {other:?}"),
    }
    match timeout(Duration::from_secs(1), sub.next_event())
        .await
        .unwrap()
    {
        DaemonEvent::ChannelUpdated { channel, .. } => {
            assert_eq!(channel.workspaces.len(), 2);
        }
        other => panic!("expected ChannelUpdated after add, got {other:?}"),
    }

    let rm_resp = rpc(
        &manager,
        &DaemonRequest::ChannelRemoveWorkspace {
            channel: "#ws-room".into(),
            path: format!("{service}/"),
            session_id: Some("cli-1".into()),
        },
    )
    .await;
    match rm_resp {
        DaemonResponse::ChannelUpdatedResp { channel } => {
            assert_eq!(channel.workspaces.len(), 1);
        }
        other => panic!("expected ChannelUpdatedResp, got {other:?}"),
    }

    let set = DaemonRequest::ChannelSetWorkspaces {
        channel_id: updated.id,
        session_id: Some("cli-1".into()),
        workspaces: Vec::new(),
        expected_workspaces_rev: Some(2),
    };
    let DaemonResponse::ChannelUpdatedResp { channel } = rpc(&manager, &set).await else {
        panic!("set failed")
    };
    assert!(channel.workspaces.is_empty());
    assert_eq!(channel.workspaces_rev, 3);
    assert!(matches!(
        rpc(&manager, &set).await,
        DaemonResponse::Error { .. }
    ));
    // The queued remove may already show the latest summary, but set emits its own event.
    let mut last = None;
    for _ in 0..2 {
        last = Some(
            timeout(Duration::from_secs(1), sub.next_event())
                .await
                .unwrap(),
        );
    }
    let Some(DaemonEvent::ChannelUpdated { channel: live, .. }) = last else {
        panic!("expected set event")
    };
    assert_eq!(live.workspaces_rev, 3);

    let close_resp = rpc(
        &manager,
        &DaemonRequest::ChannelClose {
            channel: "#ws-room".into(),
            summary: Some("wrapped up".into()),
            session_id: Some("cli-1".into()),
        },
    )
    .await;
    match close_resp {
        DaemonResponse::ChannelUpdatedResp { channel } => {
            assert!(channel.closed);
            assert_eq!(channel.summary.as_deref(), Some("wrapped up"));
        }
        other => panic!("expected ChannelUpdatedResp on close, got {other:?}"),
    }

    sub.stop().await;
}

#[tokio::test]
async fn adapter_rejects_stamped_legacy_and_unavailable_managed_attaches() {
    let manager = test_manager();
    let legacy = r#"{"type":"attach_adapter","adapter_id":"bridge","session_id":"visitor","scope":"global","extra":{"launch":"nested"}}"#;
    assert!(matches!(
        raw_ws_rpc(&manager, legacy).await,
        DaemonResponse::AdapterAttached { .. }
    ));
    for frame in [
        legacy.replace("\"extra\"", r#""launch":"demo-launch","extra""#),
        legacy.replace("\"extra\"", r#""la\u0075nch":null,"extra""#),
        r#"{"type":"attach_managed_v1","session_id":"visitor","launch":"demo-launch","adapter_id":"bridge","scope":"session","private_room_aware":true,"capabilities":[]}"#.into(),
    ] {
        assert!(matches!(raw_ws_rpc(&manager, &frame).await, DaemonResponse::Error { message } if !message.contains("demo-launch")));
    }
}

const DEMO_ATTACH_JSON: &str = r#"{"type":"attach_adapter","adapter_id":"bridge","session_id":"visitor","worker_driver":"demo"}"#;

#[tokio::test]
async fn adapter_preserves_utf8_reply_across_output_and_refuses_crossed_updates() {
    use cant_protocol::daemon::{WsClientFrame, WsServerFrame};
    let manager = test_manager();
    let (server, client) = UnixStream::pair().unwrap();
    let task = tokio::spawn(handle_client(
        server,
        manager.clone(),
        CancellationToken::new(),
    ));
    timeout(Duration::from_secs(2), async {
        let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
            .await
            .unwrap();
        ws.send_raw_text(format!(
            r#"{{"kind":"request","id":"a1","request":{DEMO_ATTACH_JSON}}}"#
        ))
        .await
        .unwrap();
        assert!(matches!(
            ws.recv_frame().await.unwrap().unwrap(),
            WsServerFrame::Response {
                response: DaemonResponse::AdapterAttached { .. },
                ..
            }
        ));
        let adapter = manager.adapters().driver_adapter("demo").unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        adapter.pending_caps.lock().unwrap().insert("one".into(), tx);
        adapter
            .outbound
            .try_send(WsServerFrame::InvokeCapability {
                caller_session_id: Some("c1".into()),
                call_id: "one".into(),
                tool_name: "demo_echo".into(),
                args: serde_json::json!({}),
            })
            .unwrap();
        assert!(matches!(
            ws.recv_frame().await.unwrap().unwrap(),
            WsServerFrame::InvokeCapability { ref call_id, .. } if call_id == "one"
        ));
        ws.send_frame(&WsClientFrame::AdapterResult {
            call_id: "one".into(),
            ok: true,
            value: Some(serde_json::json!("é")),
            error: None,
        })
        .await
        .unwrap();
        assert_eq!(rx.await.unwrap().unwrap(), "é");

        ws.send_raw_text(
            r#"{"kind":"request","id":"u1","request":{"type":"update_managed_capabilities_v1","revision":1,"capabilities":[]}}"#
                .into(),
        )
        .await
        .unwrap();
        assert!(matches!(
            ws.recv_frame().await.unwrap().unwrap(),
            WsServerFrame::Response {
                response: DaemonResponse::Error { .. },
                ..
            }
        ));
        assert!(ws.recv_frame().await.unwrap().is_none());
        task.await.unwrap();
        assert!(manager.adapters().driver_adapter("demo").is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn adapter_is_cancellable_on_shutdown_and_fails_pending_calls() {
    use cant_protocol::daemon::WsServerFrame;
    let manager = test_manager();
    let (server, client) = UnixStream::pair().unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(handle_client(server, manager.clone(), stop.clone()));
    let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
        .await
        .unwrap();
    ws.send_raw_text(format!(
        r#"{{"kind":"request","id":"a1","request":{DEMO_ATTACH_JSON}}}"#
    ))
    .await
    .unwrap();
    assert!(matches!(
        ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Response {
            response: DaemonResponse::AdapterAttached { .. },
            ..
        }
    ));
    let adapter = manager.adapters().driver_adapter("demo").unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    adapter
        .pending_caps
        .lock()
        .unwrap()
        .insert("one".into(), tx);
    stop.cancel();
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(manager.adapters().driver_adapter("demo").is_none());
    assert!(rx.await.unwrap().is_err());
}

#[tokio::test]
async fn rotation_policy_v1_socket_negotiates_and_uses_adapter_result() {
    use cant_protocol::daemon::{WsClientFrame, WsServerFrame};
    use serde_json::{json, Value};

    let manager = test_manager();
    let (server, client) = UnixStream::pair().unwrap();
    let task = tokio::spawn(handle_client(
        server,
        manager.clone(),
        CancellationToken::new(),
    ));
    timeout(Duration::from_secs(2), async {
        let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
            .await
            .unwrap();
        let attach = json!({
            "kind":"request",
            "id":"r1",
            "request": {
                "type":"attach_adapter", "adapter_id":"bridge", "session_id":"visitor",
                "scope":"global", "rotation_policy_v1":true
            }
        });
        ws.send_raw_text(attach.to_string()).await.unwrap();
        let ack_frame = ws.recv_frame().await.unwrap().unwrap();
        let ack: Value = serde_json::to_value(&ack_frame).unwrap();
        assert_eq!(
            ack,
            json!({
                "kind":"response",
                "id":"r1",
                "response": {"type":"adapter_attached", "adapter_id":"bridge", "rotation_policy_v1":true}
            })
        );

        for error in [None, Some("declined")] {
            let decision = manager
                .adapters()
                .request_rotation("demo", "ch-1", "pi", 72_000, 100_000, 80)
                .unwrap();
            let frame = ws.recv_frame().await.unwrap().unwrap();
            let frame_json: Value = serde_json::to_value(&frame).unwrap();
            let id = match &frame {
                WsServerFrame::RotationPolicyV1 { call_id, .. } => call_id.clone(),
                other => panic!("expected RotationPolicyV1, got {other:?}"),
            };
            assert_eq!(
                frame_json,
                json!({
                    "kind":"rotation_policy_v1", "call_id":id, "session_id":"demo", "channel_id":"ch-1",
                    "driver":"pi", "used_tokens":72_000, "effective_window":100_000, "threshold":80
                })
            );
            ws.send_frame(&WsClientFrame::AdapterResult {
                call_id: id,
                ok: true,
                value: Some(json!({"rotate": true})),
                error: error.map(String::from),
            })
            .await
            .unwrap();
            assert_eq!(decision.await, error.is_none());
        }
        ws.close().await;
        task.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn guest_policy_v1_socket_negotiates_and_uses_adapter_result() {
    use cant_protocol::daemon::{AgentRole, Backend, WsClientFrame, WsServerFrame};
    use serde_json::{json, Value};

    let manager = test_manager();
    let (server, client) = UnixStream::pair().unwrap();
    let task = tokio::spawn(handle_client(
        server,
        manager.clone(),
        CancellationToken::new(),
    ));
    timeout(Duration::from_secs(2), async {
        let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
            .await
            .unwrap();
        let attach = json!({
            "kind":"request",
            "id":"r1",
            "request": {
                "type":"attach_adapter", "adapter_id":"bridge", "session_id":"visitor",
                "scope":"global", "guest_policy_v1":true
            }
        });
        ws.send_raw_text(attach.to_string()).await.unwrap();
        let ack_frame = ws.recv_frame().await.unwrap().unwrap();
        let ack: Value = serde_json::to_value(&ack_frame).unwrap();
        assert_eq!(
            ack,
            json!({
                "kind":"response",
                "id":"r1",
                "response": {"type":"adapter_attached", "adapter_id":"bridge", "guest_policy_v1":true}
            })
        );

        // Non-private_room_aware adapter is skipped for private rooms.
        assert!(manager
            .adapters()
            .request_guest_policy(
                Some("ch-priv"),
                true,
                AgentRole::Peer,
                "pi",
                &[Backend::Janet, Backend::PsychoScript],
            )
            .is_none());

        for (reply_value, error, expected) in [
            (
                Some(json!({"guest": "psychoscript"})),
                None,
                Some(Backend::PsychoScript),
            ),
            (Some(json!({"guest": null})), None, None),
            (
                Some(json!({"guest": "psychoscript"})),
                Some("declined"),
                None,
            ),
        ] {
            let decision = manager
                .adapters()
                .request_guest_policy(
                    Some("ch-1"),
                    false,
                    AgentRole::Peer,
                    "pi",
                    &[Backend::Janet, Backend::PsychoScript],
                )
                .unwrap();
            let frame = ws.recv_frame().await.unwrap().unwrap();
            let frame_json: Value = serde_json::to_value(&frame).unwrap();
            let id = match &frame {
                WsServerFrame::GuestPolicyV1 { call_id, .. } => call_id.clone(),
                other => panic!("expected GuestPolicyV1, got {other:?}"),
            };
            assert_eq!(
                frame_json,
                json!({
                    "kind":"guest_policy_v1", "call_id":id, "channel_id":"ch-1",
                    "role":"peer", "driver":"pi", "available":["janet", "psychoscript"]
                })
            );
            ws.send_frame(&WsClientFrame::AdapterResult {
                call_id: id,
                ok: true,
                value: reply_value,
                error: error.map(String::from),
            })
            .await
            .unwrap();
            assert_eq!(decision.await, expected);
        }

        // Single available guest skips callback; unknown guest vote is rejected.
        assert!(manager
            .adapters()
            .request_guest_policy(
                None,
                false,
                AgentRole::Steward,
                "agy",
                &[Backend::Janet],
            )
            .is_none());
        let decision = manager
            .adapters()
            .request_guest_policy(
                None,
                false,
                AgentRole::Steward,
                "agy",
                &[Backend::Janet, Backend::PsychoScript],
            )
            .unwrap();
        let frame = ws.recv_frame().await.unwrap().unwrap();
        let id = match &frame {
            WsServerFrame::GuestPolicyV1 { call_id, .. } => call_id.clone(),
            other => panic!("expected GuestPolicyV1, got {other:?}"),
        };
        ws.send_frame(&WsClientFrame::AdapterResult {
            call_id: id,
            ok: true,
            value: Some(json!({"guest": "monty"})),
            error: None,
        })
        .await
        .unwrap();
        assert_eq!(decision.await, None);

        ws.close().await;
        task.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn global_adapter_connection_attaches_and_cleans_up_on_disconnect() {
    use cant_protocol::daemon::{
        AdapterScope, ExternalCapabilitySpec, WsClientFrame, WsServerFrame,
    };

    let manager = test_manager();
    let (server, client) = UnixStream::pair().unwrap();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(handle_client(
        server,
        Arc::clone(&manager),
        shutdown.clone(),
    ));

    let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
        .await
        .unwrap();
    const DOC: &str = "---\nname: demo-guide\ndescription: Demo guide.\n---\nInstructions.";
    let attach = |workbench_skills| DaemonRequest::AttachAdapter {
        workbench_skills,
        rotation_policy_v1: false,
        guest_policy_v1: false,
        private_room_aware: true,
        adapter_id: "global-bridge".into(),
        session_id: "bridge-host".into(),
        scope: AdapterScope::Global,
        capabilities: vec![ExternalCapabilitySpec {
            tool_name: "ext_ping".into(),
            api_path: vec!["ext".into(), "ping".into()],
            description: "global ping".into(),
            params_schema: serde_json::json!({ "type": "object" }),
            result_schema: serde_json::json!({ "type": "object" }),
            positional: None,
        }],
        worker_driver: None,
    };
    ws.send_frame(&WsClientFrame::Request {
        id: "a1".into(),
        idempotency_key: None,
        request: attach(vec![DOC.into()]),
    })
    .await
    .unwrap();

    let ack = ws.recv_frame().await.unwrap().unwrap();
    let serialized = serde_json::to_string(&ack).unwrap();
    assert!(matches!(
        ack,
        WsServerFrame::Response {
            response: DaemonResponse::AdapterAttached { .. },
            ..
        }
    ));
    assert!(!serialized.contains("rotation_policy_v1"));

    // Invalid replacements must not evict an existing registration with the same
    // ID. Invalid updates must not clear its capabilities or skills either.
    for invalid in [
        vec!["no frontmatter".into()],
        vec![DOC.into(), DOC.into()],
        (0..33)
            .map(|i| DOC.replace("demo-guide", &format!("guide-{i}")))
            .collect(),
        vec![format!("{DOC}{}", "a".repeat(256 * 1024))],
    ] {
        let raw = serde_json::to_string(&attach(invalid.clone())).unwrap();
        assert!(matches!(raw_ws_rpc(&manager, &raw).await,
            DaemonResponse::Error { message } if message.to_lowercase().contains("workbench")));
        ws.send_frame(&WsClientFrame::Request {
            id: "update".into(),
            idempotency_key: None,
            request: DaemonRequest::UpdateCapabilities {
                capabilities: vec![],
                workbench_skills: Some(invalid),
            },
        })
        .await
        .unwrap();
        assert!(matches!(ws.recv_frame().await.unwrap().unwrap(),
            WsServerFrame::Response { response: DaemonResponse::Error { message }, .. }
            if message.to_lowercase().contains("workbench")));
        let skills = manager.adapters().workbench_skills_for(None, false);
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].1.iter().next(), Some(("demo-guide", DOC)));
    }

    // Visible from any unrelated session while connected.
    assert_eq!(
        manager
            .adapters()
            .capabilities_for_session("other-session")
            .len(),
        1
    );

    // Disconnecting unregisters the adapter automatically.
    ws.close().await;
    drop(ws);
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(manager
        .adapters()
        .capabilities_for_session("other-session")
        .is_empty());
    assert!(manager
        .adapters()
        .workbench_skills_for(None, false)
        .is_empty());
}

#[tokio::test]
async fn adapter_attach_and_update_report_rejected_invalid_capabilities() {
    use cant_protocol::daemon::{
        AdapterScope, ExternalCapabilitySpec, WsClientFrame, WsServerFrame,
    };

    let manager = test_manager();
    let shutdown = CancellationToken::new();
    let (server, client) = UnixStream::pair().unwrap();
    let task = tokio::spawn(handle_client(
        server,
        Arc::clone(&manager),
        shutdown.clone(),
    ));

    let mut ws = crate::transport::client::WsClient::from_unix_stream(client)
        .await
        .unwrap();
    let attach = DaemonRequest::AttachAdapter {
        workbench_skills: vec![],
        rotation_policy_v1: true,
        guest_policy_v1: false,
        private_room_aware: true,
        adapter_id: "emu-ui".into(),
        session_id: "emu-user".into(),
        scope: AdapterScope::Global,
        capabilities: vec![
            ExternalCapabilitySpec {
                tool_name: "ui/get-state".into(),
                api_path: vec!["ui".into(), "get-state".into()],
                description: "bad hyphen".into(),
                params_schema: serde_json::json!({ "type": "object" }),
                result_schema: serde_json::json!({ "type": "object" }),
                positional: None,
            },
            ExternalCapabilitySpec {
                tool_name: "ui/split".into(),
                api_path: vec!["ui".into(), "split".into()],
                description: "valid".into(),
                params_schema: serde_json::json!({ "type": "object" }),
                result_schema: serde_json::json!({ "type": "object" }),
                positional: None,
            },
        ],
        worker_driver: None,
    };
    ws.send_frame(&WsClientFrame::Request {
        id: "a1".into(),
        idempotency_key: None,
        request: attach,
    })
    .await
    .unwrap();

    match ws.recv_frame().await.unwrap().unwrap() {
        WsServerFrame::Response {
            response:
                DaemonResponse::AdapterAttached {
                    rotation_policy_v1: false,
                    guest_policy_v1: false,
                    adapter_id,
                    rejected_capabilities,
                },
            ..
        } => {
            assert_eq!(adapter_id, "emu-ui");
            assert_eq!(rejected_capabilities.len(), 1);
            assert_eq!(rejected_capabilities[0].tool_name, "ui/get-state");
        }
        other => panic!("expected AdapterAttached, got {other:?}"),
    }

    // Only the valid capability is visible.
    let caps = manager.adapters().capabilities_for_session("any");
    assert_eq!(caps.len(), 1);
    assert_eq!(caps[0].meta().tool_name, "ui/split");

    // A rejected combined update publishes neither half of the snapshot.
    let update = DaemonRequest::UpdateCapabilities {
        workbench_skills: Some(vec![
            "---\nname: demo-guide\ndescription: Demo guide.\n---\nInstructions.".into(),
        ]),
        capabilities: vec![ExternalCapabilitySpec {
            tool_name: "ui/set-chrome".into(),
            api_path: vec!["ui".into(), "set-chrome".into()],
            description: "bad hyphen".into(),
            params_schema: serde_json::json!({ "type": "object" }),
            result_schema: serde_json::json!({ "type": "object" }),
            positional: None,
        }],
    };
    ws.send_frame(&WsClientFrame::Request {
        id: "u1".into(),
        idempotency_key: None,
        request: update,
    })
    .await
    .unwrap();
    match ws.recv_frame().await.unwrap().unwrap() {
        WsServerFrame::Response {
            response: DaemonResponse::Error { message },
            ..
        } => {
            assert!(message.contains("ui/set-chrome"), "{message}");
        }
        other => panic!("expected Error response, got {other:?}"),
    }
    assert!(manager
        .adapters()
        .workbench_skills_for(None, false)
        .is_empty());
    assert_eq!(
        manager.adapters().capabilities_for_session("any")[0]
            .meta()
            .tool_name,
        "ui/split"
    );

    ws.close().await;
    drop(ws);
    timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn daemon_env_filter_strips_ephemeral_vars_and_keeps_user_toolchain_vars() {
    let mut cmd = std::process::Command::new("demo");
    cmd.env("CANT_REPL_LAUNCH", "demo-launch");
    strip_ephemeral_daemon_env(&mut cmd);
    assert!(cmd
        .get_envs()
        .any(|(key, value)| key == "CANT_REPL_LAUNCH" && value.is_none()));
    for stripped in [
        "CARGO_TARGET_DIR",
        "CARGO_BUILD_TARGET_DIR",
        "CARGO_MANIFEST_DIR",
        "CARGO_MANIFEST_PATH",
        "CARGO_CRATE_NAME",
        "CARGO_PRIMARY_PACKAGE",
        "CARGO_MAKEFLAGS",
        "CARGO_ENCODED_RUSTFLAGS",
        "CARGO_PKG_NAME",
        "CARGO_BIN_EXE_cant",
        "BEAVER_RUN_ID",
        "BEAVER_RESULT_FILE",
        "VIRTUAL_ENV",
        "CANT_WORKER",
        "CANT_AGY_CWD",
        "CANT_MCP_CWD",
        "CANT_REPL_GUEST",
        "CANT_WORKER_SESSION_ID",
    ] {
        assert!(
            should_strip_daemon_env(stripped),
            "expected {stripped} to be stripped"
        );
    }

    for kept in [
        "PATH",
        "HOME",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "XDG_RUNTIME_DIR",
        "TMPDIR",
        "TOKIO_WORKER_THREADS",
        "CANT_CONFIG",
        "CANT_SOCKET",
    ] {
        assert!(
            !should_strip_daemon_env(kept),
            "expected {kept} to be preserved"
        );
    }
}

#[tokio::test]
async fn channel_updates_subscription_emits_accessible_lifecycle_and_isolates_dms() {
    let manager = test_manager();
    let cwd = std::path::Path::new("/workspace/demo");
    manager
        .comms()
        .announce("alice", cwd, Some("alice"), None, None)
        .unwrap();
    manager
        .comms()
        .announce("bob", cwd, Some("bob"), None, None)
        .unwrap();
    manager
        .comms()
        .announce("carol", cwd, Some("carol"), None, None)
        .unwrap();

    let mut sub = TestSub::channel_updates(&manager, Some("carol")).await;

    // A private room and its updates must not be visible in a scoped subscription.
    let (server, client) = UnixStream::pair().unwrap();
    let task = tokio::spawn(handle_client(
        server,
        Arc::clone(&manager),
        CancellationToken::new(),
    ));
    let req = DaemonRequest::ChannelOpenPrivate {
        group: None,
        workspaces: None,
        session_id: "alice".into(),
        handle: "alice".into(),
        cwd: "/workspace/demo".into(),
        name: Some("design".into()),
        prompts: Default::default(),
        ephemeral: false,
    };
    let DaemonResponse::ChannelOpened {
        channel,
        message: None,
        ..
    } = exchange_on_stream(client, &req).await.unwrap()
    else {
        panic!("expected a new private room")
    };
    assert_eq!(
        channel.visibility,
        cant_protocol::daemon::ChannelVisibility::Private
    );
    task.await.unwrap();
    manager
        .comms()
        .send_message("alice", cwd, &channel.id, "draft".into())
        .unwrap();
    assert!(manager
        .comms()
        .peek_channel(Some("carol"), &channel.id, 1)
        .is_err());
    assert!(manager.comms().can_access_channel(None, &channel.id));

    // Private DM between alice and bob must NOT leak to carol.
    let dm = manager
        .comms()
        .open_channel(
            "alice",
            cwd,
            crate::comms::OpenChannelOpts {
                to: Some("bob".into()),
                message: Some("secret".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let _ = dm;

    // Public room opened by alice and messaged by bob IS visible to carol.
    let room_id = manager
        .comms()
        .open_channel(
            "alice",
            cwd,
            crate::comms::OpenChannelOpts {
                name: Some("ops".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    manager
        .comms()
        .send_message("bob", cwd, &room_id, "deploy ready".into())
        .unwrap();
    manager
        .comms()
        .close_channel("alice", &room_id, Some("done".into()))
        .unwrap();

    let mut events = Vec::new();
    for _ in 0..3 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(2), sub.next_event())
            .await
            .expect("expected ChannelUpdated event");
        match ev {
            DaemonEvent::ChannelUpdated {
                channel,
                last_message,
            } => events.push((channel, last_message)),
            other => panic!("expected ChannelUpdated, got {other:?}"),
        }
    }

    assert_eq!(events[0].0.id, room_id);
    assert_eq!(events[0].0.name.as_deref(), Some("ops"));
    assert!(events[0].1.is_none());

    assert_eq!(events[1].0.id, room_id);
    assert_eq!(events[1].0.message_count, 1);
    assert_eq!(
        events[1].1.as_ref().map(|m| m.body.as_str()),
        Some("deploy ready")
    );

    assert_eq!(events[2].0.id, room_id);
    assert!(events[2].0.closed);

    sub.stop().await;
}

#[tokio::test]
async fn channel_prompts_rpc_sets_updates_and_clears_prompts() {
    let manager = test_manager();
    let open_resp = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("#prompted".into()),
            topic: None,
            workspaces: Vec::new(),
            prompts: Some(cant_protocol::daemon::RoomPrompts {
                common: Some("  shared guidance  ".into()),
                steward: Some("steward guidance".into()),
                peer: Some("   ".into()),
            }),
            message: None,
            session_id: Some("cli-1".into()),
            handle: Some("coord".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: false,
        },
    )
    .await;
    match open_resp {
        DaemonResponse::ChannelOpened { channel, .. } => {
            assert_eq!(
                channel.prompts,
                Some(cant_protocol::daemon::RoomPrompts {
                    common: Some("shared guidance".into()),
                    steward: Some("steward guidance".into()),
                    peer: None,
                })
            );
        }
        other => panic!("expected ChannelOpened, got {other:?}"),
    }

    let set_resp = rpc(
        &manager,
        &DaemonRequest::ChannelSetPrompts {
            channel: "#prompted".into(),
            prompts: Some(cant_protocol::daemon::RoomPrompts {
                common: Some("updated common".into()),
                steward: None,
                peer: Some("peer guidance".into()),
            }),
            session_id: Some("cli-1".into()),
        },
    )
    .await;
    match set_resp {
        DaemonResponse::ChannelUpdatedResp { channel } => {
            assert_eq!(
                channel.prompts,
                Some(cant_protocol::daemon::RoomPrompts {
                    common: Some("updated common".into()),
                    steward: None,
                    peer: Some("peer guidance".into()),
                })
            );
        }
        other => panic!("expected ChannelUpdatedResp, got {other:?}"),
    }

    let clear_resp = rpc(
        &manager,
        &DaemonRequest::ChannelSetPrompts {
            channel: "#prompted".into(),
            prompts: None,
            session_id: Some("cli-1".into()),
        },
    )
    .await;
    match clear_resp {
        DaemonResponse::ChannelUpdatedResp { channel } => {
            assert!(channel.prompts.is_none());
        }
        other => panic!("expected ChannelUpdatedResp on clear, got {other:?}"),
    }
}

fn restored_session() -> (tempfile::TempDir, Arc<ReplManager>) {
    restored_session_with(Arc::new(StubLang))
}

pub(super) fn restored_session_with(
    language: Arc<dyn crate::language::GuestLanguage>,
) -> (tempfile::TempDir, Arc<ReplManager>) {
    use crate::config::PersistenceConfig;
    use crate::store::{SessionRow, StateStore, StoreOp};
    use cant_protocol::daemon::{AgentRole, SessionStatus, SessionSummary};

    let dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    {
        let (store, _) = StateStore::open(&cfg).unwrap();
        store.send(StoreOp::UpsertSession(Box::new(SessionRow {
            guest_pinned: false,
            repl_guest: Some(language.identity().id.parse().unwrap()),
            summary: SessionSummary {
                id: "sess_dead".into(),
                channel_id: None,
                parent_session_id: None,
                driver: "pi".into(),
                cwd: "/workspace/demo".into(),
                model: None,
                available_models: Vec::new(),
                handle: Some("dead-pi".into()),
                role: AgentRole::Peer,
                status: SessionStatus::Stopped,
                last_error: None,
                resume_mode: None,
                interrupted_turn_seq: None,
                last_turn_metrics: None,
                context_usage: None,
                active_checkpoint_id: None,
                auto_rotate_percent: None,
                last_checkpoint_stats: None,
                node_id: None,
                node_name: None,
            },
            daemon_epoch_id: Some(store.daemon_epoch_id().to_string()),
            driver_handle_json: None,
            in_flight_turn_seq: None,
            interrupted_turn_seq: None,
            resume_mode: None,
            system_prompt: None,
            checkpoint_seed_pending: false,
            next_turn_seq: 0,
            created_at: 100,
            updated_at: 100,
        })));
        store.flush();
        store.shutdown();
    }

    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let manager = Arc::new(ReplManager::with_store(
        language,
        Arc::new(CapabilityCatalog::new()),
        Arc::new(AdapterHub::new()),
        Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        store,
    ));
    (dir, manager)
}

#[tokio::test]
async fn guest_boundary_rejected_eval_does_not_touch_restored_session() {
    let (_dir, manager) = restored_session();
    let sessions = manager.sessions();
    let mut events = sessions.subscribe_events();
    let mut key: cant_protocol::daemon::WorkspaceKey = serde_json::from_value(serde_json::json!({
        "sessionId": "sess_dead", "cwd": "/workspace/demo", "language": "monty"
    }))
    .unwrap();
    let request = cant_protocol::daemon::ReplRequest::Eval {
        code: "answer = 42".into(),
        inputs: Default::default(),
        tool_summary: None,
    };
    for call in [
        DaemonRequest::Repl {
            key: key.clone(),
            request: request.clone(),
        },
        DaemonRequest::ReplAttached {
            key: key.clone(),
            request: request.clone(),
            workspace_id: "old-workspace".into(),
        },
    ] {
        assert!(matches!(rpc(&manager, &call).await,
            DaemonResponse::Error { message } if message.contains("Requested REPL language")));
    }
    assert!(manager.list_workspaces().await.is_empty());

    // The session ID and language survive a restart, but the workspace ID does not.
    key.language = "janet".into();
    key.disabled_namespaces = vec!["files".into()];
    let history = cant_protocol::daemon::ReplRequest::History {
        id: None,
        offset: None,
        limit: None,
    };
    let workspace_id = manager
        .run(key.clone(), history.clone())
        .await
        .unwrap()
        .workspace_id;
    for (id, disabled, expected) in [
        (
            uuid::Uuid::new_v4().to_string(),
            "files",
            "no longer exists",
        ),
        (
            workspace_id.clone(),
            "system",
            "incompatible disabled namespaces",
        ),
    ] {
        let mut attached = key.clone();
        attached.disabled_namespaces = vec![disabled.into()];
        let call = DaemonRequest::ReplAttached {
            key: attached,
            request: request.clone(),
            workspace_id: id,
        };
        assert!(matches!(rpc(&manager, &call).await,
            DaemonResponse::Error { message } if message.contains(expected)));
    }
    manager.store().flush();
    let rows = sessions.session_activities("sess_dead", 10).unwrap();
    assert!(
        events.is_empty() && rows.is_empty(),
        "events: {}, records: {}",
        events.len(),
        rows.len()
    );

    // A compatible attachment inherits the workspace restrictions. Both RPCs
    // emit exactly one start and one persisted completion, with matching IDs.
    let mut attached = key.clone();
    attached.disabled_namespaces.clear();
    for call in [
        DaemonRequest::Repl {
            key,
            request: history.clone(),
        },
        DaemonRequest::ReplAttached {
            key: attached,
            request: history,
            workspace_id,
        },
    ] {
        assert!(
            matches!(rpc(&manager, &call).await, DaemonResponse::Repl(reply) if !reply.is_error)
        );
        let mut activity = |running| {
            let (
                _,
                DaemonEvent::SessionActivity {
                    active,
                    call_id: Some(call_id),
                    ..
                },
            ) = events.try_recv().unwrap()
            else {
                panic!("expected REPL activity");
            };
            assert_eq!(active, running);
            call_id
        };
        let id = activity(true);
        assert_eq!(activity(false), id);
        assert!(events.is_empty());
        manager.store().flush();
        let rows = sessions.session_activities("sess_dead", 10).unwrap();
        assert_eq!(
            rows.iter()
                .filter(|row| row.call_id.as_ref() == Some(&id))
                .count(),
            1
        );
    }
    manager.store().shutdown();
}

#[tokio::test]
async fn session_remove_rpc_deletes_session_and_broadcasts_removed() {
    let (_dir, manager) = restored_session();
    let store = manager.store();
    let mut sub = TestSub::connect(&manager, None, false, false, false, false).await;

    let set_resp = rpc(
        &manager,
        &DaemonRequest::SessionSetModel {
            session_id: "sess_dead".into(),
            driver: None,
            model: "fixture-switched".into(),
            force: true,
        },
    )
    .await;
    assert!(matches!(
        set_resp,
        DaemonResponse::SessionModelSet {
            ref session,
            mode: cant_protocol::daemon::ModelSwitchMode::DeferredOnWake,
        } if session.id == "sess_dead" && session.model.as_deref() == Some("fixture-switched")
    ));

    let ev = timeout(Duration::from_secs(2), sub.next_event())
        .await
        .unwrap();
    assert!(matches!(
        ev,
        DaemonEvent::SessionUpdated { ref session }
            if session.id == "sess_dead"
                && session.model.as_deref() == Some("fixture-switched")
    ));

    let target_cwd = tempfile::tempdir().unwrap();
    // Stopped sessions must reject SessionSetCwd cleanly.
    let stopped_cwd_resp = rpc(
        &manager,
        &DaemonRequest::SessionSetCwd {
            session_id: "sess_dead".into(),
            cwd: target_cwd.path().to_string_lossy().into_owned(),
        },
    )
    .await;
    assert!(matches!(
        stopped_cwd_resp,
        DaemonResponse::Error { ref message } if message.contains("stopped")
    ));

    let resp = rpc(
        &manager,
        &DaemonRequest::SessionRemove {
            session_id: "sess_dead".into(),
        },
    )
    .await;
    assert!(matches!(resp, DaemonResponse::Ok));

    let ev = timeout(Duration::from_secs(2), sub.next_event())
        .await
        .unwrap();
    assert!(matches!(
        ev,
        DaemonEvent::SessionRemoved { ref session_id }
            if session_id == "sess_dead"
    ));

    let missing = rpc(
        &manager,
        &DaemonRequest::SessionRemove {
            session_id: "sess_dead".into(),
        },
    )
    .await;
    assert!(matches!(missing, DaemonResponse::Error { .. }));

    sub.stop().await;
    store.flush();
    store.shutdown();
}

#[tokio::test]
async fn duplicate_daemon_startup_fails_fast_before_manager_factory() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().unwrap();

    // 1. Existing daemon holding DaemonSocketGuard (`<sock>.lock` + listener).
    let sock_locked = dir.path().join("locked.sock");
    let guard = DaemonSocketGuard::bind(&sock_locked)
        .await
        .expect("bind first");
    let called = Arc::new(AtomicBool::new(false));
    let called_flag = Arc::clone(&called);
    let err = run_daemon_with(&sock_locked, move || {
        called_flag.store(true, Ordering::SeqCst);
        Ok(test_manager())
    })
    .await
    .expect_err("duplicate daemon must fail");
    assert!(
        !called.load(Ordering::SeqCst),
        "manager factory must not run when daemon lock is held"
    );
    assert!(
        err.contains("already running"),
        "unexpected duplicate error: {err}"
    );
    guard.cleanup().expect("cleanup first guard");

    // 2. Legacy daemon listening on the socket without `<sock>.lock`.
    let sock_legacy = dir.path().join("legacy.sock");
    let legacy_listener = UnixListener::bind(&sock_legacy).expect("bind legacy listener");
    let called_flag = Arc::clone(&called);
    let err = run_daemon_with(&sock_legacy, move || {
        called_flag.store(true, Ordering::SeqCst);
        Ok(test_manager())
    })
    .await
    .expect_err("duplicate against legacy listener must fail");
    assert!(
        !called.load(Ordering::SeqCst),
        "manager factory must not run when socket is already listening"
    );
    assert!(
        err.contains("already listening"),
        "unexpected legacy listener error: {err}"
    );
    drop(legacy_listener);
    let _ = std::fs::remove_file(&sock_legacy);

    // 3. Factory failure releases both the freshly bound socket and `<sock>.lock`.
    let sock_fail = dir.path().join("factory-fail.sock");
    let err = run_daemon_with(&sock_fail, || Err("simulated store failure".into()))
        .await
        .expect_err("factory error must propagate");
    assert!(
        err.contains("simulated store failure"),
        "unexpected factory error: {err}"
    );
    assert!(
        !sock_fail.exists(),
        "socket should be unlinked when manager factory fails"
    );
    // Retry briefly in case a parallel test thread forked before execve while
    // `sock_fail.lock` was open (O_CLOEXEC clears on execve).
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    let rebound = loop {
        match DaemonSocketGuard::bind(&sock_fail).await {
            Ok(g) => break g,
            Err(e) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
                let _ = e;
            }
            Err(e) => panic!("rebind after factory failure: {e}"),
        }
    };
    rebound.cleanup().expect("cleanup rebound guard");
}

#[tokio::test]
async fn daemon_status_snapshot_reports_workspaces_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("status.sock");
    let mgr = test_manager();
    mgr.store().record_restart(crate::store::RestartEvent {
        reason: cant_protocol::daemon::RestartReason::BudgetEvaluations,
        session_id: "sess_demo".into(),
        cwd: "/workspace/demo".into(),
        evaluations: 10_000,
        source_bytes: 4096,
        timestamp_ms: 1_234,
    });
    let server = tokio::spawn({
        let sock = sock.clone();
        async move { run_daemon(&sock, mgr).await }
    });
    for _ in 0..50 {
        if matches!(
            send_daemon_request_if_running(&sock, &DaemonRequest::Ping).await,
            Ok(Some(DaemonResponse::Pong { .. }))
        ) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let resp = send_daemon_request(&sock, &DaemonRequest::Status)
        .await
        .expect("status request");
    match resp {
        DaemonResponse::Status { status } => {
            assert_eq!(status.repl_restarts.budget_evaluations, 1);
            assert_eq!(status.repl_restarts.total, 1);
            assert_eq!(status.repl_restarts.last_restart_at_ms, Some(1_234));
        }
        other => panic!("unexpected response: {other:?}"),
    }

    let _ = send_daemon_request(&sock, &DaemonRequest::Shutdown).await;
    let _ = server.await;
}

#[test]
fn language_override_rejects_conflicting_or_invalid_values() {
    use std::ffi::OsStr;
    assert!(check_language_override(GuestId::Monty, None).is_ok());
    assert!(check_language_override(GuestId::Monty, Some(OsStr::new(""))).is_ok());
    assert!(check_language_override(GuestId::Monty, Some(OsStr::new("  "))).is_ok());
    assert!(check_language_override(GuestId::Monty, Some(OsStr::new("monty"))).is_ok());

    let conflict = check_language_override(GuestId::Monty, Some(OsStr::new("janet"))).unwrap_err();
    assert!(conflict.contains("CANT_LANGUAGE"));
    assert!(conflict.contains("janet"));

    let bogus = check_language_override(GuestId::Janet, Some(OsStr::new("steel"))).unwrap_err();
    assert!(bogus.contains("CANT_LANGUAGE"));

    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        assert!(check_language_override(GuestId::Janet, Some(OsStr::from_bytes(b"\xff"))).is_err());
    }
}

#[tokio::test]
async fn set_guest_language_validates_preflights_preserves_config_and_handles_noop() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
    let socket = dir.path().join("cant.sock");
    let cfg_path = dir.path().join("config.json");
    let bin_dir = dir.path().join("bin");
    std::fs::create_dir(&bin_dir).unwrap();
    let fake_exe = bin_dir.join("cant");
    std::fs::write(&fake_exe, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&fake_exe, std::fs::Permissions::from_mode(0o700)).unwrap();

    let initial = serde_json::json!({
        "language": "monty",
        "persistence": { "enabled": true, "dataDir": data },
        "pool": { "sccache": "auto" },
        "models": { "default": "demo" },
        "customFutureKey": { "keep": true }
    });
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&initial).unwrap()).unwrap();

    let (store, _) = crate::store::StateStore::open(&crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(data.clone()),
        ..Default::default()
    })
    .unwrap();
    let mgr = Arc::new(
        ReplManager::with_store(
            Arc::new(crate::language::StubMontyLang),
            Arc::new(crate::capability::CapabilityCatalog::new()),
            Arc::new(crate::adapter::AdapterHub::new()),
            Arc::new(crate::jobs::JobManager::new(Arc::new(
                crate::jobs::driver::WorkerDriverRegistry::new(),
            ))),
            Arc::new(store),
        )
        .with_pool_config(CantConfig::load_from(&cfg_path)),
    );
    mgr.sessions().daemon_socket.set(socket.clone()).unwrap();

    // 1. Invalid language rejected without touching config.json.
    let before = std::fs::read_to_string(&cfg_path).unwrap();
    let err = set_guest_language_with(
        &mgr,
        None,
        "steel".into(),
        true,
        None,
        None,
        || Ok(fake_exe.clone()),
        None,
    )
    .await
    .unwrap_err();
    assert!(err.contains("janet") && err.contains("monty") && err.contains("psychoscript"));
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

    // 2. Conflicting CANT_LANGUAGE rejected without touching config.json.
    let err = set_guest_language_with(
        &mgr,
        None,
        "janet".into(),
        true,
        None,
        Some("monty".into()),
        || Ok(fake_exe.clone()),
        None,
    )
    .await
    .unwrap_err();
    assert!(err.contains("CANT_LANGUAGE"));
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

    // 3. A missing sibling runner fails preflight BEFORE mutating config.json.
    for guest in ["janet", "psychoscript"] {
        let err = set_guest_language_with(
            &mgr,
            None,
            guest.into(),
            true,
            None,
            None,
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.contains(&format!("cant-{guest}-runner")),
            "unexpected error: {err}"
        );
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);
    }

    // 4. No-op switch to active language succeeds without restart or write.
    let resp = set_guest_language_with(
        &mgr,
        None,
        "monty".into(),
        true,
        None,
        None,
        || Ok(fake_exe.clone()),
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        resp,
        DaemonResponse::GuestLanguageSet {
            ref language,
            ref previous,
            restart_scheduled: false,
            active_turns: 0,
        } if language == "monty" && previous == "monty"
    ));

    // 5. With a valid sibling cant-janet-runner, switching to janet (restart: false)
    //    atomically updates ONLY "language" and preserves all existing keys.
    let fake_janet_runner = bin_dir.join("cant-janet-runner");
    std::fs::write(&fake_janet_runner, b"runner-fixture").unwrap();
    std::fs::set_permissions(&fake_janet_runner, std::fs::Permissions::from_mode(0o700)).unwrap();
    let resp = set_guest_language_with(
        &mgr,
        None,
        "janet".into(),
        false,
        None,
        None,
        || Ok(fake_exe.clone()),
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        resp,
        DaemonResponse::GuestLanguageSet {
            ref language,
            ref previous,
            restart_scheduled: false,
            active_turns: 0,
        } if language == "janet" && previous == "monty"
    ));
    let after: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    assert_eq!(after["language"], "janet");
    assert_eq!(after["persistence"], initial["persistence"]);
    assert_eq!(after["pool"], initial["pool"]);
    assert_eq!(after["models"], initial["models"]);
    assert_eq!(after["customFutureKey"], initial["customFutureKey"]);

    // 6. Calling again with restart: true schedules restart even though config already says janet.
    let resp = set_guest_language_with(
        &mgr,
        None,
        "janet".into(),
        true,
        Some(5),
        None,
        || Ok(fake_exe.clone()),
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        resp,
        DaemonResponse::GuestLanguageSet {
            ref language,
            ref previous,
            restart_scheduled: true,
            active_turns: 0,
        } if language == "janet" && previous == "monty"
    ));
    assert!(mgr.sessions().wait_stopping().await);
}

#[tokio::test]
async fn set_guest_language_rejects_janet_when_persistence_disabled_without_mutating_config() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("cant.sock");
    let cfg_path = dir.path().join("config.json");
    let bin_dir = dir.path().join("bin");
    std::fs::create_dir(&bin_dir).unwrap();
    let fake_exe = bin_dir.join("cant");
    std::fs::write(&fake_exe, b"#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&fake_exe, std::fs::Permissions::from_mode(0o700)).unwrap();
    let fake_janet = bin_dir.join("cant-janet-runner");
    std::fs::write(&fake_janet, b"runner").unwrap();
    std::fs::set_permissions(&fake_janet, std::fs::Permissions::from_mode(0o700)).unwrap();

    let original = r#"{"language":"monty","persistence":{"enabled":false}}"#;
    std::fs::write(&cfg_path, original).unwrap();

    let mgr =
        Arc::new(ReplManager::for_test_monty().with_pool_config(CantConfig::load_from(&cfg_path)));
    mgr.sessions().daemon_socket.set(socket).unwrap();

    let err = set_guest_language_with(
        &mgr,
        None,
        "janet".into(),
        true,
        None,
        None,
        || Ok(fake_exe.clone()),
        None,
    )
    .await
    .unwrap_err();
    assert!(
        err.contains("persistent storage"),
        "expected preflight_janet error, got: {err}"
    );
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), original);
}

#[tokio::test]
async fn ephemeral_channel_rpcs_promote_discard_and_periodic_gc() {
    use cant_protocol::daemon::DaemonEvent;
    use tokio::time::timeout;

    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().to_path_buf()),
        ephemeral_room_ttl_hours: 1,
        ..Default::default()
    };
    let (store, _) = crate::store::StateStore::open(&cfg).unwrap();
    let manager = Arc::new(ReplManager::with_store(
        Arc::new(crate::language::StubMontyLang),
        Arc::new(crate::capability::CapabilityCatalog::new()),
        Arc::new(crate::adapter::AdapterHub::new()),
        Arc::new(crate::jobs::JobManager::new(Arc::new(
            crate::jobs::driver::WorkerDriverRegistry::new(),
        ))),
        Arc::new(store),
    ));

    let mut sub = TestSub::channel_updates(&manager, None).await;

    // 1. Open persistent room & verify one-way ephemeral guards.
    let DaemonResponse::ChannelOpened {
        channel: persist, ..
    } = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("persist".into()),
            topic: None,
            workspaces: vec![],
            prompts: None,
            message: None,
            session_id: Some("cli-1".into()),
            handle: Some("coord".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: false,
        },
    )
    .await
    else {
        panic!("expected ChannelOpened");
    };
    assert!(!persist.ephemeral);
    assert_eq!(persist.expires_at_ms, None);

    // Re-opening existing persistent room with ephemeral=true MUST fail.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: Some("persist".into()),
                topic: None,
                workspaces: vec![],
                prompts: None,
                message: None,
                session_id: Some("cli-1".into()),
                handle: Some("coord".into()),
                cwd: Some("/workspace/demo".into()),
                ephemeral: true,
            },
        )
        .await,
        DaemonResponse::Error { message } if message.contains("persistent")
    ));

    // Demoting persistent room via ChannelUpdate { ephemeral: Some(true) } MUST fail.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelUpdate {
                channel: persist.id.clone(),
                group: None,
                session_id: None,
                name: None,
                topic: None,
                visibility: None,
                pinned: None,
                hub: None,
                ephemeral: Some(true),
            },
        )
        .await,
        DaemonResponse::Error { message } if message.contains("ephemeral")
    ));

    // 2. Open ephemeral private room -> ephemeral=true, expires_at_ms=Some(...).
    let viewer = crate::sessions::local_kea_id();
    let DaemonResponse::ChannelOpened {
        channel: scratch, ..
    } = rpc(
        &manager,
        &DaemonRequest::ChannelOpenPrivate {
            session_id: viewer.clone(),
            handle: "demo".into(),
            cwd: "/workspace/demo".into(),
            name: Some("quick-ask-1".into()),
            prompts: Default::default(),
            group: None,
            workspaces: Some(vec![]),
            ephemeral: true,
        },
    )
    .await
    else {
        panic!("expected private ephemeral ChannelOpened");
    };
    assert!(scratch.ephemeral);
    let initial_exp = scratch.expires_at_ms.expect("ephemeral expires_at_ms");

    // Pinning clears expires_at_ms; unpinning restores it.
    let DaemonResponse::ChannelUpdatedResp { channel: pinned } = rpc(
        &manager,
        &DaemonRequest::ChannelPin {
            channel: scratch.id.clone(),
            pinned: true,
            session_id: Some(viewer.clone()),
        },
    )
    .await
    else {
        panic!("expected ChannelUpdatedResp");
    };
    assert!(pinned.pinned);
    assert!(pinned.ephemeral);
    assert_eq!(pinned.expires_at_ms, None);

    let DaemonResponse::ChannelUpdatedResp { channel: unpinned } = rpc(
        &manager,
        &DaemonRequest::ChannelPin {
            channel: scratch.id.clone(),
            pinned: false,
            session_id: Some(viewer.clone()),
        },
    )
    .await
    else {
        panic!("expected ChannelUpdatedResp");
    };
    assert!(unpinned.expires_at_ms.unwrap() >= initial_exp);

    // Cannot make an ephemeral room a group hub before promoting it.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelUpdate {
                channel: scratch.id.clone(),
                group: Some(Some("Ops".into())),
                session_id: None,
                name: None,
                topic: None,
                visibility: None,
                pinned: None,
                hub: Some(true),
                ephemeral: None,
            },
        )
        .await,
        DaemonResponse::Error { message } if message.contains("Promote")
    ));

    // Atomic in-place promotion into a grouped hub room succeeds in one RPC!
    let DaemonResponse::ChannelUpdatedResp { channel: promoted } = rpc(
        &manager,
        &DaemonRequest::ChannelUpdate {
            channel: scratch.id.clone(),
            group: Some(Some("Ops".into())),
            session_id: None,
            name: Some("ops-main".into()),
            topic: Some("Promoted thread".into()),
            visibility: None,
            pinned: None,
            hub: Some(true),
            ephemeral: Some(false),
        },
    )
    .await
    else {
        panic!("expected atomic promotion ChannelUpdatedResp");
    };
    assert!(!promoted.ephemeral);
    assert_eq!(promoted.expires_at_ms, None);
    assert_eq!(promoted.name.as_deref(), Some("ops-main"));
    assert_eq!(promoted.group.as_deref(), Some("Ops"));
    assert!(promoted.hub);

    // 3. Open second ephemeral room and discard immediately via ChannelDeleteEphemeral.
    let DaemonResponse::ChannelOpened {
        channel: discard_me,
        ..
    } = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: None,
            topic: Some("throwaway".into()),
            workspaces: vec![],
            prompts: None,
            message: None,
            session_id: Some(viewer.clone()),
            handle: Some("demo".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: true,
        },
    )
    .await
    else {
        panic!("expected unnamed ephemeral ChannelOpened");
    };
    assert!(discard_me.ephemeral);

    // Refuses persistent room.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelDeleteEphemeral {
                session_id: viewer.clone(),
                channel_id: promoted.id.clone(),
            },
        )
        .await,
        DaemonResponse::Error { message } if message.contains("Only ephemeral")
    ));

    // Discards ephemeral room and emits ChannelDeleted to live subscriber.
    let del_resp = rpc(
        &manager,
        &DaemonRequest::ChannelDeleteEphemeral {
            session_id: viewer.clone(),
            channel_id: discard_me.id.clone(),
        },
    )
    .await;
    assert!(matches!(
        del_resp,
        DaemonResponse::ChannelDeleted { ref channel_id } if channel_id == &discard_me.id
    ));

    async fn wait_deleted(sub: &mut TestSub, expected: &str) {
        loop {
            let ev = timeout(Duration::from_secs(2), sub.next_event())
                .await
                .expect("timed out waiting for ChannelDeleted");
            match ev {
                DaemonEvent::ChannelDeleted { channel_id } if channel_id == expected => {
                    return;
                }
                DaemonEvent::ChannelUpdated { .. } => continue,
                other => panic!("unexpected subscription event: {other:?}"),
            }
        }
    }
    wait_deleted(&mut sub, &discard_me.id).await;

    // 4. Periodic live GC (spawn_ephemeral_gc) prunes expired ephemeral channel and notifies subscriber.
    let DaemonResponse::ChannelOpened { channel: stale, .. } = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("stale-scratch".into()),
            topic: None,
            workspaces: vec![],
            prompts: None,
            message: None,
            session_id: Some(viewer.clone()),
            handle: Some("demo".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: true,
        },
    )
    .await
    else {
        panic!("expected stale ephemeral ChannelOpened");
    };
    // Shut down manager1, age `stale` past the 1h TTL in SQLite, and boot manager2 to exercise live periodic GC.
    sub.stop().await;
    manager.store().flush();
    manager.store().shutdown();
    drop(manager);
    let db_path = dir.path().join("cant.db");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE channels SET updated_at = 1 WHERE id = ?1",
            rusqlite::params![&stale.id],
        )
        .unwrap();
    }
    let (store2, _) = crate::store::StateStore::open(&cfg).unwrap();
    let manager2 = Arc::new(ReplManager::with_store(
        Arc::new(crate::language::StubMontyLang),
        Arc::new(crate::capability::CapabilityCatalog::new()),
        Arc::new(crate::adapter::AdapterHub::new()),
        Arc::new(crate::jobs::JobManager::new(Arc::new(
            crate::jobs::driver::WorkerDriverRegistry::new(),
        ))),
        Arc::new(store2),
    ));
    let mut sub2 = TestSub::channel_updates(&manager2, None).await;
    let stop2 = CancellationToken::new();

    let gc_task = spawn_ephemeral_gc(
        Arc::clone(manager2.sessions()),
        Duration::from_millis(20),
        stop2.clone(),
    );
    wait_deleted(&mut sub2, &stale.id).await;
    assert!(manager2.comms().channel_summary(None, &stale.id).is_none());
    assert!(manager2
        .comms()
        .channel_summary(None, &promoted.id)
        .is_some());
    assert!(manager2
        .comms()
        .channel_summary(None, &persist.id)
        .is_some());

    stop2.cancel();
    let _ = gc_task.await;
    sub2.stop().await;
    manager2.store().shutdown();
}

#[tokio::test]
async fn channel_set_workbench_skills_heals_stale_templates_persists_and_enforces_invariants() {
    use cant_protocol::daemon::{ChannelKind, SkillRequest, SkillScope};

    const STALE_STEEL: &str = "---\nname: kea-apps\ndescription: Build Kea views.\n---\n<!--cant:skill-v1-->\n<!--cant:slot mount steel-->(mount-steel)<!--cant:end-->\n";
    const FRESH_JANET: &str = "---\nname: kea-apps\ndescription: Build Kea views.\n---\n<!--cant:skill-v1-->\n<!--cant:slot mount janet-->SECRET_JANET_MOUNT_BODY<!--cant:end-->\n";
    const ROOM_SCOPED: &str =
        "---\nname: room-custom\ndescription: Room guidance.\n---\nKeep room notes tidy.\n";
    const WS_SCOPED: &str =
        "---\nname: ws-custom\ndescription: Workspace guidance.\n---\nFollow workspace style.\n";

    let dir = tempfile::tempdir().unwrap();
    let ws_dir = dir.path().join("demo-ws");
    std::fs::create_dir_all(&ws_dir).unwrap();
    let ws_canon = ws_dir.canonicalize().unwrap();
    let ws_path = ws_canon.display().to_string();

    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().to_path_buf()),
        ..Default::default()
    };
    let boot = |cfg: &crate::config::PersistenceConfig| {
        let (store, _) = crate::store::StateStore::open(cfg).unwrap();
        Arc::new(ReplManager::with_store(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(store),
        ))
    };

    let manager = boot(&cfg);
    let owner = "owner-1".to_owned();
    let peer_b = "peer-b".to_owned();
    manager
        .comms()
        .announce(&owner, &ws_canon, Some("owner"), None, None)
        .unwrap();
    manager
        .comms()
        .announce(&peer_b, &ws_canon, Some("bob"), None, None)
        .unwrap();

    // Open room with workspace mounted.
    let DaemonResponse::ChannelOpened { channel: room, .. } = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("kea".into()),
            topic: None,
            workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                path: ws_path.clone(),
                label: None,
                added_by: None,
            }],
            prompts: None,
            message: None,
            session_id: Some(owner.clone()),
            handle: Some("owner".into()),
            cwd: Some(ws_path.clone()),
            ephemeral: false,
        },
    )
    .await
    else {
        panic!("expected ChannelOpened");
    };

    // Scenario 4 setup: add room-scoped skill, workspace-scoped skill, and override.
    for req in [
        SkillRequest::Add {
            scope: SkillScope::Room(room.id.clone()),
            markdown: ROOM_SCOPED.into(),
        },
        SkillRequest::Add {
            scope: SkillScope::Workspace(ws_path.clone()),
            markdown: WS_SCOPED.into(),
        },
        SkillRequest::SetEnabled {
            scope: SkillScope::Room(room.id.clone()),
            name: "room-custom".into(),
            enabled: Some(false),
        },
    ] {
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::Skills {
                    session_id: owner.clone(),
                    request: req,
                },
            )
            .await,
            DaemonResponse::Ok
        ));
    }

    // Seed stale Steel-only template (simulating legacy pre-Janet room).
    let stale_skills =
        crate::sessions::skills::WorkbenchSkills::try_from(vec![STALE_STEEL.into()]).unwrap();
    manager
        .comms()
        .register_workbench_skills(&owner, &room.id, stale_skills);

    let list_skills = |mgr: &Arc<ReplManager>, room_id: &str| {
        let mgr = Arc::clone(mgr);
        let owner = owner.clone();
        let room_id = room_id.to_owned();
        let ws_path = ws_path.clone();
        async move {
            let DaemonResponse::SkillCatalog { entries } = rpc(
                &mgr,
                &DaemonRequest::Skills {
                    session_id: owner,
                    request: SkillRequest::List {
                        scope: SkillScope::Room(room_id),
                        cwd: ws_path,
                    },
                },
            )
            .await
            else {
                panic!("expected SkillCatalog");
            };
            entries
        }
    };

    // Verify stale Steel template is withheld on Janet before refresh.
    let before = list_skills(&manager, &room.id).await;
    let stale_row = before.iter().find(|e| e.name == "kea-apps").unwrap();
    assert!(!stale_row.effective_enabled);

    // Attach a live ChannelUpdated subscriber to assert ZERO broadcasts and ZERO body leakage.
    let mut sub = TestSub::channel_updates(&manager, None).await;

    // Scenario 1: Heal stale Steel template with fresh Janet template via local-admin RPC.
    let DaemonResponse::ChannelUpdatedResp { channel: updated } = rpc(
        &manager,
        &DaemonRequest::ChannelSetWorkbenchSkills {
            channel_id: room.id.clone(),
            documents: vec![FRESH_JANET.into()],
        },
    )
    .await
    else {
        panic!("expected ChannelUpdatedResp on workbench skill refresh");
    };
    assert_eq!(updated.id, room.id);

    // Idempotent second call with identical documents succeeds as a no-op.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: room.id.clone(),
                documents: vec![FRESH_JANET.into()],
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { ref channel } if channel.id == room.id
    ));

    // Fence the subscription stream with ChannelPin: the very first event must be the pin,
    // proving ChannelSetWorkbenchSkills emitted NO ChannelUpdated events or skill bodies.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelPin {
                channel: room.id.clone(),
                pinned: true,
                session_id: None,
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { .. }
    ));
    let ev = timeout(Duration::from_secs(1), sub.next_event())
        .await
        .unwrap();
    let serialized = serde_json::to_string(&ev).unwrap();
    assert!(!serialized.contains("SECRET_JANET_MOUNT_BODY"));
    assert!(!serialized.contains("kea-apps"));
    let DaemonEvent::ChannelUpdated { channel: ev_ch, .. } = ev else {
        panic!("expected ChannelUpdated for ChannelPin fence, got {ev:?}");
    };
    assert!(ev_ch.pinned);
    assert_eq!(ev_ch.id, room.id);

    sub.stop().await;

    // Verify fresh Janet skill is immediately enabled AND scoped_skills/overrides are untouched.
    let after = list_skills(&manager, &room.id).await;
    let healed = after.iter().find(|e| e.name == "kea-apps").unwrap();
    assert!(healed.effective_enabled);
    let room_custom = after.iter().find(|e| e.name == "room-custom").unwrap();
    assert_eq!(room_custom.room_override, Some(false));
    assert!(!room_custom.effective_enabled);
    let ws_custom = after.iter().find(|e| e.name == "ws-custom").unwrap();
    assert!(ws_custom.effective_enabled);

    // Scenario 3: Invalid workbench skills rejected without mutating existing room skills.
    let malformed = vec!["not valid skill frontmatter".to_owned()];
    let duplicate = vec![FRESH_JANET.to_owned(), FRESH_JANET.to_owned()];
    let too_many: Vec<String> = (0..33)
        .map(|i| format!("---\nname: skill-{i}\ndescription: Skill {i}.\n---\nBody {i}.\n"))
        .collect();
    let oversized = vec![format!(
        "---\nname: huge-skill\ndescription: Oversized.\n---\n{}\n",
        "x".repeat(260 * 1024)
    )];
    for bad_docs in [malformed, duplicate, too_many, oversized] {
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: room.id.clone(),
                    documents: bad_docs,
                },
            )
            .await,
            DaemonResponse::Error { .. }
        ));
    }
    // Existing healed skill must remain untouched after all rejected writes.
    let still_healed = list_skills(&manager, &room.id).await;
    assert!(
        still_healed
            .iter()
            .find(|e| e.name == "kea-apps")
            .unwrap()
            .effective_enabled
    );

    // Scenario 2: Missing, alias, direct, archived, and closed channels rejected without mutation.
    // 2a. Nonexistent channel & name alias (must require channel_id).
    for missing in ["ch-does-not-exist", "#kea"] {
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: missing.into(),
                    documents: vec![],
                },
            )
            .await,
            DaemonResponse::Error { .. }
        ));
    }

    // 2b. Direct channel.
    let DaemonResponse::ChannelSent {
        channel_id: dm_id, ..
    } = rpc(
        &manager,
        &DaemonRequest::ChannelSend {
            target: "@bob".into(),
            body: "hi".into(),
            session_id: Some(owner.clone()),
            handle: Some("owner".into()),
            cwd: Some(ws_path.clone()),
            reply_capabilities: vec![],
        },
    )
    .await
    else {
        panic!("expected direct ChannelSent");
    };
    assert_eq!(
        manager
            .comms()
            .channel_summary(Some(&owner), &dm_id)
            .unwrap()
            .kind,
        ChannelKind::Direct
    );
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: dm_id,
                documents: vec![FRESH_JANET.into()],
            },
        )
        .await,
        DaemonResponse::Error { .. }
    ));

    // 2c. Archived room rejected and existing workbench skills stay intact once restored.
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelArchive {
                channel: room.id.clone(),
                archived: true,
                session_id: None,
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { .. }
    ));
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: room.id.clone(),
                documents: vec![],
            },
        )
        .await,
        DaemonResponse::Error { .. }
    ));
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelArchive {
                channel: room.id.clone(),
                archived: false,
                session_id: None,
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { .. }
    ));
    assert!(
        list_skills(&manager, &room.id)
            .await
            .iter()
            .find(|e| e.name == "kea-apps")
            .unwrap()
            .effective_enabled
    );

    // 2d. Closed room rejected without mutating stored skills.
    let DaemonResponse::ChannelOpened {
        channel: doomed, ..
    } = rpc(
        &manager,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("doomed".into()),
            topic: None,
            workspaces: vec![],
            prompts: None,
            message: None,
            session_id: Some(owner.clone()),
            handle: Some("owner".into()),
            cwd: Some(ws_path.clone()),
            ephemeral: false,
        },
    )
    .await
    else {
        panic!("expected ChannelOpened for doomed room");
    };
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelClose {
                channel: doomed.id.clone(),
                summary: None,
                session_id: None,
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { .. }
    ));
    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: doomed.id.clone(),
                documents: vec![FRESH_JANET.into()],
            },
        )
        .await,
        DaemonResponse::Error { .. }
    ));

    // Scenario 1 persistence: shut down manager1 and boot manager2 from the same SQLite store.
    manager.store().flush();
    manager.store().shutdown();
    drop(manager);

    let manager2 = boot(&cfg);
    let reloaded = list_skills(&manager2, &room.id).await;
    let reloaded_kea = reloaded.iter().find(|e| e.name == "kea-apps").unwrap();
    assert!(reloaded_kea.effective_enabled);
    assert_eq!(
        reloaded
            .iter()
            .find(|e| e.name == "room-custom")
            .unwrap()
            .room_override,
        Some(false)
    );
    assert!(
        reloaded
            .iter()
            .find(|e| e.name == "ws-custom")
            .unwrap()
            .effective_enabled
    );

    // Clearing workbench skills with [] persists across reload too, without touching scoped skills.
    assert!(matches!(
        rpc(
            &manager2,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: room.id.clone(),
                documents: vec![],
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { .. }
    ));
    let cleared = list_skills(&manager2, &room.id).await;
    assert!(cleared.iter().all(|e| e.name != "kea-apps"));
    assert!(cleared.iter().any(|e| e.name == "room-custom"));
    assert!(cleared.iter().any(|e| e.name == "ws-custom"));

    manager2.store().flush();
    manager2.store().shutdown();
    drop(manager2);

    let manager3 = boot(&cfg);
    let after_clear_reload = list_skills(&manager3, &room.id).await;
    assert!(after_clear_reload.iter().all(|e| e.name != "kea-apps"));
    assert!(after_clear_reload.iter().any(|e| e.name == "room-custom"));
    assert!(after_clear_reload.iter().any(|e| e.name == "ws-custom"));
    manager3.store().shutdown();
}

#[tokio::test]
async fn skills_read_rpc_resolves_scoped_db_workbench_disk_conflicts_and_bounds() {
    use cant_protocol::daemon::{SkillOrigin, SkillRequest, SkillScope, MAX_SKILL_BYTES};

    const ROOM_DOC: &str =
        "---\nname: room-guide\ndescription: Room guidance.\n---\nRoom secret body.\n";
    const WS_DOC: &str =
        "---\nname: ws-guide\ndescription: Workspace guidance.\n---\nWorkspace secret body.\n";
    const BUILTIN_DOC: &str =
        "---\nname: builtin-guide\ndescription: Embedded guide.\n---\nEmbedded read-only body.\n";
    const CLASH_ROOM: &str =
        "---\nname: clash-guide\ndescription: Room variant.\n---\nRoom clash body.\n";
    const CLASH_DISK: &str =
        "---\nname: clash-guide\ndescription: Disk variant.\n---\nDisk clash body.\n";
    const DISK_DOC: &str =
        "---\nname: disk-guide\ndescription: Repo disk guide.\n---\nLocal disk body.\n";

    let dir = tempfile::tempdir().unwrap();
    let ws_dir = dir.path().join("demo-ws");
    let other_ws_dir = dir.path().join("other-ws");
    std::fs::create_dir_all(ws_dir.join(".agents/skills/disk-guide")).unwrap();
    std::fs::create_dir_all(ws_dir.join(".agents/skills/clash-guide")).unwrap();
    std::fs::create_dir_all(ws_dir.join(".agents/skills/oversized-guide")).unwrap();
    std::fs::create_dir_all(other_ws_dir.join(".agents/skills/other-disk")).unwrap();
    std::fs::write(ws_dir.join(".agents/skills/disk-guide/SKILL.md"), DISK_DOC).unwrap();
    std::fs::write(
        ws_dir.join(".agents/skills/clash-guide/SKILL.md"),
        CLASH_DISK,
    )
    .unwrap();
    std::fs::write(
        ws_dir.join(".agents/skills/oversized-guide/SKILL.md"),
        format!(
            "---\nname: oversized-guide\ndescription: Too large.\n---\n{}\n",
            "x".repeat(MAX_SKILL_BYTES + 64)
        ),
    )
    .unwrap();
    std::fs::write(
        other_ws_dir.join(".agents/skills/other-disk/SKILL.md"),
        "---\nname: other-disk\ndescription: Other repo.\n---\nOther repo body.\n",
    )
    .unwrap();

    let ws_canon = ws_dir.canonicalize().unwrap();
    let ws_path = ws_canon.display().to_string();
    let other_ws_path = other_ws_dir.canonicalize().unwrap().display().to_string();

    let store = Arc::new(crate::store::StateStore::in_memory());
    let manager = Arc::new(ReplManager::with_store(
        Arc::new(StubLang),
        Arc::new(CapabilityCatalog::new()),
        Arc::new(AdapterHub::new()),
        Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        store,
    ));
    let owner = "owner-1".to_owned();
    let outsider = "outsider-1".to_owned();
    manager
        .comms()
        .announce(&owner, &ws_canon, Some("owner"), None, None)
        .unwrap();
    manager
        .comms()
        .announce(&outsider, &ws_canon, Some("outsider"), None, None)
        .unwrap();

    let DaemonResponse::ChannelOpened { channel: room, .. } = rpc(
        &manager,
        &DaemonRequest::ChannelOpenPrivate {
            group: None,
            name: Some("private-demo".into()),
            workspaces: Some(vec![cant_protocol::daemon::ChannelWorkspace {
                path: ws_path.clone(),
                label: None,
                added_by: None,
            }]),
            prompts: Default::default(),
            session_id: owner.clone(),
            handle: "owner".into(),
            cwd: ws_path.clone(),
            ephemeral: false,
        },
    )
    .await
    else {
        panic!("expected private ChannelOpened");
    };

    for req in [
        SkillRequest::Add {
            scope: SkillScope::Room(room.id.clone()),
            markdown: ROOM_DOC.into(),
        },
        SkillRequest::Add {
            scope: SkillScope::Room(room.id.clone()),
            markdown: CLASH_ROOM.into(),
        },
        SkillRequest::Add {
            scope: SkillScope::Workspace(ws_path.clone()),
            markdown: WS_DOC.into(),
        },
    ] {
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::Skills {
                    session_id: owner.clone(),
                    request: req,
                },
            )
            .await,
            DaemonResponse::Ok
        ));
    }

    assert!(matches!(
        rpc(
            &manager,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: room.id.clone(),
                documents: vec![BUILTIN_DOC.into()],
            },
        )
        .await,
        DaemonResponse::ChannelUpdatedResp { .. }
    ));

    // 1. Direct Room DB read (`cwd: None`): editable=true, exact markdown & digest, path=None.
    let DaemonResponse::SkillDocument {
        name,
        origin,
        digest,
        path,
        markdown,
        editable,
    } = rpc(
        &manager,
        &DaemonRequest::Skills {
            session_id: owner.clone(),
            request: SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "room-guide".into(),
                cwd: None,
                digest: None,
            },
        },
    )
    .await
    else {
        panic!("expected SkillDocument for room-guide");
    };
    assert_eq!(name, "room-guide");
    assert_eq!(origin, SkillOrigin::Room);
    assert_eq!(
        digest,
        blake3::hash(ROOM_DOC.as_bytes()).to_hex().to_string()
    );
    assert_eq!(path, None);
    assert_eq!(markdown, ROOM_DOC);
    assert!(editable);

    // 2. Direct Workspace DB read (`cwd: None`): editable=true, exact markdown & digest.
    let DaemonResponse::SkillDocument {
        name,
        origin,
        digest,
        path,
        markdown,
        editable,
    } = rpc(
        &manager,
        &DaemonRequest::Skills {
            session_id: owner.clone(),
            request: SkillRequest::Read {
                scope: SkillScope::Workspace(ws_path.clone()),
                name: "ws-guide".into(),
                cwd: None,
                digest: None,
            },
        },
    )
    .await
    else {
        panic!("expected SkillDocument for ws-guide");
    };
    assert_eq!(name, "ws-guide");
    assert_eq!(origin, SkillOrigin::Workspace);
    assert_eq!(digest, blake3::hash(WS_DOC.as_bytes()).to_hex().to_string());
    assert_eq!(path, None);
    assert_eq!(markdown, WS_DOC);
    assert!(editable);

    // 3. Embedded workbench built-in (`cwd: Some(ws)`): editable=false, path=None.
    let DaemonResponse::SkillDocument {
        origin,
        path,
        markdown,
        editable,
        ..
    } = rpc(
        &manager,
        &DaemonRequest::Skills {
            session_id: owner.clone(),
            request: SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "builtin-guide".into(),
                cwd: Some(ws_path.clone()),
                digest: None,
            },
        },
    )
    .await
    else {
        panic!("expected SkillDocument for builtin-guide");
    };
    assert_eq!(origin, SkillOrigin::Workbench);
    assert_eq!(path, None);
    assert_eq!(markdown, BUILTIN_DOC);
    assert!(!editable);

    // 4. Writable local disk skill (`cwd: Some(ws)`): editable=true, path=Some(...).
    let DaemonResponse::SkillDocument {
        origin,
        path,
        markdown,
        editable,
        ..
    } = rpc(
        &manager,
        &DaemonRequest::Skills {
            session_id: owner.clone(),
            request: SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "disk-guide".into(),
                cwd: Some(ws_path.clone()),
                digest: None,
            },
        },
    )
    .await
    else {
        panic!("expected SkillDocument for disk-guide");
    };
    assert_eq!(origin, SkillOrigin::SharedRepo);
    assert!(path.as_deref().unwrap().ends_with("disk-guide/SKILL.md"));
    assert_eq!(markdown, DISK_DOC);
    assert!(editable);

    // 5. SkillCatalog stays strictly body-free, and conflicts disambiguate via digest.
    let DaemonResponse::SkillCatalog { entries } = rpc(
        &manager,
        &DaemonRequest::Skills {
            session_id: owner.clone(),
            request: SkillRequest::List {
                scope: SkillScope::Room(room.id.clone()),
                cwd: ws_path.clone(),
            },
        },
    )
    .await
    else {
        panic!("expected SkillCatalog");
    };
    let catalog_json = serde_json::to_string(&entries).unwrap();
    for secret in [
        "Room secret body.",
        "Workspace secret body.",
        "Embedded read-only body.",
        "Room clash body.",
        "Disk clash body.",
        "Local disk body.",
    ] {
        assert!(
            !catalog_json.contains(secret),
            "SkillCatalog leaked body fragment: {secret}"
        );
    }
    let clash_rows: Vec<_> = entries.iter().filter(|e| e.name == "clash-guide").collect();
    assert_eq!(clash_rows.len(), 2);
    assert!(clash_rows.iter().all(|e| e.conflict));

    // Ambiguous read without digest is rejected cleanly.
    let DaemonResponse::Error { message } = rpc(
        &manager,
        &DaemonRequest::Skills {
            session_id: owner.clone(),
            request: SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "clash-guide".into(),
                cwd: Some(ws_path.clone()),
                digest: None,
            },
        },
    )
    .await
    else {
        panic!("expected error for ambiguous conflicted read");
    };
    assert!(message.contains("digest"), "unexpected error: {message}");

    // Disambiguating by digest returns each variant cleanly with editable=false (conflicted).
    for (expected_origin, expected_body) in [
        (SkillOrigin::Room, CLASH_ROOM),
        (SkillOrigin::SharedRepo, CLASH_DISK),
    ] {
        let wanted = blake3::hash(expected_body.as_bytes()).to_hex().to_string();
        let DaemonResponse::SkillDocument {
            origin,
            digest,
            markdown,
            editable,
            ..
        } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "clash-guide".into(),
                    cwd: Some(ws_path.clone()),
                    digest: Some(wanted.clone()),
                },
            },
        )
        .await
        else {
            panic!("expected SkillDocument for disambiguated clash-guide");
        };
        assert_eq!(origin, expected_origin);
        assert_eq!(digest, wanted);
        assert_eq!(markdown, expected_body);
        assert!(!editable);
    }

    // 6. Security & error paths: missing skill, invalid/traversal name, unauthorized room,
    //    unmounted workspace, and > 256 KiB oversized file.
    for (caller, req, expected_substr) in [
        (
            owner.clone(),
            SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "no-such-skill".into(),
                cwd: Some(ws_path.clone()),
                digest: None,
            },
            "not found",
        ),
        (
            owner.clone(),
            SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "../etc/passwd".into(),
                cwd: Some(ws_path.clone()),
                digest: None,
            },
            "Invalid skill name",
        ),
        (
            outsider.clone(),
            SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "room-guide".into(),
                cwd: None,
                digest: None,
            },
            "membership",
        ),
        (
            owner.clone(),
            SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "other-disk".into(),
                cwd: Some(other_ws_path.clone()),
                digest: None,
            },
            "not found",
        ),
        (
            owner.clone(),
            SkillRequest::Read {
                scope: SkillScope::Room(room.id.clone()),
                name: "oversized-guide".into(),
                cwd: Some(ws_path.clone()),
                digest: None,
            },
            "exceeds maximum size",
        ),
    ] {
        let DaemonResponse::Error { message } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: caller,
                request: req,
            },
        )
        .await
        else {
            panic!("expected DaemonResponse::Error containing '{expected_substr}'");
        };
        assert!(
            message.contains(expected_substr),
            "expected '{expected_substr}' in '{message}'"
        );
    }
}
