mod set_cwd;

use super::*;
use crate::capability::{CallContext, CapabilityCatalog, FileCoverageLedger};
use crate::comms::{env::CasExpectation, FailReason, OpenChannelOpts};
use crate::jobs::driver::WorkerDriverRegistry;
use crate::jobs::JobManager;
use crate::language::StubLang;
use cant_protocol::daemon::{DaemonEvent, HarnessKind};
use serde_json::json;
use std::fs;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;

struct MockAcpFixture {
    dir: TempDir,
    script: PathBuf,
}

impl MockAcpFixture {
    fn new(body: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_acp.sh");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nset -eu\n[ \"$#\" = 2 ] && [ \"$1\" = acp ] && [ \"$2\" = --stdio ] || exit 2\n{body}\n"
            ),
        )
        .unwrap();
        Self { dir, script }
    }

    fn launch_config(&self) -> AgyLaunchConfig {
        AgyLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![self.script.as_os_str().to_os_string()],
        }
    }

    fn read_json(&self, name: &str) -> Value {
        let bytes = fs::read(self.dir.path().join(name)).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
}

const HANDSHAKE: &str = r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-1","configOptions":[{"id":"mode","currentValue":"default"}]}}'
"#;

pub(crate) async fn wait_for_status(
    rx: &mut broadcast::Receiver<(String, DaemonEvent)>,
    session_id: &str,
    want: SessionStatus,
) -> SessionSummary {
    timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Ok((sid, DaemonEvent::SessionUpdated { session }))
                    if sid == session_id && session.status == want =>
                {
                    return session;
                }
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(e) => panic!("event stream closed while waiting for {want:?}: {e}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for session {session_id} status {want:?}"))
}

#[tokio::test]
async fn drivers_deliver_eof_and_consume_trailing_stdout_before_reaping() {
    let script = r#"[ -z "${CANT_REPL_LAUNCH+x}" ] || exit 3
        [ -z "${CANT_AGY_CWD+x}" ] || exit 4
        if read -r unwanted; then exit 1; fi
        dd if=/dev/zero bs=1024 count=1024 2>/dev/null || exit 2
        printf '%s' "$CANT_SOCKET" > eof"#;
    let prefix_args = vec!["-c".into(), script.into()];
    let launch = InteractiveLaunchConfig {
        agy: AgyLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: prefix_args.clone(),
        },
        pi: pi_rpc::PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: prefix_args.clone(),
        },
        codex: codex_app::CodexLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args,
        },
    };
    for driver in ["agy", "pi", "codex"] {
        let dir = tempfile::tempdir().unwrap();
        let env = InteractiveSpawnEnv {
            repl_guest: crate::config::GuestId::Janet.into(),
            launch: None,
            session_id: "demo".into(),
            daemon_socket: Some(dir.path().join("daemon.sock")),
            slot_env: [
                ("CANT_SOCKET".into(), "stale.sock".into()),
                ("CANT_REPL_LAUNCH".into(), "stale".into()),
                ("CANT_AGY_CWD".into(), "stale".into()),
            ]
            .into(),
            room_channel: None,
            model: None,
            system_prompt: None,
            session_skills: Default::default(),
            pi_session_file: None,
            resume_handle: None,
            strict_native: false,
            isolate_node_env: false,
        };
        let proc = InteractiveBackend::spawn(driver, &launch, dir.path(), &env).unwrap();
        proc.shutdown().await;
        assert_eq!(
            fs::read_to_string(dir.path().join("eof"))
                .unwrap_or_else(|_| panic!("{driver} missed EOF or blocked on stdout")),
            dir.path().join("daemon.sock").to_str().unwrap(),
            "{driver} must override slot and inherited sockets"
        );
    }
}

#[tokio::test]
async fn managed_pi_uses_bound_socket_from_its_own_working_directory() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().join("worker");
    fs::create_dir(&cwd).unwrap();
    let socket = dir.path().join("bound.sock");
    let guard = crate::daemon::DaemonSocketGuard::bind(&socket)
        .await
        .unwrap();
    let script = r#"read -r init
printf '%s' "$CANT_SOCKET" > socket
echo '{"id":"init-1","type":"response","success":true,"data":{}}'
cat >/dev/null"#;
    let mgr = Arc::new(SessionManager::with_launch_config(
        Arc::new(CommsHub::new()),
        InteractiveLaunchConfig {
            pi: pi_rpc::PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec!["-c".into(), script.into()],
            },
            ..Default::default()
        },
    ));
    let inherited = std::env::var_os("CANT_SOCKET");
    guard.configure_workers(&mgr).unwrap();
    let mut events = mgr.subscribe_events();
    let session = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: cwd.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
    mgr.shutdown_all();
    assert_eq!(
        fs::read_to_string(cwd.join("socket")).unwrap(),
        socket.to_str().unwrap()
    );
    assert_eq!(std::env::var_os("CANT_SOCKET"), inherited);
}

#[tokio::test]
async fn restart_can_be_cancelled_during_the_response_barrier_but_not_after_commit() {
    use crate::daemon::{run_with_relaunch, send_daemon_request_if_running, DaemonSocketGuard};
    use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("demo.sock");
    let guard = DaemonSocketGuard::bind(&path).await.unwrap();
    let manager = Arc::new(crate::repl::ReplManager::for_test());
    let mgr = manager.sessions();
    let response = mgr.response_guard();
    *mgr.gate() = Phase::Draining {
        deadline: tokio::time::Instant::now() + Duration::from_secs(5),
        restart: true,
    };
    let server = tokio::spawn(run_with_relaunch(guard, manager.clone(), |_, _| async {
        panic!("acknowledged operator shutdown must not relaunch")
    }));
    timeout(Duration::from_secs(1), async {
        while !matches!(*mgr.gate(), Phase::Stopping { restart: true, .. }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        send_daemon_request_if_running(&path, &DaemonRequest::Shutdown)
            .await
            .unwrap(),
        Some(DaemonResponse::Ok)
    ));
    drop(response);
    server.await.unwrap().unwrap();
    assert!(!path.exists());
    assert!(mgr.request_shutdown(None).is_err());
}

#[tokio::test]
async fn restart_recovers_in_process_after_spawn_failure_or_early_exit() {
    if crate::daemon::launch_tests::run_isolated(
        "sessions::tests::restart_recovers_in_process_after_spawn_failure_or_early_exit",
    ) {
        return;
    }
    use crate::daemon::{
        launch_replacement, run_with_relaunch, send_daemon_request_if_running, DaemonSocketGuard,
    };
    use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
    for early_exit in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("demo.sock");
        let guard = DaemonSocketGuard::bind(&path).await.unwrap();
        let manager = Arc::new(crate::repl::ReplManager::for_test());
        *manager.sessions().gate() = Phase::Draining {
            deadline: tokio::time::Instant::now() + Duration::from_secs(5),
            restart: true,
        };
        let (attempted, ready) = oneshot::channel();
        let mut attempted = Some(attempted);
        let server = tokio::spawn(run_with_relaunch(guard, manager, move |socket, _| {
            let attempted = attempted.take().unwrap();
            async move {
                let program = if early_exit {
                    let mut command = std::process::Command::new("/bin/sh");
                    command.args(["-c", "exit 1"]);
                    command
                } else {
                    std::process::Command::new(socket.with_extension("missing"))
                };
                let result = launch_replacement(socket, program).await;
                let error = result.as_ref().unwrap_err();
                assert!(
                    error.contains(if early_exit {
                        "exited before readiness"
                    } else {
                        "Failed spawning"
                    }),
                    "{error}"
                );
                attempted.send(()).unwrap();
                result
            }
        }));
        timeout(Duration::from_secs(8), async {
            ready.await.unwrap();
            loop {
                if let Some(DaemonResponse::Pong { pid, .. }) =
                    send_daemon_request_if_running(&path, &DaemonRequest::Ping)
                        .await
                        .unwrap()
                {
                    assert_eq!(pid, std::process::id());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(matches!(
                send_daemon_request_if_running(&path, &DaemonRequest::Shutdown)
                    .await
                    .unwrap(),
                Some(DaemonResponse::Ok)
            ));
            server.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn steward_restart_protects_the_requesting_ticket_then_bounds_peer_drain() {
    if crate::daemon::launch_tests::run_isolated(
        "sessions::tests::steward_restart_protects_the_requesting_ticket_then_bounds_peer_drain",
    ) {
        return;
    }
    use crate::daemon::{run_with_relaunch, DaemonSocketGuard};
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}read -r command || exit 0"));
    let path = fixture.dir.path().join("demo.sock");
    let guard = DaemonSocketGuard::bind(&path).await.unwrap();
    let manager = Arc::new(crate::repl::ReplManager::with_launch(
        Arc::new(StubLang),
        Arc::new(CapabilityCatalog::new()),
        Arc::new(crate::adapter::AdapterHub::new()),
        Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        Arc::new(StateStore::in_memory()),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
    ));
    let mgr = manager.sessions();
    let mut events = mgr.subscribe_events();
    let sid = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
    let caller = mgr.drain.ticket(&sid, DrainPhase::Running);
    caller.set(DrainPhase::Running, Some(1));
    let peer = mgr.drain.ticket("peer", DrainPhase::Running);
    peer.set(DrainPhase::Running, Some(2));
    let (fired, mut received) = oneshot::channel();
    let mut fired = Some(fired);
    let server = tokio::spawn(run_with_relaunch(
        guard,
        manager.clone(),
        move |socket, _| {
            assert!(!socket.exists());
            fired.take().unwrap().send(socket).unwrap();
            std::future::ready(Ok(()))
        },
    ));
    assert_eq!(
        mgr.request_restart(&sid, None, Some(0)).unwrap(),
        (false, 2)
    );
    assert_eq!(
        mgr.request_restart(&sid, None, Some(120)).unwrap(),
        (true, 2)
    );
    assert!(timeout(Duration::from_millis(1100), &mut received)
        .await
        .is_err());
    assert!(mgr.admit().is_ok());
    caller.set(DrainPhase::Finalizing, Some(1));
    drop(caller);
    timeout(Duration::from_secs(1), async {
        while mgr.admit().is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        mgr.request_restart(&sid, None, Some(120)).unwrap(),
        (true, 1)
    );
    assert!(timeout(Duration::from_millis(100), &mut received)
        .await
        .is_err());
    assert_eq!(
        timeout(Duration::from_secs(4), received)
            .await
            .unwrap()
            .unwrap(),
        path
    );
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn client_signal_validates_both_slugs_and_bounds_unicode_reasons() {
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}read -r command || exit 0"));
    let ctx = session_context(&fixture);
    let room = public_room(&ctx, "garden");
    let sid = room_agent(&ctx, &room, "lead", AgentRole::Steward).await;
    let mgr = &ctx.sessions;
    let mut events = mgr.subscribe_events();
    for bad in ["", "A", "-", "a b", "café", "a/b", &"x".repeat(33)] {
        assert!(mgr.client_signal(&sid, bad, "update", None).is_err());
        assert!(mgr.client_signal(&sid, "web", bad, None).is_err());
    }
    let reason = format!("\x1b \n{}", "雪".repeat(241));
    mgr.client_signal(&sid, &"x".repeat(32), "update-v2", Some(&reason))
        .unwrap();
    assert!(
        matches!(events.try_recv().unwrap(), (_, DaemonEvent::ClientSignal {reason:Some(text),..}) if text == "雪".repeat(240))
    );
    assert!(events.try_recv().is_err());
    mgr.shutdown_all();
    mgr.finish_shutdown().await;
}

#[tokio::test]
async fn drain_reaps_nonpooled_eof_leader_without_leaving_a_writer() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
if read -r unexpected; then exit 1; fi
(sleep 1; echo late > escaped) </dev/null >/dev/null 2>&1 &
echo closed > eof
exit 0"#
    ));
    let ctx = session_context(&fixture);
    let mgr = &ctx.sessions;
    let mut events = mgr.subscribe_events();
    let sid = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: ctx.cwd.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
    mgr.shutdown_all();
    mgr.finish_shutdown().await;
    assert!(ctx.cwd.join("eof").exists());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!ctx.cwd.join("escaped").exists());
}

#[tokio::test]
async fn drain_delivers_saturated_addressed_input_exactly_once() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r prompt
echo '{{"jsonrpc":"2.0","id":"gate","method":"session/request_permission","params":{{"sessionId":"acp-1","title":"Continue?","options":[{{"optionId":"yes","name":"Yes","kind":"allow_once"}}]}}}}'
read -r permission
id=10
while :; do
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
    read -r prompt || break
    id=$((id + 1))
done"#
    ));
    let ctx = session_context(&fixture);
    let mgr = &ctx.sessions;
    let room = public_room(&ctx, "garden");
    let sid = room_agent(&ctx, &room, "helper", AgentRole::Peer).await;
    let mut events = mgr.subscribe_events();
    mgr.prompt(&sid, "block".into()).await.unwrap();
    wait_for_status(&mut events, &sid, SessionStatus::WaitingPermission).await;
    for i in 0..64 {
        mgr.prompt(&sid, format!("queued {i}")).await.unwrap();
    }
    for body in ["@helper first", "@helper second"] {
        mgr.publish(|recipients| {
            ctx.comms.send_message_with_position(
                "cli",
                &ctx.cwd,
                &room,
                body.into(),
                None,
                recipients,
            )
        })
        .unwrap();
    }
    let (snapshot, ack) = mgr.request_shutdown(Some(5000)).unwrap();
    drop(ack);
    assert!(
        matches!(
            snapshot,
            cant_protocol::daemon::DaemonResponse::Draining {
                total: 67,
                queued: 66,
                ..
            }
        ),
        "{snapshot:?}"
    );
    mgr.respond_permission(
        &sid,
        &mgr.list_sessions().1[0].request_id,
        Some("yes".into()),
    )
    .unwrap();
    timeout(Duration::from_secs(4), mgr.wait_stopping())
        .await
        .unwrap();
    let (_, turns) = mgr.session_history(&sid).unwrap();
    assert_eq!(turns.len(), 67);
    assert_eq!(turns[64].text, "queued 63");
    assert!(turns[65].text.ends_with("@helper first"));
    assert!(turns[66].text.ends_with("@helper second"));
    mgr.shutdown_all();
    mgr.finish_shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn drain_retains_socket_lock_and_store_until_aborted_supervisor_exits() {
    use crate::daemon::{run_daemon_with_guard, DaemonSocketGuard};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("demo.sock");
    let guard = DaemonSocketGuard::bind(&path).await.unwrap();
    let mgr = Arc::new(crate::repl::ReplManager::for_test());
    let (entered, ready) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    mgr.sessions().drain.supervise(async move {
        entered.send(()).unwrap();
        // Simulate synchronous work in one poll: abort cannot preempt it.
        let _ = blocked.recv_timeout(Duration::from_secs(15));
    });
    ready.await.unwrap();
    let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
    let reply = crate::daemon::send_daemon_request_if_running(
        &path,
        &cant_protocol::daemon::DaemonRequest::Shutdown,
    )
    .await
    .unwrap();
    assert!(matches!(
        reply,
        Some(cant_protocol::daemon::DaemonResponse::Ok)
    ));
    // Both the four-second grace and the one-second abort window have elapsed.
    tokio::time::sleep(Duration::from_millis(5300)).await;
    assert!(!server.is_finished());
    assert!(matches!(DaemonSocketGuard::bind(&path).await, Err(e) if e.contains("lock held")));
    assert!(mgr.store().load_sessions_snapshot().is_ok());
    release.send(()).unwrap();
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(mgr.store().load_sessions_snapshot().is_err());
    assert!(!path.exists());
    // Use the same lock-release barrier as restart (parallel tests can fork
    // and briefly retain the descriptor until exec).
    crate::daemon::shutdown_daemon(&path).await.unwrap();
    DaemonSocketGuard::bind(&path)
        .await
        .unwrap()
        .cleanup()
        .unwrap();
}

#[tokio::test]
async fn drain_tracks_switch_and_transfers_queued_prompts_across_handoff() {
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}\ncat >/dev/null"));
    let script = r#"read -r init
echo '{"id":"init-1","type":"response","success":true,"data":{}}'
while read -r prompt; do echo '{"type":"agent_settled"}'; done"#;
    let mgr = Arc::new(SessionManager::with_launch_config(
        Arc::new(CommsHub::new()),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            pi: pi_rpc::PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec!["-c".into(), script.into()],
            },
            ..Default::default()
        },
    ));
    let mut events = mgr.subscribe_events();
    let sid = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
    let tx = mgr.inner.lock().unwrap().sessions[&sid]
        .runtime
        .commands()
        .unwrap();
    let (reply, outcome) = oneshot::channel();
    mgr.enqueue(
        &sid,
        tx,
        SessionCommand::SetModel {
            driver: Some(InteractiveDriver::Pi),
            model: "demo".into(),
            reply,
        },
    )
    .await
    .unwrap();
    for prompt in ["first", "second"] {
        mgr.prompt(&sid, prompt.into()).await.unwrap();
    }
    let (progress, ack) = mgr.request_shutdown(Some(5000)).unwrap();
    drop(ack);
    assert!(matches!(
        progress,
        cant_protocol::daemon::DaemonResponse::Draining { total: 3, .. }
    ));
    assert_eq!(outcome.await.unwrap().unwrap().1, ModelSwitchMode::Handoff);
    timeout(Duration::from_secs(3), mgr.wait_stopping())
        .await
        .unwrap();
    let (_, history) = mgr.session_history(&sid).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|turn| turn.text.as_str())
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    mgr.shutdown_all();
    mgr.finish_shutdown().await;
}

#[tokio::test]
async fn second_signal_stops_active_acp_without_repeating_cancel() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r prompt
while IFS= read -r notification; do
    printf '%s\n' "$notification" >> cancellations
done
echo closed > eof"#
    ));
    let ctx = session_context(&fixture);
    let mgr = &ctx.sessions;
    let mut events = mgr.subscribe_events();
    let sid = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: ctx.cwd.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    mgr.prompt(&sid, "Review".into()).await.unwrap();
    wait_for_status(&mut events, &sid, SessionStatus::Running).await;
    mgr.shutdown_signal();
    assert!(mgr.prompt(&sid, "late".into()).await.is_err());
    mgr.cancel_turn(&sid).unwrap();
    timeout(Duration::from_secs(3), async {
        while !ctx.cwd.join("cancellations").exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    mgr.shutdown_signal();
    timeout(Duration::from_secs(1), mgr.wait_stopping())
        .await
        .unwrap();
    mgr.shutdown_all();
    mgr.finish_shutdown().await;
    assert_eq!(
        fixture.read_json("cancellations")["method"],
        "session/cancel"
    );
    assert!(ctx.cwd.join("eof").exists());
}

#[tokio::test]
async fn unresponsive_driver_is_killed_and_reaped_and_stalled_stderr_aborted() {
    use tokio::process::Command;
    let mut child = Command::new("/bin/sh")
        .args(["-c", "exec sleep 30"])
        .process_group(0)
        .kill_on_drop(true)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take();
    let mut stdout = tokio::io::BufReader::new(child.stdout.take().unwrap());
    let mut group = child.into();
    let mut stderr = Some(tokio::spawn(std::future::pending::<String>()));
    timeout(
        Duration::from_secs(4),
        driver::shutdown_gracefully(&mut stdin, &mut stdout, &mut group, &mut stderr),
    )
    .await
    .unwrap();
    assert!(stdin.is_none());
    assert!(matches!(group, crate::pool::runtime::GroupChild::Done(_)));
    assert!(timeout(Duration::from_secs(1), stderr.take().unwrap())
        .await
        .unwrap()
        .unwrap_err()
        .is_cancelled());
}

#[tokio::test]
async fn interactive_session_multi_turn_lifecycle_streams_deltas_and_history() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
printf '%s' "$$" > pid
read -r p1
printf '%s' "$p1" > prompt1.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call","title":"Inspect files","status":"in_progress"}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Hello "}}}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"world"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
read -r p2
printf '%s' "$p2" > prompt2.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Second reply"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":11,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: None,
            handle: None,
            parent_session_id: None,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(started.status, SessionStatus::Starting);
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "First prompt".into())
        .await
        .unwrap();

    let mut deltas = String::new();
    let mut saw_activity = false;
    timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await.unwrap() {
                (
                    sid,
                    DaemonEvent::SessionDelta {
                        text,
                        reply_position,
                        ..
                    },
                ) if sid == started.id => {
                    assert_eq!(reply_position, None);
                    deltas.push_str(&text);
                }
                (
                    sid,
                    DaemonEvent::SessionActivity {
                        active: true,
                        summary,
                        ..
                    },
                ) if sid == started.id => {
                    assert!(summary.contains("Inspect files"), "{summary}");
                    saw_activity = true;
                }
                (sid, DaemonEvent::SessionUpdated { session })
                    if sid == started.id && session.status == SessionStatus::Idle =>
                {
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();

    assert_eq!(deltas, "Hello world");
    assert!(saw_activity);

    mgr.prompt(&started.id, "Second prompt".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let (summary, turns) = mgr.session_history(&started.id).unwrap();
    assert_eq!(summary.status, SessionStatus::Idle);
    assert_eq!(turns.len(), 4);
    assert_eq!(turns[0].role, "user");
    assert_eq!(turns[0].text, "First prompt");
    assert_eq!(turns[1].role, "assistant");
    assert_eq!(turns[1].text, "Hello world");
    assert_eq!(turns[2].role, "user");
    assert_eq!(turns[2].text, "Second prompt");
    assert_eq!(turns[3].role, "assistant");
    assert_eq!(turns[3].text, "Second reply");

    let pid: i32 = fs::read_to_string(fixture.dir.path().join("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    mgr.stop_session(&started.id).unwrap();
    let (sessions, pending) = mgr.list_sessions();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].status, SessionStatus::Stopped);
    assert!(pending.is_empty());

    // This fixture ignores EOF: include the 2s graceful window and bounded reap.
    timeout(Duration::from_secs(4), async {
        loop {
            if unsafe { libc::kill(pid, 0) } == -1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("child process was not reaped after stop_session");
}

#[tokio::test]
async fn permission_routing_supports_approval_and_cancellation() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r p1
echo '{{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{{"sessionId":"acp-1","toolCall":{{"title":"Run build","rawInput":{{"cmd":"cargo test"}}}},"options":[{{"optionId":"allow_once","name":"Allow once","kind":"allow_once"}},{{"optionId":"reject_once","name":"Deny","kind":"reject_once"}}]}}}}'
read -r r1
printf '%s' "$r1" > perm_approved.json
echo '{{"jsonrpc":"2.0","id":"perm-2","method":"session/request_permission","params":{{"sessionId":"acp-1","title":"Delete temp file","options":[{{"optionId":"allow_once","name":"Allow once","kind":"allow_once"}}]}}}}'
read -r r2
printf '%s' "$r2" > perm_cancelled.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Done"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: None,
            handle: Some("builder".into()),
            parent_session_id: None,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "Run checks".into()).await.unwrap();

    // First permission: approve with "allow_once".
    let req1 = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok((_, DaemonEvent::SessionPermissionRequested { request })) =
                events.recv().await
            {
                return request;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(req1.session_id, started.id);
    assert_eq!(req1.handle.as_deref(), Some("builder"));
    assert_eq!(req1.title, "Run build");
    assert_eq!(req1.options.len(), 2);

    let (sessions, pending) = mgr.list_sessions();
    assert_eq!(sessions[0].status, SessionStatus::WaitingPermission);
    assert_eq!(pending.len(), 1);
    assert!(req1.requested_at_ms.is_some_and(|ms| ms > 0));
    assert_eq!(pending[0], req1);

    // A stale supervisor may not drain a new generation's permissions or detach its driver.
    let (_, generation) = mgr.live_summary(&started.id).unwrap();
    for end in [RuntimeEnd::Stopped, RuntimeEnd::Error("old failure".into())] {
        assert!(!mgr.finish_runtime(&started.id, generation - 1, end));
        assert_eq!(mgr.list_sessions().1, pending);
        assert_eq!(mgr.live_summary(&started.id).unwrap().1, generation);
    }

    mgr.respond_permission(&started.id, &req1.request_id, Some("allow_once".into()))
        .unwrap();

    // Second permission: cancel with None.
    let mut saw_resolved1 = false;
    let req2 = timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await.unwrap() {
                (_, DaemonEvent::SessionPermissionResolved { request_id, .. })
                    if request_id == req1.request_id =>
                {
                    saw_resolved1 = true;
                }
                (_, DaemonEvent::SessionPermissionRequested { request }) => {
                    return request;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert!(saw_resolved1);
    assert_eq!(req2.title, "Delete temp file");

    mgr.respond_permission(&started.id, &req2.request_id, None)
        .unwrap();

    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    assert_eq!(
        fixture.read_json("perm_approved.json"),
        json!({
            "jsonrpc": "2.0",
            "id": "perm-1",
            "result": {"outcome": {"outcome": "selected", "optionId": "allow_once"}}
        })
    );
    assert_eq!(
        fixture.read_json("perm_cancelled.json"),
        json!({
            "jsonrpc": "2.0",
            "id": "perm-2",
            "result": {"outcome": {"outcome": "cancelled"}}
        })
    );

    mgr.stop_session(&started.id).unwrap();
}

#[tokio::test]
async fn channel_binding_routes_single_peer_and_mention_for_multiple_peers() {
    // Echo-style mock ACP: reads prompts in a loop, replies with its handle + turn number.
    let script_body = format!(
        r#"{HANDSHAKE}
turn=0
while read -r line; do
  turn=$((turn + 1))
  rpc_id=$((9 + turn))
  printf '%s\n' "$line" >> received_prompts.ndjson
  echo "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"ack turn $turn\"}}}}}}}}"
  echo "{{\"jsonrpc\":\"2.0\",\"id\":$rpc_id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
    );

    let fixture_a = MockAcpFixture::new(&script_body);
    let fixture_b = MockAcpFixture::new(&script_body);

    let comms = Arc::new(CommsHub::new());
    comms.touch_peer("user-1", Path::new("/workspace/demo"), HarnessKind::Cli);
    let room = comms
        .open_channel(
            "user-1",
            Path::new("/workspace/demo"),
            OpenChannelOpts {
                name: Some("#demo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    // 1) Single bound session: any peer message routes to it and its reply posts back to the channel.
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture_a.launch_config(),
    ));
    let mut events = mgr.subscribe_events();
    let alpha = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture_a.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: Some("#demo".into()),
            handle: Some("alpha".into()),
            parent_session_id: None,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(alpha.channel_id.as_deref(), Some(room.id.as_str()));
    assert_eq!(alpha.handle.as_deref(), Some("alpha"));
    wait_for_status(&mut events, &alpha.id, SessionStatus::Idle).await;

    human_post(&mgr, "#demo", "hello room");

    // Wait for alpha to finish its turn and post the reply back to #demo.
    timeout(Duration::from_secs(5), async {
        loop {
            let (_, msgs) = comms.peek_channel(Some("user-1"), "#demo", 20).unwrap();
            if msgs
                .iter()
                .any(|m| m.from == alpha.id && m.body == "ack turn 1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("expected single bound session to reply in channel");

    // 2) Add a second session (@beta) to #demo -> now @mention is required.
    let beta = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture_b.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: Some("#demo".into()),
            handle: Some("beta".into()),
            parent_session_id: None,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &beta.id, SessionStatus::Idle).await;

    // Unmentioned message should route to neither alpha nor beta.
    human_post(&mgr, "#demo", "general note without mention");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(mgr.session_history(&alpha.id).unwrap().1.len(), 2);
    assert_eq!(mgr.session_history(&beta.id).unwrap().1.len(), 0);

    // Mentioning @beta should route ONLY to beta (not alpha).
    human_post(&mgr, "#demo", "Hey @beta please check this");

    timeout(Duration::from_secs(5), async {
        loop {
            let (_, msgs) = comms.peek_channel(Some("user-1"), "#demo", 20).unwrap();
            if msgs
                .iter()
                .any(|m| m.from == beta.id && m.body == "ack turn 1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("expected @beta session to reply in channel");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        mgr.session_history(&alpha.id).unwrap().1.len(),
        2,
        "alpha must not receive @beta message"
    );
    assert_eq!(mgr.session_history(&beta.id).unwrap().1.len(), 2);

    mgr.shutdown_all();
}

#[test]
fn mentions_handle_enforces_token_boundaries() {
    assert!(mentions_handle("hi @beta please check", "beta"));
    assert!(mentions_handle("@BETA: status?", "beta"));
    assert!(mentions_handle("(@alpha)", "alpha"));
    assert!(!mentions_handle("email user@beta.example.com", "beta"));
    assert!(!mentions_handle("hi @beta-2", "beta"));
    assert!(!mentions_handle("hi @beta_2", "beta"));
    // Mentions inside inline code or fenced blocks must not wake sibling agents.
    assert!(!mentions_handle(
        "example: `@beta` and ``@beta`` in code",
        "beta"
    ));
    assert!(!mentions_handle(
        "look:\n```\n@beta inside fence\n```\ndone",
        "beta"
    ));
    assert!(mentions_handle(
        "look:\n```\n@beta inside fence\n```\nnow ping @beta for real",
        "beta"
    ));
    assert!(mentions_handle("code `@other` then real @beta", "beta"));
}

#[tokio::test]
async fn pi_retry_reports_only_the_final_attempt_error() {
    let dir = tempfile::tempdir().unwrap();
    let script = r#"
set -eu
read -r init
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
for outcome in recovered exhausted cancelled aborted; do
    read -r prompt
    echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"partial from failed attempt"}}'
    echo '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"temporarily busy"}}'
    echo '{"type":"agent_end","willRetry":true}'
    echo '{"type":"auto_retry_start","attempt":1,"maxAttempts":1,"delayMs":0,"errorMessage":"temporarily busy"}'
    if [ "$outcome" = recovered ]; then
        echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"Ready"}]}}'
        echo '{"type":"auto_retry_end","success":true,"attempt":1}'
    elif [ "$outcome" = aborted ]; then
        echo '{"type":"message_end","message":{"role":"assistant","stopReason":"aborted","errorMessage":"Stopped"}}'
        echo '{"type":"auto_retry_end","success":true,"attempt":1}'
    elif [ "$outcome" = cancelled ]; then
        echo '{"type":"auto_retry_end","success":false,"attempt":1,"finalError":"Retry cancelled"}'
    else
        echo '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"still busy"}}'
        echo '{"type":"auto_retry_end","success":false,"attempt":1,"finalError":"still busy"}'
    fi
    echo '{"type":"agent_settled"}'
done
"#;
    let launch = InteractiveLaunchConfig {
        pi: super::pi_rpc::PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec!["-c".into(), script.into(), "pi".into()],
        },
        ..Default::default()
    };
    let mgr = Arc::new(SessionManager::with_launch_config(
        Arc::new(CommsHub::new()),
        launch,
    ));
    let mut events = mgr.subscribe_events();
    let session = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
    for expected in [
        None,
        Some("still busy"),
        Some("Retry cancelled"),
        Some("Stopped"),
    ] {
        mgr.prompt(&session.id, "Check availability".into())
            .await
            .unwrap();
        let idle = wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
        assert_eq!(idle.last_error.as_deref(), expected);
    }
    let (_, turns) = mgr.session_history(&session.id).unwrap();
    assert_eq!(turns[1].text, "Ready");
    mgr.shutdown_all();
}

#[tokio::test]
async fn pi_coordination_keeps_permissions_but_only_human_replies_stream_and_post() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("mock_pi.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
set -eu
[ "$1" = "--mode" ] && [ "$2" = "rpc" ] && [ "$3" = "--no-session" ] || exit 2
[ "$CANT_WORKER" = "1" ]
read -r init_line
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{}}'
read -r prompt_line
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"tool_execution_start","toolCallId":"tc-1","toolName":"cant_repl","args":{"code":"(room/list)","language":"scheme"}}'
echo '{"type":"extension_ui_request","id":"ui-1","method":"confirm","title":"Apply patch?","message":"Edit src/lib.rs"}'
read -r ui_reply
printf '%s' "$ui_reply" > ui_reply.json
echo '{"type":"tool_execution_end","toolCallId":"tc-1","toolName":"cant_repl","result":"ok","isError":false}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"text","text":"Private progress"}]}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"Done "}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"via pi"}}'
[ "$CANT_WORKER_TURNS" = managed ]
case "$prompt_line" in *"[coordination · "*) ;; *) exit 3;; esac
echo '{"type":"agent_end"}'
echo '{"type":"agent_settled"}'
read -r question
case "$question" in *"[room reply · "*) ;; *) exit 4;; esac
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Answer"}}'
echo '{"type":"agent_settled"}'
exec sleep 30
"#,
    )
    .unwrap();

    let comms = Arc::new(CommsHub::new());
    let launch = InteractiveLaunchConfig {
        pi: super::pi_rpc::PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![script.as_os_str().to_os_string()],
        },
        ..Default::default()
    };
    let mgr = Arc::new(SessionManager::with_launch_config(
        Arc::clone(&comms),
        launch,
    ));
    let mut events = mgr.subscribe_events();

    let summary = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            handle: Some("chief".into()),
            channel: Some("#reviews".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &summary.id, SessionStatus::Idle).await;
    let mut stream = mgr.subscribe_events();
    let channel = summary.channel_id.as_deref().unwrap();

    mgr.prompt(&summary.id, "inspect workspace".into())
        .await
        .unwrap();

    let perm_id = timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await {
                Ok((sid, DaemonEvent::SessionPermissionRequested { request }))
                    if sid == summary.id =>
                {
                    assert_eq!(request.title, "Apply patch?");
                    return request.request_id;
                }
                Ok(_) => continue,
                Err(e) => panic!("stream closed: {e}"),
            }
        }
    })
    .await
    .expect("expected pi extension_ui_request permission");

    // The human's question is queued while the private task awaits approval.
    mgr.publish(|recipients| {
        comms.send_message_with_position(
            "human",
            dir.path(),
            channel,
            "@chief what changed?".into(),
            None,
            recipients,
        )
    })
    .unwrap();
    mgr.respond_permission(&summary.id, &perm_id, Some("allow".into()))
        .unwrap();
    wait_for_status(&mut events, &summary.id, SessionStatus::Idle).await;
    wait_for_status(&mut events, &summary.id, SessionStatus::Idle).await;

    let (_, turns) = mgr.session_history(&summary.id).unwrap();
    assert_eq!(turns.len(), 4);
    assert_eq!(turns[1].text, "Private progress\n\nDone via pi");
    assert_eq!(turns[3].text, "Answer");
    let mut streamed = String::new();
    let mut tools = 0;
    while let Ok((_, event)) = stream.try_recv() {
        match event {
            DaemonEvent::SessionDelta {
                text,
                reply_position,
                ..
            } => {
                assert!(reply_position.is_some());
                streamed.push_str(&text);
            }
            DaemonEvent::SessionActivity { .. } => tools += 1,
            _ => {}
        }
    }
    assert_eq!(tools, 2);
    assert_eq!(streamed, "Answer");
    let (_, messages) = comms.peek_channel(Some("human"), channel, 10).unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[1].body, "Answer");
    let reply_json: Value =
        serde_json::from_slice(&fs::read(dir.path().join("ui_reply.json")).unwrap()).unwrap();
    assert_eq!(reply_json["type"], "extension_ui_response");
    assert_eq!(reply_json["confirmed"], true);

    mgr.shutdown_all();
}

#[tokio::test]
async fn codex_app_server_session_streams_deltas_and_approvals() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("mock_codex.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
set -eu
[ "$1" = "app-server" ] || exit 2
[ "$CANT_WORKER" = "1" ]
read -r init_line
echo '{"id":1,"result":{"serverInfo":{"name":"mock-codex"}}}'
read -r initialized_line
read -r thread_line
echo '{"id":2,"result":{"thread":{"id":"th-1"}}}'
read -r turn_line
echo '{"id":3,"result":{"turn":{"id":"tu-1"}}}'
echo '{"id":99,"method":"item/commandExecution/requestApproval","params":{"command":"cargo test"}}'
read -r appr_reply
printf '%s' "$appr_reply" > appr_reply.json
echo '{"method":"item/agentMessage/delta","params":{"threadId":"th-1","turnId":"tu-1","itemId":"m1","delta":"Codex "}}'
echo '{"id":100,"method":"item/commandExecution/requestApproval","params":{"command":"cargo test"}}'
read -r appr_reply
echo '{"method":"item/agentMessage/delta","params":{"threadId":"th-1","turnId":"tu-1","itemId":"m1","delta":"ready"}}'
echo '{"method":"turn/completed","params":{"threadId":"th-1","turn":{"id":"tu-1","status":"completed","items":[]}}}'
read -r turn_line
echo '{"id":4,"result":{"turn":{"id":"tu-2"}}}'
echo '{"method":"turn/completed","params":{"threadId":"th-1","turn":{"id":"tu-2","status":"completed","items":[{"type":"agentMessage","text":"Unstreamed"}]}}}'
exec sleep 30
"#,
    )
    .unwrap();

    let comms = Arc::new(CommsHub::new());
    let launch = InteractiveLaunchConfig {
        codex: super::codex_app::CodexLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![script.as_os_str().to_os_string()],
        },
        ..Default::default()
    };
    let mgr = Arc::new(SessionManager::with_launch_config(
        Arc::clone(&comms),
        launch,
    ));
    let mut events = mgr.subscribe_events();

    let id = comms
        .open_channel(
            "user",
            dir.path(),
            OpenChannelOpts {
                name: Some("#demo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let summary = mgr
        .start_session(StartSessionOpts {
            driver: "codex".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            handle: Some("codex".into()),
            channel: Some(id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &summary.id, SessionStatus::Idle).await;

    let post = |from, body: &str| {
        mgr.publish(|recipients| {
            comms.send_message_with_position(from, dir.path(), &id, body.into(), None, recipients)
        })
        .unwrap()
    };
    post("user", "run tests");

    // Approvals gate the two chunks: post an update before the first, then a
    // human follow-up while the reply is visible. Only the former is the anchor.
    let mut positions = Vec::new();
    timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await.unwrap().1 {
                DaemonEvent::SessionPermissionRequested { request } => {
                    assert!(request.title.contains("cargo test"));
                    if positions.is_empty() {
                        post(&summary.id, "Starting tests");
                    } else {
                        post("user", "Any updates?");
                    }
                    mgr.respond_permission(&summary.id, &request.request_id, Some("accept".into()))
                        .unwrap();
                }
                DaemonEvent::SessionDelta { reply_position, .. } => {
                    positions.push(reply_position.unwrap());
                }
                DaemonEvent::SessionUpdated { session }
                    if session.status == SessionStatus::Idle =>
                {
                    break
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(positions.len(), 2);
    assert_eq!(positions[0].after_seq, 2);
    assert_eq!(positions[1], positions[0]);

    // The queued turn has a final answer but no streamed text.
    wait_for_status(&mut events, &summary.id, SessionStatus::Idle).await;
    let (_, messages) = comms.peek_channel(Some("user"), &id, 10).unwrap();
    assert_eq!(messages.len(), 5);
    assert_eq!(messages[2].body, "Any updates?");
    assert_eq!(messages[3].body, "Codex ready");
    assert_eq!(messages[3].reply_position, Some(positions[0]));
    assert_eq!(messages[4].body, "Unstreamed");
    assert_eq!(messages[4].reply_position, None);
    let (_, turns) = mgr.session_history(&summary.id).unwrap();
    assert_eq!(turns.len(), 4);
    assert_eq!(turns[1].text, "Codex ready");
    let reply_json: Value =
        serde_json::from_slice(&fs::read(dir.path().join("appr_reply.json")).unwrap()).unwrap();
    assert_eq!(reply_json["result"]["decision"], "accept");

    mgr.shutdown_all();
}

#[tokio::test]
async fn steward_fallback_and_specialist_bypass_routing_with_headless_room_inheritance() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
i=0
while read -r line; do
  i=$((i + 1))
  rpc_id=$((9 + i))
  echo "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"room=${{CANT_ROOM_CHANNEL:-}}\"}}}}}}}}"
  echo "{{\"jsonrpc\":\"2.0\",\"id\":$rpc_id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
    ));
    let comms = Arc::new(CommsHub::new());
    let room = comms
        .open_channel(
            "user-1",
            Path::new("/workspace/demo"),
            OpenChannelOpts {
                name: Some("#steward-room".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let steward = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#steward-room".into()),
            handle: Some("chief".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let specialist = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#steward-room".into()),
            handle: Some("specialist".into()),
            role: AgentRole::Peer,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &specialist.id, SessionStatus::Idle).await;

    human_post(&mgr, "#steward-room", "what is the plan?");
    timeout(Duration::from_secs(5), async {
        loop {
            if mgr.session_history(&steward.id).unwrap().1.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("steward should receive unaddressed message");
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(mgr.session_history(&specialist.id).unwrap().1.len(), 0);

    human_post(&mgr, "#steward-room", "@specialist check module X");
    timeout(Duration::from_secs(5), async {
        loop {
            if mgr.session_history(&specialist.id).unwrap().1.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("specialist should receive @mention");
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        mgr.session_history(&steward.id).unwrap().1.len(),
        2,
        "steward must not wake on explicit @specialist mention"
    );

    let child = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: None,
            handle: Some("scout".into()),
            parent_session_id: Some(steward.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;
    assert_eq!(child.channel_id, None);
    assert_eq!(
        mgr.room_channel_for_session(&child.id).as_deref(),
        Some(room.id.as_str())
    );

    mgr.prompt(&child.id, "report your room".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;
    let (_, turns) = mgr.session_history(&child.id).unwrap();
    assert_eq!(turns[1].text, format!("room={}", room.id));

    mgr.shutdown_all();
}

#[tokio::test]
async fn same_handles_in_different_rooms_route_mentions_only_within_their_room() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
i=0
while read -r line; do
  i=$((i + 1))
  rpc_id=$((9 + i))
  echo "{{\"jsonrpc\":\"2.0\",\"id\":$rpc_id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
    ));
    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();
    let start = |room: &str, handle: &str, role: AgentRole| {
        mgr.start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some(room.into()),
            handle: Some(handle.into()),
            role,
            ..Default::default()
        })
    };

    let mut ids = HashMap::new();
    for room in ["#alpha", "#beta"] {
        for (handle, role) in [("steward", AgentRole::Steward), ("ui", AgentRole::Peer)] {
            let session = start(room, handle, role).await.unwrap();
            assert_eq!(session.handle.as_deref(), Some(handle));
            wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
            ids.insert((room, handle), session.id);
        }
    }

    let err = start("#alpha", "steward", AgentRole::Steward)
        .await
        .unwrap_err();
    assert!(err.contains("already in use"), "{err}");

    human_post(&mgr, "#beta", "@steward hi");
    let beta_steward = &ids[&("#beta", "steward")];
    timeout(Duration::from_secs(5), async {
        while mgr.session_history(beta_steward).unwrap().1.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("#beta steward should receive its @mention");
    tokio::time::sleep(Duration::from_millis(100)).await;
    for key in [("#alpha", "steward"), ("#alpha", "ui"), ("#beta", "ui")] {
        assert!(
            mgr.session_history(&ids[&key]).unwrap().1.is_empty(),
            "{key:?} must not wake on #beta's @steward"
        );
    }

    mgr.shutdown_all();
}

fn session_context(fixture: &MockAcpFixture) -> CallContext {
    session_context_with_hub(fixture, Arc::new(CommsHub::new()))
}

fn session_context_with_hub(fixture: &MockAcpFixture, comms: Arc<CommsHub>) -> CallContext {
    let sessions = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    let catalog = Arc::new(CapabilityCatalog::new());
    register_session_capabilities(&catalog);

    CallContext {
        cwd: fixture.dir.path().to_path_buf(),
        session_id: "caller-1".into(),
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
        comms,
        sessions,
    }
}

pub(crate) fn repl_reply(text: String) -> ReplToolResponse {
    ReplToolResponse {
        text,
        is_error: false,
        workspace_id: "demo".into(),
        generation: 1,
        submission_id: Some(1),
        status: "ok".into(),
        raw_value: Some(json!({"kind":"python"})),
        completion_names: Vec::new(),
    }
}

fn begin_eval(mgr: &SessionManager, sid: &str, call: &str) -> Option<ReplReceipt> {
    begin_admitted_eval(mgr, ReplAdmission::Plain(sid), call)
}

fn begin_admitted_eval(
    mgr: &SessionManager,
    admission: ReplAdmission<'_>,
    call: &str,
) -> Option<ReplReceipt> {
    mgr.begin_managed_repl(
        admission,
        call.into(),
        "repl eval".into(),
        "repl eval".into(),
        Some("42".into()),
        Some(mgr.language.program_format.into()),
    )
}

#[tokio::test]
async fn session_previews_require_local_viewer_and_current_direct_binding() {
    use cant_protocol::daemon::{DaemonResponse, ReplToolResponse};
    use cant_protocol::runner::{encode_frame, DEFAULT_MAX_PROTOCOL_BYTES};

    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let ctx = session_context(&fixture);
    let mgr = &ctx.sessions;
    let viewer = previews::local_kea_id();
    let start = |handle: &str, room: Option<&str>, parent: Option<&str>| StartSessionOpts {
        driver: "agy".into(),
        cwd: ctx.cwd.to_string_lossy().into_owned(),
        channel: room.map(String::from),
        parent_session_id: parent.map(String::from),
        handle: Some(handle.into()),
        ..Default::default()
    };
    let a = mgr
        .start_session(start("a", Some("#demo"), None))
        .await
        .unwrap();
    let id = a.channel_id.as_deref().unwrap();
    let b = mgr.start_session(start("b", Some(id), None)).await.unwrap();
    let child = mgr
        .start_session(start("child", None, Some(&a.id)))
        .await
        .unwrap();
    assert_eq!(mgr.room_channel_for_session(&child.id).as_deref(), Some(id));
    let view = json!({"kind":"demo.card/v1","type":"text","text":"x".repeat(512 * 1024 - 64)});
    let reply = ReplToolResponse {
        text: "truncated".into(),
        is_error: false,
        workspace_id: "demo".into(),
        generation: 1,
        submission_id: Some(1),
        status: "ok".into(),
        raw_value: Some(json!({"kind":"janet","view":view})),
        completion_names: Vec::new(),
    };
    let read = || mgr.session_previews(&viewer, id).unwrap();
    let capture = |sid: &str, call: &str| {
        if let Some(receipt) = begin_eval(mgr, sid, call) {
            assert!(mgr.complete_managed_repl(receipt, true, &reply, reply.text.clone(), None));
        }
    };
    capture(&a.id, "repl-unregistered");
    assert!(read().is_empty());
    mgr.preludes.register_test_kind("demo.card/v1");
    for sid in [&child.id, &viewer, "cli-demo"] {
        capture(sid, "repl-skip");
    }
    assert!(read().is_empty());
    capture(&a.id, "repl-old");
    for i in 1..=6 {
        capture(&b.id, &format!("repl-{i}"));
    }
    capture(&a.id, "repl-new");
    let entries = read();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[0].session_id, a.id);
    assert_eq!(entries[0].call_id, "repl-new");
    assert_eq!(entries[0].revision, 2);
    assert_eq!(entries[0].view, view);
    assert_eq!(entries[1].revision, 6);
    assert_eq!(entries[2].call_id, "repl-5");
    let frame = DaemonResponse::SessionPreviews {
        channel_id: id.into(),
        entries,
    };
    encode_frame(&frame, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();

    assert!(mgr.session_previews(&a.id, id).is_err());
    assert!(mgr
        .session_previews(&format!("{viewer}-other"), id)
        .is_err());
    assert!(mgr.session_previews(&viewer, "#demo").is_err());
    let private = ctx
        .comms
        .open_private_room(
            "owner",
            "editor",
            &ctx.cwd,
            Some("other"),
            Default::default(),
        )
        .unwrap();
    assert!(mgr.session_previews(&viewer, &private.id).is_err());
    let other = ctx
        .comms
        .open_private_room(&viewer, "local", &ctx.cwd, Some("mine"), Default::default())
        .unwrap();
    assert!(mgr.session_previews(&viewer, &other.id).unwrap().is_empty());

    // Losing the actual binding or the room membership invalidates even cached views.
    {
        let mut inner = mgr.inner.lock().unwrap();
        inner.sessions.get_mut(&a.id).unwrap().summary.channel_id = None;
    }
    assert_eq!(read().len(), 3);
    mgr.unmount_prelude("demo".into()).await.unwrap();
    assert!(read().is_empty());
    mgr.preludes.register_test_kind("demo.card/v1");
    assert_eq!(read().len(), 3);
    ctx.comms.leave_channel(&b.id, id).unwrap();
    assert!(read().is_empty());
    ctx.comms.close_channel(&viewer, id, None).unwrap();
    assert!(mgr.session_previews(&viewer, id).is_err());
    mgr.shutdown_all();
}

#[tokio::test]
async fn private_room_only_admin_can_invite_and_steward_slot_is_exclusive() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let mut ctx = session_context(&fixture);
    let room = ctx
        .comms
        .open_private_room(
            "owner",
            "editor",
            &ctx.cwd,
            Some("design"),
            Default::default(),
        )
        .unwrap();
    let opts = StartSessionOpts {
        driver: "agy".into(),
        cwd: ctx.cwd.to_string_lossy().into_owned(),
        channel: Some(room.id.clone()),
        role: AgentRole::Steward,
        handle: Some("leader".into()),
        ..Default::default()
    };
    let mut events = ctx.sessions.subscribe_events();
    let invited = ctx.sessions.start_session(opts.clone()).await.unwrap();
    wait_for_status(&mut events, &invited.id, SessionStatus::Idle).await;
    assert!(ctx
        .sessions
        .start_session(StartSessionOpts {
            handle: Some("second".into()),
            ..opts.clone()
        })
        .await
        .is_err());
    let cap = |op: &str| {
        ctx.catalog
            .get_by_api_path(&["sessions".into(), op.into()])
            .unwrap()
    };
    ctx.sessions.register_permission(
        &invited.id,
        None,
        json!(1),
        PermissionRequest {
            requested_at_ms: None,
            request_id: "access".into(),
            session_id: invited.id.clone(),
            handle: None,
            title: "Review changes".into(),
            detail: None,
            options: Vec::new(),
        },
    );
    let sessions = cap("list").call(&ctx, json!({})).await.unwrap();
    assert_eq!(sessions["sessions"], json!([]));
    assert_eq!(sessions["pendingPermissions"], json!([]));
    for op in ["prompt", "rename", "setModel", "setCwd", "stop", "remove"] {
        let args = json!({
            "sessionId": invited.id, "handle": "outsider", "prompt": "check", "model": "other", "cwd": "/tmp"
        });
        let res = cap(op).call(&ctx, args).await;
        assert!(res.is_err(), "{op}");
    }
    // Even a CLI capability is scoped: a private session must first be visible.
    ctx.session_id = "cli".into();
    ctx.comms.peer_me(&ctx.session_id, &ctx.cwd);
    assert!(cap("remove")
        .call(&ctx, json!({"sessionId": invited.id}))
        .await
        .is_err());
    assert!(ctx.comms.can_access_channel(Some(&invited.id), &room.id));
    for caller in ["caller-1", invited.id.as_str()] {
        ctx.session_id = caller.into();
        for channel in [&*room.id, "#design"] {
            let res = cap("start")
                .call(
                    &ctx,
                    json!({"driver":"agy","cwd":opts.cwd,"channel":channel,"handle":"another"}),
                )
                .await;
            assert!(res.is_err());
        }
    }
    let sessions = cap("list").call(&ctx, json!({})).await.unwrap();
    assert_eq!(sessions["sessions"][0]["id"], invited.id);
    assert_eq!(sessions["pendingPermissions"][0]["requestId"], "access");
    assert!(sessions["pendingPermissions"][0]["requestedAtMs"].is_u64());
    let child = ctx
        .sessions
        .start_session(StartSessionOpts {
            channel: None,
            role: AgentRole::Peer,
            parent_session_id: Some(invited.id.clone()),
            ..opts
        })
        .await
        .unwrap();
    assert_eq!(ctx.sessions.room_channel_for_session(&child.id), None);
    ctx.sessions.stop_session(&invited.id).unwrap();
    assert!(!ctx.comms.can_access_channel(Some(&invited.id), &room.id));
    ctx.sessions.shutdown_all();
}

#[tokio::test]
async fn session_repl_capabilities_start_list_and_stop() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let ctx = session_context(&fixture);
    let catalog = &ctx.catalog;

    let start_cap = catalog
        .get_by_api_path(&["sessions".into(), "start".into()])
        .expect("sessions/start registered");
    let list_cap = catalog
        .get_by_api_path(&["sessions".into(), "list".into()])
        .expect("sessions/list registered");
    let rename_cap = catalog
        .get_by_api_path(&["sessions".into(), "rename".into()])
        .expect("sessions/rename registered");
    let stop_cap = catalog
        .get_by_api_path(&["sessions".into(), "stop".into()])
        .expect("sessions/stop registered");
    let remove_cap = catalog
        .get_by_api_path(&["sessions".into(), "remove".into()])
        .expect("sessions/remove registered");

    let started = start_cap
        .call(
            &ctx,
            json!({
                "driver": "agy",
                "cwd": fixture.dir.path().to_string_lossy(),
                "handle": "helper"
            }),
        )
        .await
        .unwrap();
    let sid = started["id"].as_str().unwrap().to_string();

    let renamed = rename_cap
        .call(&ctx, json!({ "sessionId": sid, "handle": "@architect" }))
        .await
        .unwrap();
    assert_eq!(renamed["handle"], "architect");

    let listed = list_cap.call(&ctx, json!({})).await.unwrap();
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["sessions"][0]["id"], sid);
    assert_eq!(listed["sessions"][0]["handle"], "architect");

    let stopped = stop_cap
        .call(&ctx, json!({ "sessionId": sid }))
        .await
        .unwrap();
    assert_eq!(stopped["stopped"], true);

    // The caller has no CLI or steward privileges; it can remove its own child.
    assert_eq!(started["parentSessionId"], ctx.session_id);
    let removed = remove_cap
        .call(&ctx, json!({ "sessionId": sid }))
        .await
        .unwrap();
    assert_eq!(removed["removed"], true);
    let after = list_cap.call(&ctx, json!({})).await.unwrap();
    assert!(after["sessions"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn agy_streams_thinking_bursts_and_persists_once_per_burst() {
    use crate::config::PersistenceConfig;
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r p1
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"**Inspecting workspace**\n"}}}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"step 1\n"}}}}}}}}'
sleep 0.25
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"step 2"}}}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call","toolCallId":"c1","title":"read_file","status":"in_progress"}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"c1","title":"read_file","status":"completed"}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"after tool 1\n"}}}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"after tool 2"}}}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"done"}}}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
read -r p2
printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"silent turn thought"}}}}}}}}'
printf '%s\n' '{{"jsonrpc":"2.0","id":11,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#,
    ));

    let store_dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(store_dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).expect("open store");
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
    let mut rx = mgr.subscribe_events();
    let sess = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut rx, &sess.id, SessionStatus::Idle).await;
    mgr.prompt(&sess.id, "think hard".into()).await.unwrap();

    #[derive(Debug)]
    enum Trace {
        Thought {
            call_id: String,
            active: bool,
            summary: String,
            output: Option<String>,
        },
        ToolStart(String),
        Delta(String),
    }
    let mut trace = Vec::new();
    timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Ok((
                    sid,
                    DaemonEvent::SessionActivity {
                        call_id,
                        tool_name,
                        active,
                        summary,
                        output,
                        ..
                    },
                )) if sid == sess.id => {
                    if tool_name.as_deref() == Some("thought") {
                        trace.push(Trace::Thought {
                            call_id: call_id.expect("thought call_id"),
                            active,
                            summary,
                            output,
                        });
                    } else if active && call_id.as_deref() == Some("c1") {
                        trace.push(Trace::ToolStart("c1".into()));
                    }
                }
                Ok((sid, DaemonEvent::SessionDelta { text, .. })) if sid == sess.id => {
                    trace.push(Trace::Delta(text));
                }
                Ok((sid, DaemonEvent::SessionUpdated { session }))
                    if sid == sess.id && session.status == SessionStatus::Idle =>
                {
                    assert_eq!(
                        session.last_turn_metrics.as_ref().map(|m| m.tool_calls),
                        Some(1),
                        "thinking bursts must not inflate tool_calls"
                    );
                    break;
                }
                Ok(_) => continue,
                Err(_) => break,
            }
        }
    })
    .await
    .expect("turn 1 timed out");

    // Burst 0 received an initial active emit + a throttled live update after 250ms, then finalized
    // BEFORE tool c1 started.
    let tool_pos = trace
        .iter()
        .position(|t| matches!(t, Trace::ToolStart(id) if id == "c1"))
        .expect("expected tool c1");
    let delta_pos = trace
        .iter()
        .position(|t| matches!(t, Trace::Delta(s) if s == "done"))
        .expect("expected done delta");
    let burst0_active: Vec<_> = trace[..tool_pos]
        .iter()
        .filter(|t| matches!(t, Trace::Thought { call_id, active: true, .. } if call_id == "thought-1-0"))
        .collect();
    assert!(
        burst0_active.len() >= 2,
        "expected immediate + throttled live updates for burst 0, got {trace:?}"
    );
    assert!(
        matches!(
            &trace[tool_pos - 1],
            Trace::Thought {
                call_id,
                active: false,
                summary,
                output: Some(out),
            } if call_id == "thought-1-0"
                && summary == "Inspecting workspace"
                && out == "**Inspecting workspace**\nstep 1\nstep 2"
        ),
        "burst 0 must finalize immediately before tool c1: {trace:?}"
    );
    assert!(
        matches!(
            &trace[delta_pos - 1],
            Trace::Thought {
                call_id,
                active: false,
                summary,
                output: Some(out),
            } if call_id == "thought-1-1"
                && summary == "after tool 1"
                && out == "after tool 1\nafter tool 2"
        ),
        "burst 1 must finalize with distinct call_id before message delta: {trace:?}"
    );

    // Turn 2 ends with a thought burst finalized directly on turn completion.
    mgr.prompt(&sess.id, "think silently".into()).await.unwrap();
    let mut turn2_finalized = None;
    timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Ok((
                    sid,
                    DaemonEvent::SessionActivity {
                        call_id,
                        tool_name,
                        active: false,
                        output,
                        ..
                    },
                )) if sid == sess.id && tool_name.as_deref() == Some("thought") => {
                    turn2_finalized = Some((call_id, output));
                }
                Ok((sid, DaemonEvent::SessionUpdated { session }))
                    if sid == sess.id && session.status == SessionStatus::Idle =>
                {
                    break;
                }
                Ok(_) => continue,
                Err(_) => break,
            }
        }
    })
    .await
    .expect("turn 2 timed out");
    assert_eq!(
        turn2_finalized,
        Some((
            Some("thought-3-0".to_string()),
            Some("silent turn thought".to_string()),
        )),
        "turn 2 thought must finalize on turn completion with distinct turn_seq call_id"
    );

    // SQLite must contain EXACTLY 1 persisted row per burst (no duplicate rows from live updates).
    store.flush();
    let activities = mgr.session_activities(&sess.id, 50).unwrap();
    let thought_rows: Vec<_> = activities.iter().filter(|a| a.kind == "thought").collect();
    assert_eq!(
        thought_rows.len(),
        3,
        "expected exactly 1 SQLite row per thinking burst, got: {thought_rows:?}"
    );
    assert_eq!(thought_rows[0].call_id.as_deref(), Some("thought-1-0"));
    assert_eq!(
        thought_rows[0].output.as_deref(),
        Some("**Inspecting workspace**\nstep 1\nstep 2")
    );
    assert_eq!(thought_rows[1].call_id.as_deref(), Some("thought-1-1"));
    assert_eq!(
        thought_rows[1].output.as_deref(),
        Some("after tool 1\nafter tool 2")
    );
    assert_eq!(thought_rows[2].call_id.as_deref(), Some("thought-3-0"));
    assert_eq!(
        thought_rows[2].output.as_deref(),
        Some("silent turn thought")
    );
}

#[test]
fn thought_burst_tracker_throttles_caps_utf8_and_summarizes() {
    use super::driver::{summarize_thought, ThoughtBurstTracker, THOUGHT_MAX_BYTES};

    let t0 = std::time::Instant::now();
    let mut tracker = ThoughtBurstTracker::new(7);

    // Initial chunk emits immediately.
    let first = tracker.push_delta("first ", t0).expect("initial emit");
    assert!(matches!(
        first,
        SessionEvent::Activity {
            active: true,
            call_id: Some(ref id),
            tool_name: Some(ref tool),
            output: Some(ref out),
            ..
        } if id == "thought-7-0" && tool == "thought" && out == "first "
    ));

    // Within 200ms throttle window: accumulates silently.
    assert!(tracker
        .push_delta("second ", t0 + Duration::from_millis(50))
        .is_none());

    // Past 200ms window: emits accumulated text.
    let live = tracker
        .push_delta("third", t0 + Duration::from_millis(210))
        .expect("throttled emit");
    assert!(matches!(
        live,
        SessionEvent::Activity {
            active: true,
            output: Some(ref out),
            ..
        } if out == "first second third"
    ));

    // Finalizes once and clears active burst.
    let fin = tracker.finalize().expect("finalize burst 0");
    assert!(matches!(
        fin,
        SessionEvent::Activity {
            active: false,
            call_id: Some(ref id),
            output: Some(ref out),
            ..
        } if id == "thought-7-0" && out == "first second third"
    ));
    assert!(tracker.finalize().is_none());

    // Second burst caps at 16 KiB cleanly on a multi-byte UTF-8 boundary.
    let big_emoji = "🦀".repeat(5000); // 20,000 bytes
    let capped = tracker
        .push_delta(&big_emoji, t0 + Duration::from_secs(1))
        .expect("burst 1 emit");
    let SessionEvent::Activity {
        call_id,
        output: Some(out),
        ..
    } = capped
    else {
        panic!("expected activity with output");
    };
    assert_eq!(call_id.as_deref(), Some("thought-7-1"));
    assert!(out.len() <= THOUGHT_MAX_BYTES);
    assert!(out.ends_with("… [truncated]"));
    // Further chunks after hitting cap are dropped without panic.
    assert!(tracker
        .push_delta("more", t0 + Duration::from_secs(2))
        .is_none());

    // Summary extraction skips blanks/markdown decoration and clamps long lines.
    assert_eq!(summarize_thought("   \n\t  "), "Thinking...");
    assert_eq!(summarize_thought("\n### **Plan**\ndetails"), "Plan");
    let long = "a".repeat(140);
    let clamped = summarize_thought(&long);
    assert_eq!(clamped.chars().count(), 100);
    assert!(clamped.ends_with('…'));
}

#[tokio::test]
async fn pi_rpc_and_codex_stream_thinking_bursts_and_persist_once() {
    use crate::config::PersistenceConfig;
    // 1. Pi RPC thinking_delta + thinking_end.
    let dir = tempfile::tempdir().unwrap();
    let pi_script = dir.path().join("mock_pi_think.sh");
    std::fs::write(
        &pi_script,
        r#"#!/bin/sh
read -r cmd
id=$(printf '%s' "$cmd" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
echo '{"type":"response","id":"'"$id"'","command":"prompt","success":true}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"Checking Pi "}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"reasoning"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"thinking_end"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Pi answer"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"Pi answer"}]}}'
echo '{"type":"agent_settled"}'
exec sleep 30
"#,
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&pi_script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    // 2. Codex app-server reasoning summaryTextDelta + completed.
    let codex_script = dir.path().join("mock_codex_think.sh");
    std::fs::write(
        &codex_script,
        r#"#!/bin/sh
read -r init
echo '{"id":1,"result":{"serverInfo":{"name":"mock-codex"}}}'
read -r initialized
read -r tstart
echo '{"id":2,"result":{"thread":{"id":"th-think"}}}'
read -r turnstart
echo '{"id":3,"result":{"turn":{"id":"tu-think"}}}'
echo '{"method":"item/reasoning/summaryTextDelta","params":{"threadId":"th-think","turnId":"tu-think","itemId":"r1","delta":"Codex plan "}}'
echo '{"method":"item/reasoning/summaryPartAdded","params":{"threadId":"th-think","turnId":"tu-think","itemId":"r1"}}'
echo '{"method":"item/reasoning/summaryTextDelta","params":{"threadId":"th-think","turnId":"tu-think","itemId":"r1","delta":"step two"}}'
echo '{"method":"item/completed","params":{"threadId":"th-think","item":{"id":"r1","type":"reasoning"}}}'
echo '{"method":"item/agentMessage/delta","params":{"threadId":"th-think","turnId":"tu-think","itemId":"m1","delta":"Codex answer"}}'
echo '{"method":"turn/completed","params":{"threadId":"th-think","turn":{"id":"tu-think","status":"completed","items":[]}}}'
exec sleep 30
"#,
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&codex_script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let store_dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(store_dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).expect("open store");
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        comms,
        InteractiveLaunchConfig {
            pi: super::pi_rpc::PiLaunchConfig {
                program: pi_script.into_os_string(),
                prefix_args: Vec::new(),
            },
            codex: super::codex_app::CodexLaunchConfig {
                program: codex_script.into_os_string(),
                prefix_args: Vec::new(),
            },
            ..Default::default()
        },
        Arc::clone(&store),
    ));
    let mut rx = mgr.subscribe_events();

    let pi_sess = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut rx, &pi_sess.id, SessionStatus::Idle).await;
    mgr.prompt(&pi_sess.id, "think".into()).await.unwrap();
    wait_for_status(&mut rx, &pi_sess.id, SessionStatus::Idle).await;

    let codex_sess = mgr
        .start_session(StartSessionOpts {
            driver: "codex".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut rx, &codex_sess.id, SessionStatus::Idle).await;
    mgr.prompt(&codex_sess.id, "think".into()).await.unwrap();
    wait_for_status(&mut rx, &codex_sess.id, SessionStatus::Idle).await;

    store.flush();
    let pi_acts = mgr.session_activities(&pi_sess.id, 20).unwrap();
    assert_eq!(pi_acts.len(), 1);
    assert_eq!(pi_acts[0].kind, "thought");
    assert_eq!(pi_acts[0].call_id.as_deref(), Some("thought-1-0"));
    assert_eq!(pi_acts[0].output.as_deref(), Some("Checking Pi reasoning"));

    let codex_acts = mgr.session_activities(&codex_sess.id, 20).unwrap();
    assert_eq!(codex_acts.len(), 1);
    assert_eq!(codex_acts[0].kind, "thought");
    assert_eq!(codex_acts[0].call_id.as_deref(), Some("thought-1-0"));
    assert_eq!(
        codex_acts[0].output.as_deref(),
        Some("Codex plan \nstep two")
    );
}

#[test]
fn empty_tool_ids_close_anonymous_spans() {
    let t = std::time::Instant::now();
    let mut tracker = TurnTimingTracker::new(t);
    tracker.on_activity(t, Some(""), Some("read"), true, false);
    tracker.on_activity(
        t + Duration::from_millis(7),
        Some(""),
        Some("read"),
        false,
        true,
    );
    assert_eq!(tracker.tool_errors, 1);
    assert_eq!(
        tracker
            .finish(t + Duration::from_millis(20), 1, None)
            .tool_exec_ms,
        7
    );
}

#[test]
fn turn_timing_tracker_unions_overlapping_tools_and_ignores_thoughts() {
    let t0 = std::time::Instant::now();
    let mut tracker = TurnTimingTracker::new(t0);
    // Thinking chunks (legacy and per-burst thought-{turn}-{n}) must not count as TTFT or tools.
    tracker.on_activity(
        t0 + Duration::from_millis(30),
        Some("thought"),
        None,
        true,
        false,
    );
    tracker.on_activity(
        t0 + Duration::from_millis(50),
        Some("thought-1-0"),
        Some("thought"),
        true,
        false,
    );
    tracker.on_activity(
        t0 + Duration::from_millis(75),
        Some("thought-1-0"),
        Some("thought"),
        false,
        false,
    );
    tracker.on_activity(
        t0 + Duration::from_millis(85),
        Some("thought-1-1"),
        None,
        true,
        false,
    );
    tracker.on_activity(
        t0 + Duration::from_millis(100),
        Some("c1"),
        Some("repl"),
        true,
        false,
    );
    // Overlapping second tool starts while c1 is still active.
    tracker.on_activity(
        t0 + Duration::from_millis(200),
        Some("c2"),
        Some("repl"),
        true,
        false,
    );
    tracker.on_activity(
        t0 + Duration::from_millis(300),
        Some("c1"),
        Some("repl"),
        false,
        true,
    );
    tracker.on_activity(
        t0 + Duration::from_millis(450),
        Some("c2"),
        Some("repl"),
        false,
        false,
    );
    // First assistant text arrives at 600ms, turn ends at 800ms.
    tracker.on_delta(t0 + Duration::from_millis(600));
    assert_eq!(tracker.tool_errors, 1);
    let m = tracker.finish(t0 + Duration::from_millis(800), 1, Some(120));
    assert_eq!(m.turn_seq, 1);
    assert_eq!(m.init_ms, Some(120));
    assert_eq!(m.ttft_ms, Some(100));
    assert_eq!(m.first_text_ms, Some(600));
    assert_eq!(m.tool_calls, 2);
    assert_eq!(m.tool_exec_ms, 350); // [100..450], not double-counted
    assert_eq!(m.turn_total_ms, 800);
    assert_eq!(m.llm_ms(), 450);
}

#[tokio::test]
async fn child_peer_finishing_without_status_wakes_parent_steward_via_fallback() {
    // Same mock script serves both @chief and @worker; reply depends on the prompt.
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *"silent task"*)
            reply="finished without status"
            ;;
        *"mention task"*)
            reply="@chief handoff complete"
            ;;
        *)
            reply="ack"
            ;;
    esac
    echo "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"$reply\"}}}}}}}}"
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    mgr.start_channel_router();
    let mut events = mgr.subscribe_events();

    let steward = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#fallback-room".into()),
            handle: Some("chief".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let worker = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#fallback-room".into()),
            handle: Some("worker".into()),
            role: AgentRole::Peer,
            parent_session_id: Some(steward.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &worker.id, SessionStatus::Idle).await;

    // Turn 1: worker finishes without updating worker/status or mentioning @chief.
    human_post(&mgr, "#fallback-room", "@worker silent task");

    timeout(Duration::from_secs(5), async {
        loop {
            if mgr.session_history(&steward.id).unwrap().1.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("steward should wake via fallback when child peer finishes without status");

    let (_, steward_turns) = mgr.session_history(&steward.id).unwrap();
    assert_eq!(steward_turns.len(), 2);
    assert!(
        steward_turns[0]
            .text
            .contains("[peer-turn-ended @worker (idle)]: finished without status"),
        "unexpected steward fallback prompt: {}",
        steward_turns[0].text
    );

    // Turn 2: worker explicitly @mentions @chief -> steward wakes once via mention, no duplicate fallback.
    human_post(&mgr, "#fallback-room", "@worker mention task");

    timeout(Duration::from_secs(5), async {
        loop {
            if mgr.session_history(&steward.id).unwrap().1.len() >= 4 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("steward should wake on explicit @mention");
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (_, steward_turns) = mgr.session_history(&steward.id).unwrap();
    assert_eq!(
        steward_turns.len(),
        4,
        "explicit @mention must not also trigger fallback wakeup"
    );
    assert!(
        steward_turns[2].text.contains("@chief handoff complete"),
        "expected mention turn, got: {}",
        steward_turns[2].text
    );
    assert!(
        !steward_turns[2].text.contains("[peer-turn-ended"),
        "mention turn must not be a fallback notice"
    );

    // The worker's two human-directed answers post, but neither fallback nor
    // the peer mention turns the steward's internal acknowledgment into chat.
    let (_, messages) = comms
        .peek_channel(Some("user-1"), "#fallback-room", 10)
        .unwrap();
    assert_eq!(messages.len(), 4);
    assert_eq!(messages[1].body, "finished without status");
    assert_eq!(messages[3].body, "@chief handoff complete");
    while let Ok((sid, event)) = events.try_recv() {
        assert!(!(sid == steward.id && matches!(event, DaemonEvent::SessionDelta { .. })));
    }

    // A turn started while public may finish after the parent leaves and the
    // room becomes private. Neither the reply nor the error path may wake it.
    let room = worker.channel_id.as_deref().unwrap();
    let before = mgr.snapshot_child_room_rev(&worker.id, room).unwrap();
    comms.leave_channel(&steward.id, room).unwrap();
    mgr.update_channel(
        None,
        ChannelUpdate {
            group: None,
            hub: None,
            channel: room.into(),
            name: None,
            topic: None,
            pinned: None,
            visibility: Some(cant_protocol::daemon::ChannelVisibility::Private),
            ephemeral: None,
        },
    )
    .await
    .unwrap();
    for error in [None, Some("private error")] {
        assert!(mgr
            .handoff_candidate(
                &mgr.inner.lock().unwrap(),
                &worker.id,
                TurnStamp {
                    generation: 1,
                    seq: 1,
                    origin: NoticeKind::Ordinary,
                    audience: TurnAudience::Coordination,
                    before: Some(before),
                },
                &[],
                "private reply",
                error
            )
            .is_none());
    }
    assert!(mgr.prompt(&steward.id, "next task".into()).await.is_err());
    assert_eq!(mgr.session_history(&steward.id).unwrap().1.len(), 4);
    assert!(mgr.snapshot_child_room_rev(&worker.id, room).is_none());

    mgr.shutdown_all();
}

#[tokio::test]
async fn child_peer_updating_status_does_not_trigger_duplicate_fallback() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *"publish status"*)
            : > in_turn
            while [ ! -f release ]; do sleep 0.02; done
            reply="Summary: all 42 checks passed cleanly; see worker/status."
            ;;
        *)
            reply="ack"
            ;;
    esac
    echo "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"$reply\"}}}}}}}}"
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    mgr.start_channel_router();
    let mut events = mgr.subscribe_events();

    let steward = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#status-room".into()),
            handle: Some("chief".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let worker = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#status-room".into()),
            handle: Some("worker".into()),
            role: AgentRole::Peer,
            parent_session_id: Some(steward.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &worker.id, SessionStatus::Idle).await;

    let ch_id = steward.channel_id.clone().unwrap();
    comms
        .room_env_watch(
            &steward.id,
            Some(&ch_id),
            "worker/status",
            crate::comms::env::RoomWatchFilter::FieldEquals {
                field: "status".into(),
                value: json!("done"),
            },
            true,
            Some("review worker".into()),
        )
        .unwrap();

    human_post(&mgr, "#status-room", "@worker publish status");

    let in_turn = fixture.dir.path().join("in_turn");
    timeout(Duration::from_secs(5), async {
        while !in_turn.exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker should enter turn");

    // Simulate worker publishing (peer/status! ...) mid-turn.
    comms
        .room_env_set(
            &worker.id,
            Some(&ch_id),
            crate::comms::env::RoomSetOpts {
                name: "status".into(),
                kind: cant_protocol::daemon::RoomBindingKind::Value {
                    value: json!({ "status": "done", "summary": "all green" }),
                },
                doc: Some("Peer workstream status".into()),
                shared: false,
                expectation: CasExpectation::Any,
            },
        )
        .unwrap();
    fs::write(fixture.dir.path().join("release"), "ok").unwrap();

    // Wait for worker turn to finish and steward to process the watch wakeup.
    timeout(Duration::from_secs(5), async {
        loop {
            let worker_done = mgr.session_history(&worker.id).unwrap().1.len() >= 2;
            let steward_done = mgr.session_history(&steward.id).unwrap().1.len() >= 2;
            if worker_done && steward_done {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker and steward watch wakeup should complete");
    tokio::time::sleep(Duration::from_millis(120)).await;

    let (_, steward_turns) = mgr.session_history(&steward.id).unwrap();
    assert_eq!(
        steward_turns.len(),
        2,
        "steward must wake exactly once via room-watch with zero duplicate fallback: {steward_turns:?}"
    );
    assert!(
        steward_turns[0].text.contains("[room-watch"),
        "expected room-watch prompt, got: {}",
        steward_turns[0].text
    );
    assert!(
        !steward_turns[0].text.contains("[peer-turn-ended"),
        "must not emit fallback notice when status rev advanced"
    );

    let (_, messages) = comms.peek_channel(Some("user-1"), &ch_id, 10).unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[1].body,
        "Summary: all 42 checks passed cleanly; see worker/status."
    );
    while let Ok((sid, event)) = events.try_recv() {
        assert!(!(sid == steward.id && matches!(event, DaemonEvent::SessionDelta { .. })));
    }

    mgr.shutdown_all();
}

#[tokio::test]
async fn child_peer_erroring_wakes_parent_steward() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *"crash now"*)
            echo "boom from worker" >&2
            exit 1
            ;;
        *)
            echo "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"ack\"}}}}}}}}"
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            ;;
    esac
done
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    mgr.start_channel_router();
    let mut events = mgr.subscribe_events();

    let steward = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#error-room".into()),
            handle: Some("chief".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let worker = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#error-room".into()),
            handle: Some("worker".into()),
            role: AgentRole::Peer,
            parent_session_id: Some(steward.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &worker.id, SessionStatus::Idle).await;

    human_post(&mgr, "#error-room", "@worker crash now");

    wait_for_status(&mut events, &worker.id, SessionStatus::Error).await;
    timeout(Duration::from_secs(5), async {
        loop {
            if mgr.session_history(&steward.id).unwrap().1.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("steward should wake when child peer errors");

    let (_, steward_turns) = mgr.session_history(&steward.id).unwrap();
    assert_eq!(steward_turns.len(), 2);
    assert!(
        steward_turns[0]
            .text
            .contains("[peer-turn-ended @worker (error)]:"),
        "expected error fallback notice, got: {}",
        steward_turns[0].text
    );
    assert!(
        steward_turns[0].text.contains("boom from worker"),
        "expected stderr excerpt in fallback notice, got: {}",
        steward_turns[0].text
    );

    mgr.shutdown_all();
}

#[tokio::test]
async fn native_room_resume_refreshes_repl_once_without_bridged_skills() {
    use crate::language::{TEST_JANET, TEST_MONTY};
    check_native_refresh(true, TEST_MONTY, TEST_JANET).await;
    check_native_refresh(true, TEST_JANET, TEST_MONTY).await;
    check_native_refresh(false, TEST_JANET, TEST_MONTY).await;
}

fn native_acp_fixture() -> MockAcpFixture {
    MockAcpFixture::new(
        r#"echo started >> launches
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
read -r session
printf '%s' "$session" > session.json
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"demo","configOptions":[]}}'
for id in 10 11; do
    read -r prompt
    printf '%s' "$prompt" > "$id.json"
    printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
done"#,
    )
}

async fn check_native_refresh(
    room: bool,
    pinned: crate::language::Language,
    other: crate::language::Language,
) {
    let fixture = native_acp_fixture();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(fixture.dir.path().to_path_buf()),
        ..Default::default()
    };
    let mut session_id = String::new();
    for language in [pinned, other, pinned] {
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let mgr = Arc::new(SessionManager::build(
            Arc::new(CommsHub::with_store(store.clone())),
            InteractiveLaunchConfig {
                agy: fixture.launch_config(),
                ..Default::default()
            },
            Some(store.clone()),
            Arc::new(JobManager::new(Default::default())),
            language,
        ));
        // A different primary must refuse before spawning or recording activity.
        if language.id != pinned.id {
            let error = mgr.wake_session(&session_id, false).await.unwrap_err();
            assert!(error.contains(pinned.id), "{error}");
            assert!(mgr.prompt(&session_id, "blocked".into()).await.is_err());
            assert!(begin_eval(&mgr, &session_id, "blocked").is_none());
            mgr.shutdown_all();
            store.shutdown();
            assert_eq!(
                fs::read_to_string(fixture.dir.path().join("launches")).unwrap(),
                "started\n"
            );
            continue;
        }
        let mut events = mgr.subscribe_events();
        let fresh = session_id.is_empty();
        if fresh {
            session_id = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: fixture.dir.path().display().to_string(),
                    channel: room.then(|| "#demo".into()),
                    role: AgentRole::Steward,
                    system_prompt: Some("Keep replies short.".into()),
                    ..Default::default()
                })
                .await
                .unwrap()
                .id;
        } else {
            mgr.wake_session(&session_id, false).await.unwrap();
        }
        wait_for_status(&mut events, &session_id, SessionStatus::Idle).await;
        if fresh && !room {
            // A native handle persisted on init, before any Cant turn or seed.
            mgr.shutdown_all();
            store.shutdown();
            continue;
        }
        for prompt in ["first", "second"] {
            mgr.prompt(&session_id, prompt.into()).await.unwrap();
            wait_for_status(&mut events, &session_id, SessionStatus::Running).await;
            wait_for_status(&mut events, &session_id, SessionStatus::Idle).await;
        }
        let method = if fresh { "session/new" } else { "session/load" };
        assert_eq!(fixture.read_json("session.json")["method"], method);
        let first = fixture.read_json("10.json");
        let first = first["params"]["prompt"][0]["text"].as_str().unwrap();
        assert!(
            first.contains(&format!("Active REPL: {}", language.name)),
            "{first}"
        );
        if language.id == "janet" {
            assert_eq!(first.matches("Active REPL: Janet").count(), 1);
            assert_eq!(
                first.matches(r#"(ctx/frame "<id>")"#).count(),
                usize::from(!fresh)
            );
            assert!(first.contains("(doc skills/read)") && first.contains("(skills/list)"));
            assert!(first.contains("(get (skills/read \"<name>\") :markdown)"));
            assert!(first.contains("explicitly enabled package") && first.contains(":text)"));
            assert!(!first.contains("room.set") && !first.contains("room/def"));
            assert_eq!(first.contains("room/publish-fn"), room);
        } else {
            assert!(first.contains(&format!("references/{}/index.md", language.id)));
        }
        assert_eq!(first.contains("room/watch"), room && language.id != "monty");
        assert_eq!(first.contains("room.watch"), language.id == "monty");
        assert_eq!(
            first.contains("channels/send"),
            room && language.id != "monty"
        );
        assert_eq!(first.contains("channels.send"), language.id == "monty");
        assert_eq!(first.contains("[workbench-context]"), fresh);
        assert_eq!(first.contains("Keep replies short."), fresh);
        assert_eq!(first.contains("supersedes"), !fresh);
        assert!(!first.contains("[room skills") && !first.contains("[resumed-session-context]"));
        let second = fixture.read_json("11.json");
        assert!(!second["params"]["prompt"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Active REPL"));
        let (_, turns) = mgr.session_history(&session_id).unwrap();
        assert!(turns
            .iter()
            .filter(|t| t.role == "user")
            .all(|t| matches!(t.text.as_str(), "first" | "second")));
        mgr.shutdown_all();
        store.shutdown();
    }
}

#[test]
fn build_room_primer_uses_room_prompts_when_configured_and_falls_back_when_unset() {
    let comms = Arc::new(CommsHub::new());
    let mgr =
        SessionManager::with_launch_config(Arc::clone(&comms), InteractiveLaunchConfig::default());
    let opened = comms
        .open_channel(
            "human",
            Path::new("/workspace/demo"),
            crate::comms::OpenChannelOpts {
                name: Some("custom".into()),
                ..Default::default()
            },
        )
        .unwrap();

    // Without RoomPrompts configured, cant provides only thin mechanics + minimal role hint.
    let default_steward = mgr
        .build_room_primer(
            mgr.language,
            "s-st",
            &opened.channel.id,
            Some("steward"),
            AgentRole::Steward,
            None,
        )
        .unwrap();
    assert!(default_steward.contains("Room mechanics:"));
    assert!(default_steward.contains("Role: Steward."));
    assert!(default_steward.contains("Coordinate peers"));

    let default_peer = mgr
        .build_room_primer(
            mgr.language,
            "s-pr",
            &opened.channel.id,
            Some("cant"),
            AgentRole::Peer,
            None,
        )
        .unwrap();
    assert!(default_peer.contains("Role: Peer."));
    assert!(default_peer.contains("publish status handoffs"));

    // With RoomPrompts configured, cant renders common + role prompt instead of fallback hints.
    comms
        .set_channel_prompts(
            Some("human"),
            &opened.channel.id,
            Some(cant_protocol::daemon::RoomPrompts {
                common: Some("Client common collaboration prompt.".into()),
                steward: Some("Client steward prompt.".into()),
                peer: Some("Client peer prompt.".into()),
            }),
        )
        .unwrap();

    let custom_steward = mgr
        .build_room_primer(
            mgr.language,
            "s-st",
            &opened.channel.id,
            Some("steward"),
            AgentRole::Steward,
            Some("Extra session prompt."),
        )
        .unwrap();
    assert!(custom_steward.contains("Room mechanics:"));
    assert!(custom_steward.contains("Client common collaboration prompt."));
    assert!(custom_steward.contains("Client steward prompt."));
    assert!(custom_steward.contains("Extra session prompt."));
    assert!(!custom_steward.contains("Client peer prompt."));
    assert!(!custom_steward.contains("Role: Steward."));

    let custom_peer = mgr
        .build_room_primer(
            mgr.language,
            "s-pr",
            &opened.channel.id,
            Some("cant"),
            AgentRole::Peer,
            None,
        )
        .unwrap();
    assert!(custom_peer.contains("Client common collaboration prompt."));
    assert!(custom_peer.contains("Client peer prompt."));
    assert!(!custom_peer.contains("Client steward prompt."));
    assert!(!custom_peer.contains("Role: Peer."));

    let mut janet = mgr;
    janet.language = crate::language::TEST_JANET;
    for i in 0..21 {
        publish_binding(
            &comms,
            &opened.channel.id,
            "human",
            &format!("room/item{i}"),
        );
    }
    publish_binding(&comms, &opened.channel.id, "absent", "status");
    let supplied = "Keep this example verbatim: room.set_fn and (peer/status! ...).";
    let text = janet
        .build_room_primer(
            janet.language,
            "human",
            &opened.channel.id,
            None,
            AgentRole::Steward,
            Some(supplied),
        )
        .unwrap();
    assert!(text.contains("Client steward prompt.") && text.ends_with(supplied));
    assert!(text.contains("and 1 more via `(room/list)`"));
    assert!(text.contains("+1 inactive-peer bindings via `(room/list)`"));
    assert!(!text.contains("absent/status") && !text.contains("steward/watch-peer!"));
}

#[test]
fn build_room_primer_omits_workbench_ui_and_brief_drawer_guidance() {
    let comms = Arc::new(CommsHub::new());
    let mgr =
        SessionManager::with_launch_config(Arc::clone(&comms), InteractiveLaunchConfig::default());
    let opened = comms
        .open_channel(
            "human",
            Path::new("/workspace/demo"),
            crate::comms::OpenChannelOpts {
                name: Some("demo".into()),
                ..Default::default()
            },
        )
        .unwrap();

    for (session_id, handle, role) in [
        ("s-st", "steward", AgentRole::Steward),
        ("s-pr", "peer", AgentRole::Peer),
    ] {
        let primer = mgr
            .build_room_primer(
                mgr.language,
                session_id,
                &opened.channel.id,
                Some(handle),
                role,
                None,
            )
            .unwrap();
        assert!(primer.contains("[workbench-context]"));
        assert!(primer.contains("Room mechanics:"));
        assert!(!primer.contains("Workbench UI"));
        assert!(!primer.contains("ui/*"));
        assert!(!primer.contains("Brief drawer"));
    }
}

fn human_post(mgr: &Arc<SessionManager>, room: &str, body: &str) {
    mgr.publish(|recipients| {
        mgr.comms.send_message_with_position(
            "user-1",
            Path::new("/workspace/demo"),
            room,
            body.into(),
            None,
            recipients,
        )
    })
    .unwrap();
}

fn publish_binding(hub: &CommsHub, room: &str, owner: &str, name: &str) -> String {
    hub.room_env_set(
        owner,
        Some(room),
        crate::comms::env::RoomSetOpts {
            name: name.into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value { value: json!(1) },
            shared: false,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap()
    .1
    .key
}

fn public_room(ctx: &CallContext, name: &str) -> String {
    ctx.comms
        .open_channel(
            "cli",
            &ctx.cwd,
            OpenChannelOpts {
                name: Some(name.into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id
}

async fn room_agent(ctx: &CallContext, room: &str, handle: &str, role: AgentRole) -> String {
    let mut events = ctx.sessions.subscribe_events();
    let agent = ctx
        .sessions
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: ctx.cwd.to_string_lossy().into_owned(),
            channel: Some(room.into()),
            handle: Some(handle.into()),
            role,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;
    agent.id
}

#[tokio::test]
async fn channel_update_steward_changes_visibility_and_revokes_outsider_watches_durably() {
    use crate::comms::env::RoomWatchFilter;
    use cant_protocol::daemon::ChannelVisibility;

    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}exec sleep 30"));
    let cfg = crate::config::PersistenceConfig {
        enabled: true,
        data_dir: Some(fixture.dir.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let mut ctx = session_context_with_hub(&fixture, Arc::new(CommsHub::with_store(store.clone())));
    crate::comms::register_comms_capabilities(&ctx.catalog);
    let update = ctx
        .catalog
        .get_by_api_path(&["channels".into(), "update".into()])
        .unwrap();
    let room = public_room(&ctx, "garden");
    ctx.session_id = room_agent(&ctx, &room, "lead", AgentRole::Steward).await;
    let hub = &ctx.comms;
    let members = hub.channel_summary(None, &room).unwrap().member_ids;
    for id in ["visitor", &ctx.session_id, "visitor"] {
        hub.room_env_watch(
            id,
            Some(&room),
            "*",
            RoomWatchFilter::AnyChange,
            false,
            None,
        )
        .unwrap();
    }
    let mut events = hub.subscribe_channel_updates();
    let patch = json!({
        "channel": "#garden", "name": "#New Garden", "topic": " Spring ",
        "visibility": "private", "pinned": true
    });
    let result = update.call(&ctx, patch).await.unwrap();
    assert_eq!(result["name"], "new-garden");
    let (id, message) = events.try_recv().unwrap();
    assert_eq!(id, room);
    assert!(message.is_none());
    assert!(events.is_empty());
    assert!(hub.peek_channel(None, "#garden", 1).is_err());
    assert!(hub.room_env_list("visitor", Some(&room), None).is_err());
    assert!(hub.read_channel(Some("visitor"), &room, false, 1).is_err());
    assert!(hub
        .send_message("visitor", &ctx.cwd, &room, "hello".into())
        .is_err());

    let check_watches = |hub: &CommsHub| {
        let (_, watches) = hub.room_env_watches("cli", Some(&room)).unwrap();
        assert_eq!(watches.len(), 1);
        assert_eq!(watches[0].watcher_session_id, ctx.session_id);
    };
    check_watches(hub);
    store.flush();
    let restored = CommsHub::with_store(store.clone());
    check_watches(&restored);
    let private = restored
        .peek_channel(Some("cli"), "#new-garden", 1)
        .unwrap()
        .0;
    assert_eq!(private.visibility, ChannelVisibility::Private);
    assert_eq!(private.topic.as_deref(), Some("Spring"));
    assert!(private.pinned);
    assert_eq!(private.member_ids, members);
    assert!(!restored.can_access_channel(Some("visitor"), &room));

    update
        .call(&ctx, json!({"channel":room, "visibility":"public"}))
        .await
        .unwrap();
    store.flush();
    let restored = CommsHub::with_store(store.clone());
    let public = restored.channel_summary(Some("visitor"), &room).unwrap();
    assert_eq!(public.visibility, ChannelVisibility::Public);
    assert_eq!(public.topic, private.topic);
    assert!(public.pinned);
    assert_eq!(public.member_ids, members);
    check_watches(&restored);
    ctx.sessions.shutdown_all();
    store.shutdown();
}

#[tokio::test]
async fn channel_update_requires_current_bound_steward_and_preserves_private_admission_rules() {
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}exec sleep 30"));
    let mut ctx = session_context(&fixture);
    crate::comms::register_comms_capabilities(&ctx.catalog);
    let capability = |name: &str| {
        ctx.catalog
            .get_by_api_path(&["channels".into(), name.into()])
            .unwrap()
    };
    let update = capability("update");
    let room = public_room(&ctx, "garden");
    let other = public_room(&ctx, "orchard");
    let lead = room_agent(&ctx, &room, "lead", AgentRole::Steward).await;
    let visitor = room_agent(&ctx, &other, "visitor", AgentRole::Steward).await;
    let peer = room_agent(&ctx, &room, "scout", AgentRole::Peer).await;
    let args = json!({"channel":room, "pinned":true});
    for caller in [&peer, &visitor] {
        ctx.session_id = caller.clone();
        assert!(update.call(&ctx, args.clone()).await.is_err());
    }
    ctx.comms.join_channel(&visitor, &ctx.cwd, &room).unwrap();
    assert!(update.call(&ctx, args.clone()).await.is_err());
    ctx.session_id = lead;
    capability("leave")
        .call(&ctx, json!({"channel":room}))
        .await
        .unwrap();
    assert!(update.call(&ctx, args.clone()).await.is_err());
    ctx.session_id = previews::local_kea_id();
    update.call(&ctx, args).await.unwrap();

    let second = room_agent(&ctx, &room, "second", AgentRole::Steward).await;
    let private = json!({"channel":room, "visibility":"private", "pinned":false});
    // Leaving a public room doesn't release the bound steward slot.
    assert!(update.call(&ctx, private.clone()).await.is_err());
    ctx.sessions.stop_session(&second).unwrap();
    let (worker, _) = ctx
        .comms
        .attach_worker_to_channels(
            "cli",
            &ctx.cwd,
            "job-a",
            "helper",
            &ctx.cwd,
            &crate::comms::ChannelArg::Refs(vec![room.clone()]),
        )
        .unwrap();
    assert!(update.call(&ctx, private.clone()).await.is_err());
    assert!(ctx.comms.channel_summary(None, &room).unwrap().pinned);
    drop(worker);
    update.call(&ctx, private).await.unwrap();
    // The scoped operator was never a member and cannot reopen the room.
    assert!(update
        .call(&ctx, json!({"channel":room, "visibility":"public"}))
        .await
        .is_err());
    ctx.sessions.shutdown_all();
}

#[tokio::test]
async fn room_env_steward_can_only_clean_up_inactive_owners_in_the_bound_room() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let mut ctx = session_context(&fixture);
    crate::comms::register_comms_capabilities(&ctx.catalog);
    let del = ctx
        .catalog
        .get_by_api_path(&["room".into(), "del".into()])
        .unwrap();
    let hub = &ctx.comms;
    let room = public_room(&ctx, "garden");
    let other = public_room(&ctx, "orchard");

    let steward = room_agent(&ctx, &room, "lead", AgentRole::Steward).await;
    let peer = room_agent(&ctx, &room, "scout", AgentRole::Peer).await;
    let key = publish_binding(hub, &room, &peer, "status");
    let mgr = &ctx.sessions;
    ctx.session_id = steward.clone();
    // A managed owner remains protected without a CommsHub registration.
    hub.detach_peer(&peer);
    for status in [
        SessionStatus::Starting,
        SessionStatus::Running,
        SessionStatus::Hibernated,
        SessionStatus::Error,
    ] {
        mgr.set_status(&peer, status, None);
        assert!(
            del.call(&ctx, json!({"key": key})).await.is_err(),
            "{status:?}"
        );
    }
    mgr.stop_session(&peer).unwrap();
    ctx.session_id = room_agent(&ctx, &room, "scout", AgentRole::Peer).await;
    // The new handle holder isn't the writer, even with a bare key.
    assert!(del.call(&ctx, json!({"key": "status"})).await.is_err());
    ctx.session_id = steward.clone();
    del.call(&ctx, json!({"key": key, "channel": "#garden"}))
        .await
        .unwrap();
    let missing = publish_binding(hub, &other, "absent", "old");
    hub.join_channel(&steward, &ctx.cwd, &other).unwrap();
    assert!(del
        .call(&ctx, json!({"key": missing, "channel": "#orchard"}))
        .await
        .is_err());

    hub.touch_peer("worker-seed", &ctx.cwd, HarnessKind::Worker);
    let worker = publish_binding(hub, &room, "worker-seed", "result");
    assert!(mgr.room_env_del(&steward, Some(&room), &worker).is_err());
    hub.remove_peer("worker-seed");
    mgr.room_env_del(&steward, Some(&room), &worker).unwrap();
    let legacy = publish_binding(hub, &room, "", "legacy");
    mgr.room_env_del(&steward, Some(&room), &legacy).unwrap();
    let personal = publish_binding(hub, &room, &steward, "notes");
    mgr.room_env_del("cli", Some(&room), &personal).unwrap();
    mgr.shutdown_all();
}

#[tokio::test]
async fn session_removal_requires_more_than_visibility_or_membership() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let mut ctx = session_context(&fixture);
    let remove = ctx
        .catalog
        .get_by_api_path(&["sessions".into(), "remove".into()])
        .unwrap();
    let room = public_room(&ctx, "garden");
    let other = public_room(&ctx, "orchard");
    let steward = room_agent(&ctx, &room, "lead", AgentRole::Steward).await;
    let visitor = room_agent(&ctx, &other, "visitor", AgentRole::Steward).await;
    let peer = room_agent(&ctx, &room, "scout", AgentRole::Peer).await;
    let target = room_agent(&ctx, &room, "writer", AgentRole::Peer).await;
    let hub = &ctx.comms;
    let key = publish_binding(hub, &room, &target, "status");
    ctx.sessions.stop_session(&target).unwrap();
    let args = json!({"sessionId": target});
    hub.join_channel(&visitor, &ctx.cwd, &room).unwrap();
    hub.leave_channel(&steward, &room).unwrap();
    assert!(ctx
        .sessions
        .room_env_del(&steward, Some(&room), &key)
        .is_err());
    for caller in [&peer, &visitor, &steward] {
        ctx.session_id = caller.clone();
        assert!(hub.can_access_channel(Some(caller), &room));
        assert!(remove.call(&ctx, args.clone()).await.is_err(), "{caller}");
    }
    assert!(ctx.sessions.has_session(&target));
    assert_eq!(
        hub.room_env_snapshot(Some("cli"), &room).unwrap().bindings[0].key,
        key
    );

    hub.join_channel(&steward, &ctx.cwd, &room).unwrap();
    ctx.session_id = steward;
    remove.call(&ctx, args).await.unwrap();
    assert!(!ctx.sessions.has_session(&target));
    assert!(hub
        .room_env_snapshot(Some("cli"), &room)
        .unwrap()
        .bindings
        .is_empty());
    ctx.sessions.shutdown_all();
}

#[tokio::test]
async fn retired_and_unknown_peers_never_inherit_operator_cleanup() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let mut ctx = session_context(&fixture);
    let remove = ctx
        .catalog
        .get_by_api_path(&["sessions".into(), "remove".into()])
        .unwrap();
    let room = public_room(&ctx, "garden");
    let retired = room_agent(&ctx, &room, "former", AgentRole::Peer).await;
    let target = room_agent(&ctx, &room, "writer", AgentRole::Peer).await;
    let hub = &ctx.comms;
    let key = publish_binding(hub, &room, &target, "status");
    ctx.session_id = retired.clone();
    remove
        .call(&ctx, json!({"sessionId": retired}))
        .await
        .unwrap();
    assert_eq!(
        hub.peer_me(&retired, &ctx.cwd).harness,
        HarnessKind::Unknown
    );
    let operator = previews::local_kea_id();
    let lookalike = format!("{operator}-other");
    hub.peer_me(&lookalike, &ctx.cwd);
    hub.peer_me("external", &ctx.cwd);
    // Even stale CLI metadata cannot turn a managed ID into an operator.
    hub.touch_peer("sess_legacy", &ctx.cwd, HarnessKind::Cli);
    let args = json!({"sessionId": target});
    for caller in [retired.as_str(), "external", "sess_legacy", &lookalike] {
        ctx.session_id = caller.into();
        assert!(ctx
            .sessions
            .room_env_del(caller, Some(&room), &key)
            .is_err());
        assert!(remove.call(&ctx, args.clone()).await.is_err());
    }
    hub.peer_me(&operator, &ctx.cwd);
    ctx.sessions
        .room_env_del(&operator, Some(&room), &key)
        .unwrap();
    ctx.session_id = "cli".into();
    remove.call(&ctx, args).await.unwrap();
    assert!(!ctx.sessions.has_session(&target));
}

#[tokio::test]
async fn room_env_primer_filters_before_capping_and_keeps_full_list_available() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let ctx = session_context(&fixture);
    let hub = &ctx.comms;
    let room = public_room(&ctx, "garden");

    let peer = room_agent(&ctx, &room, "alpha", AgentRole::Peer).await;
    let mgr = &ctx.sessions;
    let primer = || {
        mgr.build_room_primer(mgr.language, "cli", &room, None, AgentRole::Peer, None)
            .unwrap()
    };
    publish_binding(hub, &room, &peer, "status");
    hub.detach_peer(&peer);
    mgr.set_status(&peer, SessionStatus::Hibernated, None);
    assert!(primer().contains("alpha/status"));
    mgr.stop_session(&peer).unwrap();
    let missing = publish_binding(hub, &room, "absent", "old");
    let inactive = primer();
    assert!(inactive.contains("0 bindings):"));
    assert!(inactive.contains("+2 inactive-peer bindings"));
    publish_binding(hub, &room, &peer, "room/digest");
    hub.touch_peer("worker-seed", &ctx.cwd, HarnessKind::Worker);
    let worker = publish_binding(hub, &room, "worker-seed", "result");
    assert!(primer().contains(&worker));
    for i in 0..20 {
        publish_binding(hub, &room, "absent", &format!("room/item{i:02}"));
    }
    let text = primer();
    assert!(text.contains("22 bindings):"));
    assert!(text.contains("room/digest"));
    assert!(!text.contains("alpha/status") && !text.contains(&missing));
    assert_eq!(text.matches("  - ").count(), 20);
    assert!(text.contains("and 2 more via"));
    assert_eq!(text.matches("+2 inactive-peer bindings").count(), 1);
    assert_eq!(
        hub.room_env_list("cli", Some(&room), None).unwrap().2.len(),
        24
    );
    mgr.shutdown_all();
}

#[tokio::test]
async fn public_room_membership_survives_driver_shutdown_and_restart() {
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}exec sleep 30"));
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(fixture.dir.path().into()),
        ..Default::default()
    };
    let start = |store: &Arc<StateStore>| {
        let hub = Arc::new(CommsHub::with_store(store.clone()));
        let mgr = Arc::new(SessionManager::with_store(
            hub.clone(),
            InteractiveLaunchConfig {
                agy: fixture.launch_config(),
                ..Default::default()
            },
            store.clone(),
        ));
        (hub, mgr)
    };
    let (sid, room) = {
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let (hub, mgr) = start(&store);
        let mut events = mgr.subscribe_events();
        let agent = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: fixture.dir.path().to_string_lossy().into_owned(),
                channel: Some("#garden".into()),
                handle: Some("lead".into()),
                role: AgentRole::Steward,
                ..Default::default()
            })
            .await
            .unwrap();
        let sid = agent.id;
        let room = agent.channel_id.unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        let commands = mgr.inner.lock().unwrap().sessions[&sid]
            .runtime
            .commands()
            .expect("expected live driver");
        mgr.shutdown_all();
        // Wait for run_session to finish detaching, not merely for cancellation.
        timeout(Duration::from_secs(5), commands.closed())
            .await
            .unwrap();
        assert!(hub
            .channel_summary(None, &room)
            .unwrap()
            .member_ids
            .contains(&sid));
        store.shutdown();
        (sid, room)
    };

    // Inspect SQLite before SessionManager can repair the membership on boot.
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let snapshot = store.load_comms_snapshot().unwrap();
    assert!(snapshot.channels[0].row.members.contains(&sid));

    let (hub, mgr) = start(&store);
    assert_eq!(
        mgr.session_history(&sid).unwrap().0.status,
        SessionStatus::Hibernated
    );
    assert_eq!(hub.channel_summary(None, &room).unwrap().members, ["lead"]);
    let mut events = mgr.subscribe_events();
    mgr.wake_session(&sid, false).await.unwrap();
    wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
    mgr.reset_session(&sid).unwrap();
    assert!(hub
        .channel_summary(None, &room)
        .unwrap()
        .member_ids
        .contains(&sid));
    mgr.stop_session(&sid).unwrap();
    assert!(hub
        .channel_summary(None, &room)
        .unwrap()
        .member_ids
        .is_empty());
    store.shutdown();
}

#[test]
fn startup_repairs_only_resumable_sessions_bound_to_open_public_rooms() {
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(store.clone());
    let open = |opts| hub.open_channel("cli", db.path(), opts).unwrap().channel.id;
    let public = |name: &str| {
        open(OpenChannelOpts {
            name: Some(name.into()),
            ..Default::default()
        })
    };
    let room = public("garden");
    let closed = public("orchard");
    hub.close_channel("cli", &closed, None).unwrap();
    let private = hub
        .open_private_room(
            "cli",
            "owner",
            db.path(),
            Some("studio"),
            Default::default(),
        )
        .unwrap()
        .id;
    hub.peer_me("reader", db.path());
    let dm = open(OpenChannelOpts {
        to: Some("reader".into()),
        ..Default::default()
    });
    store.shutdown();

    // Model a legacy database with durable bindings but no corresponding member IDs.
    {
        let conn = rusqlite::Connection::open(db.path().join("cant.db")).unwrap();
        for (sid, channel, status) in [
            ("sess_idle", &room, "hibernated"),
            ("sess_busy", &room, "interrupted"),
            ("sess_stopped", &room, "stopped"),
            ("sess_failed", &room, "error"),
            ("sess_closed", &closed, "hibernated"),
            ("sess_private", &private, "interrupted"),
            ("sess_dm", &dm, "hibernated"),
        ] {
            conn.execute(
                "INSERT INTO sessions(id, channel_id, driver, cwd, role, status, created_at, updated_at, repl_guest)
                 VALUES (?1, ?2, 'agy', '/workspace/demo', 'steward', ?3, 1, 1, 'janet')",
                (sid, channel, status),
            )
            .unwrap();
        }
    }
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let mgr = SessionManager::with_store(hub.clone(), Default::default(), store.clone());
    let members = |id: &str| hub.channel_summary(Some("cli"), id).unwrap().member_ids;
    assert_eq!(members(&room), ["cli", "sess_busy", "sess_idle"]);
    assert_eq!(members(&closed), ["cli"]);
    assert_eq!(members(&private), ["cli"]);
    assert_eq!(members(&dm), ["cli", "reader"]);
    let key = publish_binding(&hub, &room, "absent", "old");
    mgr.room_env_del("sess_idle", Some(&room), &key).unwrap();
    store.flush();
    let persisted = CommsHub::with_store(store.clone());
    assert_eq!(
        persisted.channel_summary(None, &room).unwrap().member_ids,
        members(&room)
    );
    store.shutdown();
}

#[tokio::test]
async fn remove_session_cleans_up_stopped_and_errored_sessions_and_never_resurrects() {
    use crate::config::PersistenceConfig;
    use crate::store::{SessionRow, StateStore, StoreOp};

    let dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };

    let pi_dir = dir.path().join("driver-sessions/pi");
    fs::create_dir_all(&pi_dir).unwrap();
    let pi_file = pi_dir.join("sess_stopped.jsonl");
    fs::write(&pi_file, "{}").unwrap();

    // Seed a room plus one stopped session and one errored session in durable storage.
    let room_id = {
        let (store, _) = StateStore::open(&cfg).expect("open store 1");
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let opened = comms
            .open_channel(
                "human",
                Path::new("/workspace/demo"),
                crate::comms::OpenChannelOpts {
                    name: Some("cleanup".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let ch_id = opened.channel.id.clone();
        comms
            .join_channel("sess_stopped", Path::new("/workspace/demo"), &ch_id)
            .unwrap();
        comms
            .join_channel("sess_errored", Path::new("/workspace/demo"), &ch_id)
            .unwrap();

        comms
            .claim_handle(
                "sess_stopped",
                Path::new("/workspace/demo"),
                "old-pi",
                HandleScope::Room(&ch_id),
            )
            .unwrap();
        for name in ["status", "first", "second", "room/shared"] {
            publish_binding(&comms, &ch_id, "sess_stopped", name);
        }

        for (sid, status, handle, driver, handle_json) in [
            (
                "sess_stopped",
                SessionStatus::Stopped,
                "old-pi",
                "pi",
                Some(
                    serde_json::to_string(&DriverSessionHandle::Pi {
                        session_file: pi_file.clone(),
                    })
                    .unwrap(),
                ),
            ),
            (
                "sess_errored",
                SessionStatus::Error,
                "broken-agy",
                "agy",
                None,
            ),
        ] {
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(crate::config::GuestId::Janet.into()),
                summary: SessionSummary {
                    id: sid.into(),
                    channel_id: Some(ch_id.clone()),
                    parent_session_id: None,
                    driver: driver.into(),
                    cwd: "/workspace/demo".into(),
                    model: None,
                    available_models: Vec::new(),
                    handle: Some(handle.into()),
                    role: AgentRole::Peer,
                    status,
                    last_error: (status == SessionStatus::Error).then(|| "boom".into()),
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
                driver_handle_json: handle_json,
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                checkpoint_seed_pending: false,
                next_turn_seq: 1,
                created_at: 100,
                updated_at: 100,
            })));
            store.send(StoreOp::InsertTurn {
                audience: TurnAudience::Coordination,
                session_id: sid.into(),
                next_turn_seq: 1,
                turn: SessionTurn {
                    seq: 1,
                    role: "user".into(),
                    text: "hello".into(),
                    timestamp_ms: 100,
                    metrics: None,
                },
            });
        }
        store.flush();
        store.shutdown();
        ch_id
    };

    // Hydrate after restart, remove both sessions, verify events + channel membership + error on missing.
    {
        let (store, _) = StateStore::open(&cfg).expect("open store 2");
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig::default(),
            Arc::clone(&store),
        );
        let mut events = mgr.subscribe_events();
        let (sessions, _) = mgr.list_sessions();
        assert_eq!(sessions.len(), 2);

        // A replacement has claimed the same handle and overwritten just one key.
        comms
            .claim_handle(
                "worker-new",
                Path::new("/workspace/demo"),
                "old-pi",
                HandleScope::Room(&room_id),
            )
            .unwrap();
        assert_eq!(
            publish_binding(&comms, &room_id, "worker-new", "status"),
            "old-pi/status"
        );
        comms
            .room_env_watch(
                "human",
                Some(&room_id),
                "old-pi/*",
                crate::comms::env::RoomWatchFilter::AnyChange,
                true,
                None,
            )
            .unwrap();
        let mut updates = comms.subscribe_env_updates();
        let mut watches = comms.subscribe_events();
        mgr.remove_session("sess_stopped").unwrap();
        mgr.remove_session("sess_errored").unwrap();
        for (expected, key) in [(6, "old-pi/first"), (7, "old-pi/second")] {
            let (
                channel,
                DaemonEvent::RoomEnvUpdated {
                    change,
                    binding: None,
                    rev,
                    ..
                },
            ) = updates.try_recv().unwrap()
            else {
                panic!("expected removal")
            };
            assert_eq!(channel, room_id);
            assert_eq!((rev, change.rev), (expected, expected));
            assert_eq!(change.op, cant_protocol::daemon::RoomChangeOp::Removed);
            assert_eq!(change.key, key);
            assert_eq!(change.by_session_id, "sess_stopped");
        }
        assert!(
            matches!(watches.try_recv(), Ok((id, DaemonEvent::RoomWatchTriggered { change, .. })) if id == "human" && change.rev == 6)
        );
        assert!(watches.try_recv().is_err());
        assert!(mgr.list_sessions().0.is_empty());
        assert!(!pi_file.exists(), "stale pi session file should be removed");

        // Removing again returns a clean Unknown session error.
        let err = mgr.remove_session("sess_stopped").unwrap_err();
        assert!(err.contains("Unknown session"), "unexpected err: {err}");

        let mut removed_ids = Vec::new();
        while let Ok((_, ev)) = events.try_recv() {
            if let DaemonEvent::SessionRemoved { session_id } = ev {
                removed_ids.push(session_id);
            }
        }
        assert_eq!(removed_ids, vec!["sess_stopped", "sess_errored"]);

        let ch = comms.channel_summary(Some("human"), &room_id).unwrap();
        assert!(!ch.member_ids.iter().any(|id| id == "sess_stopped"));
        assert!(!ch.member_ids.iter().any(|id| id == "sess_errored"));

        store.flush();
        store.shutdown();
    }

    // Reopen once more and verify removed sessions never resurrect and channel stays clean.
    {
        let (store, _) = StateStore::open(&cfg).expect("open store 3");
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig::default(),
            Arc::clone(&store),
        );
        assert!(mgr.list_sessions().0.is_empty());
        let ch = comms.channel_summary(Some("human"), &room_id).unwrap();
        assert!(!ch.member_ids.iter().any(|id| id == "sess_stopped"));
        let snap = comms.room_env_snapshot(Some("human"), &room_id).unwrap();
        assert_eq!(snap.rev, 7);
        assert_eq!(snap.bindings.len(), 2);
        assert_eq!(snap.bindings[0].key, "old-pi/status");
        assert_eq!(snap.bindings[0].owner_session_id, "worker-new");
        assert_eq!(snap.bindings[1].key, "room/shared");
        assert_eq!(
            snap.recent_changes.last().unwrap().op,
            cant_protocol::daemon::RoomChangeOp::Removed
        );
        assert!(comms
            .room_env_watches("human", Some(&room_id))
            .unwrap()
            .1
            .is_empty());
        assert!(!ch.member_ids.iter().any(|id| id == "sess_errored"));
        store.shutdown();
    }
}

#[tokio::test]
async fn remove_live_session_stops_process_detaches_channel_and_emits_removed() {
    let fixture = MockAcpFixture::new(&format!(
        r#"echo $$ > pid
{HANDSHAKE}
exec sleep 30"#
    ));
    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            channel: Some("#live-remove".into()),
            handle: Some("ephemeral".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    let ch_id = started.channel_id.clone().unwrap();

    let pid: i32 = fs::read_to_string(fixture.dir.path().join("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    mgr.remove_session(&started.id).unwrap();
    assert!(mgr.list_sessions().0.is_empty());

    let ch = comms.channel_summary(None, &ch_id).unwrap();
    assert!(!ch.member_ids.iter().any(|id| id == &started.id));

    timeout(Duration::from_secs(2), async {
        loop {
            match events.recv().await {
                Ok((_, DaemonEvent::SessionRemoved { session_id })) if session_id == started.id => {
                    break;
                }
                Ok(_) => continue,
                Err(e) => panic!("event stream closed before SessionRemoved: {e}"),
            }
        }
    })
    .await
    .expect("expected SessionRemoved event");

    // This fixture ignores EOF: include the 2s graceful window and bounded reap.
    timeout(Duration::from_secs(4), async {
        loop {
            if unsafe { libc::kill(pid, 0) } == -1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("child process was not reaped after remove_session");
}

#[test]
fn agy_available_models_extraction_flat_grouped_and_fallback() {
    use super::agy_acp::extract_available_models;

    let flat = json!({
        "configOptions": [{
            "id": "model",
            "currentValue": "fixture-alpha",
            "options": [
                {"value": "fixture-alpha", "name": "Fixture Alpha", "description": "Fast"},
                {"value": "fixture-beta", "name": "Fixture Beta"},
                {"value": "fixture-alpha", "name": "Duplicate Alpha"}
            ]
        }]
    });
    let parsed = extract_available_models(&flat);
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].id, "fixture-alpha");
    assert_eq!(parsed[0].label, "Fixture Alpha");
    assert_eq!(parsed[0].description.as_deref(), Some("Fast"));
    assert_eq!(parsed[1].id, "fixture-beta");
    assert_eq!(parsed[1].label, "Fixture Beta");

    let grouped = json!({
        "configOptions": [{
            "id": "model",
            "options": [{
                "group": "primary",
                "name": "Primary",
                "options": [
                    {"value": "fixture-gamma", "name": "Fixture Gamma"},
                    {"value": "fixture-delta"}
                ]
            }]
        }]
    });
    let parsed_grouped = extract_available_models(&grouped);
    assert_eq!(parsed_grouped.len(), 2);
    assert_eq!(parsed_grouped[0].id, "fixture-gamma");
    assert_eq!(parsed_grouped[1].id, "fixture-delta");
    assert_eq!(parsed_grouped[1].label, "fixture-delta");

    let fallback = json!({
        "models": {
            "currentModelId": "fixture-legacy",
            "availableModels": [
                {"modelId": "fixture-legacy", "name": "Fixture Legacy"}
            ]
        }
    });
    let parsed_fb = extract_available_models(&fallback);
    assert_eq!(parsed_fb.len(), 1);
    assert_eq!(parsed_fb[0].id, "fixture-legacy");
    assert_eq!(parsed_fb[0].label, "Fixture Legacy");
}

#[tokio::test]
async fn agy_live_set_model_in_place_clears_last_error_and_persists() {
    use crate::config::PersistenceConfig;
    use crate::store::StateStore;
    use cant_protocol::daemon::ModelSwitchMode;

    let fixture = MockAcpFixture::new(
        r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-live-1","configOptions":[{"id":"model","currentValue":"fixture-alpha","options":[{"value":"fixture-alpha","name":"Fixture Alpha"},{"value":"fixture-beta","name":"Fixture Beta"},{"value":"fixture-gamma","name":"Fixture Gamma"}]},{"id":"thought_level","currentValue":"medium"},{"id":"mode","currentValue":"default"}]}}'

# Turn 1: soft turn error (429 / quota)
read -r p1
echo '{"jsonrpc":"2.0","id":10,"error":{"code":429,"message":"Resource exhausted"}}'

# SetModel 1: hot switch to fixture-beta
read -r sm1
printf '%s' "$sm1" > set_model_1.json
echo '{"jsonrpc":"2.0","id":11,"result":{"configOptions":[{"id":"model","currentValue":"fixture-beta","options":[{"value":"fixture-alpha","name":"Fixture Alpha"},{"value":"fixture-beta","name":"Fixture Beta"},{"value":"fixture-gamma","name":"Fixture Gamma"}]},{"id":"thought_level","currentValue":"medium"}]}}'

# SetModel 2: combined model-thought_level value (fixture-gamma-high)
read -r sm2
printf '%s' "$sm2" > set_model_2.json
echo '{"jsonrpc":"2.0","id":12,"result":{"configOptions":[{"id":"model","currentValue":"fixture-gamma","options":[{"value":"fixture-alpha","name":"Fixture Alpha"},{"value":"fixture-beta","name":"Fixture Beta"},{"value":"fixture-gamma","name":"Fixture Gamma"}]},{"id":"thought_level","currentValue":"high"}]}}'

# SetModel 3: unknown model rejected without killing session
read -r sm3
echo '{"jsonrpc":"2.0","id":13,"error":{"code":-32602,"message":"Unknown model ID: fixture-bad"}}'

# Turn 2: succeeds on same live process after rejection
read -r p2
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-live-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ok-after-switch"}}}}'
echo '{"jsonrpc":"2.0","id":14,"result":{"stopReason":"end_turn"}}'
exec sleep 30
"#,
    );

    let store_dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(store_dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).expect("open store");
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
    mgr.set_config_path_override(Some(store_dir.path().join("config.json")));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    let idle = wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    assert_eq!(idle.model.as_deref(), Some("fixture-alpha"));
    assert_eq!(idle.available_models.len(), 3);
    assert_eq!(idle.available_models[1].id, "fixture-beta");
    assert_eq!(idle.available_models[1].label, "Fixture Beta");

    // Soft turn error leaves session Idle with last_error populated.
    mgr.prompt(&started.id, "trigger quota".into())
        .await
        .unwrap();
    let errored = timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await {
                Ok((sid, DaemonEvent::SessionUpdated { session }))
                    if sid == started.id
                        && session.status == SessionStatus::Idle
                        && session.last_error.is_some() =>
                {
                    return session;
                }
                Ok(_) => continue,
                Err(e) => panic!("events closed: {e}"),
            }
        }
    })
    .await
    .expect("soft turn error");
    assert!(errored.last_error.as_deref().unwrap().contains("429"));
    assert!(
        mgr.inner.lock().unwrap().sessions[&started.id]
            .runtime
            .auto_paused
    );

    // Hot in-place switch clears last_error and updates model.
    let (switched, mode) = mgr.set_model(&started.id, "fixture-beta").await.unwrap();
    assert_eq!(mode, ModelSwitchMode::InPlace);
    assert_eq!(switched.model.as_deref(), Some("fixture-beta"));
    assert_eq!(switched.status, SessionStatus::Idle);
    assert!(switched.last_error.is_none());
    assert!(
        !mgr.inner.lock().unwrap().sessions[&started.id]
            .runtime
            .auto_paused
    );
    let req1 = fixture.read_json("set_model_1.json");
    assert_eq!(req1["method"], "session/set_config_option");
    assert_eq!(req1["params"]["sessionId"], "acp-live-1");
    assert_eq!(req1["params"]["configId"], "model");
    assert_eq!(req1["params"]["value"], "fixture-beta");

    // Combined model-thought_level value is confirmed cleanly.
    let (switched2, mode2) = mgr
        .set_model(&started.id, "fixture-gamma-high")
        .await
        .unwrap();
    assert_eq!(mode2, ModelSwitchMode::InPlace);
    assert_eq!(switched2.model.as_deref(), Some("fixture-gamma-high"));

    // Unknown model returns error without mutating model or killing session.
    let err = mgr
        .set_model(&started.id, "fixture-bad")
        .await
        .expect_err("unknown model should be rejected");
    assert!(err.contains("Unknown model ID"), "unexpected err: {err}");
    let current = mgr
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == started.id)
        .unwrap();
    assert_eq!(current.model.as_deref(), Some("fixture-gamma-high"));
    assert_eq!(current.status, SessionStatus::Idle);

    // Process is still healthy for follow-up turns.
    mgr.prompt(&started.id, "still alive?".into())
        .await
        .unwrap();
    let (_, turns) = timeout(Duration::from_secs(5), async {
        loop {
            let (s, t) = mgr.session_history(&started.id).unwrap();
            if t.iter().any(|x| x.text.contains("ok-after-switch")) {
                return (s, t);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("second turn reply");
    assert!(turns.iter().any(|t| t.text.contains("ok-after-switch")));

    // Persist across store reload.
    mgr.shutdown_all();
    store.flush();
    store.shutdown();

    let (store2, _) = StateStore::open(&cfg).expect("reopen store");
    let snap = store2.load_sessions_snapshot().expect("load snapshot");
    let persisted = snap
        .sessions
        .iter()
        .find(|s| s.row.summary.id == started.id)
        .expect("persisted session");
    assert_eq!(
        persisted.row.summary.model.as_deref(),
        Some("fixture-gamma-high")
    );
    assert_eq!(persisted.row.summary.available_models.len(), 3);
    assert!(persisted.row.summary.last_error.is_none());
    store2.shutdown();
}

#[tokio::test]
async fn hibernated_and_error_set_model_defers_on_wake_and_persists() {
    use crate::config::PersistenceConfig;
    use crate::store::{SessionRow, StateStore, StoreOp};
    use cant_protocol::daemon::{ModelOption, ModelSwitchMode};

    let fixture = MockAcpFixture::new(
        r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
read -r load_line
printf '%s' "$load_line" > load.json
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-old-1","configOptions":[{"id":"model","currentValue":"fixture-alpha","options":[{"value":"fixture-alpha","name":"Fixture Alpha"},{"value":"fixture-next","name":"Fixture Next"}]},{"id":"mode","currentValue":"default"}]}}'
read -r set_model_line
printf '%s' "$set_model_line" > wake_set_model.json
echo '{"jsonrpc":"2.0","id":3,"result":{"configOptions":[{"id":"model","currentValue":"fixture-next","options":[{"value":"fixture-alpha","name":"Fixture Alpha"},{"value":"fixture-next","name":"Fixture Next"}]},{"id":"mode","currentValue":"default"}]}}'
exec sleep 30
"#,
    );

    let store_dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(store_dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    let handle_json = serde_json::to_string(&DriverSessionHandle::Agy {
        acp_session_id: "acp-old-1".into(),
        supports_load: true,
    })
    .unwrap();
    {
        let (store, _) = StateStore::open(&cfg).unwrap();
        for (sid, status, err) in [
            ("sess_hib", SessionStatus::Hibernated, None),
            ("sess_err", SessionStatus::Error, Some("fatal 429".into())),
        ] {
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(crate::config::GuestId::Janet.into()),
                summary: SessionSummary {
                    id: sid.into(),
                    driver: "agy".into(),
                    cwd: fixture.dir.path().to_string_lossy().into_owned(),
                    model: Some("fixture-alpha".into()),
                    available_models: vec![
                        ModelOption {
                            id: "fixture-alpha".into(),
                            label: "Fixture Alpha".into(),
                            description: None,
                        },
                        ModelOption {
                            id: "fixture-next".into(),
                            label: "Fixture Next".into(),
                            description: None,
                        },
                    ],
                    channel_id: None,
                    handle: None,
                    parent_session_id: None,
                    role: AgentRole::Peer,
                    status,
                    last_error: err,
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
                daemon_epoch_id: Some("old-epoch".into()),
                driver_handle_json: Some(handle_json.clone()),
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                checkpoint_seed_pending: false,
                next_turn_seq: 1,
                created_at: 1000,
                updated_at: 1000,
            })));
        }
        store.flush();
        store.shutdown();
    }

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

    let (hib, mode_hib) = mgr.set_model("sess_hib", "fixture-next").await.unwrap();
    assert_eq!(mode_hib, ModelSwitchMode::DeferredOnWake);
    assert_eq!(hib.model.as_deref(), Some("fixture-next"));
    assert_eq!(hib.status, SessionStatus::Hibernated);
    assert!(hib.last_error.is_none());

    let (err_s, mode_err) = mgr.set_model("sess_err", "fixture-next").await.unwrap();
    assert_eq!(mode_err, ModelSwitchMode::DeferredOnWake);
    assert_eq!(err_s.model.as_deref(), Some("fixture-next"));
    assert_eq!(err_s.status, SessionStatus::Hibernated);
    assert!(err_s.last_error.is_none());

    // Waking the hibernated session resumes via session/load and applies the new model.
    mgr.wake_session("sess_hib", false).await.unwrap();
    let woken = wait_for_status(&mut events, "sess_hib", SessionStatus::Idle).await;
    assert_eq!(woken.model.as_deref(), Some("fixture-next"));
    assert_eq!(woken.available_models.len(), 2);
    let load_req = fixture.read_json("load.json");
    assert_eq!(load_req["method"], "session/load");
    assert_eq!(load_req["params"]["sessionId"], "acp-old-1");
    let wake_sm = fixture.read_json("wake_set_model.json");
    assert_eq!(wake_sm["params"]["value"], "fixture-next");

    mgr.shutdown_all();
    store.flush();
    store.shutdown();
}

#[tokio::test]
async fn set_model_rejected_while_turn_is_running() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r p1
echo 'started' > turn_started
while [ ! -f release_turn ]; do sleep 0.02; done
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"finished"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
    ));
    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            model: None,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "long turn".into()).await.unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Running).await;

    let err = mgr
        .set_model(&started.id, "fixture-beta")
        .await
        .expect_err("set_model must reject while running");
    assert!(err.contains("while a turn is running"), "err={err}");

    // Model untouched and turn finishes cleanly.
    let mid = mgr.list_sessions().0.into_iter().next().unwrap();
    assert_eq!(mid.model, None);
    assert_eq!(mid.status, SessionStatus::Running);

    fs::write(fixture.dir.path().join("release_turn"), "go").unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    let (_, turns) = mgr.session_history(&started.id).unwrap();
    assert!(turns.iter().any(|t| t.text.contains("finished")));
    mgr.stop_session(&started.id).unwrap();
}

#[tokio::test]
async fn detached_model_switch_waits_for_wake_to_attach() {
    use std::sync::mpsc::{channel, RecvTimeoutError};

    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}\nexec sleep 30"));
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::new(CommsHub::new()),
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();
    let id = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    wait_for_status(&mut events, &id, SessionStatus::Idle).await;
    mgr.reset_session(&id).unwrap();

    // Pause a wake after its snapshot. The current-thread runtime won't run the
    // new supervisor until we yield, so the switch must observe Starting.
    let wake = mgr.wake_lock.lock().unwrap();
    let (summary, _) = mgr.session_history(&id).unwrap();
    let runtime = tokio::runtime::Handle::current();
    let (started, ready) = channel();
    let (finished, result) = channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            started.send(()).unwrap();
            let switch = mgr.set_runtime_with_options(&id, Some("pi"), "demo", true);
            finished.send(runtime.block_on(switch)).unwrap();
        });
        ready.recv().unwrap();
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(100)),
            Err(RecvTimeoutError::Timeout)
        ));
        let attached = mgr
            .launch(
                Launch {
                    repl_guest: crate::config::GuestId::Janet.into(),
                    driver: InteractiveDriver::Agy,
                    summary,
                    system_prompt: None,
                    slot_env: Default::default(),
                    writer: Default::default(),
                    push_guard: None,
                },
                LaunchMode::Resume {
                    handle: None,
                    strict_native: false,
                    retry: None,
                    handoff: None,
                },
            )
            .unwrap();
        drop(wake);
        let err = result
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap_err();
        assert!(err.contains("session is starting"), "{err}");
        assert_eq!(attached.driver, "agy");
        assert!(attached.model.is_none());
    });
    mgr.stop_session(&id).unwrap();
}

#[tokio::test]
async fn pi_live_set_model_cycles_and_resumes_with_new_model() {
    use super::pi_rpc::PiLaunchConfig;
    use cant_protocol::daemon::ModelSwitchMode;

    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("mock_pi.sh");
    let args_log = dir.path().join("pi_args.log");
    let session_file = dir.path().join("session.jsonl");
    fs::write(&session_file, "{\"type\":\"session\"}\n").unwrap();
    fs::write(
        &script,
        format!(
            r#"#!/bin/sh
set -eu
printf '%s
' "$*" >> '{}'
read -r req
echo '{{"type":"response","id":"init-1","success":true,"data":{{"sessionFile":"{}"}}}}'
exec sleep 30
"#,
            args_log.display(),
            session_file.display()
        ),
    )
    .unwrap();

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_launch_config(
        comms,
        InteractiveLaunchConfig {
            pi: PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec![script.as_os_str().to_os_string()],
            },
            ..Default::default()
        },
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            model: Some("fixture-pi-a".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.catalog
        .seed_external_for_test(super::catalog::parse_pi_list_models(
            "provider model context max-out thinking images\ndemo fixture-pi-b 32K 8K yes yes\n",
        ))
        .await;
    let (switched, mode) = mgr
        .set_model(&started.id, "fixture-pi-b:high")
        .await
        .unwrap();
    assert_eq!(mode, ModelSwitchMode::Resumed);
    assert_eq!(switched.model.as_deref(), Some("demo/fixture-pi-b:high"));
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let logged = fs::read_to_string(&args_log).unwrap();
    let lines: Vec<&str> = logged.lines().collect();
    assert_eq!(
        lines.len(),
        2,
        "expected initial spawn + resumed spawn: {logged}"
    );
    assert!(
        lines[0].contains("--model fixture-pi-a"),
        "line0={}",
        lines[0]
    );
    assert!(
        lines[1].contains("--model demo/fixture-pi-b:high"),
        "line1={}",
        lines[1]
    );
    assert!(
        lines[1].contains(&format!("--session {}", session_file.display())),
        "resumed spawn must preserve session file: {}",
        lines[1]
    );
    mgr.stop_session(&started.id).unwrap();
}

#[tokio::test]
async fn sessions_set_model_capability_switches_model() {
    use cant_protocol::daemon::ModelSwitchMode;

    let fixture = MockAcpFixture::new(
        r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-cap","configOptions":[{"id":"model","currentValue":"fixture-alpha","options":[{"value":"fixture-alpha","name":"Fixture Alpha"},{"value":"fixture-beta","name":"Fixture Beta"}]}]}}'
read -r sm
echo '{"jsonrpc":"2.0","id":10,"result":{"configOptions":[{"id":"model","currentValue":"fixture-beta"}]}}'
exec sleep 30
"#,
    );
    let comms = Arc::new(CommsHub::new());
    let sessions = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    let mut events = sessions.subscribe_events();
    let started = sessions
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let catalog = Arc::new(CapabilityCatalog::new());
    register_session_capabilities(&catalog);
    let cap = catalog
        .get_by_api_path(&["sessions".into(), "setModel".into()])
        .expect("sessions/set-model registered");

    let ctx = CallContext {
        cwd: fixture.dir.path().to_path_buf(),
        session_id: "caller-1".into(),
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
        comms: Arc::clone(&comms),
        sessions: Arc::clone(&sessions),
    };
    let res = cap
        .call(
            &ctx,
            json!({"sessionId": started.id, "model": "fixture-beta"}),
        )
        .await
        .unwrap();
    assert_eq!(res["session"]["model"], "fixture-beta");
    assert_eq!(
        serde_json::from_value::<ModelSwitchMode>(res["mode"].clone()).unwrap(),
        ModelSwitchMode::InPlace
    );
    sessions.stop_session(&started.id).unwrap();
}

#[tokio::test]
async fn steward_cwd_is_independent_of_room_mounts() {
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}exec sleep 30"));
    let ctx = session_context(&fixture);
    let mut events = ctx.sessions.subscribe_events();
    let roots = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    for n in [0, 2] {
        let mounts = roots[..n]
            .iter()
            .map(|dir| cant_protocol::daemon::ChannelWorkspace {
                path: dir.path().display().to_string(),
                label: None,
                added_by: None,
            })
            .collect();
        let room = ctx
            .comms
            .open_channel(
                "cli",
                &ctx.cwd,
                OpenChannelOpts {
                    name: Some(format!("notes-{n}")),
                    workspaces: mounts,
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        let session = ctx
            .sessions
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                role: AgentRole::Steward,
                channel: Some(room.id),
                cwd: ctx.cwd.display().to_string(),
                ..Default::default()
            })
            .await
            .unwrap();
        let ready = wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
        assert_eq!(Path::new(&ready.cwd), ctx.cwd);
        ctx.sessions.stop_session(&session.id).unwrap();
    }
}

#[tokio::test]
async fn missing_cwd_reports_clear_directory_error() {
    let fixture = MockAcpFixture::new("exec sleep 30\n");
    let missing = fixture.dir.path().join("renamed-away-emu");
    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));

    let err = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: missing.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .expect_err("missing cwd must fail before spawning driver");
    assert!(
        err.contains("does not exist") && err.contains("renamed-away-emu"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn wake_session_rejects_missing_cwd_even_with_a_valid_mount() {
    use crate::config::PersistenceConfig;
    use crate::store::{SessionRow, StateStore, StoreOp};
    use cant_protocol::daemon::ChannelWorkspace;

    let fallback_ws = tempfile::tempdir().unwrap();
    let fallback_str = fallback_ws.path().to_string_lossy().into_owned();
    let deleted_cwd = fallback_ws
        .path()
        .join("deleted-emu")
        .to_string_lossy()
        .into_owned();

    let store_dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(store_dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    let channel_id = {
        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let opened = comms
            .open_channel(
                "human",
                fallback_ws.path(),
                OpenChannelOpts {
                    name: Some("workbench".into()),
                    workspaces: vec![ChannelWorkspace {
                        path: fallback_str.clone(),
                        label: Some("kea".into()),
                        added_by: Some("steward".into()),
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
        store.send(StoreOp::UpsertSession(Box::new(SessionRow {
            guest_pinned: false,
            repl_guest: Some(crate::config::GuestId::Janet.into()),
            summary: SessionSummary {
                id: "sess_moved".into(),
                driver: "agy".into(),
                cwd: deleted_cwd.clone(),
                model: None,
                available_models: Vec::new(),
                channel_id: Some(opened.channel.id.clone()),
                handle: Some("steward".into()),
                parent_session_id: None,
                role: AgentRole::Steward,
                status: SessionStatus::Interrupted,
                last_error: Some("Interrupted by daemon restart".into()),
                resume_mode: None,
                interrupted_turn_seq: Some(1),
                last_turn_metrics: None,
                context_usage: None,
                active_checkpoint_id: None,
                auto_rotate_percent: None,
                last_checkpoint_stats: None,
                node_id: None,
                node_name: None,
            },
            daemon_epoch_id: Some("old-epoch".into()),
            driver_handle_json: None,
            in_flight_turn_seq: None,
            interrupted_turn_seq: Some(1),
            resume_mode: None,
            system_prompt: None,
            checkpoint_seed_pending: false,
            next_turn_seq: 1,
            created_at: 1000,
            updated_at: 1000,
        })));
        store.flush();
        store.shutdown();
        opened.channel.id
    };

    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        Arc::clone(&comms),
        InteractiveLaunchConfig::default(),
        Arc::clone(&store),
    ));

    assert!(mgr
        .wake_session("sess_moved", true)
        .await
        .unwrap_err()
        .contains("Interrupted prompt unavailable"));
    let error = mgr.wake_session("sess_moved", false).await.unwrap_err();
    assert!(error.contains(&deleted_cwd), "{error}");
    mgr.shutdown_all();
    store.flush();
    store.shutdown();

    let (store2, _) = StateStore::open(&cfg).unwrap();
    let store2 = Arc::new(store2);
    let comms2 = Arc::new(CommsHub::with_store(Arc::clone(&store2)));
    let mgr2 = SessionManager::with_store(
        comms2,
        InteractiveLaunchConfig::default(),
        Arc::clone(&store2),
    );
    let persisted = mgr2
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == "sess_moved")
        .expect("session persisted");
    assert_eq!(persisted.cwd, deleted_cwd);
    assert_eq!(persisted.channel_id, Some(channel_id));
    store2.shutdown();
}

#[tokio::test]
async fn cross_harness_handoff_preserves_session_and_clears_prior_driver_state() {
    use super::pi_rpc::PiLaunchConfig;
    use crate::config::PersistenceConfig;
    use crate::store::StateStore;
    use cant_protocol::daemon::{ModelSwitchMode, ResumeMode};

    let agy_fixture = MockAcpFixture::new(
        r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-origin-1","configOptions":[{"id":"model","currentValue":"gemini-4-neon","options":[{"value":"gemini-4-neon","name":"Gemini 4 Neon"}]}]}}'
exec sleep 30
"#,
    );

    let pi_dir = tempfile::tempdir().unwrap();
    let pi_script = pi_dir.path().join("mock_pi_handoff.sh");
    let pi_args_log = pi_dir.path().join("pi_args.log");
    let pi_session_file = pi_dir.path().join("pi_sess.jsonl");
    fs::write(&pi_session_file, "{\"type\":\"session\"}\n").unwrap();
    fs::write(
        &pi_script,
        format!(
            r#"#!/bin/sh
set -eu
printf '%s
' "$*" >> '{}'
read -r req
echo '{{"type":"response","id":"init-1","success":true,"data":{{"sessionFile":"{}"}}}}'
exec sleep 30
"#,
            pi_args_log.display(),
            pi_session_file.display()
        ),
    )
    .unwrap();

    let store_dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(store_dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };
    let (store, _) = StateStore::open(&cfg).unwrap();
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = Arc::new(SessionManager::with_store(
        comms,
        InteractiveLaunchConfig {
            agy: agy_fixture.launch_config(),
            pi: PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec![pi_script.as_os_str().to_os_string()],
            },
            ..Default::default()
        },
        Arc::clone(&store),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
            handle: Some("steward".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    let ready = wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    assert_eq!(ready.driver, "agy");
    assert!(!ready.available_models.is_empty());

    let (switched, mode) = mgr
        .set_runtime(&started.id, Some("pi"), "openai-codex/gpt-6.3-astra")
        .await
        .unwrap();
    assert_eq!(mode, ModelSwitchMode::Handoff);
    assert_eq!(switched.id, started.id);
    assert_eq!(switched.driver, "pi");
    assert_eq!(
        switched.model.as_deref(),
        Some("openai-codex/gpt-6.3-astra")
    );

    let settled = wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;
    assert_eq!(settled.driver, "pi");
    assert_eq!(settled.handle.as_deref(), Some("steward"));
    assert!(
        settled.available_models.is_empty(),
        "old agy available_models must not leak onto pi"
    );
    assert_eq!(settled.resume_mode, Some(ResumeMode::ContextReplay));
    let args = fs::read_to_string(&pi_args_log).unwrap();
    assert!(
        args.contains("--model openai-codex/gpt-6.3-astra"),
        "pi args={args}"
    );

    mgr.shutdown_all();
    store.flush();
    store.shutdown();

    let (store2, _) = StateStore::open(&cfg).unwrap();
    let store2 = Arc::new(store2);
    let comms2 = Arc::new(CommsHub::with_store(Arc::clone(&store2)));
    let mgr2 = SessionManager::with_store(
        comms2,
        InteractiveLaunchConfig::default(),
        Arc::clone(&store2),
    );
    let persisted = mgr2
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == started.id)
        .expect("persisted session");
    assert_eq!(persisted.driver, "pi");
    assert_eq!(
        persisted.model.as_deref(),
        Some("openai-codex/gpt-6.3-astra")
    );
    assert!(persisted.available_models.is_empty());
    store2.shutdown();
}

fn boot_with_local_operator(
    fixture: &MockAcpFixture,
    cfg: &crate::config::PersistenceConfig,
) -> (Arc<SessionManager>, String) {
    let store = Arc::new(StateStore::open(cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let mgr = Arc::new(SessionManager::with_store(
        hub,
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        store,
    ));
    let viewer = previews::local_kea_id();
    (mgr, viewer)
}

#[tokio::test]
async fn activity_language_survives_reopen_under_a_different_guest() {
    use cant_protocol::daemon::DaemonResponse;

    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r prompt
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"tool-1","title":"repl","status":"completed","rawInput":{{"language":"janet","code":"(+ 1 2)"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
    ));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let (mgr, _) = boot_with_local_operator(&fixture, &cfg);
    let mut events = mgr.subscribe_events();
    let id = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    wait_for_status(&mut events, &id, SessionStatus::Idle).await;
    let mut live = mgr.subscribe_events();
    mgr.prompt(&id, "sum".into()).await.unwrap();
    wait_for_status(&mut events, &id, SessionStatus::Idle).await;
    for (call, tag) in [
        ("tool-2", Some("python")),
        ("tool-3", None),
        ("limit", Some("é".repeat(32).as_str())),
        ("too-long", Some("x".repeat(65).as_str())),
        ("control", Some("multi\nline")),
        ("tool-4", Some("cant_handle_example")),
    ] {
        let receipt = mgr
            .begin_managed_repl(
                ReplAdmission::Plain(&id),
                call.into(),
                "repl eval".into(),
                "done".into(),
                Some(format!("1 + 2 # {}", "é".repeat(5000))),
                tag.map(str::to_owned),
            )
            .unwrap();
        let reply = repl_reply("cant_handle_demo".into());
        assert!(mgr.complete_managed_repl(receipt, true, &reply, reply.text.clone(), None));
    }
    let mut tags = Vec::new();
    while let Ok((_, event)) = live.try_recv() {
        if let DaemonEvent::SessionActivity {
            call_id: Some(_),
            language,
            active: false,
            ..
        } = event
        {
            tags.push(language);
        }
    }
    assert_eq!(
        tags,
        [
            Some("janet".into()),
            Some("python".into()),
            None,
            Some("é".repeat(32)),
            None,
            None,
            Some("[redacted]".into())
        ]
    );
    mgr.shutdown_all();
    mgr.store.as_ref().unwrap().shutdown();

    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let restored = SessionManager::build(
        Arc::new(CommsHub::with_store(store.clone())),
        Default::default(),
        Some(store.clone()),
        Arc::new(JobManager::new(Default::default())),
        crate::language::TEST_MONTY,
    );
    let rows = restored.session_activities(&id, 10).unwrap();
    assert_eq!(
        rows.iter().map(|a| a.language.clone()).collect::<Vec<_>>(),
        tags
    );
    assert_eq!(rows[0].turn_seq, 1);
    assert_eq!(rows[1].output.as_deref(), Some("[redacted]"));
    let preview = rows[1].code.as_deref().unwrap();
    assert!(preview.len() <= 8192 && preview.contains("truncated"));
    let reply = DaemonResponse::SessionActivities {
        session_id: id,
        activities: rows,
    };
    let wire = serde_json::to_value(reply).unwrap();
    assert_eq!(wire["activities"][1]["language"], "python");
    assert!(wire["activities"][2].get("language").is_none());
    serde_json::from_value::<DaemonResponse>(wire).unwrap();
    store.shutdown();
}

#[tokio::test]
async fn delete_archived_channel_checks_identity_and_survives_reopen() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    let (mgr, viewer) = boot_with_local_operator(&fixture, &cfg);
    let hub = &mgr.comms;
    let store = mgr.store.as_ref().unwrap();
    let dir = fixture.dir.path();
    let open = |name: &str| {
        hub.open_private_room(&viewer, "local", dir, Some(name), Default::default())
            .unwrap()
            .id
    };
    let keep = open("keep");
    let id = open("orchard");
    hub.send_message(&viewer, dir, &id, "vanishingapple".into())
        .unwrap();
    hub.room_env_set(
        &viewer,
        Some(&id),
        crate::comms::env::RoomSetOpts {
            name: "example".into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value { value: json!(1) },
            shared: true,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap();
    let mut events = mgr.subscribe_events();
    let agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;
    let private_file = store.pi_session_path(&agent.id).unwrap();
    fs::write(&private_file, "fixture").unwrap();
    assert_eq!(
        store.search_messages("vanishingapple", 10).unwrap().len(),
        1
    );
    assert!(mgr.delete_channel(&viewer, &id, "orchard", 0).is_err());
    let at = hub
        .archive_channel(Some(&viewer), &id, true)
        .unwrap()
        .archived_at
        .unwrap();
    let mut removed = hub.subscribe_deletions();
    assert!(mgr.delete_channel(&agent.id, &id, "orchard", at).is_err());
    assert!(mgr
        .delete_channel(&viewer, "#orchard", "orchard", at)
        .is_err());
    assert!(mgr.delete_channel(&viewer, &id, "other", at).is_err());
    hub.archive_channel(Some(&viewer), &id, false).unwrap();
    assert!(mgr.delete_channel(&viewer, &id, "orchard", at).is_err());
    let previous = at;
    let at = hub
        .archive_channel(Some(&viewer), &id, true)
        .unwrap()
        .archived_at
        .unwrap();
    assert_ne!(previous, at);
    assert!(mgr
        .delete_channel(&viewer, &id, "orchard", previous)
        .is_err());
    assert!(mgr.has_session(&agent.id) && removed.try_recv().is_err());
    mgr.delete_channel(&viewer, &id, "orchard", at).unwrap();
    assert_eq!(removed.try_recv().unwrap(), id);
    assert!(!mgr.has_session(&agent.id));
    assert!(!private_file.exists() && fixture.script.exists());
    assert!(hub.channel_summary(None, &id).is_none());
    assert!(store
        .search_messages("vanishingapple", 10)
        .unwrap()
        .is_empty());
    let fresh = open("orchard");
    assert_ne!(fresh, id);
    assert!(mgr.delete_channel(&viewer, &id, "orchard", at).is_err());
    store.shutdown();
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = CommsHub::with_store(store.clone());
    assert!(hub.channel_summary(None, &id).is_none());
    assert!(hub.channel_summary(None, &keep).is_some());
    assert_eq!(hub.channel_summary(None, &fresh).unwrap().message_count, 0);
    assert!(hub
        .room_env_snapshot(Some(&viewer), &fresh)
        .unwrap()
        .bindings
        .is_empty());
    assert!(store.load_sessions_snapshot().unwrap().sessions.is_empty());
    let at = hub
        .archive_channel(None, &fresh, true)
        .unwrap()
        .archived_at
        .unwrap();
    store.shutdown();
    assert!(hub.archive_channel(None, &fresh, false).is_err());
    assert_eq!(
        hub.channel_summary(None, &fresh).unwrap().archived_at,
        Some(at)
    );
    assert!(hub.delete_archived(&viewer, &fresh, "orchard", at).is_err());
    assert!(hub.channel_summary(None, &fresh).is_some());
}

#[tokio::test]
async fn ephemeral_channel_discard_and_live_gc_clean_sessions_and_protect_busy_and_promoted() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ephemeral_room_ttl_hours: 1,
        ..Default::default()
    };
    let (mgr, viewer) = boot_with_local_operator(&fixture, &cfg);
    let hub = &mgr.comms;
    let store = mgr.store.as_ref().unwrap();
    let dir = fixture.dir.path();
    let mut deletions = hub.subscribe_deletions();
    let mut events = mgr.subscribe_events();

    let open_eph = |name: &str| {
        hub.create_private_room(
            &viewer,
            "local",
            dir,
            crate::comms::PrivateRoomOpts {
                name: Some(name.into()),
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap()
    };

    // 1. Immediate discard cleans up messages, room env, live session, Pi file, and SQLite rows.
    let persist = hub
        .open_private_room(
            &viewer,
            "local",
            dir,
            Some("persistent"),
            Default::default(),
        )
        .unwrap();
    let discard_room = open_eph("discard-me");
    assert!(discard_room.ephemeral);
    assert!(discard_room.expires_at_ms.is_some());

    hub.send_message(&viewer, dir, &discard_room.id, "ephemeralneedle".into())
        .unwrap();
    hub.room_env_set(
        &viewer,
        Some(&discard_room.id),
        crate::comms::env::RoomSetOpts {
            name: "scratch".into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value { value: json!(42) },
            shared: true,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap();
    let discard_agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(discard_room.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &discard_agent.id, SessionStatus::Idle).await;
    let pi_file = store.pi_session_path(&discard_agent.id).unwrap();
    fs::write(&pi_file, "ephemeral-session-log").unwrap();

    // Safety guards on immediate discard: refuses persistent rooms, aliases, and agent callers.
    assert!(mgr.delete_ephemeral_channel(&viewer, &persist.id).is_err());
    assert!(mgr
        .delete_ephemeral_channel(&viewer, "#discard-me")
        .is_err());
    assert!(mgr
        .delete_ephemeral_channel(&discard_agent.id, &discard_room.id)
        .is_err());

    mgr.delete_ephemeral_channel(&viewer, &discard_room.id)
        .unwrap();
    assert_eq!(deletions.try_recv().unwrap(), discard_room.id);
    assert!(hub.channel_summary(None, &discard_room.id).is_none());
    assert!(mgr
        .list_sessions()
        .0
        .iter()
        .all(|s| s.id != discard_agent.id));
    assert!(!pi_file.exists());
    assert!(store
        .search_messages("ephemeralneedle", 10)
        .unwrap()
        .is_empty());
    let mut saw_removed = false;
    while let Ok((sid, ev)) = events.try_recv() {
        if sid == discard_agent.id && matches!(ev, DaemonEvent::SessionRemoved { .. }) {
            saw_removed = true;
            break;
        }
    }
    assert!(saw_removed, "expected SessionRemoved on ephemeral discard");

    // 2. Live GC prunes idle expired ephemeral rooms + sessions, but NEVER prunes busy, pinned, or promoted rooms.
    let idle_eph = open_eph("idle-eph");
    let busy_eph = open_eph("busy-eph");
    let pinned_eph = open_eph("pinned-eph");
    let promoted_eph = open_eph("promoted-eph");

    hub.send_message(&viewer, dir, &promoted_eph.id, "keep-history".into())
        .unwrap();
    hub.room_env_set(
        &viewer,
        Some(&promoted_eph.id),
        crate::comms::env::RoomSetOpts {
            name: "decision".into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value {
                value: json!("saved"),
            },
            shared: true,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap();

    let idle_agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(idle_eph.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &idle_agent.id, SessionStatus::Idle).await;

    let busy_agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(busy_eph.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &busy_agent.id, SessionStatus::Idle).await;

    let promoted_agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(promoted_eph.id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &promoted_agent.id, SessionStatus::Idle).await;

    // Promote `promoted_eph` in-place; verify messages, bindings, and live session survive.
    let promoted = mgr
        .update_channel(
            None,
            ChannelUpdate {
                channel: promoted_eph.id.clone(),
                name: Some("kept-room".into()),
                topic: Some("Promoted".into()),
                group: None,
                visibility: None,
                pinned: None,
                hub: None,
                ephemeral: Some(false),
            },
        )
        .await
        .unwrap();
    assert!(!promoted.ephemeral);
    assert_eq!(promoted.expires_at_ms, None);
    assert_eq!(promoted.message_count, 1);
    assert_eq!(
        hub.room_env_snapshot(Some(&viewer), &promoted.id)
            .unwrap()
            .bindings
            .len(),
        1
    );

    // Pin `pinned_eph`.
    let pinned = hub
        .pin_channel(Some(&viewer), &pinned_eph.id, true)
        .unwrap();
    assert!(pinned.pinned);
    assert_eq!(pinned.expires_at_ms, None);

    // Mark `busy_agent` Running/Starting/WaitingPermission and verify GC never prunes `busy_eph`.
    let future_now = crate::now_ms().saturating_add(3 * 60 * 60 * 1000);
    for active_status in [
        SessionStatus::Starting,
        SessionStatus::Running,
        SessionStatus::WaitingPermission,
    ] {
        mgr.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(&busy_agent.id)
            .unwrap()
            .summary
            .status = active_status;
        let dry = mgr
            .prune_expired_ephemeral_channels(future_now, true)
            .unwrap();
        assert_eq!(
            dry,
            vec![idle_eph.id.clone()],
            "status {active_status:?} must block ephemeral prune"
        );
    }

    // Apply live GC while `busy_agent` is still WaitingPermission: ONLY `idle_eph` is pruned!
    let pruned = mgr
        .prune_expired_ephemeral_channels(future_now, false)
        .unwrap();
    assert_eq!(pruned, vec![idle_eph.id.clone()]);
    assert_eq!(deletions.try_recv().unwrap(), idle_eph.id);
    assert!(hub.channel_summary(None, &idle_eph.id).is_none());
    assert!(mgr.list_sessions().0.iter().all(|s| s.id != idle_agent.id));
    assert!(hub.channel_summary(None, &busy_eph.id).is_some());
    assert!(hub.channel_summary(None, &pinned_eph.id).is_some());
    assert!(hub.channel_summary(None, &promoted_eph.id).is_some());
    assert!(mgr
        .list_sessions()
        .0
        .iter()
        .any(|s| s.id == promoted_agent.id));

    // Once `busy_agent` finishes and becomes Idle, the next GC pass prunes `busy_eph` cleanly.
    mgr.inner
        .lock()
        .unwrap()
        .sessions
        .get_mut(&busy_agent.id)
        .unwrap()
        .summary
        .status = SessionStatus::Idle;
    let pruned2 = mgr
        .prune_expired_ephemeral_channels(future_now, false)
        .unwrap();
    assert_eq!(pruned2, vec![busy_eph.id.clone()]);
    assert_eq!(deletions.try_recv().unwrap(), busy_eph.id);
    assert!(hub.channel_summary(None, &busy_eph.id).is_none());
    assert!(mgr.list_sessions().0.iter().all(|s| s.id != busy_agent.id));

    // Reopen store and verify deletions persisted and promoted/pinned/persistent rooms survived.
    mgr.shutdown_all();
    store.shutdown();
    let store2 = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub2 = CommsHub::with_store(store2.clone());
    assert!(hub2.channel_summary(None, &discard_room.id).is_none());
    assert!(hub2.channel_summary(None, &idle_eph.id).is_none());
    assert!(hub2.channel_summary(None, &busy_eph.id).is_none());
    assert!(hub2.channel_summary(None, &persist.id).is_some());
    assert!(hub2.channel_summary(None, &pinned_eph.id).is_some());
    let reloaded_promoted = hub2.channel_summary(None, &promoted_eph.id).unwrap();
    assert!(!reloaded_promoted.ephemeral);
    assert_eq!(reloaded_promoted.message_count, 1);
    let remaining_sids: Vec<String> = store2
        .load_sessions_snapshot()
        .unwrap()
        .sessions
        .into_iter()
        .map(|s| s.row.summary.id)
        .collect();
    assert_eq!(remaining_sids, vec![promoted_agent.id]);
    store2.shutdown();
}

#[tokio::test]
async fn ephemeral_channel_hub_vacation_archive_guard_and_env_sliding_ttl() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ephemeral_room_ttl_hours: 1,
        ..Default::default()
    };
    let (mgr, viewer) = boot_with_local_operator(&fixture, &cfg);
    let hub = &mgr.comms;
    let dir = fixture.dir.path();

    // 1. Hub vacation / demotion must NEVER promote an ephemeral room to group hub.
    let hub_room = hub
        .open_channel(
            &viewer,
            dir,
            OpenChannelOpts {
                name: Some("alpha-hub".into()),
                group: Some("Alpha".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(hub_room.hub);

    let eph_in_group = hub
        .open_channel(
            &viewer,
            dir,
            OpenChannelOpts {
                name: Some("alpha-scratch".into()),
                group: Some("Alpha".into()),
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(eph_in_group.ephemeral);
    assert!(!eph_in_group.hub);

    // Demoting the sole persistent room in the group must fail instead of promoting the ephemeral room.
    let demote_err = mgr
        .update_channel(
            None,
            ChannelUpdate {
                channel: hub_room.id.clone(),
                group: None,
                name: None,
                topic: None,
                visibility: None,
                pinned: None,
                hub: Some(false),
                ephemeral: None,
            },
        )
        .await
        .unwrap_err();
    assert!(
        demote_err.contains("Cannot demote"),
        "unexpected demote error: {demote_err}"
    );
    assert!(!hub.channel_summary(None, &eph_in_group.id).unwrap().hub);

    // Archiving the hub vacates the seat without promoting the ephemeral room.
    hub.archive_channel(Some(&viewer), &hub_room.id, true)
        .unwrap();
    assert!(!hub.channel_summary(None, &hub_room.id).unwrap().hub);
    assert!(!hub.channel_summary(None, &eph_in_group.id).unwrap().hub);

    // Restore hub, add a newer persistent room, then vacate again: the newer persistent room
    // (NOT the older ephemeral room) must become hub.
    hub.archive_channel(Some(&viewer), &hub_room.id, false)
        .unwrap();
    assert!(hub.channel_summary(None, &hub_room.id).unwrap().hub);
    let second_persistent = hub
        .open_channel(
            &viewer,
            dir,
            OpenChannelOpts {
                name: Some("alpha-second".into()),
                group: Some("Alpha".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    assert!(!second_persistent.hub);
    hub.archive_channel(Some(&viewer), &hub_room.id, true)
        .unwrap();
    assert!(!hub.channel_summary(None, &eph_in_group.id).unwrap().hub);
    assert!(
        hub.channel_summary(None, &second_persistent.id)
            .unwrap()
            .hub
    );

    // 2. delete_ephemeral rejects archived and closed ephemeral rooms so archive confirmation is never bypassed.
    let archived_eph = hub
        .create_private_room(
            &viewer,
            "local",
            dir,
            crate::comms::PrivateRoomOpts {
                name: Some("arch-eph".into()),
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap();
    let archived_at = hub
        .archive_channel(Some(&viewer), &archived_eph.id, true)
        .unwrap()
        .archived_at
        .unwrap();
    let arch_err = mgr
        .delete_ephemeral_channel(&viewer, &archived_eph.id)
        .unwrap_err();
    assert!(
        arch_err.contains("Archived channels"),
        "expected archive guard error, got: {arch_err}"
    );
    assert!(hub.channel_summary(None, &archived_eph.id).is_some());
    // Archived ephemeral rooms can still be deleted via ChannelDelete confirmation.
    mgr.delete_channel(&viewer, &archived_eph.id, "arch-eph", archived_at)
        .unwrap();
    assert!(hub.channel_summary(None, &archived_eph.id).is_none());

    let closed_eph = hub
        .create_private_room(
            &viewer,
            "local",
            dir,
            crate::comms::PrivateRoomOpts {
                name: Some("closed-eph".into()),
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap();
    hub.close_channel(&viewer, &closed_eph.id, None).unwrap();
    assert!(mgr
        .delete_ephemeral_channel(&viewer, &closed_eph.id)
        .is_err());

    // 3. Room Env writes (`publish_env_changes`) advance in-memory `updated_at`, sliding `expires_at_ms`
    //    and deferring live ephemeral GC.
    let env_eph = hub
        .create_private_room(
            &viewer,
            "local",
            dir,
            crate::comms::PrivateRoomOpts {
                name: Some("env-slide".into()),
                ephemeral: true,
                ..Default::default()
            },
        )
        .unwrap();
    let store = mgr.store.as_ref().unwrap();
    store.flush();
    mgr.shutdown_all();
    store.shutdown();

    // Backdate `env_eph` past the 1h TTL in SQLite and reboot so in-memory `updated_at == 1`.
    {
        let conn = rusqlite::Connection::open(db.path().join("cant.db")).unwrap();
        conn.execute(
            "UPDATE channels SET updated_at = 1 WHERE id = ?1",
            rusqlite::params![&env_eph.id],
        )
        .unwrap();
    }
    let (mgr2, viewer2) = boot_with_local_operator(&fixture, &cfg);
    let hub2 = &mgr2.comms;
    let before = hub2.channel_summary(Some(&viewer2), &env_eph.id).unwrap();
    assert_eq!(before.expires_at_ms, Some(1 + 60 * 60 * 1000));
    assert!(mgr2
        .prune_expired_ephemeral_channels_now(true)
        .unwrap()
        .contains(&env_eph.id));

    // Perform a room-env write; in-memory `updated_at` and `expires_at_ms` must advance, deferring GC.
    hub2.room_env_set(
        &viewer2,
        Some(&env_eph.id),
        crate::comms::env::RoomSetOpts {
            name: "keepalive".into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value { value: json!(true) },
            shared: true,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap();
    let after_set = hub2.channel_summary(Some(&viewer2), &env_eph.id).unwrap();
    assert!(
        after_set.expires_at_ms.unwrap() > before.expires_at_ms.unwrap(),
        "room_env_set must slide expires_at_ms forward: before={:?}, after={:?}",
        before.expires_at_ms,
        after_set.expires_at_ms
    );
    assert!(
        !mgr2
            .prune_expired_ephemeral_channels_now(false)
            .unwrap()
            .contains(&env_eph.id),
        "live ephemeral GC must be deferred after room-env write"
    );
    assert!(hub2.channel_summary(Some(&viewer2), &env_eph.id).is_some());

    // Delete the room-env key and verify `expires_at_ms` never moves backward.
    hub2.room_env_del(&viewer2, Some(&env_eph.id), "keepalive", |_| None)
        .unwrap();
    let after_del = hub2.channel_summary(Some(&viewer2), &env_eph.id).unwrap();
    assert!(after_del.expires_at_ms.unwrap() >= after_set.expires_at_ms.unwrap());

    mgr2.shutdown_all();
    mgr2.store.as_ref().unwrap().shutdown();
}

#[tokio::test]
async fn set_runtime_validates_against_catalog_normalizes_and_honors_force_trapdoor() {
    use super::catalog::{parse_codex_models_cache, parse_pi_list_models};
    use super::pi_rpc::PiLaunchConfig;

    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("mock_pi.sh");
    let session_file = dir.path().join("session.jsonl");
    fs::write(&session_file, "{\"type\":\"session\"}\n").unwrap();
    fs::write(
        &script,
        format!(
            r#"#!/bin/sh
set -eu
read -r req
echo '{{"type":"response","id":"init-1","success":true,"data":{{"sessionFile":"{}"}}}}'
exec sleep 30
"#,
            session_file.display()
        ),
    )
    .unwrap();

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_launch_config(
        comms,
        InteractiveLaunchConfig {
            pi: PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec![script.as_os_str().to_os_string()],
            },
            ..Default::default()
        },
    ));
    let mut seeded = parse_pi_list_models(
        "provider model context max-out thinking images\n\
         anthropic claude-opus-5-5 1M 128K yes yes\n\
         anthropic claude-sonnet-5-5 1M 128K yes yes\n\
         openrouter claude-sonnet-5-5 1M 128K yes yes\n",
    );
    seeded.extend(parse_codex_models_cache(
        r#"{"models":[{"slug":"gpt-6.3-astra","display_name":"GPT-6.3-Astra","visibility":"list"}]}"#, 
    ));
    mgr.catalog.seed_external_for_test(seeded).await;
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().to_string_lossy().into_owned(),
            model: Some("anthropic/claude-opus-5-5".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    // Invalid model for pi is rejected BEFORE tearing down the live process.
    let err = mgr
        .set_runtime_with_options(&started.id, Some("pi"), "gpt-6.3-astra", false)
        .await
        .expect_err("codex-only model must be rejected on pi");
    assert!(err.contains("Unknown model"), "err={err}");
    let still_live = mgr
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == started.id)
        .unwrap();
    assert_eq!(still_live.status, SessionStatus::Idle);
    assert_eq!(
        still_live.model.as_deref(),
        Some("anthropic/claude-opus-5-5")
    );

    // Ambiguous canonical slug across two pi providers is rejected with exact choices.
    let amb = mgr
        .set_runtime_with_options(&started.id, Some("pi"), "claude-sonnet-5-5", false)
        .await
        .expect_err("ambiguous canonical slug must be rejected");
    assert!(
        amb.contains("anthropic/claude-sonnet-5-5") && amb.contains("openrouter/claude-sonnet-5-5")
    );

    // Unique canonical slug normalizes to provider/model.
    let (norm, _) = mgr
        .set_runtime_with_options(&started.id, Some("pi"), "claude-opus-5-5", false)
        .await
        .unwrap();
    assert_eq!(norm.model.as_deref(), Some("anthropic/claude-opus-5-5"));
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    // Explicit force=true trapdoor allows an unverified raw model string.
    let (forced, _) = mgr
        .set_runtime_with_options(&started.id, Some("pi"), "custom/unlisted-preview", true)
        .await
        .unwrap();
    assert_eq!(forced.model.as_deref(), Some("custom/unlisted-preview"));
    mgr.shutdown_all();
}

#[tokio::test]
async fn reset_session_clears_context_turns_transcript_and_advances_cursor() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let mgr = Arc::new(SessionManager::with_store(
        hub.clone(),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        store.clone(),
    ));
    let viewer = previews::local_kea_id();
    let dir = fixture.dir.path();
    let room = hub
        .open_private_room(&viewer, "local", dir, Some("ctx-room"), Default::default())
        .unwrap()
        .id;
    hub.send_message(&viewer, dir, &room, "older room context".into())
        .unwrap();
    hub.room_env_set(
        &viewer,
        Some(&room),
        crate::comms::env::RoomSetOpts {
            name: "digest".into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value {
                value: json!({"decisions": ["keep me"]}),
            },
            shared: true,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap();

    let mut events = mgr.subscribe_events();
    let agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;

    // Seed a turn, a pi transcript path, and a driver handle, then reset.
    {
        let mut inner = mgr.inner.lock().unwrap();
        let entry = inner.sessions.get_mut(&agent.id).unwrap();
        entry.turns.push(cant_protocol::daemon::SessionTurn {
            seq: 1,
            role: "user".into(),
            text: "old bloated prompt".into(),
            timestamp_ms: 1,
            metrics: None,
        });
        entry.next_turn_seq = 2;
        entry.driver_handle_json = Some("{\"kind\":\"agy\",\"session_id\":\"old\"}".into());
        let row = entry.to_store_row(Some(store.daemon_epoch_id().into()));
        store.send(StoreOp::UpsertSession(Box::new(row)));
        store.send(StoreOp::InsertTurn {
            session_id: agent.id.clone(),
            next_turn_seq: 2,
            turn: entry.turns[0].clone(),
            audience: TurnAudience::Coordination,
        });
    }
    store.flush();
    let pi_file = store.pi_session_path(&agent.id).unwrap();
    fs::write(&pi_file, "stale pi transcript").unwrap();

    let reset = mgr.reset_session(&agent.id).unwrap();
    assert_eq!(reset.status, SessionStatus::Hibernated);
    assert!(reset.resume_mode.is_none());
    assert!(!pi_file.exists(), "pi transcript file must be removed");
    assert!(mgr.session_history(&agent.id).unwrap().1.is_empty());
    // Room messages and Room Env stay intact.
    assert_eq!(
        hub.channel_summary(Some(&viewer), &room)
            .unwrap()
            .message_count,
        1
    );
    assert_eq!(
        hub.room_env_snapshot(Some(&viewer), &room)
            .unwrap()
            .bindings
            .len(),
        1
    );
    // Unread count for the reset agent is 0 so next wake will not replay old chat.
    assert_eq!(
        hub.channel_summary(Some(&agent.id), &room).unwrap().unread,
        0
    );

    // Verify driver_handle_json and turns stay wiped across store reload (no COALESCE resurrection).
    mgr.shutdown_all();
    store.shutdown();
    let store2 = Arc::new(StateStore::open(&cfg).unwrap().0);
    let snap = store2.load_sessions_snapshot().unwrap();
    let persisted = snap
        .sessions
        .iter()
        .find(|s| s.row.summary.id == agent.id)
        .unwrap();
    assert_eq!(persisted.row.summary.status, SessionStatus::Hibernated);
    assert_eq!(persisted.row.next_turn_seq, 0);
    assert!(persisted.row.driver_handle_json.is_none());
    assert!(persisted.row.resume_mode.is_none());
    assert!(persisted.turns.is_empty());
    store2.shutdown();
}

#[tokio::test]
async fn reset_channel_wipes_messages_fts_env_prunes_peers_and_resets_steward() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let mgr = Arc::new(SessionManager::with_store(
        hub.clone(),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        store.clone(),
    ));
    let viewer = previews::local_kea_id();
    let dir = fixture.dir.path();
    let room = hub
        .open_private_room(&viewer, "local", dir, Some("wipe-me"), Default::default())
        .unwrap()
        .id;
    hub.pin_channel(Some(&viewer), &room, true).unwrap();
    let m1 = hub
        .send_message(&viewer, dir, &room, "ephemeralneedle message".into())
        .unwrap();
    hub.room_env_set(
        &viewer,
        Some(&room),
        crate::comms::env::RoomSetOpts {
            name: "digest".into(),
            kind: cant_protocol::daemon::RoomBindingKind::Value {
                value: json!({"decisions": ["throw away"]}),
            },
            shared: true,
            expectation: CasExpectation::Any,
            doc: None,
        },
    )
    .unwrap();
    assert_eq!(
        store.search_messages("ephemeralneedle", 10).unwrap().len(),
        1
    );

    let mut events = mgr.subscribe_events();
    let mut env_events = hub.subscribe_env_updates();
    let steward = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let peer = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("scout".into()),
            role: AgentRole::Peer,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

    for keep in [None, Some("room/outline")] {
        // Non-local-kea caller is rejected.
        assert!(mgr.reset_channel(&peer.id, &room, keep).is_err());
        // Alias resolution is rejected (exact channel_id required).
        assert!(mgr.reset_channel(&viewer, "#wipe-me", keep).is_err());
    }

    let (summary, pruned, reset) = mgr.reset_channel(&viewer, &room, None).unwrap();
    assert_eq!(summary.id, room);
    assert!(summary.pinned, "pin must survive room reset");
    assert_eq!(summary.message_count, 0);
    assert_eq!(pruned, vec![peer.id.clone()]);
    assert_eq!(reset.len(), 1);
    assert_eq!(reset[0].id, steward.id);
    assert_eq!(reset[0].status, SessionStatus::Hibernated);
    assert!(!mgr.has_session(&peer.id));
    assert!(mgr.has_session(&steward.id));
    assert!(store
        .search_messages("ephemeralneedle", 10)
        .unwrap()
        .is_empty());
    assert!(hub
        .room_env_snapshot(Some(&viewer), &room)
        .unwrap()
        .bindings
        .is_empty());

    // Monotonic next_seq: a new message gets a strictly higher seq than m1.
    let m2 = hub
        .send_message(&viewer, dir, &room, "fresh start".into())
        .unwrap();
    assert!(
        m2.message.seq > m1.message.seq,
        "seq must stay monotonic across reset"
    );

    // ChannelReset event was broadcast on env_updates.
    let mut saw_reset_ev = false;
    while let Ok((ch_id, ev)) = env_events.try_recv() {
        if ch_id == room && matches!(ev, DaemonEvent::ChannelReset { .. }) {
            saw_reset_ev = true;
        }
    }
    assert!(saw_reset_ev, "expected DaemonEvent::ChannelReset broadcast");

    // Reload from SQLite and verify wipe persisted cleanly.
    mgr.shutdown_all();
    store.shutdown();
    let store2 = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub2 = CommsHub::with_store(store2.clone());
    let reloaded = hub2.channel_summary(Some(&viewer), &room).unwrap();
    assert!(reloaded.pinned);
    assert_eq!(reloaded.message_count, 1);
    assert!(hub2
        .room_env_snapshot(Some(&viewer), &room)
        .unwrap()
        .bindings
        .is_empty());
    let snap = store2.load_sessions_snapshot().unwrap();
    assert_eq!(snap.sessions.len(), 1);
    assert_eq!(snap.sessions[0].row.summary.id, steward.id);
    assert_eq!(snap.sessions[0].row.next_turn_seq, 0);
    assert!(snap.sessions[0].row.driver_handle_json.is_none());
    store2.shutdown();
}

#[tokio::test]
async fn reset_session_resets_next_turn_seq_and_restarts_at_one() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call","toolCallId":"tc-1","title":"read_file","status":"in_progress"}}}}}}'
    printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","title":"read_file","status":"completed"}}}}}}'
    printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"reply ok"}}}}}}}}'
    printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
done
"#
    ));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let mgr = Arc::new(SessionManager::with_store(
        hub.clone(),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        store.clone(),
    ));
    let viewer = previews::local_kea_id();
    let dir = fixture.dir.path();
    let room = hub
        .open_private_room(
            &viewer,
            "local",
            dir,
            Some("turn-seq-room"),
            Default::default(),
        )
        .unwrap()
        .id;

    let mut events = mgr.subscribe_events();
    let agent = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;

    // Run an initial turn (user seq 1, assistant seq 2) with an activity on turn 1.
    mgr.prompt(&agent.id, "before reset".into()).await.unwrap();
    wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;
    store.flush();

    let (_, turns_before) = mgr.session_history(&agent.id).unwrap();
    let seqs_before: Vec<u64> = turns_before.iter().map(|t| t.seq).collect();
    assert_eq!(seqs_before, vec![1, 2]);
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&agent.id].next_turn_seq,
        2
    );
    let acts_before = store.load_session_activities(&agent.id, 10).unwrap();
    assert_eq!(acts_before.len(), 1);
    assert_eq!(acts_before[0].turn_seq, 1);

    // Reset clears turns, activities, and resets next_turn_seq back to 0.
    mgr.reset_session(&agent.id).unwrap();
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&agent.id].next_turn_seq,
        0
    );
    assert!(mgr.session_history(&agent.id).unwrap().1.is_empty());
    assert!(store
        .load_session_activities(&agent.id, 10)
        .unwrap()
        .is_empty());
    // An UpsertSession while hibernated must not resurrect the old next_turn_seq.
    mgr.rename_session(&agent.id, "fresh-steward").unwrap();
    store.flush();
    let mid_snap = store.load_sessions_snapshot().unwrap();
    let mid_row = mid_snap
        .sessions
        .iter()
        .find(|s| s.row.summary.id == agent.id)
        .unwrap();
    assert_eq!(mid_row.row.next_turn_seq, 0);
    assert!(mid_row.turns.is_empty());

    // Next turn wakes the hibernated session and starts cleanly at turn_seq = 1.
    mgr.prompt(&agent.id, "after reset".into()).await.unwrap();
    wait_for_status(&mut events, &agent.id, SessionStatus::Running).await;
    wait_for_status(&mut events, &agent.id, SessionStatus::Idle).await;
    store.flush();

    let (_, turns_after) = mgr.session_history(&agent.id).unwrap();
    let seqs_after: Vec<u64> = turns_after.iter().map(|t| t.seq).collect();
    assert_eq!(seqs_after, vec![1, 2]);
    assert_eq!(turns_after[0].text, "after reset");
    assert_eq!(turns_after[1].text, "reply ok");
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&agent.id].next_turn_seq,
        2
    );
    let acts_after = store.load_session_activities(&agent.id, 10).unwrap();
    assert_eq!(acts_after.len(), 1);
    assert_eq!(acts_after[0].turn_seq, 1);

    // Reload from SQLite and verify turns, activities, and next_turn_seq persisted cleanly.
    mgr.shutdown_all();
    store.shutdown();
    let store2 = Arc::new(StateStore::open(&cfg).unwrap().0);
    let snap = store2.load_sessions_snapshot().unwrap();
    let persisted = snap
        .sessions
        .iter()
        .find(|s| s.row.summary.id == agent.id)
        .unwrap();
    assert_eq!(persisted.row.next_turn_seq, 2);
    let persisted_seqs: Vec<u64> = persisted.turns.iter().map(|t| t.seq).collect();
    assert_eq!(persisted_seqs, vec![1, 2]);
    assert_eq!(persisted.turns[0].text, "after reset");
    let persisted_acts = store2.load_session_activities(&agent.id, 10).unwrap();
    assert_eq!(persisted_acts.len(), 1);
    assert_eq!(persisted_acts[0].turn_seq, 1);
    store2.shutdown();
}

#[tokio::test]
async fn reset_channel_resets_steward_next_turn_seq_and_restarts_at_one() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call","toolCallId":"tc-1","title":"read_file","status":"in_progress"}}}}}}'
    printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","title":"read_file","status":"completed"}}}}}}'
    printf '%s\n' '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"steward reply"}}}}}}}}'
    printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
done
"#
    ));
    let db = tempfile::tempdir().unwrap();
    let cfg = crate::config::PersistenceConfig {
        data_dir: Some(db.path().into()),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let hub = Arc::new(CommsHub::with_store(store.clone()));
    let mgr = Arc::new(SessionManager::with_store(
        hub.clone(),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        store.clone(),
    ));
    let viewer = previews::local_kea_id();
    let dir = fixture.dir.path();
    let room = hub
        .open_private_room(
            &viewer,
            "local",
            dir,
            Some("room-seq-reset"),
            Default::default(),
        )
        .unwrap()
        .id;

    let mut events = mgr.subscribe_events();
    let steward = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let peer = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: dir.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("scout".into()),
            role: AgentRole::Peer,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

    // Run turns on the steward so next_turn_seq advances to 2.
    mgr.prompt(&steward.id, "pre-reset room turn".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    store.flush();
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&steward.id].next_turn_seq,
        2
    );

    // Room reset prunes the peer and resets the preserved steward's next_turn_seq to 0.
    let (_, pruned, reset) = mgr.reset_channel(&viewer, &room, None).unwrap();
    assert_eq!(pruned, vec![peer.id.clone()]);
    assert_eq!(reset.len(), 1);
    assert_eq!(reset[0].id, steward.id);
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&steward.id].next_turn_seq,
        0
    );
    assert!(mgr.session_history(&steward.id).unwrap().1.is_empty());
    assert!(store
        .load_session_activities(&steward.id, 10)
        .unwrap()
        .is_empty());

    // Next turn on the preserved steward starts at turn_seq = 1.
    mgr.prompt(&steward.id, "post-reset room turn".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Running).await;
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    store.flush();

    let (_, turns_after) = mgr.session_history(&steward.id).unwrap();
    let seqs_after: Vec<u64> = turns_after.iter().map(|t| t.seq).collect();
    assert_eq!(seqs_after, vec![1, 2]);
    assert_eq!(turns_after[0].text, "post-reset room turn");
    let acts_after = store.load_session_activities(&steward.id, 10).unwrap();
    assert_eq!(acts_after.len(), 1);
    assert_eq!(acts_after[0].turn_seq, 1);

    // Reload from SQLite and verify persisted state.
    mgr.shutdown_all();
    store.shutdown();
    let store2 = Arc::new(StateStore::open(&cfg).unwrap().0);
    let snap = store2.load_sessions_snapshot().unwrap();
    assert_eq!(snap.sessions.len(), 1);
    assert_eq!(snap.sessions[0].row.summary.id, steward.id);
    assert_eq!(snap.sessions[0].row.next_turn_seq, 2);
    let persisted_seqs: Vec<u64> = snap.sessions[0].turns.iter().map(|t| t.seq).collect();
    assert_eq!(persisted_seqs, vec![1, 2]);
    let persisted_acts = store2.load_session_activities(&steward.id, 10).unwrap();
    assert_eq!(persisted_acts.len(), 1);
    assert_eq!(persisted_acts[0].turn_seq, 1);
    store2.shutdown();
}

mod coordination {
    mod backends;
    mod bounce;
    mod managed;

    use super::*;
    use crate::comms::env::RoomWatchFilter;
    use crate::config::PersistenceConfig;

    fn stamp(generation: u64, seq: u64) -> TurnStamp {
        TurnStamp {
            generation,
            seq,
            origin: NoticeKind::Ordinary,
            audience: TurnAudience::Coordination,
            before: None,
        }
    }
    fn completed(text: &str) -> TurnEnd {
        TurnEnd::Complete {
            progress: String::new(),
            renew: false,
            metrics: TurnTimingTracker::new(Instant::now()).finish(Instant::now(), 1, None),
            text: text.into(),
            error: None,
        }
    }
    const CHIEF: &str = "sess_chief";
    const CHILD: &str = "sess_scout";
    const FAIL_HANDOFF: &str = "CREATE TRIGGER fail_handoff BEFORE INSERT ON coordination
        WHEN NEW.cause NOT LIKE 'prompt:%' BEGIN SELECT RAISE(IGNORE); END;";
    const REPLY: &str = r#"
while read -r line; do
    printf '%s\n' "$line" >> received
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ack"}}}}'
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
done
"#;
    struct World {
        fixture: MockAcpFixture,
        dir: std::path::PathBuf,
        cfg: PersistenceConfig,
        room: String,
    }
    impl World {
        fn open(cfg: &PersistenceConfig, dir: &Path) -> StateStore {
            assert_eq!(cfg.resolved_data_dir().as_deref(), Some(dir));
            let (store, notice) = StateStore::open(cfg).unwrap();
            assert!(notice.is_none() && store.is_persistent() && store.data_dir() == Some(dir));
            store
        }
        fn new(parked: bool, interrupted_children: bool) -> Self {
            Self::with_language(parked, interrupted_children, crate::language::TEST_JANET)
        }
        fn with_language(
            parked: bool,
            interrupted_children: bool,
            language: crate::language::Language,
        ) -> Self {
            let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}{REPLY}"));
            let dir = fixture.dir.path().canonicalize().unwrap();
            let cfg = PersistenceConfig {
                data_dir: Some(dir.clone()),
                ..Default::default()
            };
            let store = Arc::new(Self::open(&cfg, &dir));
            let hub = CommsHub::with_store(store.clone());
            let room = hub
                .open_channel(
                    "cli",
                    &dir,
                    OpenChannelOpts {
                        name: Some("orchard".into()),
                        ..Default::default()
                    },
                )
                .unwrap()
                .channel
                .id;
            store.shutdown();
            let conn = rusqlite::Connection::open(dir.join("cant.db")).unwrap();
            for (id, handle, interrupted) in [
                (CHIEF, "chief", parked),
                (CHILD, "scout", interrupted_children),
                ("sess_fern", "fern", interrupted_children),
            ] {
                let parent = (id != CHIEF).then_some(CHIEF);
                let role = if parent.is_some() { "peer" } else { "steward" };
                conn.execute(
                    "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,parent_session_id,
                        status,created_at,updated_at,next_turn_seq,in_flight_turn_seq,repl_guest)
                     VALUES (?1,?2,'agy',?3,?4,?5,?6,'running',1,1,?7,?8,?9)",
                    (
                        id,
                        &room,
                        fixture.dir.path().to_str().unwrap(),
                        role,
                        handle,
                        parent,
                        interrupted,
                        interrupted.then_some(1),
                        language.id,
                    ),
                )
                .unwrap();
                if interrupted {
                    conn.execute(
                        "INSERT INTO session_events(session_id,event_kind,in_context,turn_seq,role,body,created_at_ms,room_reply)
                         VALUES (?1,'turn',0,1,'user','original task',1,1)", [id],
                    ).unwrap();
                }
            }
            Self {
                fixture,
                dir,
                cfg,
                room,
            }
        }
        fn boot(&self) -> Arc<SessionManager> {
            self.boot_with_language(crate::language::TEST_JANET)
        }
        fn boot_with_language(&self, language: crate::language::Language) -> Arc<SessionManager> {
            let store = Arc::new(Self::open(&self.cfg, &self.dir));
            let hub = Arc::new(CommsHub::with_store(store.clone()));
            Arc::new(SessionManager::build(
                hub,
                InteractiveLaunchConfig {
                    agy: self.fixture.launch_config(),
                    ..Default::default()
                },
                Some(store),
                Arc::new(JobManager::new(Default::default())),
                language,
            ))
        }
        fn db(&self) -> rusqlite::Connection {
            rusqlite::Connection::open(self.dir.join("cant.db")).unwrap()
        }
        fn stage_recovery(&self, mgr: &SessionManager) -> NoticeKey {
            let candidates = std::mem::take(&mut *mgr.boot_candidates.lock().unwrap());
            let mut self_seq = None;
            let mut children = Vec::new();
            for c in candidates {
                match c {
                    BootCandidate::Child(child) => children.push(child),
                    BootCandidate::SelfTurn(s) if s.id == CHIEF => self_seq = Some(s.seq),
                    BootCandidate::SelfTurn(_) => {}
                }
            }
            mgr.comms
                .stage_recovery(
                    Some(&self.room),
                    CHIEF,
                    self_seq,
                    children,
                    |_| true,
                    |_| true,
                )
                .unwrap()
                .unwrap()
        }
        fn watch(&self, mgr: &SessionManager, once: bool) {
            mgr.comms
                .room_env_watch(
                    CHIEF,
                    Some(&self.room),
                    "scout/status",
                    RoomWatchFilter::AnyChange,
                    once,
                    Some("inspect handoff".into()),
                )
                .unwrap();
        }
        fn hit(&self, mgr: &SessionManager) {
            mgr.comms
                .room_env_set(
                    CHILD,
                    Some(&self.room),
                    crate::comms::env::RoomSetOpts {
                        name: "status".into(),
                        kind: cant_protocol::daemon::RoomBindingKind::Value {
                            value: json!({"status":"done","summary":"finished"}),
                        },
                        shared: false,
                        expectation: CasExpectation::Any,
                        doc: None,
                    },
                )
                .unwrap();
        }
        fn publish_outline(&self, mgr: &SessionManager) {
            mgr.comms
                .room_env_set(
                    CHIEF,
                    Some(&self.room),
                    crate::comms::env::RoomSetOpts {
                        name: "outline".into(),
                        shared: true,
                        doc: None,
                        expectation: CasExpectation::Any,
                        kind: cant_protocol::daemon::RoomBindingKind::Value {
                            value: json!(["keep this"]),
                        },
                    },
                )
                .unwrap();
        }
        fn pending(&self, mgr: &SessionManager) -> Vec<(NoticeKey, Coordination)> {
            mgr.store
                .as_ref()
                .unwrap()
                .load_comms_snapshot()
                .unwrap()
                .channels
                .into_iter()
                .find(|c| c.row.id == self.room)
                .unwrap()
                .pending
                .into_iter()
                .map(|(k, p)| (k, p.notice))
                .collect()
        }
        fn close(&self, mgr: Arc<SessionManager>) {
            mgr.shutdown_all();
            mgr.store.as_ref().unwrap().shutdown();
        }
        fn no_chat(&self, mgr: &SessionManager) {
            assert!(mgr
                .comms
                .peek_channel(Some("cli"), &self.room, 10)
                .unwrap()
                .1
                .is_empty());
        }
    }

    #[tokio::test]
    async fn drain_leaves_late_watch_pending_for_next_authorized_activation() {
        let w = World::new(false, false);
        let mgr = w.boot();
        w.watch(&mgr, true);
        drop(mgr.request_shutdown(Some(5000)).unwrap());
        w.hit(&mgr);
        mgr.scan_pending();
        assert_eq!(w.pending(&mgr).len(), 1);
        assert!(mgr.inner.lock().unwrap().sessions[CHIEF]
            .runtime
            .live
            .is_none());
        w.close(mgr);
        let mgr = w.boot();
        assert_eq!(w.pending(&mgr).len(), 1);
        w.close(mgr);
    }

    #[tokio::test]
    async fn once_wakes_hibernated_steward_without_chat_or_duplicate_fallback() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        let _child = attach(&mgr, CHILD);
        let turn = begin_child(&mgr, &w.room);
        w.watch(&mgr, true);
        w.hit(&mgr);
        mgr.finalize_turn(CHILD, turn, completed("finished"), |_, _| Vec::new())
            .unwrap();
        assert_eq!(w.pending(&mgr).len(), 1);
        // The broadcast was lost before the router even subscribed.
        mgr.start_channel_router();
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        let turns = mgr.session_history(CHIEF).unwrap().1;
        assert_eq!(turns.len(), 2);
        assert!(turns[0].text.contains("[room-watch #orchard r1"));
        assert!(turns[0].text.contains("inspect handoff"));
        assert!(w.pending(&mgr).is_empty());
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[test]
    fn fallback_requires_proof_at_the_final_status_revision_and_keeps_errors() {
        for (writes, error, expected) in [
            (vec!["in_progress"], false, Some("idle")),
            (vec!["done", "done"], false, Some("idle")),
            (vec!["in_progress", "done"], false, None),
            (vec!["done"], true, Some("error")),
        ] {
            let w = World::new(false, false);
            let mgr = w.boot();
            mgr.comms
                .room_env_watch(
                    CHIEF,
                    Some(&w.room),
                    "scout/status",
                    RoomWatchFilter::FieldEquals {
                        field: "status".into(),
                        value: json!("done"),
                    },
                    true,
                    None,
                )
                .unwrap();
            let _child = attach(&mgr, CHILD);
            let mut parent = attach(&mgr, CHIEF);
            let seq = mgr
                .begin_prompt(CHILD, 1, "task", TurnAudience::Coordination)
                .unwrap()
                .unwrap();
            let mut turn = stamp(1, seq);
            turn.before = mgr.snapshot_child_room_rev(CHILD, &w.room);
            for status in writes {
                mgr.comms
                    .room_env_set(
                        CHILD,
                        Some(&w.room),
                        crate::comms::env::RoomSetOpts {
                            name: "status".into(),
                            kind: cant_protocol::daemon::RoomBindingKind::Value {
                                value: json!({"status":status, "summary":"finished"}),
                            },
                            shared: false,
                            expectation: CasExpectation::Any,
                            doc: None,
                        },
                    )
                    .unwrap();
                // Proof must outlive both disarming and consuming the one-shot.
                if !w.pending(&mgr).is_empty() {
                    let key = queued_key(&mgr, &mut parent);
                    let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                    assert!(claim.prompt.contains("[room-watch"));
                    mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| Vec::new())
                        .unwrap();
                }
            }
            let end = if error {
                TurnEnd::Failed("failed task".into())
            } else {
                completed("Detailed markdown summary: all 12 checks passed.")
            };
            mgr.finalize_turn(CHILD, turn, end, |_, _| Vec::new())
                .unwrap();
            if let Some(kind) = expected {
                let key = queued_key(&mgr, &mut parent);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(claim
                    .prompt
                    .contains(&format!("[peer-turn-ended @scout ({kind})]")));
            }
            assert!(w.pending(&mgr).is_empty());
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn cross_room_steward_gets_fallback_for_unadmitted_mention_but_not_direct() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let other = mgr
            .comms
            .open_channel(
                "cli",
                w.fixture.dir.path(),
                OpenChannelOpts {
                    name: Some("grove".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        w.close(mgr);
        w.db()
            .execute(
                "UPDATE sessions SET channel_id=?1,role='steward' WHERE id=?2",
                (&other, CHILD),
            )
            .unwrap();
        let mgr = w.boot();
        let _child = attach(&mgr, CHILD);
        let mut parent = attach(&mgr, CHIEF);
        for audience in [TurnAudience::Direct, TurnAudience::Room] {
            let seq = mgr
                .begin_prompt(CHILD, 1, "task", audience)
                .unwrap()
                .unwrap();
            let before = mgr.snapshot_child_room_rev(CHILD, &other);
            assert!(before.is_some());
            mgr.finalize_turn(
                CHILD,
                TurnStamp {
                    audience,
                    before,
                    ..stamp(1, seq)
                },
                completed("@chief update"),
                |text, recipients| {
                    mgr.comms
                        .send_message_with_position(
                            CHILD,
                            w.fixture.dir.path(),
                            &other,
                            text.into(),
                            None,
                            recipients,
                        )
                        .unwrap()
                        .deliveries
                },
            )
            .unwrap();
            if audience == TurnAudience::Direct {
                assert!(mgr.comms.pending_notices().is_empty());
                assert_eq!(mgr.comms.last_message_seq(&other), 0);
            } else {
                let key = queued_key(&mgr, &mut parent);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(claim
                    .prompt
                    .contains("[peer-turn-ended @scout (idle)]: @chief update"));
            }
        }
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[tokio::test]
    async fn child_handoff_wakes_sleeping_steward() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        mgr.prompt(CHILD, "check task".into()).await.unwrap();
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        assert!(mgr.session_history(CHIEF).unwrap().1[0]
            .text
            .contains("[peer-turn-ended @scout (idle)]: ack"));
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[tokio::test]
    async fn failed_init_keeps_disarmed_once_until_explicit_activation() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let script = fs::read(&w.fixture.script).unwrap();
        fs::write(&w.fixture.script, "exit 1").unwrap();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        w.watch(&mgr, true);
        w.hit(&mgr);
        wait_for_status(&mut rx, CHIEF, SessionStatus::Error).await;
        assert!(mgr.prompt(CHIEF, "late task".into()).await.is_err());
        assert_eq!(w.pending(&mgr).len(), 1);
        assert!(mgr
            .comms
            .room_env_watches(CHIEF, Some(&w.room))
            .unwrap()
            .1
            .is_empty());
        w.close(mgr);
        fs::write(&w.fixture.script, script).unwrap();
        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        mgr.scan_pending();
        assert_eq!(
            mgr.session_history(CHIEF).unwrap().0.status,
            SessionStatus::Error
        );
        mgr.wake_session(CHIEF, false).await.unwrap();
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn full_inbox_coalesces_repeats_and_stale_generation_cannot_claim() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let (mut inbox, tx) = {
            let mut inner = mgr.inner.lock().unwrap();
            let e = inner.sessions.get_mut(CHIEF).unwrap();
            let inbox = e.runtime.attach(None);
            (inbox, e.runtime.commands().unwrap())
        };
        for _ in 0..64 {
            tx.try_send(mgr.admitted(
                CHIEF,
                SessionCommand::Prompt {
                    prompt: "task".into(),
                    source_seq: None,
                    audience: TurnAudience::Coordination,
                    failover_retry: None,
                },
            ))
            .unwrap();
        }
        // Only the tail watch may coalesce across the two writes.
        w.watch(&mgr, true);
        w.watch(&mgr, false);
        w.hit(&mgr);
        mgr.scan_pending();
        assert_eq!(w.pending(&mgr).len(), 2);
        for _ in 0..64 {
            inbox.cmd_rx.try_recv().unwrap();
        }
        mgr.scan_pending();
        w.hit(&mgr);
        mgr.scan_pending();
        let mut prompts = Vec::new();
        while let Ok(Admitted {
            command: SessionCommand::Coordinate(key),
            ..
        }) = inbox.cmd_rx.try_recv()
        {
            assert!(mgr.begin_coordination(&key, 0).unwrap().is_none());
            let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
            prompts.push(claim.prompt);
            mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| Vec::new())
                .unwrap();
        }
        assert_eq!(prompts.len(), 2);
        assert!(prompts
            .iter()
            .any(|p| p.contains("r2") && p.contains("2 matches")));
        assert!(prompts
            .iter()
            .any(|p| p.contains("r1") && !p.contains("2 matches")));
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn revoked_closed_and_archived_rooms_cannot_wake_or_read_pending() {
        for action in ["leave", "archive", "close", "cancel", "stop", "reset"] {
            let w = World::new(false, false);
            let mgr = w.boot();
            w.watch(&mgr, true);
            w.watch(&mgr, false);
            w.hit(&mgr);
            match action {
                "leave" => {
                    mgr.comms.leave_channel(CHIEF, &w.room).unwrap();
                }
                "archive" => {
                    mgr.comms.archive_channel(None, &w.room, true).unwrap();
                }
                "close" => {
                    mgr.comms.close_channel("cli", &w.room, None).unwrap();
                }
                "cancel" => {
                    assert_eq!(
                        mgr.comms
                            .room_env_unwatch(CHIEF, Some(&w.room), "*")
                            .unwrap()
                            .1,
                        2
                    );
                }
                "stop" => mgr.stop_session(CHIEF).unwrap(),
                _ => {
                    mgr.reset_session(CHIEF).unwrap();
                }
            }
            mgr.scan_pending();
            assert!(mgr.inner.lock().unwrap().sessions[CHIEF]
                .runtime
                .live
                .is_none());
            w.close(mgr);
            let mgr = w.boot();
            if action == "leave" {
                assert!(!mgr.comms.authorized_members(&w.room, &[CHIEF]));
            }
            assert!(w.pending(&mgr).is_empty(), "{action}");
            if action == "cancel" {
                assert!(mgr
                    .comms
                    .room_env_watches(CHIEF, Some(&w.room))
                    .unwrap()
                    .1
                    .is_empty());
            }
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn boot_groups_peers_once_and_preserves_parked_retry_and_audience() {
        use crate::language::{TEST_JANET, TEST_MONTY};
        for (language, parked) in [
            (TEST_MONTY, true),
            (TEST_MONTY, false),
            (TEST_JANET, true),
            (TEST_JANET, false),
        ] {
            let w = World::with_language(parked, true, language);
            let mgr = w.boot_with_language(language);
            let mut rx = mgr.subscribe_events();
            mgr.start_channel_router();
            mgr.start_boot_recovery(CancellationToken::new());
            wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
            let (summary, history) = mgr.session_history(CHIEF).unwrap();
            assert_eq!(summary.interrupted_turn_seq, None);
            assert_eq!(history.len(), usize::from(parked) + 2);
            let prompt = &history[usize::from(parked)].text;
            assert!(
                prompt.contains("[daemon-recovered #orchard]")
                    && prompt.contains("@scout")
                    && prompt.contains("@fern")
                    && prompt.contains("<peer>/status, room/digest")
            );
            assert_eq!(
                prompt.contains("Your prior turn (turn 1) was interrupted by a daemon restart"),
                parked
            );
            assert!(!prompt.contains("parked"));
            for (slash, dotted) in [
                ("sessions/list", "sessions.list"),
                ("workspaces/list", "workspaces.list"),
                ("sessions/prompt", "sessions.prompt"),
            ] {
                assert_eq!(prompt.contains(slash), language.id != TEST_MONTY.id);
                assert_eq!(prompt.contains(dotted), language.id == TEST_MONTY.id);
            }
            assert!(!fs::read_to_string(w.fixture.dir.path().join("received"))
                .unwrap()
                .contains("original task"));
            for child in [CHILD, "sess_fern"] {
                assert_eq!(
                    mgr.inner.lock().unwrap().sessions[child].runtime.generation,
                    0
                );
            }
            w.no_chat(&mgr);
            w.close(mgr);
            let mgr = w.boot_with_language(language);
            assert!(mgr.boot_candidates.lock().unwrap().is_empty());
            assert!(w.pending(&mgr).is_empty());
            assert_eq!(
                mgr.session_history(CHIEF).unwrap().0.interrupted_turn_seq,
                None
            );
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn boot_auto_bumps_interrupted_steward_without_children_to_idle() {
        let w = World::new(true, false);
        // An unavailable pin must leave the original interruption eligible for recovery.
        let unavailable = w.boot_with_language(crate::language::TEST_MONTY);
        assert!(unavailable.boot_candidates.lock().unwrap().is_empty());
        unavailable.start_boot_recovery(CancellationToken::new());
        w.close(unavailable);
        let attempted: Option<u64> = w
            .db()
            .query_row(
                "SELECT recovery_attempted_seq FROM sessions WHERE id=?1",
                [CHIEF],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(attempted, None);

        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;

        let (summary, history) = mgr.session_history(CHIEF).unwrap();
        assert_eq!(summary.status, SessionStatus::Idle);
        assert_eq!(summary.interrupted_turn_seq, None);
        assert_eq!(history.len(), 3);
        assert!(history[1].text.contains("[daemon-recovered #orchard]"));
        assert!(history[1].text.contains("turn 1"));
        assert!(history[1].text.contains("not automatically replayed"));
        assert!(!history[1].text.contains("parked"));
        assert!(!fs::read_to_string(w.fixture.dir.path().join("received"))
            .unwrap()
            .contains("original task"));
        for child in [CHILD, "sess_fern"] {
            assert_eq!(
                mgr.inner.lock().unwrap().sessions[child].runtime.generation,
                0
            );
        }

        // Follow-up room message and watch work immediately without InterruptedHold.
        w.watch(&mgr, true);
        let sent = post(&mgr, &w.room, "@chief follow up").unwrap();
        let receipt = sent.deliveries.iter().find(|r| r.peer == CHIEF).unwrap();
        assert_eq!(
            receipt.delivery,
            DeliveryOutcome::Managed(TurnDisposition::Persisted)
        );
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        w.hit(&mgr);
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;

        w.close(mgr);
        // Second daemon restart must not re-bump the already-recovered turn.
        let mgr = w.boot();
        assert!(mgr.boot_candidates.lock().unwrap().is_empty());
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn boot_auto_bumps_standalone_root_session_to_idle_and_is_idempotent() {
        let w = World::new(false, false);
        let conn = w.db();
        let cwd = w.fixture.dir.path().to_str().unwrap();
        conn.execute(
            "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,parent_session_id,
                status,created_at,updated_at,next_turn_seq,in_flight_turn_seq,repl_guest)
             VALUES ('sess_solo',NULL,'agy',?1,'peer','solo',NULL,'running',1,1,1,1,'janet')",
            [cwd],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events(session_id,event_kind,in_context,turn_seq,role,body,created_at_ms,room_reply)
             VALUES ('sess_solo','turn',0,1,'user','solo original task',1,0)",
            [],
        )
        .unwrap();

        let mgr = w.boot();
        // Stage a follow-up prompt before recovery runs; it must drain after clean recovery.
        mgr.prompt("sess_solo", "queued solo follow-up".into())
            .await
            .unwrap();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, "sess_solo", SessionStatus::Running).await;
        wait_for_status(&mut rx, "sess_solo", SessionStatus::Idle).await;
        // Queued follow-up prompt drains automatically once Idle.
        wait_for_status(&mut rx, "sess_solo", SessionStatus::Running).await;
        wait_for_status(&mut rx, "sess_solo", SessionStatus::Idle).await;

        let (summary, history) = mgr.session_history("sess_solo").unwrap();
        assert_eq!(summary.status, SessionStatus::Idle);
        assert_eq!(summary.interrupted_turn_seq, None);
        assert!(history[1].text.contains("[daemon-recovered]"));
        assert!(history[1].text.contains("turn 1"));
        assert!(history[1].text.contains("not automatically replayed"));
        assert_eq!(history[3].text, "queued solo follow-up");
        assert!(!fs::read_to_string(w.fixture.dir.path().join("received"))
            .unwrap()
            .contains("solo original task"));
        assert_eq!(
            mgr.inner.lock().unwrap().sessions[CHIEF].runtime.generation,
            0
        );

        w.close(mgr);
        // Second boot: no duplicate bump.
        let mgr = w.boot();
        assert!(mgr.boot_candidates.lock().unwrap().is_empty());
        assert!(mgr.comms.pending_notices().is_empty());
        w.close(mgr);

        // A *new* interruption on a later turn seq IS eligible for a single recovery.
        conn.execute(
            "UPDATE sessions SET status='running', in_flight_turn_seq=6, next_turn_seq=6 WHERE id='sess_solo'",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events(session_id,event_kind,in_context,turn_seq,role,body,created_at_ms,room_reply)
             VALUES ('sess_solo','turn',0,6,'user','later task',2,0)",
            [],
        )
        .unwrap();
        let mgr = w.boot();
        assert_eq!(mgr.boot_candidates.lock().unwrap().len(), 1);
        assert_eq!(mgr.boot_candidates.lock().unwrap()[0].seq(), 6);
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, "sess_solo", SessionStatus::Running).await;
        wait_for_status(&mut rx, "sess_solo", SessionStatus::Idle).await;
        let (summary, history) = mgr.session_history("sess_solo").unwrap();
        assert_eq!(summary.interrupted_turn_seq, None);
        assert!(history.iter().any(|t| t.text.contains("turn 6")));
        w.close(mgr);
    }

    #[tokio::test]
    async fn boot_recovery_never_bumps_non_interrupted_cancelled_stopped_error_or_auto_paused() {
        let w = World::new(false, false);
        let conn = w.db();
        let cwd = w.fixture.dir.path().to_str().unwrap();
        // Stopped, Error, auto_paused-interrupted, and Idle standalone sessions.
        conn.execute(
            "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,created_at,updated_at,next_turn_seq,in_flight_turn_seq,repl_guest)
             VALUES ('sess_stopped',NULL,'agy',?1,'peer','stopped','stopped',1,1,1,1,'janet')",
            [cwd],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,last_error,created_at,updated_at,next_turn_seq,in_flight_turn_seq,repl_guest)
             VALUES ('sess_err',NULL,'agy',?1,'peer','err','error','boom',1,1,1,1,'janet')",
            [cwd],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,last_error,created_at,updated_at,next_turn_seq,in_flight_turn_seq,repl_guest)
             VALUES ('sess_quota',NULL,'agy',?1,'peer','quota','running',?2,1,1,1,1,'janet')",
            (cwd, crate::sessions::coordination::QUOTA_PAUSE),
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,created_at,updated_at,next_turn_seq,repl_guest)
             VALUES ('sess_idle',NULL,'agy',?1,'peer','idle','idle',1,1,0,'janet')",
            [cwd],
        )
        .unwrap();
        // Manually SessionCancel a running turn on a standalone session, then reboot.
        conn.execute(
            "INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,created_at,updated_at,next_turn_seq,repl_guest)
             VALUES ('sess_cancel',NULL,'agy',?1,'peer','cancel','hibernated',1,1,0,'janet')",
            [cwd],
        )
        .unwrap();
        let mgr = w.boot();
        fs::write(
            &w.fixture.script,
            format!(
                r#"{HANDSHAKE}
read -r line
id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
read -r cancel_line
printf '%s\n' "$cancel_line" >> cancellations
echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"cancelled\"}}}}"
"#
            ),
        )
        .unwrap();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.prompt("sess_cancel", "cancel me".into()).await.unwrap();
        wait_for_status(&mut rx, "sess_cancel", SessionStatus::Running).await;
        mgr.cancel_turn("sess_cancel").unwrap();
        let cancelled = wait_for_status(&mut rx, "sess_cancel", SessionStatus::Idle).await;
        assert_eq!(cancelled.interrupted_turn_seq, None);
        w.close(mgr);

        // Reboot and run boot recovery: none of these sessions may be bumped.
        let mgr = w.boot();
        assert!(mgr.boot_candidates.lock().unwrap().is_empty());
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        mgr.scan_pending();
        let inner = mgr.inner.lock().unwrap();
        for sid in [
            CHIEF,
            CHILD,
            "sess_fern",
            "sess_stopped",
            "sess_err",
            "sess_quota",
            "sess_idle",
            "sess_cancel",
        ] {
            assert_eq!(
                inner.sessions[sid].runtime.generation, 0,
                "session {sid} should not be bumped"
            );
        }
        drop(inner);
        w.close(mgr);
    }

    #[tokio::test]
    async fn boot_recovery_failure_and_quota_pause_preserve_interrupted_and_do_not_loop() {
        let w = World::new(true, false);
        let mgr = w.boot();
        // Return a quota-exhausted response during recovery turn.
        fs::write(
            &w.fixture.script,
            format!(
                r#"{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Error: quota exceeded"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
            ),
        )
        .unwrap();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        let summary = wait_for_status(&mut rx, CHIEF, SessionStatus::Interrupted).await;
        assert_eq!(summary.interrupted_turn_seq, Some(1));
        assert!(summary
            .last_error
            .as_deref()
            .is_some_and(|e| e.starts_with(crate::sessions::coordination::QUOTA_PAUSE)));
        w.close(mgr);

        // Next daemon restart must NOT crash-loop or re-bump turn 1.
        let mgr = w.boot();
        assert!(mgr.boot_candidates.lock().unwrap().is_empty());
        assert!(w.pending(&mgr).is_empty());
        mgr.start_boot_recovery(CancellationToken::new());
        mgr.scan_pending();
        assert_eq!(
            mgr.inner.lock().unwrap().sessions[CHIEF].runtime.generation,
            0
        );
        w.close(mgr);
    }

    #[tokio::test]
    async fn parked_retry_survives_recovery_init_failure_and_crash_during_turn() {
        for fail in [true, false] {
            let w = World::new(true, true);
            let mgr = w.boot();
            fs::write(
                &w.fixture.script,
                if fail {
                    "exit 1".into()
                } else {
                    format!("{HANDSHAKE}\nexec sleep 30")
                },
            )
            .unwrap();
            let mut rx = mgr.subscribe_events();
            mgr.start_channel_router();
            mgr.start_boot_recovery(CancellationToken::new());
            wait_for_status(
                &mut rx,
                CHIEF,
                if fail {
                    SessionStatus::Interrupted
                } else {
                    SessionStatus::Running
                },
            )
            .await;
            if !fail {
                assert!(mgr
                    .wake_session(CHIEF, true)
                    .await
                    .unwrap_err()
                    .contains("recovery busy"));
                assert!(mgr.prompt(CHIEF, "new task".into()).await.is_err());
                let snap = mgr
                    .store
                    .as_ref()
                    .unwrap()
                    .load_sessions_snapshot()
                    .unwrap();
                let chief = snap
                    .sessions
                    .iter()
                    .find(|s| s.row.summary.id == CHIEF)
                    .unwrap();
                assert_eq!(chief.row.in_flight_turn_seq, Some(2));
                assert_eq!(chief.row.interrupted_turn_seq, Some(1));
            }
            w.close(mgr);
            let mgr = w.boot();
            assert!(mgr.boot_candidates.lock().unwrap().is_empty());
            assert_eq!(w.pending(&mgr).len(), usize::from(fail));
            assert!(matches!(
                mgr.inner.lock().unwrap().sessions[CHIEF].runtime.turn,
                TurnState::Interrupted {
                    seq: 1,
                    audience: TurnAudience::Room
                }
            ));
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn failed_transfer_rolls_back_revision_disarm_and_publication() {
        let w = World::new(false, false);
        let mgr = w.boot();
        w.watch(&mgr, true);
        let mut events = mgr.comms.subscribe_env_updates();
        let conn = rusqlite::Connection::open(w.fixture.dir.path().join("cant.db")).unwrap();
        for (op, raise) in [
            ("INSERT ON coordination", "ABORT,'fixture'"),
            ("INSERT ON coordination", "IGNORE"),
            ("DELETE ON room_env_watches", "IGNORE"),
        ] {
            conn.execute_batch(&format!(
                "CREATE TRIGGER reject_notice BEFORE {op} BEGIN SELECT RAISE({raise}); END;"
            ))
            .unwrap();
            let result = mgr.comms.room_env_set(
                CHILD,
                Some(&w.room),
                crate::comms::env::RoomSetOpts {
                    name: "status".into(),
                    kind: cant_protocol::daemon::RoomBindingKind::Value { value: json!(1) },
                    shared: false,
                    expectation: CasExpectation::Any,
                    doc: None,
                },
            );
            assert!(result.is_err());
            assert!(events.try_recv().is_err());
            assert_eq!(
                mgr.comms
                    .room_env_watches(CHIEF, Some(&w.room))
                    .unwrap()
                    .1
                    .len(),
                1
            );
            assert!(mgr
                .comms
                .room_env_snapshot(Some(CHIEF), &w.room)
                .unwrap()
                .bindings
                .is_empty());
            let snapshot = mgr.store.as_ref().unwrap().load_comms_snapshot().unwrap();
            assert_eq!(snapshot.channels[0].row.env_rev, 0);
            assert_eq!(snapshot.channels[0].watches.len(), 1);
            conn.execute_batch("DROP TRIGGER reject_notice;").unwrap();
        }
        w.hit(&mgr);
        assert_eq!(w.pending(&mgr)[0].1.revision(), 1);
        w.close(mgr);
    }

    #[tokio::test]
    async fn interrupted_defers_watch_until_retry_and_queued_key_rechecks_access() {
        let w = World::new(true, false);
        let mgr = w.boot();
        w.watch(&mgr, true);
        w.hit(&mgr);
        mgr.scan_pending();
        assert_eq!(
            mgr.session_history(CHIEF).unwrap().0.status,
            SessionStatus::Interrupted
        );
        let mut rx = mgr.subscribe_events();
        mgr.wake_session(CHIEF, true).await.unwrap();
        for _ in 0..2 {
            wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        }
        let history = mgr.session_history(CHIEF).unwrap().1;
        assert_eq!(history[1].text, "original task");
        assert!(history[3].text.contains("[room-watch"));
        w.close(mgr);

        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = mgr
            .inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(CHIEF)
            .unwrap()
            .runtime
            .attach(None);
        w.watch(&mgr, true);
        w.hit(&mgr);
        mgr.scan_pending();
        let SessionCommand::Coordinate(key) = inbox.cmd_rx.try_recv().unwrap().command else {
            panic!("missing coordination command")
        };
        mgr.comms.archive_channel(None, &w.room, true).unwrap();
        assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
        assert!(w.pending(&mgr).is_empty());
        assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn recovery_cancel_restores_retry_and_holds_addressed_input() {
        let w = World::new(true, true);
        let mgr = w.boot();
        let normal = fs::read(&w.fixture.script).unwrap();
        fs::write(&w.fixture.script, format!("{HANDSHAKE}\nexec sleep 30")).unwrap();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        assert!(mgr
            .set_model(CHIEF, "another")
            .await
            .unwrap_err()
            .contains("recovery busy"));
        let sent = post(&mgr, &w.room, "@chief new request").unwrap();
        let chief = sent.deliveries.iter().find(|r| r.peer == CHIEF).unwrap();
        assert_eq!(
            chief.delivery,
            DeliveryOutcome::Managed(TurnDisposition::Deferred {
                reason: DeferReason::Recovering,
                persisted: true
            })
        );
        assert_eq!(w.pending(&mgr).len(), 1);
        mgr.cancel_turn(CHIEF).unwrap();
        let summary = wait_for_status(&mut rx, CHIEF, SessionStatus::Interrupted).await;
        assert_eq!(summary.interrupted_turn_seq, Some(1));
        fs::write(&w.fixture.script, normal).unwrap();
        mgr.wake_session(CHIEF, false).await.unwrap();
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        assert!(mgr
            .session_history(CHIEF)
            .unwrap()
            .1
            .last()
            .unwrap()
            .text
            .contains("new request"));
        w.close(mgr);
    }

    #[tokio::test]
    async fn boot_cas_rejects_stale_set_and_selects_oldest_parent() {
        let w = World::new(false, true);
        let conn = rusqlite::Connection::open(w.fixture.dir.path().join("cant.db")).unwrap();
        conn.execute("INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,created_at,updated_at,repl_guest)
            SELECT 'sess_sage',channel_id,driver,cwd,role,'sage','hibernated',0,0,repl_guest FROM sessions WHERE id=?1",[CHIEF]).unwrap();
        conn.execute(
            "UPDATE sessions SET parent_session_id='sess_sage' WHERE id=?1",
            [CHILD],
        )
        .unwrap();
        let mgr = w.boot();
        let candidates: Vec<_> = mgr
            .boot_candidates
            .lock()
            .unwrap()
            .iter()
            .filter_map(|c| match c {
                BootCandidate::Child(child) => Some(child.clone()),
                BootCandidate::SelfTurn(_) => None,
            })
            .collect();
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, "sess_sage", SessionStatus::Running).await;
        wait_for_status(&mut rx, "sess_sage", SessionStatus::Idle).await;
        let history = mgr.session_history("sess_sage").unwrap().1;
        assert!(
            history[0].text.contains("owner @chief") && history[0].text.contains("owner @sage")
        );
        assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
        // A second attempt with the same captured rows cannot insert another notice.
        assert!(mgr
            .comms
            .stage_recovery(Some(&w.room), CHIEF, None, candidates, |_| true, |_| true)
            .is_err());
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
        conn.execute("UPDATE sessions SET status='hibernated',interrupted_turn_seq=NULL WHERE id='sess_fern'",[]).unwrap();
        let mgr = w.boot();
        assert!(mgr.boot_candidates.lock().unwrap().is_empty());
        w.close(mgr);
        conn.execute(
            "UPDATE sessions SET status='interrupted',interrupted_turn_seq=3 WHERE id=?1",
            [CHILD],
        )
        .unwrap();
        let mgr = w.boot();
        assert_eq!(mgr.boot_candidates.lock().unwrap()[0].seq(), 3);
        w.close(mgr);
    }

    fn attach(mgr: &SessionManager, sid: &str) -> Inbox {
        let mut inner = mgr.inner.lock().unwrap();
        let entry = inner.sessions.get_mut(sid).unwrap();
        entry.summary.status = SessionStatus::Idle;
        entry.runtime.attach(None)
    }

    use cant_protocol::daemon::ReplLaunchId;

    impl World {
        fn managed(
            &self,
            mgr: &SessionManager,
            sid: &str,
            launch: &ReplLaunchId,
        ) -> Result<crate::store::checkpoints::ScopeGuard, crate::store::checkpoints::Fault>
        {
            mgr.checkpoint_scope(
                "janet",
                sid,
                self.fixture.dir.path().to_str().unwrap(),
                None,
                &Default::default(),
                &JanetObservation::Managed(launch.clone()),
            )
        }
    }

    // Simulate a completed handshake in the store/queue tests. Every attachment
    // has the same native handle for its SID but a different launch ID.
    fn publish_pi(mgr: &SessionManager, sid: &str) -> (Inbox, ReplLaunchId) {
        mgr.enable_janet_launches();
        let inbox = attach(mgr, sid);
        let id = ReplLaunchId(Uuid::new_v4().to_string());
        let mut inner = mgr.inner.lock().unwrap();
        let entry = inner.sessions.get_mut(sid).unwrap();
        entry.summary.driver = "pi".into();
        entry.set_driver_handle(Some(
            serde_json::to_string(&DriverSessionHandle::Pi {
                session_file: Path::new(&entry.summary.cwd).join(format!("{sid}.jsonl")),
            })
            .unwrap(),
        ));
        entry.runtime.janet_launch = Some(durable::Published::new(
            id.clone(),
            entry.summary.cwd.clone(),
            &inbox.stop,
        ));
        (inbox, id)
    }

    #[test]
    fn janet_launch_overrides_slot_and_inherited_env_without_leaking_in_debug() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("fixture.sock");
        let id = ReplLaunchId(Uuid::new_v4().to_string());
        let mut env = InteractiveSpawnEnv {
            repl_guest: crate::config::GuestId::Janet.into(),
            launch: Some(id.clone()),
            session_id: CHIEF.into(),
            daemon_socket: Some(socket.clone()),
            slot_env: [
                "CANT_SOCKET",
                "CANT_REPL_LAUNCH",
                "CANT_AGY_CWD",
                "CANT_MCP_CWD",
                "CANT_REPL_GUEST",
                "CANT_STRICT",
                "CANT_ROOM_CHANNEL",
                "CANT_WORKER_SESSION_ID",
            ]
            .into_iter()
            .map(|key| (key.into(), "stale".into()))
            .collect(),
            room_channel: None,
            model: None,
            system_prompt: None,
            session_skills: Default::default(),
            pi_session_file: None,
            resume_handle: None,
            strict_native: false,
            isolate_node_env: false,
        };
        assert!(!format!("{env:?}").contains(&id.0));
        let room = Some("ch-demo");
        for (guest, stamped, room, managed_mcp) in [
            (GuestId::Janet.into(), true, None, false),
            (GuestId::Janet.into(), true, room, false),
            (GuestId::PsychoScript.into(), false, room, false),
            (GuestId::PsychoScript.into(), true, room, true),
            (GuestId::Monty.into(), false, room, false),
            (GuestId::Monty.into(), true, room, true),
            (crate::config::SessionGuest::Native, true, room, true),
        ] {
            env.repl_guest = guest;
            env.launch = stamped.then(|| id.clone());
            env.room_channel = room.map(str::to_string);
            let mut cmd = tokio::process::Command::new("fixture");
            cmd.env("CANT_ROOM_CHANNEL", "inherited");
            env.apply_to(&mut cmd);
            env.apply_managed_mcp(&mut cmd, dir.path());
            let read = |key: &str| {
                cmd.as_std()
                    .get_envs()
                    .find(|(k, _)| *k == key)
                    .unwrap()
                    .1
                    .and_then(std::ffi::OsStr::to_str)
            };
            assert_eq!(read("CANT_SOCKET"), socket.to_str());
            assert_eq!(read("CANT_WORKER_SESSION_ID"), Some(CHIEF));
            assert_eq!(read("CANT_ROOM_CHANNEL"), room);
            assert_eq!(
                read("CANT_STRICT"),
                (guest == crate::config::SessionGuest::Native).then_some("0")
            );
            assert_eq!(read("CANT_AGY_CWD"), None);
            assert_eq!(read("CANT_REPL_LAUNCH"), stamped.then_some(id.0.as_str()));
            assert_eq!(
                read("CANT_MCP_CWD"),
                managed_mcp.then(|| dir.path().to_str().unwrap())
            );
            assert_eq!(
                read("CANT_REPL_GUEST"),
                managed_mcp.then_some(guest.as_str())
            );
        }
    }

    #[tokio::test]
    async fn janet_replacement_refuses_queued_attached_and_delayed_first_calls() {
        use crate::repl::{ReplManager, ReplTarget};
        use cant_protocol::daemon::{ReplRequest, WorkspaceKey};
        use std::os::unix::fs::PermissionsExt;

        let w = World::new(false, false);
        let dir = w.dir.as_path();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        let repl = ReplManager::for_janet_admission_test(World::open(&w.cfg, dir));
        let mgr = repl.sessions();
        let key = WorkspaceKey {
            session_id: CHIEF.into(),
            cwd: dir.to_str().unwrap().into(),
            language: mgr.language.id.into(),
            disabled_namespaces: vec![],
            worker_driver: "demo".into(),
            env: Default::default(),
        };
        let history = || ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        };
        let reject = |target, request| {
            repl.run_target(key.clone(), request, target, |_, _| panic!("stale receipt"))
        };
        // The first process never opened a workspace. Neither its SID nor its
        // native handle may stand in for the process that replaced it.
        let (_first, delayed) = publish_pi(mgr, CHIEF);
        let (_second, old) = publish_pi(mgr, CHIEF);
        assert!(reject(ReplTarget::Managed(&delayed), history())
            .await
            .is_err());
        let (reply, ()) = repl
            .run_target(key.clone(), history(), ReplTarget::Managed(&old), |_, _| ())
            .await
            .unwrap();
        let (_writer, current, fresh) = repl
            .assert_queued_janet_revoked(
                &key,
                ReplTarget::Managed(&old),
                &reply.workspace_id,
                async || {
                    mgr.reset_session(CHIEF).unwrap();
                    assert!(w.managed(mgr, CHIEF, &old).is_err());
                    let (writer, current) = publish_pi(mgr, CHIEF);
                    let (fresh, ()) = repl
                        .run_target(
                            key.clone(),
                            history(),
                            ReplTarget::Managed(&current),
                            |_, _| (),
                        )
                        .await
                        .unwrap();
                    (writer, current, fresh)
                },
            )
            .await;
        assert_ne!(fresh.workspace_id, reply.workspace_id);
        for target in [
            ReplTarget::Plain,
            ReplTarget::Managed(&delayed),
            ReplTarget::Managed(&old),
            ReplTarget::Attached(&reply.workspace_id),
        ] {
            for request in [
                ReplRequest::Eval {
                    code: "42".into(),
                    inputs: Default::default(),
                    tool_summary: None,
                },
                history(),
                ReplRequest::Reset,
                ReplRequest::Close,
            ] {
                assert!(reject(target, request).await.is_err());
            }
        }
        let (kept, ()) = repl
            .run_target(key, history(), ReplTarget::Managed(&current), |_, _| ())
            .await
            .unwrap();
        assert!(!reply.is_error && !fresh.is_error && !kept.is_error);
        assert_eq!(kept.workspace_id, fresh.workspace_id);
        assert!(mgr.session_activities(CHIEF, 10).unwrap().is_empty());
        repl.shutdown().await;
    }

    #[tokio::test]
    async fn agy_preflight_requires_the_initialized_writer_not_a_workspace() {
        use crate::{daemon::tests::rpc, repl::ReplManager};
        use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
        use std::os::unix::fs::PermissionsExt;

        let w = World::new(false, false);
        let dir = w.dir.as_path();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        let repl = Arc::new(ReplManager::for_janet_admission_test(World::open(
            &w.cfg, dir,
        )));
        let mgr = repl.sessions();
        let cwd = dir.to_str().unwrap();
        mgr.daemon_socket.set(dir.join("fixture.sock")).unwrap();
        let writer = attach(mgr, CHIEF);
        let launch = ReplLaunchId("fixture".into());
        let request = DaemonRequest::CheckAgyLaunchV1 {
            session_id: CHIEF.into(),
            cwd: cwd.into(),
            launch: launch.clone(),
        };
        assert!(matches!(
            rpc(&repl, &request).await,
            DaemonResponse::Error { .. }
        ));
        {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(CHIEF).unwrap();
            mgr.check_janet_entry(entry, None).unwrap();
            entry.runtime.janet_launch = Some(durable::Published::new(
                launch.clone(),
                entry.summary.cwd.clone(),
                &writer.stop,
            ));
        }
        assert!(matches!(rpc(&repl, &request).await, DaemonResponse::Ok));
        assert!(repl.list_workspaces().await.is_empty());
        assert!(mgr.check_agy_launch(CHILD, cwd, &launch).is_err());
        assert!(mgr
            .check_agy_launch(CHIEF, cwd, &ReplLaunchId("stale".into()))
            .is_err());
        assert!(mgr
            .check_agy_launch(CHIEF, &format!("{cwd}/."), &launch)
            .is_err());
        assert!(mgr.with_pi(CHIEF, &launch, |_| unreachable!()).is_err());
        let scope = w.managed(mgr, CHIEF, &launch).unwrap();
        writer.stop.cancel();
        assert!(scope.is_revoked());
        assert!(mgr.check_agy_launch(CHIEF, cwd, &launch).is_err());
        let (_next, pi) = publish_pi(mgr, CHIEF);
        assert!(mgr.check_agy_launch(CHIEF, cwd, &pi).is_err());
        assert!(w.managed(mgr, CHIEF, &launch).is_err());
        repl.shutdown().await;
    }

    #[tokio::test]
    async fn janet_unsupported_launches_fail_before_binding_or_changing_existing_entries() {
        let w = World::new(false, false);
        let dir = w.fixture.dir.path();
        w.db()
            .execute("UPDATE sessions SET driver='codex' WHERE id=?1", [CHIEF])
            .unwrap();
        w.db()
            .execute(
                "UPDATE sessions SET driver='pi', channel_id=NULL WHERE id=?1",
                [CHILD],
            )
            .unwrap();
        let mut mgr = w.boot();
        let launch = &mut Arc::get_mut(&mut mgr).unwrap().launch;
        launch.pi.program = dir.join("missing").into();
        launch.codex.program = dir.join("missing").into();
        mgr.enable_janet_launches();
        mgr.daemon_socket.set(dir.join("fixture.sock")).unwrap();
        let before = mgr.list_sessions().0;
        let members = || {
            mgr.comms
                .list_channels(Some("cli"), false)
                .into_iter()
                .find(|c| c.id == w.room)
                .unwrap()
                .member_ids
        };
        let original = members();
        for (driver, channel) in [("agy", None), ("codex", Some(w.room.clone())), ("pi", None)] {
            let opts = StartSessionOpts {
                cwd: dir.to_str().unwrap().into(),
                driver: driver.into(),
                channel,
                parent_session_id: Some(CHIEF.into()),
                ..Default::default()
            };
            let err = mgr.start_session(opts).await.unwrap_err();
            assert!(err.contains("Managed Janet"));
        }
        for sid in [CHIEF, CHILD] {
            assert!(mgr
                .wake_session(sid, false)
                .await
                .unwrap_err()
                .contains("Managed Janet"));
            assert!(mgr
                .set_runtime_with_options(sid, None, "demo", true)
                .await
                .is_err());
            assert!(mgr.prompt(sid, "demo".into()).await.is_err());
        }
        assert!(w.pending(&mgr).is_empty());
        assert_eq!(members(), original);
        assert!(!mgr.router_started.load(Ordering::Acquire));
        assert_eq!(mgr.list_sessions().0, before);
        w.close(mgr);
    }

    #[tokio::test]
    async fn pi_room_progress_is_a_message_not_a_turn_or_peer_prompt() {
        let w = World::new(false, false);
        let mut mgr = w.boot();
        let script = r#"read -r init
echo '{"type":"response","id":"init-1","success":true,"data":{"version":"fixture"}}'
read -r prompt
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Amber "}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"@scout"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"text","text":"Amber @scout"}]}}'
echo '{"type":"tool_execution_start","toolName":"repl","toolCallId":"one"}'
echo '{"type":"extension_ui_request","id":"approval","method":"confirm","title":"Continue?"}'
read -r approval
echo '{"type":"tool_execution_end","toolName":"repl","toolCallId":"one","isError":false}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Discard this attempt"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"try again"}}'
echo '{"type":"auto_retry_start","attempt":1}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Cedar"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"Cedar"}]}}'
echo '{"type":"auto_retry_end","success":true,"attempt":1}'
echo '{"type":"agent_settled"}'
read -r prompt
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"text","text":"Dawn cant_lease_demo"},{"type":"toolCall"}]}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"toolCall"}]}}'
echo '{"type":"tool_execution_start","toolName":"repl","toolCallId":"two"}'
read -r abort
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"toolUse","content":[{"type":"text","text":"late"}]}}'
echo '{"type":"agent_settled"}'
exec sleep 30"#;
        Arc::get_mut(&mut mgr).unwrap().launch.pi = pi_rpc::PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec!["-ec".into(), script.into()],
        };
        let mut events = mgr.subscribe_events();
        let sid = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: w.dir.to_str().unwrap().into(),
                handle: Some("maple".into()),
                channel: Some(w.room.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .id;
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        let mut peer = attach(&mgr, CHILD);
        let mut updates = mgr.comms.subscribe_channel_updates();
        post(&mgr, &w.room, "@maple check").unwrap();
        let mut positions = vec![];
        timeout(Duration::from_secs(5), async {
            loop {
                match events.recv().await.unwrap().1 {
                    DaemonEvent::SessionDelta { reply_position, .. } => {
                        positions.push(reply_position.unwrap())
                    }
                    DaemonEvent::SessionPermissionRequested { request } => {
                        // Progress must already be durable; the peer speaks before the final answer.
                        assert_eq!(stored(&mgr, &w.room).messages[1].body, "Amber @scout");
                        mgr.publish(|recipients| {
                            mgr.comms.send_message_with_position(
                                CHILD,
                                &w.dir,
                                &w.room,
                                "Birch".into(),
                                None,
                                recipients,
                            )
                        })
                        .unwrap();
                        mgr.respond_permission(&sid, &request.request_id, Some("allow".into()))
                            .unwrap();
                    }
                    DaemonEvent::SessionUpdated { session }
                        if session.id == sid && session.status == SessionStatus::Idle =>
                    {
                        break
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(positions.len(), 4);
        assert_eq!(positions[0], positions[1]);
        // Retrying the final answer must neither reuse its failed anchor nor replay progress.
        assert_ne!(positions[2], positions[3]);
        assert_eq!((positions[0].after_seq, positions[3].after_seq), (1, 3));
        let messages = stored(&mgr, &w.room).messages;
        assert_eq!(
            messages.iter().map(|m| m.body.as_str()).collect::<Vec<_>>(),
            ["@maple check", "Amber @scout", "Birch", "Cedar"]
        );
        assert_eq!(messages[1].reply_position, Some(positions[0]));
        assert_eq!(messages[3].reply_position, Some(positions[3]));
        let mut live = vec![];
        while let Ok((_, msg)) = updates.try_recv() {
            live.extend(msg);
        }
        assert_eq!(json!(live), json!(messages));
        assert!(peer.cmd_rx.try_recv().is_err() && w.pending(&mgr).is_empty());
        let (_, turns) = mgr.session_history(&sid).unwrap();
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[1].text, "Amber @scout\n\nCedar");
        assert!(turns[1].metrics.is_some());

        // No deltas, then an empty tool call and cancellation: do not lose or replay the fallback.
        post(&mgr, &w.room, "@maple next").unwrap();
        timeout(Duration::from_secs(5), async {
            while !matches!(
                events.recv().await.unwrap().1,
                DaemonEvent::SessionActivity { active: true, .. }
            ) {}
        })
        .await
        .unwrap();
        mgr.cancel_turn(&sid).unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        let messages = stored(&mgr, &w.room).messages;
        assert_eq!(messages.len(), 6);
        assert_eq!(messages[5].body, "Dawn [redacted]");
        assert_eq!(
            mgr.session_history(&sid).unwrap().1[3].text,
            "Dawn [redacted]"
        );
        mgr.stop_session(&sid).unwrap();
        w.close(mgr);
    }

    #[tokio::test]
    async fn managed_pi_abort_renews_before_claiming_more_work() {
        use std::os::unix::fs::PermissionsExt;
        // The original process can still answer RPC after settlement, but its
        // input gate is dead. Record every prompt, even ones sent to that gate.
        let script = r#"read -r init
echo "$CANT_REPL_LAUNCH" >> launches
n=$(wc -l < launches)
printf '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionFile":"%s","sessionId":"conversation","version":"fixture"}}\n' "$4"
read -r commands
if [ "$n" -eq 2 ]; then
    case "$0" in
        fail) exit 1;;
        stop) touch initializing; cat >/dev/null; exit 0;;
    esac
fi
echo '{"id":"commands-2","type":"response","command":"get_commands","success":true,"data":{"commands":[{"name":"cant-janet-v1","description":"Cant managed Janet v1","source":"extension","sourceInfo":{"path":"/workspace/demo/index.ts","source":"local","scope":"temporary","origin":"top-level"}}]}}'
retired=false
while IFS= read -r request; do
    echo "$n" >> recipients
    id=$(printf '%s' "$request" | sed -n 's/.*"id":"prompt-\([0-9]*\)".*/\1/p')
    if $retired; then
        printf '{"id":"prompt-%s","type":"response","command":"prompt","success":true,"data":{"disposition":"handled"}}\n' "$id"
        exit 1
    fi
    printf '{"id":"prompt-%s","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}\n' "$id"
    if [ "$n" -eq 1 ]; then
        echo history > "$4"
        echo '{"type":"tool_execution_start","toolName":"repl","toolCallId":"demo"}'
        retired=true
        if [ "$0" = idle ]; then
            echo '{"type":"message_end","message":{"role":"assistant","stopReason":"aborted","errorMessage":"HTTP 429"}}'
        else
            read -r abort
            case "$abort" in *abort*) ;; *) exit 1;; esac
        fi
    else
        [ "$(cat "$4")" = history ]
        echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"done"}]}}'
    fi
    echo '{"type":"agent_settled"}'
    read -r stats
    echo "$stats" | sed 's/get_session_stats/response/'
done"#;
        for mode in ["queued", "idle", "fail", "stop"] {
            let w = World::new(false, false);
            let dir = &w.dir;
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
            let mut mgr = w.boot();
            Arc::get_mut(&mut mgr).unwrap().launch.pi = pi_rpc::PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec!["-ec".into(), script.into(), mode.into()],
            };
            mgr.store.as_ref().unwrap().enable_janet().unwrap();
            mgr.enable_janet_launches();
            mgr.daemon_socket.set(dir.join("fixture.sock")).unwrap();
            let mut events = mgr.subscribe_events();
            let sid = mgr
                .start_session(StartSessionOpts {
                    driver: "pi".into(),
                    cwd: dir.to_str().unwrap().into(),
                    handle: Some("maple".into()),
                    channel: Some(w.room.clone()),
                    ..Default::default()
                })
                .await
                .unwrap()
                .id;
            wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
            let launches = || fs::read_to_string(dir.join("launches")).unwrap();
            let old = ReplLaunchId(launches().trim().into());
            let revoked = mgr.with_pi(&sid, &old, Clone::clone).unwrap();
            mgr.prompt(&sid, "first task".into()).await.unwrap();
            timeout(Duration::from_secs(5), async {
                while !matches!(
                    events.recv().await.unwrap().1,
                    DaemonEvent::SessionActivity { active: true, .. }
                ) {}
            })
            .await
            .unwrap();
            let send = || post(&mgr, &w.room, "@maple second task").unwrap();
            if mode != "idle" {
                send();
                assert_eq!(w.pending(&mgr).len(), 1);
                mgr.cancel_turn(&sid).unwrap();
            }
            if mode == "stop" {
                timeout(Duration::from_secs(5), async {
                    while !dir.join("initializing").exists() {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                mgr.stop_session(&sid).unwrap();
                mgr.shutdown_all();
                mgr.finish_shutdown().await;
                assert_eq!(
                    mgr.session_history(&sid).unwrap().0.status,
                    SessionStatus::Stopped
                );
                assert_eq!(fs::read_to_string(dir.join("recipients")).unwrap(), "1\n");
                assert_eq!(launches().lines().count(), 2);
                w.close(mgr);
                continue;
            }
            if mode == "fail" {
                let failed = wait_for_status(&mut events, &sid, SessionStatus::Error).await;
                assert_eq!(failed.interrupted_turn_seq, None);
                assert_eq!(w.pending(&mgr).len(), 1);
                assert_eq!(mgr.session_history(&sid).unwrap().1.len(), 1);
                mgr.scan_pending();
                assert!(mgr.live_summary(&sid).is_none());
                mgr.wake_session(&sid, false).await.unwrap();
            }
            let fresh = wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
            assert_eq!(fresh.resume_mode, Some(ResumeMode::Native));
            assert!(revoked.is_cancelled());
            assert!(mgr.with_pi(&sid, &old, |_| ()).is_err());
            let new = ReplLaunchId(launches().lines().last().unwrap().into());
            assert_ne!(old, new);
            if mode == "idle" {
                send();
            }
            wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
            mgr.prompt(&sid, "third task".into()).await.unwrap();
            wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
            mgr.with_pi(&sid, &new, |_| ()).unwrap();
            let count = if mode == "fail" { 3 } else { 2 };
            assert_eq!(launches().lines().count(), count);
            assert_eq!(
                fs::read_to_string(dir.join("recipients")).unwrap(),
                format!("1\n{count}\n{count}\n")
            );
            assert!(w.pending(&mgr).is_empty());
            let (_, turns) = mgr.session_history(&sid).unwrap();
            let users: Vec<_> = turns
                .iter()
                .filter(|t| t.role == "user")
                .map(|t| &t.text)
                .collect();
            assert_eq!(users.len(), 3);
            assert_eq!(users[0], "first task");
            assert!(users[1].contains("second task"));
            assert_eq!(users[2], "third task");
            mgr.stop_session(&sid).unwrap();
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn detached_pi_error_rechecks_room_identity_before_recovery() {
        let w = World::new(false, false);
        let runner = w.dir.join("runner");
        let boot = || {
            let mut mgr = w.boot();
            Arc::get_mut(&mut mgr).unwrap().launch.pi = pi_rpc::PiLaunchConfig {
                program: runner.clone().into(),
                prefix_args: vec![
                    "-ec".into(),
                    r#"read -r init
echo init >> starts
echo '{"type":"response","id":"init-1","success":true,"data":{"version":"fixture"}}'
read -r input || exit 0
echo prompt >> starts
exit 1"#
                        .into(),
                ],
            };
            mgr
        };
        std::os::unix::fs::symlink("/bin/sh", &runner).unwrap();
        let mgr = boot();
        let mut events = mgr.subscribe_events();
        let original = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: w.dir.to_str().unwrap().into(),
                channel: Some("#canopy".into()),
                handle: Some("oak".into()),
                role: AgentRole::Steward,
                ..Default::default()
            })
            .await
            .unwrap();
        let sid = &original.id;
        let room = original.channel_id.as_deref().unwrap();
        wait_for_status(&mut events, sid, SessionStatus::Idle).await;
        mgr.prompt(sid, "original task".into()).await.unwrap();
        wait_for_status(&mut events, sid, SessionStatus::Error).await;
        w.close(mgr);

        let mgr = boot();
        let snapshot = mgr.session_history(sid).unwrap();
        assert_eq!(snapshot.0.status, SessionStatus::Error);
        assert_eq!(snapshot.0.interrupted_turn_seq, None);
        let peers = || {
            mgr.comms
                .list_peers(None, None, true)
                .into_iter()
                .map(|p| (p.id, p.handle))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        // The user selected this session before a replacement claimed its
        // address or role. Even a detached replacement is a durable binding.
        for (handle, role) in [("oak", AgentRole::Peer), ("elm", AgentRole::Steward)] {
            let replacement = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: w.dir.to_str().unwrap().into(),
                    channel: Some(room.into()),
                    handle: Some(handle.into()),
                    role,
                    ..Default::default()
                })
                .await
                .unwrap();
            let before = peers();
            assert!(mgr
                .wake_session(sid, false)
                .await
                .unwrap_err()
                .contains("Another session"));
            assert_eq!(peers(), before);
            mgr.comms.detach_peer(&replacement.id);
            assert!(mgr.wake_session(sid, false).await.is_err());
            mgr.stop_session(&replacement.id).unwrap();
        }
        // Unmanaged derived names also occupy the room; don't disambiguate them.
        mgr.comms
            .join_channel("visitor", Path::new("/workspace/oak"), room)
            .unwrap();
        let before = peers();
        assert_eq!(before["visitor"], "oak");
        assert!(mgr.wake_session(sid, false).await.is_err());
        assert_eq!(peers(), before);
        mgr.comms.remove_peer("visitor");
        let set_handle = |handle| {
            let mut inner = mgr.inner.lock().unwrap();
            inner.sessions.get_mut(sid).unwrap().summary.handle = handle;
        };
        set_handle(None);
        assert!(mgr.wake_session(sid, false).await.is_err());
        set_handle(original.handle);
        mgr.comms.archive_channel(None, room, true).unwrap();
        assert!(mgr.wake_session(sid, false).await.is_err());
        mgr.comms.archive_channel(None, room, false).unwrap();
        fs::remove_file(&runner).unwrap();
        assert!(mgr.wake_session(sid, false).await.is_err());
        assert!(!peers().contains_key(sid));
        assert_eq!(mgr.session_history(sid).unwrap(), snapshot);
        std::os::unix::fs::symlink("/bin/sh", &runner).unwrap();
        let mut events = mgr.subscribe_events();
        mgr.wake_session(sid, false).await.unwrap();
        wait_for_status(&mut events, sid, SessionStatus::Idle).await;
        assert_eq!(peers()[sid], "oak");
        assert_eq!(mgr.session_history(sid).unwrap().1, snapshot.1);
        mgr.stop_session(sid).unwrap();
        mgr.shutdown_all();
        mgr.finish_shutdown().await;
        assert_eq!(
            fs::read_to_string(w.dir.join("starts")).unwrap(),
            "init\nprompt\ninit\n"
        );
        w.close(mgr);
    }

    #[tokio::test]
    async fn janet_pi_process_cannot_use_its_launch_until_initialized_or_after_reset() {
        use std::os::unix::fs::PermissionsExt;
        let w = World::new(false, false);
        let dir = w.fixture.dir.path();
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
        let mut mgr = w.boot();
        Arc::get_mut(&mut mgr).unwrap().launch.codex.program = dir.join("missing").into();
        // Withhold get_commands after get_state has succeeded: the launch
        // must still be unusable even with a confirmed Pi conversation.
        let script = r#"set -eu
read -r init
[ -z "${CANT_ROOM_CHANNEL+x}" ]
[ "$3" = --session ]
printf '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionFile":"%s","sessionId":"conversation","version":"fixture"}}\n' "$4"
read -r commands
case "$commands" in *get_commands*) ;; *) exit 1;; esac
printf '%s\n' "$CANT_WORKER_SESSION_ID" "$CANT_SOCKET" "$CANT_REPL_LAUNCH" > observation.tmp
mv observation.tmp observation
while [ ! -f ready ]; do sleep 0.01; done
rm ready
echo '{"id":"commands-2","type":"response","command":"get_commands","success":true,"data":{"commands":[{"name":"cant-janet-v1","description":"Cant managed Janet v1","source":"extension","sourceInfo":{"path":"/workspace/demo/index.ts","source":"local","scope":"temporary","origin":"top-level"}}]}}'
read -r prompt || exit 0
echo '{"id":"prompt-3","type":"response","command":"prompt","success":true,"data":{"disposition":"handled"}}'
cat >/dev/null"#;
        Arc::get_mut(&mut mgr).unwrap().launch.pi = pi_rpc::PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec!["-c".into(), script.into(), "fixture".into()],
        };
        mgr.store.as_ref().unwrap().enable_janet().unwrap();
        mgr.enable_janet_launches();
        let opts = StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.to_str().unwrap().into(),
            ..Default::default()
        };
        assert!(mgr.start_session(opts.clone()).await.is_err());
        let socket = dir.join("fixture.sock");
        mgr.daemon_socket.set(socket.clone()).unwrap();
        let mut events = mgr.subscribe_events();
        let sid = mgr.start_session(opts.clone()).await.unwrap().id;
        let handshake = async |sid: &str| {
            let path = dir.join("observation");
            timeout(Duration::from_secs(5), async {
                while !path.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let message = fs::read_to_string(&path).unwrap();
            fs::remove_file(path).unwrap();
            let mut fields = message.lines();
            assert_eq!(fields.next(), Some(sid));
            assert_eq!(fields.next(), socket.to_str());
            let launch = ReplLaunchId(fields.next().unwrap().into());
            assert_eq!(Uuid::parse_str(&launch.0).unwrap().get_version_num(), 4);
            assert!(w.managed(&mgr, sid, &launch).is_err());
            fs::write(dir.join("ready"), "").unwrap();
            launch
        };
        let first = handshake(&sid).await;
        let summary = wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        assert!(!serde_json::to_string(&summary).unwrap().contains(&first.0));
        let old = w.managed(&mgr, &sid, &first).unwrap();
        assert!(old.is_managed() && old.partition().channel().is_none());
        for driver in ["unknown", "codex"] {
            assert!(mgr
                .set_runtime_with_options(&sid, Some(driver), "demo", true)
                .await
                .is_err());
            assert!(!old.is_revoked());
        }
        let handle = || {
            mgr.inner.lock().unwrap().sessions[&sid]
                .driver_handle_json
                .clone()
                .unwrap()
        };
        let original = handle();
        mgr.reset_session(&sid).unwrap();
        assert!(old.is_revoked());
        assert!(w.managed(&mgr, &sid, &first).is_err());
        mgr.wake_session(&sid, false).await.unwrap();
        let second = handshake(&sid).await;
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        assert_ne!(first, second);
        assert_eq!(handle(), original);
        assert!(w.managed(&mgr, &sid, &first).is_err());
        let active = w.managed(&mgr, &sid, &second).unwrap();
        mgr.stop_session(&sid).unwrap();
        assert!(active.is_revoked());

        // An input gate that handled the prompt must not leave an idle,
        // reusable runtime behind or manufacture an empty successful turn.
        let refused = mgr.start_session(opts).await.unwrap().id;
        let launch = handshake(&refused).await;
        wait_for_status(&mut events, &refused, SessionStatus::Idle).await;
        let active = w.managed(&mgr, &refused, &launch).unwrap();
        mgr.prompt(&refused, "ordinary input".into()).await.unwrap();
        let failed = wait_for_status(&mut events, &refused, SessionStatus::Error).await;
        assert!(failed
            .last_error
            .unwrap()
            .contains("prompt did not start (handled"));
        assert_eq!(failed.interrupted_turn_seq, None);
        assert!(active.is_revoked());
        assert!(w.managed(&mgr, &refused, &launch).is_err());
        w.close(mgr);
    }

    #[tokio::test]
    async fn managed_repl_receipt_cannot_cross_reset_inside_admission() {
        use crate::repl::{ReplManager, ReplTarget};
        use cant_protocol::daemon::{ReplRequest, WorkspaceKey};
        use std::os::unix::fs::PermissionsExt;

        for keep in [None, Some("room/outline")] {
            let w = World::new(false, false);
            let dir = w.dir.as_path();
            fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
            let repl = ReplManager::for_janet_admission_test(World::open(&w.cfg, dir));
            let mgr = repl.sessions();
            let viewer = previews::local_kea_id();
            let cwd = dir.to_str().unwrap();
            let key = WorkspaceKey {
                session_id: CHIEF.into(),
                cwd: cwd.into(),
                language: mgr.language.id.into(),
                disabled_namespaces: vec![],
                worker_driver: "demo".into(),
                env: Default::default(),
            };
            mgr.preludes.register_test_kind("demo.card/v1");
            w.publish_outline(mgr);
            let (_old, launch) = publish_pi(mgr, CHIEF);
            let request = ReplRequest::Eval {
                code: "42".into(),
                inputs: Default::default(),
                tool_summary: None,
            };
            // Run reset after the last workspace check, before the daemon takes
            // a receipt. The retained SID alone now identifies a new generation.
            let (reply, (mut events, stale)) = repl
                .run_target(
                    key,
                    request,
                    ReplTarget::Managed(&launch),
                    |admission, _| {
                        mgr.reset_channel(&viewer, &w.room, keep).unwrap();
                        let events = mgr.subscribe_events();
                        (events, begin_admitted_eval(mgr, admission, "stale"))
                    },
                )
                .await
                .unwrap();
            assert!(reply.is_error && reply.submission_id.is_none());
            assert!(stale.is_none() && events.is_empty());
            assert_eq!(
                mgr.session_history(CHIEF).unwrap().0.status,
                SessionStatus::Hibernated
            );
            let rows = || mgr.session_activities(CHIEF, 10).unwrap();
            let views = || mgr.session_previews(&viewer, &w.room).unwrap();
            assert!(rows().is_empty() && views().is_empty());

            // Only live runtimes can publish a preview. Simulate reattachment
            // without launching a driver, then admit the new generation.
            assert!(w.managed(mgr, CHIEF, &launch).is_err());
            let (_inbox, next) = publish_pi(mgr, CHIEF);
            assert!(w.managed(mgr, CHIEF, &launch).is_err());
            let fresh = w.managed(mgr, CHIEF, &next).unwrap();
            let receipt = begin_admitted_eval(mgr, ReplAdmission::Janet(&fresh), "fresh").unwrap();
            assert!(matches!(
                events.try_recv().unwrap().1,
                DaemonEvent::SessionActivity { active: true, .. }
            ));
            let reply = ReplToolResponse {
                raw_value: Some(json!({"kind":"janet","view":{"kind":"demo.card/v1"}})),
                ..repl_reply("view".into())
            };
            assert!(mgr.complete_managed_repl(receipt, true, &reply, reply.text.clone(), None));
            assert_eq!(views().len(), 1);
            assert_eq!(rows()[0].call_id.as_deref(), Some("fresh"));

            // REPL reset/close retires only the workspace. Its own activity
            // must still finish under the current launch.
            let reset = mgr
                .begin_managed_repl(
                    ReplAdmission::Janet(&fresh),
                    "reset".into(),
                    "repl reset".into(),
                    "reset".into(),
                    None,
                    None,
                )
                .unwrap();
            repl.store().forget(&fresh).await.unwrap();
            assert!(fresh.is_revoked());
            let cleared = repl_reply("reset".into());
            assert!(mgr.complete_managed_repl(reset, false, &cleared, cleared.text.clone(), None));
            assert_eq!(rows().len(), 2);

            // Pi renewal retires the launch before the live writer detaches.
            let fresh = w.managed(mgr, CHIEF, &next).unwrap();
            let late = begin_admitted_eval(mgr, ReplAdmission::Janet(&fresh), "late").unwrap();
            let events = mgr.subscribe_events();
            {
                let mut inner = mgr.inner.lock().unwrap();
                let runtime = &mut inner.sessions.get_mut(CHIEF).unwrap().runtime;
                runtime.janet_launch = None;
                assert!(runtime.active());
            }
            assert!(!mgr.complete_managed_repl(late, true, &reply, reply.text.clone(), None));
            assert!(events.is_empty());
            assert_eq!(rows().len(), 2);
            assert_eq!(views()[0].revision, 1);
            repl.shutdown().await;
        }
    }

    #[tokio::test]
    async fn managed_repl_preview_and_activity_share_the_runtime_fence() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let viewer = previews::local_kea_id();
        mgr.preludes.register_test_kind("demo.card/v1");
        let reply = ReplToolResponse {
            raw_value: Some(json!({"kind":"janet","view":{"kind":"demo.card/v1"}})),
            ..repl_reply("view".into())
        };
        let begin = || begin_eval(&mgr, CHIEF, "repl-demo").unwrap();
        let done =
            |receipt| mgr.complete_managed_repl(receipt, true, &reply, reply.text.clone(), None);
        let views = || mgr.session_previews(&viewer, &w.room).unwrap();
        let rows = || mgr.session_activities(CHIEF, 10).unwrap();
        let _first = attach(&mgr, CHIEF);
        let old = begin();
        mgr.reset_session(CHIEF).unwrap();
        let _next = attach(&mgr, CHIEF);
        let new = begin();
        let mut events = mgr.subscribe_events();
        assert!(!done(old));
        assert!(events.is_empty() && views().is_empty() && rows().is_empty());
        assert!(done(new));
        assert!(matches!(
            events.try_recv().unwrap().1,
            DaemonEvent::SessionActivity {
                active: false,
                display: None,
                ..
            }
        ));
        assert_eq!(views()[0].revision, 1);
        assert_eq!(rows().len(), 1);

        // The inverse ordering queues the completion before the durable reset.
        let stale = begin();
        assert!(done(begin()));
        mgr.reset_channel(&viewer, &w.room, None).unwrap();
        assert!(!done(stale));
        assert!(views().is_empty() && rows().is_empty());
        let _third = attach(&mgr, CHIEF);
        let detached = begin();
        // A supervisor exit detaches without incrementing the generation.
        mgr.finish_runtime(CHIEF, detached.generation, RuntimeEnd::Stopped);
        assert!(!done(detached));
        let _fourth = attach(&mgr, CHIEF);
        let stopped = begin();
        mgr.stop_session(CHIEF).unwrap();
        let events = mgr.subscribe_events();
        assert!(!done(stopped));
        assert!(events.is_empty() && views().is_empty() && rows().is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn managed_repl_restored_stopped_and_reused_ids_do_not_alias() {
        let language = crate::language::TEST_MONTY;
        let w = World::with_language(false, false, language);
        let mgr = w.boot_with_language(language);
        mgr.stop_session(CHIEF).unwrap();
        w.close(mgr);
        let mgr = w.boot_with_language(language);
        let stale = begin_eval(&mgr, CHIEF, "repl-demo").unwrap();
        let row = mgr.inner.lock().unwrap().sessions[CHIEF].to_store_row(None);
        assert_eq!(row.summary.status, SessionStatus::Stopped);
        mgr.remove_session(CHIEF).unwrap();
        assert!(begin_eval(&mgr, CHIEF, "repl-demo").is_none());
        mgr.store
            .as_ref()
            .unwrap()
            .commit(StoreOp::UpsertSession(Box::new(row)))
            .unwrap();
        w.close(mgr);

        // Same sid, generation, call ID and status. Only the incarnation changed.
        let mgr = w.boot_with_language(language);
        let mut events = mgr.subscribe_events();
        let new = begin_eval(&mgr, CHIEF, "repl-demo").unwrap();
        assert_eq!(new.generation, stale.generation);
        assert!(matches!(
            events.try_recv().unwrap().1,
            DaemonEvent::SessionActivity {
                active: true,
                display: None,
                ..
            }
        ));
        let done = |receipt, text: &str, output: &str| {
            let display = Display::decode(
                text,
                &json!({
                    "format": "display/v1", "start": 0, "end": text.len(),
                    "nodes": [{"kind": "text", "span": [0, text.len()]}]
                }),
            )
            .unwrap();
            mgr.complete_managed_repl(
                receipt,
                true,
                &repl_reply(text.into()),
                output.into(),
                Some(display),
            )
        };
        assert!(!done(stale, "old", "old"));
        assert!(events.is_empty() && mgr.session_activities(CHIEF, 10).unwrap().is_empty());
        assert!(done(new, "π", "π"));
        let DaemonEvent::SessionActivity {
            active: false,
            display: Some(live),
            ..
        } = events.try_recv().unwrap().1
        else {
            panic!()
        };
        assert!(events.is_empty());
        for (text, output) in [("cant_handle_demo", "cant_handle_demo"), ("ab", "xy")] {
            assert!(done(
                begin_eval(&mgr, CHIEF, "repl-demo").unwrap(),
                text,
                output
            ));
            for expected in [true, false] {
                assert!(matches!(events.try_recv().unwrap().1,
                    DaemonEvent::SessionActivity { active, display: None, .. } if active == expected
                ));
            }
        }
        let rows = mgr.session_activities(CHIEF, 10).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].display.as_ref(), Some(&live));
        assert_eq!(rows[0].output.as_deref(), Some("π"));
        assert_eq!(rows[1].output.as_deref(), Some("[redacted]"));
        assert!(rows[1..].iter().all(|row| row.display.is_none()));
        w.close(mgr);
    }

    fn begin_child(mgr: &SessionManager, room: &str) -> TurnStamp {
        let seq = mgr
            .begin_prompt(CHILD, 1, "task", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        TurnStamp {
            before: mgr.snapshot_child_room_rev(CHILD, room),
            ..stamp(1, seq)
        }
    }

    fn queued_key(mgr: &Arc<SessionManager>, inbox: &mut Inbox) -> NoticeKey {
        mgr.scan_pending();
        let SessionCommand::Coordinate(key) = inbox.cmd_rx.try_recv().unwrap().command else {
            panic!("expected pending notice")
        };
        key
    }

    async fn settle(
        mgr: &SessionManager,
        cwd: &Path,
        sid: &str,
        code: i32,
    ) -> cant_protocol::daemon::CompletionNotice {
        settle_with(mgr, cwd, sid, code, crate::jobs::NotifyMode::Active).await
    }

    async fn settle_with(
        mgr: &SessionManager,
        cwd: &Path,
        sid: &str,
        code: i32,
        mode: crate::jobs::NotifyMode,
    ) -> cant_protocol::daemon::CompletionNotice {
        let mut events = mgr.jobs.subscribe_events();
        let (start, _) = crate::jobs::background::start_script_job(
            mgr,
            &mgr.jobs,
            sid.into(),
            cwd.into(),
            "/bin/sh".into(),
            vec!["-c".into(), format!("echo check-{code}; exit {code}")],
            Default::default(),
            mode,
        )
        .await
        .unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                if let (_, DaemonEvent::JobCompleted { notice }) = events.recv().await.unwrap() {
                    assert_eq!(notice.job_id, start.id);
                    assert_eq!(notice.exit_code, Some(code));
                    assert!(notice.finished_at_ms.is_some());
                    return notice;
                }
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn busy_eval_delivers_mixed_completions_once_without_an_idle_turn() {
        let w = World::new(false, false);
        let cwd = w.fixture.dir.path();
        for args in [
            vec!["init", "-q"],
            vec![
                "-c",
                "user.name=Demo",
                "-c",
                "user.email=demo@example.com",
                "commit",
                "--allow-empty",
                "-qm",
                "demo",
            ],
        ] {
            assert!(tokio::process::Command::new("git")
                .args(args)
                .current_dir(cwd)
                .status()
                .await
                .unwrap()
                .success());
        }
        let repl = crate::repl::ReplManager::with_store(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(crate::adapter::AdapterHub::new()),
            Arc::new(JobManager::new(Default::default())),
            Arc::new(StateStore::open(&w.cfg).unwrap().0),
        );
        let mgr = repl.sessions();
        let mut inbox = attach(mgr, CHIEF);
        let seq = mgr
            .begin_prompt(CHIEF, 1, "busy", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        let mut jobs = Vec::new();
        for code in [1, 0, 7] {
            jobs.push(settle(mgr, cwd, CHIEF, code).await);
            mgr.scan_pending();
            assert!(w.pending(mgr).is_empty());
        }
        let mut events = mgr.jobs.subscribe_events();
        crate::jobs::background::start_script_job(
            mgr,
            &mgr.jobs,
            CHIEF.into(),
            cwd.into(),
            "git".into(),
            [
                "-c",
                "user.name=Demo",
                "-c",
                "user.email=demo@example.com",
                "commit",
                "--allow-empty",
                "-qm",
                "advance",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            Default::default(),
            crate::jobs::NotifyMode::Active,
        )
        .await
        .unwrap();
        let changed = timeout(Duration::from_secs(5), async {
            loop {
                if let (_, DaemonEvent::JobCompleted { notice }) = events.recv().await.unwrap() {
                    break notice;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(changed.exit_code, Some(0));
        assert_eq!(
            changed.revision, jobs[0].revision,
            "capture before the job moves HEAD"
        );
        let mut passive = jobs[0].clone();
        passive.job_id = "passive-check".into();
        passive.notify = "passive".into();
        mgr.jobs.push_notice(CHIEF.into(), passive);
        let text = repl.eval_for_test(CHIEF, cwd).await;
        assert_eq!(text.matches("[background-jobs]").count(), 1);
        assert!(text.contains("passive-check"));
        for notice in jobs {
            let code = notice.exit_code.unwrap();
            let line = text
                .lines()
                .find(|line| line.contains(&notice.job_id))
                .unwrap();
            for part in [
                format!("exit={code}"),
                format!("check-{code}"),
                format!("rev {}", notice.revision.unwrap()),
                format!("jobs/tail · id={}", notice.job_id),
                notice.status,
            ] {
                assert!(line.contains(&part), "{line} lacks {part}");
            }
        }
        mgr.finalize_turn(CHIEF, stamp(1, seq), completed(""), |_, _| vec![])
            .unwrap();
        mgr.scan_pending();
        assert!(inbox.cmd_rx.try_recv().is_err());
        assert!(mgr.jobs.drain_notices(CHIEF, true).is_empty());
        assert!(w.pending(mgr).is_empty());
        w.close(mgr.clone());
    }

    #[tokio::test]
    async fn busy_last_eval_race_and_idle_completion_each_claim_one_quiet_batch() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHILD);
        let _parent = attach(&mgr, CHIEF);
        for busy in [true, false] {
            let turn = busy.then(|| begin_child(&mgr, &w.room));
            let mut ids = vec![];
            for code in [0, 2, 0] {
                ids.push(settle(&mgr, w.fixture.dir.path(), CHILD, code).await.job_id);
                mgr.scan_pending();
                assert_eq!(w.pending(&mgr).len(), usize::from(!busy));
            }
            if let Some(mut turn) = turn {
                turn.before = None; // isolate the wake's handoff from the original task
                mgr.finalize_turn(CHILD, turn, completed(""), |_, _| vec![])
                    .unwrap();
            }
            assert_eq!(w.pending(&mgr).len(), 1);
            let key = queued_key(&mgr, &mut inbox);
            let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
            assert!(matches!(claim.kind, NoticeKind::Jobs));
            assert_eq!(claim.prompt.matches("[background-jobs]").count(), 1);
            assert!(ids.iter().all(|id| claim.prompt.contains(id)));
            let wake = TurnStamp {
                origin: claim.kind,
                before: Some(0),
                ..stamp(1, claim.seq)
            };
            mgr.finalize_turn(CHILD, wake, completed(""), |_, _| vec![])
                .unwrap();
            mgr.scan_pending();
            assert!(inbox.cmd_rx.try_recv().is_err());
            assert!(w.pending(&mgr).is_empty());
        }
        w.close(mgr);
    }

    fn assert_internal_job_guidance(prompt: &str) {
        assert!(prompt.contains("watched status"));
        assert!(!prompt.contains("channels/send") && !prompt.contains("channels.send"));
        assert!(!prompt.contains('@'));
    }

    #[tokio::test]
    async fn staggered_job_replies_stay_local_but_errors_and_ordinary_finals_reach_parent() {
        for busy in [false, true] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let mut child = attach(&mgr, CHILD);
            let mut parent = attach(&mgr, CHIEF);
            let task = begin_child(&mgr, &w.room);
            w.watch(&mgr, true);
            w.hit(&mgr);
            mgr.finalize_turn(CHILD, task, completed("finished"), |_, _| vec![])
                .unwrap();
            let key = queued_key(&mgr, &mut parent);
            let watch = mgr.begin_coordination(&key, 1).unwrap().unwrap();
            let finish_parent = || {
                mgr.finalize_turn(CHIEF, stamp(1, watch.seq), completed(""), |_, _| vec![])
                    .unwrap()
            };
            if !busy {
                finish_parent();
            }
            let reply = "Earlier check already fixed";
            let mut job = settle(&mgr, w.fixture.dir.path(), CHILD, 1).await;
            for code in [0, 2, 0] {
                let key = queued_key(&mgr, &mut child);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(claim.prompt.contains(&job.job_id));
                assert_internal_job_guidance(&claim.prompt);
                let turn = TurnStamp {
                    origin: claim.kind,
                    before: mgr.snapshot_child_room_rev(CHILD, &w.room),
                    ..stamp(1, claim.seq)
                };
                job = settle(&mgr, w.fixture.dir.path(), CHILD, code).await;
                mgr.finalize_turn(CHILD, turn, completed(reply), |_, _| vec![])
                    .unwrap();
                mgr.scan_pending();
                assert!(parent.cmd_rx.try_recv().is_err());
                assert!(w
                    .pending(&mgr)
                    .iter()
                    .all(|(key, _)| key.recipient == CHILD));
            }
            assert_eq!(
                mgr.session_history(CHILD)
                    .unwrap()
                    .1
                    .iter()
                    .filter(|turn| turn.text == reply)
                    .count(),
                3
            );
            if busy {
                finish_parent();
            }
            let key = queued_key(&mgr, &mut child);
            let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
            assert!(claim.prompt.contains(&job.job_id));
            let turn = TurnStamp {
                origin: claim.kind,
                before: Some(1),
                ..stamp(1, claim.seq)
            };
            let mut end = completed("");
            if let TurnEnd::Complete { error, .. } = &mut end {
                *error = Some("driver failed".into());
            }
            mgr.finalize_turn(CHILD, turn, end, |_, _| vec![]).unwrap();
            let ordinary = begin_child(&mgr, &w.room);
            mgr.finalize_turn(CHILD, ordinary, completed(reply), |_, _| vec![])
                .unwrap();
            let key = queued_key(&mgr, &mut parent);
            let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
            assert!(claim.prompt.contains("(error)]: driver failed"));
            assert_eq!(claim.prompt.matches(reply).count(), 1);
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn gated_active_job_wakes_rotated_peer_once_without_waking_parent() {
        check_rotated_job(false).await;
    }

    #[tokio::test]
    async fn active_job_rebinds_during_rotation_shutdown_without_stale_publication() {
        check_rotated_job(true).await;
    }

    async fn check_rotated_job(during_shutdown: bool) {
        let w = World::new(false, false);
        if during_shutdown {
            // Only EOF on the old driver's stdin may release the job. Hold teardown
            // until its replacement has claimed and answered the completion.
            let gate = "touch release\nwhile [ ! -f retire ]; do sleep 0.01; done";
            fs::write(&w.fixture.script, format!("{HANDSHAKE}{REPLY}\n{gate}\n")).unwrap();
        }
        let mgr = w.boot();
        let mut events = mgr.subscribe_events();
        mgr.wake_session(CHILD, false).await.unwrap();
        wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
        let (job, _) = crate::jobs::background::start_script_job(
            &mgr,
            &mgr.jobs,
            CHILD.into(),
            w.fixture.dir.path().into(),
            "/bin/sh".into(),
            vec![
                "-c".into(),
                "while [ ! -f release ]; do sleep 0.01; done; echo ready".into(),
            ],
            Default::default(),
            crate::jobs::NotifyMode::Active,
        )
        .await
        .unwrap();
        let checkpoint = mgr
            .materialize_auto_checkpoint(CHILD, Some(&w.room))
            .unwrap();
        let old = mgr.inner.lock().unwrap().sessions[CHILD]
            .runtime
            .commands()
            .unwrap();
        assert!(mgr.schedule_rotation(CHILD, checkpoint.id.clone()).unwrap());
        if !during_shutdown {
            wait_for_status(&mut events, CHILD, SessionStatus::Hibernated).await;
            fs::write(w.fixture.dir.path().join("release"), "").unwrap();
        }
        let mut updates = events.resubscribe();
        wait_for_status(&mut events, CHILD, SessionStatus::Running).await;
        wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
        if during_shutdown {
            assert!(!old.is_closed());
            fs::write(w.fixture.dir.path().join("retire"), "").unwrap();
            timeout(Duration::from_secs(5), old.closed()).await.unwrap();
            while let Ok((id, event)) = updates.try_recv() {
                if let DaemonEvent::SessionUpdated { session } = event {
                    assert_eq!(id, CHILD);
                    assert_ne!(session.status, SessionStatus::Hibernated);
                }
            }
        }
        let (current, generation) = mgr.live_summary(CHILD).unwrap();
        assert_eq!(generation, 2);
        assert_eq!(current.active_checkpoint_id, Some(checkpoint.id));
        mgr.scan_pending();
        let turns = mgr.session_history(CHILD).unwrap().1;
        assert_eq!(turns.len(), 2);
        assert!(turns[0].text.contains(&job.id));
        assert_internal_job_guidance(&turns[0].text);
        assert_eq!(turns[1].text, "ack");
        assert_eq!(
            mgr.session_history(CHIEF).unwrap().0.status,
            SessionStatus::Hibernated
        );
        assert!(!mgr.jobs.has_active_notice(CHILD) && w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn reset_revokes_preexisting_and_late_job_notices_without_rebinding() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _child = attach(&mgr, CHILD);
        let cwd = w.fixture.dir.path();
        settle(&mgr, cwd, CHILD, 0).await;
        mgr.scan_pending();
        assert_eq!(w.pending(&mgr).len(), 1);
        let mut events = mgr.jobs.subscribe_events();
        let (job, _) = crate::jobs::background::start_script_job(
            &mgr,
            &mgr.jobs,
            CHILD.into(),
            cwd.into(),
            "/bin/sh".into(),
            vec![
                "-c".into(),
                "while [ ! -f release ]; do sleep 0.01; done; exit 1".into(),
            ],
            Default::default(),
            crate::jobs::NotifyMode::Active,
        )
        .await
        .unwrap();
        mgr.reset_session(CHILD).unwrap();
        fs::write(cwd.join("release"), "").unwrap();
        timeout(Duration::from_secs(5), async {
            loop {
                if matches!(events.recv().await.unwrap().1, DaemonEvent::JobUpdated {job} if job.status == "failed") { break; }
            }
        }).await.unwrap();
        // Taking the job lock synchronizes with notice publication. This is a non-consuming preview.
        assert_eq!(
            mgr.jobs
                .tail_job(&job.id, 256, None)
                .unwrap()
                .summary
                .status,
            "failed"
        );
        mgr.scan_pending();
        assert!(mgr.jobs.drain_notices(CHILD, true).is_empty());
        assert!(w.pending(&mgr).is_empty());
        assert_eq!(
            mgr.session_history(CHILD).unwrap().0.status,
            SessionStatus::Hibernated
        );
        w.close(mgr);
    }

    #[tokio::test]
    async fn paused_managed_job_pressure_keeps_bounded_failures_latest_and_removal_fence() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut parent = attach(&mgr, CHIEF);
        let seq = mgr
            .begin_prompt(CHIEF, 1, "work", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        mgr.finalize_turn(
            CHIEF,
            stamp(1, seq),
            completed("⚠ Individual quota reached."),
            |_, _| vec![],
        )
        .unwrap();
        let mut notice = settle(&mgr, w.fixture.dir.path(), CHIEF, 1).await;
        let first = notice.job_id.clone();
        notice.summary = "界".repeat(4096);
        notice.name = notice.summary.clone();
        for mode in ["active", "passive"] {
            notice.notify = mode.into();
            for i in 0..80 {
                notice.job_id = format!("{mode}-{i}");
                notice.log_hint = Some(crate::jobs::log_hint(&notice.job_id));
                notice.status = if mode == "passive" && i < 20 {
                    "failed"
                } else {
                    "succeeded"
                }
                .into();
                mgr.jobs.push_notice(CHIEF.into(), notice.clone());
            }
        }
        mgr.scan_pending();
        assert!(parent.cmd_rx.try_recv().is_err() && w.pending(&mgr).is_empty());
        mgr.wake_session(CHIEF, false).await.unwrap();
        let key = queued_key(&mgr, &mut parent);
        let prompt = mgr.begin_coordination(&key, 1).unwrap().unwrap().prompt;
        assert!(prompt.contains(&first) && prompt.contains("active-79"));
        assert!(
            prompt.contains("65 earlier active results omitted (0 failed)")
                && prompt.contains("jobs/list")
        );
        assert!(prompt.len() < 12 * 1024 && !prompt.contains("passive-"));
        let passive = mgr.jobs.drain_notices(CHIEF, true);
        assert_eq!(passive.len(), 16);
        assert!(passive[0]
            .summary
            .contains("64 earlier passive results omitted (5 failed)"));
        assert!(passive
            .iter()
            .all(|n| n.name.len() <= 128 && n.summary.len() <= 640));
        assert_eq!(passive.last().unwrap().job_id, "passive-79");
        notice.notify = "active".into();
        mgr.jobs.push_notice(CHILD.into(), notice);
        mgr.stop_session(CHILD).unwrap();
        mgr.scan_pending();
        assert_eq!(
            mgr.session_history(CHILD).unwrap().0.status,
            SessionStatus::Stopped
        );
        mgr.remove_session(CHILD).unwrap();
        assert!(mgr.jobs.drain_notices(CHILD, true).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn job_marker_distinguishes_reboot_loss_from_consumption() {
        for read in ["none", "inline", "tail"] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let _inbox = attach(&mgr, CHIEF);
            let n = settle(&mgr, w.fixture.dir.path(), CHIEF, 2).await;
            mgr.scan_pending();
            assert_eq!(w.pending(&mgr).len(), 1);
            match read {
                "inline" => {
                    assert_eq!(mgr.jobs.drain_notices(CHIEF, true).len(), 1);
                }
                "tail" => {
                    mgr.jobs.read_tail(&n.job_id, 256, Some(CHIEF)).unwrap();
                }
                _ => {}
            }
            w.close(mgr);
            let mgr = w.boot();
            mgr.scan_pending();
            assert_eq!(
                mgr.session_history(CHIEF).unwrap().0.status,
                SessionStatus::Hibernated
            );
            let mut inbox = attach(&mgr, CHIEF);
            if read == "none" {
                let key = queued_key(&mgr, &mut inbox);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(claim.prompt.contains("lost when the daemon restarted"));
                assert!(claim.kind == NoticeKind::LostJobs);
                assert_internal_job_guidance(&claim.prompt);
            }
            mgr.scan_pending();
            assert!(w.pending(&mgr).is_empty());
            assert!(inbox.cmd_rx.try_recv().is_err());
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn live_arrival_after_loss_claims_both_once_and_keeps_reply_local() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _child = attach(&mgr, CHILD);
        settle(&mgr, w.fixture.dir.path(), CHILD, 1).await;
        mgr.scan_pending();
        assert_eq!(w.pending(&mgr).len(), 1);
        w.close(mgr);
        let mgr = w.boot_with_language(crate::language::TEST_JANET);
        let mut events = mgr.subscribe_events();
        mgr.scan_pending();
        assert_eq!(
            mgr.session_history(CHILD).unwrap().0.status,
            SessionStatus::Hibernated
        );
        let fresh = settle(&mgr, w.fixture.dir.path(), CHILD, 0).await;
        mgr.start_channel_router();
        wait_for_status(&mut events, CHILD, SessionStatus::Running).await;
        wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
        let turns = mgr.session_history(CHILD).unwrap().1;
        assert_eq!(turns.len(), 2);
        assert!(
            turns[0].text.contains(&fresh.job_id)
                && turns[0].text.contains("lost when the daemon restarted")
        );
        assert_internal_job_guidance(&turns[0].text);
        assert_eq!(turns[1].text, "ack");
        assert!(w.pending(&mgr).is_empty() && !mgr.jobs.has_active_notice(CHILD));
        assert_eq!(
            mgr.session_history(CHIEF).unwrap().0.status,
            SessionStatus::Hibernated
        );
        w.close(mgr);
    }

    #[test]
    fn codex_thread_alias_only_resolves_session_id_job_owners() {
        let w = World::new(false, false);
        let mgr = w.boot();
        for (sid, guest, owner) in [
            (CHIEF, GuestId::Janet, Some(CHIEF)),
            (CHILD, GuestId::Monty, Some(CHILD)),
            ("sess_fern", GuestId::PsychoScript, None),
            ("sess_fern", GuestId::Lua, None),
        ] {
            let _writer = attach(&mgr, sid);
            let alias = format!("codex-{sid}");
            {
                let mut inner = mgr.inner.lock().unwrap();
                let entry = inner.sessions.get_mut(sid).unwrap();
                entry.summary.driver = "codex".into();
                entry.repl_guest = Some(guest.into());
                entry.set_driver_handle(Some(
                    serde_json::to_string(&DriverSessionHandle::Codex {
                        thread_id: sid.into(),
                    })
                    .unwrap(),
                ));
            }
            assert_eq!(mgr.resolve_live_codex_session(&alias).as_deref(), owner);
            assert_eq!(mgr.job_owner(&alias), owner.unwrap_or(&alias));
            assert_eq!(mgr.job_owner(sid), sid);
        }
        w.close(mgr);
    }

    #[tokio::test]
    async fn codex_job_keeps_its_managed_owner_across_a_switch_and_queue_pressure() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        {
            let mut inner = mgr.inner.lock().unwrap();
            let e = inner.sessions.get_mut(CHIEF).unwrap();
            e.summary.driver = "codex".into();
            e.driver_handle_json = Some(
                serde_json::to_string(&DriverSessionHandle::Codex {
                    thread_id: "demo".into(),
                })
                .unwrap(),
            );
        }
        let mut events = mgr.jobs.subscribe_events();
        let (job, _) = crate::jobs::background::start_script_job(
            &mgr,
            &mgr.jobs,
            "codex-demo".into(),
            w.fixture.dir.path().into(),
            "/bin/sh".into(),
            vec![
                "-c".into(),
                "while [ ! -f release ]; do sleep 0.01; done; echo switched".into(),
            ],
            Default::default(),
            crate::jobs::NotifyMode::Active,
        )
        .await
        .unwrap();
        assert_eq!(job.session_id, CHIEF);
        mgr.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(CHIEF)
            .unwrap()
            .change_model(Some(InteractiveDriver::Pi), "fixture".into());
        fs::write(w.fixture.dir.path().join("release"), "ok").unwrap();
        let notice = timeout(Duration::from_secs(5), async {
            loop {
                if let (_, DaemonEvent::JobCompleted { notice }) = events.recv().await.unwrap() {
                    break notice;
                }
            }
        })
        .await
        .unwrap();
        for i in 0..260 {
            let mut other = notice.clone();
            other.job_id = format!("external-{i}");
            mgr.jobs.push_notice("external".into(), other);
        }
        let key = queued_key(&mgr, &mut inbox);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.contains(&job.id));
        assert!(!claim.prompt.contains("external-"));
        assert!(mgr
            .jobs
            .read_tail(&job.id, 256, Some(CHIEF))
            .unwrap()
            .output
            .contains("switched"));
        assert!(mgr
            .jobs
            .read_tail(&job.id, 256, Some("codex-demo"))
            .is_err());
        w.close(mgr);
    }

    #[tokio::test]
    async fn roomless_pi_event_eval_and_idle_turn_have_one_delivery_owner() {
        let dir = tempfile::tempdir().unwrap();
        let script = r#"set -eu
[ "$CANT_WORKER_TURNS" = managed ]
read -r init
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
for turn in first wake last; do
    read -r prompt
    while [ ! -f "$turn" ]; do sleep 0.01; done
    echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[]}}'
    echo '{"type":"agent_settled"}'
done
exec sleep 10"#;
        let repl = crate::repl::ReplManager::with_launch(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(crate::adapter::AdapterHub::new()),
            Arc::new(JobManager::new(Default::default())),
            Arc::new(StateStore::in_memory()),
            InteractiveLaunchConfig {
                pi: crate::sessions::pi_rpc::PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script.into(), "pi".into()],
                },
                ..Default::default()
            },
        );
        let mgr = repl.sessions();
        let mut events = mgr.subscribe_events();
        let sid = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap()
            .id;
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        mgr.prompt(&sid, "first".into()).await.unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Running).await;
        let inline = settle(mgr, dir.path(), &sid, 1).await;
        let passive = settle_with(mgr, dir.path(), &sid, 0, crate::jobs::NotifyMode::Passive).await;
        let text = repl.eval_for_test(&sid, dir.path()).await;
        assert!(text.contains(&inline.job_id) && text.contains(&passive.job_id));
        fs::write(dir.path().join("first"), "").unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        let wake = settle(mgr, dir.path(), &sid, 0).await;
        wait_for_status(&mut events, &sid, SessionStatus::Running).await;
        let last = settle(mgr, dir.path(), &sid, 7).await;
        fs::write(dir.path().join("wake"), "").unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Running).await;
        fs::write(dir.path().join("last"), "").unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        let prompts: Vec<_> = mgr
            .session_history(&sid)
            .unwrap()
            .1
            .into_iter()
            .filter(|t| t.role == "user")
            .map(|t| t.text)
            .collect();
        assert_eq!(prompts.len(), 3);
        assert!(prompts[1].contains(&wake.job_id) && prompts[2].contains(&last.job_id));
        assert!(prompts
            .iter()
            .all(|p| !p.contains(&inline.job_id) && !p.contains(&passive.job_id)));
        let external = settle(mgr, dir.path(), "pi-standalone", 0).await;
        assert!(!repl
            .eval_for_test("pi-standalone", dir.path())
            .await
            .contains(&external.job_id));
        assert!(mgr.comms.pending_notices().is_empty());
        mgr.shutdown_all();
    }

    #[tokio::test]
    async fn inspected_failures_never_replay_after_a_green_retry() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        let mut ctx = session_context(&w.fixture);
        ctx.jobs = mgr.jobs.clone();
        ctx.session_id = CHIEF.into();
        crate::jobs::register_job_capabilities(&ctx.catalog);
        let seq = mgr
            .begin_prompt(CHIEF, 1, "retry", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        let mut failed = vec![];
        for tool in [
            "__cant_jobs_tail",
            "__cant_background_output",
            "__cant_background_status",
        ] {
            let notice = settle(&mgr, &ctx.cwd, CHIEF, 1).await;
            ctx.catalog
                .get_by_tool_name(tool)
                .unwrap()
                .call(&ctx, json!({"id":notice.job_id}))
                .await
                .unwrap();
            failed.push(notice.job_id);
        }
        let green = settle(&mgr, &ctx.cwd, CHIEF, 0).await;
        mgr.finalize_turn(CHIEF, stamp(1, seq), completed(""), |_, _| vec![])
            .unwrap();
        let key = queued_key(&mgr, &mut inbox);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.contains(&green.job_id));
        assert!(failed.iter().all(|id| !claim.prompt.contains(id)));
        mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| vec![])
            .unwrap();
        mgr.scan_pending();
        assert!(w.pending(&mgr).is_empty());
        assert!(inbox.cmd_rx.try_recv().is_err());
        w.close(mgr);
    }

    fn post(
        mgr: &Arc<SessionManager>,
        target: &str,
        body: &str,
    ) -> Result<crate::comms::SendResult, String> {
        mgr.publish(|recipients| {
            mgr.comms.send_to_target_with(
                "cli",
                Path::new("/workspace/demo"),
                None,
                target,
                body.into(),
                recipients,
            )
        })
    }

    fn stored(mgr: &SessionManager, channel: &str) -> crate::store::PersistedChannel {
        mgr.store
            .as_ref()
            .unwrap()
            .load_comms_snapshot()
            .unwrap()
            .channels
            .into_iter()
            .find(|c| c.row.id == channel)
            .unwrap()
    }

    #[tokio::test]
    async fn direct_retry_stays_parked_across_launch_crash_and_failed_init_or_claim() {
        let w = World::new(false, false);
        let mgr = w.boot();
        post(&mgr, CHILD, "private question").unwrap();
        let key = queued_key(&mgr, &mut attach(&mgr, CHILD));
        mgr.begin_coordination(&key, 1).unwrap().unwrap();
        w.close(mgr);

        // No yield on this single-threaded runtime: launch persisted Starting,
        // but the supervisor hasn't initialized or claimed the replacement yet.
        let mgr = w.boot();
        mgr.wake_session(CHILD, true).await.unwrap();
        w.close(mgr);
        let row: (String, Option<u64>, Option<u64>) = w
            .db()
            .query_row(
                "SELECT status,in_flight_turn_seq,interrupted_turn_seq FROM sessions WHERE id=?1",
                [CHILD],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, ("starting".into(), None, Some(1)));

        for fail_init in [true, false] {
            let mgr = w.boot();
            let mut events = mgr.subscribe_events();
            if fail_init {
                fs::write(&w.fixture.script, "exit 1").unwrap();
            } else {
                fs::write(&w.fixture.script, format!("{HANDSHAKE}{REPLY}")).unwrap();
                w.db().execute_batch("CREATE TRIGGER reject_claim BEFORE UPDATE OF in_flight_turn_seq ON sessions
                    WHEN NEW.in_flight_turn_seq IS NOT NULL BEGIN SELECT RAISE(IGNORE); END;").unwrap();
            }
            mgr.wake_session(CHILD, true).await.unwrap();
            let summary = wait_for_status(&mut events, CHILD, SessionStatus::Interrupted).await;
            assert_eq!(summary.interrupted_turn_seq, Some(1));
            assert_eq!(
                summary
                    .last_error
                    .unwrap()
                    .contains("Could not claim session turn"),
                !fail_init
            );
            assert!(matches!(
                mgr.inner.lock().unwrap().sessions[CHILD].runtime.turn,
                TurnState::Interrupted {
                    seq: 1,
                    audience: TurnAudience::Direct
                }
            ));
            w.close(mgr);
        }
        let mgr = w.boot();
        let (summary, turns) = mgr.session_history(CHILD).unwrap();
        assert_eq!(summary.interrupted_turn_seq, Some(1));
        assert_eq!(turns.len(), 1);
        assert!(turns[0].text.ends_with("private question"));
        w.close(mgr);
    }

    #[tokio::test]
    async fn interrupted_direct_retry_keeps_the_thread_private_after_reopen() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let dm = post(&mgr, CHILD, "private question").unwrap().channel_id;
        let key = queued_key(&mgr, &mut attach(&mgr, CHILD));
        mgr.begin_coordination(&key, 1).unwrap().unwrap();
        // Simulate a crash after the durable claim, before driver completion.
        w.close(mgr);
        let mgr = w.boot();
        assert!(matches!(
            mgr.inner.lock().unwrap().sessions[CHILD].runtime.turn,
            TurnState::Interrupted {
                audience: TurnAudience::Direct,
                ..
            }
        ));
        let mut events = mgr.subscribe_events();
        assert!(mgr.boot_candidates.lock().unwrap().is_empty());
        mgr.start_boot_recovery(CancellationToken::new());
        mgr.scan_pending();
        assert_eq!(
            mgr.inner.lock().unwrap().sessions[CHIEF].runtime.generation,
            0
        );
        mgr.wake_session(CHILD, true).await.unwrap();
        wait_for_status(&mut events, CHILD, SessionStatus::Running).await;
        wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
        let received = fs::read_to_string(w.fixture.dir.path().join("received")).unwrap();
        assert!(received.contains(&format!("[direct-message {dm} #1")));
        assert!(!received.contains("[coordination ·") && !received.contains("[room reply ·"));
        assert!(!received.contains(&format!(r#"(channels/send \"{}\""#, w.room)));
        assert!(w.pending(&mgr).is_empty());
        assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
        assert_eq!(w.db().query_row("SELECT count(*) FROM session_events WHERE session_id=?1 AND event_kind='turn' AND direct=1 AND role='user'", [CHILD], |r| r.get::<_,usize>(0)).unwrap(), 2);
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[tokio::test]
    async fn hub_steward_post_wakes_sibling_without_joining_and_replays_original_source() {
        check_steward_visit(true).await;
    }

    #[tokio::test]
    async fn public_steward_visit_wakes_namesake_without_joining_and_replays_original_source() {
        check_steward_visit(false).await;
    }

    async fn check_steward_visit(grouped: bool) {
        let mut w = World::new(false, false);
        w.cfg.inline_threshold_bytes = 1024;
        w.cfg.max_blob_bytes = 8192;
        let store = Arc::new(StateStore::open(&w.cfg).unwrap().0);
        let hub = CommsHub::with_store(store.clone());
        let home = hub
            .open_channel(
                "cli",
                w.fixture.dir.path(),
                OpenChannelOpts {
                    name: Some("grove".into()),
                    group: grouped.then(|| "Garden".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        store.shutdown();
        // Both stewards use the same room-local handle.
        w.db()
            .execute(
                "UPDATE sessions SET channel_id=?1,role='steward',handle='chief' WHERE id=?2",
                (&home.id, CHILD),
            )
            .unwrap();
        let mgr = w.boot();
        let mut ctx = session_context_with_hub(&w.fixture, mgr.comms.clone());
        ctx.sessions = mgr.clone();
        ctx.session_id = CHILD.into();
        crate::comms::register_comms_capabilities(&ctx.catalog);
        let send = ctx
            .catalog
            .get_by_api_path(&["channels".into(), "send".into()])
            .unwrap();
        let patch = |args| {
            mgr.comms
                .update_channel(None, None, serde_json::from_value(args).unwrap(), |_| 0)
                .unwrap()
        };
        let topic = if grouped {
            patch(json!({"channel":w.room, "group":"Garden"}))
        } else {
            mgr.comms.channel_summary(None, &w.room).unwrap()
        };
        assert!(!topic.member_ids.iter().any(|id| id == CHILD));
        let args = json!({"channel":"#orchard", "body":"@chief check the apples"});
        assert!(send.call(&ctx, args.clone()).await.is_err()); // not live
        let _sender = attach(&mgr, CHILD);
        let mut updates = mgr.comms.subscribe_channel_updates();
        let _push = mgr.comms.acquire_push("cli", Some(&w.room));
        let mut notices = mgr.comms.subscribe_events();
        // The body fits with the local handle alone, but not with source attribution.
        let prefix = if grouped {
            "[hub #grove · @chief]: @chief "
        } else {
            "[#grove · @chief]: @chief "
        };
        let body = format!(
            "@chief {}",
            "x".repeat(w.cfg.max_blob_bytes - prefix.len() + 1)
        );
        let oversized = json!({"channel":"#orchard", "body":body});
        assert!(send
            .call(&ctx, oversized)
            .await
            .unwrap_err()
            .to_string()
            .contains("lossless"));
        let mut events = mgr.subscribe_events();
        let sent = send.call(&ctx, args).await.unwrap();
        let origin = json!({"channelId":home.id,"channelName":"grove","isHub":grouped});
        assert_eq!(sent["message"]["origin"], origin);
        let (recipient, DaemonEvent::ChannelMessage { notice }) = notices.try_recv().unwrap()
        else {
            panic!("expected a pushed channel notice");
        };
        assert_eq!(recipient, "cli");
        assert_eq!(json!(notice)["origin"], origin);
        let (channel, message) = updates.try_recv().unwrap();
        assert_eq!(channel, w.room);
        assert_eq!(json!(message.unwrap().origin), origin);
        let reports = sent["deliveries"].as_array().unwrap();
        assert!(reports
            .iter()
            .any(|r| r["peer"] == CHIEF && r["status"] == "persisted"));
        assert!(reports.iter().any(|r| r["peer"] == "cli"));
        assert!(!reports.iter().any(|r| r["peer"] == CHILD));
        let (after, posts) = mgr
            .comms
            .read_channel(Some("cli"), &w.room, true, 10)
            .unwrap();
        assert_eq!(after.member_ids, topic.member_ids);
        assert_eq!(json!(posts[0].origin), origin);
        assert_eq!(w.pending(&mgr).len(), 1);
        mgr.start_channel_router();
        wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        assert!(mgr.session_history(CHIEF).unwrap().1[0]
            .text
            .ends_with(&format!("{prefix}check the apples")));
        assert!(mgr.session_history(CHILD).unwrap().1.is_empty());
        assert!(w.pending(&mgr).is_empty());
        patch(json!({"channel":home.id,"name":"renamed","hub":false}));
        drop(ctx);
        w.close(mgr);

        let mgr = w.boot();
        let (restored, posts) = mgr.comms.peek_channel(None, &w.room, 10).unwrap();
        assert_eq!(restored.hub, grouped);
        assert_eq!(restored.member_ids, topic.member_ids);
        assert_eq!(posts.len(), 1);
        assert_eq!(json!(posts[0].origin), origin);
        w.close(mgr);
    }

    #[tokio::test]
    async fn public_steward_visit_checks_both_rooms_even_for_members() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _steward = attach(&mgr, CHIEF);
        let _peer = attach(&mgr, CHILD);
        let hub = &mgr.comms;
        let cwd = w.fixture.dir.path();
        let patch = |args| {
            hub.update_channel(None, None, serde_json::from_value(args).unwrap(), |_| 0)
                .unwrap()
        };
        let send = |sender, channel: &str| {
            mgr.publish(|recipients| {
                hub.send_message_with_position(
                    sender,
                    cwd,
                    channel,
                    "test".into(),
                    None,
                    recipients,
                )
            })
        };
        let room = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("meadow".into()),
                    ephemeral: true,
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        assert!(send(CHIEF, &room).is_err());
        patch(json!({"channel":room,"ephemeral":false,"group":"Garden"}));
        // Ungrouped steward can visit a project hub, but not a non-hub subchannel in that group.
        let hub_visit = send(CHIEF, &room).unwrap().message.origin.unwrap();
        assert_eq!(hub_visit.channel_id, w.room);
        assert!(!hub_visit.is_hub);
        let sub = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("fern".into()),
                    group: Some("Garden".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        assert!(send(CHIEF, &sub).is_err());
        patch(json!({"channel":room,"group":null}));
        assert!(send(CHILD, &room).is_err());
        hub.archive_channel(None, &w.room, true).unwrap();
        assert!(send(CHIEF, &room).is_err());
        hub.archive_channel(None, &w.room, false).unwrap();
        patch(json!({"channel":w.room,"visibility":"private"}));
        assert!(send(CHIEF, &room).is_err());
        hub.join_channel(CHIEF, cwd, &room).unwrap();
        assert!(send(CHIEF, &room).unwrap().message.origin.is_none());
        patch(json!({"channel":w.room,"visibility":"public"}));
        let visit = send(CHIEF, &room).unwrap().message.origin.unwrap();
        assert_eq!(visit.channel_id, w.room);
        assert!(!visit.is_hub);
        let dm = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    to: Some(CHIEF.into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(send(CHIEF, &dm.channel.id)
            .unwrap()
            .message
            .origin
            .is_none());
        w.close(mgr);
    }

    #[tokio::test]
    async fn hub_send_requires_a_live_hub_steward_and_an_active_public_sibling() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _steward = attach(&mgr, CHIEF);
        let _peer = attach(&mgr, CHILD);
        let hub = &mgr.comms;
        let cwd = w.fixture.dir.path();
        let patch = |args| {
            hub.update_channel(None, None, serde_json::from_value(args).unwrap(), |_| 0)
                .unwrap()
        };
        patch(json!({"channel":w.room,"group":"Garden"}));
        let topic = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("grove".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        let send = |sender, channel: &str| {
            mgr.publish(|recipients| {
                hub.send_message_with_position(
                    sender,
                    cwd,
                    channel,
                    "test".into(),
                    None,
                    recipients,
                )
            })
        };
        let id = &topic.id;
        // Hub steward can visit a persistent ungrouped room and another group's hub,
        // but not an ephemeral ungrouped room or another group's non-hub subchannel.
        let ungrouped_visit = send(CHIEF, id).unwrap().message.origin.unwrap();
        assert_eq!(ungrouped_visit.channel_id, w.room);
        assert!(ungrouped_visit.is_hub);
        let eph = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("scratch".into()),
                    ephemeral: true,
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        assert!(send(CHIEF, &eph).is_err());
        patch(json!({"channel":id,"group":"other"}));
        let other_hub_visit = send(CHIEF, id).unwrap().message.origin.unwrap();
        assert_eq!(other_hub_visit.channel_id, w.room);
        assert!(other_hub_visit.is_hub);
        let other_sub = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("twig".into()),
                    group: Some("other".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        assert!(send(CHIEF, &other_sub).is_err());
        patch(json!({"channel":id,"group":"Garden","visibility":"private"}));
        assert!(send(CHIEF, id).is_err());
        patch(json!({"channel":id,"visibility":"public"}));
        patch(json!({"channel":w.room,"visibility":"private"}));
        assert!(send(CHIEF, id).is_err());
        patch(json!({"channel":w.room,"visibility":"public"}));
        assert!(send(CHILD, id).is_err());
        let dm = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    to: Some(CHILD.into()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(send(CHIEF, &dm.channel.id).is_err());
        hub.archive_channel(None, id, true).unwrap();
        assert!(send(CHIEF, id).is_err());
        hub.archive_channel(None, id, false).unwrap();
        patch(json!({"channel":id,"hub":true}));
        assert!(send(CHIEF, id).is_err());
        let after = hub.channel_summary(None, id).unwrap();
        assert_eq!(after.member_ids, topic.member_ids);
        assert_eq!(after.message_count, 2);
        assert!(send(CHIEF, &w.room).unwrap().message.origin.is_none());
        w.close(mgr);
    }

    #[tokio::test]
    async fn hub_steward_can_manage_own_group_public_subchannels_within_boundaries() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _steward = attach(&mgr, CHIEF);
        let _peer = attach(&mgr, CHILD);
        let hub = &mgr.comms;
        let cwd = w.fixture.dir.path();
        let patch = |args| {
            hub.update_channel(None, None, serde_json::from_value(args).unwrap(), |_| 0)
                .unwrap()
        };
        // Make w.room the active public Hub of "kea".
        patch(json!({"channel":w.room,"group":"kea"}));
        let sub = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("sidebar".into()),
                    group: Some("kea".into()),
                    ephemeral: true,
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let priv_sub = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("secret-sub".into()),
                    group: Some("kea".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        patch(json!({"channel": priv_sub, "visibility": "private"}));
        let other_hub = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("spindle".into()),
                    group: Some("spindle".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let other_sub = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("spindle-ui".into()),
                    group: Some("spindle".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;

        // 1. Hub Steward can update name/topic/pinned/promote ephemeral on own group's public subchannel
        // without joining it.
        let updated = mgr
            .update_channel(
                Some(CHIEF.into()),
                serde_json::from_value(json!({
                    "channel": sub,
                    "name": "sidebar-v2",
                    "topic": "Nested topics",
                    "pinned": true,
                    "ephemeral": false
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(updated.name.as_deref(), Some("sidebar-v2"));
        assert_eq!(updated.topic.as_deref(), Some("Nested topics"));
        assert!(updated.pinned);
        assert!(!updated.ephemeral);
        assert!(!updated.member_ids.contains(&CHIEF.to_string()));

        // 2. Hub Steward can edit workspaces, archive, and restore own group's public subchannel.
        let ws_added = mgr
            .add_workspace(
                Some(CHIEF),
                &sub,
                cwd.to_str().unwrap(),
                Some("demo".into()),
            )
            .unwrap();
        assert_eq!(ws_added.workspaces.len(), 1);
        let ws_removed = mgr
            .remove_workspace(Some(CHIEF), &sub, cwd.to_str().unwrap())
            .unwrap();
        assert!(ws_removed.workspaces.is_empty());
        let archived = mgr.archive_channel(Some(CHIEF), &sub, true).unwrap();
        assert!(archived.archived_at.is_some());
        let restored = mgr.archive_channel(Some(CHIEF), &sub, false).unwrap();
        assert!(restored.archived_at.is_none());

        // 3. Guardrails: Hub Steward cannot change visibility, hub, or move/ungroup subchannel.
        for bad in [
            json!({"channel": sub, "visibility": "private"}),
            json!({"channel": sub, "hub": true}),
            json!({"channel": sub, "group": null}),
            json!({"channel": sub, "group": "spindle"}),
        ] {
            assert!(
                mgr.update_channel(
                    Some(CHIEF.into()),
                    serde_json::from_value(bad.clone()).unwrap(),
                )
                .await
                .is_err(),
                "expected refusal for {bad}"
            );
        }

        // 4. Guardrails: Hub Steward cannot touch private subchannels or other groups,
        // and a Peer in the hub room cannot manage subchannels.
        for forbidden in [&priv_sub, &other_hub, &other_sub] {
            assert!(mgr.archive_channel(Some(CHIEF), forbidden, true).is_err());
            assert!(mgr
                .update_channel(
                    Some(CHIEF.into()),
                    serde_json::from_value(json!({"channel": forbidden, "topic": "nope"})).unwrap(),
                )
                .await
                .is_err());
        }
        assert!(mgr.archive_channel(Some(CHILD), &sub, true).is_err());
        assert!(mgr
            .update_channel(
                Some(CHILD.into()),
                serde_json::from_value(json!({"channel": sub, "topic": "nope"})).unwrap(),
            )
            .await
            .is_err());

        // 5. Archiving the hub room revokes delegated subchannel authority.
        hub.archive_channel(None, &w.room, true).unwrap();
        assert!(mgr.archive_channel(Some(CHIEF), &sub, true).is_err());
        assert!(mgr
            .update_channel(
                Some(CHIEF.into()),
                serde_json::from_value(json!({"channel": sub, "topic": "nope"})).unwrap(),
            )
            .await
            .is_err());

        w.close(mgr);
    }

    #[tokio::test]
    async fn direct_capabilities_wake_then_deliver_in_order_without_room_effects() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut events = mgr.subscribe_events();
        let mut stream = mgr.subscribe_events();
        let mut ctx = session_context_with_hub(&w.fixture, mgr.comms.clone());
        ctx.sessions = mgr.clone();
        crate::comms::register_comms_capabilities(&ctx.catalog);
        let cap = |name: &str| {
            ctx.catalog
                .get_by_api_path(&["channels".into(), name.into()])
                .unwrap()
        };
        let open = cap("open")
            .call(&ctx, json!({"to":"scout","message":"first note"}))
            .await
            .unwrap();
        let dm = open["channel"]["id"].as_str().unwrap();
        assert_eq!(
            open["deliveries"][0]["delivery"]["managed"]["kind"],
            "persisted"
        );
        let channel = stored(&mgr, dm);
        assert_eq!(channel.messages[0].body, "first note");
        assert_eq!(channel.pending[0].0.cause, "dm:1");
        assert!(!channel.row.notified_cursors.contains_key(CHILD));
        assert!(!w
            .db()
            .query_row("SELECT payload FROM coordination", [], |r| r
                .get::<_, String>(0))
            .unwrap()
            .contains("first note"));
        mgr.start_channel_router();
        for i in 1..=3 {
            if i > 1 {
                let result = cap("send")
                    .call(&ctx, json!({"channel":dm,"body":format!("note {i}")}))
                    .await
                    .unwrap();
                assert_eq!(result["deliveries"][0]["status"], "persisted");
                assert_eq!(result["deliveries"][0]["transport"], "idle");
            }
            wait_for_status(&mut events, CHILD, SessionStatus::Running).await;
            wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
        }
        let turns = mgr.session_history(CHILD).unwrap().1;
        assert_eq!(turns.len(), 6);
        for (i, text) in ["first note", "note 2", "note 3"].iter().enumerate() {
            let prompt = &turns[2 * i].text;
            assert!(prompt.starts_with(&format!("[direct-message {dm} #{} from @", i + 1)));
            assert!(
                prompt.contains(&format!("send a direct reply to {dm}")) && prompt.ends_with(text)
            );
        }
        let channel = stored(&mgr, dm);
        assert_eq!(channel.row.notified_cursors[CHILD], 3);
        assert!(channel.pending.is_empty());
        while let Ok((_, event)) = stream.try_recv() {
            assert!(!matches!(event, DaemonEvent::SessionDelta { .. }));
        }
        assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
        assert!(w.pending(&mgr).is_empty());
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[tokio::test]
    async fn daemon_receipts_cover_direct_wake_and_room_open_and_decode_legacy_responses() {
        use crate::daemon::tests::rpc;
        use cant_protocol::daemon::{DaemonRequest, DaemonResponse, DeliveryStatus};
        let w = World::new(false, false);
        let repl = Arc::new(crate::repl::ReplManager::with_launch(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(crate::adapter::AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(StateStore::open(&w.cfg).unwrap().0),
            InteractiveLaunchConfig {
                agy: w.fixture.launch_config(),
                ..Default::default()
            },
        ));
        let mgr = repl.sessions();
        let mut events = mgr.subscribe_events();
        mgr.start_channel_router();
        let legacy = |response: &DaemonResponse| {
            let mut json = serde_json::to_value(response).unwrap();
            json.as_object_mut().unwrap().remove("deliveries").unwrap();
            match serde_json::from_value::<DaemonResponse>(json).unwrap() {
                DaemonResponse::ChannelSent { deliveries, .. }
                | DaemonResponse::ChannelOpened { deliveries, .. } => {
                    assert!(deliveries.is_empty())
                }
                _ => panic!("expected a post receipt"),
            }
        };
        for text in ["first", "second"] {
            let sent = rpc(
                &repl,
                &DaemonRequest::ChannelSend {
                    target: "chief".into(),
                    body: text.into(),
                    session_id: None,
                    handle: None,
                    cwd: None,
                    reply_capabilities: vec![],
                },
            )
            .await;
            legacy(&sent);
            let DaemonResponse::ChannelSent { deliveries, .. } = sent else {
                unreachable!()
            };
            assert_eq!(deliveries[0].status, DeliveryStatus::Persisted);
            wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        }
        w.no_chat(mgr);
        let opened = rpc(
            &repl,
            &DaemonRequest::ChannelOpen {
                name: Some("orchard".into()),
                message: Some("@chief question".into()),
                session_id: None,
                handle: None,
                cwd: None,
                group: None,
                topic: None,
                workspaces: vec![],
                prompts: None,
                ephemeral: false,
            },
        )
        .await;
        legacy(&opened);
        let DaemonResponse::ChannelOpened { deliveries, .. } = opened else {
            unreachable!()
        };
        for report in deliveries {
            assert_eq!(
                report.status,
                if report.peer == CHIEF {
                    DeliveryStatus::Persisted
                } else {
                    DeliveryStatus::NotAddressed
                }
            );
        }
        wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        w.close(mgr.clone());
    }

    #[test]
    fn direct_backpressure_and_claim_are_fifo_and_atomic() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        let _push = mgr.comms.acquire_push(CHIEF, None);
        let tx = mgr.inner.lock().unwrap().sessions[CHIEF]
            .runtime
            .commands()
            .unwrap();
        let full = tx.try_reserve_many(tx.max_capacity()).unwrap();
        let dm = post(&mgr, CHIEF, "one").unwrap().channel_id;
        for n in 2..=10 {
            post(&mgr, &dm, &n.to_string()).unwrap();
        }
        mgr.scan_pending();
        assert!(inbox.cmd_rx.try_recv().is_err());
        drop(full);
        let key = queued_key(&mgr, &mut inbox);
        assert_eq!(key.cause, "dm:1");
        mgr.comms.read_channel(Some(CHIEF), &dm, false, 20).unwrap();
        assert!(mgr.comms.drain_notices(CHIEF).is_empty());
        let conn = w.db();
        conn.execute_batch("CREATE TRIGGER fail_claim BEFORE INSERT ON session_events BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        assert!(mgr.begin_coordination(&key, 1).is_err());
        conn.execute_batch("DROP TRIGGER fail_claim").unwrap();
        let channel = stored(&mgr, &dm);
        assert_eq!(channel.pending.len(), 10);
        assert!(!channel.row.notified_cursors.contains_key(CHIEF));
        for seq in 1..=10 {
            let key = queued_key(&mgr, &mut inbox);
            assert_eq!(key.cause, format!("dm:{seq}"));
            let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
            assert_eq!(stored(&mgr, &dm).row.notified_cursors[CHIEF], seq);
            mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed("ok"), |_, _| {
                Vec::new()
            })
            .unwrap();
        }
        assert!(stored(&mgr, &dm).pending.is_empty());
        w.close(mgr);
    }

    #[test]
    fn failed_posts_do_not_publish_messages_channels_or_wakes() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let conn = w.db();
        let mut events = mgr.comms.subscribe_channel_updates();
        conn.execute_batch(FAIL_HANDOFF).unwrap();
        assert!(post(&mgr, CHIEF, "not committed").is_err());
        assert!(post(&mgr, &w.room, "@chief not committed").is_err());
        assert_eq!(mgr.comms.last_message_seq(&w.room), 0);
        assert_eq!(mgr.comms.list_channels(Some(CHIEF), true).len(), 1);
        assert_eq!(
            mgr.store
                .as_ref()
                .unwrap()
                .load_comms_snapshot()
                .unwrap()
                .channels
                .len(),
            1
        );
        assert!(mgr.comms.pending_notices().is_empty());
        assert!(events.try_recv().is_err());
        conn.execute_batch("DROP TRIGGER fail_handoff").unwrap();
        let dm = post(&mgr, CHIEF, "committed").unwrap().channel_id;
        assert_eq!(dm, "ch-2");
        conn.execute_batch("CREATE TRIGGER no_message BEFORE INSERT ON channel_messages BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        for id in [&dm, &w.room] {
            let before = mgr.comms.last_message_seq(id);
            assert!(post(&mgr, id, "ignored").is_err());
            assert_eq!(mgr.comms.last_message_seq(id), before);
            assert_eq!(stored(&mgr, id).row.next_seq, before);
        }
        let opts = OpenChannelOpts {
            name: Some("orchard".into()),
            topic: Some("tentative".into()),
            message: Some("ignore".into()),
            ..Default::default()
        };
        assert!(mgr
            .comms
            .open_channel("guest", w.fixture.dir.path(), opts)
            .is_err());
        let room = mgr.comms.channel_summary(None, &w.room).unwrap();
        assert!(room.topic.is_none() && !room.member_ids.iter().any(|id| id == "guest"));
        assert_eq!(mgr.comms.pending_notices().len(), 1);
        w.close(mgr);
    }

    #[tokio::test]
    async fn boot_rescans_room_peer_and_prompt_fifo_after_failed_launch() {
        let mut w = World::new(false, false);
        w.cfg.inline_threshold_bytes = 1024;
        w.cfg.max_blob_bytes = 8192;
        let mgr = w.boot();
        mgr.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(CHIEF)
            .unwrap()
            .summary
            .cwd = w
            .fixture
            .dir
            .path()
            .join("missing")
            .to_string_lossy()
            .into_owned();
        let body = format!("@chief {}", "orchard ".repeat(700));
        post(&mgr, &w.room, &body).unwrap();
        mgr.scan_pending();
        assert!(
            mgr.inner.lock().unwrap().sessions[CHIEF]
                .runtime
                .auto_paused
        );
        let task = "review ".repeat(800);
        mgr.prompt(CHIEF, task.clone()).await.unwrap();
        let sent = mgr
            .publish(|recipients| {
                mgr.comms.send_message_with_position(
                    CHILD,
                    w.fixture.dir.path(),
                    &w.room,
                    "@chief private task".into(),
                    None,
                    recipients,
                )
            })
            .unwrap();
        let report = sent.deliveries.iter().find(|r| r.peer == CHIEF).unwrap();
        assert_eq!(
            report.delivery,
            DeliveryOutcome::Managed(TurnDisposition::Deferred {
                reason: DeferReason::AutoPaused,
                persisted: true
            })
        );
        mgr.prompt(CHIEF, "last".into()).await.unwrap();
        mgr.scan_pending();
        assert!(mgr.inner.lock().unwrap().sessions[CHIEF]
            .runtime
            .live
            .is_none());
        assert_eq!(w.pending(&mgr).len(), 4);
        assert!(!stored(&mgr, &w.room)
            .row
            .notified_cursors
            .contains_key(CHIEF));
        w.close(mgr);
        w.db()
            .execute(
                "UPDATE sessions SET cwd=?1 WHERE id=?2",
                (w.fixture.dir.path().to_str().unwrap(), CHIEF),
            )
            .unwrap();
        w.cfg.max_blob_bytes = 4096;
        let mgr = w.boot();
        assert!(post(&mgr, &w.room, &body).is_err());
        assert!(mgr.prompt(CHIEF, task.clone()).await.is_err());
        let mut rx = mgr.subscribe_events();
        mgr.start_boot_recovery(CancellationToken::new());
        for _ in 0..4 {
            wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        }
        assert_eq!(stored(&mgr, &w.room).row.notified_cursors[CHIEF], 2);
        assert!(w.pending(&mgr).is_empty());
        let posts = mgr.comms.peek_channel(Some("cli"), &w.room, 10).unwrap().1;
        assert_eq!(posts.len(), 3);
        assert_eq!(posts[2].from, CHIEF);
        w.close(mgr);
        let mgr = w.boot();
        let turns = mgr.session_history(CHIEF).unwrap().1;
        assert_eq!(turns.len(), 8);
        assert!(turns[0].text.ends_with(&body));
        assert_eq!(turns[2].text, task);
        assert!(turns[4].text.ends_with("@chief private task"));
        assert_eq!(turns[6].text, "last");
        w.close(mgr);
    }

    #[tokio::test]
    async fn headless_prompt_commit_is_atomic_and_boot_drains_ordered_inputs() {
        let w = World::new(false, false);
        w.db()
            .execute("UPDATE sessions SET channel_id=NULL WHERE id=?1", [CHIEF])
            .unwrap();
        let mgr = w.boot();
        let db = w.db();
        db.execute_batch("CREATE TRIGGER reject_input BEFORE INSERT ON coordination BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        assert!(mgr.prompt(CHIEF, "rejected".into()).await.is_err());
        assert!(mgr.comms.pending_notices().is_empty());
        db.execute_batch("DROP TRIGGER reject_input;").unwrap();
        mgr.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(CHIEF)
            .unwrap()
            .runtime
            .auto_paused = true;
        for task in ["first", "second"] {
            mgr.prompt(CHIEF, task.into()).await.unwrap();
        }
        assert_eq!(
            db.query_row(
                "SELECT COUNT(*) FROM coordination WHERE channel_id IS NULL AND wake_eligible=1",
                [],
                |r| r.get::<_, u32>(0)
            )
            .unwrap(),
            2
        );
        w.close(mgr);
        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        mgr.start_boot_recovery(CancellationToken::new());
        for _ in 0..2 {
            wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        }
        let turns = mgr.session_history(CHIEF).unwrap().1;
        assert_eq!(turns[0].text, "first");
        assert_eq!(turns[2].text, "second");
        assert_eq!(
            db.query_row("SELECT COUNT(*) FROM coordination", [], |r| r
                .get::<_, u32>(0))
                .unwrap(),
            0
        );
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[tokio::test]
    async fn pending_inputs_respect_interrupt_drain_and_revocation_across_boot() {
        for action in [
            "drain", "stop", "reset", "leave", "archive", "close", "remove", "resume",
        ] {
            let w = World::new(true, false);
            let mgr = w.boot();
            post(&mgr, &w.room, "@chief queued").unwrap();
            mgr.prompt(CHIEF, "task".into()).await.unwrap();
            assert_eq!(w.pending(&mgr).len(), 2);
            match action {
                "stop" => {
                    mgr.stop_session(CHIEF).unwrap();
                    assert!(mgr.prompt(CHIEF, "late".into()).await.is_err());
                }
                "reset" => {
                    mgr.reset_session(CHIEF).unwrap();
                }
                "leave" => {
                    mgr.comms.leave_channel(CHIEF, &w.room).unwrap();
                }
                "archive" => {
                    mgr.comms.archive_channel(None, &w.room, true).unwrap();
                }
                "close" => {
                    mgr.comms.close_channel("cli", &w.room, None).unwrap();
                }
                "remove" => {
                    mgr.remove_session(CHIEF).unwrap();
                }
                _ => {}
            }
            w.close(mgr);
            let mgr = w.boot();
            if action == "drain" {
                drop(mgr.request_shutdown(Some(5000)).unwrap());
            }
            mgr.scan_pending();
            assert!(
                !mgr.inner
                    .lock()
                    .unwrap()
                    .sessions
                    .get(CHIEF)
                    .is_some_and(|e| e.runtime.active()),
                "{action}"
            );
            if matches!(action, "drain" | "resume") {
                assert_eq!(w.pending(&mgr).len(), 2);
                assert_eq!(
                    mgr.session_history(CHIEF).unwrap().0.interrupted_turn_seq,
                    Some(1)
                );
                if action == "resume" {
                    let mut rx = mgr.subscribe_events();
                    mgr.wake_session(CHIEF, false).await.unwrap();
                    for _ in 0..2 {
                        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
                        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
                    }
                    let turns = mgr.session_history(CHIEF).unwrap().1;
                    assert!(turns[1].text.ends_with("@chief queued"));
                    assert_eq!(turns[3].text, "task");
                }
            } else {
                assert!(mgr.comms.pending_notices().is_empty(), "{action}");
            }
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn rescan_limits_attempts_and_never_spins_on_failed_launches() {
        let w = World::new(false, false);
        let conn = w.db();
        for n in 0..6 {
            conn.execute("INSERT INTO sessions(id,driver,cwd,status,created_at,updated_at,repl_guest) VALUES (?1,'agy',?2,'hibernated',1,1,'janet')", (format!("worker{n}"), w.fixture.dir.path().join("missing").to_str().unwrap())).unwrap();
        }
        let mgr = w.boot();
        for n in 0..6 {
            mgr.comms
                .stage_prompt(&format!("worker{n}"), None, "pending".into())
                .unwrap();
        }
        let paused = || {
            mgr.inner
                .lock()
                .unwrap()
                .sessions
                .values()
                .filter(|e| e.runtime.auto_paused)
                .count()
        };
        mgr.scan_pending();
        assert_eq!(paused(), 4);
        mgr.scan_pending();
        assert_eq!(paused(), 6);
        let mut events = mgr.subscribe_events();
        mgr.scan_pending();
        assert!(events.try_recv().is_err());
        assert_eq!(mgr.comms.pending_notices().len(), 6);
        w.close(mgr);
    }

    #[tokio::test]
    async fn smaller_blob_cap_preserves_direct_head_retry_and_follow_up() {
        let mut w = World::new(false, false);
        w.cfg.inline_threshold_bytes = 1024;
        w.cfg.max_blob_bytes = 8192;
        let mgr = w.boot();
        let body = "orchard ".repeat(750);
        let dm = post(&mgr, CHIEF, &body).unwrap().channel_id;
        w.close(mgr);

        w.cfg.max_blob_bytes = 4096;
        let mgr = w.boot();
        assert!(post(&mgr, &dm, &body).is_err());
        post(&mgr, &dm, "follow up").unwrap();
        let key = queued_key(&mgr, &mut attach(&mgr, CHIEF));
        let head = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(head.prompt.ends_with(&body));
        w.close(mgr);

        let mgr = w.boot();
        let mut events = mgr.subscribe_events();
        mgr.wake_session(CHIEF, true).await.unwrap();
        for _ in 0..2 {
            let running = wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
            assert_eq!(running.interrupted_turn_seq, None);
            wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        }
        w.close(mgr);
        let mgr = w.boot();
        let turns = mgr.session_history(CHIEF).unwrap().1;
        assert_eq!(turns[0].text, head.prompt);
        assert_eq!(turns[1].text, head.prompt);
        assert!(turns[3].text.ends_with("follow up"));
        let thread = stored(&mgr, &dm);
        assert!(thread.pending.is_empty());
        assert_eq!(thread.row.notified_cursors[CHIEF], 2);
        w.close(mgr);
    }

    #[test]
    fn direct_inbox_rejects_lossy_posts_and_never_claims_a_blob_preview() {
        let mut w = World::new(false, false);
        w.cfg.inline_threshold_bytes = 1024;
        w.cfg.max_blob_bytes = 8192;
        let mgr = w.boot();
        assert!(post(&mgr, CHIEF, &"x".repeat(8193))
            .unwrap_err()
            .contains("lossless"));
        assert!(mgr.comms.pending_notices().is_empty());
        let dm = post(&mgr, CHIEF, &"y".repeat(6000)).unwrap().channel_id;
        assert_eq!(dm, "ch-2");
        let hash: String = w
            .db()
            .query_row(
                "SELECT body_blob_hash FROM channel_messages WHERE channel_id=?1",
                [&dm],
                |r| r.get(0),
            )
            .unwrap();
        w.close(mgr);
        fs::remove_file(
            w.fixture
                .dir
                .path()
                .join("blobs")
                .join(&hash[..2])
                .join(format!("{hash}.zst")),
        )
        .unwrap();
        let mgr = w.boot();
        let key = queued_key(&mgr, &mut attach(&mgr, CHIEF));
        assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
        let thread = stored(&mgr, &dm);
        assert!(thread.messages[0].body.contains("preview shown"));
        assert!(thread.pending.is_empty() && !thread.row.notified_cursors.contains_key(CHIEF));
        assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
        w.close(mgr);
    }

    #[test]
    fn room_claim_owns_the_cursor_and_delta_only_after_commit() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        post(&mgr, &w.room, "@chief review").unwrap();
        let key = queued_key(&mgr, &mut inbox);
        w.hit(&mgr); // The update came after admission, before claim.
        let db = w.db();
        db.execute_batch("CREATE TRIGGER fail_claim BEFORE INSERT ON session_events BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        assert!(mgr.begin_coordination(&key, 1).is_err());
        let room = stored(&mgr, &w.room);
        assert_eq!(room.pending.len(), 1);
        assert!(!room.row.notified_cursors.contains_key(CHIEF));
        db.execute_batch("DROP TRIGGER fail_claim").unwrap();
        let key = queued_key(&mgr, &mut inbox);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.contains("scout/status"));
        assert!(claim.prompt.ends_with("@chief review"));
        assert!(mgr
            .comms
            .take_env_delta_for_channel(CHIEF, &w.room)
            .is_none());
        let room = stored(&mgr, &w.room);
        assert!(room.pending.is_empty());
        assert_eq!(room.row.notified_cursors[CHIEF], 1);
        w.close(mgr);
    }

    #[test]
    fn direct_claim_skips_pruned_or_mismatched_messages_after_reopen() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let dm = post(&mgr, CHIEF, "first").unwrap().channel_id;
        post(&mgr, &dm, "second").unwrap();
        post(&mgr, &dm, "third").unwrap();
        w.close(mgr);
        w.db()
            .execute_batch(
                "DELETE FROM channel_messages WHERE seq=1;
            UPDATE channel_messages SET from_id='other' WHERE seq=2;",
            )
            .unwrap();
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        for _ in 0..2 {
            let key = queued_key(&mgr, &mut inbox);
            assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
        }
        assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
        assert_eq!(stored(&mgr, &dm).pending.len(), 1);
        let key = queued_key(&mgr, &mut inbox);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.ends_with("third"));
        assert!(stored(&mgr, &dm).pending.is_empty());
        w.close(mgr);
    }

    #[test]
    fn direct_revocation_before_claim_purges_notices() {
        for action in ["leave", "close", "archive", "reset", "stop", "remove"] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let dm = post(&mgr, CHIEF, "pending").unwrap().channel_id;
            let summary = mgr.session_history(CHIEF).unwrap().0;
            let key = if matches!(action, "leave" | "close" | "archive") {
                queued_key(&mgr, &mut attach(&mgr, CHIEF))
            } else {
                mgr.comms.pending_notices()[0].key.clone()
            };
            match action {
                "leave" => {
                    mgr.comms.leave_channel(CHIEF, &dm).unwrap();
                }
                "close" => {
                    mgr.comms.close_channel("cli", &dm, None).unwrap();
                }
                "archive" => {
                    mgr.comms.archive_channel(None, &w.room, true).unwrap();
                }
                "reset" => {
                    mgr.reset_session(CHIEF).unwrap();
                }
                "stop" => mgr.stop_session(CHIEF).unwrap(),
                _ => {
                    mgr.remove_session(CHIEF).unwrap();
                }
            }
            assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
            assert!(!mgr.comms.authorized_notice(&key, &summary));
            assert!(mgr.comms.pending_notices().is_empty(), "{action}");
            assert!(stored(&mgr, &dm).pending.is_empty(), "{action}");
            w.close(mgr);
        }
    }

    #[test]
    fn direct_terminal_and_deferred_receipts_do_not_advance_cursors() {
        let w = World::new(true, false);
        let mgr = w.boot();
        for (id, reason) in [
            (CHIEF, DeferReason::InterruptedHold),
            (CHILD, DeferReason::AutoPaused),
        ] {
            if id == CHILD {
                mgr.inner
                    .lock()
                    .unwrap()
                    .sessions
                    .get_mut(id)
                    .unwrap()
                    .runtime
                    .auto_paused = true;
            }
            let sent = post(&mgr, id, "wait").unwrap();
            assert_eq!(
                sent.deliveries[0].delivery,
                DeliveryOutcome::Managed(TurnDisposition::Deferred {
                    reason,
                    persisted: true
                })
            );
            mgr.scan_pending();
            assert_eq!(stored(&mgr, &sent.channel_id).pending.len(), 1);
        }
        mgr.comms.leave_channel("sess_fern", &w.room).unwrap();
        let sent = post(&mgr, "sess_fern", "not authorized").unwrap();
        assert_eq!(
            sent.deliveries[0].delivery,
            DeliveryOutcome::Managed(TurnDisposition::Failed {
                reason: FailReason::Unauthorized
            })
        );
        assert!(stored(&mgr, &sent.channel_id).pending.is_empty());
        mgr.stop_session(CHIEF).unwrap();
        mgr.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(CHILD)
            .unwrap()
            .summary
            .status = SessionStatus::Error;
        for (id, reason) in [(CHIEF, FailReason::Stopped), (CHILD, FailReason::Errored)] {
            // Stop and driver detach remove the transport record, not the session.
            mgr.comms.detach_peer(id);
            let sent = post(&mgr, id, "not admitted").unwrap();
            assert_eq!(
                sent.deliveries[0].delivery,
                DeliveryOutcome::Managed(TurnDisposition::Failed { reason })
            );
            let ch = stored(&mgr, &sent.channel_id);
            assert!(ch.pending.is_empty() && !ch.row.notified_cursors.contains_key(id));
        }
        w.close(mgr);
    }

    #[tokio::test]
    async fn stopped_and_reset_sessions_never_drain_or_acknowledge_as_transport_peers() {
        let w = World::new(false, false);
        let mgr = w.boot();
        mgr.stop_session(CHIEF).unwrap();
        let dm = post(&mgr, CHIEF, "first").unwrap().channel_id;
        let check = |mgr: Arc<SessionManager>, dm: String| async move {
            let hub = &mgr.comms;
            let _push = hub.acquire_push(CHIEF, None);
            let cwd = Path::new("/workspace/demo");
            assert!(hub.drain_notices(CHIEF).is_empty());
            let sent = hub.send_message("cli", cwd, &dm, "second".into()).unwrap();
            assert!(matches!(
                sent.deliveries[0].delivery,
                DeliveryOutcome::Managed(_)
            ));
            assert!(!hub
                .wait_for_messages(CHIEF, cwd, Some(&dm), Duration::ZERO)
                .await
                .unwrap()
                .messages
                .is_empty());
            hub.read_channel(Some(CHIEF), &dm, false, 10).unwrap();
            post(&mgr, &dm, "persist cursors").unwrap();
            let thread = stored(&mgr, &dm);
            assert!(thread.row.read_cursors.contains_key(CHIEF));
            assert!(!thread.row.notified_cursors.contains_key(CHIEF));
            assert!(hub.drain_notices(CHIEF).is_empty());
        };
        check(mgr.clone(), dm.clone()).await;
        w.close(mgr);
        let mgr = w.boot();
        assert!(!stored(&mgr, &dm).row.notified_cursors.contains_key(CHIEF));
        check(mgr.clone(), dm.clone()).await;
        mgr.reset_session(CHIEF).unwrap();
        check(mgr.clone(), dm).await;
        w.close(mgr);
    }

    #[tokio::test]
    async fn explicit_resume_promotes_older_recovery_holds_before_the_new_post() {
        let capacity = SESSION_INBOX_CAPACITY as u64;
        for count in [1, capacity + 1] {
            let w = World::new(true, true);
            let normal = fs::read(&w.fixture.script).unwrap();
            fs::write(&w.fixture.script, format!("{HANDSHAKE}\nexec sleep 30")).unwrap();
            let mgr = w.boot();
            let mut events = mgr.subscribe_events();
            let key = w.stage_recovery(&mgr);
            mgr.wake_session_locked(&mgr.gate(), CHIEF, WakeIntent::Recovery(&key))
                .unwrap();
            wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
            for n in 1..=count {
                post(&mgr, &w.room, &format!("@chief held {n}")).unwrap();
            }
            // Cancelling recovery restores parked Interrupted state, keeping holds deferred.
            mgr.cancel_turn(CHIEF).unwrap();
            wait_for_status(&mut events, CHIEF, SessionStatus::Interrupted).await;
            fs::write(&w.fixture.script, &normal).unwrap();
            assert!(!stored(&mgr, &w.room)
                .row
                .notified_cursors
                .contains_key(CHIEF));
            let sent = post(&mgr, &w.room, "@chief fresh").unwrap();
            let receipt = sent.deliveries.iter().find(|r| r.peer == CHIEF).unwrap();
            assert_eq!(
                receipt.delivery,
                DeliveryOutcome::Managed(TurnDisposition::Deferred {
                    reason: DeferReason::InterruptedHold,
                    persisted: true
                })
            );
            assert_eq!(w.pending(&mgr).len(), (count + 1) as usize);
            mgr.wake_session(CHIEF, false).await.unwrap();
            for _ in 0..=count {
                wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
                mgr.scan_pending();
                wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
            }
            let turns = mgr.session_history(CHIEF).unwrap().1;
            let mut prompts = turns
                .iter()
                .filter(|t| t.role == "user" && t.text.contains("@chief "));
            for n in 1..=count {
                assert!(prompts
                    .next()
                    .unwrap()
                    .text
                    .ends_with(&format!("@chief held {n}")));
            }
            assert!(prompts.next().unwrap().text.ends_with("@chief fresh"));
            assert!(prompts.next().is_none());
            assert_eq!(stored(&mgr, &w.room).row.notified_cursors[CHIEF], count + 1);
            w.close(mgr);
        }
    }

    #[test]
    fn reset_channel_keeps_only_latest_shared_value_without_replay_across_reopen() {
        use crate::comms::env::RoomSetOpts;
        use cant_protocol::daemon::RoomBindingKind::Value;

        let w = World::new(false, false);
        let mgr = w.boot();
        let viewer = previews::local_kea_id();
        let key = "room/outline";
        let write = |name: &str, shared, value, expectation| RoomSetOpts {
            name: name.into(),
            kind: Value { value },
            shared,
            expectation,
            doc: None,
        };
        let set = |name, shared, value| {
            mgr.comms
                .room_env_set(
                    CHILD,
                    Some(&w.room),
                    write(name, shared, value, CasExpectation::Any),
                )
                .unwrap()
                .1
        };
        set("outline", true, json!("draft"));
        mgr.comms
            .room_env_watch(
                CHIEF,
                Some(&w.room),
                key,
                RoomWatchFilter::AnyChange,
                false,
                None,
            )
            .unwrap();
        let mut latest = set("outline", true, json!([{"body": "x".repeat(20_000)}, null]));
        let old_rev = latest.rev;
        set("outline", false, json!("private"));
        let last = set("outline-copy", true, json!("other"));
        assert_eq!(w.pending(&mgr).len(), 1);
        let mut events = mgr.comms.subscribe_env_updates();
        let (_, pruned, reset) = mgr.reset_channel(&viewer, &w.room, Some(key)).unwrap();
        assert!(pruned.iter().any(|id| id == CHILD));
        assert_eq!(reset[0].status, SessionStatus::Hibernated);
        assert!(
            matches!(events.try_recv().unwrap(), (id, DaemonEvent::ChannelReset { .. }) if id == w.room)
        );
        assert!(events.is_empty());

        latest.rev = last.rev + 1;
        let check = |mgr: &SessionManager| {
            let hub = &mgr.comms;
            let snapshot = hub.room_env_snapshot(Some(&viewer), &w.room).unwrap();
            assert_eq!(snapshot.rev, latest.rev);
            assert_eq!(snapshot.bindings, std::slice::from_ref(&latest));
            assert!(snapshot.recent_changes.is_empty());
            assert!(hub.take_env_delta_for_channel(CHIEF, &w.room).is_none());
            assert!(hub
                .room_env_watches(CHIEF, Some(&w.room))
                .unwrap()
                .1
                .is_empty());
            assert!(w.pending(mgr).is_empty());
            let stale = write(key, true, json!([]), CasExpectation::Rev(old_rev));
            assert!(hub
                .room_env_set(&viewer, Some(&w.room), stale)
                .unwrap_err()
                .contains("Conflict"));
        };
        check(&mgr);
        w.close(mgr);
        let mgr = w.boot();
        check(&mgr);
        w.close(mgr);
    }

    #[test]
    fn reset_channel_invalid_retention_and_failed_update_are_atomic_but_absence_is_ok() {
        use crate::comms::env::RoomSetOpts;
        use cant_protocol::daemon::RoomBindingKind;

        let w = World::new(false, false);
        let mgr = w.boot();
        let viewer = previews::local_kea_id();
        let hub = &mgr.comms;
        post(&mgr, &w.room, "a draft").unwrap();
        w.hit(&mgr);
        for (name, kind) in [
            ("outline", RoomBindingKind::Value { value: json!([1]) }),
            (
                "render",
                RoomBindingKind::Fn {
                    language: "janet".into(),
                    source: "(lambda (state) state)".into(),
                    params: vec![],
                },
            ),
        ] {
            hub.room_env_set(
                CHILD,
                Some(&w.room),
                RoomSetOpts {
                    name: name.into(),
                    kind,
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
            )
            .unwrap();
        }
        let before = hub.room_env_snapshot(Some(&viewer), &w.room).unwrap();
        let events = hub.subscribe_env_updates();
        let reset = |key| mgr.reset_channel(&viewer, &w.room, Some(key));
        for invalid in [
            "outline",
            "scout/status",
            "room/",
            " room/outline",
            "room/*",
            "room/a/b",
            "room/render",
        ] {
            assert!(reset(invalid).is_err(), "{invalid}");
        }
        w.db()
            .execute_batch(
                "CREATE TRIGGER reject_retention BEFORE UPDATE ON room_env_bindings
                 BEGIN SELECT RAISE(IGNORE); END;",
            )
            .unwrap();
        assert!(reset("room/outline")
            .unwrap_err()
            .contains("retain room env binding"));
        assert_eq!(
            hub.room_env_snapshot(Some(&viewer), &w.room).unwrap(),
            before
        );
        let saved = stored(&mgr, &w.room);
        assert_eq!(saved.bindings, before.bindings);
        assert_eq!(saved.messages.len(), 1);
        assert!(mgr.has_session(CHILD));
        assert!(events.is_empty());

        // No fallback to the peer-local scout/status binding.
        reset("room/status").unwrap();
        let after = hub.room_env_snapshot(Some(&viewer), &w.room).unwrap();
        assert_eq!(after.rev, before.rev + 1);
        assert!(after.bindings.is_empty());
        assert!(stored(&mgr, &w.room).bindings.is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn hibernated_set_cwd_revokes_parked_runner_and_carried_pins() {
        use std::os::unix::fs::PermissionsExt;
        let w = World::new(false, false);
        fs::set_permissions(&w.dir, fs::Permissions::from_mode(0o700)).unwrap();
        let mgr = w.boot();
        mgr.daemon_socket.set(w.dir.join("fixture.sock")).unwrap();
        mgr.store.as_ref().unwrap().enable_janet().unwrap();
        let (_inbox, launch) = publish_pi(&mgr, CHIEF);
        let scope = w.managed(&mgr, CHIEF, &launch).unwrap();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        pins.set_for_test("fruit", json!("pear"));
        scope.set_parked(true);
        mgr.carry_pins(&scope, pins.clone());
        {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(CHIEF).unwrap();
            entry.runtime.take_live();
            entry.summary.status = SessionStatus::Hibernated;
        }
        assert!(scope.is_revoked() && scope.parked());
        assert_eq!(mgr.snapshot_pins(CHIEF), pins.snapshot());
        let other = tempfile::tempdir().unwrap();
        mgr.set_cwd(CHIEF, other.path().to_str().unwrap())
            .await
            .unwrap();
        assert!(scope.authority_revoked().is_cancelled());
        assert!(!scope.parked());
        assert!(mgr.snapshot_pins(CHIEF).is_empty());
        mgr.set_cwd(CHIEF, w.dir.to_str().unwrap()).await.unwrap();
        assert!(!scope.parked());
        assert!(mgr.snapshot_pins(CHIEF).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn janet_pi_detach_rejects_queued_forget_even_if_same_handle_reattaches() {
        use crate::store::checkpoints::{Load, Outcome, ResumeMeta, Save};
        use cant_protocol::runner::checkpoint::{Frontier, Offer};
        use std::os::unix::fs::PermissionsExt;
        let w = World::new(false, false);
        fs::set_permissions(w.fixture.dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mgr = w.boot();
        let store = mgr.store.as_ref().unwrap();
        store.enable_janet().unwrap();
        let (_first, first) = publish_pi(&mgr, CHIEF);
        let queued = w.managed(&mgr, CHIEF, &first).unwrap();
        let offer = Offer {
            version: 1,
            executable: [1; 32],
            stamp: [2; 32],
        };
        let Load::Empty(c) = store.load(&queued, offer).await.unwrap() else {
            panic!()
        };
        let flight = store.begin(&queued, &c, 1).await.unwrap();
        let save = Save::Image {
            offer,
            frontier: Frontier {
                attempt: 1,
                submission: 1,
                serial: 1,
            },
            meta: ResumeMeta {
                generation: 1,
                usage: None,
                reservations: vec![],
            },
            body: vec![1],
        };
        assert!(matches!(
            store.finish(&queued, flight, save).await.unwrap(),
            Outcome::Clean(_)
        ));
        let old = Arc::new(crate::capabilities::workspace::Pins::default());
        old.set_for_test("epoch", json!("old"));
        mgr.register_pins(CHIEF, &old, Some(&queued));
        assert_eq!(mgr.snapshot_pins(CHIEF), old.snapshot());
        assert!(mgr.finish_runtime(CHIEF, 1, RuntimeEnd::Error("synthetic exit".into())));
        // Detaching the writer does not explicitly unregister its live Pins Arc.
        assert!(mgr.snapshot_pins(CHIEF).is_empty());
        assert!(queued.is_revoked());
        timeout(Duration::from_secs(1), queued.revoked())
            .await
            .unwrap();
        assert!(w.managed(&mgr, CHIEF, &first).is_err());
        let (_second, second) = publish_pi(&mgr, CHIEF);
        assert!(w.managed(&mgr, CHIEF, &first).is_err());
        let replacement = w.managed(&mgr, CHIEF, &second).unwrap();
        assert!(!replacement.same_epoch(&queued));
        let fresh = Arc::new(crate::capabilities::workspace::Pins::default());
        fresh.set_for_test("epoch", json!("fresh"));
        mgr.register_pins(CHIEF, &fresh, Some(&replacement));
        mgr.register_pins(CHIEF, &old, Some(&queued));
        assert_eq!(mgr.snapshot_pins(CHIEF), fresh.snapshot());
        assert!(mgr.janet_ticket(&queued).is_err());
        assert!(store.load(&queued, offer).await.is_err());
        assert!(store.forget(&queued).await.is_err());
        assert!(matches!(
            store.load(&replacement, offer).await.unwrap(),
            Load::Clean(..)
        ));
        {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(CHIEF).unwrap();
            let original = entry.driver_handle_json.clone();
            entry.set_driver_handle(original.clone());
            assert!(!replacement.is_revoked());
            entry.set_driver_handle(None);
            entry.set_driver_handle(original);
        }
        assert!(replacement.is_revoked());
        assert!(w.managed(&mgr, CHIEF, &second).is_err());
        let (writer, third) = publish_pi(&mgr, CHIEF);
        let active = w.managed(&mgr, CHIEF, &third).unwrap();
        writer.stop.cancel();
        assert!(active.is_revoked());
        assert!(w.managed(&mgr, CHIEF, &third).is_err());
        let (_last, last) = publish_pi(&mgr, CHIEF);
        let removed = w.managed(&mgr, CHIEF, &last).unwrap();
        let entry = mgr
            .take_session(&mut mgr.inner.lock().unwrap(), CHIEF)
            .unwrap();
        assert!(removed.is_revoked());
        assert!(entry.runtime.active()); // finish_removal has not run yet
        mgr.finish_removal(entry);
        w.close(mgr);
    }

    #[tokio::test]
    async fn janet_stale_tail_cannot_take_new_delta_inbox_or_wake() {
        use std::os::unix::fs::PermissionsExt;
        let w = World::new(false, false);
        fs::set_permissions(w.fixture.dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mgr = w.boot();
        mgr.store.as_ref().unwrap().enable_janet().unwrap();
        let (_old, first) = publish_pi(&mgr, CHIEF);
        let stale = w.managed(&mgr, CHIEF, &first).unwrap();
        // Suspend the old reply immediately after the caller's last token check.
        assert!(!stale.is_revoked());
        mgr.reset_session(CHIEF).unwrap();
        let (_new, next) = publish_pi(&mgr, CHIEF);
        let current = w.managed(&mgr, CHIEF, &next).unwrap();
        w.hit(&mgr);
        mgr.jobs.push_notice(
            CHIEF.into(),
            cant_protocol::daemon::CompletionNotice {
                job_id: "marker".into(),
                kind: "script".into(),
                name: "demo".into(),
                status: "done".into(),
                notify: "active".into(),
                summary: "new result".into(),
                exit_code: Some(0),
                log_hint: None,
                revision: None,
                finished_at_ms: Some(1),
            },
        );
        mgr.comms
            .stage_jobs(CHIEF, Some(&w.room), &mgr.jobs)
            .unwrap();
        assert_eq!(w.pending(&mgr).len(), 1);
        assert_eq!(mgr.janet_suffix(&stale, CHIEF, CHIEF), [None, None]);
        assert!(mgr.jobs.drain_janet_inbox(CHIEF, &stale).is_empty());
        assert!(mgr.jobs.has_active_notice(CHIEF));
        assert_eq!(w.pending(&mgr).len(), 1);
        let [env, settled] = mgr.janet_suffix(&current, CHIEF, CHIEF);
        assert!(env.unwrap().contains("scout/status"));
        assert!(settled.unwrap().contains("marker"));
        assert!(w.pending(&mgr).is_empty());
        assert_eq!(mgr.janet_suffix(&current, CHIEF, CHIEF), [None, None]);
        w.close(mgr);
    }

    #[test]
    fn janet_pins_ignore_late_registration_after_reset_and_keep_ownerless_pins_local() {
        use crate::capabilities::workspace::Pins;
        use std::os::unix::fs::PermissionsExt;
        let w = World::new(false, false);
        fs::set_permissions(w.fixture.dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let mgr = w.boot();
        mgr.store.as_ref().unwrap().enable_janet().unwrap();
        let (_old, first) = publish_pi(&mgr, CHIEF);
        let old = Arc::new(Pins::default());
        old.set_for_test("epoch", json!("old"));
        let queued = w.managed(&mgr, CHIEF, &first).unwrap();
        mgr.register_pins(CHIEF, &old, Some(&queued));
        assert_eq!(mgr.snapshot_pins(CHIEF), old.snapshot());
        mgr.reset_session(CHIEF).unwrap();
        mgr.register_pins(CHIEF, &old, Some(&queued));
        assert!(mgr.snapshot_pins(CHIEF).is_empty());

        let fresh = Arc::new(Pins::default());
        fresh.set_for_test("epoch", json!("fresh"));
        let (_new, next) = publish_pi(&mgr, CHIEF);
        mgr.register_pins(CHIEF, &fresh, Some(&w.managed(&mgr, CHIEF, &next).unwrap()));
        mgr.register_pins(CHIEF, &old, Some(&queued));
        assert_eq!(mgr.snapshot_pins(CHIEF), fresh.snapshot());
        drop(fresh);
        assert!(mgr.snapshot_pins(CHIEF).is_empty());

        let visitor = mgr
            .checkpoint_scope(
                "janet",
                "visitor",
                "/workspace/demo",
                None,
                &Default::default(),
                &JanetObservation::Direct,
            )
            .unwrap();
        mgr.register_pins("visitor", &old, Some(&visitor));
        assert!(mgr.snapshot_pins("visitor").is_empty());
        assert_eq!(old.snapshot()["epoch"], json!("old"));
        w.close(mgr);
    }

    #[test]
    fn janet_managed_scope_requires_an_admitted_home_and_original_viewer_access() {
        use std::os::unix::fs::PermissionsExt;
        let w = World::new(false, false);
        fs::set_permissions(w.fixture.dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        w.db()
            .execute("UPDATE sessions SET channel_id=NULL WHERE id=?1", [CHILD])
            .unwrap();
        w.db()
            .execute(
                "UPDATE channels SET private=1, members_json=json_array(?1)",
                [CHIEF],
            )
            .unwrap();
        let mgr = w.boot();
        mgr.store.as_ref().unwrap().enable_janet().unwrap();
        let cwd = w.fixture.dir.path().to_str().unwrap();
        let capture = |id, alias, obs| {
            mgr.checkpoint_scope("janet", id, cwd, alias, &Default::default(), obs)
        };
        for sid in [
            CHIEF,
            CHILD,
            "sess_fern",
            "sess_orphan",
            "codex-demo",
            "mcp-123",
            "worker-demo",
            "pi-worker-demo",
        ] {
            assert!(capture(sid, None, &JanetObservation::Direct).is_err());
        }
        let (_chief, id) = publish_pi(&mgr, CHIEF);
        let managed = JanetObservation::Managed(id.clone());
        let owner = capture(CHIEF, None, &managed).unwrap();
        assert!(owner.is_managed());
        assert_eq!(owner.partition().channel(), Some(w.room.as_str()));
        assert!(capture(CHIEF, None, &JanetObservation::Direct).is_err());
        assert!(capture(CHIEF, Some(CHIEF), &managed).is_err());
        assert!(capture("codex-demo", Some(CHIEF), &managed).is_err());
        assert!(capture("visitor", None, &managed).is_err());
        assert!(mgr
            .checkpoint_scope(
                "janet",
                CHIEF,
                "/workspace/other",
                None,
                &Default::default(),
                &managed
            )
            .is_err());
        for sid in [CHILD, "sess_fern"] {
            let (_writer, other) = publish_pi(&mgr, sid);
            assert!(w.managed(&mgr, CHIEF, &other).is_err());
            // A parent is not a home; a home alone does not confer membership.
            assert!(w.managed(&mgr, sid, &other).is_err());
        }
        w.close(mgr);
    }

    #[tokio::test]
    async fn janet_reset_revokes_queued_live_and_cold_scopes_only_after_commit() {
        use crate::store::{
            checkpoints::{Load, Save},
            context::{FrameKind, NewContextFrame},
        };
        use cant_protocol::runner::checkpoint::Offer;
        use std::os::unix::fs::PermissionsExt;
        let offer = Offer {
            version: 1,
            executable: [2; 32],
            stamp: [1; 32],
        };
        for keep in [None, Some("room/outline")] {
            let w = World::new(false, false);
            fs::set_permissions(w.fixture.dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
            let mgr = w.boot();
            let store = mgr.store.as_ref().unwrap();
            store.enable_janet().unwrap();
            let viewer = previews::local_kea_id();
            w.publish_outline(&mgr);
            let cwd = w.fixture.dir.path().to_str().unwrap();
            mgr.comms.enable_repl_routes();
            let observed = || {
                let room = mgr
                    .comms
                    .list_channels(Some("guest"), false)
                    .into_iter()
                    .find(|r| r.id == w.room)
                    .unwrap();
                cant_protocol::daemon::ReplRoomRoute {
                    channel_id: room.id,
                    epoch: room.repl_route_epoch.unwrap(),
                }
            };
            let routed = |id, route: &cant_protocol::daemon::ReplRoomRoute| {
                mgr.checkpoint_scope(
                    "janet",
                    id,
                    cwd,
                    None,
                    &Default::default(),
                    &JanetObservation::Room(route.clone()),
                )
            };
            let before = observed();
            assert!(routed(CHIEF, &before).is_err());
            let guest = routed("guest", &before).unwrap();
            let unused = routed("unrelated", &before).unwrap();
            let Load::Empty(waiting) = store.load(&unused, offer).await.unwrap() else {
                panic!()
            };
            let Load::Empty(empty) = store.load(&guest, offer).await.unwrap() else {
                panic!()
            };
            let pending = store.begin(&guest, &empty, 1).await.unwrap();
            let (_chief, first) = publish_pi(&mgr, CHIEF);
            let direct = w.managed(&mgr, CHIEF, &first).unwrap();
            assert!(routed(CHIEF, &before).is_err());
            let Load::Empty(queued) = store.load(&direct, offer).await.unwrap() else {
                panic!()
            };
            let (_child, second) = publish_pi(&mgr, CHILD);
            let child = w.managed(&mgr, CHILD, &second).unwrap();
            let Load::Empty(c) = store.load(&child, offer).await.unwrap() else {
                panic!()
            };
            let late = store.begin(&child, &c, 1).await.unwrap();
            let unrelated = mgr
                .checkpoint_scope(
                    "janet",
                    "unrelated",
                    cwd,
                    None,
                    &Default::default(),
                    &JanetObservation::Direct,
                )
                .unwrap();
            let (_fern, fern) = publish_pi(&mgr, "sess_fern");
            for g in [
                w.managed(&mgr, "sess_fern", &fern).unwrap(),
                unrelated.clone(),
            ] {
                let Load::Empty(c) = store.load(&g, offer).await.unwrap() else {
                    panic!()
                };
                let flight = store.begin(&g, &c, 1).await.unwrap();
                store.finish(&g, flight, Save::Unavailable).await.unwrap();
            }
            let db = w.db();
            let count = || {
                db.query_row("SELECT count(*) FROM repl_checkpoints", [], |r| {
                    r.get::<_, usize>(0)
                })
                .unwrap()
            };
            db.execute_batch("CREATE TRIGGER reject_reset BEFORE DELETE ON repl_checkpoints BEGIN SELECT RAISE(IGNORE); END;").unwrap();
            assert!(mgr.reset_channel(&viewer, &w.room, keep).is_err());
            assert_eq!(count(), 4);
            assert!(!child.is_revoked() && !direct.is_revoked());
            assert!(direct.same_epoch(&w.managed(&mgr, CHIEF, &first).unwrap()));
            assert!(child.same_epoch(&w.managed(&mgr, CHILD, &second).unwrap()));
            assert!(guest.same_epoch(&routed("guest", &before).unwrap()));
            db.execute_batch("DROP TRIGGER reject_reset").unwrap();
            mgr.reset_channel(&viewer, &w.room, keep).unwrap();
            assert_eq!(
                stored(&mgr, &w.room).bindings.len(),
                usize::from(keep.is_some())
            );
            assert_eq!(count(), 1);
            assert!(direct.is_revoked() && child.is_revoked());
            assert!(guest.is_revoked() && unused.is_revoked());
            assert!(routed("first-arrival", &before).is_err());
            let next = observed();
            let replacement = routed("guest", &next).unwrap();
            let Load::Empty(fresh) = store.load(&replacement, offer).await.unwrap() else {
                panic!()
            };
            let _new_flight = store.begin(&replacement, &fresh, 1).await.unwrap();
            assert!(store
                .finish(&guest, pending, Save::Unavailable)
                .await
                .is_err());
            assert!(store.begin(&unused, &waiting, 1).await.is_err());
            store.forget(&replacement).await.unwrap();
            assert!(matches!(
                store.load(&unrelated, offer).await.unwrap(),
                Load::Lost(_)
            ));
            assert!(store.begin(&direct, &queued, 1).await.is_err());
            assert!(store.finish(&child, late, Save::Unavailable).await.is_err());
            store.send_janet_frame(
                &direct,
                Box::new(NewContextFrame {
                    session_id: CHIEF.into(),
                    channel_id: Some(w.room.clone()),
                    kind: FrameKind::ReplEval,
                    summary: None,
                    body: "stale".into(),
                    pinned: false,
                    refs: None,
                    created_at_ms: 2,
                }),
            );
            assert!(w.managed(&mgr, CHIEF, &first).is_err());
            let (_new, next) = publish_pi(&mgr, CHIEF);
            assert!(w.managed(&mgr, CHIEF, &first).is_err());
            let new = w.managed(&mgr, CHIEF, &next).unwrap();
            let Load::Empty(c) = store.load(&new, offer).await.unwrap() else {
                panic!()
            };
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM session_events WHERE in_context=1",
                    [],
                    |r| r.get::<_, usize>(0)
                )
                .unwrap(),
                0
            );
            let _flight = store.begin(&new, &c, 1).await.unwrap();
            mgr.reset_session(CHIEF).unwrap();
            assert!(new.is_revoked());
            assert_eq!(count(), 1);
            let (_last, last) = publish_pi(&mgr, CHIEF);
            let active = w.managed(&mgr, CHIEF, &last).unwrap();
            let ticket = mgr.janet_ticket(&active).unwrap();
            let (status, ack) = mgr.request_shutdown(Some(5000)).unwrap();
            assert!(matches!(
                status,
                cant_protocol::daemon::DaemonResponse::Draining { total: 1, .. }
            ));
            assert!(mgr.janet_ticket(&active).is_err());
            drop((ack, ticket));
            assert!(!mgr.wait_stopping().await);
            w.close(mgr);
        }
    }

    #[test]
    fn resetting_discarded_holds_persists_only_the_read_floor() {
        for whole_room in [false, true] {
            let w = World::new(true, false);
            let mgr = w.boot();
            post(&mgr, &w.room, "@chief wait").unwrap();
            assert_eq!(w.pending(&mgr).len(), 1);
            if whole_room {
                mgr.comms
                    .reset_channel(
                        "cli",
                        &w.room,
                        None,
                        &[],
                        &[CHIEF.into()],
                        SessionStatus::Hibernated,
                    )
                    .unwrap();
            } else {
                mgr.reset_session(CHIEF).unwrap();
            }
            assert!(w.pending(&mgr).is_empty());
            w.close(mgr);
            let mgr = w.boot();
            let row = stored(&mgr, &w.room).row;
            assert_eq!(row.read_cursors[CHIEF], 1);
            assert!(!row.notified_cursors.contains_key(CHIEF));
            w.close(mgr);
        }
    }

    #[test]
    fn discarded_room_hold_does_not_acknowledge_the_post() {
        let w = World::new(true, false);
        let mgr = w.boot();
        post(&mgr, &w.room, "@chief wait").unwrap();
        mgr.comms.leave_channel(CHIEF, &w.room).unwrap();
        let mut inbox = attach(&mgr, CHIEF);
        mgr.scan_pending();
        assert!(inbox.cmd_rx.try_recv().is_err());
        assert!(w.pending(&mgr).is_empty());
        assert!(!stored(&mgr, &w.room)
            .row
            .notified_cursors
            .contains_key(CHIEF));
        w.close(mgr);
    }

    #[test]
    fn room_receipts_follow_admission_not_push_reachability() {
        let w = World::new(true, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHILD);
        let _push = mgr.comms.acquire_push(CHILD, None);
        let _quiet = mgr.comms.acquire_push("sess_fern", None);
        let sent = post(&mgr, &w.room, "@chief @scout review").unwrap();
        let report = |id: &str| sent.deliveries.iter().find(|r| r.peer == id).unwrap();
        assert_eq!(
            report(CHILD).delivery,
            DeliveryOutcome::Managed(TurnDisposition::Persisted)
        );
        assert_eq!(
            report(CHIEF).delivery,
            DeliveryOutcome::Managed(TurnDisposition::Deferred {
                reason: DeferReason::InterruptedHold,
                persisted: true
            })
        );
        assert_eq!(
            report("sess_fern").delivery,
            DeliveryOutcome::Managed(TurnDisposition::NotAddressed {
                reason: NotAddressedReason::NotMentioned
            })
        );
        assert!(sent
            .deliveries
            .iter()
            .all(|r| r.status == r.delivery.status()));
        let key = queued_key(&mgr, &mut inbox);
        assert!(!stored(&mgr, &w.room)
            .row
            .notified_cursors
            .contains_key(CHILD));
        mgr.begin_coordination(&key, 1).unwrap().unwrap();
        let cursors = stored(&mgr, &w.room).row.notified_cursors;
        assert_eq!(cursors[CHILD], 1);
        assert!(!cursors.contains_key(CHIEF));
        assert!(!cursors.contains_key("sess_fern"));
        let mut chief = attach(&mgr, CHIEF);
        let tx = mgr.inner.lock().unwrap().sessions[CHIEF]
            .runtime
            .commands()
            .unwrap();
        let full = tx.try_reserve_many(tx.max_capacity()).unwrap();
        mgr.scan_pending();
        assert!(!stored(&mgr, &w.room)
            .row
            .notified_cursors
            .contains_key(CHIEF));
        drop(full);
        mgr.scan_pending();
        let key = queued_key(&mgr, &mut chief);
        mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert_eq!(stored(&mgr, &w.room).row.notified_cursors[CHIEF], 1);
        w.close(mgr);
    }

    #[test]
    fn claim_fences_reset_and_stale_completion_before_driver_io() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        w.watch(&mgr, true);
        w.hit(&mgr);
        let key = queued_key(&mgr, &mut inbox);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(mgr.reset_session(CHIEF).unwrap_err().contains("running"));
        for keep in [None, Some("room/outline")] {
            assert!(mgr
                .reset_channel(&previews::local_kea_id(), &w.room, keep)
                .unwrap_err()
                .contains("busy"));
        }
        let room = |stamp| TurnStamp {
            audience: TurnAudience::Room,
            ..stamp
        };
        let current = stamp(1, claim.seq);
        mgr.publish_progress(CHIEF, room(current), " (no reply) ".into(), None);
        mgr.publish_progress(
            CHIEF,
            TurnStamp {
                audience: TurnAudience::Direct,
                ..current
            },
            "private".into(),
            None,
        );
        for stale in [stamp(0, claim.seq), stamp(1, claim.seq + 1)] {
            mgr.publish_progress(CHIEF, room(stale), "stale".into(), None);
            assert!(mgr
                .finalize_turn(CHIEF, stale, completed("stale"), |_, _| panic!(
                    "stale post"
                ))
                .is_err());
        }
        let stored: (String, u64) = w
            .db()
            .query_row(
                "SELECT status,in_flight_turn_seq FROM sessions WHERE id=?1",
                [CHIEF],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("running".into(), claim.seq));
        mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed("ok"), |_, _| {
            Vec::new()
        })
        .unwrap();
        mgr.reset_session(CHIEF).unwrap();
        mgr.publish_progress(CHIEF, room(current), "late".into(), None);
        w.no_chat(&mgr);
        w.close(mgr);
    }

    #[test]
    fn zero_row_insert_and_sequence_update_cannot_consume_notice() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        w.watch(&mgr, true);
        w.hit(&mgr);
        let conn = w.db();
        for op in [
            "INSERT ON session_events",
            "UPDATE OF next_turn_seq ON sessions",
            "UPDATE OF in_flight_turn_seq ON sessions",
        ] {
            conn.execute_batch(&format!(
                "CREATE TRIGGER ignore_write BEFORE {op} BEGIN SELECT RAISE(IGNORE); END;"
            ))
            .unwrap();
            let key = queued_key(&mgr, &mut inbox);
            assert!(mgr.begin_coordination(&key, 1).is_err());
            assert_eq!(w.pending(&mgr).len(), 1);
            let count: u64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM session_events WHERE event_kind='turn'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(count, 0);
            assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
            conn.execute_batch("DROP TRIGGER ignore_write;").unwrap();
        }
        w.close(mgr);
    }

    #[test]
    fn closed_home_gc_cannot_poison_live_room_writes() {
        let mut w = World::new(false, false);
        w.cfg.closed_room_ttl_days = 1;
        let mgr = w.boot();
        let hub = &mgr.comms;
        let other = hub
            .open_channel(
                "cli",
                w.fixture.dir.path(),
                OpenChannelOpts {
                    name: Some("grove".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let watch = |once| {
            hub.room_env_watch(
                CHIEF,
                Some(&other),
                "*",
                RoomWatchFilter::AnyChange,
                once,
                None,
            )
        };
        watch(false).unwrap();
        publish_binding(hub, &other, "cli", "first");
        watch(true).unwrap();
        assert_eq!(hub.pending_notices().len(), 1);
        hub.close_channel("cli", &w.room, None).unwrap();
        assert!(hub.pending_notices().is_empty());
        assert!(watch(true).is_err());
        assert!(hub
            .room_env_watches("cli", Some(&other))
            .unwrap()
            .1
            .is_empty());
        let conn = w.db();
        conn.execute("UPDATE channels SET updated_at=1 WHERE id=?1", [&w.room])
            .unwrap();
        let report = mgr.store.as_ref().unwrap().run_gc(false).unwrap();
        assert_eq!(report.expired_closed_rooms, 1);
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get::<_, u64>(0))
                .unwrap(),
            0
        );
        publish_binding(hub, &other, "cli", "second");
        assert_eq!(
            hub.room_env_snapshot(Some("cli"), &other)
                .unwrap()
                .bindings
                .len(),
            2
        );
        w.close(mgr);
    }

    #[test]
    fn failed_handoff_rolls_back_release_and_assistant_then_recovers_on_boot() {
        for end in [
            completed("silent result"),
            TurnEnd::Failed("transport error".into()),
        ] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let _inbox = attach(&mgr, CHILD);
            let seq = mgr
                .begin_prompt(CHILD, 1, "task", TurnAudience::Coordination)
                .unwrap()
                .unwrap();
            let mut turn = stamp(1, seq);
            turn.before = mgr.snapshot_child_room_rev(CHILD, &w.room);
            let mut rx = mgr.subscribe_events();
            let conn = w.db();
            conn.execute_batch(FAIL_HANDOFF).unwrap();
            assert!(mgr
                .finalize_turn(CHILD, turn, end, |_, _| Vec::new())
                .is_err());
            assert!(rx.try_recv().is_err());
            assert!(w.pending(&mgr).is_empty());
            assert!(mgr.reset_session(CHILD).is_err());
            assert_eq!(mgr.session_history(CHILD).unwrap().1.len(), 1);
            conn.execute_batch("DROP TRIGGER fail_handoff;").unwrap();
            w.close(mgr);
            let mgr = w.boot();
            let (summary, turns) = mgr.session_history(CHILD).unwrap();
            assert_eq!(turns.len(), 1);
            assert_eq!(summary.interrupted_turn_seq, Some(seq));
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn failed_handoff_is_visible_and_reset_cannot_resurrect_old_result() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        let conn = w.db();
        conn.execute_batch(FAIL_HANDOFF).unwrap();
        mgr.prompt(CHILD, "task".into()).await.unwrap();
        let summary = wait_for_status(&mut rx, CHILD, SessionStatus::Interrupted).await;
        assert!(summary.last_error.unwrap().contains("handoff"));
        assert_eq!(summary.interrupted_turn_seq, Some(1));
        mgr.reset_session(CHILD).unwrap();
        conn.execute_batch("DROP TRIGGER fail_handoff;").unwrap();
        let mut old = stamp(1, 1);
        old.before = Some(0);
        assert!(mgr
            .finalize_turn(CHILD, old, completed("old result"), |_, _| Vec::new())
            .is_err());
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[test]
    fn recovery_aggregate_prunes_departed_children_without_losing_siblings() {
        let w = World::new(false, true);
        let mgr = w.boot();
        w.stage_recovery(&mgr);
        mgr.comms.leave_channel(CHILD, &w.room).unwrap();
        let pending = w.pending(&mgr);
        let Coordination::Recovered { children, .. } = &pending[0].1 else {
            panic!("expected recovery")
        };
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].id, "sess_fern");
        mgr.remove_session("sess_fern").unwrap();
        assert!(w.pending(&mgr).is_empty());
        assert!(mgr.comms.pending_notices().is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn new_boot_interruption_merges_unclaimed_prior_attempt_into_one_turn() {
        let w = World::new(false, true);
        let conn = w.db();
        conn.execute(
            "UPDATE sessions SET status='hibernated',in_flight_turn_seq=NULL WHERE id='sess_fern'",
            [],
        )
        .unwrap();
        let mgr = w.boot();
        w.stage_recovery(&mgr); // crash before the writer is launched
        w.close(mgr);
        conn.execute(
            "UPDATE sessions SET status='running',in_flight_turn_seq=1 WHERE id='sess_fern'",
            [],
        )
        .unwrap();
        let mgr = w.boot();
        assert_eq!(mgr.boot_candidates.lock().unwrap().len(), 1);
        let mut rx = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.start_boot_recovery(CancellationToken::new());
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        let turns = mgr.session_history(CHIEF).unwrap().1;
        assert_eq!(turns.len(), 2);
        assert!(turns[0].text.contains("@scout") && turns[0].text.contains("@fern"));
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn addressed_input_across_recovery_and_detach_is_held_once() {
        let w = World::new(true, true);
        let mgr = w.boot();
        let mut rx = mgr.subscribe_events();
        let key = w.stage_recovery(&mgr);
        post(&mgr, &w.room, "@chief first").unwrap();
        mgr.wake_session_locked(&mgr.gate(), CHIEF, WakeIntent::Recovery(&key))
            .unwrap();
        post(&mgr, &w.room, "@chief second").unwrap();
        // Clean recovery transitions to Idle and promotes held inputs in FIFO order.
        for _ in 0..3 {
            wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        }
        post(&mgr, &w.room, "@chief third").unwrap();
        wait_for_status(&mut rx, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut rx, CHIEF, SessionStatus::Idle).await;
        assert!(w.pending(&mgr).is_empty());
        let (summary, turns) = mgr.session_history(CHIEF).unwrap();
        assert_eq!(summary.interrupted_turn_seq, None);
        assert!(summary.last_error.is_none());
        let addressed: Vec<_> = turns
            .iter()
            .filter(|t| t.role == "user" && t.text.contains("@chief "))
            .map(|t| t.text.as_str())
            .collect();
        assert_eq!(addressed.len(), 3);
        assert!(addressed[0].ends_with("@chief first"));
        assert!(addressed[1].ends_with("@chief second"));
        assert!(addressed[2].ends_with("@chief third"));
        w.close(mgr);
    }

    fn revoke(mgr: &SessionManager, action: &str, room: &str) -> Result<(), String> {
        match action {
            "stop" => mgr.stop_session(CHIEF),
            "remove" => mgr.remove_session(CHIEF),
            "leave" => mgr.comms.leave_channel(CHIEF, room).map(|_| ()),
            _ => unreachable!(),
        }
    }

    #[test]
    fn revocation_failure_preserves_membership_watch_inbox_and_session() {
        for (action, trigger) in [
            ("stop", "UPDATE OF status ON sessions"),
            ("remove", "DELETE ON sessions"),
            ("leave", "DELETE ON coordination"),
            ("leave", "DELETE ON room_env_watches"),
            ("stop", "DELETE ON room_env_watches"),
            ("remove", "DELETE ON room_env_watches"),
        ] {
            let w = World::new(false, false);
            let mgr = w.boot();
            w.watch(&mgr, false);
            post(&mgr, &w.room, "@chief pending").unwrap();
            let db = w.db();
            let rejection = if action == "leave" || trigger.ends_with("room_env_watches") {
                "IGNORE"
            } else {
                "ABORT,'rejected'"
            };
            db.execute_batch(&format!("CREATE TRIGGER reject_revoke BEFORE {trigger} BEGIN SELECT RAISE({rejection}); END;")).unwrap();
            assert!(revoke(&mgr, action, &w.room)
                .unwrap_err()
                .contains("rejected"));
            assert_eq!(
                mgr.session_history(CHIEF).unwrap().0.status,
                SessionStatus::Hibernated
            );
            assert!(mgr.comms.authorized_members(&w.room, &[CHIEF]));
            assert_eq!(mgr.comms.pending_notices().len(), 1);
            assert_eq!(
                mgr.comms
                    .room_env_watches(CHIEF, Some(&w.room))
                    .unwrap()
                    .1
                    .len(),
                1
            );
            let stored = stored(&mgr, &w.room);
            assert!(stored.row.members.contains(CHIEF));
            assert_eq!(stored.pending.len(), 1);
            assert_eq!(stored.watches.len(), 1);
            w.close(mgr);
        }
    }

    #[test]
    fn acknowledged_revocation_survives_abrupt_process_exit() {
        const ACTION: &str = "TEST_ABRUPT_REVOCATION";
        if let Ok(action) = std::env::var(ACTION) {
            let cfg = PersistenceConfig {
                data_dir: Some(std::env::current_dir().unwrap()),
                ..Default::default()
            };
            let store = Arc::new(StateStore::open(&cfg).unwrap().0);
            let hub = Arc::new(CommsHub::with_store(store.clone()));
            let mgr = SessionManager::with_store(hub, Default::default(), store);
            let room = mgr.session_history(CHIEF).unwrap().0.channel_id.unwrap();
            revoke(&mgr, &action, &room).unwrap();
            // No actor shutdown, checkpoint or destructor after acknowledgment.
            std::process::exit(42);
        }
        for action in ["stop", "remove", "leave"] {
            let w = World::new(false, false);
            let mgr = w.boot();
            w.watch(&mgr, false);
            post(&mgr, &w.room, "@chief room task").unwrap();
            mgr.comms
                .stage_prompt(CHIEF, Some(&w.room), "task".into())
                .unwrap();
            w.close(mgr);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "sessions::tests::coordination::acknowledged_revocation_survives_abrupt_process_exit"])
                .current_dir(w.fixture.dir.path()).env(ACTION,action).status().unwrap();
            assert_eq!(status.code(), Some(42));
            let mgr = w.boot();
            mgr.scan_pending();
            assert!(mgr.comms.pending_notices().is_empty());
            assert!(!mgr.comms.authorized_members(&w.room, &[CHIEF]));
            assert!(stored(&mgr, &w.room).watches.is_empty());
            match action {
                "stop" => assert_eq!(
                    mgr.session_history(CHIEF).unwrap().0.status,
                    SessionStatus::Stopped
                ),
                "remove" => assert!(!mgr.has_session(CHIEF)),
                _ => assert_eq!(
                    mgr.session_history(CHIEF).unwrap().0.status,
                    SessionStatus::Hibernated
                ),
            }
            w.close(mgr);
        }
    }

    #[test]
    fn fallback_requires_current_child_owned_notification_after_turn_start() {
        for case in ["other writer", "rename", "overwrite", "unwatch"] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let hub = &mgr.comms;
            let watch = hub
                .room_env_watch(
                    CHIEF,
                    Some(&w.room),
                    "*",
                    RoomWatchFilter::AnyChange,
                    false,
                    None,
                )
                .unwrap()
                .1;
            if case == "rename" {
                w.hit(&mgr);
                mgr.rename_session(CHILD, "walker").unwrap();
            }
            let _child = attach(&mgr, CHILD);
            let turn = begin_child(&mgr, &w.room);
            match case {
                "other writer" => {
                    let room = hub
                        .open_channel(
                            "guest",
                            w.fixture.dir.path(),
                            OpenChannelOpts {
                                name: Some("grove".into()),
                                ..Default::default()
                            },
                        )
                        .unwrap()
                        .channel
                        .id;
                    hub.claim_handle(
                        "guest",
                        w.fixture.dir.path(),
                        "scout",
                        HandleScope::Room(&room),
                    )
                    .unwrap();
                    assert_eq!(
                        publish_binding(hub, &w.room, "guest", "status"),
                        "scout/status"
                    );
                }
                "rename" => {
                    mgr.rename_session(CHILD, "scout").unwrap();
                }
                "overwrite" => {
                    w.hit(&mgr);
                    publish_binding(hub, &w.room, CHILD, "notes");
                    let pending = w.pending(&mgr);
                    assert_eq!(pending.len(), 1);
                    assert!(
                        matches!(&pending[0].1, Coordination::Watch{change,..} if change.key == "scout/notes")
                    );
                }
                _ => {
                    w.hit(&mgr);
                    hub.room_env_unwatch(CHIEF, Some(&w.room), &watch.id)
                        .unwrap();
                    assert!(w.pending(&mgr).is_empty());
                }
            }
            mgr.finalize_turn(CHILD, turn, completed("finished"), |_, _| Vec::new())
                .unwrap();
            assert!(
                w.pending(&mgr)
                    .iter()
                    .any(|(_, n)| matches!(n, Coordination::ChildEnded { .. })),
                "{case}"
            );
            w.close(mgr);
        }
    }

    #[test]
    fn overflow_rechecks_a_batch_reserved_between_select_polls() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                for n in 0..=SESSION_INBOX_CAPACITY {
                    post(&mgr, &w.room, &format!("@chief task {n}")).unwrap();
                }
                barrier.wait();
            });
            assert!(inbox.cmd_rx.try_recv().is_err()); // first branch polled empty
            barrier.wait();
            barrier.wait();
            for seq in 1..=SESSION_INBOX_CAPACITY + 1 {
                let command = mgr
                    .take_overflow(CHIEF, 1, &mut inbox.cmd_rx)
                    .unwrap()
                    .command;
                assert!(
                    matches!(command,SessionCommand::Coordinate(k) if k.cause==format!("room:{seq}"))
                );
            }
        });
        w.close(mgr);
    }

    #[test]
    fn silent_quit_never_wakes_after_one_shot_rewrite_or_legacy_restart() {
        for claimed in [false, true] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let mut parent = attach(&mgr, CHIEF);
            let _child = attach(&mgr, CHILD);
            let turn = begin_child(&mgr, &w.room);
            w.watch(&mgr, true);
            w.hit(&mgr);
            let key = queued_key(&mgr, &mut parent);
            for early in [true, false] {
                if claimed == early {
                    let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                    assert!(claim.prompt.contains("[room-watch"));
                    mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| vec![])
                        .unwrap();
                }
                if early {
                    w.hit(&mgr);
                    mgr.finalize_turn(CHILD, turn, completed(""), |_, _| vec![])
                        .unwrap();
                    let quit = begin_child(&mgr, &w.room);
                    mgr.finalize_turn(CHILD, quit, completed(" (no reply) "), |_, _| vec![])
                        .unwrap();
                }
            }
            assert!(w.pending(&mgr).is_empty());
            w.close(mgr);
            let payload = json!({"ChildEnded":{"child_id":CHILD,"turn_seq":9,"handle":"scout","failed":false,"excerpt":"(no reply)"}});
            w.db().execute("INSERT INTO coordination(channel_id,recipient,cause,revision,payload,child_id,wake_eligible,queue_order) VALUES (?1,?2,'child:sess_scout:9',9,?3,?4,1,99)", (&w.room, CHIEF,payload.to_string(),CHILD)).unwrap();
            let mgr = w.boot();
            let mut parent = attach(&mgr, CHIEF);
            let key = queued_key(&mgr, &mut parent);
            assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
            assert!(w.pending(&mgr).is_empty());
            w.close(mgr);
        }
    }

    #[test]
    fn watched_status_suppresses_distinct_idle_final_but_keeps_errors() {
        for claimed in [false, true] {
            for failed in [false, true] {
                let w = World::new(false, false);
                let mgr = w.boot();
                let _child = attach(&mgr, CHILD);
                let mut parent = attach(&mgr, CHIEF);
                let turn = begin_child(&mgr, &w.room);
                w.watch(&mgr, true);
                w.hit(&mgr);
                let watch = queued_key(&mgr, &mut parent);
                if claimed {
                    let claim = mgr.begin_coordination(&watch, 1).unwrap().unwrap();
                    mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| vec![])
                        .unwrap();
                }
                let end = if failed {
                    TurnEnd::Failed("missing source".into())
                } else {
                    completed("## Done\n\nUpdated 3 files and verified all tests pass.")
                };
                mgr.finalize_turn(CHILD, turn, end, |_, _| vec![]).unwrap();
                if failed {
                    let key = if claimed {
                        queued_key(&mgr, &mut parent)
                    } else {
                        watch
                    };
                    let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                    assert_eq!(claim.prompt.contains("[room-watch"), !claimed);
                    assert!(claim.prompt.contains("(error)]: missing source"));
                } else if claimed {
                    assert!(
                        w.pending(&mgr).is_empty(),
                        "already-claimed watch must suppress duplicate idle handoff"
                    );
                } else {
                    let claim = mgr.begin_coordination(&watch, 1).unwrap().unwrap();
                    assert!(claim.prompt.contains("[room-watch"));
                    assert!(
                        !claim.prompt.contains("[peer-turn-ended"),
                        "pending watch must suppress duplicate idle handoff: {}",
                        claim.prompt
                    );
                }
                assert!(w.pending(&mgr).is_empty());
                w.close(mgr);
            }
        }
    }

    #[test]
    fn matching_status_snapshot_survives_overwrite_even_when_claimed_before_final() {
        for claimed in [false, true] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let _child = attach(&mgr, CHILD);
            let mut parent = attach(&mgr, CHIEF);
            let turn = begin_child(&mgr, &w.room);
            w.watch(&mgr, true);
            let question = "Which source file?";
            mgr.comms
                .room_env_set(
                    CHILD,
                    Some(&w.room),
                    crate::comms::env::RoomSetOpts {
                        name: "status".into(),
                        kind: cant_protocol::daemon::RoomBindingKind::Value {
                            value: json!({"status":"question","summary":question}),
                        },
                        shared: false,
                        expectation: CasExpectation::Any,
                        doc: None,
                    },
                )
                .unwrap();
            if claimed {
                let key = queued_key(&mgr, &mut parent);
                let watch = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(watch.prompt.contains(question));
                mgr.finalize_turn(CHIEF, stamp(1, watch.seq), completed(""), |_, _| vec![])
                    .unwrap();
            }
            mgr.finalize_turn(CHILD, turn, completed(question), |_, _| vec![])
                .unwrap();
            w.hit(&mgr);
            assert_eq!(w.pending(&mgr).len(), usize::from(!claimed));
            w.close(mgr);
            let mgr = w.boot();
            if !claimed {
                let mut parent = attach(&mgr, CHIEF);
                let key = queued_key(&mgr, &mut parent);
                let watch = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(watch.prompt.contains("question · Which source file?"));
                assert!(!watch.prompt.contains("finished"));
            }
            assert!(w.pending(&mgr).is_empty());
            w.close(mgr);
        }
    }

    #[test]
    fn report_pressure_keeps_recent_errors_and_latest_with_history_pointers() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _child = attach(&mgr, CHILD);
        for index in 0..32 {
            let turn = begin_child(&mgr, &w.room);
            let mut end = completed(&format!("update-{index} {}", "界".repeat(2048)));
            if let TurnEnd::Complete { error, .. } = &mut end {
                if index < 10 {
                    *error = Some(format!("problem-{index}"));
                }
            }
            mgr.finalize_turn(CHILD, turn, end, |_, _| vec![]).unwrap();
        }
        let rows = w.pending(&mgr);
        assert_eq!(rows.len(), 1);
        assert!(serde_json::to_vec(&rows[0].1).unwrap().len() < 12 * 1024);
        w.close(mgr);
        let mgr = w.boot();
        let mut parent = attach(&mgr, CHIEF);
        let key = queued_key(&mgr, &mut parent);
        let prompt = mgr.begin_coordination(&key, 1).unwrap().unwrap().prompt;
        assert_eq!(prompt.matches("[peer-turn-ended").count(), 8);
        assert!(prompt.contains("24 earlier reports omitted (3 errors)"));
        assert!(prompt.contains("(error)]: problem-9") && prompt.contains("(idle)]: update-31"));
        assert!(
            prompt.contains(&format!("session history {CHILD}, turn")) && prompt.len() < 12 * 1024
        );
        w.close(mgr);
    }

    #[test]
    fn stopping_child_revokes_linked_failure_but_leaves_watch_after_restart() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _child = attach(&mgr, CHILD);
        let turn = begin_child(&mgr, &w.room);
        w.watch(&mgr, true);
        w.hit(&mgr);
        mgr.finalize_turn(
            CHILD,
            turn,
            TurnEnd::Failed("private failure".into()),
            |_, _| vec![],
        )
        .unwrap();
        assert_eq!(w.pending(&mgr).len(), 2);
        mgr.stop_session(CHILD).unwrap();
        assert_eq!(w.pending(&mgr).len(), 1);
        w.close(mgr);
        let mgr = w.boot();
        let mut parent = attach(&mgr, CHIEF);
        let key = queued_key(&mgr, &mut parent);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.contains("[room-watch"));
        assert!(!claim.prompt.contains("private failure"));
        assert!(w.pending(&mgr).is_empty());
        w.close(mgr);
    }

    #[test]
    fn coalesced_reports_survive_reboot_with_full_text_and_per_turn_attribution() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _parent = attach(&mgr, CHIEF);
        let _child = attach(&mgr, CHILD);
        let busy = mgr
            .begin_prompt(CHIEF, 1, "busy", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        let blocker = format!("{}: missing input", "x".repeat(512));
        let mut failure = completed("");
        if let TurnEnd::Complete { error, .. } = &mut failure {
            *error = Some(blocker.clone());
        }
        for end in [
            completed("Which file?"),
            failure,
            completed("New result"),
            completed(""),
        ] {
            let turn = begin_child(&mgr, &w.room);
            mgr.finalize_turn(CHILD, turn, end, |_, _| vec![]).unwrap();
            assert_eq!(w.pending(&mgr).len(), 1);
        }
        mgr.finalize_turn(CHIEF, stamp(1, busy), completed(""), |_, _| vec![])
            .unwrap();
        w.close(mgr);
        let mgr = w.boot();
        let mut parent = attach(&mgr, CHIEF);
        let key = queued_key(&mgr, &mut parent);
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.contains("(idle)]: Which file?"));
        assert!(claim.prompt.contains(&format!("(error)]: {blocker}")));
        assert!(claim.prompt.contains("(idle)]: New result"));
        assert!(!claim.prompt.contains("(no reply)"));
        w.close(mgr);
    }

    #[tokio::test]
    async fn soft_quota_fences_exact_threshold_and_accepted_drop_with_reserved_work() {
        const QUOTA: &str = r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"version":"1"}}}'
read -r new
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-1"}}'
read -r first
while [ ! -f release ]; do sleep 0.01; done
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"usage_update","model":"alpha","used":170000,"size":200000}}}'
if [ -f drop ]; then
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"usage_update","used":25000,"size":200000}}}'
fi
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Individual quota reached."}}}}'
echo '{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn"}}'
if [ -f drop ]; then
    read -r switch
    echo '{"jsonrpc":"2.0","id":11,"result":{"configOptions":[{"id":"model","currentValue":"beta"}]}}'
fi
"#;
        for (drop, manual) in [(false, false), (false, true), (true, false), (true, true)] {
            let w = World::new(false, false);
            let cwd = w.fixture.dir.path();
            if drop {
                fs::write(cwd.join("drop"), "").unwrap();
            }
            fs::write(&w.fixture.script, format!("{QUOTA}{REPLY}")).unwrap();
            let mgr = w.boot();
            mgr.set_context_config_override(Some(crate::config::ContextConfig {
                auto_rotate_percent: Some(80),
                ..Default::default()
            }));
            let mut events = mgr.subscribe_events();
            mgr.wake_session(CHIEF, false).await.unwrap();
            wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
            mgr.prompt(CHIEF, "busy".into()).await.unwrap();
            wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
            if manual {
                let cp = mgr
                    .materialize_auto_checkpoint(CHIEF, Some(&w.room))
                    .unwrap();
                assert!(mgr.schedule_rotation(CHIEF, cp.id).unwrap());
            }
            mgr.prompt(CHIEF, "reserved".into()).await.unwrap();
            let reserved = || {
                mgr.inner.lock().unwrap().sessions[CHIEF]
                    .runtime
                    .live
                    .as_ref()
                    .unwrap()
                    .queued
                    .len()
            };
            assert_eq!(reserved(), 1);
            let job = settle(&mgr, cwd, CHIEF, 0).await;
            fs::write(cwd.join("release"), "").unwrap();
            let paused = wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
            assert!(paused.last_error.unwrap().contains("coordination paused"));
            assert_eq!(paused.auto_rotate_percent, Some(80));
            let usage = paused.context_usage.unwrap();
            if drop {
                assert_eq!(usage.used_tokens, 25_000);
                assert_eq!(usage.effective_window().get(), 170_000);
            } else {
                assert!(usage.percent() >= 80.0);
            }
            // Wait until the old reservation has actually been dequeued, not just until Idle.
            timeout(Duration::from_secs(5), async {
                while reserved() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            mgr.scan_pending();
            assert!(mgr.coordination_paused(CHIEF));
            assert!(mgr.jobs.has_active_notice(CHIEF));
            assert!(mgr.active_checkpoint_for_session(CHIEF).is_none());
            assert!(mgr.take_pending_rotation(CHIEF).is_none());
            assert_eq!(w.pending(&mgr).len(), 1);
            while let Ok((_, event)) = events.try_recv() {
                assert!(
                    !matches!(event, DaemonEvent::SessionUpdated { .. }),
                    "unexpected second state publication"
                );
            }
            if drop {
                let (switched, mode) = mgr
                    .set_runtime_with_options(CHIEF, None, "beta", true)
                    .await
                    .unwrap();
                assert_eq!(mode, ModelSwitchMode::InPlace);
                assert!(switched.context_usage.is_none());
            } else {
                mgr.wake_session(CHIEF, false).await.unwrap();
            }
            for _ in 0..2 {
                wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
                wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
            }
            let turns = mgr.session_history(CHIEF).unwrap().1;
            assert_eq!(turns.len(), 6);
            assert_eq!(turns[2].text, "reserved");
            assert!(turns[4].text.contains(&job.job_id));
            assert!(!mgr.jobs.has_active_notice(CHIEF) && w.pending(&mgr).is_empty());
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn quota_cancels_rotation_reservation_and_blocks_internal_resume() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let mut inbox = attach(&mgr, CHIEF);
        let seq = mgr
            .begin_prompt(CHIEF, 1, "prepare rotation", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        let cp = mgr
            .materialize_auto_checkpoint(CHIEF, Some(&w.room))
            .unwrap();
        assert!(mgr.schedule_rotation(CHIEF, cp.id.clone()).unwrap());
        mgr.comms
            .stage_prompt(CHIEF, Some(&w.room), "deferred".into())
            .unwrap();
        let key = queued_key(&mgr, &mut inbox);
        mgr.finalize_turn(
            CHIEF,
            stamp(1, seq),
            completed("⚠ Individual quota reached."),
            |_, _| vec![],
        )
        .unwrap();
        assert!(mgr.take_pending_rotation(CHIEF).is_none());
        assert!(!mgr.schedule_rotation(CHIEF, cp.id).unwrap());
        let pending: Option<String> = w
            .db()
            .query_row(
                "SELECT pending_rotation_cp_id FROM sessions WHERE id=?1",
                [CHIEF],
                |row| row.get(0),
            )
            .unwrap();
        assert!(pending.is_none());
        assert!(mgr
            .resume_locked(CHIEF, WakeIntent::Internal, None)
            .is_err());
        assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
        assert_eq!(w.pending(&mgr).len(), 1);
        mgr.wake_session(CHIEF, false).await.unwrap();
        let key = queued_key(&mgr, &mut inbox);
        assert_eq!(
            mgr.begin_coordination(&key, 1).unwrap().unwrap().prompt,
            "deferred"
        );
        w.close(mgr);
    }

    #[tokio::test]
    async fn codex_typed_quota_and_wrapped_turn_failures_pause_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let script = r#"set -eu
read -r init
echo '{"id":1,"result":{"serverInfo":{"name":"demo"}}}'
read -r initialized
read -r thread
echo '{"id":2,"result":{"thread":{"id":"demo"}}}'
read -r turn
echo '{"id":3,"result":{"turn":{"id":"one"}}}'
echo '{"method":"turn/completed","params":{"threadId":"demo","turn":{"id":"one","status":"failed","error":{"message":"You’ve hit your usage limit"}}}}'
read -r turn
echo '{"id":4,"result":{"turn":{"id":"two"}}}'
echo '{"method":"error","params":{"threadId":"demo","turnId":"two","willRetry":false,"error":{"message":"Try again later","codexErrorInfo":"usageLimitExceeded"}}}'
exec sleep 10"#;
        let mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                codex: crate::sessions::codex_app::CodexLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script.into(), "codex".into()],
                },
                ..Default::default()
            },
        ));
        mgr.set_config_path_override(Some(dir.path().join("config.json")));
        let mut events = mgr.subscribe_events();
        let sid = mgr
            .start_session(StartSessionOpts {
                driver: "codex".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap()
            .id;
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        for prompt in ["one", "two"] {
            mgr.prompt(&sid, prompt.into()).await.unwrap();
            wait_for_status(&mut events, &sid, SessionStatus::Running).await;
            let idle = wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
            assert!(idle.last_error.unwrap().contains("coordination paused"));
            assert!(mgr.coordination_paused(&sid));
            mgr.wake_session(&sid, false).await.unwrap();
        }
        mgr.shutdown_all();
    }

    #[test]
    fn psychoscript_pi_quota_accepts_agy_failover_only_with_managed_launches() {
        let w = World::new(true, false);
        w.db()
            .execute(
                "UPDATE sessions SET driver='pi', repl_guest='psychoscript' WHERE id=?1",
                [CHIEF],
            )
            .unwrap();
        let store = Arc::new(World::open(&w.cfg, &w.dir));
        let mgr = Arc::new(SessionManager::build_with_languages(
            Arc::new(CommsHub::with_store(store.clone())),
            Default::default(),
            Some(store),
            Arc::new(JobManager::new(Default::default())),
            crate::language::TEST_JANET,
            vec![crate::language::TEST_PSYCHOSCRIPT],
        ));
        mgr.daemon_socket.set(w.dir.join("fixture.sock")).unwrap();
        assert!(matches!(
            mgr.boot_candidates.lock().unwrap().as_slice(),
            [BootCandidate::SelfTurn(turn)] if turn.id == CHIEF && turn.seq == 1
        ));
        let config = w.dir.join("config.json");
        fs::write(
            &config,
            r#"{"sessions":{"fallback":{"driver":"agy","model":"fixture-backup"}}}"#,
        )
        .unwrap();
        mgr.set_config_path_override(Some(config));
        let _inbox = attach(&mgr, CHIEF);
        let seq = mgr
            .begin_prompt(CHIEF, 1, "continue", TurnAudience::Coordination)
            .unwrap()
            .unwrap();
        assert!(!mgr.coordination_paused(CHIEF));
        let Err(err) = mgr.resolve_quota_failover(CHIEF, InteractiveDriver::Pi, None) else {
            panic!("expected unstamped agy backup to be rejected");
        };
        assert!(err.contains("launch-bound"), "{err}");
        mgr.finalize_turn_with_note(
            CHIEF,
            stamp(1, seq),
            completed("Error: quota exceeded"),
            Some(&err),
            |_, _| vec![],
        )
        .unwrap();
        assert!(mgr.coordination_paused(CHIEF));
        assert_eq!(mgr.session_history(CHIEF).unwrap().0.driver, "pi");
        mgr.enable_janet_launches();
        assert!(matches!(
            mgr.resolve_quota_failover(CHIEF, InteractiveDriver::Pi, None),
            Ok(Some((InteractiveDriver::Agy, model))) if model == "fixture-backup"
        ));
        w.close(mgr);
    }

    #[tokio::test]
    async fn quota_pauses_reserved_wakes_until_resume_or_model_switch() {
        for (index, message) in [
            "⚠ Individual quota reached. Retry later.",
            "⚠ 5-hour third-party usage limit reached. Switch models.",
            "HTTP 429: cant_handle_demo",
            "provider: insufficient_quota",
        ]
        .into_iter()
        .enumerate()
        {
            let w = World::new(false, false);
            let mut mgr = w.boot();
            let mut parent = attach(&mgr, CHIEF);
            let seq = mgr
                .begin_prompt(CHIEF, 1, "busy", TurnAudience::Coordination)
                .unwrap()
                .unwrap();
            w.watch(&mgr, false);
            w.hit(&mgr);
            mgr.comms
                .stage_prompt(CHIEF, Some(&w.room), "still owed".into())
                .unwrap();
            let reserved = [queued_key(&mgr, &mut parent), queued_key(&mgr, &mut parent)];
            let end = match index {
                2 => TurnEnd::Complete {
                    progress: String::new(),
                    renew: false,
                    metrics: TurnTimingTracker::new(Instant::now()).finish(
                        Instant::now(),
                        seq,
                        None,
                    ),
                    text: String::new(),
                    error: Some(message.into()),
                },
                3 => TurnEnd::Failed(message.into()),
                _ => completed(message),
            };
            mgr.finalize_turn(CHIEF, stamp(1, seq), end, |_, _| vec![])
                .unwrap();
            for key in reserved {
                assert!(mgr.begin_coordination(&key, 1).unwrap().is_none());
            }
            if index == 3 {
                mgr.finish_runtime(CHIEF, 1, RuntimeEnd::Error(message.into()));
            }
            mgr.scan_pending();
            assert!(parent.cmd_rx.try_recv().is_err());
            assert_eq!(w.pending(&mgr).len(), 2);
            {
                let inner = mgr.inner.lock().unwrap();
                let e = &inner.sessions[CHIEF];
                assert!(e.runtime.auto_paused, "{message}");
                let diagnostic = e.summary.last_error.as_deref().unwrap();
                assert!(diagnostic.starts_with(super::super::coordination::QUOTA_PAUSE));
                assert!(!diagnostic.contains("cant_handle_demo"));
            }
            if index < 2 {
                mgr.wake_session(CHIEF, false).await.unwrap();
            } else {
                w.close(mgr);
                mgr = w.boot();
                mgr.scan_pending();
                assert!(
                    mgr.inner.lock().unwrap().sessions[CHIEF]
                        .runtime
                        .auto_paused
                );
                assert_eq!(w.pending(&mgr).len(), 2);
                mgr.set_runtime_with_options(CHIEF, Some("pi"), "fixture-next", true)
                    .await
                    .unwrap();
                assert!(
                    !mgr.inner.lock().unwrap().sessions[CHIEF]
                        .runtime
                        .auto_paused
                );
                parent = attach(&mgr, CHIEF);
            }
            for expected in ["[room-watch", "still owed"] {
                let key = queued_key(&mgr, &mut parent);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(claim.prompt.contains(expected));
                mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| vec![])
                    .unwrap();
            }
            assert!(w.pending(&mgr).is_empty());
            w.hit(&mgr);
            assert_eq!(w.pending(&mgr).len(), 1, "watch remains armed");
            w.close(mgr);
        }
    }

    #[test]
    fn watch_and_child_turns_keep_fifo_barriers_live_and_after_restart() {
        for reboot in [false, true] {
            let w = World::new(false, false);
            let mut mgr = w.boot();
            let mut inbox = attach(&mgr, CHIEF);
            // Distinct children remain FIFO barriers; repeated endings from
            // one child are covered by the coalescing test above.
            let end = |id: &str, handle: &str, seq, message: &str| {
                let child = ChildHandoff {
                    room: w.room.clone(),
                    parent: CHIEF.into(),
                    before: 0,
                    child_id: id.into(),
                    turn_seq: seq,
                    handle: handle.into(),
                    failed: true,
                    excerpt: message.into(),
                };
                mgr.comms
                    .commit_handoff(child, |op| mgr.store.as_ref().unwrap().commit(op.unwrap()))
                    .unwrap();
            };
            end(CHILD, "scout", 1, "first error");
            mgr.comms
                .stage_prompt(CHIEF, Some(&w.room), "intervening task".into())
                .unwrap();
            end("sess_fern", "fern", 2, "second error");
            w.watch(&mgr, false);
            w.hit(&mgr);
            mgr.scan_pending();
            post(&mgr, CHIEF, "direct barrier").unwrap();
            w.hit(&mgr);
            if reboot {
                w.close(mgr);
                mgr = w.boot();
                inbox = attach(&mgr, CHIEF);
            }
            for expected in [
                "first error",
                "intervening task",
                "second error",
                "#orchard r1",
                "direct barrier",
                "#orchard r2",
            ] {
                let key = queued_key(&mgr, &mut inbox);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(
                    claim.prompt.contains(expected),
                    "expected {expected}: {}",
                    claim.prompt
                );
                mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| Vec::new())
                    .unwrap();
            }
            assert!(mgr.comms.pending_notices().is_empty());
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn unavailable_interrupted_inputs_never_retry_a_preview() {
        for kind in ["room", "prompt", "direct"] {
            let mut w = World::new(false, false);
            w.cfg.inline_threshold_bytes = 1024;
            let mgr = w.boot();
            let body = "orchard ".repeat(700);
            match kind {
                "room" => {
                    post(&mgr, &w.room, &format!("@chief {body}")).unwrap();
                }
                "prompt" => {
                    mgr.comms.stage_prompt(CHIEF, Some(&w.room), body).unwrap();
                }
                _ => {
                    post(&mgr, CHIEF, &body).unwrap();
                }
            }
            let key = queued_key(&mgr, &mut attach(&mgr, CHIEF));
            mgr.begin_coordination(&key, 1).unwrap().unwrap();
            w.close(mgr);
            let hash: String = w
                .db()
                .query_row(
                    "SELECT body_blob_hash FROM session_events WHERE session_id=?1 AND event_kind='turn'",
                    [CHIEF],
                    |r| r.get(0),
                )
                .unwrap();
            let blob = w
                .fixture
                .dir
                .path()
                .join("blobs")
                .join(&hash[..2])
                .join(format!("{hash}.zst"));
            if kind == "direct" {
                fs::write(blob, b"corrupt").unwrap();
            } else {
                fs::remove_file(blob).unwrap();
            }
            let mgr = w.boot();
            assert!(mgr
                .wake_session(CHIEF, true)
                .await
                .unwrap_err()
                .contains("unavailable"));
            assert_eq!(
                mgr.session_history(CHIEF).unwrap().0.interrupted_turn_seq,
                Some(1)
            );
            let mut events = mgr.subscribe_events();
            mgr.wake_session(CHIEF, false).await.unwrap();
            wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
            assert!(mgr.session_history(CHIEF).unwrap().1.is_empty());
            assert!(!w.fixture.dir.path().join("received").exists());
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn explicit_prompt_is_redacted_before_persistence_and_claim() {
        let w = World::new(true, false);
        let mgr = w.boot();
        mgr.prompt(
            CHIEF,
            "demo cant_lease_invented and cant_handle_placeholder".into(),
        )
        .await
        .unwrap();
        let db = w.db();
        let payload: String = db
            .query_row("SELECT payload FROM coordination", [], |r| r.get(0))
            .unwrap();
        let expected = "demo [redacted] and [redacted]";
        assert!(payload.contains(expected) && !payload.contains("cant_"));
        let mut events = mgr.subscribe_events();
        mgr.wake_session(CHIEF, false).await.unwrap();
        wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        assert_eq!(mgr.session_history(CHIEF).unwrap().1[1].text, expected);
        assert_eq!(
            db.query_row(
                "SELECT body FROM session_events WHERE session_id=?1 AND event_kind='turn' AND turn_seq=2",
                [CHIEF],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            expected
        );
        w.close(mgr);
    }

    #[tokio::test]
    async fn boot_recovery_shares_starting_budget_and_resumes_after_initialization() {
        let w = World::new(false, false);
        let db = w.db();
        let cwd = w.fixture.dir.path();
        for n in 2..=7 {
            let room = format!("ch-{n}");
            db.execute(
                "INSERT INTO channels(id,kind,created_at,updated_at) VALUES (?1,'room',1,1)",
                [&room],
            )
            .unwrap();
            db.execute("INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,created_at,updated_at,repl_guest) VALUES (?1,?2,'agy',?3,'steward','guide','hibernated',1,1,'janet')", (format!("guide{n}"),&room,cwd.to_str().unwrap())).unwrap();
            db.execute("INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,parent_session_id,status,created_at,updated_at,in_flight_turn_seq,next_turn_seq,repl_guest) VALUES (?1,?2,'agy',?3,'peer','reviewer',?4,'running',1,1,1,1,'janet')", (format!("peer{n}"),&room,cwd.to_str().unwrap(),format!("guide{n}"))).unwrap();
        }
        fs::write(
            &w.fixture.script,
            format!("while [ ! -f release ]; do sleep 0.02; done\n{HANDSHAKE}{REPLY}"),
        )
        .unwrap();
        let mgr = w.boot();
        mgr.comms
            .stage_prompt(CHIEF, Some(&w.room), "ordinary".into())
            .unwrap();
        mgr.start_boot_recovery(CancellationToken::new());
        mgr.scan_pending();
        mgr.scan_pending();
        {
            let inner = mgr.inner.lock().unwrap();
            assert_eq!(
                inner
                    .sessions
                    .values()
                    .filter(|e| e.summary.status == SessionStatus::Starting)
                    .count(),
                4
            );
            assert_eq!(inner.sessions[CHIEF].runtime.generation, 0);
            assert_eq!(inner.sessions["guide7"].runtime.generation, 0);
        }
        fs::write(cwd.join("release"), "go").unwrap();
        timeout(Duration::from_secs(6), async {
            loop {
                if (2..=7).all(|n| mgr.session_history(&format!("guide{n}")).unwrap().1.len() == 2)
                    && mgr.session_history(CHIEF).unwrap().1.len() == 2
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert!(mgr.comms.pending_notices().is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn archived_source_or_home_preserves_watch_until_an_eligible_write() {
        for home in [false, true] {
            let w = World::new(false, false);
            let mgr = w.boot();
            let hub = &mgr.comms;
            let other = hub
                .open_channel(
                    "cli",
                    w.fixture.dir.path(),
                    OpenChannelOpts {
                        name: Some("grove".into()),
                        ..Default::default()
                    },
                )
                .unwrap()
                .channel
                .id;
            hub.room_env_watch(
                CHIEF,
                Some(&other),
                "*",
                RoomWatchFilter::AnyChange,
                true,
                None,
            )
            .unwrap();
            let archived = if home { &w.room } else { &other };
            hub.archive_channel(None, archived, true).unwrap();
            publish_binding(hub, &other, "cli", "first");
            let source = stored(&mgr, &other);
            assert!(source.pending.is_empty());
            assert_eq!(source.watches.len(), 1);
            hub.archive_channel(None, archived, false).unwrap();
            timeout(Duration::from_secs(1), hub.coordination_ready.notified())
                .await
                .unwrap();
            let mut events = mgr.subscribe_events();
            mgr.start_channel_router();
            publish_binding(hub, &other, "cli", "second");
            wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
            wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
            assert!(mgr.session_history(CHIEF).unwrap().1[0]
                .text
                .contains("/second"));
            assert!(stored(&mgr, &other).watches.is_empty());
            w.close(mgr);
        }
    }

    #[tokio::test]
    async fn revoked_wake_does_not_pause_unrelated_work() {
        let w = World::new(false, false);
        let mgr = w.boot();
        w.watch(&mgr, false);
        w.hit(&mgr);
        let key = mgr.comms.pending_notices().remove(0).key;
        mgr.comms
            .stage_prompt(CHIEF, Some(&w.room), "other task".into())
            .unwrap();
        mgr.comms
            .room_env_unwatch(CHIEF, Some(&w.room), "*")
            .unwrap();
        mgr.auto_wake(&mgr.gate(), &key, WakeIntent::Coordination(&key));
        assert!(
            !mgr.inner.lock().unwrap().sessions[CHIEF]
                .runtime
                .auto_paused
        );
        let mut events = mgr.subscribe_events();
        mgr.start_channel_router();
        wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        assert_eq!(mgr.session_history(CHIEF).unwrap().1[0].text, "other task");
        w.close(mgr);
    }

    #[test]
    fn hydrated_recovery_aggregate_omits_private_interruption() {
        let w = World::new(false, true);
        let mgr = w.boot();
        w.stage_recovery(&mgr);
        w.close(mgr);
        // A previously recorded aggregate included a private peer turn.
        w.db()
            .execute(
                "UPDATE session_events SET direct=1,room_reply=0 WHERE session_id=?1 AND event_kind='turn'",
                [CHILD],
            )
            .unwrap();
        let mgr = w.boot();
        let key = queued_key(&mgr, &mut attach(&mgr, CHIEF));
        let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
        assert!(claim.prompt.contains("@fern"));
        assert!(!claim.prompt.contains("@scout"));
        w.close(mgr);
    }

    fn wildcard(mgr: &SessionManager, room: &str) {
        mgr.comms
            .room_env_watch(
                CHIEF,
                Some(room),
                "*",
                RoomWatchFilter::AnyChange,
                false,
                None,
            )
            .unwrap();
    }

    #[test]
    fn pending_handoff_survives_later_wildcard_hits_while_parent_is_busy() {
        for reopen in [false, true] {
            let w = World::new(false, false);
            let mut mgr = w.boot();
            let mut parent = attach(&mgr, CHIEF);
            let busy = mgr
                .begin_prompt(CHIEF, 1, "busy", TurnAudience::Coordination)
                .unwrap()
                .unwrap();
            let _child = attach(&mgr, CHILD);
            let turn = begin_child(&mgr, &w.room);
            wildcard(&mgr, &w.room);
            w.hit(&mgr);
            mgr.scan_pending();
            mgr.finalize_turn(CHILD, turn, completed("finished"), |_, _| Vec::new())
                .unwrap();
            assert_eq!(w.pending(&mgr).len(), 1);
            if reopen {
                // Keep the unclaimed proof at the FIFO tail through hydration.
                mgr.finalize_turn(CHIEF, stamp(1, busy), completed(""), |_, _| Vec::new())
                    .unwrap();
                w.close(mgr);
                mgr = w.boot();
                parent = attach(&mgr, CHIEF);
            }
            publish_binding(&mgr.comms, &w.room, CHILD, "notes");
            if !reopen {
                mgr.finalize_turn(CHIEF, stamp(1, busy), completed(""), |_, _| Vec::new())
                    .unwrap();
            }
            for expected in ["scout/status", "scout/notes"] {
                let key = queued_key(&mgr, &mut parent);
                let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                assert!(claim.prompt.contains(expected), "{}", claim.prompt);
                mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| Vec::new())
                    .unwrap();
            }
            assert!(w.pending(&mgr).is_empty());
            w.close(mgr);
        }
    }

    #[test]
    fn failed_watch_pin_rolls_back_release_and_leaves_tail_coalescible() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _child = attach(&mgr, CHILD);
        let turn = begin_child(&mgr, &w.room);
        wildcard(&mgr, &w.room);
        w.hit(&mgr);
        let db = w.db();
        db.execute_batch("CREATE TRIGGER reject_pin BEFORE UPDATE OF payload ON coordination BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        assert!(mgr
            .finalize_turn(CHILD, turn, completed("finished"), |_, _| Vec::new())
            .is_err());
        assert_eq!(
            db.query_row(
                "SELECT in_flight_turn_seq FROM sessions WHERE id=?1",
                [CHILD],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            turn.seq
        );
        db.execute_batch("DROP TRIGGER reject_pin").unwrap();
        publish_binding(&mgr.comms, &w.room, CHILD, "notes");
        assert!(matches!(
            w.pending(&mgr).as_slice(),
            [(_, Coordination::Watch { count: 2, .. })]
        ));
        mgr.finalize_turn(CHILD, turn, completed("finished"), |_, _| Vec::new())
            .unwrap();
        assert!(w
            .pending(&mgr)
            .iter()
            .any(|(_, n)| matches!(n, Coordination::ChildEnded { .. })));
        w.close(mgr);
    }

    #[test]
    fn retirement_tracks_staged_tails_and_fifo_across_decimal_boundary() {
        for reopen in [false, true] {
            for (prior, watches, expected) in [
                (false, 1, vec![(10, 2)]),
                (true, 1, vec![(10, 3)]),
                (false, 2, vec![(9, 1), (9, 1), (10, 1), (10, 1)]),
            ] {
                let w = World::new(false, false);
                let mut mgr = w.boot();
                let mut parent = attach(&mgr, CHIEF);
                for _ in 0..7 {
                    publish_binding(&mgr.comms, &w.room, CHILD, "first");
                }
                if prior {
                    wildcard(&mgr, &w.room);
                }
                publish_binding(&mgr.comms, &w.room, CHILD, "second");
                if !prior {
                    for _ in 0..watches {
                        wildcard(&mgr, &w.room);
                    }
                }
                mgr.scan_pending();
                mgr.comms.retire_room_bindings(&w.room, CHILD);
                if reopen {
                    w.close(mgr);
                    mgr = w.boot();
                    parent = attach(&mgr, CHIEF);
                }
                let stored = stored(&mgr, &w.room);
                let orders: std::collections::BTreeSet<_> =
                    stored.pending.iter().map(|(_, p)| p.order).collect();
                assert_eq!(orders.len(), expected.len());
                for (rev, count) in expected {
                    let key = queued_key(&mgr, &mut parent);
                    let claim = mgr.begin_coordination(&key, 1).unwrap().unwrap();
                    assert!(
                        claim.prompt.contains(&format!("#orchard r{rev} ·")),
                        "{}",
                        claim.prompt
                    );
                    if count > 1 {
                        assert!(claim.prompt.contains(&format!("({count} matches)")));
                    }
                    mgr.finalize_turn(CHIEF, stamp(1, claim.seq), completed(""), |_, _| Vec::new())
                        .unwrap();
                }
                assert!(w.pending(&mgr).is_empty());
                w.close(mgr);
            }
        }
    }

    #[test]
    fn ignored_watch_delete_rolls_back_unwatch_and_secondary_room_leave() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let hub = &mgr.comms;
        let cwd = w.fixture.dir.path();
        let other = hub
            .open_channel(
                "cli",
                cwd,
                OpenChannelOpts {
                    name: Some("grove".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        hub.join_channel(CHIEF, cwd, &other).unwrap();
        wildcard(&mgr, &other);
        let db = w.db();
        db.execute_batch("CREATE TRIGGER reject_watch BEFORE DELETE ON room_env_watches BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        assert!(hub.room_env_unwatch(CHIEF, Some(&other), "*").is_err());
        assert!(hub.leave_channel(CHIEF, &other).is_err());
        assert!(hub.authorized_members(&other, &[CHIEF]));
        let snapshot = stored(&mgr, &other);
        assert!(snapshot.row.members.contains(CHIEF));
        assert_eq!(snapshot.watches.len(), 1);
        db.execute_batch("DROP TRIGGER reject_watch").unwrap();
        hub.leave_channel(CHIEF, &other).unwrap();
        w.close(mgr);
        let mgr = w.boot();
        publish_binding(&mgr.comms, &other, "cli", "notes");
        assert!(stored(&mgr, &other).watches.is_empty());
        assert!(mgr.comms.pending_notices().is_empty());
        w.close(mgr);
    }

    #[tokio::test]
    async fn deleting_four_blocked_starters_releases_the_waiting_fifth() {
        let w = World::new(false, false);
        let db = w.db();
        let cwd = w.fixture.dir.path();
        db.execute("INSERT INTO channels(id,kind,name,created_at,updated_at) VALUES ('ch-2','room','grove',1,1)", []).unwrap();
        for n in 1..=4 {
            db.execute("INSERT INTO sessions(id,channel_id,driver,cwd,role,handle,status,created_at,updated_at,repl_guest) VALUES (?1,'ch-2','agy',?2,'peer',?1,'hibernated',1,1,'janet')", (format!("guide{n}"),cwd.to_str().unwrap())).unwrap();
        }
        fs::write(
            &w.fixture.script,
            format!("while [ ! -f release ]; do sleep 0.02; done\n{HANDSHAKE}{REPLY}"),
        )
        .unwrap();
        let (mgr, operator) = boot_with_local_operator(&w.fixture, &w.cfg);
        for n in 1..=4 {
            mgr.comms
                .stage_prompt(&format!("guide{n}"), Some("ch-2"), "blocked".into())
                .unwrap();
        }
        mgr.comms
            .stage_prompt(CHIEF, Some(&w.room), "waiting".into())
            .unwrap();
        mgr.scan_pending();
        let at = mgr
            .comms
            .archive_channel(None, "ch-2", true)
            .unwrap()
            .archived_at
            .unwrap();
        // Consume the last hint with a zero-capacity scan. No other work
        // arrives to prod the router after the deletion.
        timeout(
            Duration::from_secs(1),
            mgr.comms.coordination_ready.notified(),
        )
        .await
        .unwrap();
        mgr.scan_pending();
        for n in 1..=4 {
            assert_eq!(
                mgr.session_history(&format!("guide{n}")).unwrap().0.status,
                SessionStatus::Starting
            );
        }
        assert_eq!(
            mgr.session_history(CHIEF).unwrap().0.status,
            SessionStatus::Hibernated
        );
        let mut events = mgr.subscribe_events();
        mgr.start_channel_router();
        mgr.delete_channel(&operator, "ch-2", "grove", at).unwrap();
        wait_for_status(&mut events, CHIEF, SessionStatus::Starting).await;
        fs::write(cwd.join("release"), "go").unwrap();
        wait_for_status(&mut events, CHIEF, SessionStatus::Running).await;
        wait_for_status(&mut events, CHIEF, SessionStatus::Idle).await;
        assert_eq!(mgr.session_history(CHIEF).unwrap().1[0].text, "waiting");
        w.close(mgr);
    }

    #[tokio::test]
    async fn unexpected_starting_supervisor_drop_notifies_scanner() {
        let w = World::new(false, false);
        let mgr = w.boot();
        let _inbox = attach(&mgr, CHIEF);
        mgr.set_status(CHIEF, SessionStatus::Starting, None);
        let writer = mgr
            .pool
            .writer(CHIEF, w.fixture.dir.path(), false, &mut Default::default())
            .unwrap();
        drop(RuntimeExit {
            sessions: mgr.clone(),
            id: CHIEF.into(),
            generation: 1,
            _writer: writer,
        });
        timeout(
            Duration::from_secs(1),
            mgr.comms.coordination_ready.notified(),
        )
        .await
        .unwrap();
        assert_eq!(
            mgr.session_history(CHIEF).unwrap().0.status,
            SessionStatus::Error
        );
        w.close(mgr);
    }

    #[tokio::test]
    async fn owning_parent_sessions_resume_and_prompt_clear_interrupted_hold_while_non_owner_and_mentions_defer(
    ) {
        use crate::capabilities::register_builtin_capabilities;
        use crate::capability::{CallContext, CapabilityCatalog};
        use crate::jobs::{driver::WorkerDriverRegistry, JobManager};
        use crate::language::StubLang;

        let make_ctx = |mgr: &Arc<SessionManager>, caller: &str, cwd: &Path| {
            let catalog = Arc::new(CapabilityCatalog::new());
            register_builtin_capabilities(&catalog);
            CallContext {
                session_id: caller.into(),
                cwd: cwd.to_path_buf(),
                worker_driver: "agy".into(),
                disabled_namespaces: vec![],
                env: Default::default(),
                file_coverage: Default::default(),
                outputs: Default::default(),
                pins: Default::default(),
                origin: crate::capability::CallOrigin::Execution(
                    crate::capability::ExecutionContext {
                        workspace: Default::default(),
                        bindings: StubLang::empty_plan(),
                    },
                ),
                catalog,
                extra_capabilities: vec![],
                jobs: Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
                comms: mgr.comms.clone(),
                sessions: mgr.clone(),
            }
        };

        // 1. Non-owner rejection, unsolicited @mention deferral, and sessions/resume (retry: false).
        {
            let w = World::new(false, true);
            let mgr = w.boot();
            let mut events = mgr.subscribe_events();
            let owner_ctx = make_ctx(&mgr, CHIEF, w.fixture.dir.path());
            let sibling_ctx = make_ctx(&mgr, "sess_fern", w.fixture.dir.path());
            let resume_cap = owner_ctx
                .catalog
                .get_by_api_path(&["sessions".into(), "resume".into()])
                .expect("sessions/resume registered");
            let prompt_cap = owner_ctx
                .catalog
                .get_by_api_path(&["sessions".into(), "prompt".into()])
                .expect("sessions/prompt registered");

            // Non-owner cannot resume CHILD.
            let err = resume_cap
                .call(&sibling_ctx, json!({ "sessionId": CHILD }))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("owning parent"), "{err}");

            // Invalid retry type is rejected.
            assert!(resume_cap
                .call(&owner_ctx, json!({ "sessionId": CHILD, "retry": "yes" }))
                .await
                .is_err());

            // Unsolicited room @mention still defers under InterruptedHold.
            let sent = post(&mgr, &w.room, "@scout ping").unwrap();
            let receipt = sent.deliveries.iter().find(|r| r.peer == CHILD).unwrap();
            assert_eq!(
                receipt.delivery,
                DeliveryOutcome::Managed(TurnDisposition::Deferred {
                    reason: DeferReason::InterruptedHold,
                    persisted: true,
                })
            );
            mgr.scan_pending();
            assert_eq!(
                mgr.session_history(CHILD).unwrap().0.status,
                SessionStatus::Interrupted
            );

            // Non-owner sessions/prompt does NOT wake an interrupted peer.
            prompt_cap
                .call(
                    &sibling_ctx,
                    json!({ "sessionId": CHILD, "prompt": "non-owner note" }),
                )
                .await
                .unwrap();
            mgr.scan_pending();
            assert_eq!(
                mgr.session_history(CHILD).unwrap().0.status,
                SessionStatus::Interrupted
            );

            // Owning Steward calling sessions/resume (default retry: false) wakes CHILD and clears InterruptedHold.
            let resumed = resume_cap
                .call(&owner_ctx, json!({ "sessionId": CHILD }))
                .await
                .unwrap();
            assert_eq!(resumed["id"], CHILD);
            wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
            let (summary, turns) = mgr.session_history(CHILD).unwrap();
            assert_eq!(summary.interrupted_turn_seq, None);
            // Interrupted original turn was NOT replayed.
            assert_eq!(
                turns
                    .iter()
                    .filter(|t| t.role == "user" && t.text == "original task")
                    .count(),
                1
            );
            w.close(mgr);
        }

        // 2. Owning Steward calling sessions/resume (retry: true) replays the interrupted turn.
        {
            let w = World::new(false, true);
            let mgr = w.boot();
            let mut events = mgr.subscribe_events();
            let owner_ctx = make_ctx(&mgr, CHIEF, w.fixture.dir.path());
            let resume_cap = owner_ctx
                .catalog
                .get_by_api_path(&["sessions".into(), "resume".into()])
                .expect("sessions/resume registered");

            resume_cap
                .call(&owner_ctx, json!({ "sessionId": CHILD, "retry": true }))
                .await
                .unwrap();
            wait_for_status(&mut events, CHILD, SessionStatus::Running).await;
            wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
            let (summary, turns) = mgr.session_history(CHILD).unwrap();
            assert_eq!(summary.interrupted_turn_seq, None);
            assert_eq!(
                turns
                    .iter()
                    .filter(|t| t.role == "user" && t.text == "original task")
                    .count(),
                2
            );
            w.close(mgr);
        }

        // 3. Owning Steward calling sessions/prompt on Interrupted child stages fresh prompt and wakes without replaying old turn.
        {
            let w = World::new(false, true);
            let mgr = w.boot();
            let mut events = mgr.subscribe_events();
            let owner_ctx = make_ctx(&mgr, CHIEF, w.fixture.dir.path());
            let prompt_cap = owner_ctx
                .catalog
                .get_by_api_path(&["sessions".into(), "prompt".into()])
                .expect("sessions/prompt registered");

            prompt_cap
                .call(
                    &owner_ctx,
                    json!({ "sessionId": CHILD, "prompt": "fresh scoped check" }),
                )
                .await
                .unwrap();
            wait_for_status(&mut events, CHILD, SessionStatus::Running).await;
            wait_for_status(&mut events, CHILD, SessionStatus::Idle).await;
            let (summary, turns) = mgr.session_history(CHILD).unwrap();
            assert_eq!(summary.status, SessionStatus::Idle);
            assert_eq!(summary.interrupted_turn_seq, None);
            let user_turns: Vec<&str> = turns
                .iter()
                .filter(|t| t.role == "user")
                .map(|t| t.text.as_str())
                .collect();
            assert_eq!(user_turns, vec!["original task", "fresh scoped check"]);
            w.close(mgr);
        }
    }

    #[test]
    fn context_usage_parsers_reject_zero_windows_and_ignore_cumulative_totals() {
        use super::agy_acp::parse_acp_usage_update;
        use super::codex_app::parse_codex_token_usage;
        use super::pi_rpc::{
            is_successful_compaction, parse_pi_message_usage_tokens, parse_pi_session_stats_usage,
            PiStatsContextOutcome,
        };
        use cant_protocol::daemon::ContextUsageSource;

        // Codex: cumulative total (420k) exceeds window (272k) while active last-turn context (95k) is < 50%.
        let mut codex_win = None;
        let codex_usage = parse_codex_token_usage(
            &json!({
                "threadId": "thr-1",
                "turnId": "turn-3",
                "tokenUsage": {
                    "total": { "totalTokens": 420000, "inputTokens": 400000, "cachedInputTokens": 300000, "outputTokens": 20000 },
                    "last": { "totalTokens": 95000, "inputTokens": 90000, "cachedInputTokens": 70000, "outputTokens": 5000 },
                    "modelContextWindow": 272000
                }
            }),
            &mut codex_win,
            3,
        )
        .expect("codex active usage");
        assert_eq!(codex_usage.used_tokens, 95_000);
        assert_eq!(codex_usage.context_window.get(), 272_000);
        assert_eq!(codex_usage.source, ContextUsageSource::Exact);
        assert!(codex_usage.percent().is_finite() && codex_usage.percent() < 50.0);

        // Codex: fallback when totalTokens omitted must NOT double-count cachedInputTokens.
        let codex_fallback = parse_codex_token_usage(
            &json!({
                "tokenUsage": {
                    "total": { "inputTokens": 500000, "outputTokens": 50000 },
                    "last": { "inputTokens": 60000, "cachedInputTokens": 40000, "outputTokens": 2000 }
                }
            }),
            &mut codex_win,
            4,
        )
        .expect("codex cached window fallback");
        assert_eq!(codex_fallback.used_tokens, 62_000);
        assert_eq!(codex_fallback.context_window.get(), 272_000);

        // Codex: zero / null window with no cache returns None cleanly (no NaN/inf).
        let mut no_win = None;
        assert!(parse_codex_token_usage(
            &json!({"tokenUsage": {"last": {"totalTokens": 100}, "modelContextWindow": 0}}),
            &mut no_win,
            1,
        )
        .is_none());

        // Agy ACP: size=0 or negative used never produces NaN/inf.
        let mut agy_win = None;
        assert!(
            parse_acp_usage_update(&json!({"used": 1000, "size": 0}), &mut agy_win, 1).is_none()
        );
        assert!(
            parse_acp_usage_update(&json!({"used": -5, "size": 200000}), &mut agy_win, 1).is_none()
        );
        let agy_usage =
            parse_acp_usage_update(&json!({"used": 53000, "size": 200000}), &mut agy_win, 2)
                .expect("agy usage_update");
        assert_eq!(agy_usage.used_tokens, 53_000);
        assert_eq!(agy_usage.context_window.get(), 200_000);
        assert_eq!(agy_usage.source, ContextUsageSource::Exact);
        // Cumulative billing fields (`totalTokens`, `inputTokens`, `outputTokens`) MUST NOT
        // be interpreted as active occupancy even when a context window is cached.
        assert!(parse_acp_usage_update(
            &json!({"totalTokens": 500000, "inputTokens": 480000, "outputTokens": 20000}),
            &mut agy_win,
            3,
        )
        .is_none());

        // Pi: post-compaction `tokens: null` yields Clear (authoritative invalidation);
        // missing/zero window yields Ignore; cumulative `data.tokens` is ignored.
        let mut pi_win = None;
        assert_eq!(
            parse_pi_session_stats_usage(
                &json!({"tokens": {"total": 500000}, "contextUsage": {"tokens": null, "contextWindow": 200000}}),
                &mut pi_win,
                None,
                2,
            ),
            PiStatsContextOutcome::Clear
        );
        assert_eq!(
            parse_pi_session_stats_usage(
                &json!({"contextUsage": {"tokens": 5000, "contextWindow": 0}}),
                &mut None,
                None,
                2,
            ),
            PiStatsContextOutcome::Ignore
        );
        assert_eq!(
            parse_pi_message_usage_tokens(
                &json!({"input": 1000, "output": 200, "cacheRead": 4000, "cacheWrite": 300})
            ),
            Some(5_500)
        );
        assert!(is_successful_compaction(
            &json!({"type": "compaction_end", "aborted": false, "result": {"summary": "ok"}})
        ));
        assert!(!is_successful_compaction(
            &json!({"type": "compaction_end", "aborted": true})
        ));
        assert!(!is_successful_compaction(
            &json!({"type": "compaction_end", "aborted": false, "errorMessage": "boom"})
        ));
        assert!(!is_successful_compaction(
            &json!({"type": "compaction_end", "aborted": false, "result": null})
        ));
    }

    #[tokio::test]
    async fn agy_codex_pi_capture_live_context_usage_and_reset_clears_it() {
        use super::codex_app::CodexLaunchConfig;
        use super::pi_rpc::PiLaunchConfig;
        use cant_protocol::daemon::ContextUsageSource;

        // 1. Agy: usage_update populates SessionSummary + sessions/list, and reset_session clears it to None.
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
read -r p1
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-other","update":{{"sessionUpdate":"usage_update","used":99999,"size":100000}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":0,"size":0}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":85000,"size":100000}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"agy ok"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
        ));
        let mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
        ));
        let mut events = mgr.subscribe_events();
        let agy_sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &agy_sess.id, SessionStatus::Idle).await;
        mgr.prompt(&agy_sess.id, "hello".into()).await.unwrap();
        wait_for_status(&mut events, &agy_sess.id, SessionStatus::Running).await;
        let idle = wait_for_status(&mut events, &agy_sess.id, SessionStatus::Idle).await;
        let usage = idle.context_usage.expect("agy context_usage populated");
        assert_eq!(usage.used_tokens, 85_000);
        assert_eq!(usage.context_window.get(), 100_000);
        assert_eq!(usage.source, ContextUsageSource::Exact);
        assert_eq!(usage.turn_seq, Some(1));
        assert!((usage.percent() - 85.0).abs() < 1e-6);

        // Visible through sessions/list snapshot.
        let listed = mgr
            .list_sessions()
            .0
            .into_iter()
            .find(|s| s.id == agy_sess.id)
            .expect("agy listed");
        assert_eq!(listed.context_usage, Some(usage));

        // Reset MUST clear context_usage to None (never carry 85% onto fresh handle).
        let reset = mgr.reset_session(&agy_sess.id).unwrap();
        assert_eq!(reset.context_usage, None);
        mgr.shutdown_all();

        // 2. Codex: multi-turn cumulative total > window while active last < 50%.
        let codex_dir = tempfile::tempdir().unwrap();
        let codex_script = r#"
read -r init
echo '{"id":1,"result":{}}'
read -r initialized
read -r thr
echo '{"id":2,"result":{"thread":{"id":"thr-ctx-1"}}}'
read -r turn1
echo '{"id":3,"result":{"turn":{"id":"turn-1"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-ctx-1","turnId":"turn-1","tokenUsage":{"total":{"totalTokens":160000,"inputTokens":150000,"cachedInputTokens":100000,"outputTokens":10000},"last":{"totalTokens":60000,"inputTokens":55000,"cachedInputTokens":30000,"outputTokens":5000},"modelContextWindow":200000}}}'
echo '{"method":"item/agentMessage/delta","params":{"threadId":"thr-ctx-1","turnId":"turn-1","delta":"t1"}}'
echo '{"method":"turn/completed","params":{"threadId":"thr-ctx-1","turn":{"id":"turn-1","status":"completed"}}}'
read -r turn2
echo '{"id":4,"result":{"turn":{"id":"turn-2"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-ctx-1","turnId":"turn-2","tokenUsage":{"total":{"totalTokens":340000,"inputTokens":320000,"cachedInputTokens":250000,"outputTokens":20000},"last":{"totalTokens":80000,"inputTokens":74000,"cachedInputTokens":50000,"outputTokens":6000},"modelContextWindow":200000}}}'
echo '{"method":"item/agentMessage/delta","params":{"threadId":"thr-ctx-1","turnId":"turn-2","delta":"t2"}}'
echo '{"method":"turn/completed","params":{"threadId":"thr-ctx-1","turn":{"id":"turn-2","status":"completed"}}}'
exec sleep 30
"#;
        let codex_mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                codex: CodexLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), codex_script.into()],
                },
                ..Default::default()
            },
        ));
        let mut codex_ev = codex_mgr.subscribe_events();
        let codex_sess = codex_mgr
            .start_session(StartSessionOpts {
                driver: "codex".into(),
                cwd: codex_dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut codex_ev, &codex_sess.id, SessionStatus::Idle).await;
        codex_mgr
            .prompt(&codex_sess.id, "turn 1".into())
            .await
            .unwrap();
        wait_for_status(&mut codex_ev, &codex_sess.id, SessionStatus::Running).await;
        wait_for_status(&mut codex_ev, &codex_sess.id, SessionStatus::Idle).await;
        codex_mgr
            .prompt(&codex_sess.id, "turn 2".into())
            .await
            .unwrap();
        wait_for_status(&mut codex_ev, &codex_sess.id, SessionStatus::Running).await;
        let codex_idle = wait_for_status(&mut codex_ev, &codex_sess.id, SessionStatus::Idle).await;
        let cu = codex_idle.context_usage.expect("codex context_usage");
        assert_eq!(cu.used_tokens, 80_000);
        assert_eq!(cu.context_window.get(), 200_000);
        assert_eq!(cu.turn_seq, Some(3));
        assert!(cu.percent() < 50.0, "expected <50%, got {}", cu.percent());
        codex_mgr.shutdown_all();

        // 3. Pi: get_session_stats active contextUsage (ignoring cumulative tokens) + EOF shutdown race safety.
        let pi_dir = tempfile::tempdir().unwrap();
        let pi_script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-s1","model":{"id":"m1","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"pi turn 1"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"input":30000,"output":2000,"cacheRead":18000,"cacheWrite":0,"totalTokens":50000}}}'
echo '{"type":"agent_settled"}'
read -r stats1
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"tokens":{"total":350000},"contextUsage":{"tokens":50000,"contextWindow":200000,"percent":25.0}}}'
read -r p2
echo '{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"pi turn 2"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"input":40000,"output":5000,"cacheRead":25000,"cacheWrite":0,"totalTokens":70000}}}'
echo '{"type":"agent_settled"}'
# Exit immediately before answering get_session_stats: turn 2 must STILL complete cleanly!
exit 0
"#;
        let pi_mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), pi_script.into()],
                },
                ..Default::default()
            },
        ));
        let mut pi_ev = pi_mgr.subscribe_events();
        let pi_sess = pi_mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: pi_dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Idle).await;

        pi_mgr.prompt(&pi_sess.id, "t1".into()).await.unwrap();
        wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Running).await;
        let pi_t1 = wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Idle).await;
        let pi_cu1 = pi_t1.context_usage.expect("pi turn 1 context_usage");
        assert_eq!(pi_cu1.used_tokens, 50_000);
        assert_eq!(pi_cu1.context_window.get(), 200_000);
        assert_eq!(pi_cu1.source, ContextUsageSource::Exact);
        assert!(pi_cu1.percent() < 50.0);

        // Turn 2: Pi exits right after agent_settled (EOF during get_session_stats).
        // The completed turn must still commit cleanly with the 70k context usage from message_end.
        pi_mgr.prompt(&pi_sess.id, "t2".into()).await.unwrap();
        wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Running).await;
        let pi_t2 = wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Idle).await;
        let pi_cu2 = pi_t2.context_usage.expect("pi turn 2 context_usage");
        assert_eq!(pi_cu2.used_tokens, 70_000);
        assert_eq!(pi_cu2.context_window.get(), 200_000);
        assert_eq!(pi_cu2.turn_seq, Some(3));
        let (_, turns) = pi_mgr.session_history(&pi_sess.id).unwrap();
        assert!(turns
            .iter()
            .any(|t| t.role == "assistant" && t.text == "pi turn 2"));
        pi_mgr.shutdown_all();
    }

    #[tokio::test]
    async fn pi_compaction_clears_usage_and_stats_handles_interleaved_ui_and_malformed_lines() {
        use super::pi_rpc::PiLaunchConfig;

        // 1. Aborted compaction preserves 170k/200k; successful compaction_end + null tokens clears to None.
        let dir1 = tempfile::tempdir().unwrap();
        let script1 = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-cmp","model":{"id":"m1","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"before abort"}],"usage":{"totalTokens":170000}}}'
echo '{"type":"compaction_end","reason":"threshold","aborted":true}'
echo '{"type":"agent_settled"}'
read -r stats1
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":false,"error":"busy"}'
read -r p2
echo '{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"after compact"}],"usage":{"totalTokens":170000}}}'
echo '{"type":"compaction_end","reason":"threshold","aborted":false,"result":{"summary":"compacted"}}'
echo '{"type":"agent_settled"}'
read -r stats2
echo '{"id":"stats-5","type":"response","command":"get_session_stats","success":true,"data":{"tokens":{"total":400000},"contextUsage":{"tokens":null,"contextWindow":200000,"percent":null}}}'
exec sleep 30
"#;
        let mgr1 = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script1.into()],
                },
                ..Default::default()
            },
        ));
        let mut ev1 = mgr1.subscribe_events();
        let s1 = mgr1
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir1.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev1, &s1.id, SessionStatus::Idle).await;

        // Turn 1: aborted compaction + failed get_session_stats preserves 170k/200k.
        mgr1.prompt(&s1.id, "t1".into()).await.unwrap();
        wait_for_status(&mut ev1, &s1.id, SessionStatus::Running).await;
        let idle1 = wait_for_status(&mut ev1, &s1.id, SessionStatus::Idle).await;
        let cu1 = idle1
            .context_usage
            .expect("aborted compaction must preserve sample");
        assert_eq!(cu1.used_tokens, 170_000);
        assert_eq!(cu1.context_window.get(), 200_000);

        // Turn 2: successful compaction_end + authoritative tokens:null clears context_usage to None.
        mgr1.prompt(&s1.id, "t2".into()).await.unwrap();
        wait_for_status(&mut ev1, &s1.id, SessionStatus::Running).await;
        let idle2 = wait_for_status(&mut ev1, &s1.id, SessionStatus::Idle).await;
        assert_eq!(
            idle2.context_usage, None,
            "successful compaction + null tokens must clear stale 85%"
        );
        mgr1.shutdown_all();

        // 2. Interleaved extension_ui_request + malformed JSON line during query_session_stats + clean turn 2.
        let dir2 = tempfile::tempdir().unwrap();
        let ui_log = dir2.path().join("ui_reply.txt");
        let script2 = format!(
            r#"
read -r init
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionId":"pi-int","model":{{"id":"m1","contextWindow":200000}}}}}}'
read -r p1
echo '{{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{{"disposition":"started"}}}}'
echo '{{"type":"message_update","assistantMessageEvent":{{"type":"text_delta","delta":"turn1"}}}}'
echo '{{"type":"agent_settled"}}'
read -r stats1
echo 'not valid json at all'
echo '{{"type":"extension_ui_request","id":"ui-late-1","method":"input","title":"Late prompt"}}'
read -r ui_reply
printf '%s\n' "$ui_reply" > '{}'
echo '{{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":44000,"contextWindow":200000}}}}}}'
read -r p2
echo '{{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{{"disposition":"started"}}}}'
echo '{{"type":"message_update","assistantMessageEvent":{{"type":"text_delta","delta":"turn2"}}}}'
echo '{{"type":"message_end","message":{{"role":"assistant","stopReason":"stop","usage":{{"totalTokens":66000}}}}}}'
echo '{{"type":"agent_settled"}}'
read -r stats2
echo '{{"id":"stats-5","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":66000,"contextWindow":200000}}}}}}'
exec sleep 30
"#,
            ui_log.display()
        );
        let mgr2 = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script2.into()],
                },
                ..Default::default()
            },
        ));
        let mut ev2 = mgr2.subscribe_events();
        let s2 = mgr2
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir2.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev2, &s2.id, SessionStatus::Idle).await;

        mgr2.prompt(&s2.id, "one".into()).await.unwrap();
        wait_for_status(&mut ev2, &s2.id, SessionStatus::Running).await;
        let t1 = wait_for_status(&mut ev2, &s2.id, SessionStatus::Idle).await;
        assert_eq!(t1.context_usage.expect("turn 1 stats").used_tokens, 44_000);
        let reply_raw = std::fs::read_to_string(&ui_log).expect("ui_reply written");
        let reply_json: Value = serde_json::from_str(reply_raw.trim()).unwrap();
        assert_eq!(reply_json["type"], "extension_ui_response");
        assert_eq!(reply_json["id"], "ui-late-1");
        assert_eq!(reply_json["cancelled"], true);

        // Turn 2 succeeds cleanly with no poisoned frame buffer.
        mgr2.prompt(&s2.id, "two".into()).await.unwrap();
        wait_for_status(&mut ev2, &s2.id, SessionStatus::Running).await;
        let t2 = wait_for_status(&mut ev2, &s2.id, SessionStatus::Idle).await;
        assert_eq!(t2.context_usage.expect("turn 2 stats").used_tokens, 66_000);
        mgr2.shutdown_all();
    }

    #[tokio::test]
    async fn acp_billing_totals_codex_old_turn_model_switch_and_native_restart_persistence() {
        use super::codex_app::CodexLaunchConfig;
        use cant_protocol::daemon::ModelSwitchMode;

        // 1. ACP: cumulative prompt billing usage.totalTokens=500k MUST NOT yield 250%,
        //    and confirmed same-driver in-place set_model MUST clear context_usage to None.
        let acp_script = r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-1","configOptions":[{"id":"model","currentValue":"fixture-alpha","options":[{"value":"fixture-alpha","name":"Alpha"},{"value":"fixture-beta","name":"Beta"}]}]}}'
read -r p1
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"usage_update","used":30000,"size":200000}}}'
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"t1"}}}}'
echo '{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn"}}'
read -r p2
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"t2"}}}}'
echo '{"jsonrpc":"2.0","id":11,"result":{"stopReason":"end_turn","usage":{"totalTokens":500000,"inputTokens":480000,"outputTokens":20000}}}'
read -r set_model
echo '{"jsonrpc":"2.0","id":12,"result":{"configOptions":[{"id":"model","currentValue":"fixture-beta","options":[{"value":"fixture-alpha","name":"Alpha"},{"value":"fixture-beta","name":"Beta"}]}]}}'
exec sleep 30
"#;
        let acp_fixture = MockAcpFixture::new(acp_script);
        let mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                agy: acp_fixture.launch_config(),
                ..Default::default()
            },
        ));
        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: acp_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        mgr.prompt(&sess.id, "one".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let t1 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        assert_eq!(t1.context_usage.expect("t1 usage").used_tokens, 30_000);

        // Turn 2 has only cumulative billing totalTokens=500k and no usage_update -> stays at 30k/200k (15%).
        mgr.prompt(&sess.id, "two".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let t2 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        let cu2 = t2.context_usage.expect("t2 preserves prior active sample");
        assert_eq!(cu2.used_tokens, 30_000);
        assert!((cu2.percent() - 15.0).abs() < 1e-6);

        // Confirmed same-driver model switch clears context_usage to None until refreshed.
        let (switched, mode) = mgr.set_model(&sess.id, "fixture-beta").await.unwrap();
        assert_eq!(mode, ModelSwitchMode::InPlace);
        assert_eq!(switched.context_usage, None);
        mgr.shutdown_all();

        // 2. Codex: delayed old-turn notification (turnId != active turn_id) is ignored
        //    and does not overwrite used_tokens or cached modelContextWindow.
        let codex_dir = tempfile::tempdir().unwrap();
        let codex_script = r#"
read -r init
echo '{"id":1,"result":{}}'
read -r initialized
read -r thr
echo '{"id":2,"result":{"thread":{"id":"thr-delay-1"}}}'
read -r turn1
echo '{"id":3,"result":{"turn":{"id":"turn-1"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-delay-1","turnId":"turn-1","tokenUsage":{"total":{"totalTokens":60000},"last":{"totalTokens":60000},"modelContextWindow":200000}}}'
echo '{"method":"turn/completed","params":{"threadId":"thr-delay-1","turn":{"id":"turn-1","status":"completed"}}}'
read -r turn2
echo '{"id":4,"result":{"turn":{"id":"turn-2"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-delay-1","turnId":"turn-1","tokenUsage":{"total":{"totalTokens":199000},"last":{"totalTokens":199000},"modelContextWindow":500000}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-delay-1","turnId":"turn-2","tokenUsage":{"total":{"totalTokens":140000},"last":{"totalTokens":80000}}}}'
echo '{"method":"turn/completed","params":{"threadId":"thr-delay-1","turn":{"id":"turn-2","status":"completed"}}}'
exec sleep 30
"#;
        let codex_mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                codex: CodexLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), codex_script.into()],
                },
                ..Default::default()
            },
        ));
        let mut codex_ev = codex_mgr.subscribe_events();
        let cs = codex_mgr
            .start_session(StartSessionOpts {
                driver: "codex".into(),
                cwd: codex_dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut codex_ev, &cs.id, SessionStatus::Idle).await;
        codex_mgr.prompt(&cs.id, "t1".into()).await.unwrap();
        wait_for_status(&mut codex_ev, &cs.id, SessionStatus::Running).await;
        wait_for_status(&mut codex_ev, &cs.id, SessionStatus::Idle).await;
        codex_mgr.prompt(&cs.id, "t2".into()).await.unwrap();
        wait_for_status(&mut codex_ev, &cs.id, SessionStatus::Running).await;
        let c_t2 = wait_for_status(&mut codex_ev, &cs.id, SessionStatus::Idle).await;
        let c_cu = c_t2.context_usage.expect("codex turn 2 usage");
        assert_eq!(c_cu.used_tokens, 80_000);
        // Must remain 200k (cached from turn-1), NOT 500k from the stale turn-1 event during turn-2!
        assert_eq!(c_cu.context_window.get(), 200_000);
        codex_mgr.shutdown_all();

        // 3. Daemon restart + SQLite persistence: native resume keeps context_usage;
        //    non-native fallback (ContextReplay) clears it to None.
        let store_dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(store_dir.path().to_path_buf()),
            ..Default::default()
        };
        let native_script = r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}'
read -r second_line
case "$second_line" in
  *session/load*)
    echo '{"jsonrpc":"2.0","id":2,"result":{"configOptions":[{"id":"model","currentValue":"fixture-alpha"}]}}'
    ;;
  *)
    echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-persist-1","configOptions":[{"id":"model","currentValue":"fixture-alpha"}]}}'
    ;;
esac
read -r p1
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-persist-1","update":{"sessionUpdate":"usage_update","used":72000,"size":200000}}}'
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-persist-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"persisted"}}}}'
echo '{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn"}}'
exec sleep 30
"#;
        let native_fixture = MockAcpFixture::new(native_script);
        let sid = {
            let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: native_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            let s = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: native_fixture.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            mgr.prompt(&s.id, "persist me".into()).await.unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Running).await;
            let done = wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            assert_eq!(
                done.context_usage.expect("turn 1 usage").used_tokens,
                72_000
            );
            mgr.shutdown_all();
            store.shutdown();
            s.id
        };

        // Reopen daemon store -> hydrated hibernated session retains 72k/200k, and native resume preserves it.
        {
            let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: native_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let (hydrated, _) = mgr.session_history(&sid).unwrap();
            assert_eq!(
                hydrated.context_usage.expect("hydrated usage").used_tokens,
                72_000
            );
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&sid, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &sid, SessionStatus::Idle).await;
            assert_eq!(
                resumed
                    .context_usage
                    .expect("native resume retains usage")
                    .used_tokens,
                72_000
            );
            mgr.shutdown_all();
            store.shutdown();
        }

        // Reopen with a non-loadable ACP fixture (forces ContextReplay fallback) -> clears context_usage to None.
        let replay_fixture = MockAcpFixture::new(
            r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-replay-2","configOptions":[{"id":"model","currentValue":"fixture-alpha"}]}}'
exec sleep 30
"#,
        );
        {
            let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: replay_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&sid, false).await.unwrap();
            let replayed = wait_for_status(&mut ev, &sid, SessionStatus::Idle).await;
            assert_eq!(
                replayed.context_usage, None,
                "non-native ContextReplay fallback must clear stale usage"
            );
            mgr.shutdown_all();
            store.shutdown();
        }
    }

    #[tokio::test]
    async fn pi_post_settle_seals_reply_against_deferred_run_and_bounds_non_draining_writes() {
        use super::pi_rpc::PiLaunchConfig;

        // 1. Sealed A -> agent_start -> delta/error B -> stats-A: only A is streamed/committed.
        let dir1 = tempfile::tempdir().unwrap();
        let script1 = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-seal","model":{"id":"m1","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Answer A"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"Answer A"}],"usage":{"totalTokens":51000}}}'
echo '{"type":"agent_settled"}'
read -r stats1
echo '{"type":"agent_start"}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"LEAKED B"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"error","reason":"DEFERRED B ERROR"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"DEFERRED B ERROR","content":[{"type":"text","text":"LEAKED B"}]}}'
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":51000,"contextWindow":200000}}}'
exec sleep 30
"#;
        let mgr1 = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script1.into()],
                },
                ..Default::default()
            },
        ));
        let mut ev1 = mgr1.subscribe_events();
        let s1 = mgr1
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir1.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev1, &s1.id, SessionStatus::Idle).await;

        mgr1.prompt(&s1.id, "ask A".into()).await.unwrap();
        let mut streamed = String::new();
        let idle1 = timeout(Duration::from_secs(5), async {
            let mut saw_running = false;
            loop {
                match ev1.recv().await {
                    Ok((sid, DaemonEvent::SessionDelta { text, .. })) if sid == s1.id => {
                        streamed.push_str(&text);
                    }
                    Ok((sid, DaemonEvent::SessionUpdated { session })) if sid == s1.id => {
                        if session.status == SessionStatus::Running {
                            saw_running = true;
                        } else if saw_running && session.status == SessionStatus::Idle {
                            return session;
                        }
                    }
                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(e) => panic!("event stream closed: {e}"),
                }
            }
        })
        .await
        .expect("turn A settles");

        assert_eq!(
            streamed, "Answer A",
            "deferred run B must not stream into A"
        );
        assert_eq!(
            idle1.last_error, None,
            "deferred error B must not set A error"
        );
        assert_eq!(
            idle1.context_usage.expect("stats-A captured").used_tokens,
            51_000
        );
        let (_, turns1) = mgr1.session_history(&s1.id).unwrap();
        let assistant_turns: Vec<&str> = turns1
            .iter()
            .filter(|t| t.role == "assistant")
            .map(|t| t.text.as_str())
            .collect();
        assert_eq!(assistant_turns, vec!["Answer A"]);
        mgr1.shutdown_all();

        // 2. Non-draining child flooding extension_ui_request fills stdin pipe; the single
        //    500 ms deadline bounds writes & reads so TurnComplete always commits promptly.
        let dir2 = tempfile::tempdir().unwrap();
        let script2 = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-flood","model":{"id":"m1","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Bounded A"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"Bounded A"}],"usage":{"totalTokens":60000}}}'
echo '{"type":"agent_settled"}'
# Stop reading stdin completely and flood 2000 UI requests (>200 KiB of replies > 64 KiB pipe).
pad="xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"
i=0
while [ "$i" -lt 2000 ]; do
  printf '{"type":"extension_ui_request","id":"ui-%s-%s","method":"confirm","title":"Flood"}\n' "$i" "$pad"
  i=$((i + 1))
done
exec sleep 30
"#;
        let mgr2 = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script2.into()],
                },
                ..Default::default()
            },
        ));
        let mut ev2 = mgr2.subscribe_events();
        let s2 = mgr2
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir2.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev2, &s2.id, SessionStatus::Idle).await;

        let started = std::time::Instant::now();
        mgr2.prompt(&s2.id, "flood".into()).await.unwrap();
        wait_for_status(&mut ev2, &s2.id, SessionStatus::Running).await;
        let idle2 = wait_for_status(&mut ev2, &s2.id, SessionStatus::Idle).await;
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "post-settle flood took too long: {:?}",
            started.elapsed()
        );
        assert_eq!(idle2.last_error, None);
        assert_eq!(
            idle2
                .context_usage
                .expect("message_end usage preserved on write timeout")
                .used_tokens,
            60_000
        );
        let (_, turns2) = mgr2.session_history(&s2.id).unwrap();
        assert!(turns2
            .iter()
            .any(|t| t.role == "assistant" && t.text == "Bounded A"));
        mgr2.shutdown_all();
    }

    #[tokio::test]
    async fn pi_and_codex_native_resume_checks_observed_model_and_window() {
        use super::codex_app::CodexLaunchConfig;
        use super::pi_rpc::PiLaunchConfig;

        // 1. Pi native resume: same model/window retains usage & keeps user alias intact;
        //    different window (even with default model=None) or fallback model clears usage.
        let store_dir = tempfile::tempdir().unwrap();
        let pi_cwd = tempfile::tempdir().unwrap();
        let pi_file = pi_cwd.path().join("pi-session.jsonl");
        std::fs::write(&pi_file, "{\"type\":\"session\"}\n").unwrap();
        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(store_dir.path().to_path_buf()),
            ..Default::default()
        };
        let pi_script = |provider: &str, model_id: &str, window: u64| {
            format!(
                r#"
read -r init
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionFile":"{}","sessionId":"pi-res","model":{{"provider":"{}","id":"{}","contextWindow":{}}}}}}}'
read -r p1
echo '{{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{{"disposition":"started"}}}}'
echo '{{"type":"message_end","message":{{"role":"assistant","stopReason":"stop","content":[{{"type":"text","text":"ok"}}],"usage":{{"totalTokens":170000}}}}}}'
echo '{{"type":"agent_settled"}}'
read -r stats1
echo '{{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":170000,"contextWindow":{}}}}}}}'
exec sleep 30
"#,
                pi_file.display(),
                provider,
                model_id,
                window,
                window
            )
        };
        let (sid_aliased, sid_default) = {
            let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    pi: PiLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec![
                            "-c".into(),
                            pi_script("anthropic", "claude-opus-5-5", 200_000).into(),
                        ],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            // This test specifically verifies native resume at 170k/200k (85%) without auto-rotation.
            mgr.set_context_config_override(Some(crate::config::ContextConfig {
                auto_rotate_percent: None,
                ..Default::default()
            }));
            let mut ev = mgr.subscribe_events();
            let s_alias = mgr
                .start_session(StartSessionOpts {
                    driver: "pi".into(),
                    cwd: pi_cwd.path().to_string_lossy().into_owned(),
                    model: Some("anthropic/claude-opus-5-5:high".into()),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &s_alias.id, SessionStatus::Idle).await;
            mgr.prompt(&s_alias.id, "t1".into()).await.unwrap();
            wait_for_status(&mut ev, &s_alias.id, SessionStatus::Running).await;
            let done_a = wait_for_status(&mut ev, &s_alias.id, SessionStatus::Idle).await;
            assert_eq!(
                done_a.context_usage.expect("alias usage").used_tokens,
                170_000
            );

            let s_def = mgr
                .start_session(StartSessionOpts {
                    driver: "pi".into(),
                    cwd: pi_cwd.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &s_def.id, SessionStatus::Idle).await;
            mgr.prompt(&s_def.id, "t1".into()).await.unwrap();
            wait_for_status(&mut ev, &s_def.id, SessionStatus::Running).await;
            let done_d = wait_for_status(&mut ev, &s_def.id, SessionStatus::Idle).await;
            assert_eq!(
                done_d.context_usage.expect("default usage").used_tokens,
                170_000
            );
            mgr.shutdown_all();
            store.shutdown();
            (s_alias.id, s_def.id)
        };

        // Same model + same 200k window -> retains 170k/200k AND keeps `:high` user alias intact.
        {
            let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    pi: PiLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec![
                            "-c".into(),
                            pi_script("anthropic", "claude-opus-5-5", 200_000).into(),
                        ],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&sid_aliased, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &sid_aliased, SessionStatus::Idle).await;
            assert_eq!(
                resumed.model.as_deref(),
                Some("anthropic/claude-opus-5-5:high"),
                "must not rewrite user model alias"
            );
            assert_eq!(
                resumed
                    .context_usage
                    .expect("same model/window retained")
                    .used_tokens,
                170_000
            );
            mgr.shutdown_all();
            store.shutdown();
        }

        // Silent fallback on same Pi file to a 400k model -> clears BOTH configured-alias and default-model sessions.
        {
            let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    pi: PiLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec![
                            "-c".into(),
                            pi_script("openai", "gpt-fallback", 400_000).into(),
                        ],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&sid_aliased, false).await.unwrap();
            let r_alias = wait_for_status(&mut ev, &sid_aliased, SessionStatus::Idle).await;
            assert_eq!(r_alias.context_usage, None);

            mgr.wake_session(&sid_default, false).await.unwrap();
            let r_def = wait_for_status(&mut ev, &sid_default, SessionStatus::Idle).await;
            assert_eq!(
                r_def.context_usage, None,
                "400k window mismatch on default-model Pi resume must clear stale 200k usage"
            );
            mgr.shutdown_all();
            store.shutdown();
        }

        // 2. Codex native resume: same model retains usage; different observed model clears usage.
        let codex_store_dir = tempfile::tempdir().unwrap();
        let codex_cwd = tempfile::tempdir().unwrap();
        let codex_cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(codex_store_dir.path().to_path_buf()),
            ..Default::default()
        };
        let codex_script = |reported_model: &str| {
            format!(
                r#"
read -r init
echo '{{"id":1,"result":{{}}}}'
read -r initialized
read -r req
case "$req" in
  *thread/resume*)
    echo '{{"id":2,"result":{{"thread":{{"id":"thr-nat-1"}},"model":"{reported_model}"}}}}'
    ;;
  *)
    echo '{{"id":2,"result":{{"thread":{{"id":"thr-nat-1"}},"model":"{reported_model}"}}}}'
    ;;
esac
read -r turn1
echo '{{"id":3,"result":{{"turn":{{"id":"turn-1"}}}}}}'
echo '{{"method":"thread/tokenUsage/updated","params":{{"threadId":"thr-nat-1","turnId":"turn-1","tokenUsage":{{"total":{{"totalTokens":80000}},"last":{{"totalTokens":80000}},"modelContextWindow":200000}}}}}}'
echo '{{"method":"turn/completed","params":{{"threadId":"thr-nat-1","turn":{{"id":"turn-1","status":"completed"}}}}}}'
exec sleep 30
"#
            )
        };
        let codex_sid = {
            let store = Arc::new(crate::store::StateStore::open(&codex_cfg).unwrap().0);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    codex: CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec!["-c".into(), codex_script("gpt-6.3-astra").into()],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            let s = mgr
                .start_session(StartSessionOpts {
                    driver: "codex".into(),
                    cwd: codex_cwd.path().to_string_lossy().into_owned(),
                    model: Some("gpt-6.3-astra".into()),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            mgr.prompt(&s.id, "t1".into()).await.unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Running).await;
            let done = wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            assert_eq!(done.context_usage.expect("codex usage").used_tokens, 80_000);
            mgr.shutdown_all();
            store.shutdown();
            s.id
        };

        // Same model on thread/resume -> retains 80k/200k.
        {
            let store = Arc::new(crate::store::StateStore::open(&codex_cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    codex: CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec!["-c".into(), codex_script("gpt-6.3-astra").into()],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&codex_sid, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &codex_sid, SessionStatus::Idle).await;
            assert_eq!(
                resumed
                    .context_usage
                    .expect("codex same model retained")
                    .used_tokens,
                80_000
            );
            mgr.shutdown_all();
            store.shutdown();
        }

        // Different model on thread/resume -> clears stale usage.
        {
            let store = Arc::new(crate::store::StateStore::open(&codex_cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    codex: CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec!["-c".into(), codex_script("gpt-5.4-mini").into()],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&codex_sid, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &codex_sid, SessionStatus::Idle).await;
            assert_eq!(
                resumed.context_usage, None,
                "different Codex model on thread/resume must clear stale usage"
            );
            mgr.shutdown_all();
            store.shutdown();
        }

        // 3. Default Codex (model: None, no modelContextWindow on thread/resume):
        //    persisted observed model on ContextUsage retains A -> A and clears A -> B.
        let def_codex_store_dir = tempfile::tempdir().unwrap();
        let def_codex_cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(def_codex_store_dir.path().to_path_buf()),
            ..Default::default()
        };
        let def_codex_sid = {
            let store = Arc::new(crate::store::StateStore::open(&def_codex_cfg).unwrap().0);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    codex: CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec!["-c".into(), codex_script("gpt-6.3-astra").into()],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            let s = mgr
                .start_session(StartSessionOpts {
                    driver: "codex".into(),
                    cwd: codex_cwd.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            mgr.prompt(&s.id, "t1".into()).await.unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Running).await;
            let done = wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            assert_eq!(done.model, None, "default session keeps summary.model None");
            let cu = done.context_usage.expect("default codex usage");
            assert_eq!(cu.used_tokens, 80_000);
            assert_eq!(cu.model.as_deref(), Some("gpt-6.3-astra"));
            mgr.shutdown_all();
            store.shutdown();
            s.id
        };

        // Default Codex A -> A (no modelContextWindow on resume) retains 80k/200k.
        {
            let store = Arc::new(crate::store::StateStore::open(&def_codex_cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    codex: CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec!["-c".into(), codex_script("gpt-6.3-astra").into()],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&def_codex_sid, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &def_codex_sid, SessionStatus::Idle).await;
            assert_eq!(resumed.model, None);
            assert_eq!(
                resumed
                    .context_usage
                    .expect("default codex A->A retained")
                    .used_tokens,
                80_000
            );
            mgr.shutdown_all();
            store.shutdown();
        }

        // Default Codex A -> B (no modelContextWindow on resume) clears stale usage.
        {
            let store = Arc::new(crate::store::StateStore::open(&def_codex_cfg).unwrap().0);
            store.reconcile_previous_epoch().unwrap();
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    codex: CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: vec!["-c".into(), codex_script("gpt-5.4-mini").into()],
                    },
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&def_codex_sid, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &def_codex_sid, SessionStatus::Idle).await;
            assert_eq!(resumed.model, None);
            assert_eq!(
                resumed.context_usage, None,
                "default codex A->B without modelContextWindow must clear stale usage"
            );
            mgr.shutdown_all();
            store.shutdown();
        }
    }

    fn usage_store(dir: &Path) -> Arc<StateStore> {
        Arc::new(
            StateStore::open(&PersistenceConfig {
                data_dir: Some(dir.to_owned()),
                ..Default::default()
            })
            .unwrap()
            .0,
        )
    }

    fn usage_rows(dir: &Path) -> Vec<Value> {
        let mut logs = fs::read_dir(dir.join("session-usage"))
            .unwrap()
            .map(|file| file.unwrap().path())
            .collect::<Vec<_>>();
        logs.sort();
        logs.iter()
            .flat_map(|path| {
                fs::read_to_string(path)
                    .unwrap()
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn wait_for_billing(dir: &Path, n: usize) -> Vec<Value> {
        timeout(Duration::from_secs(3), async {
            loop {
                if dir.join("session-usage").is_dir() {
                    let rows = usage_rows(dir);
                    if rows.len() >= n {
                        return rows;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn billed_cancel_and_transport_failure_keep_their_own_tool_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"demo","model":{"id":"demo","contextWindow":10000}}}'
read -r first
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"tool_execution_start","toolName":"test","toolCallId":"a"}'
echo '{"type":"tool_execution_end","toolName":"test","toolCallId":"a","isError":true}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"cancelled","usage":{"input":19}}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":19,"contextWindow":10000}}}'
read -r second
echo '{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"error","usage":{"input":37}}}'
exit 1
"#;
        let store = usage_store(dir.path());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(store.clone())),
            InteractiveLaunchConfig {
                pi: super::pi_rpc::PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), script.into()],
                },
                ..Default::default()
            },
            store.clone(),
        ));
        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        mgr.prompt(&sess.id, "cancel".into()).await.unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        mgr.prompt(&sess.id, "fail".into()).await.unwrap();
        let rows = wait_for_billing(dir.path(), 2).await;
        assert_eq!(rows.len(), 2);
        for (n, row) in rows.iter().enumerate() {
            assert_eq!(row["handle_turn"], n + 1);
            assert_eq!(row["tool_calls"], 1 - n);
            assert_eq!(row["tool_errors"], 1 - n);
            assert_eq!(row["usage"]["input_tokens"], [19, 37][n]);
            assert!(row["turn_ms"].as_u64().unwrap() >= row["tool_ms"].as_u64().unwrap());
            assert!(row.get("rotated").is_none());
        }
        assert_eq!(rows[0]["context_percent"], 0.19);
        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn auto_rotation_exact_threshold_no_loop_and_estimated_never_triggers() {
        use super::pi_rpc::PiLaunchConfig;
        use crate::config::ContextConfig;
        use crate::store::context::CheckpointTrigger;
        use cant_protocol::daemon::ContextUsageSource;

        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("agy_prompts.log");
        let spawn_count = dir.path().join("agy_spawns.log");
        // Mock ACP script:
        // - Logs each spawn and each prompt line
        // - Emits 85% Exact usage on every turn (tests: turn 1 rotates, fresh handle turn 0 does NOT loop, turn 2 rotates again!)
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
echo "spawn" >> {spawn_log:?}
while IFS= read -r line; do
  printf '%s\n' "$line" >> {prompt_log:?}
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":85000,"size":100000}}}}}}'
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"turn reply"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\",\"usage\":{{\"inputTokens\":41}}}}}}"
  fi
done
"#,
            spawn_log = spawn_count,
            prompt_log = prompt_log
        ));

        let store = usage_store(dir.path());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(sess.auto_rotate_percent, Some(80));
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        // Turn 1 hits 85% Exact -> auto-rotates cleanly at turn end to Hibernated with cleared context_usage.
        mgr.prompt(&sess.id, "initial task payload".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let rotated = wait_for_status(&mut events, &sess.id, SessionStatus::Hibernated).await;
        assert_eq!(
            rotated.context_usage, None,
            "rotation must clear context_usage"
        );
        let cp1 = rotated
            .active_checkpoint_id
            .clone()
            .expect("auto-rotation must set active_checkpoint_id");
        let cp1_row = store.get_context_checkpoint(&cp1).unwrap().unwrap();
        assert_eq!(cp1_row.trigger, CheckpointTrigger::AutoThreshold);
        assert!(cp1_row.projected_seed.contains("initial task payload"));

        // Wake with next prompt on fresh handle:
        // Opening turn ALSO reports 85% Exact, but MUST NOT immediately re-rotate on turn 0 (anti-loop guard)!
        mgr.prompt(&sess.id, "work after rotation".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let after_t0 = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert_eq!(after_t0.active_checkpoint_id.as_deref(), Some(cp1.as_str()));
        assert_eq!(
            after_t0.context_usage.as_ref().map(|u| u.used_tokens),
            Some(85_000)
        );
        // Verify opening prompt on fresh handle received projected_seed and suppressed legacy replay!
        let logged_prompts = std::fs::read_to_string(&prompt_log).unwrap();
        assert_eq!(logged_prompts.matches("(ctx/log)").count(), 1);
        assert!(logged_prompts.contains("(ctx/frame "));
        assert!(!logged_prompts.contains("ctx.frame(") && !logged_prompts.contains("ctx.log("));
        assert!(
            logged_prompts.contains(&format!("[context-checkpoint {cp1}]")),
            "rotated handle must receive checkpoint projected_seed: {logged_prompts}"
        );
        assert!(
            !logged_prompts.contains("[resumed-session-context]"),
            "legacy 10x800B replay must be suppressed when checkpoint seed applies"
        );
        assert_eq!(
            std::fs::read_to_string(&spawn_count)
                .unwrap()
                .lines()
                .count(),
            2,
            "fresh handle must have spawned once on wake without looping"
        );

        // Turn 2 on the rotated handle hits 85% Exact -> now rotates to cp2 (chained to parent cp1)!
        mgr.prompt(&sess.id, "second turn on rotated handle".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let rotated2 = wait_for_status(&mut events, &sess.id, SessionStatus::Hibernated).await;
        assert_eq!(rotated2.context_usage, None);
        let cp2 = rotated2
            .active_checkpoint_id
            .expect("second auto checkpoint");
        assert_ne!(cp2, cp1);
        let cp2_row = store.get_context_checkpoint(&cp2).unwrap().unwrap();
        assert_eq!(cp2_row.parent_cp_id.as_deref(), Some(cp1.as_str()));
        let billed = usage_rows(dir.path());
        assert_eq!(billed.len(), 3);
        assert_eq!(billed[0]["rotated"], "usage");
        assert_eq!(billed[0]["handle_turn"], 1);
        assert_eq!(billed[1]["handle_turn"], 1);
        assert!(billed[1].get("rotated").is_none());
        assert_eq!(billed[2]["handle_turn"], 2);
        assert_eq!(billed[2]["rotated"], "usage");
        assert_eq!(billed[2]["context_tokens"], 85000);
        assert_eq!(billed[2]["context_percent"], 85.0);
        assert_eq!(billed[2]["usage"]["input_tokens"], 41);
        mgr.shutdown_all();

        // Estimated usage >= 80% on Pi MUST NEVER trigger auto-rotation!
        let pi_dir = tempfile::tempdir().unwrap();
        let pi_script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-est-1","model":{"id":"test-m","contextWindow":100000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"est ok"}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"tokens":{"total":90000},"contextUsage":{"tokens":90000,"contextWindow":100000,"percent":90}}}'
exec sleep 30
"#;
        let pi_store = Arc::new(crate::store::StateStore::in_memory());
        let pi_mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&pi_store))),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), pi_script.into()],
                },
                ..Default::default()
            },
            Arc::clone(&pi_store),
        ));
        pi_mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));
        let mut pi_ev = pi_mgr.subscribe_events();
        let pi_s = pi_mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: pi_dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut pi_ev, &pi_s.id, SessionStatus::Idle).await;
        pi_mgr
            .prompt(&pi_s.id, "estimated check".into())
            .await
            .unwrap();
        wait_for_status(&mut pi_ev, &pi_s.id, SessionStatus::Running).await;
        let pi_idle = wait_for_status(&mut pi_ev, &pi_s.id, SessionStatus::Idle).await;
        let est = pi_idle.context_usage.expect("estimated usage present");
        assert_eq!(est.source, ContextUsageSource::Estimated);
        assert!(est.percent() >= 80.0);
        // Give a brief settle window and confirm it stayed Idle (NOT Hibernated) with no checkpoints!
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        let listed = pi_mgr.list_sessions().0;
        let cur = listed.iter().find(|s| s.id == pi_s.id).unwrap();
        assert_eq!(cur.status, SessionStatus::Idle);
        assert_eq!(cur.active_checkpoint_id, None);
        assert!(pi_store
            .list_context_checkpoints(&pi_s.id, 10)
            .unwrap()
            .is_empty());
        pi_mgr.shutdown_all();
    }

    fn assert_monty_recovery(prompt: &str) {
        let (_, advice) = prompt.split_once("[context recovery · Monty]").unwrap();
        assert_eq!(advice.matches("ctx.frame(frame_id)").count(), 1);
        assert_eq!(advice.matches("ctx.log()").count(), 1);
        assert!(advice.contains("Do not replay"));
        assert!(
            !advice.contains("(ctx/")
                && !advice.contains("ctx_frame(")
                && !advice.contains("ctx_log(")
        );
    }

    #[tokio::test]
    async fn pi_rotation_allocates_brand_new_session_file_and_injects_checkpoint_seed() {
        use super::pi_rpc::PiLaunchConfig;
        use crate::config::ContextConfig;

        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("state");
        let work_dir = dir.path().join("work");
        std::fs::create_dir_all(&work_dir).unwrap();
        let sessions_log = dir.path().join("pi_session_files.log");
        let prompts_log = dir.path().join("pi_prompts.log");
        let script_path = dir.path().join("mock_pi_rot.sh");
        std::fs::write(
            &script_path,
            format!(
                r#"#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.10.0-mock"
  exit 0
fi
sf=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--session" ]; then
    sf="$2"
    shift 2
  else
    shift
  fi
done
echo "$sf" >> {sessions_log:?}
if [ -n "$sf" ]; then
  echo '{{"type":"session"}}' >> "$sf"
fi
read -r init
echo "{{\"id\":\"init-1\",\"type\":\"response\",\"command\":\"get_state\",\"success\":true,\"data\":{{\"sessionId\":\"pi-rot\",\"sessionFile\":\"$sf\",\"model\":{{\"id\":\"test-m\",\"contextWindow\":100000}}}}}}"
while IFS= read -r line; do
  req_id=$(printf '%s\n' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
  case "$line" in
    *'"type":"prompt"'*)
      printf '%s\n' "$line" >> {prompts_log:?}
      echo "{{\"id\":\"$req_id\",\"type\":\"response\",\"command\":\"prompt\",\"success\":true,\"data\":{{\"disposition\":\"started\"}}}}"
      echo '{{"type":"message_update","assistantMessageEvent":{{"type":"text_delta","delta":"pi turn done"}}}}'
      echo '{{"type":"message_end","message":{{"role":"assistant","stopReason":"stop","usage":{{"input":85000,"output":1000,"cacheRead":0,"cacheWrite":0,"totalTokens":86000}}}}}}'
      echo '{{"type":"agent_settled"}}'
      ;;
    *'"type":"get_session_stats"'*)
      echo "{{\"id\":\"$req_id\",\"type\":\"response\",\"command\":\"get_session_stats\",\"success\":true,\"data\":{{\"tokens\":{{\"total\":86000}},\"contextUsage\":{{\"tokens\":86000,\"contextWindow\":100000,\"percent\":86.0}}}}}}"
      ;;
  esac
done
"#,
                sessions_log = sessions_log,
                prompts_log = prompts_log
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script_path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(store_dir),
            ..Default::default()
        };
        let store = Arc::new(crate::store::StateStore::open(&cfg).unwrap().0);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::build(
            comms,
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: script_path.to_string_lossy().into_owned().into(),
                    prefix_args: vec![],
                },
                ..Default::default()
            },
            Some(store.clone()),
            Arc::new(JobManager::new(Default::default())),
            crate::language::TEST_MONTY,
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: work_dir.to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        // Turn 1 hits 86% Exact -> rotates to Hibernated.
        mgr.prompt(&sess.id, "pi turn one".into()).await.unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let rotated = wait_for_status(&mut events, &sess.id, SessionStatus::Hibernated).await;
        let cp_id = rotated.active_checkpoint_id.expect("pi rotated checkpoint");
        assert_eq!(rotated.context_usage, None);

        // Turn 2 wakes Pi on a brand-new unused session file path!
        mgr.prompt(&sess.id, "pi turn two".into()).await.unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        let files: Vec<String> = std::fs::read_to_string(&sessions_log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(files.len(), 2, "expected 2 Pi launches: {files:?}");
        assert_ne!(
            files[0], files[1],
            "rotated Pi MUST use a brand-new session file path, never reuse the old non-empty JSONL"
        );
        assert!(
            files[1].contains(&cp_id),
            "rotated Pi session file should encode checkpoint id: {}",
            files[1]
        );
        assert!(
            std::fs::metadata(&files[0]).unwrap().len() > 0,
            "old Pi session file remained non-empty and isolated"
        );
        let prompts = std::fs::read_to_string(&prompts_log).unwrap();
        assert!(prompts.contains(&format!("[context-checkpoint {cp_id}]")));
        assert!(!prompts.contains("[resumed-session-context]"));
        assert!(!prompts.contains("(ctx/"));
        assert_monty_recovery(&prompts);

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn deferred_rotation_preserves_room_membership_watches_env_and_turns() {
        for language in [crate::language::TEST_MONTY, crate::language::TEST_JANET] {
            check_watch_rotation(language).await;
        }
    }

    async fn check_watch_rotation(language: crate::language::Language) {
        use crate::store::context::{CheckpointTrigger, CreateCheckpointRequest};
        use cant_protocol::daemon::RoomBindingKind;

        let dir = tempfile::tempdir().unwrap();
        let prompts_log = dir.path().join("room_prompts.log");
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  printf '%s\n' "$line" >> {prompts_log:?}
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"room ack"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#,
            prompts_log = prompts_log
        ));

        let store = Arc::new(crate::store::StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let room = comms
            .open_channel(
                "human",
                agy_fixture.dir.path(),
                crate::comms::OpenChannelOpts {
                    name: Some("#lab".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        let _ = comms.room_env_set(
            "human",
            Some(&room.id),
            crate::comms::env::RoomSetOpts {
                name: "digest".into(),
                kind: RoomBindingKind::Value {
                    value: json!({"goal": "preserve watches across rotation"}),
                },
                doc: None,
                shared: true,
                expectation: crate::comms::env::CasExpectation::Any,
            },
        );

        let mgr = Arc::new(SessionManager::build(
            Arc::clone(&comms),
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Some(Arc::clone(&store)),
            Arc::new(JobManager::new(Default::default())),
            language,
        ));
        mgr.start_channel_router();

        let mut events = mgr.subscribe_events();
        let peer = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                channel: Some(room.id.clone()),
                handle: Some("watcher".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

        // Arm a room/watch on worker/status == "done".
        let (_, watch) = comms
            .room_env_watch(
                &peer.id,
                Some(&room.id),
                "worker/status",
                crate::comms::env::RoomWatchFilter::FieldEquals {
                    field: "status".into(),
                    value: json!("done"),
                },
                true,
                Some("resume after worker finishes".into()),
            )
            .unwrap();
        assert!(!watch.id.is_empty());

        // Run turn 1 so session_turns and durable context_frames are populated.
        mgr.prompt(&peer.id, "initial room turn".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &peer.id, SessionStatus::Running).await;
        wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;
        store.flush();
        let turns_before = mgr.session_history(&peer.id).unwrap().1.len();
        assert!(turns_before >= 2);

        // Create checkpoint and schedule rotation cleanly (NOT SessionReset!).
        let cp = store
            .create_context_checkpoint(CreateCheckpointRequest {
                session_id: peer.id.clone(),
                channel_id: Some(room.id.clone()),
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Paused waiting for worker/status".into(),
                pins: serde_json::Map::new(),
                digest_rev: comms.room_digest_rev(&room.id),
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 8,
                max_seed_tokens: 12_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: now_ms(),
            })
            .unwrap();
        assert!(mgr.schedule_rotation(&peer.id, cp.id.clone()).unwrap());
        let rotated = wait_for_status(&mut events, &peer.id, SessionStatus::Hibernated).await;
        assert_eq!(
            rotated.active_checkpoint_id.as_deref(),
            Some(cp.id.as_str())
        );
        assert_eq!(rotated.context_usage, None);

        // Verify room membership, room/env bindings, armed watch, and historical turns ALL survived!
        assert_eq!(
            mgr.session_history(&peer.id).unwrap().1.len(),
            turns_before,
            "deferred rotation must preserve historical session_turns"
        );
        assert_eq!(
            mgr.room_channel_for_session(&peer.id).as_deref(),
            Some(room.id.as_str())
        );
        let (_, watches) = comms.room_env_watches(&peer.id, Some(&room.id)).unwrap();
        assert_eq!(watches.len(), 1, "armed room/watch MUST survive rotation");

        // Trigger the armed watch -> rotated peer wakes automatically on a fresh handle
        // receiving BOTH the checkpoint projected_seed AND the [room-watch] notification!
        comms.touch_peer("worker-1", agy_fixture.dir.path(), HarnessKind::Worker);
        comms
            .join_channel("worker-1", agy_fixture.dir.path(), &room.id)
            .unwrap();
        let _ = comms.announce(
            "worker-1",
            agy_fixture.dir.path(),
            Some("worker"),
            None,
            None,
        );
        let _ = comms.room_env_set(
            "worker-1",
            Some(&room.id),
            crate::comms::env::RoomSetOpts {
                name: "status".into(),
                kind: RoomBindingKind::Value {
                    value: json!({"status": "done"}),
                },
                doc: None,
                shared: false,
                expectation: crate::comms::env::CasExpectation::Any,
            },
        );

        wait_for_status(&mut events, &peer.id, SessionStatus::Running).await;
        wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

        let prompts = std::fs::read_to_string(&prompts_log).unwrap();
        assert!(
            prompts.contains(&format!("[context-checkpoint {}]", cp.id)),
            "watch wakeup must inject checkpoint projected_seed: {prompts}"
        );
        assert!(
            prompts.contains("[room-watch"),
            "watch wakeup must deliver the room-watch notice: {prompts}"
        );
        assert!(prompts.contains("Paused waiting for worker/status"));
        if language.id == "janet" {
            let (_, after) = prompts.split_once("[context recovery · Janet]").unwrap();
            assert_eq!(after.matches("[workbench-context]").count(), 1);
            assert_eq!(after.matches("room/publish-fn").count(), 1);
            assert!(after.contains("[room-watch") && !after.contains("room.set_fn"));
        }

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn strict_imported_session_is_excluded_from_auto_and_manual_rotation() {
        use crate::config::ContextConfig;
        use crate::store::context::{
            CheckpointTrigger, CreateCheckpointRequest, FrameKind, NewContextFrame,
        };

        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("import_prompts.log");
        // Mock ACP that supports native loadSession and reports 85% Exact usage on every turn.
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/load"'*)
      id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
      echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"configOptions\":[]}}}}"
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' "$line" >> {prompt_log:?}
      id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
      echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-imported","update":{{"sessionUpdate":"usage_update","used":85000,"size":100000}}}}}}'
      echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-imported","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"imported ack"}}}}}}}}'
      echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      ;;
  esac
done
"#,
            prompt_log = prompt_log
        ));

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let sid = "sess_strict_import";
        let handle_json = serde_json::to_string(&DriverSessionHandle::Agy {
            acp_session_id: "acp-imported".into(),
            supports_load: true,
        })
        .unwrap();
        let room_id = {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let room = comms
                .open_channel(
                    "cli",
                    agy_fixture.dir.path(),
                    OpenChannelOpts {
                        name: Some("imported-room".into()),
                        ..Default::default()
                    },
                )
                .unwrap()
                .channel
                .id;
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(crate::config::GuestId::Janet.into()),
                summary: SessionSummary {
                    id: sid.into(),
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    model: None,
                    available_models: Vec::new(),
                    channel_id: Some(room.clone()),
                    handle: Some("imported".into()),
                    parent_session_id: None,
                    role: AgentRole::Peer,
                    status: SessionStatus::Hibernated,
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
                daemon_epoch_id: None,
                driver_handle_json: Some(handle_json),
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
            let conn = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
            conn.execute(
                "INSERT INTO conversation_imports
                    (request_key, intent, source_key, created_room, import_id, channel_id, session_id, first_seq, last_seq)
                 VALUES ('req-1', 'continue', 'src-1', 1, 'imp-1', ?1, ?2, 1, 1)",
                rusqlite::params![&room, sid],
            )
            .unwrap();
            room
        };

        // Boot 1: strict imported session reports auto_rotate_percent = None and refuses rotation.
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: Some(80),
                ..Default::default()
            }));

            let listed = mgr.list_sessions().0;
            let imported_sum = listed.iter().find(|s| s.id == sid).unwrap();
            assert_eq!(
                imported_sum.auto_rotate_percent, None,
                "strict imported sessions must report auto_rotate_percent = None"
            );

            let mut events = mgr.subscribe_events();
            mgr.prompt(sid, "first imported turn".into()).await.unwrap();
            wait_for_status(&mut events, sid, SessionStatus::Running).await;
            let after = wait_for_status(&mut events, sid, SessionStatus::Idle).await;
            assert_eq!(after.active_checkpoint_id, None);
            assert_eq!(after.auto_rotate_percent, None);
            assert_eq!(
                after.context_usage.as_ref().map(|u| u.used_tokens),
                Some(85_000),
                "strict imported session must stay live instead of auto-rotating at 85%"
            );

            // Manual rotation MUST also be rejected cleanly.
            store
                .append_context_frame(NewContextFrame {
                    session_id: sid.into(),
                    channel_id: Some(room_id.clone()),
                    kind: FrameKind::User,
                    summary: None,
                    body: "snapshot note".into(),
                    pinned: false,
                    refs: None,
                    created_at_ms: 200,
                })
                .unwrap();
            let cp = store
                .create_context_checkpoint(CreateCheckpointRequest {
                    session_id: sid.into(),
                    channel_id: Some(room_id.clone()),
                    parent_cp_id: None,
                    since_cp_id: None,
                    brief: "snapshot".into(),
                    pins: serde_json::Map::new(),
                    digest_rev: None,
                    digest_snapshot: None,
                    brief_source: None,
                    recent_full_frames: 8,
                    max_seed_tokens: 12_000,
                    trigger: CheckpointTrigger::Manual,
                    created_at_ms: 201,
                })
                .unwrap();
            let err = mgr
                .schedule_rotation(sid, cp.id)
                .expect_err("manual rotation of strict imported session must fail");
            assert!(err.contains("imported"), "unexpected error: {err}");

            mgr.shutdown_all();
            store.shutdown();
        }

        // Boot 2 (restart): strict imported session STILL has its native handle and wakes cleanly!
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut events = mgr.subscribe_events();
            mgr.prompt(sid, "second imported turn after restart".into())
                .await
                .unwrap();
            wait_for_status(&mut events, sid, SessionStatus::Running).await;
            let after = wait_for_status(&mut events, sid, SessionStatus::Idle).await;
            assert_eq!(after.resume_mode, Some(ResumeMode::Native));
            mgr.shutdown_all();
            store.shutdown();
        }
    }

    #[tokio::test]
    async fn branch_checkpoint_seed_survives_init_and_daemon_restart_before_first_prompt() {
        for language in [crate::language::TEST_MONTY, crate::language::TEST_JANET] {
            check_branch_seed(language).await;
        }
    }

    async fn check_branch_seed(language: crate::language::Language) {
        use crate::store::context::{
            CheckpointTrigger, CreateCheckpointRequest, FrameKind, NewContextFrame,
        };

        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("restart_seed_prompts.log");
        // Mock ACP supporting native loadSession so daemon restart resumes natively!
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":true}}}}}}'
      ;;
    *'"method":"session/new"'*)
      echo '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"acp-branch-native","configOptions":[]}}}}'
      ;;
    *'"method":"session/load"'*)
      id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
      echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"configOptions\":[]}}}}"
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' "$line" >> {prompt_log:?}
      id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
      echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-branch-native","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"seed ok"}}}}}}}}'
      echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      ;;
  esac
done
"#,
            prompt_log = prompt_log
        ));

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };

        // Boot 1: start branch WITHOUT prompting, wait for native init (Idle), then shut down!
        let (child_id, child_cp_id) = {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::build(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Some(Arc::clone(&store)),
                Arc::new(JobManager::new(Default::default())),
                language,
            ));
            store
                .append_context_frame(NewContextFrame {
                    session_id: "sess_parent".into(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: None,
                    body: "Critical parent constraint before restart".into(),
                    pinned: true,
                    refs: None,
                    created_at_ms: 100,
                })
                .unwrap();
            let parent_cp = store
                .create_context_checkpoint(CreateCheckpointRequest {
                    session_id: "sess_parent".into(),
                    channel_id: None,
                    parent_cp_id: None,
                    since_cp_id: None,
                    brief: "Branch mission seed".into(),
                    pins: serde_json::Map::new(),
                    digest_rev: None,
                    digest_snapshot: None,
                    brief_source: None,
                    recent_full_frames: 8,
                    max_seed_tokens: 12_000,
                    trigger: CheckpointTrigger::Manual,
                    created_at_ms: 101,
                })
                .unwrap();

            let mut events = mgr.subscribe_events();
            let child = mgr
                .start_with_checkpoint(
                    StartSessionOpts {
                        driver: "agy".into(),
                        cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                        handle: Some("branch-lazy".into()),
                        ..Default::default()
                    },
                    crate::comms::SessionAdmission::LocalAdmin,
                    parent_cp.id,
                    "sess_parent".into(),
                )
                .unwrap();
            let child_cp_id = child.active_checkpoint_id.clone().unwrap();
            wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;

            // Native handle was saved on init, but NO prompt was delivered yet!
            mgr.shutdown_all();
            store.shutdown();
            (child.id, child_cp_id)
        };

        // Simulate a persisted pre-switch seed. Its bytes, including old retrieval
        // syntax, must survive both consumption and the new delivery guidance.
        let legacy = "Retrieve via (ctx/frame id) or browse with (ctx/log). Previously: ctx_log().";
        rusqlite::Connection::open(dir.path().join("cant.db"))
            .unwrap()
            .execute(
                "UPDATE context_checkpoints SET projected_seed = projected_seed || char(10) || ?1 WHERE id = ?2",
                rusqlite::params![legacy, &child_cp_id],
            )
            .unwrap();

        // Boot 2: daemon restarts, child resumes natively, and FIRST real prompt STILL gets the seed!
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::build(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Some(store.clone()),
                Arc::new(JobManager::new(Default::default())),
                language,
            ));
            let mut events = mgr.subscribe_events();
            mgr.prompt(&child_id, "first prompt after restart".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &child_id, SessionStatus::Running).await;
            wait_for_status(&mut events, &child_id, SessionStatus::Idle).await;

            mgr.prompt(&child_id, "second prompt no repeat".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &child_id, SessionStatus::Running).await;
            wait_for_status(&mut events, &child_id, SessionStatus::Idle).await;

            let lines: Vec<String> = std::fs::read_to_string(&prompt_log)
                .unwrap()
                .lines()
                .map(ToOwned::to_owned)
                .collect();
            assert_eq!(lines.len(), 2, "expected exactly 2 prompts: {lines:?}");
            assert!(
                lines[0].contains(&format!("[context-checkpoint {child_cp_id}]")),
                "first prompt after restart MUST still receive checkpoint seed: {}",
                lines[0]
            );
            assert!(lines[0].contains("Branch mission seed"));
            if language.id == "janet" {
                let (_, advice) = lines[0].split_once("[context recovery · Janet]").unwrap();
                assert!(advice.contains(r#"(ctx/frame \"<id>\")"#) && advice.contains("(ctx/log)"));
                assert!(!advice.contains("ctx_log()") && !advice.contains("ctx.frame("));
                assert_eq!(advice.matches("Active REPL: Janet").count(), 1);
                assert!(!lines[1].contains("Active REPL"));
            } else {
                assert_monty_recovery(&lines[0]);
            }
            assert!(lines[0].find(legacy).unwrap() < lines[0].find("[context recovery").unwrap());
            assert!(!lines[1].contains("[context recovery"));
            let saved = store.get_context_checkpoint(&child_cp_id).unwrap().unwrap();
            assert!(saved.projected_seed.ends_with(legacy));
            assert_eq!(saved.brief, "Branch mission seed");
            assert!(lines[0].contains("Critical parent constraint before restart"));
            assert!(
                !lines[1].contains(&format!("[context-checkpoint {child_cp_id}]")),
                "second prompt MUST NOT repeat consumed checkpoint seed: {}",
                lines[1]
            );

            mgr.shutdown_all();
            store.shutdown();
        }
    }

    #[tokio::test]
    async fn branch_second_rotation_carries_pinned_and_prior_brief_after_parent_removal() {
        use crate::config::ContextConfig;
        use crate::store::context::{
            CheckpointTrigger, CreateCheckpointRequest, FrameKind, NewContextFrame,
        };

        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("branch_rot_prompts.log");
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  printf '%s\n' "$line" >> {prompt_log:?}
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":85000,"size":100000}}}}}}'
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"step done"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#,
            prompt_log = prompt_log
        ));

        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut events = mgr.subscribe_events();
        let parent = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                handle: Some("parent".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &parent.id, SessionStatus::Idle).await;

        store
            .append_context_frame(NewContextFrame {
                session_id: parent.id.clone(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "PINNED INVARIANT: never rewrite lockfile".into(),
                pinned: true,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();
        let parent_cp = store
            .create_context_checkpoint(CreateCheckpointRequest {
                session_id: parent.id.clone(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Parent mission: parser cleanup".into(),
                pins: serde_json::Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 8,
                max_seed_tokens: 12_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 101,
            })
            .unwrap();

        let child = mgr
            .start_with_checkpoint(
                StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    handle: Some("child".into()),
                    ..Default::default()
                },
                crate::comms::SessionAdmission::LocalAdmin,
                parent_cp.id,
                parent.id.clone(),
            )
            .unwrap();
        let child_cp0 = child.active_checkpoint_id.clone().unwrap();
        wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;

        // Remove parent completely — child owns its snapshot and must survive intact!
        mgr.remove_session(&parent.id).unwrap();
        store.flush();

        // Turn 1 on branched child (85% Exact, anti-loop skips rotation).
        mgr.prompt(&child.id, "child work step 1".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &child.id, SessionStatus::Running).await;
        wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;

        // Turn 2 on branched child (85% Exact -> auto-rotates to child_cp1!).
        mgr.prompt(&child.id, "child work step 2".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &child.id, SessionStatus::Running).await;
        let rotated = wait_for_status(&mut events, &child.id, SessionStatus::Hibernated).await;
        let child_cp1 = rotated
            .active_checkpoint_id
            .expect("child should auto-rotate to second checkpoint");
        assert_ne!(child_cp1, child_cp0);

        let cp1_row = store.get_context_checkpoint(&child_cp1).unwrap().unwrap();
        assert_eq!(cp1_row.parent_cp_id.as_deref(), Some(child_cp0.as_str()));
        assert!(
            cp1_row
                .projected_seed
                .contains("Parent mission: parser cleanup"),
            "second checkpoint must carry forward prior checkpoint brief: {}",
            cp1_row.projected_seed
        );
        assert!(
            cp1_row
                .projected_seed
                .contains("PINNED INVARIANT: never rewrite lockfile"),
            "second checkpoint must carry forward earlier pinned frame: {}",
            cp1_row.projected_seed
        );
        assert!(
            cp1_row.projected_seed.contains("child work step 2"),
            "second checkpoint must include post-branch child work: {}",
            cp1_row.projected_seed
        );

        mgr.shutdown_all();
        store.shutdown();
    }

    #[test]
    fn pins_weak_registration_prunes_dropped_and_unregistered_workspaces() {
        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = SessionManager::with_store(comms, InteractiveLaunchConfig::default(), store);

        let pins_a = Arc::new(crate::capabilities::workspace::Pins::default());
        pins_a.set_for_test("k1", json!("v1"));
        mgr.register_pins("sess_a", &pins_a, None);
        assert_eq!(mgr.snapshot_pins("sess_a").get("k1"), Some(&json!("v1")));

        // Explicit unregister clears pins immediately.
        mgr.unregister_pins("sess_a");
        assert!(mgr.snapshot_pins("sess_a").is_empty());

        // Dropping an Arc<Pins> without explicit unregister leaves no leaked strong ref.
        {
            let pins_b = Arc::new(crate::capabilities::workspace::Pins::default());
            pins_b.set_for_test("k2", json!("v2"));
            mgr.register_pins("sess_b", &pins_b, None);
            assert_eq!(mgr.snapshot_pins("sess_b").get("k2"), Some(&json!("v2")));
        }
        assert!(mgr.snapshot_pins("sess_b").is_empty());
    }

    #[tokio::test]
    async fn rotation_during_delayed_shutdown_is_not_overwritten_by_concurrent_rename() {
        use crate::config::ContextConfig;

        let dir = tempfile::tempdir().unwrap();
        let shutdown_marker = dir.path().join("shutdown_started");
        // Mock ACP that emits 85% Exact usage and delays ~350ms on EOF/SIGTERM shutdown so
        // rename_session runs right in the middle of proc.shutdown().await!
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"trap 'touch {marker:?}; sleep 0.35; exit 0' TERM
{HANDSHAKE}
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":85000,"size":100000}}}}}}'
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"ok"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
touch {marker:?}
sleep 0.35
"#,
            marker = shutdown_marker
        ));

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let (sid, cp_id) = {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: Some(80),
                ..Default::default()
            }));

            let mut events = mgr.subscribe_events();
            let sess = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    handle: Some("original-handle".into()),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

            // Trigger 85% Exact auto-rotation.
            mgr.prompt(&sess.id, "trigger rotation".into())
                .await
                .unwrap();

            // Wait until the delayed shutdown begins, then execute a concurrent rename_session!
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            while !shutdown_marker.exists() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
            assert!(
                shutdown_marker.exists(),
                "expected delayed shutdown to begin"
            );
            let renamed = mgr
                .rename_session(&sess.id, "renamed-during-shutdown")
                .unwrap();
            assert_eq!(renamed.handle.as_deref(), Some("renamed-during-shutdown"));
            assert_eq!(
                renamed.status,
                SessionStatus::Hibernated,
                "in-memory entry must already be transitioned to Hibernated before proc.shutdown()"
            );

            let hibernated =
                wait_for_status(&mut events, &sess.id, SessionStatus::Hibernated).await;
            assert_eq!(
                hibernated.handle.as_deref(),
                Some("renamed-during-shutdown")
            );
            let cp = hibernated
                .active_checkpoint_id
                .expect("rotated checkpoint must be preserved");
            mgr.shutdown_all();
            store.shutdown();
            (sess.id, cp)
        };

        // Reopen SQLite from disk: rotated state MUST survive (not overwritten by stale handle/usage!).
        let (store2, _) = StateStore::open(&cfg).unwrap();
        let snap = store2.load_sessions_snapshot().unwrap();
        let row = &snap
            .sessions
            .into_iter()
            .find(|s| s.row.summary.id == sid)
            .unwrap()
            .row;
        assert_eq!(row.summary.status, SessionStatus::Hibernated);
        assert_eq!(
            row.summary.handle.as_deref(),
            Some("renamed-during-shutdown")
        );
        assert_eq!(
            row.driver_handle_json, None,
            "concurrent rename MUST NOT restore stale driver_handle_json"
        );
        assert_eq!(
            row.summary.context_usage, None,
            "concurrent rename MUST NOT restore stale context_usage"
        );
        assert_eq!(
            row.summary.active_checkpoint_id.as_deref(),
            Some(cp_id.as_str())
        );
        assert!(
            row.checkpoint_seed_pending,
            "concurrent rename MUST NOT clear checkpoint_seed_pending"
        );
        store2.shutdown();
    }

    #[tokio::test]
    async fn non_native_replay_excludes_live_turn_and_retains_legacy_v19_history() {
        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("v19_replay_prompts.log");
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  printf '%s\n' "$line" >> {prompt_log:?}
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"replied"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#,
            prompt_log = prompt_log
        ));

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let sid = "sess_legacy_v19";
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(crate::config::GuestId::Janet.into()),
                summary: SessionSummary {
                    id: sid.into(),
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    model: None,
                    available_models: Vec::new(),
                    channel_id: None,
                    handle: Some("legacy".into()),
                    parent_session_id: None,
                    role: AgentRole::Peer,
                    status: SessionStatus::Hibernated,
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
                daemon_epoch_id: None,
                driver_handle_json: None,
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                checkpoint_seed_pending: false,
                next_turn_seq: 2,
                created_at: 100,
                updated_at: 100,
            })));
            store.send(StoreOp::InsertTurn {
                session_id: sid.into(),
                next_turn_seq: 1,
                turn: SessionTurn {
                    seq: 1,
                    role: "user".into(),
                    text: "legacy goal alpha".into(),
                    timestamp_ms: 101,
                    metrics: None,
                },
                audience: TurnAudience::Coordination,
            });
            store.send(StoreOp::InsertTurn {
                session_id: sid.into(),
                next_turn_seq: 2,
                turn: SessionTurn {
                    seq: 2,
                    role: "assistant".into(),
                    text: "legacy answer beta".into(),
                    timestamp_ms: 102,
                    metrics: None,
                },
                audience: TurnAudience::Coordination,
            });
            // Simulate a pre-v20 session whose legacy turns predate context frames.
            store.send(StoreOp::DeleteSessionContext {
                session_id: sid.into(),
            });
            store.flush();
            store.shutdown();
        }

        // Boot SessionManager with zero prior context_frames (populated v19 session) and no native resume.
        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        let mut events = mgr.subscribe_events();
        mgr.prompt(sid, "fresh live question".into()).await.unwrap();
        wait_for_status(&mut events, sid, SessionStatus::Running).await;
        wait_for_status(&mut events, sid, SessionStatus::Idle).await;

        let delivered = std::fs::read_to_string(&prompt_log).unwrap();
        assert!(
            delivered.contains("[resumed-session-context]")
                && delivered.contains("legacy goal alpha")
                && delivered.contains("legacy answer beta"),
            "populated v19 session without prior frames must retain legacy history: {delivered}"
        );
        assert_eq!(
            delivered.matches("fresh live question").count(),
            1,
            "live prompt must appear exactly once (never duplicated in replay): {delivered}"
        );

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn missing_checkpoint_seed_fails_turn_without_sending_unseeded_prompt() {
        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("should_stay_empty.log");
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  printf '%s\n' "$line" >> {prompt_log:?}
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#,
            prompt_log = prompt_log
        ));

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let sid = "sess_missing_seed";
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(crate::config::GuestId::Janet.into()),
                summary: SessionSummary {
                    id: sid.into(),
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    model: None,
                    available_models: Vec::new(),
                    channel_id: None,
                    handle: Some("missing-seed".into()),
                    parent_session_id: None,
                    role: AgentRole::Peer,
                    status: SessionStatus::Hibernated,
                    last_error: None,
                    resume_mode: None,
                    interrupted_turn_seq: None,
                    last_turn_metrics: None,
                    context_usage: None,
                    active_checkpoint_id: Some("cp-does-not-exist".into()),
                    auto_rotate_percent: None,
                    last_checkpoint_stats: None,
                    node_id: None,
                    node_name: None,
                },
                daemon_epoch_id: None,
                driver_handle_json: None,
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                checkpoint_seed_pending: true,
                next_turn_seq: 0,
                created_at: 100,
                updated_at: 100,
            })));
            store.flush();
            store.shutdown();
        }

        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        let mut events = mgr.subscribe_events();
        mgr.prompt(sid, "do not send unseeded".into())
            .await
            .unwrap();
        let failed = wait_for_status(&mut events, sid, SessionStatus::Error).await;
        assert!(
            failed
                .last_error
                .as_deref()
                .unwrap_or("")
                .contains("checkpoint seed"),
            "missing seed must surface clear error: {:?}",
            failed.last_error
        );
        assert!(
            !prompt_log.exists(),
            "driver must NEVER receive an unseeded prompt when seed consumption fails"
        );

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn schedule_rotation_commits_owner_checked_pending_reservation_and_clears_on_restart() {
        use crate::store::context::{
            CheckpointTrigger, CreateCheckpointRequest, FrameKind, NewContextFrame,
        };

        let dir = tempfile::tempdir().unwrap();
        let agy_fixture = MockAcpFixture::new(&format!("{HANDSHAKE}\nexec sleep 30"));
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };

        let (sid, cp_id) = {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            let mut events = mgr.subscribe_events();
            let sess = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

            // Start a turn that blocks in sleep 30 so schedule_rotation reserves pending_rotation_cp_id.
            mgr.prompt(&sess.id, "in flight".into()).await.unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;

            // Foreign / unknown checkpoint ID is rejected cleanly by checked SQLite reservation.
            assert!(mgr
                .schedule_rotation(&sess.id, "cp-unknown-foreign".into())
                .is_err());

            // Create owned checkpoint and reserve it while turn is in flight.
            store
                .append_context_frame(NewContextFrame {
                    session_id: sess.id.clone(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: None,
                    body: "keep me".into(),
                    pinned: false,
                    refs: None,
                    created_at_ms: 100,
                })
                .unwrap();
            let cp = store
                .create_context_checkpoint(CreateCheckpointRequest {
                    session_id: sess.id.clone(),
                    channel_id: None,
                    parent_cp_id: None,
                    since_cp_id: None,
                    brief: "Reserved target".into(),
                    pins: serde_json::Map::new(),
                    digest_rev: None,
                    digest_snapshot: None,
                    brief_source: None,
                    recent_full_frames: 4,
                    max_seed_tokens: 4_000,
                    trigger: CheckpointTrigger::Manual,
                    created_at_ms: 101,
                })
                .unwrap();
            assert!(mgr.schedule_rotation(&sess.id, cp.id.clone()).unwrap());

            // Verify durable pending_rotation_cp_id is already committed before returning Ok(true)!
            let conn = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
            let reserved: Option<String> = conn
                .query_row(
                    "SELECT pending_rotation_cp_id FROM sessions WHERE id = ?1",
                    rusqlite::params![&sess.id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(reserved.as_deref(), Some(cp.id.as_str()));

            mgr.shutdown_all();
            store.shutdown();
            (sess.id, cp.id)
        };

        // Restart: reconcile_epoch clears transient pending_rotation_cp_id while keeping the checkpoint durable.
        let (store2, _) = StateStore::open(&cfg).unwrap();
        store2.reconcile_previous_epoch().unwrap();
        let conn = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
        let after_restart: Option<String> = conn
            .query_row(
                "SELECT pending_rotation_cp_id FROM sessions WHERE id = ?1",
                rusqlite::params![&sid],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(after_restart, None);
        assert!(store2.get_context_checkpoint(&cp_id).unwrap().is_some());
        store2.shutdown();
    }

    #[tokio::test]
    async fn session_updated_events_reflect_live_auto_rotate_percent_policy() {
        use crate::config::ContextConfig;

        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#
        ));
        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        let idle1 = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert_eq!(idle1.auto_rotate_percent, Some(80));

        // Update policy at runtime -> subsequent outward SessionUpdated events reflect the new threshold!
        *mgr.context_config_override.write().unwrap() = Some(ContextConfig {
            auto_rotate_percent: Some(72),
            ..Default::default()
        });
        mgr.prompt(&sess.id, "hello".into()).await.unwrap();
        let running = wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        assert_eq!(
            running.auto_rotate_percent,
            Some(72),
            "outward SessionUpdated event must refresh auto_rotate_percent from live policy"
        );
        let idle2 = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert_eq!(idle2.auto_rotate_percent, Some(72));

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn branch_inherited_pin_turn_seq_does_not_collide_with_child_local_replay_exclusion() {
        use crate::store::context::{CheckpointTrigger, CreateCheckpointRequest, FrameKind};

        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("branch_collision_prompts.log");
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  printf '%s\n' "$line" >> {prompt_log:?}
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"ack"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#,
            prompt_log = prompt_log
        ));

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };

        // Boot 1: parent runs 3 turns, pins parent user turn 3 (refs.turnSeq = 3), branches child,
        // and child completes child turns 1 & 2 (so next child turn will be turnSeq = 3!).
        let child_id = {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::build(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Some(Arc::clone(&store)),
                Arc::new(JobManager::new(Default::default())),
                crate::language::TEST_MONTY,
            ));
            let mut events = mgr.subscribe_events();
            let parent = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &parent.id, SessionStatus::Idle).await;

            for (i, msg) in [
                "parent turn 1",
                "parent turn 2",
                "PINNED PARENT TURN 3 RULE",
            ]
            .into_iter()
            .enumerate()
            {
                mgr.prompt(&parent.id, msg.into()).await.unwrap();
                wait_for_status(&mut events, &parent.id, SessionStatus::Running).await;
                wait_for_status(&mut events, &parent.id, SessionStatus::Idle).await;
                if i == 2 {
                    store.flush();
                }
            }
            // Pin parent user turn 3 (its refs has {"turnSeq": 3} — wait: user turns are odd seqs 1, 3, 5;
            // also explicitly record a pinned turnSeq=3 user frame if seqs differed, and pin whichever has turnSeq=3!).
            let frames = store
                .list_context_frames(&parent.id, None, Some(FrameKind::User), None, 20)
                .unwrap();
            let parent_turn3 = frames
                .iter()
                .find(|f| {
                    f.refs
                        .as_ref()
                        .and_then(|v| v.get("turnSeq"))
                        .and_then(serde_json::Value::as_u64)
                        == Some(3)
                })
                .expect("parent should have a user frame with turnSeq=3");
            assert!(store
                .set_context_frame_pinned(&parent.id, &parent_turn3.id, true)
                .unwrap());
            let pinned_text = store
                .get_context_frame(&parent_turn3.id)
                .unwrap()
                .unwrap()
                .body;

            let parent_cp = store
                .create_context_checkpoint(CreateCheckpointRequest {
                    session_id: parent.id.clone(),
                    channel_id: None,
                    parent_cp_id: None,
                    since_cp_id: None,
                    brief: "Branch with pinned turn 3".into(),
                    pins: serde_json::Map::new(),
                    digest_rev: None,
                    digest_snapshot: None,
                    brief_source: None,
                    recent_full_frames: 8,
                    max_seed_tokens: 12_000,
                    trigger: CheckpointTrigger::Manual,
                    created_at_ms: now_ms(),
                })
                .unwrap();

            let child = mgr
                .start_with_checkpoint(
                    StartSessionOpts {
                        driver: "agy".into(),
                        cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                        ..Default::default()
                    },
                    crate::comms::SessionAdmission::LocalAdmin,
                    parent_cp.id,
                    parent.id.clone(),
                )
                .unwrap();
            wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;

            // Complete child turn 1 (user seq=1, assistant seq=2) so next user turn is seq=3!
            mgr.prompt(&child.id, "child work turn 1".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &child.id, SessionStatus::Running).await;
            wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;
            store.flush();

            // Verify cloned pinned frame moved turnSeq -> sourceTurnSeq.
            let child_pinned = store
                .list_context_frames(&child.id, None, None, Some(true), 20)
                .unwrap();
            assert_eq!(child_pinned.len(), 1);
            assert_eq!(
                child_pinned[0].refs.as_ref().and_then(|v| v.get("turnSeq")),
                None,
                "cloned frame must not keep parent turnSeq"
            );
            assert_eq!(
                child_pinned[0]
                    .refs
                    .as_ref()
                    .and_then(|v| v.get("sourceTurnSeq"))
                    .and_then(serde_json::Value::as_u64),
                Some(3)
            );

            mgr.shutdown_all();
            store.shutdown();
            (child.id, pinned_text)
        };

        // Clear prompt log before Boot 2 non-native resume on child turnSeq = 3.
        std::fs::write(&prompt_log, "").unwrap();
        let (child_id, pinned_text) = child_id;

        // Boot 2: non-native resume for child turnSeq = 3 -> inherited parent pin MUST survive,
        // while live child turn 3 is excluded from replay (appearing exactly once)!
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::build(
                comms,
                InteractiveLaunchConfig {
                    agy: agy_fixture.launch_config(),
                    ..Default::default()
                },
                Some(store.clone()),
                Arc::new(JobManager::new(Default::default())),
                crate::language::TEST_MONTY,
            ));
            let mut events = mgr.subscribe_events();
            mgr.prompt(&child_id, "child live prompt turn 3".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &child_id, SessionStatus::Running).await;
            wait_for_status(&mut events, &child_id, SessionStatus::Idle).await;

            let delivered = std::fs::read_to_string(&prompt_log).unwrap();
            assert_monty_recovery(&delivered);
            assert!(!delivered.contains("(ctx/"));
            assert!(
                delivered.contains(&pinned_text),
                "inherited pinned frame (sourceTurnSeq=3) MUST NOT be stripped by child turnSeq=3 exclusion: {delivered}"
            );
            assert!(
                delivered.contains("child work turn 1"),
                "child prior history must be present in non-native replay: {delivered}"
            );
            assert_eq!(
                delivered.matches("child live prompt turn 3").count(),
                1,
                "live child turn 3 must not be duplicated in replay: {delivered}"
            );

            mgr.shutdown_all();
            store.shutdown();
        }
    }

    #[tokio::test]
    async fn delayed_shutdown_queued_handoff_is_not_restarted_after_concurrent_reset() {
        use crate::config::ContextConfig;

        let dir = tempfile::tempdir().unwrap();
        let shutdown_marker = dir.path().join("reset_shutdown_started");
        let spawn_log = dir.path().join("reset_spawns.log");
        // Mock ACP:
        // - Logs every spawn
        // - Takes 250ms on turn 1 so a second prompt can be queued in cmd_rx before turn 1 ends
        // - Emits 85% Exact usage to trigger auto-rotation with that queued input as a handoff
        // - Sleeps 400ms during shutdown after touching `shutdown_marker` so reset_session races in!
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"trap 'touch {marker:?}; sleep 0.4; exit 0' TERM
echo "spawn" >> {spawns:?}
{HANDSHAKE}
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    sleep 0.25
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":85000,"size":100000}}}}}}'
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"done"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
touch {marker:?}
sleep 0.4
"#,
            marker = shutdown_marker,
            spawns = spawn_log
        ));

        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        // Start turn 1 (takes 250ms, triggers 85% auto-rotation) AND immediately queue a second prompt
        // onto the live inbox so rotation has a non-empty handoff queue!
        mgr.prompt(&sess.id, "turn 1 triggers rotation".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        mgr.prompt(&sess.id, "queued prompt before reset".into())
            .await
            .unwrap();

        // Wait until rotation commits and enters delayed proc.shutdown().
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !shutdown_marker.exists() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        }
        assert!(
            shutdown_marker.exists(),
            "expected rotation delayed shutdown to start"
        );

        // Concurrently reset the session while shutdown is pending with a queued handoff!
        let reset_summary = mgr.reset_session(&sess.id).unwrap();
        assert_eq!(reset_summary.status, SessionStatus::Hibernated);
        assert_eq!(reset_summary.active_checkpoint_id, None);

        // Wait past the 400ms shutdown window: stale handoff MUST NOT restart the reset session!
        tokio::time::sleep(std::time::Duration::from_millis(650)).await;
        let (after, turns) = mgr.session_history(&sess.id).unwrap();
        assert_eq!(
            after.status,
            SessionStatus::Hibernated,
            "reset session must remain parked in Hibernated, not restarted by stale handoff"
        );
        assert_eq!(after.active_checkpoint_id, None);
        assert!(turns.is_empty(), "reset session must remain empty");
        let spawn_count = std::fs::read_to_string(&spawn_log).unwrap().lines().count();
        assert_eq!(
            spawn_count, 1,
            "stale rotation handoff must not spawn a second process after reset (saw {spawn_count} spawns)"
        );

        mgr.shutdown_all();
        store.shutdown();
    }

    #[test]
    fn wire_compaction_ceiling_parsers_attach_wire_source_and_clamp() {
        use super::agy_acp::parse_acp_usage_update;
        use super::codex_app::parse_codex_token_usage;
        use super::pi_rpc::{parse_pi_session_stats_usage, PiStatsContextOutcome};
        use cant_protocol::daemon::CompactionCeilingSource;

        let mut agy_w = None;
        let agy_u = parse_acp_usage_update(
            &serde_json::json!({
                "used": 100_000,
                "size": 1_000_000,
                "compactionCeiling": 250_000
            }),
            &mut agy_w,
            1,
        )
        .expect("agy wire ceiling");
        assert_eq!(agy_u.compaction_ceiling.unwrap().get(), 250_000);
        assert_eq!(
            agy_u.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        assert!((agy_u.percent() - 40.0).abs() < 1e-9);
        assert!((agy_u.raw_window_percent() - 10.0).abs() < 1e-9);

        // Over-window wire ceiling clamps to context_window.
        let agy_clamped = parse_acp_usage_update(
            &serde_json::json!({
                "used": 100_000,
                "size": 200_000,
                "effectiveLimit": 500_000
            }),
            &mut agy_w,
            2,
        )
        .expect("agy clamped wire ceiling");
        assert_eq!(agy_clamped.compaction_ceiling.unwrap().get(), 200_000);
        assert_eq!(
            agy_clamped.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );

        let mut codex_w = None;
        let codex_u = parse_codex_token_usage(
            &serde_json::json!({
                "tokenUsage": {
                    "modelContextWindow": 200_000,
                    "autoCompactLimit": 175_000,
                    "last": { "totalTokens": 70_000 }
                }
            }),
            &mut codex_w,
            1,
        )
        .expect("codex wire ceiling");
        assert_eq!(codex_u.compaction_ceiling.unwrap().get(), 175_000);
        assert_eq!(
            codex_u.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        assert!((codex_u.percent() - 40.0).abs() < 1e-9);

        let mut pi_w = None;
        let PiStatsContextOutcome::Usage(pi_u) = parse_pi_session_stats_usage(
            &serde_json::json!({
                "contextUsage": {
                    "tokens": 60_000,
                    "contextWindow": 200_000,
                    "compactionThreshold": 150_000
                }
            }),
            &mut pi_w,
            None,
            1,
        ) else {
            panic!("expected PiStatsContextOutcome::Usage");
        };
        assert_eq!(pi_u.compaction_ceiling.unwrap().get(), 150_000);
        assert_eq!(
            pi_u.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        assert!((pi_u.percent() - 40.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn tier1_wire_and_tier2_config_ceilings_enrich_live_usage_and_precedence() {
        use super::codex_app::CodexLaunchConfig;
        use super::compaction::CompactionConfigRoots;
        use super::pi_rpc::PiLaunchConfig;
        use crate::store::CompactionCeilingRow;
        use cant_protocol::daemon::CompactionCeilingSource;

        // 1. Codex: ~/.codex/config.toml sets model_auto_compact_token_limit = 150_000 on 200k window.
        // Turn 1 uses Tier 2 Config (150k). Turn 2 advertises Tier 1 Wire (140k) which wins.
        let home = tempfile::tempdir().unwrap();
        let codex_dir = home.path().join(".codex");
        std::fs::create_dir_all(&codex_dir).unwrap();
        std::fs::write(
            codex_dir.join("config.toml"),
            "model_auto_compact_token_limit = 150_000\n",
        )
        .unwrap();

        let cwd = tempfile::tempdir().unwrap();
        let codex_script = r#"
read -r init
echo '{"id":1,"result":{"userAgent":"codex-cli 0.99.0"}}'
read -r initialized
read -r thr
echo '{"id":2,"result":{"thread":{"id":"thr-ceil-1","model":"codex-demo"}}}'
read -r turn1
echo '{"id":3,"result":{"turn":{"id":"turn-1"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-ceil-1","turnId":"turn-1","tokenUsage":{"last":{"totalTokens":75000},"modelContextWindow":200000}}}'
echo '{"method":"item/agentMessage/delta","params":{"threadId":"thr-ceil-1","turnId":"turn-1","delta":"ok1"}}'
echo '{"method":"turn/completed","params":{"threadId":"thr-ceil-1","turn":{"id":"turn-1","status":"completed"}}}'
read -r turn2
echo '{"id":4,"result":{"turn":{"id":"turn-2"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"thr-ceil-1","turnId":"turn-2","tokenUsage":{"last":{"totalTokens":70000},"modelContextWindow":200000,"autoCompactLimit":140000}}}'
echo '{"method":"item/agentMessage/delta","params":{"threadId":"thr-ceil-1","turnId":"turn-2","delta":"ok2"}}'
echo '{"method":"turn/completed","params":{"threadId":"thr-ceil-1","turn":{"id":"turn-2","status":"completed"}}}'
exec sleep 30
"#;
        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                codex: CodexLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), codex_script.into()],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_compaction_config_roots(CompactionConfigRoots::from_home(home.path()));
        mgr.set_context_config_override(Some(crate::config::ContextConfig {
            auto_rotate_percent: None,
            ..Default::default()
        }));

        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "codex".into(),
                cwd: cwd.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        mgr.prompt(&sess.id, "t1".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let idle1 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        let cu1 = idle1.context_usage.expect("codex t1 usage");
        assert_eq!(cu1.compaction_ceiling.unwrap().get(), 150_000);
        assert_eq!(
            cu1.compaction_ceiling_source,
            Some(CompactionCeilingSource::Config)
        );
        assert!((cu1.percent() - 50.0).abs() < 1e-9);
        assert!((cu1.raw_window_percent() - 37.5).abs() < 1e-9);

        mgr.prompt(&sess.id, "t2".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let idle2 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        let cu2 = idle2.context_usage.expect("codex t2 wire usage");
        assert_eq!(cu2.compaction_ceiling.unwrap().get(), 140_000);
        assert_eq!(
            cu2.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        assert!((cu2.percent() - 50.0).abs() < 1e-9);
        mgr.shutdown_all();

        // 2. Strict 3-tier precedence: Tier 2 Config (150k) beats stale global Observed (90k),
        // preventing auto-rotation from firing prematurely at 75k (83% of stale 90k vs 50% of 150k).
        store
            .upsert_compaction_ceiling(CompactionCeilingRow {
                driver: "codex".into(),
                driver_version: "codex-cli 0.99.0".into(),
                model: "codex-demo".into(),
                context_window: 200_000,
                ceiling_tokens: 90_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 1_000,
            })
            .unwrap();
        let mgr2 = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                codex: CodexLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), codex_script.into()],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr2.set_compaction_config_roots(CompactionConfigRoots::from_home(home.path()));
        mgr2.set_context_config_override(Some(crate::config::ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));
        let mut ev2 = mgr2.subscribe_events();
        let sess2 = mgr2
            .start_session(StartSessionOpts {
                driver: "codex".into(),
                cwd: cwd.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev2, &sess2.id, SessionStatus::Idle).await;
        mgr2.prompt(&sess2.id, "t1".into()).await.unwrap();
        wait_for_status(&mut ev2, &sess2.id, SessionStatus::Running).await;
        let idle_cfg = wait_for_status(&mut ev2, &sess2.id, SessionStatus::Idle).await;
        let cu_cfg = idle_cfg.context_usage.expect("codex strict tier2 config");
        assert_eq!(cu_cfg.compaction_ceiling.unwrap().get(), 150_000);
        assert_eq!(
            cu_cfg.compaction_ceiling_source,
            Some(CompactionCeilingSource::Config)
        );
        assert_eq!(
            idle_cfg.active_checkpoint_id, None,
            "stale lower Observed row must not trigger premature rotation when Config is higher"
        );
        mgr2.shutdown_all();

        // 3. Pi: project .pi/settings.json overrides global ~/.pi/agent/settings.json; enabled=false yields None.
        let pi_global = home.path().join(".pi").join("agent");
        std::fs::create_dir_all(&pi_global).unwrap();
        std::fs::write(
            pi_global.join("settings.json"),
            r#"{"compaction":{"enabled":true,"reserveTokens":20000}}"#,
        )
        .unwrap();
        let pi_cwd = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(pi_cwd.path().join(".pi")).unwrap();
        std::fs::write(
            pi_cwd.path().join(".pi").join("settings.json"),
            r#"{"compaction":{"reserveTokens":30000}}"#,
        )
        .unwrap();
        let pi_script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-c1","model":{"id":"pi-demo","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":85000}}}'
echo '{"type":"agent_settled"}'
read -r stats1
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":85000,"contextWindow":200000}}}'
exec sleep 30
"#;
        let pi_mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), pi_script.into()],
                },
                ..Default::default()
            },
        ));
        pi_mgr.set_compaction_config_roots(CompactionConfigRoots::from_home(home.path()));
        pi_mgr.set_context_config_override(Some(crate::config::ContextConfig {
            auto_rotate_percent: None,
            ..Default::default()
        }));
        let mut pi_ev = pi_mgr.subscribe_events();
        let pi_sess = pi_mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: pi_cwd.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Idle).await;
        pi_mgr.prompt(&pi_sess.id, "t1".into()).await.unwrap();
        wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Running).await;
        let pi_idle = wait_for_status(&mut pi_ev, &pi_sess.id, SessionStatus::Idle).await;
        let pi_cu = pi_idle.context_usage.expect("pi config usage");
        assert_eq!(pi_cu.compaction_ceiling.unwrap().get(), 170_000);
        assert_eq!(
            pi_cu.compaction_ceiling_source,
            Some(CompactionCeilingSource::Config)
        );
        assert!((pi_cu.percent() - 50.0).abs() < 1e-9);
        pi_mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn agy_drop_calibration_persists_bumps_isolates_versions_and_triggers_rotation() {
        use crate::config::ContextConfig;
        use cant_protocol::daemon::CompactionCeilingSource;

        let db_dir = tempfile::tempdir().unwrap();
        let db_cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(db_dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };

        // Boot 1: agy 1.6.1 ramps to 200k then drops mid-turn to 35k -> calibrates 200k in SQLite
        // AND triggers post-calibration deferred rotation onto a curated ctx/checkpoint!
        let agy_v161_drop = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.6.1"},"agentCapabilities":{"loadSession":false}}}'
read -r new_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-cal-1","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"}]}]}}'
turn=0
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    turn=$((turn + 1))
    if [ "$turn" -eq 1 ]; then
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-1","update":{"sessionUpdate":"usage_update","used":120000,"size":1000000}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"turn 1 ok"}}}}'
    else
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-1","update":{"sessionUpdate":"usage_update","used":200000,"size":1000000}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-1","update":{"sessionUpdate":"usage_update","used":35000,"size":1000000}}}'
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"turn 2 compacted"}}}}'
    fi
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
  fi
done
"#,
        );
        {
            let (store, _) = StateStore::open(&db_cfg).unwrap();
            let store = Arc::new(store);
            let mgr = Arc::new(SessionManager::with_store(
                Arc::new(CommsHub::with_store(Arc::clone(&store))),
                InteractiveLaunchConfig {
                    agy: agy_v161_drop.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: Some(80),
                ..Default::default()
            }));
            let mut ev = mgr.subscribe_events();
            let sess = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_v161_drop.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

            // Turn 1: no ceiling known yet (120k / 1M = 12%).
            mgr.prompt(&sess.id, "build feature".into()).await.unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let t1 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
            let cu1 = t1.context_usage.expect("turn 1 usage");
            assert_eq!(cu1.compaction_ceiling, None);
            assert_eq!(cu1.compaction_ceiling_source, None);
            assert!((cu1.percent() - 12.0).abs() < 1e-9);

            // Turn 2: mid-turn drop 200k -> 35k calibrates 200k and triggers deferred rotation!
            mgr.prompt(&sess.id, "continue work".into()).await.unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let rotated = wait_for_status(&mut ev, &sess.id, SessionStatus::Hibernated).await;
            assert!(
                rotated.active_checkpoint_id.is_some(),
                "calibration turn must trigger deferred rotation onto a curated checkpoint"
            );

            store.flush();
            let rows = store.load_compaction_ceilings().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].driver, "agy");
            assert_eq!(rows[0].driver_version, "1.6.1");
            assert_eq!(rows[0].model, "demo-neon");
            assert_eq!(rows[0].context_window, 1_000_000);
            assert_eq!(rows[0].ceiling_tokens, 200_000);
            assert_eq!(rows[0].source, CompactionCeilingSource::Observed);

            mgr.shutdown_all();
            store.shutdown();
        }

        // Boot 2: Same agy 1.6.1 hydrates persisted 200k ceiling, computes 160k/200k = 80%,
        // and bumps stored ceiling upward to 240k when exact usage reaches 240k.
        let agy_v161_bump = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.6.1"},"agentCapabilities":{"loadSession":false}}}'
read -r new_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-cal-2","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"}]}]}}'
turn=0
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    turn=$((turn + 1))
    if [ "$turn" -eq 1 ]; then
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-2","update":{"sessionUpdate":"usage_update","used":160000,"size":1000000}}}'
    else
      echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-2","update":{"sessionUpdate":"usage_update","used":240000,"size":1000000}}}'
    fi
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
  fi
done
"#,
        );
        {
            let (store, _) = StateStore::open(&db_cfg).unwrap();
            let store = Arc::new(store);
            let mgr = Arc::new(SessionManager::with_store(
                Arc::new(CommsHub::with_store(Arc::clone(&store))),
                InteractiveLaunchConfig {
                    agy: agy_v161_bump.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: None,
                ..Default::default()
            }));
            let mut ev = mgr.subscribe_events();
            let sess = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_v161_bump.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

            mgr.prompt(&sess.id, "check hydrated".into()).await.unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let idle1 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
            let cu1 = idle1.context_usage.expect("hydrated usage");
            assert_eq!(cu1.compaction_ceiling.unwrap().get(), 200_000);
            assert_eq!(
                cu1.compaction_ceiling_source,
                Some(CompactionCeilingSource::Observed)
            );
            assert!((cu1.percent() - 80.0).abs() < 1e-9);
            assert!((cu1.raw_window_percent() - 16.0).abs() < 1e-9);

            // Upward bump: 240k > 200k bumps stored observed ceiling to 240k!
            mgr.prompt(&sess.id, "push higher".into()).await.unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let idle2 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
            let cu2 = idle2.context_usage.expect("bumped usage");
            assert_eq!(cu2.compaction_ceiling.unwrap().get(), 240_000);
            assert_eq!(
                cu2.compaction_ceiling_source,
                Some(CompactionCeilingSource::Observed)
            );
            assert!((cu2.percent() - 100.0).abs() < 1e-9);

            store.flush();
            let rows = store.load_compaction_ceilings().unwrap();
            assert_eq!(rows[0].ceiling_tokens, 240_000);

            mgr.shutdown_all();
            store.shutdown();
        }

        // Boot 3: Upgrading agy to 1.7.0 does NOT inherit 1.6.1's 240k ceiling!
        let agy_v170 = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.7.0"},"agentCapabilities":{"loadSession":false}}}'
read -r new_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-cal-3","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"}]}]}}'
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-cal-3","update":{"sessionUpdate":"usage_update","used":160000,"size":1000000}}}'
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
  fi
done
"#,
        );
        {
            let (store, _) = StateStore::open(&db_cfg).unwrap();
            let store = Arc::new(store);
            let mgr = Arc::new(SessionManager::with_store(
                Arc::new(CommsHub::with_store(Arc::clone(&store))),
                InteractiveLaunchConfig {
                    agy: agy_v170.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: Some(80),
                ..Default::default()
            }));
            let mut ev = mgr.subscribe_events();
            let sess = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_v170.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

            mgr.prompt(&sess.id, "upgraded version".into())
                .await
                .unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let idle = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
            let cu = idle.context_usage.expect("v1.7.0 usage");
            assert_eq!(
                cu.compaction_ceiling, None,
                "upgraded driver version must not inherit stale ceiling from 1.6.1"
            );
            assert!((cu.percent() - 16.0).abs() < 1e-9);

            mgr.shutdown_all();
            store.shutdown();
        }
    }

    #[tokio::test]
    async fn drop_calibration_guards_manual_commands_model_change_small_drops_and_detects_cross_turn_drop(
    ) {
        use crate::config::ContextConfig;

        let agy_fixture = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.6.1"},"agentCapabilities":{"loadSession":false}}}'
read -r new_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-guard","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"},{"value":"demo-carbon","name":"Demo Carbon"}]}]}}'
turn=0
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    case "$line" in
      *session/set_config_option*)
        echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"configOptions\":[{\"id\":\"model\",\"category\":\"model\",\"currentValue\":\"demo-carbon\",\"options\":[{\"value\":\"demo-neon\",\"name\":\"Demo Neon\"},{\"value\":\"demo-carbon\",\"name\":\"Demo Carbon\"}]}]}}"
        ;;
      *)
        turn=$((turn + 1))
        case "$turn" in
          1) used=200000 ;; # Ramp up
          2) used=25000 ;;  # /compact manual turn -> MUST ignore!
          3) used=30000 ;;  # Follow-up normal turn -> MUST NOT see stale peak!
          4) used=200000 ;; # Ramp up again
          5) used=15000 ;;  # /clear manual turn -> MUST ignore!
          6) used=180000 ;; # Ramp up for small-drop test
          7) used=130000 ;; # Small drop (<40%) -> MUST ignore!
          8) used=200000 ;; # Ramp up before set_model
          9) used=20000 ;;  # First turn after set_model -> MUST ignore!
          10) used=190000 ;; # Ramp up on demo-carbon
          11) used=40000 ;; # Genuine cross-turn drop on demo-carbon -> MUST calibrate 190k!
          *) used=40000 ;;
        esac
        echo "{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"sessionId\":\"acp-guard\",\"update\":{\"sessionUpdate\":\"usage_update\",\"used\":$used,\"size\":1000000}}}"
        echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
        ;;
    esac
  fi
done
"#,
        );
        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: None,
            ..Default::default()
        }));

        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        let prompts_before_switch = [
            "t1 ramp",
            "/compact focus on tests",
            "t3 normal after compact",
            "t4 ramp",
            "  /CLEAR",
            "t6 ramp",
            "t7 small drop",
            "t8 ramp before model switch",
        ];
        for p in prompts_before_switch {
            mgr.prompt(&sess.id, p.into()).await.unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        }
        store.flush();
        assert!(
            store.load_compaction_ceilings().unwrap().is_empty(),
            "manual /compact, /clear, and small drops must never calibrate"
        );

        // Switch model in-place -> resets peak tracker so low usage on new model doesn't calibrate.
        mgr.set_model(&sess.id, "demo-carbon").await.unwrap();
        mgr.prompt(&sess.id, "t9 after set_model".into())
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        store.flush();
        assert!(
            store.load_compaction_ceilings().unwrap().is_empty(),
            "model switch must reset peak tracker without false calibration"
        );

        // Cross-turn drop: t10 = 190k, t11 = 40k -> calibrates 190k for demo-carbon!
        mgr.prompt(&sess.id, "t10 ramp carbon".into())
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        mgr.prompt(&sess.id, "t11 cross-turn drop".into())
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let idle11 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        let cu11 = idle11.context_usage.expect("t11 usage");
        assert_eq!(cu11.compaction_ceiling.unwrap().get(), 190_000);

        store.flush();
        let rows = store.load_compaction_ceilings().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].model, "demo-carbon");
        assert_eq!(rows[0].ceiling_tokens, 190_000);

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn pi_auto_compaction_end_calibrates_with_cli_version_probe_and_rotates() {
        use super::pi_rpc::PiLaunchConfig;
        use crate::config::ContextConfig;
        use cant_protocol::daemon::CompactionCeilingSource;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        // Disable Pi Tier 2 config so Tier 3 Observed is isolated cleanly.
        std::fs::create_dir_all(dir.path().join(".pi")).unwrap();
        std::fs::write(
            dir.path().join(".pi").join("settings.json"),
            r#"{"compaction":{"enabled":false}}"#,
        )
        .unwrap();

        let mock_pi = dir.path().join("mock-pi");
        std::fs::write(
            &mock_pi,
            r#"#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.10.0-mock"
  exit 0
fi
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-ac-1","model":{"provider":"demo","id":"pi-model","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":160000}}}'
echo '{"type":"agent_settled"}'
read -r s1
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":160000,"contextWindow":200000}}}'
read -r p2
echo '{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"compaction_end","result":{"summary":"manual compact"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":25000}}}'
echo '{"type":"agent_settled"}'
read -r s2
echo '{"id":"stats-5","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":null,"contextWindow":200000}}}'
read -r p3
echo '{"id":"prompt-6","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":175000}}}'
echo '{"type":"agent_settled"}'
read -r s3
echo '{"id":"stats-7","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":175000,"contextWindow":200000}}}'
read -r p4
echo '{"id":"prompt-8","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"tool_execution_start","toolName":"read","toolCallId":"t4"}'
echo '{"type":"tool_execution_end","toolName":"read","toolCallId":"t4","isError":true}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"input":20,"totalTokens":175000}}}'
echo '{"type":"auto_compaction_end","result":{"summary":"harness auto compact"}}'
echo '{"type":"agent_settled"}'
read -r s4
echo '{"id":"stats-9","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":null,"contextWindow":200000}}}'
exec sleep 30
"#,
        )
        .unwrap();
        let mut perms = std::fs::metadata(&mock_pi).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&mock_pi, perms).unwrap();

        let store = usage_store(dir.path());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: mock_pi.into_os_string(),
                    prefix_args: Vec::new(),
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(95),
            ..Default::default()
        }));

        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        // Turn 1: 160k exact usage.
        mgr.prompt(&sess.id, "t1".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let t1 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        assert_eq!(t1.context_usage.unwrap().compaction_ceiling, None);

        // Turn 2: manual compaction_end -> clears usage & peak, MUST NOT calibrate or rotate!
        mgr.prompt(&sess.id, "t2 manual event".into())
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let t2 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        assert_eq!(t2.active_checkpoint_id, None);
        store.flush();
        assert!(store.load_compaction_ceilings().unwrap().is_empty());

        // Turn 3: 175k exact usage (87.5% < 95% auto_rotate_percent -> stays Idle).
        mgr.prompt(&sess.id, "t3".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        // Turn 4: Pi auto_compaction_end -> emits HarnessAutoCompacted, records 175k under
        // CLI-probed version "1.10.0-mock", AND triggers deferred rotation!
        mgr.prompt(&sess.id, "t4 auto compact".into())
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let rotated = wait_for_status(&mut ev, &sess.id, SessionStatus::Hibernated).await;
        assert!(
            rotated.active_checkpoint_id.is_some(),
            "Pi auto_compaction_end must trigger deferred rotation onto curated checkpoint"
        );

        let billed = usage_rows(dir.path());
        assert_eq!(billed.len(), 4);
        let row = &billed[3];
        assert_eq!(row["rotated"], "compacted");
        assert_eq!(row["handle_turn"], 4);
        assert_eq!(row["tool_calls"], 1);
        assert_eq!(row["tool_errors"], 1);
        assert!(row["turn_ms"].as_u64().unwrap() >= row["tool_ms"].as_u64().unwrap());
        assert!(row.get("context_tokens").is_none());
        assert!(row.get("context_percent").is_none());
        store.flush();
        let rows = store.load_compaction_ceilings().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].driver, "pi");
        assert_eq!(rows[0].driver_version, "1.10.0-mock");
        assert_eq!(rows[0].model, "demo/pi-model");
        assert_eq!(rows[0].context_window, 200_000);
        assert_eq!(rows[0].ceiling_tokens, 175_000);
        assert_eq!(rows[0].source, CompactionCeilingSource::Observed);

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn pi_compaction_end_classifier_and_overflow_will_retry_regression() {
        use super::pi_rpc::{
            classify_pi_compaction_end, is_successful_compaction, PiCompactionOutcome,
            PiLaunchConfig,
        };
        use crate::config::ContextConfig;
        use cant_protocol::daemon::CompactionCeilingSource;
        use serde_json::json;

        // Exhaustive unit checks for Pi 1.10+ compaction_end and legacy auto_compaction_end.
        assert_eq!(
            classify_pi_compaction_end(
                &json!({"type":"compaction_end","reason":"threshold","result":{"summary":"ok"}})
            ),
            PiCompactionOutcome::AutoCompacted { will_retry: false }
        );
        assert_eq!(
            classify_pi_compaction_end(
                &json!({"type":"compaction_end","reason":"overflow","willRetry":true,"result":{"summary":"ok"}})
            ),
            PiCompactionOutcome::AutoCompacted { will_retry: true }
        );
        assert_eq!(
            classify_pi_compaction_end(
                &json!({"type":"compaction_end","reason":"manual","result":{"summary":"ok"}})
            ),
            PiCompactionOutcome::ManualOrUnknown
        );
        assert_eq!(
            classify_pi_compaction_end(
                &json!({"type":"compaction_end","reason":"custom_unknown","result":{"summary":"ok"}})
            ),
            PiCompactionOutcome::ManualOrUnknown
        );
        assert_eq!(
            classify_pi_compaction_end(
                &json!({"type":"auto_compaction_end","result":{"summary":"legacy"}})
            ),
            PiCompactionOutcome::AutoCompacted { will_retry: false }
        );
        for invalid in [
            json!({"type":"compaction_end","reason":"threshold","aborted":true,"result":{"summary":"x"}}),
            json!({"type":"compaction_end","reason":"threshold","errorMessage":"boom","result":{"summary":"x"}}),
            json!({"type":"compaction_end","reason":"threshold","error":"boom","result":{"summary":"x"}}),
            json!({"type":"compaction_end","reason":"threshold","result":null}),
            json!({"type":"compaction_end","reason":"threshold"}),
            json!({"type":"auto_compaction_end"}),
        ] {
            assert!(
                !is_successful_compaction(&invalid),
                "expected invalid: {invalid}"
            );
            assert_eq!(
                classify_pi_compaction_end(&invalid),
                PiCompactionOutcome::Ignored
            );
        }

        // Live Pi 1.10+ overflow compaction with willRetry: true must calibrate from pre-compaction
        // peak, clear the prior overflow error on retry, settle cleanly, and rotate AFTER agent_settled.
        let dir = tempfile::tempdir().unwrap();
        let pi_script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-ovf","version":"1.10.0","autoCompactionEnabled":false,"model":{"provider":"demo","id":"pi-model","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"pi-model","stopReason":"stop","usage":{"totalTokens":175000}}}'
echo '{"type":"agent_settled"}'
read -r s1
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":175000,"contextWindow":200000}}}'
read -r p2
echo '{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"pi-model","stopReason":"error","errorMessage":"context overflow","content":[{"type":"text","text":"discard overflow fallback"}]}}'
echo '{"type":"compaction_end","reason":"overflow","willRetry":true,"result":{"summary":"auto overflow summary"}}'
echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"retried ok"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"pi-model","stopReason":"stop","usage":{"totalTokens":35000}}}'
echo '{"type":"agent_settled"}'
read -r s2
echo '{"id":"stats-5","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":35000,"contextWindow":200000}}}'
exec sleep 30
"#;
        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), pi_script.into()],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(95),
            ..Default::default()
        }));
        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        // Turn 1: autoCompactionEnabled: false disables Tier 2 Config -> ceiling stays None.
        mgr.prompt(&sess.id, "t1".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let idle1 = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        assert_eq!(idle1.context_usage.unwrap().compaction_ceiling, None);

        // Turn 2: overflow compaction_end (willRetry: true) -> settles retried reply AND rotates!
        mgr.prompt(&sess.id, "t2 overflow".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let rotated = wait_for_status(&mut ev, &sess.id, SessionStatus::Hibernated).await;
        assert!(rotated.active_checkpoint_id.is_some());
        let (_, turns) = mgr.session_history(&sess.id).unwrap();
        assert_eq!(
            turns.last().unwrap().text,
            "retried ok",
            "overflow willRetry turn must settle retried reply before rotating"
        );
        store.flush();
        let rows = store.load_compaction_ceilings().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].driver_version, "1.10.0");
        assert_eq!(rows[0].ceiling_tokens, 175_000);
        assert_eq!(rows[0].source, CompactionCeilingSource::Observed);

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn delayed_version_probe_cancelled_on_stop_and_reset_cannot_publish_stale_handle() {
        use super::pi_rpc::PiLaunchConfig;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let probe_started = dir.path().join("probe_started");
        let mock_pi = dir.path().join("slow-version-pi");
        std::fs::write(
            &mock_pi,
            format!(
                r#"#!/bin/sh
if [ "$1" = "--version" ]; then
  touch {probe_started:?}
  sleep 0.35
  echo "1.10.0-slow"
  exit 0
fi
read -r init
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionId":"pi-slow","sessionFile":"/tmp/stale.jsonl","model":{{"id":"m1","contextWindow":200000}}}}}}'
exec sleep 30
"#,
                probe_started = probe_started
            ),
        )
        .unwrap();
        std::fs::set_permissions(&mock_pi, std::fs::Permissions::from_mode(0o755)).unwrap();

        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: mock_pi.into_os_string(),
                    prefix_args: Vec::new(),
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();

        // Wait until initialize completed and the supervisor entered the delayed --version probe.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        while !probe_started.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for --version probe to start"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // Stop and reset while the old supervisor is mid-probe!
        mgr.stop_session(&sess.id).unwrap();
        let reset = mgr.reset_session(&sess.id).unwrap();
        assert_eq!(reset.status, SessionStatus::Hibernated);

        // Wait past the 350ms probe window: stale supervisor MUST NOT flip Hibernated -> Idle
        // or write its stale native handle into memory or SQLite!
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        store.flush();
        let (after, _) = mgr.session_history(&sess.id).unwrap();
        assert_eq!(
            after.status,
            SessionStatus::Hibernated,
            "stale init supervisor must not flip reset session back to Idle"
        );
        let snap = store.load_sessions_snapshot().unwrap();
        let persisted = snap
            .sessions
            .into_iter()
            .find(|s| s.row.summary.id == sess.id)
            .unwrap();
        assert_eq!(
            persisted.row.driver_handle_json, None,
            "stale init supervisor must not write driver_handle_json after reset"
        );
        while let Ok((_, event)) = events.try_recv() {
            if let DaemonEvent::SessionUpdated { session } = event {
                assert_ne!(session.status, SessionStatus::Idle, "late Idle after reset");
            }
        }
        mgr.wake_session(&sess.id, false).await.unwrap();
        let fresh = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert!(fresh.context_usage.is_none());

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn manual_compact_clear_new_with_precompact_sample_never_rearms_peak_across_turns() {
        use crate::config::ContextConfig;

        let agy_fixture = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.6.1"},"agentCapabilities":{"loadSession":false}}}'
read -r new_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-man-rearm","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"}]}]}}'
turn=0
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    turn=$((turn + 1))
    case "$turn" in
      1) used=180000 ;; # Normal ramp
      2) used=180000 ;; # Manual /compact turn emits pre-compact 180k!
      3) used=25000 ;;  # Next normal turn reports post-compact 25k -> MUST NOT calibrate!
      4) used=185000 ;; # Normal ramp
      5) used=185000 ;; # Manual /clear emits pre-clear 185k!
      6) used=20000 ;;  # Next normal turn -> MUST NOT calibrate!
      7) used=190000 ;; # Normal ramp
      8) used=190000 ;; # Queued manual /new emits pre-new 190k!
      9) used=15000 ;;  # Next normal turn -> MUST NOT calibrate!
      *) used=15000 ;;
    esac
    echo "{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"sessionId\":\"acp-man-rearm\",\"update\":{\"sessionUpdate\":\"usage_update\",\"used\":$used,\"size\":1000000}}}"
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
  fi
done
"#,
        );
        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        for p in [
            "ramp 1",
            "  /compact focus on tests",
            "after compact",
            "ramp 2",
            "\t/CLEAR",
            "after clear",
        ] {
            mgr.prompt(&sess.id, p.into()).await.unwrap();
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let idle = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
            assert_eq!(idle.active_checkpoint_id, None);
        }

        // Also test queued manual `/new` behind an active prompt!
        mgr.prompt(&sess.id, "ramp 3".into()).await.unwrap();
        mgr.prompt(&sess.id, "  /new fresh start".into())
            .await
            .unwrap();
        for _ in 0..2 {
            wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
            let idle = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
            assert_eq!(idle.active_checkpoint_id, None);
        }
        mgr.prompt(&sess.id, "after queued new".into())
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let final_idle = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        assert_eq!(final_idle.active_checkpoint_id, None);

        store.flush();
        assert!(
            store.load_compaction_ceilings().unwrap().is_empty(),
            "pre-compact exact usage emitted during /compact, /clear, or /new must never arm cross-turn calibration"
        );

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordered_compaction_ceiling_updates_stay_consistent_and_protect_single_lower_drop() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig::default(),
            Arc::clone(&store),
        ));

        // 1. Concurrent record + bump updates on the same key must keep memory and SQLite aligned.
        let mut handles = Vec::new();
        mgr.record_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000, 120_000, false);
        for used in [140_000_u64, 180_000, 160_000, 210_000, 195_000] {
            let m = Arc::clone(&mgr);
            handles.push(tokio::spawn(async move {
                m.maybe_bump_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000, used);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let mem_val = mgr
            .lookup_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000)
            .unwrap()
            .get();
        assert_eq!(mem_val, 210_000);

        store.flush();
        let db_rows = store.load_compaction_ceilings().unwrap();
        assert_eq!(db_rows.len(), 1);
        assert_eq!(db_rows[0].ceiling_tokens, mem_val);

        // 2. Single noisy lower heuristic drop (110k < 210k) MUST NOT clobber proven 210k ceiling!
        mgr.record_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000, 110_000, false);
        assert_eq!(
            mgr.lookup_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000)
                .unwrap()
                .get(),
            210_000
        );
        store.flush();
        assert_eq!(
            store.load_compaction_ceilings().unwrap()[0].ceiling_tokens,
            210_000
        );

        // Second confirming lower heuristic drop (115k < 210k) lowers persisted ceiling to max(110k, 115k)=115k!
        mgr.record_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000, 115_000, false);
        assert_eq!(
            mgr.lookup_observed_ceiling("agy", "1.6.1", "demo-sync", 1_000_000)
                .unwrap()
                .get(),
            115_000
        );
        store.flush();
        mgr.shutdown_all();
        store.shutdown();

        // Rehydrate from disk and confirm persisted ceiling matches in-memory state.
        let (store2, _) = StateStore::open(&cfg).unwrap();
        let rehydrated = store2.load_compaction_ceilings().unwrap();
        assert_eq!(rehydrated.len(), 1);
        assert_eq!(rehydrated[0].ceiling_tokens, 115_000);
        store2.shutdown();
    }

    struct UsageSession {
        _dir: TempDir,
        mgr: Arc<SessionManager>,
        events: broadcast::Receiver<(String, DaemonEvent)>,
        id: String,
    }

    impl UsageSession {
        async fn start(driver: &str, script: &str, threshold: Option<u8>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let mut launch = InteractiveLaunchConfig::default();
            let args = vec!["-c".into(), script.into()];
            match driver {
                "pi" => {
                    launch.pi = pi_rpc::PiLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: args,
                    }
                }
                "codex" => {
                    launch.codex = codex_app::CodexLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: args,
                    }
                }
                "agy" => {
                    launch.agy = AgyLaunchConfig {
                        program: "/bin/sh".into(),
                        prefix_args: args,
                    }
                }
                _ => unreachable!(),
            }
            Self::launch(driver, dir, launch, threshold, None).await
        }

        async fn launch(
            driver: &str,
            dir: TempDir,
            launch: InteractiveLaunchConfig,
            threshold: Option<u8>,
            room: Option<OpenChannelOpts>,
        ) -> Self {
            let store = Arc::new(StateStore::in_memory());
            let mgr = Arc::new(SessionManager::with_store(
                Arc::new(CommsHub::with_store(store.clone())),
                launch,
                store,
            ));
            mgr.set_compaction_config_roots(compaction::CompactionConfigRoots::from_home(
                dir.path(),
            ));
            mgr.set_context_config_override(Some(crate::config::ContextConfig {
                auto_rotate_percent: threshold,
                ..Default::default()
            }));
            let channel = room.map(|opts| {
                mgr.comms
                    .open_channel("human", dir.path(), opts)
                    .unwrap()
                    .channel
                    .id
            });
            let mut events = mgr.subscribe_events();
            let session = mgr
                .start_session(StartSessionOpts {
                    driver: driver.into(),
                    cwd: dir.path().to_string_lossy().into_owned(),
                    channel,
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
            Self {
                _dir: dir,
                mgr,
                events,
                id: session.id,
            }
        }

        async fn wait(&mut self, status: SessionStatus) -> SessionSummary {
            wait_for_status(&mut self.events, &self.id, status).await
        }

        async fn turn(&mut self) -> SessionSummary {
            self.mgr.prompt(&self.id, "continue".into()).await.unwrap();
            self.wait(SessionStatus::Running).await;
            self.wait(SessionStatus::Idle).await
        }

        fn observations(&self) -> Vec<CompactionCeilingRow> {
            let store = self.mgr.store.as_ref().unwrap();
            store.flush();
            store.load_compaction_ceilings().unwrap()
        }
    }

    impl Drop for UsageSession {
        fn drop(&mut self) {
            self.mgr.shutdown_all();
            self.mgr.store.as_ref().unwrap().shutdown();
        }
    }

    #[tokio::test]
    async fn rotation_policy_only_advances_eligible_public_room_turns() {
        use cant_protocol::daemon::AdapterScope;

        for ephemeral in [false, true] {
            let fixture = MockAcpFixture::new(&[HANDSHAKE, r#"
read -r prompt
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"usage_update","used":72000,"size":100000}}}'
echo '{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn"}}'
read -r prompt
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-1","update":{"sessionUpdate":"usage_update","used":80000,"size":100000}}}'
echo '{"jsonrpc":"2.0","id":11,"result":{"stopReason":"end_turn"}}'
read -r eof
"#].concat());
            let launch = InteractiveLaunchConfig {
                agy: fixture.launch_config(),
                ..Default::default()
            };
            let room = OpenChannelOpts {
                name: Some("#lab".into()),
                ephemeral,
                ..Default::default()
            };
            let mut s =
                UsageSession::launch("agy", fixture.dir, launch, Some(80), Some(room)).await;
            let (tx, mut calls) = tokio::sync::mpsc::channel(4);
            let (adapter, _) = s.mgr.adapters.attach(
                "policy".into(),
                String::new(),
                AdapterScope::Global,
                false,
                None,
                vec![],
                tx,
            );
            assert!(s.mgr.adapters.claim_rotation_policy(&adapter));
            let store = s.mgr.store.clone().unwrap();
            let first = s.turn().await;
            assert_eq!(first.context_usage.unwrap().used_tokens, 72_000);
            if !ephemeral {
                let Some(cant_protocol::daemon::WsServerFrame::RotationPolicyV1 {
                    call_id,
                    session_id,
                    channel_id,
                    driver,
                    used_tokens: 72_000,
                    effective_window: 100_000,
                    threshold: 80,
                }) = timeout(Duration::from_secs(5), calls.recv()).await.unwrap()
                else {
                    panic!("expected early rotation policy request");
                };
                assert_eq!(session_id, s.id);
                assert_eq!(Some(channel_id), first.channel_id);
                assert_eq!(driver, "agy");
                adapter.resolve_result(&call_id, true, Some(json!({"rotate": true})), None);
                let rotated = s.wait(SessionStatus::Hibernated).await;
                let checkpoints = store.list_context_checkpoints(&s.id, 2).unwrap();
                assert_eq!(checkpoints.len(), 1);
                assert_eq!(
                    rotated.active_checkpoint_id.as_ref(),
                    Some(&checkpoints[0].id)
                );

                // The first turn on the fresh handle is also at 72%, but guarded against loops.
                assert_eq!(s.turn().await.context_usage.unwrap().used_tokens, 72_000);
            }
            // Idle precedes the policy decision. The next native rotation fences both turns.
            assert_eq!(s.turn().await.context_usage.unwrap().used_tokens, 80_000);
            let native = s.wait(SessionStatus::Hibernated).await;
            assert!(native.active_checkpoint_id.is_some());
            assert!(
                calls.is_empty(),
                "unexpected policy request (ephemeral={ephemeral})"
            );
        }
    }

    #[tokio::test]
    async fn split_model_updates_reset_peak_and_stamp_model_less_usage() {
        let acp = r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"version":"1"}}}'
read -r new
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"demo"}}'
read -r prompt
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"demo","update":{"sessionUpdate":"usage_update","model":"a","used":180000,"size":200000}}}'
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"demo","update":{"sessionUpdate":"config_option_update","configOptions":[{"id":"model","currentValue":"b"}]}}}'
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"demo","update":{"sessionUpdate":"usage_update","used":25000,"size":200000}}}'
echo '{"jsonrpc":"2.0","id":10,"result":{"stopReason":"end_turn","usage":{"used":26000}}}'
read -r next
echo '{"jsonrpc":"2.0","id":11,"result":{"stopReason":"end_turn","usage":{"model":"c","used":10000}}}'
exec sleep 30
"#;
        let codex = r#"
read -r init
echo '{"id":1,"result":{"version":"1"}}'
read -r initialized
read -r thread
echo '{"id":2,"result":{"thread":{"id":"demo"}}}'
read -r prompt
echo '{"id":3,"result":{"turn":{"id":"one"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"demo","turnId":"one","model":"a","tokenUsage":{"modelContextWindow":200000,"last":{"totalTokens":180000}}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"demo","turnId":"one","model":"b"}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"demo","turnId":"one","tokenUsage":{"modelContextWindow":200000,"last":{"totalTokens":26000}}}}'
echo '{"method":"turn/completed","params":{"threadId":"demo","turn":{"id":"one","status":"completed"}}}'
exec sleep 30
"#;
        for (driver, script) in [("agy", acp), ("codex", codex)] {
            let mut s = UsageSession::start(driver, script, Some(80)).await;
            let usage = s.turn().await.context_usage.unwrap();
            assert_eq!(usage.model.as_deref(), Some("b"), "{driver}");
            assert_eq!(usage.used_tokens, 26_000);
            assert!(s.observations().is_empty());
            if driver == "agy" {
                // A result-only model change cannot reuse the previous model's window.
                assert!(s.turn().await.context_usage.is_none());
            }
        }
    }

    #[tokio::test]
    async fn pi_estimated_stats_disarm_only_a_mismatched_window_before_overflow() {
        for (window, tokens) in [(300_000, 100_000), (200_000, 101_000)] {
            let script = r#"
read -r init
echo '{"id":"init-1","type":"response","success":true,"data":{"version":"1","model":{"provider":"demo","id":"alpha","contextWindow":200000}}}'
read -r prompt
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":100000,"effectiveLimit":120000}}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"type":"response","id":"stats-3","success":true,"data":{"contextUsage":{"tokens":TOKENS,"contextWindow":WINDOW}}}'
read -r prompt
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"alpha","stopReason":"error","errorMessage":"overflow"}}'
echo '{"type":"compaction_end","reason":"overflow","aborted":false,"willRetry":true,"result":{"summary":"retry"}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"type":"response","id":"stats-5","success":true,"data":{"contextUsage":{"tokens":null,"contextWindow":WINDOW}}}'
read -r next
echo '{"type":"response","id":"prompt-6","success":true,"data":{"disposition":"handled"}}'
exec sleep 30
"#.replace("TOKENS", &tokens.to_string()).replace("WINDOW", &window.to_string());
            let mut s = UsageSession::start("pi", &script, Some(80)).await;
            let usage = s.turn().await.context_usage.unwrap();
            assert_eq!(usage.source, ContextUsageSource::Estimated);
            assert_eq!(usage.context_window.get(), window);
            assert_eq!(
                usage.compaction_ceiling_source,
                Some(CompactionCeilingSource::Config)
            );
            assert!(s.mgr.inner.lock().unwrap().sessions[&s.id]
                .sample_origin
                .is_none());
            assert!(s.turn().await.context_usage.is_none());
            let rows = s.observations();
            if window == 300_000 {
                assert!(rows.is_empty(), "neither stale nor estimated peaks qualify");
                // A following prompt on this same handle passes the rotation boundary.
                assert!(s.turn().await.active_checkpoint_id.is_none());
            } else {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].context_window, 200_000);
                assert_eq!(
                    rows[0].ceiling_tokens, 100_000,
                    "keep the exact peak, not the estimate"
                );
                assert!(s
                    .wait(SessionStatus::Hibernated)
                    .await
                    .active_checkpoint_id
                    .is_some());
            }
        }
    }

    #[tokio::test]
    async fn pi_native_resume_reprobes_version_once_per_launch_without_handshake_version() {
        use std::os::unix::fs::PermissionsExt;
        for upgrade in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let program = dir.path().join("mock-pi");
            let version = dir.path().join("version");
            fs::write(&version, "1\n").unwrap();
            fs::write(&program, r#"#!/bin/sh
if [ "$1" = --version ]; then
    cat "${0%/*}/version" >> "${0%/*}/probes"
    cat "${0%/*}/version"
    exit 0
fi
read -r init
echo '{"id":"init-1","type":"response","success":true,"data":{"sessionFile":"'"$PWD"'/demo.jsonl","model":{"provider":"demo","id":"alpha","contextWindow":200000}}}'
read -r prompt
if [ -f demo.jsonl ]; then
    tokens=25000
else
    echo '{}' > demo.jsonl
    tokens=100000
fi
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":'"$tokens"',"effectiveLimit":190000}}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"type":"response","id":"stats-3","success":true,"data":{"contextUsage":{"tokens":'"$tokens"',"contextWindow":200000}}}'
read -r next
if [ "$tokens" = 100000 ]; then exit 1; fi
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":110000}}}'
echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":25000}}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"type":"response","id":"stats-5","success":true,"data":{"contextUsage":{"tokens":25000,"contextWindow":200000}}}'
exec sleep 30
"#).unwrap();
            fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();
            let probes = dir.path().join("probes");
            let launch = InteractiveLaunchConfig {
                pi: pi_rpc::PiLaunchConfig {
                    program: program.into_os_string(),
                    prefix_args: Vec::new(),
                },
                ..Default::default()
            };
            let mut s = UsageSession::launch("pi", dir, launch, Some(80), None).await;
            let first = s.turn().await.context_usage.unwrap();
            assert_eq!(
                first.compaction_ceiling_source,
                Some(CompactionCeilingSource::Wire)
            );
            s.mgr.prompt(&s.id, "disconnect".into()).await.unwrap();
            s.wait(SessionStatus::Error).await;
            if upgrade {
                fs::write(&version, "2\n").unwrap();
            }
            s.mgr.wake_session(&s.id, false).await.unwrap();
            let attached = s.wait(SessionStatus::Idle).await;
            assert_eq!(attached.resume_mode, Some(ResumeMode::Native));
            let preserved = attached.context_usage.unwrap();
            assert_eq!(
                preserved.compaction_ceiling_source,
                Some(if upgrade {
                    CompactionCeilingSource::Config
                } else {
                    CompactionCeilingSource::Wire
                })
            );
            assert_eq!(s.turn().await.context_usage.unwrap().used_tokens, 25_000);
            if upgrade {
                assert!(
                    s.observations().is_empty(),
                    "upgraded runtime inherited the old peak"
                );
                // Only a fresh drop in the upgraded process may calibrate or rotate it.
                assert!(s.turn().await.active_checkpoint_id.is_none());
            }
            let rows = s.observations();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].driver_version, if upgrade { "2" } else { "1" });
            assert_eq!(
                rows[0].ceiling_tokens,
                if upgrade { 110_000 } else { 100_000 }
            );
            assert!(s
                .wait(SessionStatus::Hibernated)
                .await
                .active_checkpoint_id
                .is_some());
            assert_eq!(
                fs::read_to_string(probes).unwrap(),
                if upgrade { "1\n2\n" } else { "1\n1\n" }
            );
        }
    }

    #[tokio::test]
    async fn pi_confirmed_stats_preserve_message_wire_for_rotation() {
        let mut s = UsageSession::start("pi", r#"
read -r init
echo '{"id":"init-1","type":"response","success":true,"data":{"version":"1","model":{"provider":"demo","id":"alpha","contextWindow":200000}}}'
read -r prompt
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"alpha","stopReason":"stop","usage":{"totalTokens":100000,"autoCompactLimit":120000}}}'
echo '{"type":"agent_settled"}'
read -r stats
echo '{"type":"response","id":"stats-3","success":true,"data":{"contextUsage":{"tokens":100000,"contextWindow":200000}}}'
exec sleep 30
"#, Some(80)).await;
        let u = s.turn().await.context_usage.unwrap();
        assert_eq!(
            u.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        assert_eq!(u.effective_window().get(), 120_000);
        assert!(u.percent() > 80.0 && u.raw_window_percent() < 80.0);
        assert!(s
            .wait(SessionStatus::Hibernated)
            .await
            .active_checkpoint_id
            .is_some());
    }

    #[tokio::test]
    async fn pending_lower_drop_waits_for_confirmation_before_rotation() {
        let mut s = UsageSession::start("agy", r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"version":"1"}}}'
read -r new
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"demo"}}'
for id in 10 11; do
    read -r prompt
    peak=110000
    if [ "$id" = 11 ]; then peak=115000; fi
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"demo","update":{"sessionUpdate":"usage_update","model":"alpha","used":'"$peak"',"size":200000}}}'
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"demo","update":{"sessionUpdate":"usage_update","used":25000,"size":200000}}}'
    echo '{"jsonrpc":"2.0","id":'"$id"',"result":{"stopReason":"end_turn"}}'
done
exec sleep 30
"#, Some(80)).await;
        assert!(s
            .mgr
            .record_observed_ceiling("agy", "1", "alpha", 200_000, 180_000, true));
        assert_eq!(
            s.turn()
                .await
                .context_usage
                .unwrap()
                .effective_window()
                .get(),
            180_000
        );
        assert_eq!(s.observations()[0].ceiling_tokens, 180_000);
        let second = s.turn().await;
        assert!(second.active_checkpoint_id.is_none());
        assert_eq!(
            second.context_usage.unwrap().effective_window().get(),
            115_000
        );
        assert!(s
            .wait(SessionStatus::Hibernated)
            .await
            .active_checkpoint_id
            .is_some());
        assert_eq!(s.observations()[0].ceiling_tokens, 115_000);
    }

    #[tokio::test]
    async fn native_reattach_without_samples_cannot_upgrade_wire_or_peak_provenance() {
        // A disconnected process leaves its native file intact. The first upgraded
        // process also disconnects without supplying any occupancy of its own.
        let mut s = UsageSession::start("pi", r#"
read -r init
if [ ! -f demo.jsonl ]; then
    echo '{}' > demo.jsonl
    version=1
else
    version=2
fi
echo '{"id":"init-1","type":"response","success":true,"data":{"sessionFile":"'"$PWD"'/demo.jsonl","version":"'"$version"'","model":{"provider":"demo","id":"alpha","contextWindow":200000}}}'
read -r prompt
if [ "$version" = 1 ]; then
    echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":180000,"effectiveLimit":190000}}}'
    tokens=180000
elif [ ! -f attached ]; then
    touch attached
    exit 1
else
    echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","usage":{"totalTokens":25000}}}'
    tokens=25000
fi
echo '{"type":"agent_settled"}'
read -r stats
echo '{"type":"response","id":"stats-3","success":true,"data":{"contextUsage":{"tokens":'"$tokens"',"contextWindow":200000}}}'
read -r disconnect
exit 1
"#, None).await;
        let first = s.turn().await.context_usage.unwrap();
        assert_eq!(
            first.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        for _ in 0..2 {
            s.mgr.prompt(&s.id, "disconnect".into()).await.unwrap();
            s.wait(SessionStatus::Error).await;
            s.mgr.wake_session(&s.id, false).await.unwrap();
            let attached = s.wait(SessionStatus::Idle).await;
            assert_eq!(attached.resume_mode, Some(ResumeMode::Native));
            let usage = attached.context_usage.unwrap();
            assert_eq!(usage.used_tokens, 180_000);
            assert_eq!(
                usage.compaction_ceiling_source,
                Some(CompactionCeilingSource::Config)
            );
            assert_eq!(usage.effective_window().get(), 183_616);
        }
        assert_eq!(s.turn().await.context_usage.unwrap().used_tokens, 25_000);
        assert!(s.observations().is_empty());
    }

    #[tokio::test]
    async fn observation_and_publication_share_the_active_turn_fence() {
        let world = World::new(false, false);
        let mgr = world.boot();
        let _inbox = attach(&mgr, CHILD);
        let mut events = mgr.subscribe_events();
        let set_phase = |phase| {
            let mut inner = mgr.inner.lock().unwrap();
            let runtime = &mut inner.sessions.get_mut(CHILD).unwrap().runtime;
            runtime.turn = TurnState::RecoveryOnly {
                parked: InterruptedTurn {
                    seq: 1,
                    audience: TurnAudience::Coordination,
                },
                phase,
            };
            stamp(runtime.generation, 2)
        };
        let stale = set_phase(RecoveryPhase::Starting);
        mgr.with_active_turn(CHILD, stale, |_| panic!("not running"));
        set_phase(RecoveryPhase::Running(3));
        mgr.with_active_turn(CHILD, stale, |_| panic!("wrong sequence"));
        set_phase(RecoveryPhase::Running(2));
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                mgr.stop_session(CHILD).unwrap();
                mgr.reset_session(CHILD).unwrap();
            });
            mgr.with_active_turn(CHILD, stale, |entry| {
                // Stop is released after the ownership check but before publication.
                barrier.wait();
                assert!(mgr.inner.try_lock().is_err());
                assert!(mgr.record_observed_ceiling("agy", "1", "alpha", 200_000, 120_000, true));
                mgr.publish_summary(entry);
            });
        });
        let mut statuses = Vec::new();
        while let Ok((id, event)) = events.try_recv() {
            if id == CHILD {
                if let DaemonEvent::SessionUpdated { session }
                | DaemonEvent::SessionReset { session } = event
                {
                    statuses.push(session.status);
                }
            }
        }
        assert_eq!(
            statuses,
            [
                SessionStatus::Idle,
                SessionStatus::Stopped,
                SessionStatus::Hibernated
            ]
        );
        let _new = attach(&mgr, CHILD);
        set_phase(RecoveryPhase::Running(2));
        assert!(mgr.record_observed_ceiling("agy", "1", "alpha", 200_000, 180_000, true));
        mgr.with_active_turn(CHILD, stale, |_| panic!("wrong generation"));
        let store = mgr.store.as_ref().unwrap();
        store.flush();
        assert_eq!(
            store.load_compaction_ceilings().unwrap()[0].ceiling_tokens,
            180_000
        );
        world.close(mgr);
    }

    #[tokio::test]
    async fn driver_originated_model_change_and_same_handle_version_upgrade_do_not_bleed() {
        use crate::config::ContextConfig;
        use cant_protocol::daemon::CompactionCeilingSource;

        // No contextWindow on message_end and no model on stats, including after overflow.
        let pi_script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-mchg","version":"1.10.0","autoCompactionEnabled":false,"model":{"provider":"demo","id":"model-a","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"model-a","stopReason":"stop","usage":{"totalTokens":180000}}}'
echo '{"type":"agent_settled"}'
read -r s1
echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":180000,"contextWindow":200000}}}'
read -r p2
echo '{"id":"prompt-4","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"vendor/name","stopReason":"stop","usage":{"totalTokens":25000,"effectiveLimit":120000}}}'
echo '{"type":"agent_settled"}'
read -r s2
echo '{"id":"stats-5","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":25000,"contextWindow":200000}}}'
read -r p3
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"vendor/name","stopReason":"stop","usage":{"totalTokens":180000}}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"model-b","stopReason":"error","errorMessage":"context overflow"}}'
echo '{"type":"compaction_end","reason":"overflow","aborted":false,"willRetry":true,"result":{"summary":"retry"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"model-b","stopReason":"stop","usage":{"totalTokens":25000}}}'
echo '{"type":"agent_settled"}'
read -r s3
echo '{"id":"stats-7","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":25000,"contextWindow":200000}}}'
exec sleep 30
"#;
        let mut pi = UsageSession::start("pi", pi_script, None).await;
        assert_eq!(
            pi.turn().await.context_usage.unwrap().model.as_deref(),
            Some("demo/model-a")
        );
        let usage = pi.turn().await.context_usage.unwrap();
        assert_eq!(usage.model.as_deref(), Some("demo/vendor/name"));
        assert_eq!(
            usage.source,
            cant_protocol::daemon::ContextUsageSource::Exact
        );
        assert_eq!(usage.effective_window().get(), 120_000);
        let usage = pi.turn().await.context_usage.unwrap();
        assert_eq!(usage.model.as_deref(), Some("demo/model-b"));
        assert_eq!(
            usage.source,
            cant_protocol::daemon::ContextUsageSource::Exact
        );
        assert_eq!(usage.compaction_ceiling, None);
        assert!(
            pi.observations().is_empty(),
            "model change must reset the peak before overflow"
        );
        drop(pi);

        // Same-handle native resume across a driver upgrade (1.6.1 -> 1.7.0) must
        // recompute preserved ceiling to None AND must not inherit 1.6.1's peak for drop calibration.
        let db_dir = tempfile::tempdir().unwrap();
        let db_cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(db_dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let agy_v161 = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.6.1"},"agentCapabilities":{"loadSession":true}}}'
read -r new_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-same-1","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"}]}]}}'
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-same-1","update":{"sessionUpdate":"usage_update","used":180000,"size":1000000}}}'
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
  fi
done
"#,
        );
        let session_id = {
            let (store, _) = StateStore::open(&db_cfg).unwrap();
            let store = Arc::new(store);
            store
                .upsert_compaction_ceiling(crate::store::CompactionCeilingRow {
                    driver: "agy".into(),
                    driver_version: "1.6.1".into(),
                    model: "demo-neon".into(),
                    context_window: 1_000_000,
                    ceiling_tokens: 200_000,
                    source: CompactionCeilingSource::Observed,
                    observed_at_ms: 1_000,
                })
                .unwrap();
            let mgr = Arc::new(SessionManager::with_store(
                Arc::new(CommsHub::with_store(Arc::clone(&store))),
                InteractiveLaunchConfig {
                    agy: agy_v161.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: None,
                ..Default::default()
            }));
            let mut ev = mgr.subscribe_events();
            let s = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_v161.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            mgr.prompt(&s.id, "boot1".into()).await.unwrap();
            wait_for_status(&mut ev, &s.id, SessionStatus::Running).await;
            let idle = wait_for_status(&mut ev, &s.id, SessionStatus::Idle).await;
            assert_eq!(
                idle.context_usage
                    .unwrap()
                    .compaction_ceiling
                    .unwrap()
                    .get(),
                200_000
            );
            mgr.shutdown_all();
            store.shutdown();
            s.id
        };

        // Boot 2: Upgrade agy to 1.7.0, natively resuming the EXACT SAME handle `acp-same-1`.
        let agy_v170 = MockAcpFixture::new(
            r#"
read -r init
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentInfo":{"name":"mock-agy","version":"1.7.0"},"agentCapabilities":{"loadSession":true}}}'
read -r load_sess
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-same-1","configOptions":[{"id":"model","category":"model","currentValue":"demo-neon","options":[{"value":"demo-neon","name":"Demo Neon"}]}]}}'
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"acp-same-1","update":{"sessionUpdate":"usage_update","used":25000,"size":1000000}}}'
    echo "{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{\"stopReason\":\"end_turn\"}}"
  fi
done
"#,
        );
        {
            let (store, _) = StateStore::open(&db_cfg).unwrap();
            let store = Arc::new(store);
            let mgr = Arc::new(SessionManager::with_store(
                Arc::new(CommsHub::with_store(Arc::clone(&store))),
                InteractiveLaunchConfig {
                    agy: agy_v170.launch_config(),
                    ..Default::default()
                },
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: None,
                ..Default::default()
            }));
            let mut ev = mgr.subscribe_events();
            mgr.wake_session(&session_id, false).await.unwrap();
            let resumed = wait_for_status(&mut ev, &session_id, SessionStatus::Idle).await;
            // Preserved context_usage must drop 1.6.1's stale ceiling immediately on 1.7.0!
            assert_eq!(
                resumed.context_usage.unwrap().compaction_ceiling,
                None,
                "same-handle native resume on upgraded driver version must recompute preserved ceiling"
            );

            // Turn reporting 25k must NOT calibrate 180k from 1.6.1's pre-upgrade peak!
            mgr.prompt(&session_id, "boot2 low".into()).await.unwrap();
            wait_for_status(&mut ev, &session_id, SessionStatus::Running).await;
            wait_for_status(&mut ev, &session_id, SessionStatus::Idle).await;
            store.flush();
            let rows = store.load_compaction_ceilings().unwrap();
            assert!(
                rows.iter().all(|r| r.driver_version != "1.7.0"),
                "upgraded 1.7.0 handle must not inherit 1.6.1 peak into false drop calibration: {rows:?}"
            );
            mgr.shutdown_all();
            store.shutdown();
        }
    }

    #[tokio::test]
    async fn oversized_wire_window_is_skipped_without_rolling_back_unrelated_store_writes() {
        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig::default(),
            Arc::clone(&store),
        ));

        // Attempt to record an oversized window (> i64::MAX) alongside an unrelated valid ceiling write.
        mgr.record_observed_ceiling("agy", "1.6.1", "demo-big", u64::MAX, 200_000, false);
        mgr.record_observed_ceiling("agy", "1.6.1", "demo-valid", 1_000_000, 200_000, false);
        store.flush();

        let rows = store.load_compaction_ceilings().unwrap();
        assert_eq!(
            rows.len(),
            1,
            "oversized window must be skipped without rolling back valid sibling writes"
        );
        assert_eq!(rows[0].model, "demo-valid");
        assert_eq!(rows[0].ceiling_tokens, 200_000);

        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn idle_boundary_manual_rotate_is_not_discarded_by_auto_rotation() {
        use crate::config::ContextConfig;
        use crate::store::context::{CheckpointTrigger, CreateCheckpointRequest};

        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":900000,"size":1000000}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\",\"usage\":{{\"inputTokens\":41}}}}}}"
  fi
done
"#
        ));
        let store = usage_store(agy_fixture.dir.path());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let mut ev = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        // Create an explicit manual checkpoint beforehand.
        let manual_cp = store
            .create_context_checkpoint(CreateCheckpointRequest {
                session_id: sess.id.clone(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "explicit manual target".into(),
                recent_full_frames: 4,
                max_seed_tokens: 4000,
                pins: serde_json::Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 1_000,
            })
            .unwrap();

        // Delay auto-checkpoint creation so the Idle listener deterministically enqueues a manual
        // SessionCommand::Rotate BEFORE perform_deferred_rotation commits!
        mgr.auto_checkpoint_delay_ms
            .store(150, std::sync::atomic::Ordering::SeqCst);

        // Spawn a watcher that calls schedule_rotation(manual_cp) the instant Idle is broadcast.
        let mut race_ev = mgr.subscribe_events();
        let mgr_racer = Arc::clone(&mgr);
        let sid_racer = sess.id.clone();
        let manual_id = manual_cp.id.clone();
        let racer = tokio::spawn(async move {
            wait_for_status(&mut race_ev, &sid_racer, SessionStatus::Running).await;
            wait_for_status(&mut race_ev, &sid_racer, SessionStatus::Idle).await;
            mgr_racer
                .schedule_rotation(&sid_racer, manual_id)
                .expect("schedule manual rotation on Idle");
        });

        mgr.prompt(&sess.id, "trigger 90% auto-rotate".into())
            .await
            .unwrap();
        let rotated = wait_for_status(&mut ev, &sess.id, SessionStatus::Hibernated).await;
        racer.await.unwrap();

        assert_eq!(
            rotated.active_checkpoint_id.as_deref(),
            Some(manual_cp.id.as_str()),
            "auto-rotation must yield to a queued idle-boundary manual Rotate instead of discarding it"
        );

        assert_eq!(usage_rows(agy_fixture.dir.path())[0]["rotated"], "manual");
        mgr.shutdown_all();
        store.shutdown();
    }

    #[tokio::test]
    async fn unified_wire_aliases_and_pi_message_end_wire_without_stats() {
        use super::agy_acp::parse_acp_usage_update;
        use super::codex_app::parse_codex_token_usage;
        use super::pi_rpc::{parse_pi_session_stats_usage, PiLaunchConfig, PiStatsContextOutcome};
        use cant_protocol::daemon::CompactionCeilingSource;
        use serde_json::json;

        // Zero nested alias must NEVER mask a later positive alias or outer field!
        let mut cw = None;
        let codex_u = parse_codex_token_usage(
            &json!({
                "effectiveLimit": 155_000,
                "tokenUsage": {
                    "modelContextWindow": 200_000,
                    "compactionCeiling": 0,
                    "autoCompactLimit": 0,
                    "compactionThreshold": 165_000,
                    "last": { "totalTokens": 50_000 }
                }
            }),
            &mut cw,
            1,
        )
        .expect("codex positive alias");
        assert_eq!(codex_u.compaction_ceiling.unwrap().get(), 165_000);
        assert_eq!(
            codex_u.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );

        // Zero on all nested tokenUsage aliases falls through to positive outer params field.
        let codex_outer = parse_codex_token_usage(
            &json!({
                "effective_limit": 145_000,
                "tokenUsage": {
                    "modelContextWindow": 200_000,
                    "compaction_ceiling": 0,
                    "last": { "totalTokens": 50_000 }
                }
            }),
            &mut cw,
            2,
        )
        .expect("codex outer fallback");
        assert_eq!(codex_outer.compaction_ceiling.unwrap().get(), 145_000);

        // Agy zero earlier alias falls through to later positive snake_case alias.
        let mut aw = None;
        let agy_u = parse_acp_usage_update(
            &json!({
                "used": 60_000,
                "size": 200_000,
                "compactionCeiling": 0,
                "auto_compact_limit": 150_000
            }),
            &mut aw,
            1,
        )
        .expect("agy zero-skip");
        assert_eq!(agy_u.compaction_ceiling.unwrap().get(), 150_000);

        // Pi stats zero nested falls through to outer data field.
        let mut pw = None;
        let PiStatsContextOutcome::Usage(pi_outer) = parse_pi_session_stats_usage(
            &json!({
                "effectiveLimit": 140_000,
                "contextUsage": {
                    "tokens": 70_000,
                    "contextWindow": 200_000,
                    "compactionCeiling": 0
                }
            }),
            &mut pw,
            None,
            1,
        ) else {
            panic!("expected Pi usage");
        };
        assert_eq!(pi_outer.compaction_ceiling.unwrap().get(), 140_000);

        // Live Pi message_end wire ceiling when get_session_stats is NOT supported / omitted.
        let dir = tempfile::tempdir().unwrap();
        let pi_script = r#"
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"model":{"provider":"demo","id":"pi-wire","contextWindow":200000}}}'
read -r p1
echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
echo '{"type":"message_end","message":{"role":"assistant","provider":"demo","model":"pi-wire","stopReason":"stop","usage":{"totalTokens":60000,"compactionCeiling":0,"auto_compact_limit":120000}}}'
echo '{"type":"agent_settled"}'
# Exit immediately before answering get_session_stats -> message_end wire ceiling must survive!
exit 0
"#;
        let pi_mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec!["-c".into(), pi_script.into()],
                },
                ..Default::default()
            },
        ));
        let mut ev = pi_mgr.subscribe_events();
        let sess = pi_mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;

        pi_mgr.prompt(&sess.id, "t1".into()).await.unwrap();
        wait_for_status(&mut ev, &sess.id, SessionStatus::Running).await;
        let idle = wait_for_status(&mut ev, &sess.id, SessionStatus::Idle).await;
        let cu = idle.context_usage.expect("pi message_end wire usage");
        assert_eq!(cu.compaction_ceiling.unwrap().get(), 120_000);
        assert_eq!(
            cu.compaction_ceiling_source,
            Some(CompactionCeilingSource::Wire)
        );
        assert!((cu.percent() - 50.0).abs() < 1e-9);
        pi_mgr.shutdown_all();
    }

    #[tokio::test]
    async fn version_probe_retries_after_transient_failure_and_skips_handshake_versions() {
        use super::driver::InteractiveDriver;
        use super::pi_rpc::PiLaunchConfig;
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let calls_log = dir.path().join("calls.log");
        let fail_once = dir.path().join("failed_once");
        let mock_bin = dir.path().join("flaky-pi");
        std::fs::write(
            &mock_bin,
            format!(
                r#"#!/bin/sh
echo "call" >> {calls_log:?}
if [ ! -f {fail_once:?} ]; then
  touch {fail_once:?}
  exit 1
fi
echo "2.3.4-mock"
"#,
                calls_log = calls_log,
                fail_once = fail_once
            ),
        )
        .unwrap();
        std::fs::set_permissions(&mock_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: mock_bin.into_os_string(),
                    prefix_args: Vec::new(),
                },
                ..Default::default()
            },
        ));
        let stop = CancellationToken::new();

        // A failed probe describes only this launch.
        let v1 = mgr
            .resolve_driver_version(InteractiveDriver::Pi, None, &stop)
            .await;
        assert_eq!(v1.as_deref(), Some("unknown"));

        let retried = mgr
            .resolve_driver_version(InteractiveDriver::Pi, None, &stop)
            .await;
        assert_eq!(retried.as_deref(), Some("2.3.4-mock"));
        let handshake = mgr
            .resolve_driver_version(InteractiveDriver::Pi, Some("3.0".into()), &stop)
            .await;
        assert_eq!(handshake.as_deref(), Some("3.0"));
        assert_eq!(fs::read_to_string(calls_log).unwrap().lines().count(), 2);
    }

    #[tokio::test]
    async fn managed_session_cross_driver_quota_failover_preserves_room_reply_and_emits_activity() {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let agy_log = dir.path().join("agy_prompts.log");
        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *session/set_config_option*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"configOptions\":[{{\"id\":\"model\",\"currentValue\":\"gemini-helium-low\"}}]}}}}"
            ;;
        *)
            printf '%s\n' "$line" >> '{}'
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"⚠ Individual quota reached..."}}}}}}}}'
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\",\"usage\":{{\"inputTokens\":31}}}}}}"
            ;;
    esac
done
"#,
                agy_log.display()
            ),
        )
        .unwrap();

        let pi_args_log = dir.path().join("pi_args.log");
        let pi_prompt_log = dir.path().join("pi_prompts.log");
        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            format!(
                r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> '{}'
read -r init
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionId":"pi-fb","model":{{"provider":"openai-codex","id":"gpt-6.3-astra","contextWindow":200000}}}}}}'
while read -r line; do
    case "$line" in
        *'"type":"prompt"'*)
            printf '%s\n' "$line" >> '{}'
            echo '{{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{{"disposition":"started"}}}}'
            echo '{{"type":"message_update","assistantMessageEvent":{{"type":"text_delta","delta":"backup-pi-reply"}}}}'
            echo '{{"type":"message_end","message":{{"role":"assistant","provider":"openai-codex","model":"gpt-6.3-astra","stopReason":"stop","content":[{{"type":"text","text":"backup-pi-reply"}}],"usage":{{"totalTokens":500}}}}}}'
            echo '{{"type":"agent_settled"}}'
            ;;
        *'"type":"get_session_stats"'*)
            echo '{{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":500,"contextWindow":200000}}}}}}'
            ;;
    esac
done
"#,
                pi_args_log.display(),
                pi_prompt_log.display()
            ),
        )
        .unwrap();

        let store = usage_store(dir.path());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_config_path_override(Some(cfg_path));
        mgr.start_channel_router();

        let room = comms
            .open_channel(
                "human",
                dir.path(),
                crate::comms::OpenChannelOpts {
                    name: Some("demo".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        let mut events = mgr.subscribe_events();
        let started = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                channel: Some(room.id.clone()),
                handle: Some("worker".into()),
                model: Some("gemini-helium-low".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

        // Send a room message mentioning @worker: primary agy hits quota -> auto-switches to pi!
        human_post(&mgr, &room.id, "@worker please solve this");

        let mut saw_failover_activity = false;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let final_summary = loop {
            let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("timed out waiting for failover completion")
                .unwrap();
            match ev {
                DaemonEvent::SessionActivity {
                    session_id,
                    summary,
                    tool_name,
                    ..
                } if session_id == started.id && tool_name.as_deref() == Some("model_failover") => {
                    assert!(
                        summary.contains("Auto-switched to backup pi/openai-codex/gpt-6.3-astra"),
                        "summary={summary}"
                    );
                    saw_failover_activity = true;
                }
                DaemonEvent::SessionUpdated { session }
                    if session.id == started.id
                        && session.driver == "pi"
                        && session.status == SessionStatus::Idle =>
                {
                    let (_, msgs) = comms
                        .read_channel(Some("human"), &room.id, false, 10)
                        .unwrap();
                    if msgs.iter().any(|m| m.body == "backup-pi-reply") {
                        break session;
                    }
                }
                _ => {}
            }
        };

        assert!(
            saw_failover_activity,
            "expected visible model_failover SessionActivity"
        );
        assert_eq!(final_summary.id, started.id);
        assert_eq!(final_summary.driver, "pi");
        assert_eq!(
            final_summary.model.as_deref(),
            Some("openai-codex/gpt-6.3-astra")
        );
        assert_eq!(final_summary.channel_id.as_deref(), Some(room.id.as_str()));
        assert_eq!(final_summary.handle.as_deref(), Some("worker"));
        assert_eq!(final_summary.last_error, None);

        // Verify zero duplicate room replies and zero leaked quota warning in room chat.
        let (_, msgs) = comms
            .read_channel(Some("human"), &room.id, false, 20)
            .unwrap();
        let worker_msgs: Vec<_> = msgs.iter().filter(|m| m.from == started.id).collect();
        assert_eq!(
            worker_msgs.len(),
            1,
            "expected exactly 1 room reply: {worker_msgs:?}"
        );
        assert_eq!(worker_msgs[0].body, "backup-pi-reply");

        // Verify agy ran once and pi ran once with the retried prompt and configured backup model.
        assert_eq!(fs::read_to_string(&agy_log).unwrap().lines().count(), 1);
        let pi_prompts = fs::read_to_string(&pi_prompt_log).unwrap();
        assert_eq!(pi_prompts.lines().count(), 1);
        assert!(fs::read_to_string(&pi_args_log)
            .unwrap()
            .contains("--model openai-codex/gpt-6.3-astra"));
        assert!(pi_prompts.contains("please solve this"));
        assert!(
            !pi_prompts.contains("[resumed-session-context]"),
            "retried turn must be excluded from replay preamble: {pi_prompts}"
        );

        // Verify zero duplicate user turn or duplicate user context frame on retry.
        let (_, turns) = mgr.session_history(&started.id).unwrap();
        let user_turns: Vec<_> = turns.iter().filter(|t| t.role == "user").collect();
        let assistant_turns: Vec<_> = turns.iter().filter(|t| t.role == "assistant").collect();
        assert_eq!(user_turns.len(), 1, "expected 1 user turn: {turns:?}");
        assert_eq!(
            assistant_turns.len(),
            1,
            "expected 1 assistant turn: {turns:?}"
        );
        assert_eq!(user_turns[0].seq, 1);
        assert_eq!(user_turns[0].metrics, None);
        let assistant_metrics = assistant_turns[0]
            .metrics
            .as_ref()
            .expect("winning failover assistant turn must carry persisted TurnMetrics");
        assert_eq!(assistant_metrics.turn_seq, 1);
        assert_eq!(
            final_summary.last_turn_metrics.as_ref(),
            Some(assistant_metrics)
        );
        let rows = wait_for_billing(dir.path(), 2).await;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row["turn_seq"] == 1
            && row["handle_turn"] == 1
            && row.get("rotated").is_none()));
        assert!(rows
            .iter()
            .any(|r| r["driver"] == "agy" && r["usage"]["input_tokens"] == 31));
        assert!(rows
            .iter()
            .any(|r| r["driver"] == "pi" && r["usage"]["total_tokens"] == 500));
        store.flush();
        let frames = store
            .list_context_frames(&started.id, None, None, None, 20)
            .unwrap();
        let user_frames: Vec<_> = frames
            .iter()
            .filter(|f| f.kind == crate::store::context::FrameKind::User)
            .collect();
        assert_eq!(
            user_frames.len(),
            1,
            "expected 1 user context frame: {frames:?}"
        );
    }

    #[tokio::test]
    async fn managed_session_quota_failover_guards_backup_exhaustion_non_quota_and_cancel() {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *session/set_config_option*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"configOptions\":[{{\"id\":\"model\",\"currentValue\":\"gemini-helium-low\"}}]}}}}"
            ;;
        *non-quota*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":-32000,\"message\":\"invalid tool arguments\"}}}}"
            ;;
        *cancel-me*)
            read -r _cancel
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"cancelled\"}}}}"
            ;;
        *)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            ;;
    esac
done
"#
            ),
        )
        .unwrap();

        let pi_prompt_log = dir.path().join("pi_prompts.log");
        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            format!(
                r#"#!/bin/sh
set -eu
read -r init
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionId":"pi-fb","model":{{"provider":"openai-codex","id":"gpt-6.3-astra","contextWindow":200000}}}}}}'
while read -r line; do
    case "$line" in
        *'"type":"prompt"'*)
            printf '%s\n' "$line" >> '{}'
            echo '{{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{{"disposition":"started"}}}}'
            echo '{{"type":"message_end","message":{{"role":"assistant","provider":"openai-codex","model":"gpt-6.3-astra","stopReason":"error","errorMessage":"HTTP 429 Too Many Requests"}}}}'
            echo '{{"type":"agent_settled"}}'
            ;;
        *'"type":"get_session_stats"'*)
            echo '{{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":100,"contextWindow":200000}}}}}}'
            ;;
    esac
done
"#,
                pi_prompt_log.display()
            ),
        )
        .unwrap();

        let comms = Arc::new(CommsHub::new());
        let mgr = Arc::new(SessionManager::with_launch_config(
            comms,
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
        ));
        mgr.set_config_path_override(Some(cfg_path));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        // 1. Non-quota error MUST NOT trigger failover.
        let s_non_quota = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                model: Some("gemini-helium-low".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &s_non_quota.id, SessionStatus::Idle).await;
        mgr.prompt(&s_non_quota.id, "non-quota failure".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &s_non_quota.id, SessionStatus::Running).await;
        let after_nq = wait_for_status(&mut events, &s_non_quota.id, SessionStatus::Idle).await;
        assert_eq!(after_nq.driver, "agy");
        assert!(
            !pi_prompt_log.exists(),
            "non-quota error must never invoke backup"
        );

        // 2. User cancellation MUST NOT trigger failover.
        mgr.prompt(&s_non_quota.id, "cancel-me".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &s_non_quota.id, SessionStatus::Running).await;
        mgr.cancel_turn(&s_non_quota.id).unwrap();
        let after_cancel = wait_for_status(&mut events, &s_non_quota.id, SessionStatus::Idle).await;
        assert_eq!(after_cancel.driver, "agy");
        assert!(
            !pi_prompt_log.exists(),
            "cancellation must never invoke backup"
        );

        // 3. Primary quota -> switches ONCE to backup -> backup also hits 429 -> QUOTA_PAUSE (no loop).
        mgr.prompt(&s_non_quota.id, "hit-quota".into())
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let paused = loop {
            let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("timed out waiting for backup quota pause")
                .unwrap();
            if let DaemonEvent::SessionUpdated { session } = ev {
                if session.id == s_non_quota.id
                    && session.driver == "pi"
                    && session
                        .last_error
                        .as_deref()
                        .is_some_and(|e| e.starts_with(crate::sessions::coordination::QUOTA_PAUSE))
                {
                    break session;
                }
            }
        };
        assert_eq!(paused.driver, "pi");
        assert!(paused
            .last_error
            .as_deref()
            .unwrap()
            .contains("also exhausted quota"));
        assert!(mgr.coordination_paused(&s_non_quota.id));
        assert_eq!(
            fs::read_to_string(&pi_prompt_log).unwrap().lines().count(),
            1,
            "backup must be invoked exactly once with zero infinite loop"
        );
    }

    #[tokio::test]
    async fn managed_session_quota_failover_live_reloads_config_without_restart() {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        // Start with NO sessions.fallback configured.
        fs::write(&cfg_path, "{}").unwrap();

        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *session/set_config_option*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"configOptions\":[{{\"id\":\"model\",\"currentValue\":\"gemini-helium-low\"}}]}}}}"
            ;;
        *)
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Error: quota exceeded"}}}}}}}}'
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            ;;
    esac
done
"#
            ),
        )
        .unwrap();

        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            r#"#!/bin/sh
set -eu
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-live","model":{"provider":"openai-codex","id":"gpt-6.3-astra","contextWindow":200000}}}'
while read -r line; do
    case "$line" in
        *'"type":"prompt"'*)
            echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
            echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"live-reloaded-backup-ok"}}'
            echo '{"type":"message_end","message":{"role":"assistant","provider":"openai-codex","model":"gpt-6.3-astra","stopReason":"stop","content":[{"type":"text","text":"live-reloaded-backup-ok"}],"usage":{"totalTokens":200}}}'
            echo '{"type":"agent_settled"}'
            ;;
        *'"type":"get_session_stats"'*)
            echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":200,"contextWindow":200000}}}'
            ;;
    esac
done
"#,
        )
        .unwrap();

        let comms = Arc::new(CommsHub::new());
        let mgr = Arc::new(SessionManager::with_launch_config(
            comms,
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
        ));
        mgr.set_config_path_override(Some(cfg_path.clone()));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                model: Some("gemini-helium-low".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        // 1. Without fallback configured -> pauses at QUOTA_PAUSE on agy.
        mgr.prompt(&sess.id, "first turn".into()).await.unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let paused = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert_eq!(paused.driver, "agy");
        assert!(paused
            .last_error
            .as_deref()
            .is_some_and(|e| e.starts_with(crate::sessions::coordination::QUOTA_PAUSE)));
        assert!(mgr.coordination_paused(&sess.id));

        // 2. Edit config.json live (zero daemon/manager restart!), resume, and send turn 2.
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        mgr.wake_session(&sess.id, false).await.unwrap();
        assert!(!mgr.coordination_paused(&sess.id));

        mgr.prompt(&sess.id, "second turn after live config edit".into())
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let switched = loop {
            let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("timed out waiting for live-reloaded failover")
                .unwrap();
            if let DaemonEvent::SessionUpdated { session } = ev {
                if session.id == sess.id
                    && session.driver == "pi"
                    && session.status == SessionStatus::Idle
                {
                    let (_, history) = mgr.session_history(&sess.id).unwrap();
                    if history.iter().any(|t| t.text == "live-reloaded-backup-ok") {
                        break session;
                    }
                }
            }
        };
        assert_eq!(switched.driver, "pi");
        assert_eq!(
            switched.model.as_deref(),
            Some("openai-codex/gpt-6.3-astra")
        );
        assert_eq!(switched.last_error, None);
    }

    #[tokio::test]
    async fn managed_session_same_driver_failover_self_guard_and_backup_launch_failure() {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "agy",
                        "model": "fixture-backup"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let set_model_log = dir.path().join("set_model.log");
        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
read -r init_line
echo '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1}}}}'
read -r new_line
echo '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"acp-1","configOptions":[{{"id":"model","currentValue":"fixture-primary"}}],"models":{{"currentModelId":"fixture-primary"}}}}}}'
current="fixture-primary"
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *session/set_config_option*)
            printf '%s\n' "$line" >> '{}'
            current="fixture-backup"
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"configOptions\":[{{\"id\":\"model\",\"currentValue\":\"fixture-backup\"}}]}}}}"
            ;;
        *)
            if [ "$current" = "fixture-primary" ]; then
                echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            elif printf '%s' "$line" | grep -q "trigger-self-quota"; then
                echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            else
                echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"in-place-backup-ok"}}}}}}}}'
                echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            fi
            ;;
    esac
done
"#,
                set_model_log.display()
            ),
        )
        .unwrap();

        let comms = Arc::new(CommsHub::new());
        let mgr = Arc::new(SessionManager::with_launch_config(
            comms,
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: dir.path().join("missing-pi-binary").into_os_string(),
                    prefix_args: Vec::new(),
                },
                ..Default::default()
            },
        ));
        mgr.set_config_path_override(Some(cfg_path.clone()));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        // 1. Same-driver AGY -> AGY switches in place and retries immediately.
        mgr.prompt(&sess.id, "hello primary".into()).await.unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let switched = loop {
            let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("timed out waiting for in-place failover")
                .unwrap();
            if let DaemonEvent::SessionUpdated { session } = ev {
                if session.id == sess.id
                    && session.model.as_deref() == Some("fixture-backup")
                    && session.status == SessionStatus::Idle
                {
                    let (_, history) = mgr.session_history(&sess.id).unwrap();
                    if history.iter().any(|t| t.text == "in-place-backup-ok") {
                        break session;
                    }
                }
            }
        };
        assert_eq!(switched.driver, "agy");
        assert_eq!(switched.model.as_deref(), Some("fixture-backup"));
        assert_eq!(
            fs::read_to_string(&set_model_log).unwrap().lines().count(),
            1
        );

        // 2. Already running on backup (agy/fixture-backup) -> quota pauses directly without self-switch!
        mgr.prompt(&sess.id, "trigger-self-quota".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let paused = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert!(paused
            .last_error
            .as_deref()
            .is_some_and(|e| e.starts_with(crate::sessions::coordination::QUOTA_PAUSE)));
        assert!(mgr.coordination_paused(&sess.id));
        assert_eq!(
            fs::read_to_string(&set_model_log).unwrap().lines().count(),
            1,
            "self-switch guard must not call set_model again"
        );

        // 3. Backup driver binary missing -> falls back cleanly to QUOTA_PAUSE with combined error.
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        mgr.wake_session(&sess.id, false).await.unwrap();
        mgr.prompt(&sess.id, "trigger-self-quota".into())
            .await
            .unwrap();
        let failed_fb = wait_for_status(&mut events, &sess.id, SessionStatus::Error).await;
        assert_eq!(failed_fb.driver, "agy");
        assert!(failed_fb.last_error.as_deref().is_some_and(|e| e
            .starts_with(crate::sessions::coordination::QUOTA_PAUSE)
            && e.contains("auto-failover to pi/openai-codex/gpt-6.3-astra failed")));
        assert!(mgr.coordination_paused(&sess.id));
    }

    #[tokio::test]
    async fn managed_session_stop_during_failover_init_and_set_model_never_resurrects_stopped() {
        use super::pi_rpc::PiLaunchConfig;

        // Part A: stop while cross-driver backup process is blocked in proc.initialize.
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
done
"#
            ),
        )
        .unwrap();

        let pi_init_started = dir.path().join("pi_init_started");
        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            format!(
                r#"#!/bin/sh
set -eu
read -r init
touch '{}'
exec sleep 30
"#,
                pi_init_started.display()
            ),
        )
        .unwrap();

        let store = Arc::new(StateStore::in_memory());
        let mgr = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store))),
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_config_path_override(Some(cfg_path));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        mgr.prompt(&sess.id, "trigger failover".into())
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while !pi_init_started.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("backup pi should enter init");

        mgr.stop_session(&sess.id).unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        store.flush();
        let (summary, _) = mgr.session_history(&sess.id).unwrap();
        assert_eq!(summary.status, SessionStatus::Stopped);
        let persisted = store.load_sessions_snapshot().unwrap();
        let row = persisted
            .sessions
            .iter()
            .find(|r| r.row.summary.id == sess.id)
            .unwrap();
        assert_eq!(row.row.summary.status, SessionStatus::Stopped);

        // Part B: stop while in-place AGY set_model is in flight.
        let dir_b = tempfile::tempdir().unwrap();
        let cfg_b = dir_b.path().join("config.json");
        fs::write(
            &cfg_b,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "agy",
                        "model": "fixture-backup"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        let sm_started = dir_b.path().join("sm_started");
        let agy_b = dir_b.path().join("mock_agy_b.sh");
        fs::write(
            &agy_b,
            format!(
                r#"#!/bin/sh
set -eu
read -r init_line
echo '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1}}}}'
read -r new_line
echo '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"acp-1","configOptions":[{{"id":"model","currentValue":"fixture-primary"}}],"models":{{"currentModelId":"fixture-primary"}}}}}}'
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *session/set_config_option*)
            touch '{}'
            exec sleep 30
            ;;
        *)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            ;;
    esac
done
"#,
                sm_started.display()
            ),
        )
        .unwrap();
        let store_b = Arc::new(StateStore::in_memory());
        let mgr_b = Arc::new(SessionManager::with_store(
            Arc::new(CommsHub::with_store(Arc::clone(&store_b))),
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_b.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
            Arc::clone(&store_b),
        ));
        mgr_b.set_config_path_override(Some(cfg_b));
        mgr_b.start_channel_router();
        let mut ev_b = mgr_b.subscribe_events();
        let sess_b = mgr_b
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir_b.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev_b, &sess_b.id, SessionStatus::Idle).await;

        mgr_b
            .prompt(&sess_b.id, "trigger in-place".into())
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while !sm_started.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("in-place set_model should start");

        mgr_b.stop_session(&sess_b.id).unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        store_b.flush();
        let (summary_b, _) = mgr_b.session_history(&sess_b.id).unwrap();
        assert_eq!(summary_b.status, SessionStatus::Stopped);
        let persisted_b = store_b.load_sessions_snapshot().unwrap();
        let row_b = persisted_b
            .sessions
            .iter()
            .find(|r| r.row.summary.id == sess_b.id)
            .unwrap();
        assert_eq!(row_b.row.summary.status, SessionStatus::Stopped);
    }

    #[tokio::test]
    async fn managed_session_normalized_self_switch_guard_matches_bare_pi_model_and_casing() {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        // Bare uppercase model name must match observed provider/model (`openai-codex/gpt-6.3-astra`).
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "GPT-6.3-ASTRA"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let spawn_log = dir.path().join("pi_spawns.log");
        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            format!(
                r#"#!/bin/sh
set -eu
echo spawned >> '{}'
read -r init
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionId":"pi-self","model":{{"provider":"openai-codex","id":"gpt-6.3-astra","contextWindow":200000}}}}}}'
while read -r line; do
    case "$line" in
        *'"type":"prompt"'*)
            echo '{{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{{"disposition":"started"}}}}'
            echo '{{"type":"message_end","message":{{"role":"assistant","provider":"openai-codex","model":"gpt-6.3-astra","stopReason":"error","errorMessage":"HTTP 429 Too Many Requests"}}}}'
            echo '{{"type":"agent_settled"}}'
            ;;
        *'"type":"get_session_stats"'*)
            echo '{{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":100,"contextWindow":200000}}}}}}'
            ;;
    esac
done
"#,
                spawn_log.display()
            ),
        )
        .unwrap();

        let mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
        ));
        mgr.set_config_path_override(Some(cfg_path));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        mgr.prompt(&sess.id, "hit quota on same model".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
        let paused = wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
        assert!(paused
            .last_error
            .as_deref()
            .is_some_and(|e| e.starts_with(crate::sessions::coordination::QUOTA_PAUSE)));
        assert!(mgr.coordination_paused(&sess.id));
        assert_eq!(
            fs::read_to_string(&spawn_log).unwrap().lines().count(),
            1,
            "normalized self-switch guard must prevent redundant teardown/restart"
        );
    }

    #[tokio::test]
    async fn managed_session_failover_handoff_preserves_strict_fifo_order() {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
done
"#
            ),
        )
        .unwrap();

        let pi_init_gate = dir.path().join("pi_init_gate");
        let pi_release = dir.path().join("pi_release");
        let pi_order_log = dir.path().join("pi_order.log");
        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            format!(
                r#"#!/bin/sh
set -eu
read -r init
touch '{}'
while [ ! -f '{}' ]; do sleep 0.01; done
echo '{{"id":"init-1","type":"response","command":"get_state","success":true,"data":{{"sessionId":"pi-fifo","model":{{"provider":"openai-codex","id":"gpt-6.3-astra","contextWindow":200000}}}}}}'
n=0
while read -r line; do
    case "$line" in
        *'"type":"prompt"'*)
            n=$((n + 1))
            printf '%s\n' "$line" >> '{}'
            echo "{{\"id\":\"prompt-$n\",\"type\":\"response\",\"command\":\"prompt\",\"success\":true,\"data\":{{\"disposition\":\"started\"}}}}"
            echo "{{\"type\":\"message_end\",\"message\":{{\"role\":\"assistant\",\"provider\":\"openai-codex\",\"model\":\"gpt-6.3-astra\",\"stopReason\":\"stop\",\"content\":[{{\"type\":\"text\",\"text\":\"reply-$n\"}}],\"usage\":{{\"totalTokens\":100}}}}}}"
            echo '{{"type":"agent_settled"}}'
            ;;
        *'"type":"get_session_stats"'*)
            echo '{{"id":"stats","type":"response","command":"get_session_stats","success":true,"data":{{"contextUsage":{{"tokens":100,"contextWindow":200000}}}}}}'
            ;;
    esac
done
"#,
                pi_init_gate.display(),
                pi_release.display(),
                pi_order_log.display()
            ),
        )
        .unwrap();

        let mgr = Arc::new(SessionManager::with_launch_config(
            Arc::new(CommsHub::new()),
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
        ));
        mgr.set_config_path_override(Some(cfg_path));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        // First prompt triggers failover to pi.
        mgr.prompt(&sess.id, "FIRST_PROMPT".into()).await.unwrap();
        timeout(Duration::from_secs(5), async {
            while !pi_init_gate.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("backup pi should reach init gate");

        // Enqueue a second prompt WHILE backup pi is still initializing.
        mgr.prompt(&sess.id, "SECOND_PROMPT".into()).await.unwrap();
        fs::write(&pi_release, "go").unwrap();

        timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(text) = fs::read_to_string(&pi_order_log) {
                    if text.lines().count() >= 2 {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("both prompts should run on backup pi");

        let logged = fs::read_to_string(&pi_order_log).unwrap();
        let lines: Vec<&str> = logged.lines().collect();
        assert_eq!(lines.len(), 2, "logged={logged}");
        assert!(
            lines[0].contains("FIRST_PROMPT") && !lines[0].contains("SECOND_PROMPT"),
            "retried prompt must run first (strict FIFO): {lines:?}"
        );
        assert!(
            lines[1].contains("SECOND_PROMPT"),
            "second arrival must run second: {lines:?}"
        );
    }

    #[tokio::test]
    async fn managed_session_failover_failure_notifies_parent_steward_detaches_peer_and_skips_false_activity(
    ) {
        use super::pi_rpc::PiLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let steward_inbox_log = dir.path().join("steward_prompts.log");
        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *child-fail-init*|*child-fail-spawn*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            ;;
        *)
            printf '%s\n' "$line" >> '{}'
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"noted"}}}}}}}}'
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            ;;
    esac
done
"#,
                steward_inbox_log.display()
            ),
        )
        .unwrap();

        // Backup Pi script fails during initialize (`get_state` returns success: false).
        let pi_script = dir.path().join("mock_pi_fail_init.sh");
        fs::write(
            &pi_script,
            r#"#!/bin/sh
set -eu
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":false,"error":"pi auth expired"}'
exit 1
"#,
        )
        .unwrap();

        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy_script.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![pi_script.as_os_str().to_os_string()],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_config_path_override(Some(cfg_path));
        mgr.start_channel_router();
        let mut events = mgr.subscribe_events();

        let room = comms
            .open_channel(
                "human",
                dir.path(),
                crate::comms::OpenChannelOpts {
                    name: Some("ops".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;

        let chief = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                channel: Some(room.id.clone()),
                handle: Some("chief".into()),
                role: AgentRole::Steward,
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &chief.id, SessionStatus::Idle).await;

        let child = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                channel: Some(room.id.clone()),
                handle: Some("helper".into()),
                role: AgentRole::Peer,
                parent_session_id: Some(chief.id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &child.id, SessionStatus::Idle).await;

        // Subcase A: Backup init fails -> NO false model_failover activity + parent gets failure handoff!
        mgr.prompt(&child.id, "child-fail-init".into())
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut saw_false_activity = false;
        let errored = loop {
            let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                .await
                .expect("timed out waiting for backup init failure")
                .unwrap();
            match ev {
                DaemonEvent::SessionActivity {
                    session_id,
                    tool_name,
                    ..
                } if session_id == child.id && tool_name.as_deref() == Some("model_failover") => {
                    saw_false_activity = true;
                }
                DaemonEvent::SessionUpdated { session }
                    if session.id == child.id && session.status == SessionStatus::Error =>
                {
                    break session;
                }
                _ => {}
            }
        };
        assert!(
            !saw_false_activity,
            "failed backup init must NOT emit a false model_failover activity"
        );
        assert!(errored.last_error.as_deref().is_some_and(|e| e
            .starts_with(crate::sessions::coordination::QUOTA_PAUSE)
            && e.contains("auto-failover")));
        assert!(mgr.coordination_paused(&child.id));

        // Parent steward must receive `[peer-turn-ended @helper (error)]` handoff!
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(text) = fs::read_to_string(&steward_inbox_log) {
                    if text.contains("[peer-turn-ended @helper (error)]") {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("parent steward must receive error handoff on backup init failure");

        // Subcase B: Sync resume_locked spawn failure -> detaches peer, notifies parent, skips false activity!
        let dir2 = tempfile::tempdir().unwrap();
        let cfg2 = dir2.path().join("config.json");
        fs::write(
            &cfg2,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        let steward_log2 = dir2.path().join("steward2.log");
        let agy2 = dir2.path().join("mock_agy2.sh");
        fs::write(
            &agy2,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *child-fail-spawn*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            ;;
        *)
            printf '%s\n' "$line" >> '{}'
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"noted"}}}}}}}}'
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            ;;
    esac
done
"#,
                steward_log2.display()
            ),
        )
        .unwrap();
        let store2 = Arc::new(StateStore::in_memory());
        let comms2 = Arc::new(CommsHub::with_store(Arc::clone(&store2)));
        let mgr2 = Arc::new(SessionManager::with_store(
            Arc::clone(&comms2),
            InteractiveLaunchConfig {
                agy: super::agy_acp::AgyLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![agy2.as_os_str().to_os_string()],
                },
                pi: PiLaunchConfig {
                    program: dir2.path().join("no-such-pi-binary").into_os_string(),
                    prefix_args: Vec::new(),
                },
                ..Default::default()
            },
            Arc::clone(&store2),
        ));
        mgr2.set_config_path_override(Some(cfg2));
        mgr2.start_channel_router();
        let mut ev2 = mgr2.subscribe_events();
        let room2 = comms2
            .open_channel(
                "human",
                dir2.path(),
                crate::comms::OpenChannelOpts {
                    name: Some("ops2".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        let chief2 = mgr2
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir2.path().to_string_lossy().into_owned(),
                channel: Some(room2.id.clone()),
                handle: Some("chief2".into()),
                role: AgentRole::Steward,
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev2, &chief2.id, SessionStatus::Idle).await;
        let child2 = mgr2
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir2.path().to_string_lossy().into_owned(),
                channel: Some(room2.id.clone()),
                handle: Some("helper2".into()),
                role: AgentRole::Peer,
                parent_session_id: Some(chief2.id.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut ev2, &child2.id, SessionStatus::Idle).await;

        mgr2.prompt(&child2.id, "child-fail-spawn".into())
            .await
            .unwrap();
        let err2 = wait_for_status(&mut ev2, &child2.id, SessionStatus::Error).await;
        assert_eq!(err2.driver, "agy");
        assert!(err2.last_error.as_deref().is_some_and(|e| e
            .starts_with(crate::sessions::coordination::QUOTA_PAUSE)
            && e.contains("auto-failover to pi/openai-codex/gpt-6.3-astra failed")));
        assert!(
            comms2
                .list_peers(None, None, false)
                .iter()
                .all(|p| p.id != child2.id),
            "sync resume_locked rollback must detach peer from active peers"
        );
        timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(text) = fs::read_to_string(&steward_log2) {
                    if text.contains("[peer-turn-ended @helper2 (error)]") {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("parent steward must receive error handoff on sync backup spawn failure");
        store.flush();
        store2.flush();
    }

    #[tokio::test]
    async fn session_turn_metrics_persists_across_restart_for_normal_and_failover_turns() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("state");
        let cfg_path = dir.path().join("config.json");
        fs::write(
            &cfg_path,
            serde_json::json!({
                "sessions": {
                    "fallback": {
                        "driver": "pi",
                        "model": "openai-codex/gpt-6.3-astra"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let agy_script = dir.path().join("mock_agy.sh");
        fs::write(
            &agy_script,
            format!(
                r#"#!/bin/sh
set -eu
{HANDSHAKE}
while read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
    case "$line" in
        *normal-turn*)
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call","toolCallId":"tc-1","title":"files/read","kind":"read","status":"in_progress"}}}}}}'
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"completed"}}}}}}'
            echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"normal-reply"}}}}}}}}'
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            ;;
        *failover-turn*)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"error\":{{\"code\":429,\"message\":\"Resource exhausted\"}}}}"
            ;;
        *)
            echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
            ;;
    esac
done
"#
            ),
        )
        .unwrap();

        let pi_script = dir.path().join("mock_pi.sh");
        fs::write(
            &pi_script,
            r#"#!/bin/sh
set -eu
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionId":"pi-1","model":{"provider":"openai-codex","id":"gpt-6.3-astra","contextWindow":200000}}}'
while read -r line; do
    case "$line" in
        *'"type":"prompt"'*)
            echo '{"id":"prompt-2","type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}'
            echo '{"type":"tool_execution_start","toolCallId":"pi-tc-1","toolName":"bash","args":{"command":"true"}}'
            echo '{"type":"tool_execution_end","toolCallId":"pi-tc-1","toolName":"bash","isError":false}'
            echo '{"type":"tool_execution_start","toolCallId":"pi-tc-2","toolName":"bash","args":{"command":"true"}}'
            echo '{"type":"tool_execution_end","toolCallId":"pi-tc-2","toolName":"bash","isError":false}'
            echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"failover-reply"}}'
            echo '{"type":"message_end","message":{"role":"assistant","provider":"openai-codex","model":"gpt-6.3-astra","stopReason":"stop","content":[{"type":"text","text":"failover-reply"}],"usage":{"totalTokens":500}}}'
            echo '{"type":"agent_settled"}'
            ;;
        *'"type":"get_session_stats"'*)
            echo '{"id":"stats-3","type":"response","command":"get_session_stats","success":true,"data":{"contextUsage":{"tokens":500,"contextWindow":200000}}}'
            ;;
    esac
done
"#,
        )
        .unwrap();

        let persistence_cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(data_dir),
            ..Default::default()
        };
        let launch_cfg = InteractiveLaunchConfig {
            agy: super::agy_acp::AgyLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec![agy_script.as_os_str().to_os_string()],
            },
            pi: crate::sessions::pi_rpc::PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec![pi_script.as_os_str().to_os_string()],
            },
            ..Default::default()
        };

        let (sid, emitted_turn1, emitted_turn2) = {
            let (store, notice) = StateStore::open(&persistence_cfg).unwrap();
            assert!(notice.is_none());
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let mgr = Arc::new(SessionManager::with_store(
                Arc::clone(&comms),
                launch_cfg.clone(),
                Arc::clone(&store),
            ));
            mgr.set_config_path_override(Some(cfg_path.clone()));
            let mut events = mgr.subscribe_events();

            let started = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: dir.path().to_string_lossy().into_owned(),
                    handle: Some("metrics-worker".into()),
                    role: AgentRole::Peer,
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

            // Turn 1: normal agy turn with 1 tool call.
            mgr.prompt(&started.id, "normal-turn".into()).await.unwrap();
            let mut turn1_metrics = None;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                    .await
                    .expect("turn 1 timed out")
                    .unwrap();
                match ev {
                    DaemonEvent::SessionTurnCompleted {
                        session_id,
                        metrics,
                    } if session_id == started.id => {
                        turn1_metrics = Some(metrics);
                    }
                    DaemonEvent::SessionUpdated { session }
                        if session.id == started.id
                            && session.status == SessionStatus::Idle
                            && turn1_metrics.is_some() =>
                    {
                        break;
                    }
                    _ => {}
                }
            }
            let turn1_metrics = turn1_metrics.unwrap();
            assert_eq!(turn1_metrics.turn_seq, 1);
            assert_eq!(turn1_metrics.tool_calls, 1);

            // Turn 2: agy returns 429 -> failover to pi with 2 tool calls on reclaimed seq 3.
            mgr.prompt(&started.id, "failover-turn".into())
                .await
                .unwrap();
            let mut turn2_metrics = None;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                let (_, ev) = tokio::time::timeout_at(deadline, events.recv())
                    .await
                    .expect("turn 2 failover timed out")
                    .unwrap();
                match ev {
                    DaemonEvent::SessionTurnCompleted {
                        session_id,
                        metrics,
                    } if session_id == started.id => {
                        turn2_metrics = Some(metrics);
                    }
                    DaemonEvent::SessionUpdated { session }
                        if session.id == started.id
                            && session.driver == "pi"
                            && session.status == SessionStatus::Idle
                            && turn2_metrics.is_some() =>
                    {
                        break;
                    }
                    _ => {}
                }
            }
            let turn2_metrics = turn2_metrics.unwrap();
            assert_eq!(turn2_metrics.turn_seq, 3);
            assert_eq!(turn2_metrics.tool_calls, 2);

            let (_, live_turns) = mgr.session_history(&started.id).unwrap();
            assert_eq!(live_turns.len(), 4);
            assert_eq!(live_turns[0].metrics, None);
            assert_eq!(live_turns[1].metrics.as_ref(), Some(&turn1_metrics));
            assert_eq!(live_turns[2].metrics, None);
            assert_eq!(live_turns[3].metrics.as_ref(), Some(&turn2_metrics));

            mgr.shutdown_all();
            store.flush();
            store.shutdown();
            (started.id, turn1_metrics, turn2_metrics)
        };

        // Reopen store + SessionManager (simulated daemon restart / detached client backfill).
        let (store2, notice2) = StateStore::open(&persistence_cfg).unwrap();
        assert!(notice2.is_none());
        let store2 = Arc::new(store2);
        let comms2 = Arc::new(CommsHub::with_store(Arc::clone(&store2)));
        let mgr2 = SessionManager::with_store(comms2, launch_cfg, Arc::clone(&store2));

        let (hydrated_summary, hydrated_turns) = mgr2.session_history(&sid).unwrap();
        assert_eq!(hydrated_turns.len(), 4);
        assert_eq!(hydrated_turns[0].role, "user");
        assert_eq!(hydrated_turns[0].metrics, None);
        assert_eq!(hydrated_turns[1].role, "assistant");
        assert_eq!(hydrated_turns[1].text, "normal-reply");
        assert_eq!(hydrated_turns[1].metrics, Some(emitted_turn1));
        assert_eq!(hydrated_turns[2].role, "user");
        assert_eq!(hydrated_turns[2].seq, 3);
        assert_eq!(hydrated_turns[2].metrics, None);
        assert_eq!(hydrated_turns[3].role, "assistant");
        assert_eq!(hydrated_turns[3].text, "failover-reply");
        assert_eq!(hydrated_turns[3].metrics.as_ref(), Some(&emitted_turn2));
        assert_eq!(hydrated_summary.last_turn_metrics, Some(emitted_turn2));
        store2.shutdown();
    }

    #[tokio::test]
    async fn auto_threshold_small_agent_brief_fallback_digest_inline_and_boot_hydration() {
        use crate::config::{ContextConfig, PersistenceConfig};
        use crate::store::StateStore;
        use cant_protocol::daemon::{CheckpointBriefSource, RoomBindingKind};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let persistence_cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":86000,"size":100000}}}}}}'
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"auto-rotate reply"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#
        ));
        let launch_cfg = InteractiveLaunchConfig {
            agy: agy_fixture.launch_config(),
            ..Default::default()
        };

        let (sid, expected_stats_after_boot) = {
            let (store, notice) = StateStore::open(&persistence_cfg).unwrap();
            assert!(notice.is_none());
            let store = Arc::new(store);
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let opened = comms
                .open_channel(
                    "host",
                    dir.path(),
                    crate::comms::OpenChannelOpts {
                        name: Some("n36-room".into()),
                        ..Default::default()
                    },
                )
                .unwrap();
            let room_id = opened.channel.id.clone();
            // Publish generic `room/digest` binding into Room Env.
            comms
                .room_env_set(
                    "host",
                    Some(&room_id),
                    crate::comms::env::RoomSetOpts {
                        name: "room/digest".into(),
                        kind: RoomBindingKind::Value {
                            value: serde_json::json!({
                                "direction": "Verify N36 checkpoints and telemetry",
                                "decisions": ["Keep Cant client-agnostic", "Fold REPL bursts >= 3"],
                                "openQuestions": []
                            }),
                        },
                        doc: None,
                        shared: true,
                        expectation: crate::comms::env::CasExpectation::Any,
                    },
                )
                .unwrap();

            let mgr = Arc::new(SessionManager::with_store(
                Arc::clone(&comms),
                launch_cfg.clone(),
                Arc::clone(&store),
            ));
            mgr.set_context_config_override(Some(ContextConfig {
                auto_rotate_percent: Some(80),
                ..Default::default()
            }));

            // Phase 1: Small-agent auto-brief hook SUCCEEDS -> brief_source == AutoBrief + digest_inlined == true.
            let hook_calls = Arc::new(AtomicUsize::new(0));
            let calls_clone = Arc::clone(&hook_calls);
            mgr.set_auto_brief_hook(Some(Arc::new(move |input: String| {
                let calls = Arc::clone(&calls_clone);
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    assert!(
                        input.contains("Verify N36 checkpoints"),
                        "brief input should include room/digest snapshot: {input}"
                    );
                    Ok(Some(
                        "Goal: finish N36 Track 1\nProgress: burst folding + digest inline wired\nNext: run full CI".into(),
                    ))
                })
            })));

            let mut events = mgr.subscribe_events();
            let sess = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    channel: Some(room_id.clone()),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

            // Append 4 ok REPL frames (to produce a burst) + 1 error REPL frame before triggering rotation.
            for i in 1..=5u64 {
                store
                    .append_context_frame(crate::store::context::NewContextFrame {
                        session_id: sess.id.clone(),
                        channel_id: Some(room_id.clone()),
                        kind: crate::store::context::FrameKind::ReplEval,
                        summary: Some(format!("step-{i}")),
                        body: format!("repl body {i}"),
                        pinned: false,
                        refs: Some(serde_json::json!({
                            "submissionId": i,
                            "status": if i == 5 { "error" } else { "ok" },
                            "isError": i == 5,
                        })),
                        created_at_ms: 10 + i,
                    })
                    .unwrap();
            }

            mgr.prompt(&sess.id, "trigger phase 1 auto-brief".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
            let rot1 = wait_for_status(&mut events, &sess.id, SessionStatus::Hibernated).await;
            assert_eq!(hook_calls.load(Ordering::SeqCst), 1);

            let cp1_id = rot1.active_checkpoint_id.clone().expect("cp1");
            let stats1 = rot1
                .last_checkpoint_stats
                .clone()
                .expect("rot1 must hydrate last_checkpoint_stats");
            assert_eq!(stats1.checkpoint_id, cp1_id);
            assert_eq!(stats1.trigger, "auto_threshold");
            assert_eq!(stats1.brief_source, CheckpointBriefSource::AutoBrief);
            assert!(stats1.digest_inlined, "room/digest should be inlined");
            assert!(stats1.seed_tokens > 0);
            let cp1 = store.get_context_checkpoint(&cp1_id).unwrap().unwrap();
            assert!(cp1.brief.contains("Goal: finish N36 Track 1"));
            assert!(cp1
                .projected_seed
                .contains("Room digest: direction: Verify N36"));

            // Phase 2: Small-agent auto-brief hook ERRORS -> rotation MUST NOT fail; carries prior brief!
            mgr.set_auto_brief_hook(Some(Arc::new(|_input: String| {
                Box::pin(async { Err("small-agent offline".into()) })
            })));
            // Turn 0 after rotation (anti-loop guard -> stays Idle)
            mgr.prompt(&sess.id, "turn 0 after cp1".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
            wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;
            // Turn 1 after rotation -> triggers auto_threshold with failing small-agent hook!
            mgr.prompt(&sess.id, "turn 1 triggers fallback carry".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;
            let rot2 = wait_for_status(&mut events, &sess.id, SessionStatus::Hibernated).await;
            let cp2_id = rot2.active_checkpoint_id.clone().expect("cp2");
            assert_ne!(cp2_id, cp1_id);
            let stats2 = rot2
                .last_checkpoint_stats
                .clone()
                .expect("rot2 must hydrate last_checkpoint_stats");
            assert_eq!(stats2.checkpoint_id, cp2_id);
            assert_eq!(stats2.brief_source, CheckpointBriefSource::Carried);
            assert!(stats2.digest_inlined);
            let cp2 = store.get_context_checkpoint(&cp2_id).unwrap().unwrap();
            assert!(
                cp2.brief.contains("Goal: finish N36 Track 1"),
                "failed auto-brief must carry forward prior brief: {}",
                cp2.brief
            );

            // Phase 3: Unconfigured small-agent (no hook, no config_path_override) on fresh session -> Empty brief, zero CLI spawns!
            mgr.set_auto_brief_hook(None);
            let sess_empty = mgr
                .start_session(StartSessionOpts {
                    driver: "agy".into(),
                    cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .await
                .unwrap();
            wait_for_status(&mut events, &sess_empty.id, SessionStatus::Idle).await;
            mgr.prompt(&sess_empty.id, "unconfigured llm turn".into())
                .await
                .unwrap();
            wait_for_status(&mut events, &sess_empty.id, SessionStatus::Running).await;
            let rot_empty =
                wait_for_status(&mut events, &sess_empty.id, SessionStatus::Hibernated).await;
            let empty_stats = rot_empty
                .last_checkpoint_stats
                .expect("unconfigured auto-rotate telemetry");
            assert_eq!(empty_stats.brief_source, CheckpointBriefSource::Empty);
            assert!(!empty_stats.digest_inlined);

            mgr.shutdown_all();
            store.flush();
            store.shutdown();
            (sess.id, stats2)
        };

        // Simulated daemon restart: last_checkpoint_stats MUST hydrate from active_checkpoint_id!
        let (store2, notice2) = StateStore::open(&persistence_cfg).unwrap();
        assert!(notice2.is_none());
        let store2 = Arc::new(store2);
        let comms2 = Arc::new(CommsHub::with_store(Arc::clone(&store2)));
        let mgr2 = SessionManager::with_store(comms2, launch_cfg, Arc::clone(&store2));
        let hydrated = mgr2
            .list_sessions()
            .0
            .into_iter()
            .find(|s| s.id == sid)
            .expect("hydrated session");
        assert_eq!(
            hydrated.last_checkpoint_stats,
            Some(expected_stats_after_boot)
        );
        store2.shutdown();
    }

    #[tokio::test]
    async fn auto_threshold_stop_during_async_auto_brief_never_holds_lock_or_resurrects() {
        use crate::config::ContextConfig;
        use tokio::sync::Notify;

        let agy_fixture = MockAcpFixture::new(&format!(
            r#"{HANDSHAKE}
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
  if [ -n "$id" ]; then
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"usage_update","used":90000,"size":100000}}}}}}'
    echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"slow-brief reply"}}}}}}}}'
    echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
  fi
done
"#
        ));
        let store = Arc::new(crate::store::StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mgr = Arc::new(SessionManager::with_store(
            comms,
            InteractiveLaunchConfig {
                agy: agy_fixture.launch_config(),
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        mgr.set_context_config_override(Some(ContextConfig {
            auto_rotate_percent: Some(80),
            ..Default::default()
        }));

        let hook_started = Arc::new(Notify::new());
        let never_done = Arc::new(Notify::new());
        let started_clone = Arc::clone(&hook_started);
        let never_clone = Arc::clone(&never_done);
        mgr.set_auto_brief_hook(Some(Arc::new(move |_input: String| {
            let started = Arc::clone(&started_clone);
            let never = Arc::clone(&never_clone);
            Box::pin(async move {
                started.notify_one();
                never.notified().await;
                Ok(Some("should never commit after stop".into()))
            })
        })));

        let mut events = mgr.subscribe_events();
        let sess = mgr
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: agy_fixture.dir.path().to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Idle).await;

        mgr.prompt(&sess.id, "start turn that triggers slow auto-brief".into())
            .await
            .unwrap();
        wait_for_status(&mut events, &sess.id, SessionStatus::Running).await;

        // Wait until the async small-agent brief hook is actively awaiting.
        tokio::time::timeout(std::time::Duration::from_secs(5), hook_started.notified())
            .await
            .expect("auto-brief hook must be invoked");

        // Prove `sessions.inner` lock is NOT held while awaiting small-agent brief!
        let (sessions, _) = mgr.list_sessions();
        assert!(sessions.iter().any(|s| s.id == sess.id));

        // Stop the session while auto-brief is in flight -> MUST complete promptly, cancel
        // auto-brief, leave status Stopped, and NEVER create/rotate a checkpoint afterwards!
        mgr.stop_session(&sess.id)
            .expect("stop_session must succeed while auto-brief is awaited");
        let stopped = wait_for_status(&mut events, &sess.id, SessionStatus::Stopped).await;
        assert_eq!(stopped.status, SessionStatus::Stopped);

        // Even if the slow future were released, the cancelled task must never resurrect or checkpoint.
        never_done.notify_waiters();
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        let after = mgr
            .list_sessions()
            .0
            .into_iter()
            .find(|s| s.id == sess.id)
            .expect("stopped session entry");
        assert_eq!(after.status, SessionStatus::Stopped);
        assert_eq!(after.active_checkpoint_id, None);
        assert_eq!(after.last_checkpoint_stats, None);
        assert!(
            store
                .list_context_checkpoints(&sess.id, 10)
                .unwrap()
                .is_empty(),
            "stopped session must not create a post-stop auto checkpoint"
        );
    }

    #[test]
    fn build_auto_brief_input_packs_newest_first_within_budget_and_keeps_chronological_order() {
        let store = crate::store::StateStore::in_memory();
        let sid = "sess_brief_pack";
        // Append 38 verbose ReplEval frames (>6000B total) followed by 2 recent User/Assistant frames.
        for i in 1..=38u64 {
            let summary = format!("old-step-{i:02} {}", "detail ".repeat(24));
            store
                .append_context_frame(crate::store::context::NewContextFrame {
                    session_id: sid.into(),
                    channel_id: None,
                    kind: crate::store::context::FrameKind::ReplEval,
                    summary: Some(summary),
                    body: format!("body {i}"),
                    pinned: false,
                    refs: Some(serde_json::json!({"submissionId": i, "status": "ok"})),
                    created_at_ms: i,
                })
                .unwrap();
        }
        store
            .append_context_frame(crate::store::context::NewContextFrame {
                session_id: sid.into(),
                channel_id: None,
                kind: crate::store::context::FrameKind::User,
                summary: Some("short user summary".into()),
                body: "CRITICAL-NEWEST-USER-EXCERPT: preserve newest hydrated intent".into(),
                pinned: false,
                refs: None,
                created_at_ms: 39,
            })
            .unwrap();
        store
            .append_context_frame(crate::store::context::NewContextFrame {
                session_id: sid.into(),
                channel_id: None,
                kind: crate::store::context::FrameKind::Assistant,
                summary: Some("short assistant summary".into()),
                body: "CRITICAL-NEWEST-ASSISTANT-EXCERPT: latest conclusion and next step".into(),
                pinned: false,
                refs: None,
                created_at_ms: 40,
            })
            .unwrap();

        let input = SessionManager::build_auto_brief_input(
            &store,
            sid,
            None,
            Some("direction: keep newest frames in auto-brief"),
        )
        .expect("non-empty auto-brief input");

        assert!(
            input.len() <= 6_000,
            "input must stay within 6000B budget (got {})",
            input.len()
        );
        // Header preserved
        assert!(input.contains("Room digest: direction: keep newest frames in auto-brief"));
        assert!(input.contains("Recent context frames:"));
        // Newest hydrated User & Assistant frames MUST survive!
        let user_pos = input
            .find("CRITICAL-NEWEST-USER-EXCERPT")
            .expect("newest hydrated user excerpt must survive");
        let asst_pos = input
            .find("CRITICAL-NEWEST-ASSISTANT-EXCERPT")
            .expect("newest hydrated assistant excerpt must survive");
        // Kept lines remain in chronological order (older before newer).
        assert!(
            user_pos < asst_pos,
            "kept frame lines must be in chronological order"
        );
        // Oldest frames dropped first when >6000B.
        assert!(
            !input.contains("old-step-01"),
            "oldest frame should have been dropped to fit newest frames"
        );
        assert!(
            input.contains("old-step-38"),
            "recent pre-turn frame should be retained"
        );
    }

    #[tokio::test]
    async fn duplicate_watches_coalesce_and_pre_checkpoint_watches_prune_on_rotation() {
        use crate::comms::env::{CasExpectation, RoomSetOpts, RoomWatchFilter};
        use cant_protocol::daemon::RoomBindingKind;

        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            StateStore::open(&crate::config::PersistenceConfig {
                enabled: true,
                data_dir: Some(dir.path().to_path_buf()),
                ..Default::default()
            })
            .unwrap()
            .0,
        );
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let room = comms
            .open_channel(
                "human",
                dir.path(),
                OpenChannelOpts {
                    name: Some("orchard".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        store
            .commit(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(crate::config::GuestId::Janet.into()),
                summary: SessionSummary {
                    id: "steward".into(),
                    channel_id: Some(room.id.clone()),
                    parent_session_id: None,
                    driver: "agy".into(),
                    cwd: "/workspace/demo".into(),
                    model: None,
                    available_models: Vec::new(),
                    handle: Some("steward".into()),
                    role: AgentRole::Steward,
                    status: SessionStatus::Idle,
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
                next_turn_seq: 1,
                created_at: 100,
                updated_at: 100,
            })))
            .unwrap();
        comms.register_managed("steward", Some(&room.id));
        comms.touch_peer("steward", dir.path(), HarnessKind::Worker);
        comms.join_channel("steward", dir.path(), &room.id).unwrap();
        let _ = comms.announce("steward", dir.path(), Some("steward"), None, None);
        comms.touch_peer("worker-1", dir.path(), HarnessKind::Worker);
        comms
            .join_channel("worker-1", dir.path(), &room.id)
            .unwrap();
        let _ = comms.announce("worker-1", dir.path(), Some("worker"), None, None);

        // Arm TWO overlapping watches for steward on the exact same binding (worker/status).
        let (_, w1) = comms
            .room_env_watch(
                "steward",
                Some(&room.id),
                "worker/status",
                RoomWatchFilter::FieldEquals {
                    field: "status".into(),
                    value: json!("done"),
                },
                true,
                Some("first watch".into()),
            )
            .unwrap();
        let (_, w2) = comms
            .room_env_watch(
                "steward",
                Some(&room.id),
                "worker/status",
                RoomWatchFilter::AnyChange,
                true,
                Some("second watch".into()),
            )
            .unwrap();
        assert_ne!(w1.id, w2.id);

        // Worker writes worker/status = done once -> BOTH overlapping watches fire before checkpoint.
        let (_, _, done_change) = comms
            .room_env_set(
                "worker-1",
                Some(&room.id),
                RoomSetOpts {
                    name: "status".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"status": "done"}),
                    },
                    doc: None,
                    shared: false,
                    expectation: CasExpectation::Any,
                },
            )
            .unwrap();
        let pending_before: Vec<_> = comms
            .pending_notices()
            .into_iter()
            .filter(|o| o.key.recipient == "steward")
            .collect();
        assert_eq!(pending_before.len(), 2);

        // Steward updates room/digest after done_change.rev and creates a checkpoint at digest_rev.
        let (_, _, digest_change) = comms
            .room_env_set(
                "steward",
                Some(&room.id),
                RoomSetOpts {
                    name: "room/digest".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"direction": "all caught up"}),
                    },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
            )
            .unwrap();
        assert!(digest_change.rev > done_change.rev);
        let cp_digest_rev = comms.room_digest_rev(&room.id);
        assert_eq!(cp_digest_rev, Some(digest_change.rev));

        // Arm TWO overlapping watches and trigger a POST-checkpoint write (rev > cp.digest_rev).
        let _ = comms
            .room_env_watch(
                "steward",
                Some(&room.id),
                "worker/after",
                RoomWatchFilter::AnyChange,
                true,
                None,
            )
            .unwrap();
        let _ = comms
            .room_env_watch(
                "steward",
                Some(&room.id),
                "worker/after",
                RoomWatchFilter::FieldEquals {
                    field: "status".into(),
                    value: json!("done"),
                },
                true,
                Some("post-checkpoint note".into()),
            )
            .unwrap();
        let (_, _, after_change) = comms
            .room_env_set(
                "worker-1",
                Some(&room.id),
                RoomSetOpts {
                    name: "after".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"status": "done"}),
                    },
                    doc: None,
                    shared: false,
                    expectation: CasExpectation::Any,
                },
            )
            .unwrap();
        assert!(after_change.rev > digest_change.rev);

        // Reconcile on rotation: BOTH pre-checkpoint watches (done_change.rev <= digest_rev)
        // are pruned, and the duplicate post-checkpoint watches on (worker/after, after_change.rev)
        // are coalesced into ONE notice.
        let pruned = comms.reconcile_watches_on_rotation("steward", &room.id, cp_digest_rev);
        assert_eq!(pruned, 3);
        let remaining: Vec<_> = comms
            .pending_notices()
            .into_iter()
            .filter(|o| o.key.recipient == "steward")
            .collect();
        assert_eq!(remaining.len(), 1);
        assert!(
            remaining[0]
                .key
                .cause
                .ends_with(&format!(":{}", after_change.rev)),
            "only coalesced post-checkpoint watch should remain, got: {}",
            remaining[0].key.cause
        );

        // Second rotation with NO pre-checkpoint watches to prune still coalesces duplicate
        // post-checkpoint watches on the same (key, rev).
        let _ = comms
            .room_env_watch(
                "steward",
                Some(&room.id),
                "worker/second",
                RoomWatchFilter::AnyChange,
                true,
                None,
            )
            .unwrap();
        let _ = comms
            .room_env_watch(
                "steward",
                Some(&room.id),
                "worker/second",
                RoomWatchFilter::AnyChange,
                true,
                Some("dup second".into()),
            )
            .unwrap();
        let _ = comms
            .room_env_set(
                "worker-1",
                Some(&room.id),
                RoomSetOpts {
                    name: "second".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"status": "done"}),
                    },
                    doc: None,
                    shared: false,
                    expectation: CasExpectation::Any,
                },
            )
            .unwrap();
        assert_eq!(
            comms.reconcile_watches_on_rotation("steward", &room.id, cp_digest_rev),
            1
        );

        store.shutdown();
    }
}

#[tokio::test]
async fn remove_session_persists_eval_summary_before_session_events_cascade() {
    use crate::config::PersistenceConfig;
    use crate::store::{SessionRow, StateStore, StoreOp};

    let dir = tempfile::tempdir().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.path().to_path_buf()),
        ..PersistenceConfig::default()
    };

    let room_id = {
        let (store, _) = StateStore::open(&cfg).expect("open store 1");
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let opened = comms
            .open_channel(
                "human",
                Path::new("/workspace/demo"),
                crate::comms::OpenChannelOpts {
                    name: Some("eval-summary".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let ch_id = opened.channel.id.clone();
        comms
            .join_channel("sess_eval_peer", Path::new("/workspace/demo"), &ch_id)
            .unwrap();
        store.send(StoreOp::UpsertSession(Box::new(SessionRow {
            guest_pinned: false,
            repl_guest: Some(crate::config::GuestId::Monty.into()),
            summary: SessionSummary {
                id: "sess_eval_peer".into(),
                channel_id: Some(ch_id.clone()),
                parent_session_id: None,
                driver: "pi".into(),
                cwd: "/workspace/demo".into(),
                model: Some("demo-model".into()),
                available_models: Vec::new(),
                handle: Some("worker-demo".into()),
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
            next_turn_seq: 1,
            created_at: 100,
            updated_at: 100,
        })));
        for (idx, (kind, is_error)) in [
            ("repl eval", false),
            ("repl eval", true),
            ("repl eval", true),
            ("repl inspect", true),
            ("repl eval", false),
        ]
        .into_iter()
        .enumerate()
        {
            store.send(StoreOp::InsertActivity {
                session_id: "sess_eval_peer".into(),
                turn_seq: 1,
                call_id: Some(format!("call-{idx}")),
                kind: kind.into(),
                summary: format!("{kind} summary"),
                code: Some("SECRET_CODE_BODY".into()),
                language: Some("python".into()),
                output: Some("SECRET_ERROR_TEXT".into()),
                display: None,
                is_error,
                timestamp_ms: 200 + idx as u64,
            });
        }
        store.flush();
        store.shutdown();
        ch_id
    };

    let (store, _) = StateStore::open(&cfg).expect("open store 2");
    let store = Arc::new(store);
    let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
    let mgr = SessionManager::with_store(
        Arc::clone(&comms),
        InteractiveLaunchConfig::default(),
        Arc::clone(&store),
    );
    assert_eq!(
        store
            .load_session_activities("sess_eval_peer", 50)
            .unwrap()
            .len(),
        5
    );

    mgr.remove_session("sess_eval_peer").unwrap();
    store.flush();

    // Cascade trigger removed session_events from SQLite.
    assert!(store
        .load_session_activities("sess_eval_peer", 50)
        .unwrap()
        .is_empty());

    // Privacy-safe eval summary was persisted to session-eval-summary/YYYY-MM.jsonl.
    let summary_dir = dir.path().join("session-eval-summary");
    let files: Vec<_> = fs::read_dir(&summary_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(files.len(), 1);
    let text = fs::read_to_string(&files[0]).unwrap();
    assert!(!text.contains("SECRET_CODE_BODY"));
    assert!(!text.contains("SECRET_ERROR_TEXT"));
    let lines: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 1);
    let row = &lines[0];
    assert!(row["timestamp"].as_u64().unwrap() > 1_000_000_000_000);
    assert_eq!(row["session_id"], "sess_eval_peer");
    assert_eq!(row["handle"], "worker-demo");
    assert_eq!(row["channel_id"], room_id);
    assert_eq!(row["driver"], "pi");
    assert_eq!(row["model"], "demo-model");
    assert_eq!(row["role"], "peer");
    assert_eq!(row["language"], "python");
    assert_eq!(row["evals"], 4);
    assert_eq!(row["ok"], 2);
    assert_eq!(row["errors"], 2);
    assert_eq!(row["retry_evals"], 2);
    assert_eq!(row["max_error_streak"], 2);
    // session-usage/ stays completely untouched.
    assert!(!dir.path().join("session-usage").exists());

    store.shutdown();
}
