//! Exercise the real connection loop and projected capabilities without a listener.
use super::*;
use crate::{capability::CapabilityError, daemon::handle_client, repl::ReplManager};
use cant_protocol::daemon::{
    AdapterScope, DaemonRequest as Request, DaemonResponse as Response, ExternalCapabilitySpec,
    WorkspaceKey,
};
use std::{future::Future, os::unix::fs::PermissionsExt, pin::Pin};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

const ADAPTER: &str = "shared-label";
const LOCAL: &str = "demo/local";
const GLOBAL: &str = "demo/global";

fn manager(w: &World) -> Arc<ReplManager> {
    let dir = w.dir.as_path();
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    Arc::new(ReplManager::for_janet_admission_test(World::open(
        &w.cfg, dir,
    )))
}

async fn context(repl: &ReplManager, sid: &str, launch: &ReplLaunchId) -> CallContext {
    let key = WorkspaceKey {
        session_id: sid.into(),
        cwd: repl.sessions().session_history(sid).unwrap().0.cwd,
        language: repl.sessions().language.id.into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };
    repl.managed_test_context(&key, launch).await
}

fn spec(tool: &str) -> ExternalCapabilitySpec {
    ExternalCapabilitySpec {
        tool_name: tool.into(),
        api_path: tool.split('/').map(str::to_owned).collect(),
        description: "Fixture operation".into(),
        params_schema: json!({"type":"object"}),
        result_schema: json!({"type":"object"}),
        positional: None,
    }
}

fn managed(sid: &str, id: &ReplLaunchId) -> Request {
    Request::AttachManagedV1 {
        session_id: sid.into(),
        launch: id.clone(),
        adapter_id: ADAPTER.into(),
        scope: AdapterScope::Session,
        private_room_aware: false,
        capabilities: vec![spec(LOCAL)],
        worker_driver: None,
    }
}

fn global(sid: &str) -> Request {
    Request::AttachAdapter {
        rotation_policy_v1: false,
        session_id: sid.into(),
        adapter_id: ADAPTER.into(),
        scope: AdapterScope::Global,
        private_room_aware: true,
        capabilities: vec![spec(GLOBAL)],
        worker_driver: None,
    }
}

fn update(revision: u64, tool: &str) -> Request {
    Request::UpdateManagedCapabilitiesV1 {
        revision,
        capabilities: vec![spec(tool)],
    }
}

fn result(call_id: String, source: &str) -> Request {
    Request::AdapterResult {
        call_id,
        ok: true,
        value: Some(json!({"from":source})),
        error: None,
    }
}

type Pending<'a> = Pin<Box<dyn Future<Output = Result<Value, CapabilityError>> + Send + 'a>>;

fn call<'a>(ctx: &'a CallContext, tool: &str, args: Value) -> Pending<'a> {
    ctx.extra_capabilities
        .iter()
        .find(|cap| cap.meta().tool_name == tool)
        .unwrap()
        .call(ctx, args)
}

// Poll only through enqueue. No timing assumptions about the daemon draining the queue.
async fn queued<'a>(ctx: &'a CallContext, tool: &str, args: Value) -> Pending<'a> {
    let mut call = call(ctx, tool, args);
    tokio::select! {
        biased;
        early = &mut call => panic!("not queued: {early:?}"),
        _ = std::future::ready(()) => call,
    }
}

// Drive this socket explicitly: an old loop can be held across replacement,
// including with a result, update or EOF already buffered at the peer.
struct Wire {
    io: BufReader<UnixStream>,
    server: Pin<Box<dyn Future<Output = ()>>>,
}

impl Wire {
    fn new(repl: &Arc<ReplManager>) -> Self {
        let (server, client) = UnixStream::pair().unwrap();
        Self {
            io: BufReader::new(client),
            server: Box::pin(handle_client(
                server,
                repl.clone(),
                CancellationToken::new(),
            )),
        }
    }

    async fn send(&mut self, request: Request) {
        let mut bytes = serde_json::to_vec(&request).unwrap();
        bytes.push(b'\n');
        self.io.get_mut().write_all(&bytes).await.unwrap();
    }

    async fn recv(&mut self) -> Response {
        let mut line = String::new();
        tokio::select! {
            _ = &mut self.server => panic!("unexpected disconnect"),
            n = self.io.read_line(&mut line) => assert_ne!(n.unwrap(), 0),
        }
        serde_json::from_str(&line).unwrap()
    }

    async fn attach(repl: &Arc<ReplManager>, request: Request) -> Self {
        let mut wire = Self::new(repl);
        wire.send(request).await;
        assert!(
            matches!(wire.recv().await, Response::AdapterAttached { adapter_id, rejected_capabilities, rotation_policy_v1: false } if adapter_id == ADAPTER && rejected_capabilities.is_empty())
        );
        wire
    }

    async fn reject(mut self, request: Request) {
        self.send(request).await;
        self.rejected().await;
    }

    async fn rejected(mut self) {
        self.server.await;
        let mut response = String::new();
        self.io.read_to_string(&mut response).await.unwrap();
        assert!(matches!(
            serde_json::from_str(&response),
            Ok(Response::Error { .. })
        ));
    }

    async fn invocation(&mut self, sid: &str, expected: &str) -> String {
        let Response::InvokeCapability {
            call_id,
            caller_session_id,
            tool_name,
            ..
        } = self.recv().await
        else {
            panic!("expected invocation")
        };
        assert_eq!(caller_session_id.as_deref(), Some(sid));
        assert_eq!(tool_name, expected);
        call_id
    }

    async fn answer(&mut self, call_id: String, pending: Pending<'_>, source: &str) {
        self.send(result(call_id, source)).await;
        tokio::select! {
            _ = &mut self.server => panic!("disconnected before result"),
            value = pending => assert_eq!(value.unwrap(), json!({"from":source})),
        }
    }

    async fn round_trip(&mut self, ctx: &CallContext, tool: &str) {
        let pending = queued(ctx, tool, json!({})).await;
        let id = self.invocation(&ctx.session_id, tool).await;
        self.answer(id, pending, &ctx.session_id).await;
    }

    async fn eof(self) {
        drop(self.io);
        self.server.await;
    }
}

#[test]
fn legacy_only_until_enabled_then_exact_live_writer_under_both_locks() {
    let w = World::new(false, false);
    w.db()
        .execute("UPDATE sessions SET id='other' WHERE id='sess_fern'", [])
        .unwrap();
    let mgr = w.boot();
    let missing = ReplLaunchId("unknown".into());
    assert!(!mgr.janet_launches_enabled());
    mgr.check_legacy_adapter(CHIEF).unwrap();
    assert!(mgr.with_pi(CHIEF, &missing, |_| unreachable!()).is_err());
    mgr.enable_janet_launches();
    for sid in [
        CHIEF,
        "other",
        "sess_pending",
        "codex-demo",
        "mcp-123",
        "worker-test",
        "pi-worker-test",
    ] {
        assert!(mgr.check_legacy_adapter(sid).is_err());
    }
    mgr.check_legacy_adapter("mcp-fixture").unwrap();
    let (writer, launch) = publish_pi(&mgr, CHIEF);
    let child = mgr
        .with_pi(CHIEF, &launch, |stop| {
            assert!(mgr.wake_lock.try_lock().is_err() && mgr.inner.try_lock().is_err());
            stop.child_token()
        })
        .unwrap();
    assert!(mgr.with_pi(CHILD, &launch, |_| unreachable!()).is_err());
    assert!(mgr.with_pi(CHIEF, &missing, |_| unreachable!()).is_err());
    assert!(!child.is_cancelled());
    writer.stop.cancel();
    assert!(child.is_cancelled());
    assert!(mgr.with_pi(CHIEF, &launch, |_| unreachable!()).is_err());
    w.close(mgr);
}

#[tokio::test]
async fn legacy_pi_worker_registration_requires_unstamped_mode_even_for_external_ids() {
    timeout(Duration::from_secs(5), async {
        let repl = Arc::new(ReplManager::for_test());
        let worker = |scope, driver: &str| Request::AttachAdapter {
            rotation_policy_v1: false,
            session_id: "external".into(),
            adapter_id: ADAPTER.into(),
            scope,
            private_room_aware: false,
            capabilities: vec![],
            worker_driver: Some(driver.into()),
        };
        let legacy = Wire::attach(&repl, worker(AdapterScope::Session, "pi")).await;
        assert!(repl.adapters().driver_adapter("pi").is_some());
        legacy.eof().await;
        repl.sessions().enable_janet_launches();
        for scope in [AdapterScope::Session, AdapterScope::Global] {
            for driver in ["pi", " \tpi\n"] {
                Wire::new(&repl).reject(worker(scope, driver)).await;
                assert!(repl.adapters().driver_adapter(driver).is_none());
            }
            Wire::attach(&repl, worker(scope, "demo")).await.eof().await;
        }
        repl.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn equal_labels_do_not_cross_launch_socket_or_legacy_global_boundaries() {
    timeout(Duration::from_secs(15), async {
        let w = World::new(false, false);
        let repl = manager(&w);
        let mgr = repl.sessions();
        let mut shared = Wire::attach(&repl, global("external")).await;
        Wire::new(&repl).reject(global(CHIEF)).await;
        let (_first, delayed) = publish_pi(mgr, CHIEF);
        let (_second, old) = publish_pi(mgr, CHIEF);
        let (_other, other) = publish_pi(mgr, CHILD);
        // First ever packet for the expired launch, before any live bridge exists.
        Wire::new(&repl).reject(managed(CHIEF, &delayed)).await;
        Wire::new(&repl).reject(managed(CHIEF, &other)).await;
        let mut left = Wire::attach(&repl, managed(CHIEF, &old)).await;
        let mut right = Wire::attach(&repl, managed(CHILD, &other)).await;
        Wire::new(&repl).reject(managed(CHIEF, &delayed)).await;
        Wire::new(&repl).reject(global(CHIEF)).await;
        let legacy = repl.adapters().capabilities_for_session(CHIEF);
        assert_eq!(legacy.len(), 1);
        assert_eq!(legacy[0].meta().tool_name, GLOBAL);
        assert!(repl.adapters().driver_adapter("pi").is_none());
        let stale = context(&repl, CHIEF, &old).await;
        let sibling = context(&repl, CHILD, &other).await;
        left.round_trip(&stale, LOCAL).await;
        right.round_trip(&sibling, LOCAL).await;
        shared.round_trip(&stale, GLOBAL).await;

        let pending = queued(&stale, LOCAL, json!({})).await;
        let id = left.invocation(CHIEF, LOCAL).await;
        let pending_global = queued(&stale, GLOBAL, json!({})).await;
        let global_id = shared.invocation(CHIEF, GLOBAL).await;
        mgr.reset_session(CHIEF).unwrap();
        let (_new, current) = publish_pi(mgr, CHIEF);
        assert!(pending.await.is_err() && pending_global.await.is_err());
        // The new launch and same-named global must survive late old traffic.
        let mut fresh = Wire::attach(&repl, managed(CHIEF, &current)).await;
        left.send(update(1, "demo/stale")).await;
        left.send(result(id, "late")).await;
        left.eof().await;
        shared.send(result(global_id, "late")).await;
        Wire::new(&repl).reject(managed(CHIEF, &old)).await;
        for name in [LOCAL, GLOBAL] {
            assert!(call(&stale, name, json!({})).await.is_err());
        }
        let live = context(&repl, CHIEF, &current).await;
        fresh.round_trip(&live, LOCAL).await;
        shared.round_trip(&live, GLOBAL).await;
        right.round_trip(&sibling, LOCAL).await;
        fresh.eof().await;
        assert!(call(&live, LOCAL, json!({})).await.is_err());
        shared.round_trip(&live, GLOBAL).await;
        right.eof().await;
        shared.eof().await;
        repl.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replacement_fences_late_update_result_and_eof_within_one_launch() {
    timeout(Duration::from_secs(15), async {
        let w = World::new(false, false);
        let repl = manager(&w);
        let (_writer, launch) = publish_pi(repl.sessions(), CHIEF);
        let mut first = Wire::attach(&repl, managed(CHIEF, &launch)).await;
        let stale = context(&repl, CHIEF, &launch).await;
        let pending = queued(&stale, LOCAL, json!({})).await;
        let _unanswered = first.invocation(CHIEF, LOCAL).await;
        let mut second = Wire::attach(&repl, managed(CHIEF, &launch)).await;
        assert!(pending.await.is_err());
        assert!(call(&stale, LOCAL, json!({})).await.is_err());
        let live = context(&repl, CHIEF, &launch).await;
        let pending = queued(&live, LOCAL, json!({})).await;
        let id = second.invocation(CHIEF, LOCAL).await;
        first.send(result(id.clone(), "stale connection")).await;
        first.send(update(1, "demo/stale")).await;
        first.eof().await;
        second.answer(id, pending, "replacement").await;
        second.round_trip(&live, LOCAL).await;
        let pending = queued(&live, LOCAL, json!({})).await;
        let _unanswered = second.invocation(CHIEF, LOCAL).await;
        second.eof().await;
        assert!(pending.await.is_err());
        repl.sessions().with_pi(CHIEF, &launch, |_| ()).unwrap();
        repl.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ordered_acks_partial_frame_and_rejected_batches_never_grant_half_a_catalog() {
    timeout(Duration::from_secs(15), async {
        let w = World::new(false, false);
        let repl = manager(&w);
        let (_writer, id) = publish_pi(repl.sessions(), CHIEF);
        let attach = || managed(CHIEF, &id);
        let mut wire = Wire::new(&repl);
        wire.send(attach()).await;
        // A partial update is held over an outbound invocation. Losing its
        // prefix when the queued write wins would corrupt the next ACK.
        let mut bytes = serde_json::to_vec(&update(1, "demo/next")).unwrap();
        bytes.push(b'\n');
        let (head, tail) = bytes.split_at(bytes.len() / 2);
        wire.io.get_mut().write_all(head).await.unwrap();
        assert!(matches!(
            wire.recv().await,
            Response::AdapterAttached { rejected_capabilities, .. } if rejected_capabilities.is_empty()
        ));
        let before = context(&repl, CHIEF, &id).await;
        let pending = queued(&before, LOCAL, json!({})).await;
        let call_id = wire.invocation(CHIEF, LOCAL).await;
        wire.io.get_mut().write_all(tail).await.unwrap();
        assert!(matches!(wire.recv().await, Response::ManagedCapabilitiesUpdated { revision: 1 }));
        wire.answer(call_id, pending, "in flight").await;
        assert!(call(&before, LOCAL, json!({})).await.is_err());
        wire.send(update(3, "demo/next")).await;
        assert!(matches!(wire.recv().await, Response::ManagedCapabilitiesUpdated { revision: 3 }));
        let after = context(&repl, CHIEF, &id).await;
        // An invalid batch may not displace even an existing same-ID bridge.
        let mut invalid = attach();
        if let Request::AttachManagedV1 { capabilities, .. } = &mut invalid {
            capabilities.push(spec("ui/unsafe"));
        }
        Wire::new(&repl).reject(invalid).await;
        wire.round_trip(&after, "demo/next").await;
        wire.reject(update(3, "demo/replayed")).await;
        assert!(call(&after, "demo/next", json!({})).await.is_err());
        for request in [
            update(0, LOCAL),
            update(2, LOCAL),
            Request::UpdateCapabilities { capabilities: vec![] },
            Request::UpdateManagedCapabilitiesV1 {
                revision: 1,
                capabilities: vec![spec(LOCAL), spec("ui/unsafe")],
            },
        ] {
            Wire::attach(&repl, attach()).await.reject(request).await;
            assert!(repl.adapters().managed_registrations(&id).is_empty());
        }
        let mut malformed = Wire::attach(&repl, attach()).await;
        malformed.io.get_mut().write_all(b"{broken\n").await.unwrap();
        malformed.rejected().await;
        assert!(repl.adapters().managed_registrations(&id).is_empty());
        Wire::attach(&repl, global("external")).await.reject(update(1, LOCAL)).await;
        assert!(repl.adapters().capabilities_for_session(CHIEF).is_empty());
        repl.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn full_queue_and_stalled_output_are_cancelled_without_replaying_frames() {
    timeout(Duration::from_secs(15), async {
        let w = World::new(false, false);
        let repl = manager(&w);
        let mgr = repl.sessions();
        let (_writer, id) = publish_pi(mgr, CHIEF);
        // Saturate only the response direction before handoff. Both requests
        // arrive together but the first ACK cannot finish. No timing sleeps,
        // assumed kernel buffer size, or oversized protocol frames.
        let (host, mut peer) = UnixStream::pair().unwrap();
        host.writable().await.unwrap();
        let mut filled = 0;
        loop {
            match host.try_write(&[0; 8192]) {
                Ok(0) => panic!("unexpected EOF"),
                Ok(n) => filled += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("{e}"),
            }
        }
        assert!(filled > 0);
        let mut requests = Vec::new();
        for frame in [managed(CHIEF, &id), update(1, "demo/premature")] {
            serde_json::to_writer(&mut requests, &frame).unwrap();
            requests.push(b'\n');
        }
        peer.write_all(&requests).await.unwrap();
        host.readable().await.unwrap();
        let server = handle_client(host, repl.clone(), CancellationToken::new());
        tokio::pin!(server);
        tokio::select! {
            biased;
            _ = &mut server => panic!("unexpected disconnect"),
            _ = std::future::ready(()) => (),
        }
        let ctx = context(&repl, CHIEF, &id).await;
        let mut queue = Vec::new();
        for _ in 0..64 {
            queue.push(queued(&ctx, LOCAL, json!({})).await);
        }
        assert_eq!(
            call(&ctx, LOCAL, json!({})).await.unwrap_err().name(),
            "AdapterBusyError"
        );
        mgr.reset_session(CHIEF).unwrap();
        server.await; // must not require any reads
        for call in queue {
            assert!(call.await.is_err());
        }
        let mut tail = Vec::new();
        peer.read_to_end(&mut tail).await.unwrap();
        assert_eq!(tail.len(), filled); // neither ACK nor calls replayed
        repl.shutdown().await;
    })
    .await
    .unwrap();
}
