//! Exercise the real connection loop and projected capabilities without a listener.
use super::*;
use crate::{
    capability::CapabilityError, daemon::handle_client, repl::ReplManager,
    transport::client::WsClient,
};
use cant_protocol::daemon::{
    AdapterScope, DaemonRequest as Request, DaemonResponse as Response, ExternalCapabilitySpec,
    WorkspaceKey, WsClientFrame, WsServerFrame,
};
use std::{future::Future, os::unix::fs::PermissionsExt, pin::Pin};
use tokio::net::UnixStream;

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
        workbench_skills: vec![],
        rotation_policy_v1: false,
        guest_policy_v1: false,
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

fn result(call_id: String, source: &str) -> WsClientFrame {
    WsClientFrame::AdapterResult {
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
    ws: WsClient,
    server: Pin<Box<dyn Future<Output = ()>>>,
    next_id: u64,
}

impl Wire {
    async fn new(repl: &Arc<ReplManager>) -> Self {
        let (server, client) = UnixStream::pair().unwrap();
        let mut server = Box::pin(handle_client(
            server,
            repl.clone(),
            CancellationToken::new(),
        ));
        let ws = tokio::select! {
            _ = &mut server => panic!("server exited during ws handshake"),
            res = WsClient::from_unix_stream(client) => res.unwrap(),
        };
        Self {
            ws,
            server,
            next_id: 1,
        }
    }

    async fn send_frame(&mut self, frame: WsClientFrame) {
        let fut = self.ws.send_frame(&frame);
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut self.server => {}
            _ = &mut fut => {}
        }
    }

    async fn send(&mut self, request: Request) {
        let id = format!("r{}", self.next_id);
        self.next_id += 1;
        self.send_frame(WsClientFrame::Request {
            id,
            idempotency_key: None,
            request,
        })
        .await;
    }

    async fn recv_frame(&mut self) -> WsServerFrame {
        let fut = self.ws.recv_frame();
        tokio::pin!(fut);
        tokio::select! {
            _ = &mut self.server => panic!("unexpected disconnect"),
            res = &mut fut => res.unwrap().expect("unexpected ws eof"),
        }
    }

    async fn recv(&mut self) -> Response {
        match self.recv_frame().await {
            WsServerFrame::Response { response, .. } => response,
            other => panic!("expected Response frame, got {other:?}"),
        }
    }

    async fn attach(repl: &Arc<ReplManager>, request: Request) -> Self {
        let mut wire = Self::new(repl).await;
        wire.send(request).await;
        assert!(
            matches!(wire.recv().await, Response::AdapterAttached { adapter_id, rejected_capabilities, rotation_policy_v1: false, guest_policy_v1: false } if adapter_id == ADAPTER && rejected_capabilities.is_empty())
        );
        wire
    }

    async fn reject(mut self, request: Request) {
        self.send(request).await;
        self.rejected().await;
    }

    async fn rejected(mut self) {
        let frame = self.recv_frame().await;
        assert!(
            matches!(
                frame,
                WsServerFrame::Response {
                    response: Response::Error { .. },
                    ..
                } | WsServerFrame::Error { .. }
            ),
            "expected rejection error frame, got {frame:?}"
        );
        let _ = self.ws.close().await;
        drop(self.ws);
        self.server.await;
    }

    async fn invocation(&mut self, sid: &str, expected: &str) -> String {
        let WsServerFrame::InvokeCapability {
            call_id,
            caller_session_id,
            tool_name,
            ..
        } = self.recv_frame().await
        else {
            panic!("expected invocation")
        };
        assert_eq!(caller_session_id.as_deref(), Some(sid));
        assert_eq!(tool_name, expected);
        call_id
    }

    async fn answer(&mut self, call_id: String, pending: Pending<'_>, source: &str) {
        self.send_frame(result(call_id, source)).await;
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

    async fn eof(mut self) {
        self.ws.close().await;
        drop(self.ws);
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
            workbench_skills: vec![],
            rotation_policy_v1: false,
            guest_policy_v1: false,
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
                Wire::new(&repl).await.reject(worker(scope, driver)).await;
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
        Wire::new(&repl).await.reject(global(CHIEF)).await;
        let (_first, delayed) = publish_pi(mgr, CHIEF);
        let (_second, old) = publish_pi(mgr, CHIEF);
        let (_other, other) = publish_pi(mgr, CHILD);
        // First ever packet for the expired launch, before any live bridge exists.
        Wire::new(&repl)
            .await
            .reject(managed(CHIEF, &delayed))
            .await;
        Wire::new(&repl).await.reject(managed(CHIEF, &other)).await;
        let mut left = Wire::attach(&repl, managed(CHIEF, &old)).await;
        let mut right = Wire::attach(&repl, managed(CHILD, &other)).await;
        Wire::new(&repl)
            .await
            .reject(managed(CHIEF, &delayed))
            .await;
        Wire::new(&repl).await.reject(global(CHIEF)).await;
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
        left.send_frame(result(id, "late")).await;
        left.eof().await;
        shared.send_frame(result(global_id, "late")).await;
        Wire::new(&repl).await.reject(managed(CHIEF, &old)).await;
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
        first
            .send_frame(result(id.clone(), "stale connection"))
            .await;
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
        let mut wire = Wire::new(&repl).await;
        wire.send(attach()).await;
        assert!(matches!(
            wire.recv().await,
            Response::AdapterAttached { rejected_capabilities, .. } if rejected_capabilities.is_empty()
        ));
        let before = context(&repl, CHIEF, &id).await;
        let pending = queued(&before, LOCAL, json!({})).await;
        let call_id = wire.invocation(CHIEF, LOCAL).await;
        wire.send(update(1, "demo/next")).await;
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
        Wire::new(&repl).await.reject(invalid).await;
        wire.round_trip(&after, "demo/next").await;
        wire.reject(update(3, "demo/replayed")).await;
        assert!(call(&after, "demo/next", json!({})).await.is_err());
        for request in [
            update(0, LOCAL),
            update(2, LOCAL),
            Request::UpdateCapabilities { workbench_skills: None, capabilities: vec![] },
            Request::UpdateManagedCapabilitiesV1 {
                revision: 1,
                capabilities: vec![spec(LOCAL), spec("ui/unsafe")],
            },
        ] {
            Wire::attach(&repl, attach()).await.reject(request).await;
            assert!(repl.adapters().managed_registrations(&id).is_empty());
        }
        let mut malformed = Wire::attach(&repl, attach()).await;
        malformed.ws.send_raw_text("{broken".into()).await.unwrap();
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
        // Attach over WS, saturate the adapter's outbound queue with 64 calls
        // without the client draining them, and verify session reset cancels
        // the server loop cleanly and fails every pending call.
        let wire = Wire::attach(&repl, managed(CHIEF, &id)).await;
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
        wire.server.await; // must exit cleanly without client reads
        for call in queue {
            assert!(call.await.is_err());
        }
        drop(wire.ws);
        repl.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn control_tools_bind_authority_and_filter_both_discovery_and_dispatch() {
    let w = World::new(false, false);
    w.db()
        .execute(
            "UPDATE channels SET private=1, members_json=json_array(?1,?2)",
            [CHIEF, CHILD],
        )
        .unwrap();
    let repl = manager(&w);
    crate::capabilities::register_builtin_capabilities(repl.catalog());
    let mgr = repl.sessions();
    let (_chief, chief) = publish_pi(mgr, CHIEF);
    let (writer, child) = publish_pi(mgr, CHILD);
    let (tx, mut rx) = mpsc::channel(4);
    let (hidden, _) = mgr.adapters.attach(
        "old".into(),
        "desktop".into(),
        AdapterScope::Global,
        false,
        None,
        vec![spec("demo/hidden")],
        tx.clone(),
    );
    let (visible, _) = mgr.adapters.attach(
        "new".into(),
        "desktop-v2".into(),
        AdapterScope::Global,
        true,
        None,
        vec![
            spec("demo/visible"),
            spec("demo/restricted"),
            spec("background/run"),
        ],
        tx,
    );
    let mut wire = Wire::new(&repl).await;
    let list = |sid: Option<&str>, launch: Option<&ReplLaunchId>, cwd: Option<&str>| {
        Request::ControlTools {
            session_id: sid.map(str::to_owned),
            launch: launch.cloned(),
            cwd: cwd.map(str::to_owned),
            disabled_namespaces: vec!["room".into(), "demo/restricted".into()],
        }
    };
    for req in [
        list(Some(CHILD), None, None),
        list(Some(CHIEF), Some(&child), None),
        list(Some(CHILD), Some(&child), Some("/workspace/other")),
        list(None, Some(&ReplLaunchId("missing".into())), None),
    ] {
        wire.send(req).await;
        assert!(matches!(wire.recv().await, Response::Error { .. }));
    }
    for (launch, steward) in [(&chief, true), (&child, false)] {
        wire.send(list(None, Some(launch), None)).await;
        let Response::ControlTools { tools } = wire.recv().await else {
            panic!("expected authorized control list")
        };
        let has = |name: &str| tools.iter().any(|t| t.name == name);
        assert_eq!(has("cant_sessions"), steward);
        assert_eq!(has("cant_workspaces"), steward);
        let ctx = tools.iter().find(|t| t.name == "cant_ctx").unwrap();
        let actions = ctx.input_schema["properties"]["action"]["enum"]
            .as_array()
            .unwrap();
        assert_eq!(actions.contains(&json!("branch")), steward);
        assert!(
            has("demo_visible")
                && !has("demo_hidden")
                && !has("demo_restricted")
                && !has("background_run")
                && !has("cant_room")
        );
    }
    let call = |tool: &str| Request::ControlCall {
        session_id: Some(CHILD.into()),
        launch: Some(child.clone()),
        cwd: None,
        disabled_namespaces: vec!["room".into(), "demo/restricted".into()],
        tool: tool.into(),
        arguments: json!({"action":"list"}),
    };
    for tool in [
        "cant_sessions",
        "cant_workspaces",
        "cant_room",
        "demo_hidden",
        "demo_restricted",
        "background_run",
        "system_exec",
        "http_request",
        "files/read",
        "cant_llm",
        "cant_sqlite",
        "cant_pty",
        "cant_modules",
        "cant_workspace",
        "cant_daemon",
    ] {
        wire.send(call(tool)).await;
        assert!(
            matches!(wire.recv().await, Response::ControlCall { ok: false, .. }),
            "{tool}"
        );
    }
    for (sid, cwd) in [(CHIEF, None), (CHILD, Some("/workspace/other"))] {
        let mut spoof = call("cant_channels");
        if let Request::ControlCall {
            session_id,
            cwd: asserted,
            ..
        } = &mut spoof
        {
            *session_id = Some(sid.into());
            *asserted = cwd.map(str::to_owned);
        }
        wire.send(spoof).await;
        assert!(matches!(
            wire.recv().await,
            Response::ControlCall { ok: false, .. }
        ));
    }
    let mut branch = call("cant_ctx");
    if let Request::ControlCall { arguments, .. } = &mut branch {
        *arguments = json!({"action":"branch", "role":"steward"});
    }
    wire.send(branch).await;
    assert!(
        matches!(wire.recv().await, Response::ControlCall { ok:false, error:Some(e), .. } if e == "Unknown or disabled action")
    );
    wire.send(call("demo_visible")).await;
    let (reply, ()) = tokio::join!(wire.recv(), async {
        let WsServerFrame::InvokeCapability {
            call_id,
            caller_session_id,
            ..
        } = timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("missing invocation")
        };
        assert_eq!(caller_session_id.as_deref(), Some(CHILD));
        visible.resolve_result(&call_id, true, Some(json!(42)), None);
    });
    assert!(matches!(reply,Response::ControlCall{ok:true,value:Some(v),..} if v==42));
    writer.stop.cancel();
    wire.send(call("demo_visible")).await;
    assert!(matches!(
        wire.recv().await,
        Response::ControlCall { ok: false, .. }
    ));
    mgr.adapters.detach(&hidden);
    mgr.adapters.detach(&visible);
    wire.eof().await;
    w.close(mgr.clone());
}

#[tokio::test]
async fn control_tools_wrap_non_object_adapter_schemas_and_unwrap_value_on_call() {
    let w = World::new(false, false);
    let repl = manager(&w);
    crate::capabilities::register_builtin_capabilities(repl.catalog());
    let mgr = repl.sessions();
    let (_writer, chief) = publish_pi(mgr, CHIEF);
    let (tx, mut rx) = mpsc::channel(4);
    let mut scalar = spec("project/actions");
    scalar.params_schema = json!({"type": "string"});
    let mut bare_object = spec("project/status");
    bare_object.params_schema = json!({"type": "object"});
    let (adapter, _) = mgr.adapters.attach(
        "kea".into(),
        "desktop".into(),
        AdapterScope::Global,
        true,
        None,
        vec![scalar, bare_object],
        tx,
    );

    let mut wire = Wire::new(&repl).await;
    wire.send(Request::ControlTools {
        session_id: None,
        launch: Some(chief.clone()),
        cwd: None,
        disabled_namespaces: vec![],
    })
    .await;
    let Response::ControlTools { tools } = wire.recv().await else {
        panic!("expected control tools");
    };
    let actions = tools.iter().find(|t| t.name == "project_actions").unwrap();
    assert_eq!(
        actions.input_schema,
        json!({
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"],
            "additionalProperties": false,
        })
    );
    let status = tools.iter().find(|t| t.name == "project_status").unwrap();
    assert_eq!(status.input_schema["type"], "object");
    assert!(status.input_schema["properties"].is_object());

    // Missing `value` or extra keys must be rejected cleanly before invoking the adapter.
    for bad_args in [json!({}), json!({"value": "cant", "extra": 1})] {
        wire.send(Request::ControlCall {
            session_id: None,
            launch: Some(chief.clone()),
            cwd: None,
            disabled_namespaces: vec![],
            tool: "project_actions".into(),
            arguments: bad_args,
        })
        .await;
        assert!(matches!(
            wire.recv().await,
            Response::ControlCall { ok: false, .. }
        ));
    }

    // Valid wrapped call unwraps `value` back to the raw string the adapter expects.
    wire.send(Request::ControlCall {
        session_id: None,
        launch: Some(chief.clone()),
        cwd: None,
        disabled_namespaces: vec![],
        tool: "project_actions".into(),
        arguments: json!({"value": "cant"}),
    })
    .await;
    let (reply, ()) = tokio::join!(wire.recv(), async {
        let WsServerFrame::InvokeCapability { call_id, args, .. } =
            timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap()
        else {
            panic!("missing invocation");
        };
        assert_eq!(args, json!("cant"));
        adapter.resolve_result(&call_id, true, Some(json!({"project": "cant"})), None);
    });
    assert!(matches!(
        reply,
        Response::ControlCall { ok: true, value: Some(v), .. } if v["project"] == "cant"
    ));

    mgr.adapters.detach(&adapter);
    wire.eof().await;
    w.close(mgr.clone());
}
