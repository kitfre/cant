//! The admission fixture uses a missing child to stand in for an idle exit.
use super::*;
use crate::comms::{
    env::{CasExpectation, RoomSetOpts},
    OpenChannelOpts,
};
use crate::{
    config::PersistenceConfig, jobs::driver::WorkerDriverRegistry, language::StubLang,
    runner_process::RunnerCommand, store::checkpoints::Load,
};
use cant_protocol::{
    daemon::{RoomBindingKind, SessionStatus},
    runner::checkpoint::Offer,
};
use std::os::unix::fs::PermissionsExt;

const OFFER: Offer = Offer {
    version: cant_protocol::runner::checkpoint::VERSION,
    executable: [1; 32],
    stamp: [2; 32],
};
const LAST: Frontier = Frontier {
    attempt: 4,
    submission: 3,
    serial: 2,
};

fn history() -> ReplRequest {
    ReplRequest::History {
        id: None,
        offset: None,
        limit: None,
    }
}

fn eval() -> ReplRequest {
    ReplRequest::Eval {
        code: "42".into(),
        inputs: Default::default(),
        tool_summary: None,
    }
}

struct Idle {
    mgr: ReplManager,
    key: WorkspaceKey,
    slot: Arc<Mutex<ReplWorkspace>>,
    owner: ScopeGuard,
    old: String,
    _dir: tempfile::TempDir,
}

impl ReplManager {
    pub(crate) async fn managed_test_context(
        &self,
        key: &WorkspaceKey,
        launch: &ReplLaunchId,
    ) -> CallContext {
        let (reply, ()) = self
            .run_target(
                key.clone(),
                history(),
                ReplTarget::Managed(launch),
                |_, _| (),
            )
            .await
            .unwrap();
        assert!(!reply.is_error);
        let selected = self
            .select_janet(
                self.language.identity(),
                &mut key.clone(),
                None,
                &Default::default(),
                ReplTarget::Attached(&reply.workspace_id),
            )
            .await
            .unwrap();
        let slot = selected.original.unwrap();
        let mut ws = slot.lock().await;
        let (id, scope) = ws.meta.managed_caller().unwrap();
        assert!(id == launch && scope.same_epoch(&selected.scope) && !scope.is_revoked());
        let reply = self.sessions.reply_routes.snapshot(&key.session_id);
        let (plan, contracts) = ws.snapshot_catalog(&reply).ok().unwrap();
        let ctx = ws.bind_catalog(plan, contracts, key.env.clone()).ctx;
        // There is no installed runner in this admission-only fixture.
        ws.installed_catalog = None;
        ctx
    }

    pub(crate) fn for_janet_admission_test(store: StateStore) -> Self {
        store.enable_janet().unwrap();
        let mut mgr = ReplManager::with_store(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(store),
        );
        // Exercise the internal lifecycle without opting a stub into real child startup.
        mgr.comms.enable_repl_routes();
        mgr.sessions.enable_janet_launches();
        mgr.checkpoints = true;
        mgr
    }
}

impl Idle {
    async fn new(live_only: bool) -> Self {
        Self::fixture(live_only, false).await
    }

    async fn fixture(live_only: bool, mounted: bool) -> Self {
        let dir = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let path = dir.path().canonicalize().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(path.clone()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(
            notice.is_none() && store.is_persistent() && store.data_dir() == Some(path.as_path())
        );
        if mounted {
            use sha2::{Digest, Sha256};
            let mut row = cant_protocol::runner::MountedPrelude {
                name: "demo".into(),
                language: "janet".into(),
                preview_kinds: vec![],
                source: "(define demo/value 1)".into(),
                exports: vec![],
                sha256: String::new(),
            };
            let bytes =
                serde_json::to_vec(&(&row.language, &row.preview_kinds, &row.source, &row.exports))
                    .unwrap();
            row.sha256 = format!("{:x}", Sha256::digest(bytes));
            store
                .commit(crate::store::StoreOp::MountPrelude(row))
                .unwrap();
        }
        let mgr = ReplManager::for_janet_admission_test(store);
        let rows = mgr.sessions.preludes.snapshot().unwrap();
        assert_eq!(rows.len(), usize::from(mounted));
        let mounts = crate::sessions::encode_janet_mounts(&rows).unwrap().0;
        let key = WorkspaceKey {
            session_id: "demo-idle".into(),
            cwd: path.to_str().unwrap().into(),
            language: mgr.language.identity().id.into(),
            disabled_namespaces: vec![],
            worker_driver: "demo".into(),
            env: Default::default(),
        };
        let old = mgr.run(key.clone(), history()).await.unwrap().workspace_id;
        let slot = mgr.workspace_mutex_for_test(&key).await.unwrap();
        let owner = {
            let mut ws = slot.lock().await;
            let d = ws.durable.as_mut().unwrap();
            // Rotation discards the cursor. Use a real opaque empty cursor, never an image.
            let Load::Empty(cursor) = mgr.store.load(&d.scope, OFFER).await.unwrap() else {
                panic!("expected a fresh slot");
            };
            d.phase = Phase::Idle {
                cursor,
                frontier: LAST,
                mounts,
                live_only: live_only.then(|| LiveOnlyReason::Unsupported {
                    binding: Some("test".into()),
                    detail: "test".into(),
                }),
            };
            let owner = d.scope.clone();
            ws.next_submission = LAST.submission;
            ws.remember(Submission {
                id: LAST.submission,
                generation: 1,
                source: "41".into(),
                status: "ok",
                duration_ms: 0,
            });
            ws.executor = Some(RunnerExecutor::new(RunnerCommand {
                executable: dir.path().join("absent").into(),
                args: vec![],
            }));
            ws.sync_meta();
            ws.meta.state.lock().unwrap().active = true;
            owner
        };
        Self {
            mgr,
            key,
            slot,
            owner,
            old,
            _dir: dir,
        }
    }

    fn room(&self, name: &str) -> ReplRoomRoute {
        let channel = self
            .mgr
            .comms
            .open_channel(
                &self.key.session_id,
                Path::new(&self.key.cwd),
                OpenChannelOpts {
                    name: Some(name.into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        ReplRoomRoute {
            channel_id: channel.id,
            epoch: channel.repl_route_epoch.unwrap(),
        }
    }

    async fn stale(&self, id: &str, req: ReplRequest) {
        let result = self
            .mgr
            .run_target(self.key.clone(), req, ReplTarget::Attached(id), |_, _| {
                panic!("stale admission")
            })
            .await;
        assert!(matches!(result, Err(reason) if reason == STALE));
    }

    async fn inactive_id(&self) -> String {
        let mut slots = self.mgr.list_workspaces().await;
        assert_eq!(slots.len(), 1);
        let current = slots.pop().unwrap();
        assert!(!current.active);
        current.workspace_id
    }
}

#[tokio::test]
async fn managed_rotation_preserves_caller_without_sid_fallback_or_discovery() {
    use crate::store::checkpoints::{Partition, Scope};
    use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};

    let f = Idle::new(false).await;
    let mut key = f.key.clone();
    key.session_id = "sess_demo".into();
    key.worker_driver = "pi".into();
    crate::jobs::agents::register(&f.mgr.catalog);
    let mut ws = ReplWorkspace::new(key.clone(), &f.mgr, f.mgr.language.clone());
    // Seed a legacy SID registration below the socket gate. It must not be
    // used even when the current launch has no connected local provider.
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    for (scope, name) in [
        (AdapterScope::Session, "local"),
        (AdapterScope::Global, "shared"),
    ] {
        let spec = ExternalCapabilitySpec {
            tool_name: format!("demo/{name}"),
            api_path: vec!["demo".into(), name.into()],
            description: name.into(),
            params_schema: json!({}),
            result_schema: json!({}),
            positional: None,
        };
        let (_, rejected) = ws.adapters.attach(
            name.into(),
            key.session_id.clone(),
            scope,
            false,
            None,
            vec![spec],
            tx.clone(),
        );
        assert!(rejected.is_empty());
    }
    assert_eq!(
        ws.snapshot_catalog(&Snapshot::default())
            .ok()
            .unwrap()
            .0
            .extra
            .len(),
        2
    );
    // Same SID, but a standalone workspace gets neither global nor session adapters.
    let standalone = WorkspaceMeta {
        session_id: key.session_id.clone(),
        language: Language {
            id: GuestId::PsychoScript.as_str(),
            name: GuestId::PsychoScript.name(),
            program_format: "javascript",
        },
        ..Default::default()
    };
    assert!(standalone.adapter_registrations(&ws.adapters).is_empty());
    let launch = ReplLaunchId(Uuid::new_v4().to_string());
    let scope = f
        .mgr
        .store
        .janet_guard(
            Scope {
                sid: key.session_id.clone(),
                cwd: key.cwd.clone(),
                owner: Some(key.session_id.clone()),
                partition: Partition::Unbound,
                lease: None,
            },
            Default::default(),
            Some(Default::default()),
        )
        .unwrap();
    let selected = Selection {
        scope,
        original: None,
        observation: JanetObservation::Managed(launch.clone()),
    };
    let _watch = Watch::install(
        &selected,
        &mut ws,
        &f.mgr.workspaces,
        SlotKey {
            guest: f.mgr.language.identity().id,
            sid: key.session_id.clone(),
            cwd: key.cwd.clone(),
            partition: Partition::Unbound,
        },
    );
    // Rotation discards the opaque cursor; no runner or store operation uses it.
    ws.durable.as_mut().unwrap().phase = Phase::Idle {
        cursor: f.empty_candidate().await.cursor,
        frontier: LAST,
        mounts: MountId([0; 32]),
        live_only: None,
    };
    let old = ws.meta.clone();
    ws.rotate_dead();
    assert_ne!(old.workspace_id, ws.workspace_id);
    let (plan, contracts) = ws.snapshot_catalog(&Snapshot::default()).ok().unwrap();
    let ctx = ws.bind_catalog(plan, contracts, Default::default()).ctx;
    for meta in [&old, &ctx.execution().unwrap().workspace] {
        let (id, guard) = meta.managed_caller().unwrap();
        assert!(id == &launch && guard.same_epoch(&selected.scope));
        assert!(!json!(meta.snapshot()).to_string().contains(&launch.0));
    }
    assert_eq!(ctx.extra_capabilities.len(), 1);
    assert_eq!(ctx.extra_capabilities[0].meta().tool_name, "demo/shared");
    for name in ["__cant_agents_run", "__cant_agents_start"] {
        let tool = ctx.catalog.get_by_tool_name(name).unwrap();
        assert_eq!(
            tool.call(&ctx, json!({"task":"test"}))
                .await
                .unwrap_err()
                .name(),
            "WorkerUnavailable"
        );
    }
    // Discovery must not even wait on a matching workspace slot.
    let slots = f.mgr.workspaces.lock().await;
    tokio::select! {
        biased;
        info = f.mgr.tool_info(&key.language, &[], Some(&key.session_id)) => assert!(info.is_ok()),
        _ = std::future::ready(()) => panic!("discovery consulted session slots"),
    }
    drop(slots);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn unknown_or_missing_launch_cannot_borrow_an_ownerless_workspace() {
    let f = Idle::new(false).await;
    let launch = ReplLaunchId(Uuid::new_v4().to_string());
    let mut reserved = f.key.clone();
    reserved.session_id = "sess_missing".into();
    let mut spoof = f.key.clone();
    spoof
        .env
        .insert("CANT_REPL_LAUNCH".into(), launch.0.clone());
    for (key, target) in [
        (&f.key, ReplTarget::Managed(&launch)),
        (&reserved, ReplTarget::Plain),
        (&reserved, ReplTarget::Managed(&launch)),
        (&reserved, ReplTarget::Attached(&f.old)),
        (&spoof, ReplTarget::Plain),
        (&spoof, ReplTarget::Attached(&f.old)),
    ] {
        for request in [eval(), history(), ReplRequest::Reset, ReplRequest::Close] {
            let rejected = f
                .mgr
                .run_target(key.clone(), request, target, |_, _| {
                    panic!("unexpected receipt")
                })
                .await;
            assert!(rejected.is_err());
        }
    }
    assert_eq!(f.mgr.workspaces.lock().await.len(), 1);
    f.unchanged(&*f.slot.lock().await);
    assert!(matches!(
        f.mgr.store.load(&f.owner, OFFER).await.unwrap(),
        Load::Empty(_)
    ));
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn checkpoint_helpers_cannot_inspect_or_kill_a_sibling_guest() {
    let f = Idle::new(false).await;
    let mut other = f.key.clone();
    other.language = GuestId::PsychoScript.as_str().into();
    assert!(f.mgr.workspace_checkpoint_stats(&other).await.is_none());
    assert!(!f.mgr.kill_workspace_runner_for_test(&other).await);
    assert!(f.mgr.workspace_checkpoint_stats(&f.key).await.is_some());
    assert!(f.mgr.kill_workspace_runner_for_test(&f.key).await);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn idle_clean_exit_refuses_old_attachment_and_requires_exact_frontier() {
    let f = Idle::new(false).await;
    f.stale(&f.old, eval()).await;
    let new = f.inactive_id().await;
    assert_ne!(new, f.old);
    // The freshly rotated UUID is visible, but not an active attachment.
    for req in [eval(), history(), ReplRequest::Reset, ReplRequest::Close] {
        f.stale(&new, req).await;
    }
    let ws = f.slot.lock().await;
    assert!(
        matches!(ws.durable.as_ref().unwrap().phase, Phase::Cold(Some((frontier, _))) if frontier == LAST)
    );
    assert!(ws.executor.is_none() && ws.history.is_empty() && ws.retained_bytes == 0);
    assert_eq!(ws.generation, 1);
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn in_cell_stats_use_the_completed_frontier_until_dispatch_is_cancelled() {
    for (live_only, label) in [(false, "durable"), (true, "live_only")] {
        let f = Idle::new(live_only).await;
        let mut ws = f.slot.lock().await;
        crate::capabilities::workspace::register(&ws.catalog);
        let (plan, contracts) = ws.snapshot_catalog(&Snapshot::default()).ok().unwrap();
        // Simulate the fence in begin_durable without launching a runner.
        ws.durable.as_mut().unwrap().phase = Phase::Lost;
        let ctx = ws.bind_catalog(plan, contracts, Default::default()).ctx;
        ws.next_submission += 1;
        let guard = DispatchGuard(&mut ws);
        let tool = ctx
            .catalog
            .get_by_tool_name("__cant_workspace_stats")
            .unwrap();
        let stats = tool.call(&ctx, json!({})).await.unwrap();
        assert_eq!(stats["durability"], label);
        assert_eq!(stats["evaluations"], LAST.submission);
        assert!(stats["maxEvaluations"].is_null() && stats["maxSources"].is_null());
        drop(guard);
        assert_eq!(
            ctx.execution()
                .unwrap()
                .workspace
                .snapshot()
                .durability
                .as_deref(),
            Some("lost")
        );
        drop(ws);
        f.mgr.shutdown().await;
    }
}

#[tokio::test]
async fn idle_live_only_exit_is_sticky_loss_not_cold_recovery() {
    let f = Idle::new(true).await;
    // Check Lost before execution: even a mistaken Cold transition would
    // produce a lost reply because the stub cannot launch a runner.
    f.stale(&f.old, history()).await;
    let ws = f.slot.lock().await;
    assert!(ws.durable.as_ref().unwrap().lost());
    assert!(ws.executor.is_none());
    drop(ws);
    assert_eq!(f.inactive_id().await, f.old);
    f.stale(&f.old, eval()).await;
    let reply = f.mgr.run(f.key.clone(), eval()).await.unwrap();
    assert_eq!(reply.workspace_id, f.old);
    assert_eq!(reply.status, "lost");
    assert!(reply.is_error && reply.submission_id.is_none() && reply.text.contains(LOST));
    f.mgr.shutdown().await;
}

impl ReplManager {
    /// Hold the original slot across revocation and replacement. Every caller
    /// must leave via its original guard, without a receipt or a workspace lock.
    pub(crate) async fn assert_queued_janet_revoked<T>(
        &self,
        key: &WorkspaceKey,
        target: ReplTarget<'_>,
        workspace_id: &str,
        revoke: impl AsyncFnOnce() -> T,
    ) -> T {
        let slot = self
            .workspaces
            .lock()
            .await
            .values()
            .find(|s| s.meta.workspace_id == workspace_id)
            .unwrap()
            .workspace
            .clone();
        let held = slot.lock().await;
        let mut queued = Vec::new();
        for target in [target, ReplTarget::Attached(workspace_id)] {
            for request in [eval(), history(), ReplRequest::Reset, ReplRequest::Close] {
                let mut call = Box::pin(
                    self.run_target(key.clone(), request, target, |_, _| panic!("stale receipt")),
                );
                tokio::select! {
                    biased;
                    _ = &mut call => panic!("did not queue"),
                    _ = std::future::ready(()) => (),
                }
                queued.push(call);
            }
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let result = revoke().await;
            assert!(held.durable.as_ref().unwrap().scope.is_revoked());
            for call in queued {
                assert!(matches!(call.await, Err(reason) if reason == STALE));
            }
            result
        })
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn queued_room_reset_cannot_cross_a_backend_round_trip() {
    use cant_protocol::daemon::{Backend, BackendChange};
    let f = Idle::new(false).await;
    let mgr = &f.mgr;
    mgr.comms
        .enable_mixed_backends(mgr.store.backend_policy().unwrap());
    let route = f.room("demo-switch");
    let target = ReplTarget::Room(&route);
    let (before, ()) = mgr
        .run_target(f.key.clone(), history(), target, |_, _| ())
        .await
        .unwrap();
    let slot = mgr
        .workspaces
        .lock()
        .await
        .values()
        .find(|s| s.meta.workspace_id == before.workspace_id)
        .unwrap()
        .workspace
        .clone();
    let held = slot.lock().await;
    let mut queued = Box::pin(
        mgr.run_target(f.key.clone(), ReplRequest::Reset, target, |_, _| {
            panic!("stale reset was admitted")
        }),
    );
    tokio::select! {
        biased;
        _ = &mut queued => panic!("did not queue"),
        _ = std::future::ready(()) => (),
    }
    let id = Some(route.channel_id.as_str());
    let mut settings = mgr.comms.backend_settings(id, None).unwrap();
    for guest in [Backend::PsychoScript, Backend::Janet] {
        settings = mgr
            .comms
            .backend_settings(
                id,
                Some((&settings.revision, BackendChange::Default { guest })),
            )
            .unwrap();
    }
    assert!(!held.durable.as_ref().unwrap().scope.is_revoked());
    drop(held);
    assert!(matches!(queued.await, Err(reason) if reason == STALE));
    let fresh = ReplRoomRoute {
        epoch: settings.route.unwrap(),
        ..route
    };
    let (after, ()) = mgr
        .run_target(
            f.key.clone(),
            history(),
            ReplTarget::Room(&fresh),
            |_, _| (),
        )
        .await
        .unwrap();
    assert_eq!(after.workspace_id, before.workspace_id);
    mgr.shutdown().await;
}

#[tokio::test]
async fn queued_work_and_delayed_old_route_cannot_cross_reset() {
    let f = Idle::new(false).await;
    let route = f.room("demo-queue");
    let run = |target, req| {
        f.mgr
            .run_target(f.key.clone(), req, target, |_, _| panic!("stale admission"))
    };
    let (room, ()) = f
        .mgr
        .run_target(
            f.key.clone(),
            history(),
            ReplTarget::Room(&route),
            |_, _| (),
        )
        .await
        .unwrap();
    let replacement = f
        .mgr
        .assert_queued_janet_revoked(
            &f.key,
            ReplTarget::Room(&route),
            &room.workspace_id,
            async || {
                let next = f
                    .mgr
                    .comms
                    .reset_channel(
                        &f.key.session_id,
                        &route.channel_id,
                        None,
                        &[],
                        &[],
                        SessionStatus::Stopped,
                    )
                    .unwrap();
                let fresh = ReplRoomRoute {
                    channel_id: next.id,
                    epoch: next.repl_route_epoch.unwrap(),
                };
                assert_ne!(fresh, route);
                f.mgr
                    .run_target(
                        f.key.clone(),
                        history(),
                        ReplTarget::Room(&fresh),
                        |_, _| (),
                    )
                    .await
                    .unwrap()
                    .0
            },
        )
        .await;
    assert_ne!(replacement.workspace_id, room.workspace_id);
    assert!(run(ReplTarget::Room(&route), history()).await.is_err());
    assert!(run(ReplTarget::Attached(&room.workspace_id), eval())
        .await
        .is_err());
    assert!(f
        .mgr
        .list_workspaces()
        .await
        .iter()
        .any(|s| s.workspace_id == replacement.workspace_id));
    assert!(!f.owner.is_revoked());
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn room_defaults_are_per_call_and_close_spares_siblings_and_notices() {
    let f = Idle::new(false).await;
    let a = f.room("demo-one");
    let b = f.room("demo-two");
    let sid = &f.key.session_id;
    let (first, ()) = f
        .mgr
        .run_target(f.key.clone(), history(), ReplTarget::Room(&a), |_, _| ())
        .await
        .unwrap();
    let mut key = f.key.clone();
    let selection = f
        .mgr
        .select_janet(
            f.mgr.language.identity(),
            &mut key,
            None,
            &Default::default(),
            ReplTarget::Attached(&first.workspace_id),
        )
        .await
        .unwrap();
    assert_eq!(key.env["CANT_ROOM_CHANNEL"], a.channel_id);
    let sibling = selection.original.unwrap();
    sibling.lock().await.pins.set_for_test("keep", json!(3));
    for target in [ReplTarget::Plain, ReplTarget::Room(&b)] {
        assert!(f
            .mgr
            .run_target(key.clone(), history(), target, |_, _| panic!("wrong hint"))
            .await
            .is_err());
    }
    f.mgr
        .comms
        .room_env_set(
            "demo-writer",
            Some(&a.channel_id),
            RoomSetOpts {
                name: "marker".into(),
                kind: RoomBindingKind::Value { value: json!(1) },
                doc: None,
                shared: true,
                expectation: CasExpectation::Absent,
            },
        )
        .unwrap();
    // The stub cannot launch. Even a lost Eval would ordinarily publish a
    // context frame and consume pending environment changes for this SID.
    let (reply, ()) = f
        .mgr
        .run_target(f.key.clone(), eval(), ReplTarget::Room(&b), |_, _| ())
        .await
        .unwrap();
    assert_eq!(reply.status, "lost");
    let (closed, ()) = f
        .mgr
        .run_target(
            f.key.clone(),
            ReplRequest::Close,
            ReplTarget::Room(&b),
            |_, _| (),
        )
        .await
        .unwrap();
    assert!(!closed.is_error);
    assert_eq!(closed.workspace_id, reply.workspace_id);
    let memberships = f.mgr.comms.list_channels(Some(sid), false);
    for id in [&a.channel_id, &b.channel_id] {
        assert!(memberships
            .iter()
            .any(|ch| &ch.id == id && ch.member_ids.contains(sid)));
    }
    assert!(f
        .mgr
        .comms
        .take_env_delta_for_channel(sid, &a.channel_id)
        .unwrap()
        .contains("marker"));
    assert_eq!(sibling.lock().await.pins.snapshot()["keep"], 3);
    assert!(f.mgr.sessions.snapshot_pins(sid).is_empty());
    assert!(!selection.scope.is_revoked() && !f.owner.is_revoked());
    f.mgr.store.flush();
    assert!(f
        .mgr
        .store
        .list_context_frames(sid, None, None, None, 10)
        .unwrap()
        .is_empty());
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn attach_never_relaxes_the_callers_disabled_namespaces() {
    // Exercise the shared policy check without requiring a live Janet child.
    let mgr = ReplManager::for_test();
    let dir = tempfile::tempdir().unwrap();
    let mut key = WorkspaceKey {
        session_id: "demo-policy".into(),
        cwd: dir.path().to_str().unwrap().into(),
        language: mgr.language.identity().id.into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };
    let ws = mgr.run(key.clone(), history()).await.unwrap();
    key.disabled_namespaces.push("files".into());
    let result = mgr
        .run_target(
            key,
            history(),
            ReplTarget::Attached(&ws.workspace_id),
            |_, _| panic!("policy mismatch admitted"),
        )
        .await;
    assert!(matches!(result, Err(reason) if reason.contains("disabled namespaces")));
    mgr.shutdown().await;
}

impl Idle {
    async fn empty_candidate(
        &self,
    ) -> crate::executor::checkpoint::Opened<(
        u64,
        Option<cant_protocol::runner::RunnerUsage>,
        GenerationContracts,
    )> {
        let Load::Empty(cursor) = self.mgr.store.load(&self.owner, OFFER).await.unwrap() else {
            panic!("expected no checkpoint")
        };
        crate::executor::checkpoint::Opened {
            executor: RunnerExecutor::new(RunnerCommand {
                executable: self._dir.path().join("absent").into(),
                args: vec![],
            }),
            cursor,
            frontier: Frontier::default(),
            restored: None,
            evicted_reason: None,
            raw_bytes: None,
        }
    }

    fn intent(&self) -> Intent {
        Intent::capture(&self.mgr.sessions, &eval(), self.mgr.language.identity())
            .unwrap()
            .unwrap()
    }

    async fn unmount(&self) {
        self.mgr
            .sessions
            .unmount_prelude("demo".into())
            .await
            .unwrap();
        assert!(self.mgr.sessions.preludes.snapshot().unwrap().is_empty());
    }

    fn unchanged(&self, ws: &ReplWorkspace) {
        assert_eq!(ws.workspace_id, self.old);
        assert_eq!(ws.next_submission, LAST.submission);
        assert_eq!(ws.history.len(), 1);
        assert!(ws.executor.is_some());
        assert!(
            matches!(ws.durable.as_ref().unwrap().phase, Phase::Idle { frontier, .. } if frontier == LAST)
        );
    }
}

#[tokio::test]
async fn queued_first_request_cannot_adopt_empty_mounts_or_publish_a_slot() {
    let f = Idle::fixture(false, true).await;
    let mut key = f.key.clone();
    key.session_id = "demo-queued".into();
    let slots = f.mgr.workspaces.lock().await;
    let queued = f
        .mgr
        .run_target(key.clone(), eval(), ReplTarget::Plain, |_, _| {
            panic!("unexpected receipt")
        });
    tokio::pin!(queued);
    tokio::select! {
        biased;
        _ = &mut queued => panic!("did not queue"),
        _ = std::future::ready(()) => (),
    }
    drop(slots);
    f.unmount().await;
    assert!(matches!(queued.await, Err(e) if e == admission::MISMATCH));
    let slot = f.mgr.workspace_mutex_for_test(&key).await.unwrap();
    let id = slot.lock().await.workspace_id.clone();
    assert_eq!(f.mgr.list_workspaces().await.len(), 1);
    let attached = f
        .mgr
        .run_target(key, history(), ReplTarget::Attached(&id), |_, _| {
            panic!("hidden slot")
        })
        .await;
    assert!(matches!(attached, Err(e) if e == STALE));
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn dead_clean_mismatch_preserves_history_until_stale_attach_or_explicit_recovery() {
    for recovery in [ReplRequest::Close, ReplRequest::Reset] {
        let f = Idle::fixture(false, true).await;
        f.unmount().await;
        let rejected = f
            .mgr
            .run_target(f.key.clone(), eval(), ReplTarget::Plain, |_, _| {
                panic!("unexpected receipt")
            })
            .await;
        assert!(matches!(rejected, Err(e) if e == admission::MISMATCH));
        let history = f.mgr.run(f.key.clone(), history()).await.unwrap();
        assert_eq!(history.workspace_id, f.old);
        let ws = f.slot.lock().await;
        f.unchanged(&ws);
        drop(ws);
        f.stale(&f.old, eval()).await;
        assert_ne!(f.inactive_id().await, f.old);
        assert!(
            matches!(f.mgr.run(f.key.clone(), eval()).await, Err(e) if e == admission::MISMATCH)
        );
        assert!(!f.mgr.run(f.key.clone(), recovery).await.unwrap().is_error);
        assert!(f.owner.is_revoked());
        f.mgr.shutdown().await;
    }
}

#[tokio::test]
async fn warm_including_live_only_can_retry_the_exact_snapshot() {
    for live_only in [false, true] {
        let f = Idle::fixture(live_only, true).await;
        let mut ws = f.slot.lock().await;
        // Simulate the live probe and a generation bound to [] before demo was mounted.
        let Phase::Idle { mounts, .. } = &mut ws.durable.as_mut().unwrap().phase else {
            unreachable!()
        };
        *mounts = crate::sessions::encode_janet_mounts(&[]).unwrap().0;
        assert!(
            matches!(ws.stage(f.intent(), true, &Default::default(), &[]).await, Err(e) if e == admission::MISMATCH)
        );
        f.unchanged(&ws);
        f.unmount().await;
        let retry = ws
            .stage(f.intent(), true, &Default::default(), &[])
            .await
            .unwrap();
        assert!(retry.publish(&mut ws).unwrap().is_some());
        f.unchanged(&ws);
        assert!(
            matches!(ws.durable.as_ref().unwrap().phase, Phase::Idle { live_only: ref flag, .. } if flag.is_some() == live_only)
        );
        drop(ws);
        f.mgr.shutdown().await;
    }
}

#[tokio::test]
async fn empty_recovery_requires_the_exact_never_begun_frontier() {
    let f = Idle::fixture(false, true).await;
    let mut ws = f.slot.lock().await;
    let rows = f.mgr.sessions.preludes.snapshot().unwrap();
    let id = crate::sessions::encode_janet_mounts(&rows).unwrap().0;
    let stage = |ws: &ReplWorkspace, opened| {
        ws.stage_plan(
            rows.clone(),
            id,
            Some(Box::new(opened)),
            &Default::default(),
            &[],
        )
        .unwrap()
    };
    // Missing committed state is loss, even for a metadata-only attempt with no submission.
    for expected in [
        LAST,
        Frontier {
            attempt: 1,
            ..Default::default()
        },
    ] {
        ws.durable.as_mut().unwrap().phase = Phase::Cold(Some((expected, id)));
        assert!(matches!(
            stage(&ws, f.empty_candidate().await),
            admission::Stage::Lost(_)
        ));
    }

    // Fresh open, then a first-frame rejection before Begin leaves the store empty.
    ws.durable.as_mut().unwrap().phase = Phase::Cold(None);
    ws.history.clear();
    ws.retained_bytes = 0;
    let first = stage(&ws, f.empty_candidate().await)
        .publish(&mut ws)
        .unwrap();
    let oversized = ReplRequest::Eval {
        code: "x".repeat(MAX_SOURCE_BYTES + 1),
        inputs: Default::default(),
        tool_summary: None,
    };
    let reply = ws
        .run_inner(oversized, Turn::Janet(first), Default::default())
        .await;
    assert!(
        reply.is_error
            && reply.submission_id.is_none()
            && reply.text.contains("ReplPreparationError")
    );

    // An empty-set request queued before the exact set was remounted cannot replace it.
    let empty = Intent::capture(
        &ReplManager::for_test().sessions,
        &eval(),
        crate::language::JANET,
    )
    .unwrap()
    .unwrap();
    assert!(
        matches!(ws.stage(empty, false, &Default::default(), &[]).await, Err(e) if e == admission::MISMATCH)
    );
    assert_eq!(ws.workspace_id, f.old);
    let retry = stage(&ws, f.empty_candidate().await)
        .publish(&mut ws)
        .unwrap();
    assert!(retry.is_some());
    assert_ne!(ws.workspace_id, f.old);
    assert_eq!(ws.next_submission.checked_add(1), Some(1));
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn remount_before_publication_drops_only_the_open_candidate() {
    let f = Idle::fixture(false, true).await;
    let rows = f.mgr.sessions.preludes.snapshot().unwrap();
    let id = crate::sessions::encode_janet_mounts(&rows).unwrap().0;
    let mut opened = f.empty_candidate().await;
    opened.frontier = LAST;
    opened.restored = Some((9, None, GenerationContracts::default()));
    let mut ws = f.slot.lock().await;
    // Open has returned, but its locks, runner and counters are still off-side.
    let stage = ws
        .stage_plan(rows, id, Some(Box::new(opened)), &Default::default(), &[])
        .unwrap();
    f.unmount().await;
    assert!(matches!(stage.publish(&mut ws), Err(e) if e == admission::MISMATCH));
    f.unchanged(&ws);
    assert_eq!(ws.generation, 1);
    assert!(matches!(
        f.mgr.store.load(&f.owner, OFFER).await.unwrap(),
        Load::Empty(_)
    ));
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn after_publication_execute_and_reservations_keep_the_admitted_set() {
    let f = Idle::fixture(false, true).await;
    let mut ws = f.slot.lock().await;
    let stage = ws
        .stage(f.intent(), true, &Default::default(), &[])
        .await
        .unwrap();
    let plan = stage.publish(&mut ws).unwrap().unwrap();
    f.unmount().await;
    let rows = &plan.catalog.preludes;
    assert_eq!(rows.len(), 1);
    let id = crate::sessions::encode_janet_mounts(rows).unwrap().0;
    GenerationContracts::unpack(
        &plan.reservations.unwrap(),
        &ws.catalog,
        ws.language.as_ref(),
        id,
        rows,
    )
    .unwrap();
    assert!(
        matches!(ws.stage(f.intent(), true, &Default::default(), &[]).await, Err(e) if e == admission::MISMATCH)
    );
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn reservation_overflow_does_not_downgrade_or_publish_a_turn() {
    use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};
    let f = Idle::new(false).await;
    let ws = f.slot.lock().await;
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let (_, rejected) = ws.adapters.attach(
        "demo".into(),
        ws.session_id.clone(),
        AdapterScope::Session,
        false,
        None,
        vec![ExternalCapabilitySpec {
            tool_name: "x".repeat(crate::store::checkpoints::MAX_RESERVATIONS),
            api_path: vec!["demo".into(), "card".into()],
            description: String::new(),
            params_schema: json!({}),
            result_schema: json!({}),
            positional: None,
        }],
        tx,
    );
    assert!(rejected.is_empty());
    assert!(
        matches!(ws.stage(f.intent(), true, &Default::default(), &[]).await, Err(e) if e == admission::OVERFLOW)
    );
    f.unchanged(&ws);
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn rotation_probe_preserves_live_runner_and_pending_notice() {
    let f = Idle::new(true).await;
    let mut ws = f.slot.lock().await;
    let mut runner = crate::repl::tests::runner(
        r#"
        echo '{"type":"complete","runId":"r1","ok":false,"error":{"name":"GuestError","message":"no metadata"}}'
        read -r frame
        echo '{"type":"complete","runId":"r2","ok":true,"value":{"items":[{"name":"apple"}]}}'
        read -r frame"#,
    );
    let _peer = runner.mock_checkpoint_link(OFFER).await;
    ws.executor = Some(runner);
    let d = ws.durable.as_mut().unwrap();
    d.pending_notice = Some(DurabilityNotice::Restored);
    d.version += 1;
    assert_eq!(ws.rotation_bindings().await, None); // stale catalog: no frame sent
    f.unchanged(&ws);
    ws.durable.as_mut().unwrap().version -= 1;
    assert_eq!(ws.rotation_bindings().await, None); // guest error
    f.unchanged(&ws);
    assert_eq!(ws.rotation_bindings().await, Some(vec!["apple".into()]));
    f.unchanged(&ws);
    assert!(ws.executor.as_mut().unwrap().checkpoint_idle());
    assert!(matches!(
        ws.durable.as_ref().unwrap().pending_notice,
        Some(DurabilityNotice::Restored)
    ));
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn rotation_probe_discards_desynchronized_child_but_keeps_clean_frontier() {
    let f = Idle::new(false).await;
    let mut ws = f.slot.lock().await;
    // Stay alive after the malformed reply, as if ready for another submission.
    let mut runner = crate::repl::tests::runner("echo malformed; read -r frame");
    let _peer = runner.mock_checkpoint_link(OFFER).await;
    ws.executor = Some(runner);
    assert_eq!(ws.rotation_bindings().await, None);
    f.unchanged(&ws);
    assert!(!ws.executor.as_ref().unwrap().is_alive());
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn workspace_pins_survive_rotate_dead_and_clear_on_reset() {
    let f = Idle::new(false).await;
    let mut ws = f.slot.lock().await;
    ws.pins.set_for_test("checkpoint_note", json!({"step": 7}));
    let pins_arc = ws.pins.clone();
    ws.rotate_dead();
    assert!(Arc::ptr_eq(&pins_arc, &ws.pins));
    assert_eq!(ws.pins.snapshot()["checkpoint_note"], json!({"step": 7}));
    // Explicit reset (`clear_workspace`) discards pins.
    ws.clear_workspace().await;
    assert!(ws.pins.snapshot().is_empty());
    drop(ws);
    f.mgr.shutdown().await;
}

#[tokio::test]
async fn upgrade_notice_renders_directly_without_eviction_wrapper() {
    let f = Idle::new(false).await;
    let mut ws = f.slot.lock().await;
    let spec = ws.checkpoint_spec();
    let d = ws.durable.as_mut().unwrap();
    d.pending_notice = Some(DurabilityNotice::Evicted(
        crate::store::checkpoints::UPGRADE_REASON.to_owned(),
    ));
    assert_eq!(
        d.take_notice("Janet", spec),
        format!("\n\n{}", crate::store::checkpoints::UPGRADE_REASON)
    );
    d.pending_notice = Some(DurabilityNotice::Evicted("checkpoint pruned".to_owned()));
    assert_eq!(
        d.take_notice("Janet", spec),
        "\n\nWorkspace started fresh (checkpoint pruned)."
    );
    drop(ws);
    f.mgr.shutdown().await;
}
