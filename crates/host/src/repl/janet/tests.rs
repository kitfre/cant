//! Admission only: the missing child stands in for an idle exit. No worker is launched.
use super::*;
use crate::comms::{
    env::{CasExpectation, RoomSetOpts},
    OpenChannelOpts,
};
use crate::{
    config::PersistenceConfig, jobs::driver::WorkerDriverRegistry, language::StubLang,
    runner_process::RunnerCommand, store::janet::Load,
};
use cant_protocol::{
    daemon::{RoomBindingKind, SessionStatus},
    runner::janet::Offer,
};
use std::os::unix::fs::PermissionsExt;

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
        mgr.checkpoints = true;
        mgr
    }
}

impl Idle {
    async fn new(live_only: bool) -> Self {
        let dir = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(notice.is_none() && store.is_persistent() && store.data_dir() == Some(dir.path()));
        let mgr = ReplManager::for_janet_admission_test(store);
        let key = WorkspaceKey {
            session_id: "demo-idle".into(),
            cwd: dir.path().to_str().unwrap().into(),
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
            let offer = Offer {
                version: 1,
                executable: [1; 32],
                stamp: [2; 32],
            };
            // Rotation discards the cursor. Use a real opaque empty cursor, never an image.
            let Load::Empty(cursor) = mgr.store.load(&d.scope, offer).await.unwrap() else {
                panic!("expected a fresh slot");
            };
            d.phase = Phase::Idle {
                cursor,
                frontier: LAST,
                live_only,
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
                executable: dir.path().join("absent"),
                args: vec![],
            }));
            ws.meta.set_state(1, true, None);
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

    async fn admit_plain(&self) -> tokio::sync::MutexGuard<'_, ReplWorkspace> {
        let slots = &self.mgr.workspaces;
        let key = SlotKey {
            sid: self.key.session_id.clone(),
            cwd: self.key.cwd.clone(),
            partition: self.owner.partition().clone(),
        };
        admit(slots, &key, &self.slot, &self.owner, None, &eval())
            .await
            .unwrap()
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
async fn idle_clean_exit_refuses_old_attachment_and_requires_exact_frontier() {
    let f = Idle::new(false).await;
    f.stale(&f.old, eval()).await;
    let new = f.inactive_id().await;
    assert_ne!(new, f.old);
    // The freshly rotated UUID is visible, but not an active attachment.
    for req in [eval(), history(), ReplRequest::Reset, ReplRequest::Close] {
        f.stale(&new, req).await;
    }
    let ws = f.admit_plain().await;
    assert!(
        matches!(ws.durable.as_ref().unwrap().phase, Phase::Cold(Some(frontier)) if frontier == LAST)
    );
    assert!(ws.executor.is_none() && ws.history.is_empty() && ws.retained_bytes == 0);
    assert_eq!(ws.generation, 1);
    drop(ws);
    f.mgr.shutdown().await;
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
    let slot = f
        .mgr
        .workspaces
        .lock()
        .await
        .values()
        .find(|s| s.meta.workspace_id == room.workspace_id)
        .unwrap()
        .workspace
        .clone();
    let held = slot.lock().await;
    let queued = run(ReplTarget::Room(&route), ReplRequest::Close);
    let attached = run(ReplTarget::Attached(&room.workspace_id), ReplRequest::Reset);
    tokio::pin!(queued, attached);
    // Both requests captured the old guard and are waiting for this slot.
    tokio::select! {
        biased;
        _ = &mut queued => panic!("close did not queue"),
        _ = &mut attached => panic!("reset did not queue"),
        _ = std::future::ready(()) => (),
    }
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
    let (replacement, ()) = f
        .mgr
        .run_target(
            f.key.clone(),
            history(),
            ReplTarget::Room(&fresh),
            |_, _| (),
        )
        .await
        .unwrap();
    assert_ne!(replacement.workspace_id, room.workspace_id);
    // Queued callers must be released by revocation, not by executing on
    // the replacement or waiting for the old workspace to unlock.
    let (closed, reset) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(queued, attached)
    })
    .await
    .unwrap();
    assert!(closed.is_err() && reset.is_err());
    drop(held);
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
            &mut key,
            None,
            &Default::default(),
            Some(&first.workspace_id),
            None,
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
