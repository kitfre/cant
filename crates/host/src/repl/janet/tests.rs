//! Admission only: the missing child stands in for an idle exit. No worker is launched.
use super::*;
use crate::{
    config::PersistenceConfig, jobs::driver::WorkerDriverRegistry, language::StubLang,
    runner_process::RunnerCommand, store::janet::Load,
};
use cant_protocol::runner::janet::Offer;
use std::os::unix::fs::PermissionsExt;

const LAST: Frontier = Frontier {
    attempt: 4,
    submission: 3,
    serial: 2,
};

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
        assert!(notice.is_none() && store.is_persistent());
        store.enable_janet().unwrap();
        let mut mgr = ReplManager::with_store(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(store),
        );
        // Exercise the internal lifecycle without opting a stub into real child startup.
        mgr.checkpoints = true;
        let key = WorkspaceKey {
            session_id: "demo-idle".into(),
            cwd: dir.path().to_str().unwrap().into(),
            language: mgr.language.identity().id.into(),
            disabled_namespaces: vec![],
            worker_driver: "demo".into(),
            env: Default::default(),
        };
        let history = ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        };
        let old = mgr.run(key.clone(), history).await.unwrap().workspace_id;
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

    async fn admit(&self, id: &str) -> tokio::sync::MutexGuard<'_, ReplWorkspace> {
        let slots = &self.mgr.workspaces;
        let key = (self.key.session_id.clone(), self.key.cwd.clone());
        admit(slots, &key, &self.slot, &self.owner, Some(id), &eval())
            .await
            .unwrap()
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
    let stale = f
        .mgr
        .run_target(f.key.clone(), eval(), Some(&f.old), |_, _| {
            panic!("stale admission")
        })
        .await;
    assert!(matches!(stale, Err(reason) if reason == STALE));
    let new = f.inactive_id().await;
    assert_ne!(new, f.old);
    let ws = f.admit(&new).await;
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
    let ws = f.admit(&f.old).await;
    assert!(ws.durable.as_ref().unwrap().lost());
    assert!(ws.executor.is_none());
    drop(ws);
    assert_eq!(f.inactive_id().await, f.old);
    for target in [Some(f.old.as_str()), None] {
        let (reply, ()) = f
            .mgr
            .run_target(f.key.clone(), eval(), target, |_, _| ())
            .await
            .unwrap();
        assert_eq!(reply.workspace_id, f.old);
        assert_eq!(reply.status, "lost");
        assert!(reply.is_error && reply.submission_id.is_none() && reply.text.contains(LOST));
    }
    f.mgr.shutdown().await;
}
