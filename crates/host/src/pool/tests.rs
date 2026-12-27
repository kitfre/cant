use super::*;
#[path = "real_tests.rs"]
mod real_tests;
use crate::config::{CantConfig, PersistenceConfig};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Default)]
struct Fake {
    tree: Mutex<BTreeMap<SlotId, Observed>>,
    refs: Mutex<BTreeMap<String, Revision>>,
    reclaim_override: Mutex<Option<Observed>>,
    pause: AtomicBool,
    install: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    entered: Notify,
    resume: Notify,
    mutations: AtomicUsize,
}

impl Fake {
    fn current(&self, slot: &SlotRecord) -> Result<Observed> {
        self.tree
            .lock()
            .unwrap()
            .get(&slot.id)
            .cloned()
            .ok_or(PoolError::NotFound)
    }
}

fn observation(head: &str, ahead: u32) -> Observed {
    Observed {
        target: Revision("base".into()),
        head: Revision(head.into()),
        head_subject: None,
        head_label: None,
        ahead,
        dirty: None,
        fingerprint: head.into(),
        verified_op: None,
        cursor: "start".into(),
    }
}

#[async_trait::async_trait]
impl PoolBackend for Fake {
    async fn identify(&self, source: &Path) -> Result<(RepoId, Vcs)> {
        Ok((
            RepoId(source.file_name().unwrap().to_str().unwrap().into()),
            Vcs::Git,
        ))
    }
    fn verify_registration(&self, _: &Repository, slot: &SlotRecord) -> Result<()> {
        self.tree
            .lock()
            .unwrap()
            .contains_key(&slot.id)
            .then_some(())
            .ok_or(PoolError::Unsafe)
    }
    async fn inspect(&self, _: &Repository, slot: &SlotRecord) -> Result<Observed> {
        let obs = self.current(slot)?;
        if obs.dirty == Some(DirtyReason::Unsafe) {
            return Err(PoolError::Unsafe);
        }
        Ok(obs)
    }
    async fn review_discard(&self, repo: &Repository, slot: &SlotRecord) -> Result<DiscardReview> {
        let base = self.preflight(repo, None).await?;
        let fingerprint = self.current(slot)?.fingerprint;
        Ok(DiscardReview { base, fingerprint })
    }
    async fn preflight(&self, _: &Repository, requested: Option<&str>) -> Result<Base> {
        match requested {
            Some("unsupported") => Err(PoolError::Unsupported),
            Some("missing") => Err(PoolError::NotFound),
            _ => Ok(Base {
                name: requested.unwrap_or("trunk").into(),
                rev: Revision("base".into()),
            }),
        }
    }
    async fn provision(&self, _: &Repository, j: &mut Journal, base: &Base) -> Result<Provisioned> {
        assert!(matches!(
            j.slot().pending.as_ref().unwrap().kind,
            Operation::Acquire | Operation::Reset | Operation::Discard
        ));
        assert_eq!(j.slot().pending.as_ref().unwrap().phase, Phase::Prepared);
        fs::create_dir_all(&j.slot().path).unwrap();
        let identity = SlotIdentity::capture(&j.slot().path)?;
        let stalled = self.install.lock().unwrap().take();
        if let Some(rx) = stalled {
            let path = j.slot().path.join("install-finished");
            self.entered.notify_one();
            overlay::blocking(move || {
                rx.recv_timeout(Duration::from_secs(5))
                    .map_err(|_| PoolError::Unsafe)?;
                fs::write(path, "done").map_err(|_| PoolError::Unsafe)
            })
            .await?;
        }
        if self.pause.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        let mut observed = observation(&base.rev.0, 0);
        observed.target = base.rev.clone();
        self.tree
            .lock()
            .unwrap()
            .insert(j.slot().id.clone(), observed.clone());
        Ok(Provisioned {
            path: j.slot().path.clone(),
            head_mode: CheckoutHead::Detached,
            identity,
            observed,
            overlay_manifest: BTreeMap::new(),
            env: BTreeMap::new(),
            sccache: SccacheStatus::Off,
        })
    }
    async fn resolve_ref(&self, _: &Repository, name: &str) -> Result<Option<Revision>> {
        Ok(self.refs.lock().unwrap().get(name).cloned())
    }
    async fn reclaim_clean_merged(
        &self,
        _: &Repository,
        _: &SlotRecord,
        observed: Observed,
    ) -> Result<Observed> {
        if let Some(overridden) = self.reclaim_override.lock().unwrap().take() {
            return Ok(overridden);
        }
        Ok(observed)
    }
    async fn land(&self, _: &Repository, j: &mut Journal) -> Result<Observed> {
        let mut obs = observation("merged", 0);
        obs.target = obs.head.clone();
        for phase in [Phase::Prepared, Phase::Publishing, Phase::Published] {
            j.checkpoint(phase, Revision("base".into()), Some(obs.head.clone()))
                .await?;
        }
        self.mutations.fetch_add(1, Ordering::SeqCst);
        self.tree
            .lock()
            .unwrap()
            .insert(j.slot().id.clone(), obs.clone());
        Ok(obs)
    }
    async fn discard(&self, _: &Repository, j: &mut Journal) -> Result<Observed> {
        self.mutations.fetch_add(1, Ordering::SeqCst);
        let obs = observation("base", 0);
        self.tree
            .lock()
            .unwrap()
            .insert(j.slot().id.clone(), obs.clone());
        Ok(obs)
    }
}

struct Fixture {
    config: CantConfig,
    backend: Arc<Fake>,
    store: Arc<StateStore>,
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("demo");
        fs::create_dir(&source).unwrap();
        let mut config = CantConfig {
            pool_dir: Some(dir.path().join("pool")),
            persistence: PersistenceConfig {
                data_dir: Some(dir.path().join("state")),
                ..Default::default()
            },
            ..Default::default()
        };
        config.pool.repos.insert(source, RepoPoolConfig::default());
        assert_eq!(
            config.persistence.resolved_data_dir(),
            config.persistence.data_dir
        );
        let store = Arc::new(StateStore::open(&config.persistence).unwrap().0);
        Self {
            config,
            backend: Arc::new(Fake::default()),
            store,
            dir,
        }
    }
    async fn start(&self, limit: u32) -> WorkspacePoolManager {
        let mut config = self.config.clone();
        config.pool.slots = limit;
        let settings = config.pool_settings().unwrap();
        assert_eq!(settings.root, self.dir.path().join("pool"));
        WorkspacePoolManager::start(self.store.clone(), settings, self.backend.clone())
            .await
            .unwrap()
    }
    fn record(&self) -> SlotRecord {
        let conn = rusqlite::Connection::open(self.dir.path().join("state/local.db")).unwrap();
        let json: String = conn
            .query_row(
                "SELECT record_json FROM pool_slots WHERE slot_no=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        serde_json::from_str(&json).unwrap()
    }
}

fn acquire() -> Acquire {
    Acquire {
        repo: RepoId("demo".into()),
        claimant: Claimant::External {
            client: "worker".into(),
            run_id: "run".into(),
            ttl_ms: 60_000,
        },
        task: "test".into(),
        base_ref: None,
    }
}
fn fence(g: &LeaseGrant, version: SlotVersion) -> Fence {
    Fence {
        slot: g.slot_id.clone(),
        lease: g.lease_id.clone(),
        version,
    }
}
async fn release(pool: &WorkspacePoolManager, grant: &LeaseGrant) -> Result<SlotSummary> {
    pool.release(
        grant.slot_id.clone(),
        grant.lease_id.clone(),
        WriterStatus::Quiescent,
    )
    .await
}

#[test]
fn head_subject_is_bounded_single_line_unicode() {
    assert_eq!(vcs::head_subject(" \n\t\0\u{1b}"), None);
    assert_eq!(
        vcs::head_subject("\tfirst\r\n  line\u{2028}with\0controls \u{7f}").as_deref(),
        Some("first line with controls")
    );
    assert_eq!(vcs::head_subject(&"🦀".repeat(125)), Some("🦀".repeat(120)));
}

#[tokio::test]
async fn legacy_observation_gains_display_fields_without_invalidating_review() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let grant = pool.acquire(acquire()).await.unwrap();
    let mut obs = observation("1234567890", 1);
    let set_head = |obs| {
        f.backend
            .tree
            .lock()
            .unwrap()
            .insert(grant.slot_id.clone(), obs)
    };
    set_head(obs.clone());
    let old = release(&pool, &grant).await.unwrap();
    pool.shutdown().await.unwrap();

    // Both the persisted observation and wire summary omit unknown fields.
    let json = serde_json::to_value(&old).unwrap();
    assert!(json.get("headSubject").is_none() && json.get("headLabel").is_none());
    assert_eq!(serde_json::from_value::<SlotSummary>(json).unwrap(), old);
    let stored = f.record().observed.unwrap();
    assert_eq!(stored.head_subject, None);
    assert_eq!(stored.head_label, None);

    obs.head_subject = Some("Review changes".into());
    obs.head_label = Some("12345678".into());
    set_head(obs);
    let pool = f.start(1).await;
    let snapshot = pool.snapshot();
    let slot = &snapshot.repos[0].slots[0];
    assert_eq!(slot.version, old.version);
    assert_eq!(slot.state, old.state);
    let json = serde_json::to_value(slot).unwrap();
    assert_eq!(json["headSubject"], "Review changes");
    assert_eq!(json["headLabel"], "12345678");
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn root_lock_is_private_exclusive_and_tied_to_the_database() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    let other = Arc::new(
        StateStore::open(&PersistenceConfig {
            data_dir: Some(f.dir.path().join("other")),
            ..Default::default()
        })
        .unwrap()
        .0,
    );
    let start = |store| {
        WorkspacePoolManager::start(store, f.config.pool_settings().unwrap(), f.backend.clone())
    };
    assert!(matches!(
        start(Arc::new(StateStore::in_memory())).await,
        Err(PoolError::PersistenceUnavailable)
    ));
    assert!(matches!(start(other.clone()).await, Err(PoolError::Busy)));
    let root = f.dir.path().join("pool");
    assert_eq!(root.metadata().unwrap().permissions().mode() & 0o777, 0o700);
    pool.shutdown().await.unwrap();
    assert!(matches!(
        start(other).await,
        Err(PoolError::RecoveryRequired)
    ));
    fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(
        start(f.store.clone()).await,
        Err(PoolError::Unsafe)
    ));
}

async fn assert_default_exclusivity(f: &Fixture, pool: &WorkspacePoolManager) {
    let hub = crate::comms::CommsHub::with_store(f.store.clone());
    let repo = &pool.snapshot().repos[0];
    assert_eq!(repo.limit, 5);
    let mut rooms = BTreeMap::new();
    let mut request = |n| {
        let session_id = format!("writer-{n}");
        let channel = hub
            .open_private_room(&session_id, "guide", &repo.repo, None, Default::default())
            .unwrap();
        rooms.insert(session_id.clone(), channel.id.clone());
        pool.acquire(Acquire {
            repo: repo.id.clone(),
            claimant: Claimant::Session {
                session_id,
                handle: None,
                channel_id: Some(channel.id),
                bind_cwd: true,
            },
            ..acquire()
        })
    };
    let (a, b, c, d, e) = tokio::join!(request(1), request(2), request(3), request(4), request(5));
    let grants = [a, b, c, d, e].map(Result::unwrap);
    assert_eq!(request(6).await, Err(PoolError::Exhausted));
    let snapshot = pool.snapshot();
    let mut channels = std::collections::BTreeSet::new();
    for (i, g) in grants.iter().enumerate() {
        let slot = snapshot.repos[0]
            .slots
            .iter()
            .find(|s| s.id == g.slot_id)
            .unwrap();
        assert!(matches!(slot.state, SlotState::Leased { .. }));
        let Some(LeaseOwner::Session {
            session_id,
            channel_id: Some(room),
            ..
        }) = slot.state.owner()
        else {
            panic!("missing owner")
        };
        assert_eq!(session_id, &format!("writer-{}", i + 1));
        assert_eq!(room, &rooms[session_id]);
        assert!(channels.insert(room));
        for other in &grants[..i] {
            assert_ne!(g.slot_id, other.slot_id);
            assert_ne!(g.path, other.path);
            assert_ne!(g.lease_id, other.lease_id);
        }
    }
    assert_eq!(
        pool.release(
            grants[0].slot_id.clone(),
            grants[1].lease_id.clone(),
            WriterStatus::Quiescent
        )
        .await,
        Err(PoolError::StaleLease)
    );
}

#[tokio::test]
async fn default_pool_is_exclusive_across_channels() {
    let f = Fixture::new();
    let pool = f.start(f.config.pool.slots).await;
    assert_default_exclusivity(&f, &pool).await;
}

#[tokio::test]
async fn concurrent_acquire_draining_and_lease_fences() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    assert!(pool.snapshot().repos[0].slots.is_empty());
    let (a, b, c) = tokio::join!(
        pool.acquire(acquire()),
        pool.acquire(acquire()),
        pool.acquire(acquire())
    );
    let mut grants = vec![];
    for result in [a, b, c] {
        match result {
            Ok(g) => grants.push(g),
            Err(e) => assert_eq!(e, PoolError::Exhausted),
        }
    }
    assert_eq!(grants.len(), 2);
    grants.sort_by_key(|g| g.path.clone());
    let [a, b] = &grants[..] else { unreachable!() };
    assert_ne!(a.slot_id, b.slot_id);
    let snapshot = serde_json::to_string(&*pool.snapshot()).unwrap();
    assert!(
        !snapshot.contains(&a.lease_id.0)
            && !snapshot.contains("lease_id")
            && !snapshot.contains("lease_hash")
    );
    assert!(!serde_json::to_string(&f.record())
        .unwrap()
        .contains(&a.lease_id.0));
    pool.shutdown().await.unwrap();
    let pool = f.start(1).await;
    assert_eq!(pool.snapshot().repos[0].slots.len(), 2);
    let old = release(&pool, a).await.unwrap();
    assert_eq!(
        pool.acquire(acquire()).await.unwrap_err(),
        PoolError::Exhausted
    );
    release(&pool, b).await.unwrap();
    assert_eq!(f.record().anchor.unwrap().base_ref, "trunk");
    let new = pool.acquire(acquire()).await.unwrap();
    assert_eq!(new.slot_id, a.slot_id);
    assert_ne!(new.lease_id, a.lease_id);
    assert_eq!(release(&pool, a).await.unwrap_err(), PoolError::StaleLease);
    assert_eq!(
        pool.discard(fence(a, old.version), true).await.unwrap_err(),
        PoolError::StaleLease
    );
    assert_eq!(
        pool.renew(a.slot_id.clone(), a.lease_id.clone(), 20)
            .await
            .unwrap_err(),
        PoolError::StaleLease
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn renew_and_expire_while_another_slot_is_in_flight() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    let mut req = acquire();
    if let Claimant::External { ttl_ms, .. } = &mut req.claimant {
        *ttl_ms = 500;
    }
    let grant = pool.acquire(req).await.unwrap();
    f.backend.pause.store(true, Ordering::SeqCst);
    let p = pool.clone();
    let second = tokio::spawn(async move { p.acquire(acquire()).await });
    f.backend.entered.notified().await;
    assert!(pool.snapshot().repos[0].slots[1].busy);
    let mut watch = pool.subscribe();
    tokio::time::timeout(Duration::from_secs(3), async {
        let extended = pool
            .renew(grant.slot_id.clone(), grant.lease_id.clone(), 700)
            .await
            .unwrap();
        let shorter = pool
            .renew(grant.slot_id.clone(), grant.lease_id.clone(), 30)
            .await
            .unwrap();
        assert_eq!(extended.state, shorter.state);
        watch
            .wait_for(|s| {
                matches!(
                    s.repos[0].slots[0].state,
                    SlotState::Dirty {
                        reason: DirtyReason::WriterUnverified,
                        ..
                    }
                )
            })
            .await
            .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        pool.renew(grant.slot_id.clone(), grant.lease_id.clone(), 500)
            .await
            .unwrap_err(),
        PoolError::StaleLease
    );
    f.backend.resume.notify_one();
    second.await.unwrap().unwrap();
    assert_eq!(
        pool.refresh(grant.slot_id).await.unwrap_err(),
        PoolError::RecoveryRequired
    );
    pool.shutdown().await.unwrap();
    let pool = f.start(2).await;
    assert_eq!(
        pool.acquire(acquire()).await.unwrap_err(),
        PoolError::Exhausted
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn detaching_a_mount_and_reserving_an_idle_slot_are_serialized() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let hub = crate::comms::CommsHub::with_store(f.store.clone());
    let source = pool.snapshot().repos[0].repo.clone();
    let room = hub
        .open_private_room("owner", "guide", &source, Some("notes"), Default::default())
        .unwrap()
        .id;
    let request = || Acquire {
        claimant: Claimant::Session {
            session_id: "writer".into(),
            handle: None,
            channel_id: Some(room.clone()),
            bind_cwd: false,
        },
        ..acquire()
    };
    let detach = || hub.set_workspaces(None, &room, vec![], None);

    // Reuse a slot: its durable state is idle until the new checkout succeeds.
    let grant = pool.acquire(acquire()).await.unwrap();
    release(&pool, &grant).await.unwrap();
    f.backend.pause.store(true, Ordering::SeqCst);
    let p = pool.clone();
    let req = request();
    let task = tokio::spawn(async move { p.acquire(req).await });
    tokio::time::timeout(Duration::from_secs(5), f.backend.entered.notified())
        .await
        .unwrap();
    assert!(matches!(f.record().state, SlotState::Idle));
    assert!(detach().unwrap_err().contains("pooled slots"));
    f.backend.resume.notify_one();
    let grant = task.await.unwrap().unwrap();
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(grant.slot_id.clone(), observation("work", 1));
    let released = release(&pool, &grant).await.unwrap();
    assert!(matches!(released.state, SlotState::ReadyToLand { .. }));
    assert!(detach().unwrap_err().contains("pooled slots"));
    pool.discard(fence(&grant, released.version), true)
        .await
        .unwrap();
    let stale = request();
    assert_eq!(detach().unwrap().workspaces_rev, 1);
    assert_eq!(pool.acquire(stale).await.unwrap_err(), PoolError::Changed);
    assert!(matches!(f.record().state, SlotState::Idle));
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn cas_and_session_binding_survive_restart_without_surviving_writer_proof() {
    let mut f = Fixture::new();
    let pool = f.start(1).await;
    let mut request = acquire();
    request.claimant = Claimant::Session {
        session_id: "session".into(),
        handle: None,
        channel_id: None,
        bind_cwd: true,
    };
    let grant = pool.acquire(request).await.unwrap();
    let mut first = f.record();
    let generation = first.version;
    let mut stale = first.clone();
    pool.shutdown().await.unwrap();
    f.store.pool_cas(&mut first, None).await.unwrap();
    assert_eq!(
        f.store.pool_cas(&mut stale, Some("stale".into())).await,
        Err(PoolError::Changed)
    );
    assert_eq!(
        f.store.pool_cas(&mut first, Some("session".into())).await,
        Err(PoolError::StaleLease)
    );
    assert_eq!(f.record().version, first.version);
    f.store.shutdown();
    f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
    assert_eq!(
        f.store.pool_binding("session".into()).await.unwrap(),
        Some((grant.slot_id.clone(), generation))
    );
    assert_eq!(f.store.pool_binding("stale".into()).await.unwrap(), None);
    let pool = f.start(1).await;
    assert!(matches!(
        pool.snapshot().repos[0].slots[0].state,
        SlotState::Dirty {
            reason: DirtyReason::WriterUnverified,
            ..
        }
    ));
    assert_eq!(
        release(&pool, &grant).await.unwrap_err(),
        PoolError::StaleLease
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn mutation_requires_current_token_version_head_and_fingerprint() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let g = pool.acquire(acquire()).await.unwrap();
    let head = observation("pending", 2);
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id.clone(), head.clone());
    let ready = release(&pool, &g).await.unwrap();
    assert!(matches!(
        ready.state,
        SlotState::ReadyToLand {
            commit_count: 2,
            ..
        }
    ));
    assert_eq!(
        pool.land(fence(&g, SlotVersion(0)), head.head.clone())
            .await
            .unwrap_err(),
        PoolError::Changed
    );
    assert_eq!(
        pool.land(fence(&g, ready.version), Revision("other".into()))
            .await
            .unwrap_err(),
        PoolError::Changed
    );
    let mut stale = fence(&g, ready.version);
    stale.lease = LeaseId("invalid".into());
    assert_eq!(
        pool.land(stale, head.head.clone()).await.unwrap_err(),
        PoolError::StaleLease
    );
    f.backend
        .tree
        .lock()
        .unwrap()
        .get_mut(&g.slot_id)
        .unwrap()
        .fingerprint = "target advanced".into();
    assert_eq!(
        pool.discard(fence(&g, ready.version), true)
            .await
            .unwrap_err(),
        PoolError::Changed
    );
    assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 0);
    let version = pool.snapshot().repos[0].slots[0].version;
    assert!(version > ready.version);
    assert_eq!(
        pool.land(fence(&g, version), head.head)
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    let g = pool.acquire(acquire()).await.unwrap();
    f.backend
        .tree
        .lock()
        .unwrap()
        .get_mut(&g.slot_id)
        .unwrap()
        .dirty = Some(DirtyReason::Edits);
    let dirty = release(&pool, &g).await.unwrap();
    assert_eq!(
        pool.discard(fence(&g, dirty.version), false)
            .await
            .unwrap_err(),
        PoolError::InvalidRequest
    );
    assert_eq!(
        pool.discard(fence(&g, dirty.version), true)
            .await
            .unwrap()
            .state,
        SlotState::Idle
    );
    assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 2);
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn unsafe_discard_requires_exact_bound_owner_and_review() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let g = pool
        .acquire(Acquire {
            claimant: Claimant::Session {
                session_id: "writer".into(),
                handle: None,
                channel_id: None,
                bind_cwd: true,
            },
            ..acquire()
        })
        .await
        .unwrap();
    let mut tree = observation("moved", 1);
    tree.dirty = Some(DirtyReason::Unsafe);
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id.clone(), tree);
    assert_eq!(release(&pool, &g).await, Err(PoolError::Changed));
    let dirty = &pool.snapshot().repos[0].slots[0];
    assert_eq!(dirty.head_rev, None);
    let discard =
        |sid: &str| pool.cleanup_bound(g.slot_id.clone(), sid.into(), dirty.version, None);
    assert_eq!(discard("other").await, Err(PoolError::StaleLease));
    assert_eq!(discard("writer").await.unwrap().state, SlotState::Idle);
    assert_eq!(pool.acquire(acquire()).await.unwrap().slot_id, g.slot_id);
}

#[tokio::test]
async fn reset_only_accepts_confirmed_exact_dirty_version() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let g = pool.acquire(acquire()).await.unwrap();
    let reset = |version, confirmed| pool.reset(g.slot_id.clone(), version, confirmed);
    let leased = pool.snapshot().repos[0].slots[0].clone();
    assert_eq!(reset(leased.version, true).await, Err(PoolError::Changed));
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id.clone(), observation("work", 1));
    let ready = release(&pool, &g).await.unwrap();
    assert!(matches!(ready.state, SlotState::ReadyToLand { .. }));
    assert_eq!(
        reset(ready.version, false).await,
        Err(PoolError::InvalidRequest)
    );
    let idle_from_ready = reset(ready.version, true).await.unwrap();
    assert_eq!(idle_from_ready.state, SlotState::Idle);
    assert_eq!(
        reset(idle_from_ready.version, true).await,
        Err(PoolError::Changed)
    );
    assert!(f.record().lease_hash.is_none());

    let g2 = pool.acquire(acquire()).await.unwrap();
    let mut dirty_obs = observation("work2", 1);
    dirty_obs.dirty = Some(DirtyReason::Edits);
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g2.slot_id.clone(), dirty_obs);
    let dirty = release(&pool, &g2).await.unwrap();
    assert_eq!(
        pool.reset(g2.slot_id.clone(), dirty.version, false).await,
        Err(PoolError::InvalidRequest)
    );
    assert_eq!(
        pool.reset(g2.slot_id.clone(), ready.version, true).await,
        Err(PoolError::Changed)
    );
    assert_eq!(pool.snapshot().repos[0].slots[0], dirty);
    let idle = pool
        .reset(g2.slot_id.clone(), dirty.version, true)
        .await
        .unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert_eq!(
        pool.reset(g2.slot_id.clone(), idle.version, true).await,
        Err(PoolError::Changed)
    );
    assert!(f.record().lease_hash.is_none());
}

#[test]
fn reset_prepared_at_crash_stays_quarantined_on_reboot() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let f = Fixture::new();
    // Drop the executor with the backend suspended after the real reserve CAS.
    let prepared = runtime().block_on(async {
        let pool = f.start(1).await;
        let g = pool.acquire(acquire()).await.unwrap();
        let dirty = pool.release(g.slot_id.clone(), g.lease_id, WriterStatus::Unverified).await.unwrap();
        f.backend.pause.store(true, Ordering::SeqCst);
        tokio::select! {
            result = pool.reset(g.slot_id, dirty.version, true) => panic!("unexpected reset result: {result:?}"),
            _ = f.backend.entered.notified() => (),
        }
        assert!(pool.snapshot().repos[0].slots[0].busy);
        let intent = f.record().pending.unwrap();
        assert_eq!((intent.kind, intent.phase), (Operation::Reset, Phase::Prepared));
        intent.op_id
    });
    runtime().block_on(async {
        let pool = f.start(1).await;
        let slot = &pool.snapshot().repos[0].slots[0];
        assert!(!slot.busy);
        assert!(matches!(
            slot.state,
            SlotState::Dirty {
                reason: DirtyReason::Incomplete,
                ..
            }
        ));
        assert_eq!(f.record().pending.unwrap().op_id, prepared);
        assert_eq!(
            pool.acquire(acquire()).await.unwrap_err(),
            PoolError::Exhausted
        );
        pool.shutdown().await.unwrap();
    });
}

#[tokio::test]
async fn reset_supersedes_stale_intent_only_after_identity_check() {
    let (f, g) = interrupted_land().await;
    f.backend
        .tree
        .lock()
        .unwrap()
        .get_mut(&g.slot_id)
        .unwrap()
        .target = Revision("moved".into());
    let pool = f.start(1).await;
    let dirty = f.record();
    assert!(dirty.pending.is_some());
    let saved = f.dir.path().join("saved");
    fs::rename(&g.path, &saved).unwrap();
    fs::create_dir(&g.path).unwrap();
    assert_eq!(
        pool.reset(g.slot_id.clone(), dirty.version, true).await,
        Err(PoolError::Unsafe)
    );
    assert_eq!(f.record().pending.unwrap().kind, Operation::Land);
    fs::rename(saved, &g.path).unwrap();
    let idle = pool.reset(g.slot_id, dirty.version, true).await.unwrap();
    assert_eq!(idle.state, SlotState::Idle);
    assert!(f.record().pending.is_none());
    assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 0);
}

async fn interrupted_land() -> (Fixture, LeaseGrant) {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let g = pool.acquire(acquire()).await.unwrap();
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id.clone(), observation("pending", 1));
    release(&pool, &g).await.unwrap();
    pool.shutdown().await.unwrap();
    let mut record = f.record();
    record.pending = Some(Intent {
        acquiring_channel: None,
        op_id: "interrupted".into(),
        kind: Operation::Land,
        expected_version: record.version,
        old_head: Some(Revision("pending".into())),
        target: Some(Revision("base".into())),
        candidate: Some(Revision("candidate".into())),
        target_ref: None,
        staged_op: None,
        phase: Phase::Publishing,
    });
    f.store.pool_cas(&mut record, None).await.unwrap();
    (f, g)
}

#[tokio::test]
async fn interrupted_land_accepts_only_verified_original_or_completed_publication() {
    for published in [false, true] {
        let (f, g) = interrupted_land().await;
        if published {
            let mut obs = observation("candidate", 0);
            obs.target = obs.head.clone();
            f.backend.tree.lock().unwrap().insert(g.slot_id, obs);
        }
        let pool = f.start(1).await;
        let record = f.record();
        assert!(record.pending.is_none());
        if published {
            assert_eq!(record.state, SlotState::Idle);
            assert_eq!(
                record.anchor.unwrap().expected_head,
                Revision("candidate".into())
            );
        } else {
            assert!(matches!(record.state, SlotState::ReadyToLand { .. }));
        }
        assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 0);
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn separate_branch_interrupted_publishing_requires_verified_target_ref() {
    for case in ["unpublished_reset_tree", "unpublished_intact", "published"] {
        let (f, g) = interrupted_land().await;
        let mut record = f.record();
        record.pending.as_mut().unwrap().target_ref = Some("feat/demo".into());
        f.store.pool_cas(&mut record, None).await.unwrap();

        match case {
            "unpublished_reset_tree" => {
                // Slot tree looks clean at `base`, but `feat/demo` was NEVER published!
                // Must NOT falsely reconcile to Idle; must quarantine as Incomplete.
                let mut obs = observation("base", 0);
                obs.target = Revision("base".into());
                f.backend.tree.lock().unwrap().insert(g.slot_id, obs);
            }
            "unpublished_intact" => {
                // Slot tree is still intact at `pending` and `feat/demo` is absent.
                // Safe rollback to ReadyToLand with pending cleared.
            }
            "published" => {
                // Both `feat/demo == candidate` AND slot tree is clean at `base`.
                f.backend
                    .refs
                    .lock()
                    .unwrap()
                    .insert("feat/demo".into(), Revision("candidate".into()));
                let mut obs = observation("base", 0);
                obs.target = Revision("base".into());
                f.backend.tree.lock().unwrap().insert(g.slot_id, obs);
            }
            _ => unreachable!(),
        }

        let pool = f.start(1).await;
        let rec = f.record();
        match case {
            "unpublished_reset_tree" => {
                assert!(matches!(
                    rec.state,
                    SlotState::Dirty {
                        reason: DirtyReason::Incomplete,
                        ..
                    }
                ));
                assert!(rec.pending.is_some());
            }
            "unpublished_intact" => {
                assert!(matches!(rec.state, SlotState::ReadyToLand { .. }));
                assert!(rec.pending.is_none());
            }
            "published" => {
                assert_eq!(rec.state, SlotState::Idle);
                assert!(rec.pending.is_none());
            }
            _ => unreachable!(),
        }
        pool.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn reclaim_clean_merged_non_clean_return_quarantines_instead_of_idle() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let g = pool.acquire(acquire()).await.unwrap();
    // Simulate a released slot whose commits are merged (ahead == 0, head != target),
    // but whose reclaim backend returns a non-clean observation.
    let mut merged = observation("merged_head", 0);
    merged.target = Revision("new_base".into());
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id.clone(), merged);
    let mut dirty_reclaim = observation("new_base", 0);
    dirty_reclaim.dirty = Some(DirtyReason::Edits);
    *f.backend.reclaim_override.lock().unwrap() = Some(dirty_reclaim);

    let err = release(&pool, &g).await.unwrap_err();
    assert_eq!(err, PoolError::RecoveryRequired);
    let rec = f.record();
    assert!(matches!(
        rec.state,
        SlotState::Dirty {
            reason: DirtyReason::Incomplete,
            ..
        }
    ));
    assert!(rec.pending.is_some());
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupted_publication_is_not_replayed_or_forgotten_on_second_restart() {
    let (f, g) = interrupted_land().await;
    f.backend
        .tree
        .lock()
        .unwrap()
        .get_mut(&g.slot_id)
        .unwrap()
        .target = Revision("unexpected".into());
    let mut version = None;
    for _ in 0..2 {
        let pool = f.start(1).await;
        let persisted = f.record();
        assert!(matches!(
            persisted.state,
            SlotState::Dirty {
                reason: DirtyReason::Incomplete,
                ..
            }
        ));
        assert_eq!(
            persisted.pending.unwrap().candidate,
            Some(Revision("candidate".into()))
        );
        assert_eq!(*version.get_or_insert(persisted.version), persisted.version);
        assert_eq!(
            pool.acquire(acquire()).await.unwrap_err(),
            PoolError::Exhausted
        );
        assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 0);
        pool.shutdown().await.unwrap();
    }
}

fn session(sid: &str) -> Acquire {
    Acquire {
        claimant: Claimant::Session {
            session_id: sid.into(),
            handle: None,
            channel_id: None,
            bind_cwd: true,
        },
        ..acquire()
    }
}

fn assert_writer_veto(f: &Fixture) {
    assert!(matches!(
        f.record().state,
        SlotState::Dirty {
            reason: DirtyReason::WriterUnverified,
            ..
        }
    ));
}

#[tokio::test]
async fn unexpired_lease_requires_same_slot_at_restart_and_renewal() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    let a = pool.acquire(acquire()).await.unwrap();
    let b = pool.acquire(acquire()).await.unwrap();
    pool.shutdown().await.unwrap();
    fs::remove_dir(&a.path).unwrap();
    let pool = f.start(2).await;
    assert_writer_veto(&f);
    assert_eq!(
        pool.refresh(a.slot_id).await.unwrap_err(),
        PoolError::RecoveryRequired
    );
    fs::rename(&b.path, b.path.with_file_name("retired")).unwrap();
    fs::create_dir(&b.path).unwrap();
    assert_eq!(
        pool.renew(b.slot_id, b.lease_id, 100).await.unwrap_err(),
        PoolError::RecoveryRequired
    );
    assert!(pool.snapshot().repos[0].slots.iter().all(|s| matches!(
        s.state,
        SlotState::Dirty {
            reason: DirtyReason::WriterUnverified,
            ..
        }
    )));
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn live_root_replacement_fences_old_manager_and_in_flight_provision() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    let grant = pool.acquire(acquire()).await.unwrap();
    f.backend.pause.store(true, Ordering::SeqCst);
    let p = pool.clone();
    let pending = tokio::spawn(async move { p.acquire(session("pending")).await });
    f.backend.entered.notified().await;
    fs::rename(f.dir.path().join("pool"), f.dir.path().join("removed")).unwrap();
    let other = Arc::new(
        StateStore::open(&PersistenceConfig {
            data_dir: Some(f.dir.path().join("other")),
            ..Default::default()
        })
        .unwrap()
        .0,
    );
    let second = WorkspacePoolManager::start(
        other,
        f.config.pool_settings().unwrap(),
        Arc::new(Fake::default()),
    )
    .await
    .unwrap();
    let fresh = second.acquire(acquire()).await.unwrap();
    assert_eq!(fresh.path, grant.path);
    assert_eq!(
        pool.renew(grant.slot_id, grant.lease_id, 9000)
            .await
            .unwrap_err(),
        PoolError::RecoveryRequired
    );
    assert_writer_veto(&f);
    f.backend.resume.notify_one();
    assert_eq!(
        pending.await.unwrap().unwrap_err(),
        PoolError::RecoveryRequired
    );
    assert!(matches!(
        pool.snapshot().repos[0].slots[1].state,
        SlotState::Dirty {
            reason: DirtyReason::WriterUnverified,
            ..
        }
    ));
    assert!(f
        .store
        .pool_binding("pending".into())
        .await
        .unwrap()
        .is_none());
    release(&second, &fresh).await.unwrap();
    pool.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_session_grants_leave_no_lease_or_binding() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    f.backend.pause.store(true, Ordering::SeqCst);
    let p = pool.clone();
    let pending = tokio::spawn(async move { p.acquire(session("during")).await });
    f.backend.entered.notified().await;
    // Enqueue a second acquire and drop it before the actor starts it.
    let mut queued = Box::pin(pool.acquire(session("queued")));
    tokio::select! { biased; _ = &mut queued => panic!("busy lane"), _ = std::future::ready(()) => {} }
    drop(queued);
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    f.backend.resume.notify_one();
    // Let the next grant commit and send, but never poll the waiting receiver.
    let mut uncollected = Box::pin(pool.acquire(session("after")));
    tokio::select! { biased; _ = &mut uncollected => panic!("not committed yet"), _ = std::future::ready(()) => {} }
    let mut watch = pool.subscribe();
    tokio::time::timeout(Duration::from_secs(2),watch.wait_for(|snap| matches!(&snap.repos[0].slots[0].state,SlotState::Leased {owner: LeaseOwner::Session { session_id,.. }, ..} if session_id == "after"))).await.unwrap().unwrap();
    drop(uncollected);
    let g = pool.acquire(session("success")).await.unwrap();
    for sid in ["during", "queued", "after"] {
        assert!(f.store.pool_binding(sid.into()).await.unwrap().is_none());
    }
    release(&pool, &g).await.unwrap();
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn invalid_admission_and_preflight_do_not_reserve_slots() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    let mut bad = acquire();
    if let Claimant::External { client, .. } = &mut bad.claimant {
        *client = "x".repeat(600 * 1024);
    }
    assert_eq!(
        pool.acquire(bad).await.unwrap_err(),
        PoolError::InvalidRequest
    );
    let mut bad = session("demo");
    if let Claimant::Session { handle, .. } = &mut bad.claimant {
        *handle = Some("x".repeat(257));
    }
    assert_eq!(
        pool.acquire(bad).await.unwrap_err(),
        PoolError::InvalidRequest
    );
    for (name, error) in [
        ("missing", PoolError::NotFound),
        ("unsupported", PoolError::Unsupported),
    ] {
        let request = Acquire {
            base_ref: Some(name.into()),
            ..acquire()
        };
        assert_eq!(pool.acquire(request).await.unwrap_err(), error);
    }
    assert!(pool.snapshot().repos[0].slots.is_empty());
    let grant = pool.acquire(acquire()).await.unwrap();
    assert!(grant.path.ends_with("slot-1"));
    release(&pool, &grant).await.unwrap();
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn duplicate_binding_race_does_not_stop_losing_actor() {
    let mut f = Fixture::new();
    let source = f.dir.path().join("other");
    fs::create_dir(&source).unwrap();
    f.config
        .pool
        .repos
        .insert(source, RepoPoolConfig::default());
    let pool = f.start(2).await;
    let live = pool.acquire(acquire()).await.unwrap();
    f.backend.pause.store(true, Ordering::SeqCst);
    let p = pool.clone();
    let pending = tokio::spawn(async move { p.acquire(session("shared")).await });
    f.backend.entered.notified().await;
    let winner = pool
        .acquire(Acquire {
            repo: RepoId("other".into()),
            ..session("shared")
        })
        .await
        .unwrap();
    f.backend.resume.notify_one();
    assert_eq!(pending.await.unwrap().unwrap_err(), PoolError::StaleLease);
    assert_eq!(
        pool.acquire(session("shared")).await.unwrap_err(),
        PoolError::StaleLease
    );
    assert_eq!(
        f.store
            .pool_binding("shared".into())
            .await
            .unwrap()
            .unwrap()
            .0,
        winner.slot_id
    );
    pool.renew(live.slot_id, live.lease_id, 10_000)
        .await
        .unwrap();
    pool.acquire(session("another")).await.unwrap();
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn target_only_advance_allows_idle_reuse_but_fences_discard() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let g = pool.acquire(acquire()).await.unwrap();
    release(&pool, &g).await.unwrap();
    pool.shutdown().await.unwrap();
    let advance = |target: &str| {
        f.backend
            .tree
            .lock()
            .unwrap()
            .get_mut(&g.slot_id)
            .unwrap()
            .target = Revision(target.into())
    };
    advance("advanced");
    let pool = f.start(1).await;
    assert_eq!(pool.snapshot().repos[0].slots[0].state, SlotState::Idle);
    advance("advanced-again");
    let next = pool.acquire(acquire()).await.unwrap();
    assert_eq!(g.slot_id, next.slot_id);
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id.clone(), observation("pending", 1));
    let ready = release(&pool, &next).await.unwrap();
    advance("competing");
    assert_eq!(
        pool.discard(fence(&next, ready.version), true)
            .await
            .unwrap_err(),
        PoolError::Changed
    );
    assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 0);
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn missing_registration_and_missing_root_never_reactivate_external_lease() {
    let f = Fixture::new();
    let pool = f.start(1).await;
    let grant = pool.acquire(acquire()).await.unwrap();
    pool.shutdown().await.unwrap();
    f.backend.tree.lock().unwrap().remove(&grant.slot_id);
    let pool = f.start(1).await;
    assert_writer_veto(&f);
    pool.shutdown().await.unwrap();
    fs::remove_dir_all(f.dir.path().join("pool")).unwrap();
    assert!(matches!(
        WorkspacePoolManager::start(
            f.store.clone(),
            f.config.pool_settings().unwrap(),
            f.backend.clone()
        )
        .await,
        Err(PoolError::RecoveryRequired)
    ));
}

#[tokio::test]
async fn interrupted_discard_is_quarantined_even_if_tree_looks_clean() {
    let (f, g) = interrupted_land().await;
    let mut slot = f.record();
    let intent = slot.pending.as_mut().unwrap();
    intent.kind = Operation::Discard;
    intent.phase = Phase::Prepared;
    intent.candidate = None;
    f.store.pool_cas(&mut slot, None).await.unwrap();
    f.backend
        .tree
        .lock()
        .unwrap()
        .insert(g.slot_id, observation("base", 0));
    let pool = f.start(1).await;
    assert!(matches!(
        f.record().state,
        SlotState::Dirty {
            reason: DirtyReason::Incomplete,
            ..
        }
    ));
    assert_eq!(f.backend.mutations.load(Ordering::SeqCst), 0);
    assert_eq!(
        pool.acquire(acquire()).await.unwrap_err(),
        PoolError::Exhausted
    );
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn expiry_write_failure_drains_blocking_install_before_unlock() {
    let f = Fixture::new();
    let pool = f.start(2).await;
    let mut req = acquire();
    if let Claimant::External { ttl_ms, .. } = &mut req.claimant {
        *ttl_ms = 400;
    }
    pool.acquire(req).await.unwrap();
    let (resume, wait) = std::sync::mpsc::channel();
    *f.backend.install.lock().unwrap() = Some(wait);
    let client = pool.clone();
    let second = tokio::spawn(async move { client.acquire(acquire()).await });
    f.backend.entered.notified().await;
    let marker = pool.snapshot().repos[0].slots[1]
        .path
        .join("install-finished");
    second.abort();
    let _ = second.await;
    f.store.shutdown();
    let mut shutdown = Box::pin(pool.shutdown());
    assert!(
        tokio::time::timeout(Duration::from_millis(650), &mut shutdown)
            .await
            .is_err()
    );
    let path = f.dir.path().join("pool");
    assert!(matches!(
        root::RootLock::acquire(path.clone()),
        Err(PoolError::Busy)
    ));
    resume.send(()).unwrap();
    assert_eq!(shutdown.await, Err(PoolError::PersistenceUnavailable));
    assert!(marker.exists());
    root::RootLock::acquire(path).unwrap();
}
