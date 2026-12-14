use super::*;
use crate::config::{check_separate, valid_base_ref, PoolSettings};
use std::collections::BTreeSet;
use tokio::sync::{mpsc, oneshot, watch};

pub enum Claimant {
    Session {
        session_id: String,
        handle: Option<String>,
        channel_id: Option<String>,
        bind_cwd: bool,
    },
    External {
        client: String,
        run_id: String,
        ttl_ms: u64,
    },
}

pub struct Acquire {
    pub repo: RepoId,
    pub claimant: Claimant,
    pub task: String,
    pub base_ref: Option<String>,
}

#[derive(Clone)]
pub struct Fence {
    pub slot: SlotId,
    pub lease: LeaseId,
    pub version: SlotVersion,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WriterStatus {
    Quiescent,
    Unverified,
}

pub(super) enum Action {
    Acquire(Acquire),
    Release(SlotId, LeaseId, WriterStatus),
    Land(Fence, Revision),
    Discard(Fence),
    Refresh(SlotId),
}

pub(super) enum Reply {
    Granted(LeaseGrant, oneshot::Sender<()>),
    Updated(SlotSummary),
}
pub(super) type Request = (Action, oneshot::Sender<Result<Reply>>);
pub(super) type Renewal = (SlotId, LeaseId, u64, oneshot::Sender<Result<SlotSummary>>);

struct Lane {
    actor: tokio::task::JoinHandle<Result<()>>,
    work: mpsc::Sender<Request>,
    renew: mpsc::Sender<Renewal>,
}

#[derive(Clone)]
pub struct WorkspacePoolManager {
    lanes: Arc<BTreeMap<RepoId, Lane>>,
    latest: watch::Receiver<Arc<PoolSnapshot>>,
    root: Arc<root::RootLock>,
}

impl WorkspacePoolManager {
    pub async fn start(
        store: Arc<StateStore>,
        settings: PoolSettings,
        backend: Arc<dyn PoolBackend>,
    ) -> Result<Self> {
        let data = store
            .data_dir()
            .ok_or(PoolError::PersistenceUnavailable)?
            .to_owned();
        let path = settings.root;
        let (guard, identity, fresh) = tokio::task::spawn_blocking(move || {
            check_separate(&path, &data)?;
            root::RootLock::acquire(path)
        })
        .await
        .map_err(|_| PoolError::Unsafe)??;
        let root = Arc::new(guard);
        let mut records = BTreeMap::<RepoId, Vec<SlotRecord>>::new();
        for slot in store.pool_load(identity, fresh).await? {
            records.entry(slot.repo.clone()).or_default().push(slot);
        }
        let mut buckets = BTreeSet::new();
        let mut actors = BTreeMap::new();
        for (source, config) in settings.config.repos {
            let (id, vcs) = backend.identify(&source).await?;
            let slug: String = source
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or(PoolError::InvalidConfig)?
                .chars()
                .take(64)
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let hash = blake3::hash(id.0.as_bytes()).to_hex();
            let bucket = root.path.join(format!("{slug}-{}", &hash[..8]));
            if actors.contains_key(&id) || !buckets.insert(bucket.clone()) {
                return Err(PoolError::Unsafe);
            }
            let repo = Repository {
                id: id.clone(),
                source,
                vcs,
                limit: config.slots.unwrap_or(settings.config.slots),
                config,
                sccache: settings.config.sccache,
                bucket,
            };
            let slots = records.remove(&id).unwrap_or_default();
            let actor =
                actor::Actor::recover(repo, store.clone(), backend.clone(), root.clone(), slots)
                    .await?;
            actors.insert(id, actor);
        }
        if !records.is_empty() {
            return Err(PoolError::RecoveryRequired);
        }
        let (tx, latest) = watch::channel(Arc::new(PoolSnapshot {
            epoch: uuid::Uuid::new_v4().to_string(),
            rev: 0,
            repos: actors.values().map(actor::Actor::summary).collect(),
        }));
        let mut lanes = BTreeMap::new();
        for (id, actor) in actors {
            let (work, requests) = mpsc::channel(64);
            let (renew, renewals) = mpsc::channel(64);
            let actor = tokio::spawn(actor.run(requests, renewals, tx.clone()));
            lanes.insert(id, Lane { actor, work, renew });
        }
        Ok(Self {
            lanes: Arc::new(lanes),
            latest,
            root,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<PoolSnapshot>> {
        self.latest.clone()
    }

    pub fn snapshot(&self) -> Arc<PoolSnapshot> {
        self.latest.borrow().clone()
    }

    fn lane(&self, id: &SlotId) -> Result<&Lane> {
        let snapshot = self.snapshot();
        let repo = snapshot
            .repos
            .iter()
            .find(|r| r.slots.iter().any(|s| &s.id == id))
            .ok_or(PoolError::NotFound)?;
        self.lanes.get(&repo.id).ok_or(PoolError::NotFound)
    }

    async fn request(&self, lane: &Lane, action: Action) -> Result<Reply> {
        let (tx, rx) = oneshot::channel();
        lane.work
            .send((action, tx))
            .await
            .map_err(|_| PoolError::RecoveryRequired)?;
        rx.await.map_err(|_| PoolError::RecoveryRequired)?
    }

    pub async fn acquire(&self, args: Acquire) -> Result<LeaseGrant> {
        if args.task.trim().is_empty()
            || args.task.len() > 4096
            || args.base_ref.as_deref().is_some_and(|s| !valid_base_ref(s))
        {
            return Err(PoolError::InvalidRequest);
        }
        args.claimant.validate()?;
        let lane = self.lanes.get(&args.repo).ok_or(PoolError::NotFound)?;
        match self.request(lane, Action::Acquire(args)).await? {
            Reply::Granted(grant, received) => {
                received.send(()).map_err(|_| PoolError::StaleLease)?;
                Ok(grant)
            }
            _ => Err(PoolError::RecoveryRequired),
        }
    }

    pub async fn renew(&self, slot: SlotId, lease: LeaseId, ttl_ms: u64) -> Result<SlotSummary> {
        let (tx, rx) = oneshot::channel();
        self.lane(&slot)?
            .renew
            .send((slot, lease, ttl_ms, tx))
            .await
            .map_err(|_| PoolError::RecoveryRequired)?;
        rx.await.map_err(|_| PoolError::RecoveryRequired)?
    }

    async fn update(&self, action: Action) -> Result<SlotSummary> {
        let slot = match &action {
            Action::Release(id, ..) | Action::Refresh(id) => id,
            Action::Land(fence, _) | Action::Discard(fence) => &fence.slot,
            Action::Acquire(_) => unreachable!(),
        };
        match self.request(self.lane(slot)?, action).await? {
            Reply::Updated(slot) => Ok(slot),
            _ => Err(PoolError::RecoveryRequired),
        }
    }

    pub async fn release(
        &self,
        slot: SlotId,
        lease: LeaseId,
        writers: WriterStatus,
    ) -> Result<SlotSummary> {
        self.update(Action::Release(slot, lease, writers)).await
    }

    pub async fn land(&self, fence: Fence, head: Revision) -> Result<SlotSummary> {
        self.update(Action::Land(fence, head)).await
    }

    pub async fn discard(&self, fence: Fence, confirmed: bool) -> Result<SlotSummary> {
        if !confirmed {
            return Err(PoolError::InvalidRequest);
        }
        self.update(Action::Discard(fence)).await
    }

    pub async fn refresh(&self, slot: SlotId) -> Result<SlotSummary> {
        self.update(Action::Refresh(slot)).await
    }

    /// Close admission and wait for pending durable operations after all handles
    /// have drained. Never release the root lock from under an active worker.
    pub async fn shutdown(self) -> Result<()> {
        let Self { lanes, root, .. } = self;
        let lanes = Arc::try_unwrap(lanes).map_err(|_| PoolError::Busy)?;
        // Close every sender before joining. Watch closure alone doesn't prove
        // the actor has dropped its root guard (including on panic).
        let actors: Vec<_> = lanes.into_values().map(|lane| lane.actor).collect();
        let mut result = Ok(());
        for actor in actors {
            if let Err(error) = actor.await.unwrap_or(Err(PoolError::RecoveryRequired)) {
                result = Err(error);
            }
        }
        drop(root);
        result
    }
}
