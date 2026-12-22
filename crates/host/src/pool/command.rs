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

pub(super) enum Credential {
    Lease(LeaseId),
    BoundSession(String),
}

pub(super) struct Cleanup {
    pub slot: SlotId,
    pub credential: Credential,
    pub version: SlotVersion,
}

impl From<Fence> for Cleanup {
    fn from(f: Fence) -> Self {
        Self {
            slot: f.slot,
            credential: Credential::Lease(f.lease),
            version: f.version,
        }
    }
}

pub(super) enum Action {
    Acquire(Acquire),
    Reacquire(SlotId, String),
    Release(SlotId, LeaseId, WriterStatus),
    Land(Cleanup, Revision, Option<String>),
    Discard(Cleanup),
    Reset(SlotId, SlotVersion),
    Refresh(SlotId, Option<SlotVersion>),
}

pub(super) enum Reply {
    Granted(LeaseGrant, oneshot::Sender<()>),
    Updated(SlotSummary),
}
pub(super) type Request = (
    Action,
    oneshot::Sender<std::result::Result<Reply, PoolFailure>>,
);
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
    active_external: ExternalClaims,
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
        let config = settings.config;
        let ((guard, identity, fresh), settings) = tokio::task::spawn_blocking(move || {
            check_separate(&path, &data)?;
            for ext in config
                .repos
                .values()
                .filter_map(|c| c.external_git.as_ref())
            {
                check_separate(&ext.allowed_root, &data)?;
                check_separate(&ext.allowed_root, &path)?;
            }
            root::RootLock::acquire(path).map(|lock| (lock, config))
        })
        .await
        .map_err(|_| PoolError::Unsafe)??;
        let root = Arc::new(guard);
        let mut records = BTreeMap::<RepoId, Vec<SlotRecord>>::new();
        // Check the entire journal before recovery can return any claim.
        // Native slots are always below the pool root, external slots never are.
        let mut active = BTreeSet::new();
        for slot in store.pool_load(identity, fresh).await? {
            if slot.anchor.is_some()
                && !slot.path.starts_with(&root.path)
                && !active.insert(slot.path.clone())
            {
                return Err(PoolError::RecoveryRequired);
            }
            records.entry(slot.repo.clone()).or_default().push(slot);
        }
        let active_external = Arc::new(std::sync::Mutex::new(active));
        let mut buckets = BTreeSet::new();
        let mut actors = BTreeMap::new();
        let mut sources = Vec::new();
        let mut capacity = 0;
        for (source, config) in settings.repos {
            let (id, vcs) = if config.external_git.is_some() {
                let result = backend.identify_external(&source).await?;
                if result.1 != Vcs::Git {
                    return Err(PoolError::InvalidConfig);
                }
                result
            } else {
                backend.identify(&source).await?
            };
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
            sources.push((
                id.0.clone(),
                source.to_str().ok_or(PoolError::InvalidConfig)?.to_owned(),
            ));
            let repo = Repository {
                id: id.clone(),
                source,
                vcs,
                limit: config.slots.unwrap_or(settings.slots),
                config,
                sccache: settings.sccache,
                bucket,
                active_external: active_external.clone(),
            };
            let slots = records.remove(&id).unwrap_or_default();
            capacity += repo.limit as usize + slots.iter().filter(|s| s.index > repo.limit).count();
            if capacity > crate::config::MAX_POOL_SLOTS {
                return Err(PoolError::InvalidConfig);
            }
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
        store.pool_sources(sources).await?;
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
            active_external,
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

    async fn request_detailed(
        &self,
        lane: &Lane,
        action: Action,
    ) -> std::result::Result<Reply, PoolFailure> {
        let (tx, rx) = oneshot::channel();
        lane.work
            .send((action, tx))
            .await
            .map_err(|_| PoolFailure::new(PoolError::RecoveryRequired))?;
        rx.await
            .map_err(|_| PoolFailure::new(PoolError::RecoveryRequired))?
    }

    async fn request(&self, lane: &Lane, action: Action) -> Result<Reply> {
        self.request_detailed(lane, action)
            .await
            .map_err(|e| e.code)
    }

    pub async fn acquire(&self, args: Acquire) -> Result<LeaseGrant> {
        if args.task.trim().is_empty()
            || args.task.len() > 4096
            || runtime::has_credential(&args.task)
            || args
                .base_ref
                .as_deref()
                .is_some_and(|s| !valid_base_ref(s) || runtime::has_credential(s))
        {
            return Err(PoolError::InvalidRequest);
        }
        args.claimant.validate()?;
        let lane = self.lanes.get(&args.repo).ok_or(PoolError::NotFound)?;
        self.receive_grant(lane, Action::Acquire(args)).await
    }

    pub(crate) async fn reacquire(&self, slot: SlotId, session_id: String) -> Result<LeaseGrant> {
        if session_id.trim().is_empty()
            || runtime::has_credential(&session_id)
            || session_id.len() > 256
            || session_id.chars().any(char::is_control)
        {
            return Err(PoolError::InvalidRequest);
        }
        let lane = self.lane(&slot)?;
        self.receive_grant(lane, Action::Reacquire(slot, session_id))
            .await
    }

    async fn receive_grant(&self, lane: &Lane, action: Action) -> Result<LeaseGrant> {
        match self.request(lane, action).await? {
            Reply::Granted(grant, received) => {
                // Check that a non-native grant is still claimed before the
                // receipt transfers ownership to the caller.
                if !grant.path.starts_with(&self.root.path)
                    && !self
                        .active_external
                        .lock()
                        .map_err(|_| PoolError::RecoveryRequired)?
                        .contains(&grant.path)
                {
                    return Err(PoolError::RecoveryRequired);
                }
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

    async fn update_detailed(
        &self,
        action: Action,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        let slot = match &action {
            Action::Release(id, ..) | Action::Refresh(id, _) | Action::Reset(id, _) => id,
            Action::Land(fence, ..) | Action::Discard(fence) => &fence.slot,
            Action::Acquire(_) | Action::Reacquire(..) => unreachable!(),
        };
        match self.request_detailed(self.lane(slot)?, action).await? {
            Reply::Updated(slot) => Ok(slot),
            _ => Err(PoolFailure::new(PoolError::RecoveryRequired)),
        }
    }

    async fn update(&self, action: Action) -> Result<SlotSummary> {
        self.update_detailed(action).await.map_err(|e| e.code)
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
        self.land_to(fence, head, None).await
    }

    pub async fn land_to(
        &self,
        fence: Fence,
        head: Revision,
        target_ref: Option<String>,
    ) -> Result<SlotSummary> {
        self.land_to_detailed(fence, head, target_ref)
            .await
            .map_err(|e| e.code)
    }

    pub async fn land_to_detailed(
        &self,
        fence: Fence,
        head: Revision,
        target_ref: Option<String>,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        if target_ref
            .as_deref()
            .is_some_and(|s| !valid_base_ref(s) || runtime::has_credential(s))
        {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        self.update_detailed(Action::Land(fence.into(), head, target_ref))
            .await
    }

    pub async fn discard(&self, fence: Fence, confirmed: bool) -> Result<SlotSummary> {
        self.discard_detailed(fence, confirmed)
            .await
            .map_err(|e| e.code)
    }

    pub async fn discard_detailed(
        &self,
        fence: Fence,
        confirmed: bool,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        if !confirmed {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        self.update_detailed(Action::Discard(fence.into())).await
    }

    // Production callers must go through PoolRuntime's writer fence.
    pub(super) async fn reset_detailed(
        &self,
        slot: SlotId,
        version: SlotVersion,
        confirmed: bool,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        if !confirmed {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        self.update_detailed(Action::Reset(slot, version)).await
    }

    // Production callers must go through PoolRuntime's writer fence.
    #[cfg(test)]
    pub(super) async fn reset(
        &self,
        slot: SlotId,
        version: SlotVersion,
        confirmed: bool,
    ) -> Result<SlotSummary> {
        self.reset_detailed(slot, version, confirmed)
            .await
            .map_err(|e| e.code)
    }

    pub async fn refresh(&self, slot: SlotId) -> Result<SlotSummary> {
        self.update(Action::Refresh(slot, None)).await
    }

    pub(crate) async fn refresh_at_detailed(
        &self,
        slot: SlotId,
        version: SlotVersion,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        self.update_detailed(Action::Refresh(slot, Some(version)))
            .await
    }

    /// Only for an authorized workbench or bound-room steward. The actor
    /// checks provenance and the exact owner again in the mutation lane.
    #[cfg(test)]
    pub(crate) async fn cleanup_bound(
        &self,
        slot: SlotId,
        session: String,
        version: SlotVersion,
        land: Option<Revision>,
    ) -> Result<SlotSummary> {
        self.cleanup_bound_detailed(slot, session, version, land.map(|head| (head, None)))
            .await
            .map_err(|e| e.code)
    }

    pub(crate) async fn cleanup_bound_detailed(
        &self,
        slot: SlotId,
        session: String,
        version: SlotVersion,
        land: Option<(Revision, Option<String>)>,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        if let Some((_, Some(ref target_ref))) = land {
            if !valid_base_ref(target_ref) || runtime::has_credential(target_ref) {
                return Err(PoolFailure::new(PoolError::InvalidRequest));
            }
        }
        let f = Cleanup {
            slot,
            credential: Credential::BoundSession(session),
            version,
        };
        self.update_detailed(match land {
            Some((head, target_ref)) => Action::Land(f, head, target_ref),
            None => Action::Discard(f),
        })
        .await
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
