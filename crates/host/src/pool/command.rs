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
    Fenced,
}

pub(super) enum Credential {
    Lease(LeaseId),
    BoundSession(String),
    AdminExternal,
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
    Release(SlotId, Option<LeaseId>, WriterStatus),
    Land(Cleanup, Revision, Option<String>),
    Discard(Cleanup),
    Reset(SlotId, SlotVersion),
    Refresh(SlotId, Option<SlotVersion>),
    UpdateConfig {
        config: crate::config::RepoPoolConfig,
        limit: u32,
        sccache: SccacheMode,
    },
    DrainForRemove {
        prune_disk: bool,
    },
    EditSlot {
        slot_id: SlotId,
        expected_version: SlotVersion,
        task: Option<String>,
        base_ref: Option<String>,
    },
    RemoveSlot {
        slot_id: SlotId,
        expected_version: SlotVersion,
    },
    Diff {
        slot_id: SlotId,
        max_bytes: usize,
    },
    ReadFile {
        slot_id: SlotId,
        rel_path: String,
        offset: Option<u32>,
        limit: Option<u32>,
    },
}

#[allow(
    clippy::large_enum_variant,
    reason = "Internal pool actor channel reply mirrors PoolReply::Updated"
)]
pub(super) enum Reply {
    Granted(LeaseGrant, oneshot::Sender<()>),
    Updated(SlotSummary),
    Diff(SlotDiff),
    FileContent(SlotFileContent),
    RepoUpdated,
    RepoRemoved,
    SlotRemoved,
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

struct PoolDefaults {
    slots: u32,
    sccache: SccacheMode,
}

#[derive(Clone)]
pub struct WorkspacePoolManager {
    lanes: Arc<std::sync::RwLock<BTreeMap<RepoId, Lane>>>,
    buckets: Arc<std::sync::RwLock<BTreeMap<RepoId, PathBuf>>>,
    repo_lock: Arc<tokio::sync::Mutex<()>>,
    tx: watch::Sender<Arc<PoolSnapshot>>,
    latest: watch::Receiver<Arc<PoolSnapshot>>,
    root: Arc<root::RootLock>,
    active_external: ExternalClaims,
    store: Arc<StateStore>,
    backend: Arc<dyn PoolBackend>,
    defaults: Arc<std::sync::RwLock<PoolDefaults>>,
    repo_configs: Arc<std::sync::RwLock<BTreeMap<PathBuf, crate::config::RepoPoolConfig>>>,
    config_path: Option<PathBuf>,
}

impl WorkspacePoolManager {
    pub async fn start(
        store: Arc<StateStore>,
        settings: PoolSettings,
        backend: Arc<dyn PoolBackend>,
    ) -> Result<Self> {
        Self::start_with_watch(store, settings, backend, None).await
    }

    pub(super) async fn start_with_watch(
        store: Arc<StateStore>,
        settings: PoolSettings,
        backend: Arc<dyn PoolBackend>,
        external_tx: Option<watch::Sender<Arc<PoolSnapshot>>>,
    ) -> Result<Self> {
        let data = store
            .data_dir()
            .ok_or(PoolError::PersistenceUnavailable)?
            .to_owned();
        let path = settings.root;
        let config = settings.config;
        let resilient = settings.resilient;
        let config_path = settings.config_path;
        let mut unavailable_repos = settings.unavailable_repos;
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
        let mut repo_configs = BTreeMap::new();
        let mut capacity = 0;
        let default_slots = settings.slots;
        let default_sccache = settings.sccache;
        for (source, config) in settings.repos {
            let identified = if config.external_git.is_some() {
                match backend.identify_external(&source).await {
                    Ok((_, vcs)) if vcs != Vcs::Git => Err(PoolError::InvalidConfig),
                    other => other,
                }
            } else {
                backend.identify(&source).await
            };
            let (id, vcs) = match identified {
                Ok(pair) => pair,
                Err(_) if resilient => {
                    unavailable_repos.push(UnavailableRepo {
                        repo: source,
                        reason: "failed to identify git or jj repository".into(),
                    });
                    continue;
                }
                Err(e) => return Err(e),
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
            let source_str = source.to_str().ok_or(PoolError::InvalidConfig)?.to_owned();
            let repo_key = crate::config::derive_repo_key(&source, config.key.as_ref()).ok();
            let root_commit = match resolve_repo_git_dir(&source, vcs) {
                Ok(gd) => root_commit_oids(&gd)
                    .await
                    .ok()
                    .and_then(|v| v.into_iter().next()),
                Err(_) => None,
            };
            let repo = Repository {
                id: id.clone(),
                repo_key,
                root_commit,
                source: source.clone(),
                vcs,
                limit: config.slots.unwrap_or(default_slots),
                sccache: config.sccache.unwrap_or(default_sccache),
                config: config.clone(),
                bucket,
                active_external: active_external.clone(),
            };
            let slots = records.remove(&id).unwrap_or_default();
            capacity += repo.limit as usize + slots.iter().filter(|s| s.index > repo.limit).count();
            if capacity > crate::config::MAX_POOL_SLOTS {
                return Err(PoolError::InvalidConfig);
            }
            match actor::Actor::recover(repo, store.clone(), backend.clone(), root.clone(), slots)
                .await
            {
                Ok(actor) => {
                    sources.push((id.0.clone(), source_str));
                    repo_configs.insert(source, config);
                    actors.insert(id, actor);
                }
                Err(e) if resilient => {
                    unavailable_repos.push(UnavailableRepo {
                        repo: source,
                        reason: format!("repository recovery failed: {e}"),
                    });
                }
                Err(e) => return Err(e),
            }
        }
        if !records.is_empty() {
            if !resilient {
                return Err(PoolError::RecoveryRequired);
            }
            for (orphan_id, orphan_slots) in records {
                let all_idle = orphan_slots
                    .iter()
                    .all(|s| s.pending.is_none() && matches!(s.state, SlotState::Idle));
                if all_idle {
                    tracing::warn!(
                        repo_id = %orphan_id.0,
                        slots = orphan_slots.len(),
                        "pruning idle orphaned pool_slots for unconfigured repository"
                    );
                    let _ = store.pool_delete_repo(orphan_id.0).await;
                } else {
                    let stored_path = store
                        .pool_source_lookup(orphan_id.0.clone())
                        .await
                        .ok()
                        .flatten()
                        .map(PathBuf::from)
                        .unwrap_or_else(|| PathBuf::from(format!("<repo:{}>", orphan_id.0)));
                    tracing::warn!(
                        repo = %stored_path.display(),
                        repo_id = %orphan_id.0,
                        "unconfigured repository still has non-idle slots in local.db; leaving intact"
                    );
                    unavailable_repos.push(UnavailableRepo {
                        repo: stored_path,
                        reason: "unconfigured repository still has non-idle slots in local.db"
                            .into(),
                    });
                }
            }
        }
        let initial_snapshot = Arc::new(PoolSnapshot {
            epoch: uuid::Uuid::new_v4().to_string(),
            rev: 1,
            repos: actors.values().map(actor::Actor::summary).collect(),
            unavailable_repos,
            nodes: Vec::new(),
        });
        let (tx, latest) = match external_tx {
            Some(tx) => {
                tx.send_replace(initial_snapshot);
                let latest = tx.subscribe();
                (tx, latest)
            }
            None => watch::channel(initial_snapshot),
        };
        store.pool_sources(sources).await?;
        let mut bucket_map = BTreeMap::new();
        for (id, actor) in &actors {
            bucket_map.insert(id.clone(), actor.bucket().to_path_buf());
        }
        let mut lanes = BTreeMap::new();
        for (id, actor) in actors {
            let (work, requests) = mpsc::channel(64);
            let (renew, renewals) = mpsc::channel(64);
            let actor = tokio::spawn(actor.run(requests, renewals, tx.clone()));
            lanes.insert(id, Lane { actor, work, renew });
        }
        Ok(Self {
            lanes: Arc::new(std::sync::RwLock::new(lanes)),
            buckets: Arc::new(std::sync::RwLock::new(bucket_map)),
            repo_lock: Arc::new(tokio::sync::Mutex::new(())),
            tx,
            latest,
            root,
            active_external,
            store,
            backend,
            defaults: Arc::new(std::sync::RwLock::new(PoolDefaults {
                slots: default_slots,
                sccache: default_sccache,
            })),
            repo_configs: Arc::new(std::sync::RwLock::new(repo_configs)),
            config_path,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<Arc<PoolSnapshot>> {
        self.latest.clone()
    }

    pub fn snapshot(&self) -> Arc<PoolSnapshot> {
        self.latest.borrow().clone()
    }

    fn lane_sender(&self, id: &SlotId) -> Result<mpsc::Sender<Request>> {
        let snapshot = self.snapshot();
        let repo = snapshot
            .repos
            .iter()
            .find(|r| r.slots.iter().any(|s| &s.id == id))
            .ok_or(PoolError::NotFound)?;
        self.lanes
            .read()
            .unwrap()
            .get(&repo.id)
            .map(|l| l.work.clone())
            .ok_or(PoolError::NotFound)
    }

    fn renew_sender(&self, id: &SlotId) -> Result<mpsc::Sender<Renewal>> {
        let snapshot = self.snapshot();
        let repo = snapshot
            .repos
            .iter()
            .find(|r| r.slots.iter().any(|s| &s.id == id))
            .ok_or(PoolError::NotFound)?;
        self.lanes
            .read()
            .unwrap()
            .get(&repo.id)
            .map(|l| l.renew.clone())
            .ok_or(PoolError::NotFound)
    }

    async fn request_detailed(
        &self,
        work: &mpsc::Sender<Request>,
        action: Action,
    ) -> std::result::Result<Reply, PoolFailure> {
        let (tx, rx) = oneshot::channel();
        work.send((action, tx))
            .await
            .map_err(|_| PoolFailure::new(PoolError::RecoveryRequired))?;
        rx.await
            .map_err(|_| PoolFailure::new(PoolError::RecoveryRequired))?
    }

    async fn request(&self, work: &mpsc::Sender<Request>, action: Action) -> Result<Reply> {
        self.request_detailed(work, action)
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
        let work = self
            .lanes
            .read()
            .unwrap()
            .get(&args.repo)
            .map(|l| l.work.clone())
            .ok_or(PoolError::NotFound)?;
        self.receive_grant(&work, Action::Acquire(args)).await
    }

    pub(crate) async fn reacquire(&self, slot: SlotId, session_id: String) -> Result<LeaseGrant> {
        if session_id.trim().is_empty()
            || runtime::has_credential(&session_id)
            || session_id.len() > 256
            || session_id.chars().any(char::is_control)
        {
            return Err(PoolError::InvalidRequest);
        }
        let work = self.lane_sender(&slot)?;
        self.receive_grant(&work, Action::Reacquire(slot, session_id))
            .await
    }

    async fn receive_grant(
        &self,
        work: &mpsc::Sender<Request>,
        action: Action,
    ) -> Result<LeaseGrant> {
        match self.request(work, action).await? {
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
        let renew = self.renew_sender(&slot)?;
        let (tx, rx) = oneshot::channel();
        renew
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
            _ => unreachable!(),
        };
        let work = self.lane_sender(slot)?;
        match self.request_detailed(&work, action).await? {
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
        self.update(Action::Release(slot, Some(lease), writers))
            .await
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
    pub(crate) async fn reset_detailed(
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

    pub(crate) async fn cleanup_external_detailed(
        &self,
        slot: SlotId,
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
            credential: Credential::AdminExternal,
            version,
        };
        self.update_detailed(match land {
            Some((head, target_ref)) => Action::Land(f, head, target_ref),
            None => Action::Discard(f),
        })
        .await
    }

    pub async fn release_admin(&self, slot: SlotId, writers: WriterStatus) -> Result<SlotSummary> {
        self.update(Action::Release(slot, None, writers)).await
    }

    pub async fn edit_slot_detailed(
        &self,
        slot_id: SlotId,
        expected_version: SlotVersion,
        task: Option<String>,
        base_ref: Option<String>,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        if task.is_none() && base_ref.is_none() {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        if let Some(ref t) = task {
            if t.trim().is_empty() || t.len() > 4096 || runtime::has_credential(t) {
                return Err(PoolFailure::new(PoolError::InvalidRequest));
            }
        }
        if let Some(ref br) = base_ref {
            if !valid_base_ref(br) || runtime::has_credential(br) {
                return Err(PoolFailure::new(PoolError::InvalidRequest));
            }
        }
        let lane = self.lane_sender(&slot_id)?;
        match self
            .request_detailed(
                &lane,
                Action::EditSlot {
                    slot_id,
                    expected_version,
                    task,
                    base_ref,
                },
            )
            .await?
        {
            Reply::Updated(slot) => Ok(slot),
            _ => Err(PoolFailure::new(PoolError::RecoveryRequired)),
        }
    }

    pub async fn remove_slot_detailed(
        &self,
        slot_id: SlotId,
        expected_version: SlotVersion,
        confirm: bool,
    ) -> std::result::Result<PoolSnapshot, PoolFailure> {
        if !confirm {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        let lane = self.lane_sender(&slot_id)?;
        match self
            .request_detailed(
                &lane,
                Action::RemoveSlot {
                    slot_id,
                    expected_version,
                },
            )
            .await?
        {
            Reply::SlotRemoved => Ok((*self.snapshot()).clone()),
            _ => Err(PoolFailure::new(PoolError::RecoveryRequired)),
        }
    }

    pub async fn diff_slot_detailed(
        &self,
        slot_id: SlotId,
        max_bytes: Option<u64>,
    ) -> std::result::Result<SlotDiff, PoolFailure> {
        let cap = max_bytes.unwrap_or(128 * 1024).clamp(1024, 512 * 1024) as usize;
        let lane = self.lane_sender(&slot_id)?;
        match self
            .request_detailed(
                &lane,
                Action::Diff {
                    slot_id,
                    max_bytes: cap,
                },
            )
            .await?
        {
            Reply::Diff(diff) => Ok(diff),
            _ => Err(PoolFailure::new(PoolError::RecoveryRequired)),
        }
    }

    pub async fn read_file_detailed(
        &self,
        slot_id: SlotId,
        rel_path: String,
        offset: Option<u32>,
        limit: Option<u32>,
    ) -> std::result::Result<SlotFileContent, PoolFailure> {
        let lane = self.lane_sender(&slot_id)?;
        match self
            .request_detailed(
                &lane,
                Action::ReadFile {
                    slot_id,
                    rel_path,
                    offset,
                    limit,
                },
            )
            .await?
        {
            Reply::FileContent(content) => Ok(content),
            _ => Err(PoolFailure::new(PoolError::RecoveryRequired)),
        }
    }

    pub async fn upsert_repo_detailed(
        &self,
        repo_path: PathBuf,
        slots: Option<u32>,
        base_ref: Option<String>,
        sccache: Option<SccacheMode>,
        overlay: Option<Vec<OverlayEntry>>,
        run_cmd: Option<Vec<String>>,
    ) -> std::result::Result<PoolSnapshot, PoolFailure> {
        let _repo_guard = self.repo_lock.lock().await;
        let canonical = tokio::task::spawn_blocking(move || std::fs::canonicalize(&repo_path))
            .await
            .map_err(|_| PoolFailure::new(PoolError::Unsafe))?
            .map_err(|_| PoolFailure::new(PoolError::NotFound))?;
        if !canonical.is_dir() {
            return Err(PoolFailure::new(PoolError::NotFound));
        }
        check_separate(&self.root.path, &canonical)?;
        let (default_slots, default_sccache) = {
            let d = self.defaults.read().unwrap();
            (d.slots, d.sccache)
        };
        let existing_cfg = self.repo_configs.read().unwrap().get(&canonical).cloned();
        let mut merged = existing_cfg.unwrap_or_default();
        if let Some(s) = slots {
            merged.slots = Some(s);
        }
        if let Some(br) = base_ref {
            merged.base_ref = if br.is_empty() { None } else { Some(br) };
        }
        if let Some(sc) = sccache {
            merged.sccache = Some(sc);
        }
        if let Some(ov) = overlay {
            merged.overlay = ov;
        }
        if let Some(rc) = run_cmd {
            merged.run_cmd = if rc.is_empty() { None } else { Some(rc) };
        }
        crate::config::PoolConfig::validate_repo_config(&canonical, &merged, default_slots)
            .map_err(|msg| PoolFailure {
                code: PoolError::InvalidConfig,
                detail: Some(msg),
            })?;

        let (id, vcs) = if merged.external_git.is_some() {
            let res = self.backend.identify_external(&canonical).await?;
            if res.1 != Vcs::Git {
                return Err(PoolFailure::new(PoolError::InvalidConfig));
            }
            res
        } else {
            self.backend.identify(&canonical).await?
        };
        let effective_limit = merged.slots.unwrap_or(default_slots);
        let effective_sccache = merged.sccache.unwrap_or(default_sccache);

        let snap_now = self.snapshot();
        let current_other_total: usize = snap_now
            .repos
            .iter()
            .filter(|r| r.id != id)
            .map(|r| (r.limit as usize).max(r.slots.len()))
            .sum();
        let existing_lane = self.lanes.read().unwrap().get(&id).map(|l| l.work.clone());
        let this_repo_capacity = if existing_lane.is_some() {
            let existing_slots = snap_now
                .repos
                .iter()
                .find(|r| r.id == id)
                .map(|r| r.slots.len())
                .unwrap_or(0);
            (effective_limit as usize).max(existing_slots)
        } else {
            effective_limit as usize
        };
        if current_other_total + this_repo_capacity > crate::config::MAX_POOL_SLOTS {
            return Err(PoolFailure::new(PoolError::InvalidConfig));
        }

        if let Some(work) = existing_lane {
            match self
                .request_detailed(
                    &work,
                    Action::UpdateConfig {
                        config: merged.clone(),
                        limit: effective_limit,
                        sccache: effective_sccache,
                    },
                )
                .await?
            {
                Reply::RepoUpdated => {}
                _ => return Err(PoolFailure::new(PoolError::RecoveryRequired)),
            }
        } else {
            let slug: String = canonical
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or_else(|| PoolFailure::new(PoolError::InvalidConfig))?
                .chars()
                .take(64)
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
                .collect();
            let hash = blake3::hash(id.0.as_bytes()).to_hex();
            let bucket = self.root.path.join(format!("{slug}-{}", &hash[..8]));
            if self.buckets.read().unwrap().values().any(|b| b == &bucket) {
                return Err(PoolFailure::new(PoolError::Unsafe));
            }
            let existing_slots = self.store.pool_load_repo(id.0.clone()).await?;
            let extra_above_limit = existing_slots
                .iter()
                .filter(|s| s.index > effective_limit)
                .count();
            if current_other_total + effective_limit as usize + extra_above_limit
                > crate::config::MAX_POOL_SLOTS
            {
                return Err(PoolFailure::new(PoolError::InvalidConfig));
            }
            let repo_key = crate::config::derive_repo_key(&canonical, merged.key.as_ref()).ok();
            let root_commit = match resolve_repo_git_dir(&canonical, vcs) {
                Ok(gd) => root_commit_oids(&gd)
                    .await
                    .ok()
                    .and_then(|v| v.into_iter().next()),
                Err(_) => None,
            };
            let repo = Repository {
                id: id.clone(),
                repo_key,
                root_commit,
                source: canonical.clone(),
                vcs,
                limit: effective_limit,
                config: merged.clone(),
                sccache: effective_sccache,
                bucket: bucket.clone(),
                active_external: self.active_external.clone(),
            };
            let actor = actor::Actor::recover(
                repo,
                self.store.clone(),
                self.backend.clone(),
                self.root.clone(),
                existing_slots,
            )
            .await?;
            let summary = actor.summary();
            let source_str = canonical
                .to_str()
                .ok_or_else(|| PoolFailure::new(PoolError::InvalidConfig))?
                .to_owned();
            self.store
                .pool_sources(vec![(id.0.clone(), source_str)])
                .await?;

            self.tx.send_modify(|latest| {
                let latest = Arc::make_mut(latest);
                latest.unavailable_repos.retain(|u| u.repo != canonical);
                match latest.repos.binary_search_by(|r| r.id.cmp(&id)) {
                    Ok(i) => latest.repos[i] = summary,
                    Err(i) => latest.repos.insert(i, summary),
                }
                latest.rev += 1;
            });
            let (work, requests) = mpsc::channel(64);
            let (renew, renewals) = mpsc::channel(64);
            let handle = tokio::spawn(actor.run(requests, renewals, self.tx.clone()));
            self.buckets.write().unwrap().insert(id.clone(), bucket);
            self.lanes.write().unwrap().insert(
                id,
                Lane {
                    actor: handle,
                    work,
                    renew,
                },
            );
        }

        self.repo_configs
            .write()
            .unwrap()
            .insert(canonical.clone(), merged.clone());
        if let Some(ref cfg_path) = self.config_path {
            let p = cfg_path.clone();
            let r = canonical.clone();
            let c = merged;
            match tokio::task::spawn_blocking(move || {
                crate::config::CantConfig::persist_pool_repo_change(&p, &r, Some(&c))
            })
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    tracing::warn!(
                        repo = %canonical.display(),
                        error = %err,
                        "failed to persist live pool repo upsert to config.json"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        repo = %canonical.display(),
                        error = %err,
                        "config persistence task failed on pool repo upsert"
                    );
                }
            }
        }
        Ok((*self.snapshot()).clone())
    }

    pub async fn remove_repo_detailed(
        &self,
        repo_path: PathBuf,
        prune_disk: bool,
    ) -> std::result::Result<PoolSnapshot, PoolFailure> {
        let _repo_guard = self.repo_lock.lock().await;
        let canonical = std::fs::canonicalize(&repo_path).unwrap_or_else(|_| repo_path.clone());
        let snap = self.snapshot();
        if let Some(found) = snap
            .repos
            .iter()
            .find(|r| r.repo == canonical || r.repo == repo_path)
        {
            let repo_id = found.id.clone();
            let repo_key_path = found.repo.clone();
            let work = self
                .lanes
                .read()
                .unwrap()
                .get(&repo_id)
                .map(|l| l.work.clone())
                .ok_or_else(|| PoolFailure::new(PoolError::NotFound))?;
            match self
                .request_detailed(&work, Action::DrainForRemove { prune_disk })
                .await?
            {
                Reply::RepoRemoved => {}
                _ => return Err(PoolFailure::new(PoolError::RecoveryRequired)),
            }
            let removed_lane = self.lanes.write().unwrap().remove(&repo_id);
            self.buckets.write().unwrap().remove(&repo_id);
            if let Some(lane) = removed_lane {
                let _ = lane.actor.await;
            }
            self.tx.send_modify(|latest| {
                let latest = Arc::make_mut(latest);
                latest.repos.retain(|r| r.id != repo_id);
                latest
                    .unavailable_repos
                    .retain(|u| u.repo != repo_key_path && u.repo != repo_path);
                latest.rev += 1;
            });
            self.repo_configs.write().unwrap().remove(&repo_key_path);
            if let Some(ref cfg_path) = self.config_path {
                let p = cfg_path.clone();
                let r = repo_key_path.clone();
                match tokio::task::spawn_blocking(move || {
                    crate::config::CantConfig::persist_pool_repo_change(&p, &r, None)
                })
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        tracing::warn!(
                            repo = %repo_key_path.display(),
                            error = %err,
                            "failed to persist live pool repo removal to config.json"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            repo = %repo_key_path.display(),
                            error = %err,
                            "config persistence task failed on pool repo removal"
                        );
                    }
                }
            }
            return Ok((*self.snapshot()).clone());
        }

        if snap
            .unavailable_repos
            .iter()
            .any(|u| u.repo == canonical || u.repo == repo_path)
        {
            self.tx.send_modify(|latest| {
                let latest = Arc::make_mut(latest);
                latest
                    .unavailable_repos
                    .retain(|u| u.repo != canonical && u.repo != repo_path);
                latest.rev += 1;
            });
            if let Some(ref cfg_path) = self.config_path {
                let p = cfg_path.clone();
                let r = repo_path.clone();
                let c = canonical.clone();
                match tokio::task::spawn_blocking(move || {
                    crate::config::CantConfig::persist_pool_repo_change(&p, &r, None)?;
                    if c != r {
                        crate::config::CantConfig::persist_pool_repo_change(&p, &c, None)?;
                    }
                    Ok::<_, String>(())
                })
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        tracing::warn!(
                            repo = %repo_path.display(),
                            error = %err,
                            "failed to persist unavailable repo removal to config.json"
                        );
                    }
                    Err(err) => {
                        tracing::warn!(
                            repo = %repo_path.display(),
                            error = %err,
                            "config persistence task failed on unavailable repo removal"
                        );
                    }
                }
            }
            return Ok((*self.snapshot()).clone());
        }

        Err(PoolFailure::new(PoolError::NotFound))
    }

    /// Close admission and wait for pending durable operations after all handles
    /// have drained. Never release the root lock from under an active worker.
    pub async fn shutdown(self) -> Result<()> {
        let Self { lanes, root, .. } = self;
        let lanes = Arc::try_unwrap(lanes)
            .map_err(|_| PoolError::Busy)?
            .into_inner()
            .map_err(|_| PoolError::RecoveryRequired)?;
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
