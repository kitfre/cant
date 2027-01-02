//! Synchronous writer admission; only the closing task waits for children or VCS.
use super::*;
use crate::{capability::CapabilityError, config::CantConfig, repl::ReplManager};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, OnceLock, Weak,
    },
    time::Duration,
};
use tokio::sync::watch;
use tokio_util::{
    sync::CancellationToken,
    task::{task_tracker::TaskTrackerToken, TaskTracker},
};

type Latest = watch::Receiver<Arc<PoolSnapshot>>;
pub(crate) type SettlementOutcome = std::result::Result<(), String>;
pub(crate) type SettlementRx = watch::Receiver<Option<SettlementOutcome>>;
type SettlementTx = watch::Sender<Option<SettlementOutcome>>;
/// Bounded wait for `stop_session_settled` covering the 10s writer/REPL drain plus
/// the 60s VCS command timeout with headroom.
pub(crate) const STOP_SETTLE_TIMEOUT: Duration = Duration::from_secs(75);
#[cfg(test)]
pub(crate) type AfterReacquireHook =
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

pub(crate) struct PoolRuntime {
    state: Mutex<State>,
    requests: TaskTracker,
    releases: TaskTracker,
    repl: OnceLock<Weak<ReplManager>>,
    boot_lock: tokio::sync::Mutex<()>,
    local_tx: watch::Sender<Arc<PoolSnapshot>>,
    snapshot_tx: watch::Sender<Arc<PoolSnapshot>>,
}

impl Default for PoolRuntime {
    fn default() -> Self {
        let initial = Arc::new(PoolSnapshot {
            epoch: uuid::Uuid::new_v4().to_string(),
            rev: 0,
            repos: Vec::new(),
            unavailable_repos: Vec::new(),
            nodes: Vec::new(),
        });
        let (local_tx, _) = watch::channel(Arc::clone(&initial));
        let (snapshot_tx, _) = watch::channel(initial);
        Self {
            state: Mutex::new(State::default()),
            requests: TaskTracker::new(),
            releases: TaskTracker::new(),
            repl: OnceLock::new(),
            boot_lock: tokio::sync::Mutex::new(()),
            local_tx,
            snapshot_tx,
        }
    }
}

#[derive(Default)]
struct State {
    stopped: bool,
    error: Option<PoolError>,
    root: Option<PathBuf>,
    previous: Vec<PathBuf>,
    external_roots: Vec<PathBuf>,
    mode: SccacheMode,
    manager: Option<WorkspacePoolManager>,
    boot_cfg: Option<CantConfig>,
    boot_backend: Option<Arc<dyn PoolBackend>>,
    bindings: HashMap<String, (SlotId, SlotVersion)>,
    active: HashMap<SlotId, Arc<Lease>>,
    // A timed-out drain can leave writer tokens alive after quarantine.
    draining: HashMap<SlotId, TaskTracker>,
    // Monotonic IDs for in-flight release and rebind tracking.
    next_op_id: u64,
    closing: HashMap<u64, (String, SettlementRx)>,
    // Per-session monotonic close epoch fencing concurrent reacquire/rebind against late register.
    close_epochs: HashMap<String, u64>,
    pending_rebinds: HashMap<u64, PendingRebind>,
    aliases: HashMap<SlotId, (String, LeaseId, LeaseId)>,
    remote_overlay: crate::node::hub::RemotePoolOverlay,
    merge_rev_bump: u64,
    merge_forwarder_started: bool,
    #[cfg(test)]
    after_reacquire_hook: Option<AfterReacquireHook>,
}

struct PendingRebind {
    sid: String,
    slot_id: SlotId,
    rx: SettlementRx,
}

pub(crate) struct PendingRebindHandle {
    pool: Arc<PoolRuntime>,
    sid: String,
    slot_id: SlotId,
    admission: Admission,
    rebind_id: u64,
    start_epoch: u64,
    tx: Option<SettlementTx>,
}

impl PendingRebindHandle {
    fn finish_early(&mut self, outcome: SettlementOutcome) {
        if let Some(tx) = self.tx.take() {
            if let Ok(mut state) = self.pool.state.lock() {
                state.pending_rebinds.remove(&self.rebind_id);
            }
            let _ = tx.send(Some(outcome));
        }
    }

    pub(crate) async fn complete(mut self) -> std::result::Result<bool, String> {
        let grant = match self
            .admission
            .reacquire(self.slot_id.clone(), self.sid.clone())
            .await
        {
            Ok(grant) => grant,
            Err(err) => {
                self.finish_early(Ok(()));
                return Err(err.to_string());
            }
        };
        #[cfg(test)]
        {
            let hook = self.pool.state.lock().unwrap().after_reacquire_hook.clone();
            if let Some(hook) = hook {
                hook().await;
            }
        }
        let mut state = self.pool.state.lock().unwrap();
        state.pending_rebinds.remove(&self.rebind_id);
        let tx = self.tx.take().expect("rebind tx still present");
        let fenced = state.stopped
            || state.close_epochs.get(&self.sid).copied().unwrap_or(0) != self.start_epoch;
        if fenced {
            let lease = Arc::new(Lease {
                sid: self.sid.clone(),
                grant,
                bound: true,
                writers: TaskTracker::new(),
                stop: CancellationToken::new(),
                unknown: AtomicBool::new(false),
            });
            state
                .active
                .insert(lease.grant.slot_id.clone(), lease.clone());
            drop(
                self.pool
                    .begin_close_with_extra(&mut state, &lease, Some(tx)),
            );
            return Err(PoolError::Busy.to_string());
        }
        self.pool
            .register_locked(&mut state, &self.sid, grant, true, Some(tx))
            .map_err(|e| e.to_string())?;
        Ok(true)
    }
}

impl Drop for PendingRebindHandle {
    fn drop(&mut self) {
        if self.tx.is_some() {
            self.finish_early(Err(
                "pooled workspace rebind cancelled before settlement".into()
            ));
        }
    }
}

struct SettleGuard {
    pool: Arc<PoolRuntime>,
    close_id: u64,
    tx: SettlementTx,
    extra_tx: Option<SettlementTx>,
    outcome: Option<SettlementOutcome>,
}

impl SettleGuard {
    fn finish(mut self, outcome: SettlementOutcome) {
        self.outcome = Some(outcome);
    }
}

impl Drop for SettleGuard {
    fn drop(&mut self) {
        let outcome = self
            .outcome
            .take()
            .unwrap_or_else(|| Err("pooled workspace release task ended unexpectedly".into()));
        if let Ok(mut state) = self.pool.state.lock() {
            state.closing.remove(&self.close_id);
        }
        let _ = self.tx.send(Some(outcome.clone()));
        if let Some(extra) = self.extra_tx.take() {
            let _ = extra.send(Some(outcome));
        }
    }
}

struct Lease {
    sid: String,
    grant: LeaseGrant,
    bound: bool,
    writers: TaskTracker,
    stop: CancellationToken,
    unknown: AtomicBool,
}

impl State {
    fn pooled(&self, path: &Path) -> bool {
        self.root.as_ref().is_some_and(|p| path.starts_with(p))
            || self.previous.iter().any(|p| path.starts_with(p))
            || self.external_roots.iter().any(|p| path.starts_with(p))
    }

    fn check(&self, sid: &str, path: &Path, bound: bool) -> Result<Option<&Arc<Lease>>> {
        let binding = self.bindings.get(sid);
        if !self.pooled(path) && !(bound && binding.is_some()) {
            return Ok(None);
        }
        let lease = self
            .active
            .values()
            .find(|l| l.sid == sid && path.starts_with(&l.grant.path) && (!bound || l.bound))
            .filter(|l| !self.stopped && !l.stop.is_cancelled())
            .ok_or(PoolError::StaleLease)?;
        if lease.bound {
            let (id, version) = binding.ok_or(PoolError::StaleLease)?;
            let snapshot = self
                .manager
                .as_ref()
                .ok_or(PoolError::StaleLease)?
                .snapshot();
            let current = snapshot
                .repos
                .iter()
                .flat_map(|r| &r.slots)
                .find(|s| s.id == *id);
            if !current.is_some_and(|s| {
                s.id == lease.grant.slot_id && s.version == *version && !s.busy
                    && matches!(&s.state, SlotState::Leased { owner: LeaseOwner::Session {session_id,..},.. } if session_id==sid)
            }) {
                return Err(PoolError::StaleLease);
            }
        }
        Ok(Some(lease))
    }
}

fn resolved(path: &Path) -> PathBuf {
    path.canonicalize()
        .or_else(|_| std::path::absolute(path))
        .unwrap_or_else(|_| path.to_owned())
}

/// Drop the cloned manager before the permit so shutdown observes the last
/// handle gone. No session, registry or comms lock crosses a VCS operation.
pub(crate) struct Admission {
    manager: WorkspacePoolManager,
    _request: TaskTrackerToken,
}
impl std::ops::Deref for Admission {
    type Target = WorkspacePoolManager;
    fn deref(&self) -> &Self::Target {
        &self.manager
    }
}

impl PoolRuntime {
    pub(crate) async fn boot(&self, repl: &Arc<ReplManager>, cfg: &CantConfig) -> Result<()> {
        self.boot_with_backend(repl, cfg, Arc::new(VcsBackend))
            .await
    }

    pub(super) async fn boot_with_backend(
        &self,
        repl: &Arc<ReplManager>,
        cfg: &CantConfig,
        backend: Arc<dyn PoolBackend>,
    ) -> Result<()> {
        let store = repl.store();
        self.repl
            .set(Arc::downgrade(repl))
            .map_err(|_| PoolError::Busy)?;
        if store.is_persistent() {
            let (bindings, previous) = store.pool_provenance().await?;
            let mut state = self.state.lock().unwrap();
            state.bindings = bindings;
            state.previous = previous;
            state.boot_cfg = Some(cfg.clone());
            state.boot_backend = Some(backend.clone());
        }
        let start = async {
            let settings = cfg.pool_settings_resilient()?;
            if settings.config.repos.is_empty() && settings.unavailable_repos.is_empty() {
                return Ok(None);
            }
            {
                let mut state = self.state.lock().unwrap();
                state.root = Some(settings.root.clone());
                state.external_roots = settings
                    .config
                    .repos
                    .values()
                    .filter_map(|cfg| {
                        cfg.external_git
                            .as_ref()
                            .map(|ext| ext.allowed_root.clone())
                    })
                    .collect();
                state.mode = settings.config.sccache;
            }
            WorkspacePoolManager::start_with_watch(
                store.clone(),
                settings,
                backend,
                Some(self.local_tx.clone()),
            )
            .await
            .map(Some)
        }
        .await;
        match start {
            Ok(manager) => {
                let start_forwarder = {
                    let mut st = self.state.lock().unwrap();
                    st.manager = manager;
                    if !st.merge_forwarder_started {
                        st.merge_forwarder_started = true;
                        true
                    } else {
                        false
                    }
                };
                self.publish_merged_snapshot();
                if start_forwarder {
                    let mut rx = self.local_tx.subscribe();
                    let snapshot_tx = self.snapshot_tx.clone();
                    let pool = self.repl.get().and_then(Weak::upgrade);
                    if let Some(repl) = pool {
                        let runtime = Arc::clone(repl.sessions().pool());
                        tokio::spawn(async move {
                            while rx.changed().await.is_ok() {
                                runtime.publish_merged_snapshot();
                            }
                            let _ = snapshot_tx;
                        });
                    }
                }
            }
            Err(e) => {
                self.state.lock().unwrap().error = Some(e);
                eprintln!("[cantd] workspace pool disabled: {e}");
            }
        }
        Ok(())
    }

    /// Lazily start `WorkspacePoolManager` when `pool.repos` started empty on boot,
    /// so live `UpsertRepo` / auto-enroll works without restarting the daemon.
    pub(crate) async fn ensure_manager(&self) -> Result<Admission> {
        let req_token = {
            let state = self.state.lock().unwrap();
            if state.stopped {
                return Err(PoolError::Busy);
            }
            if let Some(manager) = state.manager.clone() {
                return Ok(Admission {
                    manager,
                    _request: self.requests.token(),
                });
            }
            if let Some(err) = state.error {
                return Err(err);
            }
            // Hold a request token across boot_lock + start_with_watch so
            // PoolRuntime::shutdown() waits for lazy startup to settle.
            self.requests.token()
        };
        let _guard = self.boot_lock.lock().await;
        let (cfg, backend, store) = {
            let state = self.state.lock().unwrap();
            if state.stopped {
                return Err(PoolError::Busy);
            }
            if let Some(manager) = state.manager.clone() {
                return Ok(Admission {
                    manager,
                    _request: req_token,
                });
            }
            if let Some(err) = state.error {
                return Err(err);
            }
            let cfg = state
                .boot_cfg
                .clone()
                .ok_or(PoolError::PersistenceUnavailable)?;
            let backend = state
                .boot_backend
                .clone()
                .ok_or(PoolError::PersistenceUnavailable)?;
            let repl = self
                .repl
                .get()
                .and_then(Weak::upgrade)
                .ok_or(PoolError::PersistenceUnavailable)?;
            (cfg, backend, repl.store().clone())
        };
        let settings = cfg.pool_settings_resilient()?;
        let root_clone = settings.root.clone();
        let mode = settings.config.sccache;
        let manager = WorkspacePoolManager::start_with_watch(
            store,
            settings,
            backend,
            Some(self.local_tx.clone()),
        )
        .await?;
        let installed = {
            let mut state = self.state.lock().unwrap();
            if state.stopped {
                false
            } else {
                state.root = Some(root_clone);
                state.mode = mode;
                state.manager = Some(manager.clone());
                true
            }
        };
        if !installed {
            let _ = manager.shutdown().await;
            return Err(PoolError::Busy);
        }
        self.publish_merged_snapshot();
        Ok(Admission {
            manager,
            _request: req_token,
        })
    }

    pub(crate) fn update_remote_overlay(&self, overlay: crate::node::hub::RemotePoolOverlay) {
        {
            let mut st = self.state.lock().unwrap();
            st.remote_overlay = overlay;
            st.merge_rev_bump = st.merge_rev_bump.saturating_add(1);
        }
        self.publish_merged_snapshot();
    }

    pub(crate) fn publish_merged_snapshot(&self) {
        let merged = {
            let st = self.state.lock().unwrap();
            let base = st
                .manager
                .as_ref()
                .map(|m| (*m.snapshot()).clone())
                .unwrap_or_else(|| (**self.local_tx.borrow()).clone());
            let mut m = crate::node::hub::merge_pool_snapshot(base, &st.remote_overlay);
            m.rev = m.rev.saturating_add(st.merge_rev_bump);
            Arc::new(m)
        };
        self.snapshot_tx.send_replace(merged);
    }

    pub(crate) fn merged_snapshot(&self, manager: &WorkspacePoolManager) -> Arc<PoolSnapshot> {
        let st = self.state.lock().unwrap();
        let mut merged = crate::node::hub::merge_pool_snapshot(
            (*manager.snapshot()).clone(),
            &st.remote_overlay,
        );
        merged.rev = merged.rev.saturating_add(st.merge_rev_bump);
        Arc::new(merged)
    }

    pub(crate) fn subscribe(&self) -> Result<Latest> {
        let state = self.state.lock().unwrap();
        if state.stopped {
            return Err(PoolError::Busy);
        }
        if let Some(err) = state.error {
            return Err(err);
        }
        if state.manager.is_some()
            || state.boot_cfg.is_some()
            || !state.remote_overlay.nodes.is_empty()
        {
            Ok(self.snapshot_tx.subscribe())
        } else {
            Err(PoolError::NotFound)
        }
    }

    pub(crate) fn snapshot_or_empty(&self) -> Result<PoolSnapshot> {
        let state = self.state.lock().unwrap();
        if state.stopped {
            return Err(PoolError::Busy);
        }
        if let Some(err) = state.error {
            return Err(err);
        }
        if let Some(manager) = state.manager.as_ref() {
            let mut merged = crate::node::hub::merge_pool_snapshot(
                (*manager.snapshot()).clone(),
                &state.remote_overlay,
            );
            merged.rev = merged.rev.saturating_add(state.merge_rev_bump);
            Ok(merged)
        } else if state.boot_cfg.is_some() || !state.remote_overlay.nodes.is_empty() {
            Ok((**self.snapshot_tx.borrow()).clone())
        } else {
            Err(PoolError::NotFound)
        }
    }

    pub(crate) fn manager(&self) -> Result<Admission> {
        let state = self.state.lock().unwrap();
        if state.stopped {
            return Err(PoolError::Busy);
        }
        let manager = state
            .manager
            .clone()
            .ok_or(state.error.unwrap_or(PoolError::NotFound))?;
        Ok(Admission {
            manager,
            _request: self.requests.token(),
        })
    }

    pub(crate) fn reject_bare(&self, path: &Path) -> std::result::Result<(), String> {
        let path = resolved(path);
        if self.state.lock().unwrap().pooled(&path) {
            Err("Pooled working directory: start a session with a pooled workspace".into())
        } else {
            Ok(())
        }
    }

    /// Synchronously validate and register a pending rebind for `sid`'s bound pooled
    /// slot at `cwd` BEFORE dropping `SessionManager`'s lock.
    ///
    /// Returns `Ok(None)` when `sid` has no bound slot or already holds a live lease,
    /// `Ok(Some(handle))` when the caller should await `handle.complete().await`
    /// without holding any `SessionManager` lock, or `Err` if rebind cannot proceed.
    pub(crate) fn begin_rebind(
        self: &Arc<Self>,
        sid: &str,
        cwd: &Path,
    ) -> std::result::Result<Option<PendingRebindHandle>, String> {
        let path = resolved(cwd);
        let mut state = self.state.lock().unwrap();
        if !state.bindings.contains_key(sid) {
            return Ok(None);
        }
        match state.check(sid, &path, true) {
            Ok(_) => return Ok(None),
            Err(PoolError::StaleLease) => {}
            Err(e) => return Err(e.to_string()),
        }
        if state.stopped {
            return Err(PoolError::Busy.to_string());
        }
        let Some((slot_id, _)) = state.bindings.get(sid).cloned() else {
            return Err("Pooled working directory: start a session with a pooled workspace".into());
        };
        state.draining.retain(|_, writers| !writers.is_empty());
        if state.active.contains_key(&slot_id)
            || state.draining.contains_key(&slot_id)
            || state.pending_rebinds.values().any(|p| p.slot_id == slot_id)
        {
            return Err(PoolError::StaleLease.to_string());
        }
        let manager = state
            .manager
            .clone()
            .ok_or_else(|| PoolError::StaleLease.to_string())?;
        let matches_path = manager
            .snapshot()
            .repos
            .iter()
            .flat_map(|r| &r.slots)
            .any(|s| s.id == slot_id && resolved(&s.path) == path);
        if !matches_path {
            return Err(PoolError::StaleLease.to_string());
        }
        let start_epoch = state.close_epochs.get(sid).copied().unwrap_or(0);
        let rebind_id = state.next_op_id;
        state.next_op_id = state.next_op_id.wrapping_add(1);
        let (tx, rx) = watch::channel(None);
        state.pending_rebinds.insert(
            rebind_id,
            PendingRebind {
                sid: sid.to_owned(),
                slot_id: slot_id.clone(),
                rx,
            },
        );
        let admission = Admission {
            manager,
            _request: self.requests.token(),
        };
        Ok(Some(PendingRebindHandle {
            pool: self.clone(),
            sid: sid.to_owned(),
            slot_id,
            admission,
            rebind_id,
            start_epoch,
            tx: Some(tx),
        }))
    }

    #[cfg(test)]
    pub(crate) fn set_after_reacquire_hook(&self, hook: Option<AfterReacquireHook>) {
        self.state.lock().unwrap().after_reacquire_hook = hook;
    }

    /// No await between accepting the actor's grant and installing its supervisor.
    pub(crate) fn register(
        self: &Arc<Self>,
        sid: &str,
        grant: LeaseGrant,
        bound: bool,
    ) -> Result<LeaseGrant> {
        let mut state = self.state.lock().unwrap();
        self.register_locked(&mut state, sid, grant, bound, None)
    }

    fn register_locked(
        self: &Arc<Self>,
        state: &mut State,
        sid: &str,
        mut grant: LeaseGrant,
        bound: bool,
        rebind_tx: Option<SettlementTx>,
    ) -> Result<LeaseGrant> {
        let slot = grant.slot_id.clone();
        let lease = Arc::new(Lease {
            sid: sid.to_owned(),
            grant: grant.clone(),
            bound,
            writers: TaskTracker::new(),
            stop: CancellationToken::new(),
            unknown: AtomicBool::new(false),
        });
        let version = state.manager.as_ref().and_then(|manager| {
            manager
                .snapshot()
                .repos
                .iter()
                .flat_map(|r| &r.slots)
                .find(|s| s.id == slot)
                .map(|s| s.version)
        });
        state.active.insert(slot.clone(), lease.clone());
        let Some(version) = version.filter(|_| !state.stopped) else {
            drop(self.begin_close_with_extra(state, &lease, rebind_tx));
            return Err(PoolError::Busy);
        };
        if bound {
            state.bindings.insert(sid.to_owned(), (slot, version));
        } else {
            let alias = LeaseId(format!("cant_handle_{}", uuid::Uuid::new_v4().simple()));
            state
                .aliases
                .insert(slot, (sid.to_owned(), alias.clone(), grant.lease_id));
            grant.lease_id = alias;
        }
        if let Some(tx) = rebind_tx {
            let _ = tx.send(Some(Ok(())));
        }
        Ok(grant)
    }

    #[cfg(test)]
    pub(crate) async fn reset(
        &self,
        sessions: &crate::sessions::SessionManager,
        slot: SlotId,
        version: SlotVersion,
        confirmed: bool,
    ) -> Result<SlotSummary> {
        self.reset_detailed(sessions, slot, version, confirmed)
            .await
            .map_err(|e| e.code)
    }

    pub(crate) async fn reset_detailed(
        &self,
        sessions: &crate::sessions::SessionManager,
        slot: SlotId,
        version: SlotVersion,
        confirmed: bool,
    ) -> std::result::Result<SlotSummary, PoolFailure> {
        if !confirmed {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        let manager = self.manager()?;
        // Fence the generation *before* checking writers. Installing another
        // supervisor would require a new grant, invalidating the actor fence.
        let snapshot = manager.snapshot();
        let current = snapshot
            .repos
            .iter()
            .flat_map(|r| &r.slots)
            .find(|s| s.id == slot)
            .ok_or(PoolError::NotFound)?;
        if current.busy {
            return Err(PoolFailure::new(PoolError::Busy));
        }
        if current.version != version
            || !matches!(
                current.state,
                SlotState::Dirty { .. } | SlotState::ReadyToLand { .. }
            )
        {
            return Err(PoolFailure::new(PoolError::Changed));
        }
        let bindings: Vec<_> = {
            let mut state = self.state.lock().unwrap();
            state.draining.retain(|_, writers| !writers.is_empty());
            if state.active.contains_key(&slot) || state.draining.contains_key(&slot) {
                return Err(PoolFailure::new(PoolError::Busy));
            }
            state
                .bindings
                .iter()
                .filter(|(_, (id, _))| id == &slot)
                .map(|(sid, _)| sid.clone())
                .collect()
        };
        // Historical bindings prevent stale wakes permanently. Only *live*
        // sessions veto recovery. Never nest runtime and session locks.
        if bindings
            .iter()
            .any(|sid| sessions.live_summary(sid).is_some())
        {
            return Err(PoolFailure::new(PoolError::Busy));
        }
        let updated = manager.reset_detailed(slot, version, confirmed).await?;
        self.prune_idle_alias(&updated);
        Ok(updated)
    }

    pub(crate) fn prune_idle_alias(&self, slot: &SlotSummary) {
        if !matches!(slot.state, SlotState::Idle) {
            return;
        }
        let mut state = self.state.lock().unwrap();
        // A subsequent grant may already have installed a different alias.
        if state.manager.as_ref().is_some_and(|m| {
            m.snapshot()
                .repos
                .iter()
                .flat_map(|r| &r.slots)
                .any(|s| s.id == slot.id && s.version == slot.version)
        }) {
            state.aliases.remove(&slot.id);
        }
    }

    pub(crate) fn credential(&self, sid: &str, slot: &SlotId, alias: &LeaseId) -> Result<LeaseId> {
        self.state
            .lock()
            .unwrap()
            .aliases
            .get(slot)
            .filter(|(owner, id, _)| owner == sid && id == alias)
            .map(|(_, _, raw)| raw.clone())
            .ok_or(PoolError::StaleLease)
    }

    pub(crate) fn writer(
        &self,
        sid: &str,
        cwd: &Path,
        bound: bool,
        env: &mut BTreeMap<String, String>,
    ) -> Result<Writer> {
        let path = resolved(cwd);
        let state = self.state.lock().unwrap();
        let Some(lease) = state.check(sid, &path, bound)? else {
            // A child of a bound driver may still write back via argv or its
            // environment after changing cwd. Keep its lifetime, not its wrapper.
            if let Some((id, _)) = state.bindings.get(sid) {
                let origin = state
                    .active
                    .get(id)
                    .filter(|l| l.bound && l.sid == sid && !l.stop.is_cancelled())
                    .ok_or(PoolError::StaleLease)?;
                return Ok(Writer(Some((origin.clone(), origin.writers.token()))));
            }
            return Ok(Writer::default());
        };
        let writer = Writer(Some((lease.clone(), lease.writers.token())));
        let mode = state.mode;
        drop(state);
        env.extend(slot_sccache(mode, &[env]).1);
        Ok(writer)
    }

    pub(crate) fn command(
        &self,
        sid: &str,
        cwd: &Path,
        env: &mut BTreeMap<String, String>,
    ) -> std::result::Result<Writer, CapabilityError> {
        self.writer(sid, cwd, false, env)
            .map_err(|e| CapabilityError::exec("WorkspaceError", e.to_string()))
    }

    /// Atomic replacement mutates the directory entry, not a final symlink.
    /// Canonicalize the nearest existing parent before queuing the blocking
    /// write, including paths that create intermediate directories.
    pub(crate) fn file_target(
        &self,
        sid: &str,
        target: &Path,
    ) -> std::result::Result<(PathBuf, Writer), CapabilityError> {
        let error = |e: std::io::Error| CapabilityError::exec("FileWriteError", e.to_string());
        let target = std::path::absolute(target).map_err(error)?;
        let mut parent = target
            .parent()
            .ok_or_else(|| CapabilityError::exec("FileWriteError", "Expected file path"))?;
        let target = loop {
            match parent.canonicalize() {
                Ok(base) => {
                    let tail = target.strip_prefix(parent).unwrap();
                    if tail
                        .components()
                        .any(|p| !matches!(p, std::path::Component::Normal(_)))
                    {
                        return Err(CapabilityError::exec(
                            "FileWriteError",
                            "Ambiguous mutation path",
                        ));
                    }
                    break base.join(tail);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && !parent.is_symlink() => {
                    parent = parent.parent().ok_or_else(|| error(e))?;
                }
                Err(e) => return Err(error(e)),
            }
        };
        let state = self.state.lock().unwrap();
        let lease = state
            .check(sid, &target, false)
            .map_err(|e| CapabilityError::exec("WorkspaceError", e.to_string()))?;
        let writer = Writer(lease.map(|l| (l.clone(), l.writers.token())));
        Ok((target, writer))
    }

    pub(crate) fn guard_repl(&self, sid: &str, cwd: &Path) -> std::result::Result<Writer, String> {
        let path = resolved(cwd);
        let state = self.state.lock().unwrap();
        let lease = state.check(sid, &path, true).map_err(|e| e.to_string())?;
        Ok(Writer(
            lease.map(|lease| (lease.clone(), lease.writers.token())),
        ))
    }

    pub(crate) fn janet_lease(
        &self,
        writer: &Writer,
        sid: &str,
        cwd: &Path,
    ) -> Result<Option<(SlotId, SlotVersion, CancellationToken)>> {
        let path = resolved(cwd);
        let state = self.state.lock().unwrap();
        match (state.check(sid, &path, true)?, &writer.0) {
            (None, None) => Ok(None),
            (Some(active), Some((lease, _))) if Arc::ptr_eq(active, lease) => {
                let (id, version) = state.bindings.get(sid).ok_or(PoolError::StaleLease)?;
                Ok(Some((id.clone(), *version, lease.stop.child_token())))
            }
            _ => Err(PoolError::StaleLease),
        }
    }

    pub(crate) fn is_bound(&self, sid: &str) -> bool {
        self.state.lock().unwrap().bindings.contains_key(sid)
    }

    pub(crate) fn has_workspace_lease(&self, sid: &str) -> bool {
        let state = self.state.lock().unwrap();
        state.bindings.contains_key(sid)
            || state.active.values().any(|lease| lease.sid == sid)
            || state.closing.values().any(|(owner, _)| owner == sid)
            || state.pending_rebinds.values().any(|p| p.sid == sid)
    }

    /// Return the canonical source repository path for a session bound to a pooled slot.
    pub(crate) fn bound_repo(&self, sid: &str) -> Option<PathBuf> {
        let state = self.state.lock().unwrap();
        let (slot_id, _) = state.bindings.get(sid)?;
        let snapshot = state.manager.as_ref()?.snapshot();
        snapshot
            .repos
            .iter()
            .find(|repo| repo.slots.iter().any(|slot| slot.id == *slot_id))
            .map(|repo| PathBuf::from(&repo.repo))
    }

    /// If `path` is inside an active/known pooled slot checkout, return that slot's source repo.
    pub(crate) fn repo_for_slot_path(&self, path: &Path) -> Option<PathBuf> {
        let target = resolved(path);
        let state = self.state.lock().unwrap();
        let snapshot = state.manager.as_ref()?.snapshot();
        snapshot
            .repos
            .iter()
            .find(|repo| {
                repo.slots
                    .iter()
                    .any(|slot| target.starts_with(resolved(Path::new(&slot.path))))
            })
            .map(|repo| PathBuf::from(&repo.repo))
    }

    /// If `path` is inside a known pooled slot checkout, return that slot's canonical checkout root.
    pub(crate) fn slot_root_for_path(&self, path: &Path) -> Option<PathBuf> {
        let target = resolved(path);
        let state = self.state.lock().unwrap();
        let snapshot = state.manager.as_ref()?.snapshot();
        snapshot
            .repos
            .iter()
            .flat_map(|repo| &repo.slots)
            .map(|slot| resolved(Path::new(&slot.path)))
            .filter(|slot_root| target.starts_with(slot_root))
            .max_by_key(|slot_root| slot_root.as_os_str().len())
    }

    fn begin_close(
        self: &Arc<Self>,
        state: &mut State,
        lease: &Arc<Lease>,
    ) -> tokio::task::JoinHandle<Result<SlotSummary>> {
        self.begin_close_with_extra(state, lease, None)
    }

    fn begin_close_with_extra(
        self: &Arc<Self>,
        state: &mut State,
        lease: &Arc<Lease>,
        extra_tx: Option<SettlementTx>,
    ) -> tokio::task::JoinHandle<Result<SlotSummary>> {
        lease.stop.cancel();
        lease.writers.close();
        let (tx, rx) = watch::channel(None);
        let close_id = state.next_op_id;
        state.next_op_id = state.next_op_id.wrapping_add(1);
        state.closing.insert(close_id, (lease.sid.clone(), rx));
        let lease = lease.clone();
        let pool = self.clone();
        self.releases.spawn(async move {
            let settle = SettleGuard {
                pool: pool.clone(),
                close_id,
                tx,
                extra_tx,
                outcome: None,
            };
            let result: Result<SlotSummary> = async {
                let drained = tokio::time::timeout(Duration::from_secs(10), async {
                    lease.writers.wait().await;
                    if lease.bound {
                        if let Some(mgr) = pool.repl.get().and_then(Weak::upgrade) {
                            mgr.drain_session(&lease.sid).await;
                        }
                    }
                })
                .await
                .is_ok();
                let status = if drained && !lease.unknown.load(Ordering::Acquire) {
                    WriterStatus::Quiescent
                } else {
                    WriterStatus::Unverified
                };
                let slot = &lease.grant.slot_id;
                // Remove only this generation, before the actor can grant a replacement.
                let manager = {
                    let mut state = pool.state.lock().unwrap();
                    state.active.remove(slot);
                    if !lease.writers.is_empty() {
                        state.draining.insert(slot.clone(), lease.writers.clone());
                    }
                    state.manager.clone().ok_or(PoolError::Busy)?
                };
                let slot = manager
                    .release(slot.clone(), lease.grant.lease_id.clone(), status)
                    .await?;
                pool.prune_idle_alias(&slot);
                Ok(slot)
            }
            .await;
            match &result {
                Ok(_) => settle.finish(Ok(())),
                Err(error) => {
                    eprintln!("[cantd] workspace release failed: {error}");
                    settle.finish(Err(error.to_string()));
                }
            }
            result
        })
    }

    pub(crate) async fn release(
        self: &Arc<Self>,
        sid: &str,
        slot: &SlotId,
        alias: &LeaseId,
    ) -> Result<SlotSummary> {
        let raw = self.credential(sid, slot, alias)?;
        let task = {
            let mut state = self.state.lock().unwrap();
            let lease = state
                .active
                .get(slot)
                .filter(|l| !l.bound && !l.stop.is_cancelled() && l.grant.lease_id == raw)
                .cloned()
                .ok_or(PoolError::StaleLease)?;
            self.begin_close(&mut state, &lease)
        };
        task.await.map_err(|_| PoolError::RecoveryRequired)?
    }

    pub(crate) fn undelivered(self: &Arc<Self>, sid: &str, grant: LeaseGrant) {
        if grant.expires_at_ms.is_some() {
            if let Ok(manager) = self.manager() {
                self.releases.spawn(async move {
                    let _ = manager
                        .release(grant.slot_id, grant.lease_id, WriterStatus::Quiescent)
                        .await;
                });
            }
        } else if let Ok(raw) = self.credential(sid, &grant.slot_id, &grant.lease_id) {
            let mut state = self.state.lock().unwrap();
            if let Some(lease) = state
                .active
                .get(&grant.slot_id)
                .filter(|l| l.grant.lease_id == raw && !l.stop.is_cancelled())
                .cloned()
            {
                drop(self.begin_close(&mut state, &lease));
            }
        }
    }

    pub(crate) fn close_session(self: &Arc<Self>, sid: &str) {
        drop(self.close_session_waiters(sid));
    }

    /// Initiate release for all leases owned by `sid` — both bound session workspaces
    /// (`bound = true`) and standalone `workspaces/acquire` leases (`bound = false`) —
    /// advance `sid`'s close epoch to fence any concurrent `reacquire`/`rebind`, and
    /// return settlement waiters covering newly initiated closes, already in-flight
    /// closes, and pending rebind rollbacks.
    ///
    /// Returns an empty `Vec` (zero wait) when `sid` owns no active, closing, or
    /// pending-rebind leases.
    pub(crate) fn close_session_waiters(self: &Arc<Self>, sid: &str) -> Vec<SettlementRx> {
        let mut state = self.state.lock().unwrap();
        *state.close_epochs.entry(sid.to_owned()).or_insert(0) += 1;
        state.aliases.retain(|_, (owner, _, _)| owner != sid);
        let to_close: Vec<Arc<Lease>> = state
            .active
            .values()
            .filter(|l| l.sid == sid && !l.stop.is_cancelled())
            .cloned()
            .collect();
        for lease in &to_close {
            drop(self.begin_close(&mut state, lease));
        }
        let mut waiters: Vec<SettlementRx> = state
            .closing
            .values()
            .filter(|(owner, _)| owner == sid)
            .map(|(_, rx)| rx.clone())
            .collect();
        waiters.extend(
            state
                .pending_rebinds
                .values()
                .filter(|p| p.sid == sid)
                .map(|p| p.rx.clone()),
        );
        waiters
    }

    pub(crate) async fn wait_settled(
        waiters: Vec<SettlementRx>,
        timeout: Duration,
    ) -> SettlementOutcome {
        if waiters.is_empty() {
            return Ok(());
        }
        let waited = tokio::time::timeout(timeout, async move {
            let mut first_err: Option<String> = None;
            for mut rx in waiters {
                let outcome = rx
                    .wait_for(|v| v.is_some())
                    .await
                    .map(|v| v.clone().unwrap())
                    .unwrap_or_else(|_| {
                        Err("pooled workspace release task ended unexpectedly".into())
                    });
                if let Err(err) = outcome {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
            first_err
        })
        .await;
        match waited {
            Ok(None) => Ok(()),
            Ok(Some(err)) => Err(format!(
                "Session stopped, but pooled workspace release failed: {err}"
            )),
            Err(_) => Err(
                "Session stopped, but timed out waiting for pooled workspace release to settle (cleanup continues in background)".into(),
            ),
        }
    }

    // Fence new writers without signalling the process groups still owned by
    // session supervisors. Those get their own EOF window first.
    pub(crate) fn stop_admission(&self) {
        self.state.lock().unwrap().stopped = true;
    }

    pub(crate) fn revoke_active(self: &Arc<Self>) {
        let mut state = self.state.lock().unwrap();
        let to_close: Vec<Arc<Lease>> = state
            .active
            .values()
            .filter(|l| !l.stop.is_cancelled())
            .cloned()
            .collect();
        for lease in &to_close {
            drop(self.begin_close(&mut state, lease));
        }
    }

    pub(crate) async fn shutdown(&self) -> Result<()> {
        // An in-flight acquire can still schedule its rollback. Drain it first.
        self.requests.close();
        self.requests.wait().await;
        self.releases.close();
        self.releases.wait().await;
        let manager = self.state.lock().unwrap().manager.take();
        if let Some(pool) = manager {
            pool.shutdown().await?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Writer(Option<(Arc<Lease>, TaskTrackerToken)>);

/// A supervised child has one owner. Cancellation can request a kill, never
/// signal a remembered numeric pid. The owner observes exit with WNOWAIT so
/// the leader pins the PGID until after the last signal to its descendants.
pub(crate) enum GroupChild {
    Direct(Option<tokio::process::Child>),
    Supervised {
        cancel: CancellationToken,
        task: tokio::task::JoinHandle<std::io::Result<std::process::ExitStatus>>,
    },
    Done(std::process::ExitStatus),
}

impl From<tokio::process::Child> for GroupChild {
    fn from(child: tokio::process::Child) -> Self {
        Self::Direct(Some(child))
    }
}

impl GroupChild {
    pub(crate) fn supervise(&mut self, writer: &Writer) {
        if writer.0.is_some() {
            self.supervise_group(writer, None);
        }
    }

    /// Drivers need group ownership even outside a workspace. The daemon
    /// tracks this owner separately: aborting run_session requests a kill,
    /// but must never abort the task responsible for signaling and reaping.
    pub(crate) fn supervise_group(&mut self, writer: &Writer, owner: Option<TaskTrackerToken>) {
        let Self::Direct(raw) = self else {
            return;
        };
        let Some(mut child) = raw.take() else {
            return;
        };
        let tracked = writer.0.clone();
        let cancel = tracked
            .as_ref()
            .map(|(lease, _)| lease.stop.child_token())
            .unwrap_or_default();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let _owner = owner;
            let pid = child.id().expect("new child") as i32;
            let observed = tokio::select! {
                _ = stop.cancelled() => Ok(()),
                exit = observe_exit(pid) => exit,
            };
            if let Err(error) = observed {
                if let Some((lease, _)) = &tracked {
                    lease.unknown.store(true, Ordering::Release);
                }
                return Err(error);
            }
            // No code has awaited child.wait() yet. After this point only
            // existence probes (signal 0) may use the numeric group ID.
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
            let result = child.wait().await;
            let Some((lease, _writer)) = tracked else {
                return result;
            };
            for _ in 0..100 {
                if unsafe { libc::kill(-pid, 0) } == -1
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
                    && result.is_ok()
                {
                    return result;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            lease.unknown.store(true, Ordering::Release);
            result
        });
        *self = Self::Supervised { cancel, task };
    }

    pub(crate) fn start_kill(&self) {
        match self {
            Self::Direct(Some(child)) => {
                if let Some(pid) = child.id() {
                    unsafe {
                        libc::kill(-(pid as i32), libc::SIGKILL);
                    }
                }
            }
            Self::Supervised { cancel, .. } => cancel.cancel(),
            _ => (),
        }
    }

    pub(crate) async fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let status = match self {
            Self::Direct(Some(child)) => child.wait().await?,
            Self::Direct(None) => return Err(std::io::Error::other("child unavailable")),
            Self::Supervised { task, .. } => {
                let result = task.await;
                *self = Self::Direct(None);
                result.map_err(std::io::Error::other)??
            }
            Self::Done(status) => return Ok(*status),
        };
        *self = Self::Done(status);
        Ok(status)
    }
}

impl Drop for GroupChild {
    fn drop(&mut self) {
        self.start_kill();
    }
}

async fn observe_exit(pid: i32) -> std::io::Result<()> {
    use rustix::process::{waitid, Pid, WaitIdOptions as Flags};
    let pid = Pid::from_raw(pid).unwrap();
    let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::child())?;
    loop {
        match waitid(
            rustix::process::WaitId::Pid(pid),
            Flags::EXITED | Flags::NOHANG | Flags::NOWAIT,
        ) {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {
                signal.recv().await;
            }
            Err(rustix::io::Errno::INTR) => continue,
            Err(e) => return Err(e.into()),
        }
    }
}

pub(super) fn has_credential(text: &str) -> bool {
    text.contains("cant_lease_") || text.contains("cant_handle_")
}

pub fn redact(text: String) -> String {
    static PATTERN: OnceLock<regex::Regex> = OnceLock::new();
    if !has_credential(&text) {
        return text;
    }
    PATTERN
        .get_or_init(|| regex::Regex::new("cant_(lease|handle)_[a-zA-Z0-9_-]+").unwrap())
        .replace_all(&text, "[redacted]")
        .into_owned()
}
