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

#[derive(Default)]
pub(crate) struct PoolRuntime {
    state: Mutex<State>,
    requests: TaskTracker,
    releases: TaskTracker,
    repl: OnceLock<Weak<ReplManager>>,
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
    bindings: HashMap<String, (SlotId, SlotVersion)>,
    active: HashMap<SlotId, Arc<Lease>>,
    // A timed-out drain can leave writer tokens alive after quarantine.
    draining: HashMap<SlotId, TaskTracker>,
    aliases: HashMap<SlotId, (String, LeaseId, LeaseId)>,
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
        }
        let start = async {
            let settings = cfg.pool_settings()?;
            if settings.config.repos.is_empty() {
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
            WorkspacePoolManager::start(store.clone(), settings, backend)
                .await
                .map(Some)
        }
        .await;
        match start {
            Ok(manager) => {
                self.state.lock().unwrap().manager = manager;
            }
            Err(e) => {
                self.state.lock().unwrap().error = Some(e);
                eprintln!("[cantd] workspace pool disabled: {e}");
            }
        }
        Ok(())
    }

    pub(crate) fn subscribe(&self) -> Result<Latest> {
        let state = self.state.lock().unwrap();
        if state.stopped {
            return Err(PoolError::Busy);
        }
        state
            .manager
            .as_ref()
            .map(WorkspacePoolManager::subscribe)
            .ok_or(state.error.unwrap_or(PoolError::NotFound))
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
            Err("Pooled working directory: use pooled sessions/start instead".into())
        } else {
            Ok(())
        }
    }

    pub(crate) fn needs_rebind(&self, sid: &str, cwd: &Path) -> bool {
        let path = resolved(cwd);
        let state = self.state.lock().unwrap();
        state.bindings.contains_key(sid) && state.check(sid, &path, true).is_err()
    }

    /// Re-lease and rebind `sid`'s own pooled slot at `cwd` when its in-memory
    /// lease was lost (e.g. across daemon restart). Returns `Ok(true)` if this
    /// call freshly reacquired and registered the slot, `Ok(false)` if `cwd` is
    /// non-pooled or already actively bound to `sid`, or `Err` if `cwd` is a
    /// bare, foreign, reused, busy, or quarantined pooled path.
    pub(crate) async fn rebind_session_slot(
        self: &Arc<Self>,
        sid: &str,
        cwd: &Path,
    ) -> std::result::Result<bool, String> {
        let path = resolved(cwd);
        let (manager, slot_id) = {
            let mut state = self.state.lock().unwrap();
            match state.check(sid, &path, true) {
                Ok(_) => return Ok(false),
                Err(PoolError::StaleLease) => {}
                Err(e) => return Err(e.to_string()),
            }
            if state.stopped {
                return Err(PoolError::Busy.to_string());
            }
            let Some((slot_id, _)) = state.bindings.get(sid).cloned() else {
                return Err("Pooled working directory: use pooled sessions/start instead".into());
            };
            state.draining.retain(|_, writers| !writers.is_empty());
            if state.active.contains_key(&slot_id) || state.draining.contains_key(&slot_id) {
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
            let admission = Admission {
                manager,
                _request: self.requests.token(),
            };
            (admission, slot_id)
        };
        let grant = manager
            .reacquire(slot_id, sid.to_owned())
            .await
            .map_err(|e| e.to_string())?;
        self.register(sid, grant, true).map_err(|e| e.to_string())?;
        Ok(true)
    }

    /// No await between accepting the actor's grant and installing its supervisor.
    pub(crate) fn register(
        self: &Arc<Self>,
        sid: &str,
        mut grant: LeaseGrant,
        bound: bool,
    ) -> Result<LeaseGrant> {
        let mut state = self.state.lock().unwrap();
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
            drop(self.begin_close(&lease));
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
        Ok(grant)
    }

    pub(crate) async fn reset(
        &self,
        sessions: &crate::sessions::SessionManager,
        slot: SlotId,
        version: SlotVersion,
        confirmed: bool,
    ) -> Result<SlotSummary> {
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
            return Err(PoolError::Busy);
        }
        if current.version != version || !matches!(current.state, SlotState::Dirty { .. }) {
            return Err(PoolError::Changed);
        }
        let bindings: Vec<_> = {
            let mut state = self.state.lock().unwrap();
            state.draining.retain(|_, writers| !writers.is_empty());
            if state.active.contains_key(&slot) || state.draining.contains_key(&slot) {
                return Err(PoolError::Busy);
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
            return Err(PoolError::Busy);
        }
        let updated = manager.reset(slot, version, confirmed).await?;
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

    pub(crate) fn is_bound(&self, sid: &str) -> bool {
        self.state.lock().unwrap().bindings.contains_key(sid)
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
        lease: &Arc<Lease>,
    ) -> tokio::task::JoinHandle<Result<SlotSummary>> {
        lease.stop.cancel();
        lease.writers.close();
        let lease = lease.clone();
        let pool = self.clone();
        self.releases.spawn(async move {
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
            let result = manager
                .release(slot.clone(), lease.grant.lease_id.clone(), status)
                .await;
            match &result {
                Ok(slot) => pool.prune_idle_alias(slot),
                Err(error) => eprintln!("[cantd] workspace release failed: {error}"),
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
            let state = self.state.lock().unwrap();
            let lease = state
                .active
                .get(slot)
                .filter(|l| !l.bound && !l.stop.is_cancelled() && l.grant.lease_id == raw)
                .ok_or(PoolError::StaleLease)?;
            self.begin_close(lease)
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
            let state = self.state.lock().unwrap();
            if let Some(lease) = state
                .active
                .get(&grant.slot_id)
                .filter(|l| l.grant.lease_id == raw && !l.stop.is_cancelled())
            {
                drop(self.begin_close(lease));
            }
        }
    }

    pub(crate) fn close_session(self: &Arc<Self>, sid: &str) {
        let mut state = self.state.lock().unwrap();
        state.aliases.retain(|_, (owner, _, _)| owner != sid);
        for lease in state
            .active
            .values()
            .filter(|l| l.sid == sid && !l.stop.is_cancelled())
        {
            drop(self.begin_close(lease));
        }
    }

    // Fence new writers without signalling the process groups still owned by
    // session supervisors. Those get their own EOF window first.
    pub(crate) fn stop_admission(&self) {
        self.state.lock().unwrap().stopped = true;
    }

    pub(crate) fn revoke_active(self: &Arc<Self>) {
        let state = self.state.lock().unwrap();
        for lease in state.active.values().filter(|l| !l.stop.is_cancelled()) {
            drop(self.begin_close(lease));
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
