//! Private checkpoint lifecycle. A live runner and the cursor returned for
//! that precise attempt move together. No retry after a dispatch fence.
mod admission;
mod rotation;
#[cfg(test)]
mod tests;

pub(super) use admission::{Intent, Pending};

use super::*;
use crate::{
    config::ReplBudgets,
    executor::{
        checkpoint::{Snapshot as CheckpointSnapshot, SnapshotOutcome},
        ExecutionOutput, PreparedRun,
    },
    language::{CheckpointSpec, DurabilitySupport},
    sessions::JanetObservation,
    store::checkpoints::{Cursor, Flight, Outcome, ResumeMeta, Save, ScopeGuard},
};
use cant_protocol::runner::{
    checkpoint::{Frontier, Issue, MountId},
    CheckpointMode,
};
use tokio_util::task::AbortOnDropHandle;

pub(super) const STALE: &str = "REPL workspace expired; check the current attachment.";
const LOST: &str = "REPL workspace unavailable. External effects may remain. Nothing was replayed. Reset explicitly with op=\"reset\" to start a fresh workspace.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LiveOnlyReason {
    LimitBytes {
        limit_bytes: u64,
        approx_bytes: u64,
        top_bindings: Vec<(String, u64)>,
    },
    LimitNodes {
        limit_nodes: u64,
        top_bindings: Vec<(String, u64)>,
    },
    LimitSlots {
        limit_slots: u64,
        top_bindings: Vec<(String, u64)>,
    },
    LimitDepth {
        binding: Option<String>,
        limit_depth: u64,
    },
    LimitDefsOrEnvs {
        kind: String,
        limit: u64,
    },
    Unsupported {
        binding: Option<String>,
        detail: String,
    },
    GlobalQuota {
        used_bytes: u64,
        cap_bytes: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LiveOnlyKey {
    LimitBytes(u64, Vec<String>),
    LimitNodes(u64, Vec<String>),
    LimitSlots(u64, Vec<String>),
    LimitDepth(Option<String>, u64),
    LimitDefsOrEnvs(String, u64),
    Unsupported(Option<String>, String),
    GlobalQuota(u64),
}

impl From<Issue> for LiveOnlyReason {
    fn from(issue: Issue) -> Self {
        match issue {
            Issue::LimitBytes {
                limit_bytes,
                approx_bytes,
                top_bindings,
            } => Self::LimitBytes {
                limit_bytes,
                approx_bytes,
                top_bindings,
            },
            Issue::LimitNodes {
                limit_nodes,
                top_bindings,
            } => Self::LimitNodes {
                limit_nodes,
                top_bindings,
            },
            Issue::LimitSlots {
                limit_slots,
                top_bindings,
            } => Self::LimitSlots {
                limit_slots,
                top_bindings,
            },
            Issue::LimitDepth {
                binding,
                limit_depth,
            } => Self::LimitDepth {
                binding,
                limit_depth,
            },
            Issue::LimitDefsOrEnvs { kind, limit } => Self::LimitDefsOrEnvs { kind, limit },
            Issue::Unsupported { binding, detail } => Self::Unsupported { binding, detail },
        }
    }
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.1} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_top_bindings(top: &[(String, u64)]) -> String {
    top.iter()
        .take(3)
        .map(|(name, bytes)| format!("`{name}` (~{})", format_bytes(*bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

impl LiveOnlyReason {
    fn key(&self) -> LiveOnlyKey {
        match self {
            Self::LimitBytes {
                limit_bytes,
                top_bindings,
                ..
            } => LiveOnlyKey::LimitBytes(
                *limit_bytes,
                top_bindings.iter().map(|(n, _)| n.clone()).collect(),
            ),
            Self::LimitNodes {
                limit_nodes,
                top_bindings,
            } => LiveOnlyKey::LimitNodes(
                *limit_nodes,
                top_bindings.iter().map(|(n, _)| n.clone()).collect(),
            ),
            Self::LimitSlots {
                limit_slots,
                top_bindings,
            } => LiveOnlyKey::LimitSlots(
                *limit_slots,
                top_bindings.iter().map(|(n, _)| n.clone()).collect(),
            ),
            Self::LimitDepth {
                binding,
                limit_depth,
            } => LiveOnlyKey::LimitDepth(binding.clone(), *limit_depth),
            Self::LimitDefsOrEnvs { kind, limit } => {
                LiveOnlyKey::LimitDefsOrEnvs(kind.clone(), *limit)
            }
            Self::Unsupported { binding, detail } => {
                LiveOnlyKey::Unsupported(binding.clone(), detail.clone())
            }
            Self::GlobalQuota { cap_bytes, .. } => LiveOnlyKey::GlobalQuota(*cap_bytes),
        }
    }

    fn format_warning(&self, spec: CheckpointSpec) -> String {
        match self {
            Self::LimitBytes {
                limit_bytes,
                approx_bytes,
                top_bindings,
            } => {
                let mut msg = format!(
                    "Warning: this workspace is live only (snapshot size ~{} exceeds {} limit). Its latest state cannot survive worker exit.",
                    format_bytes(*approx_bytes),
                    format_bytes(*limit_bytes),
                );
                if !top_bindings.is_empty() {
                    msg.push_str(&format!(" Largest bindings: {}.", format_top_bindings(top_bindings)));
                    msg.push_str(&format!(
                        " Clear large bindings to restore durability, e.g. `{}`.",
                        spec.format_drop_hint(&top_bindings[0].0)
                    ));
                } else {
                    msg.push_str(" Clear large bindings to restore durability.");
                }
                msg
            }
            Self::LimitNodes {
                limit_nodes,
                top_bindings,
            } => {
                let mut msg = format!(
                    "Warning: this workspace is live only (graph node count exceeds {limit_nodes} limit). Its latest state cannot survive worker exit."
                );
                if !top_bindings.is_empty() {
                    msg.push_str(&format!(" Largest bindings: {}.", format_top_bindings(top_bindings)));
                    msg.push_str(&format!(
                        " Clear large bindings to restore durability, e.g. `{}`.",
                        spec.format_drop_hint(&top_bindings[0].0)
                    ));
                } else {
                    msg.push_str(" Clear large bindings to restore durability.");
                }
                msg
            }
            Self::LimitSlots {
                limit_slots,
                top_bindings,
            } => {
                let mut msg = format!(
                    "Warning: this workspace is live only (dictionary slot count exceeds {limit_slots} limit). Its latest state cannot survive worker exit."
                );
                if !top_bindings.is_empty() {
                    msg.push_str(&format!(" Largest bindings: {}.", format_top_bindings(top_bindings)));
                    msg.push_str(&format!(
                        " Clear large bindings to restore durability, e.g. `{}`.",
                        spec.format_drop_hint(&top_bindings[0].0)
                    ));
                } else {
                    msg.push_str(" Clear large bindings to restore durability.");
                }
                msg
            }
            Self::LimitDepth {
                binding,
                limit_depth,
            } => match binding {
                Some(name) => format!(
                    "Warning: this workspace is live only (nesting depth in `{name}` exceeds {limit_depth} limit). Its latest state cannot survive worker exit. Flatten or clear it to restore durability, e.g. `{}`."
                    , spec.format_drop_hint(name)
                ),
                None => format!(
                    "Warning: this workspace is live only (nesting depth exceeds {limit_depth} limit). Its latest state cannot survive worker exit. Flatten deeply nested bindings to restore durability."
                ),
            },
            Self::LimitDefsOrEnvs { kind, limit } => format!(
                "Warning: this workspace is live only (closure {kind} count exceeds {limit} limit). Its latest state cannot survive worker exit. Clear unused functions or closures to restore durability."
            ),
            Self::Unsupported { binding, detail } => match binding {
                Some(name) => format!(
                    "Warning: this workspace is live only (unsupported value in `{name}`: {detail}). Its latest state cannot survive worker exit. Clear or replace it to restore durability, e.g. `{}`."
                    , spec.format_drop_hint(name)
                ),
                None => format!(
                    "Warning: this workspace is live only (unsupported value: {detail}). Its latest state cannot survive worker exit. Clear or replace it to restore durability."
                ),
            },
            Self::GlobalQuota {
                used_bytes,
                cap_bytes,
            } => format!(
                "Warning: this workspace is live only (global checkpoint quota reached: {} / {}). Its latest state cannot survive worker exit. Close unused workspaces or clear large bindings to free space.",
                format_bytes(*used_bytes),
                format_bytes(*cap_bytes),
            ),
        }
    }
}

enum DurabilityNotice {
    EnteredLiveOnly(LiveOnlyReason),
    Restored,
    Evicted(String),
}

/// Diagnostic snapshot of a durable workspace's checkpoint lifecycle.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkspaceCheckpointStats {
    pub alive: bool,
    pub deferred: bool,
    pub cold: bool,
    pub live_only: bool,
    pub lost: bool,
    pub checkpoint_saves: u64,
    pub approx_bytes: Option<u64>,
}

struct CancelOnDrop(tokio_util::sync::CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct DeferredState {
    flight: Flight,
    frontier: Frontier,
    mounts: MountId,
    meta: ResumeMeta,
    live_only: Option<LiveOnlyReason>,
    token: u64,
    _cancel: CancelOnDrop,
}

/// The session supervisor must not keep the manager or its own workspaces alive.
#[derive(Default)]
pub(crate) struct ManagedWorkspaces(std::sync::Weak<Slots>);

impl ManagedWorkspaces {
    /// Revoking a process launch also retires its REPL epoch. A deferred save
    /// still owns an open flight, and live-only bindings cannot survive retirement.
    /// Fence new admissions before releasing the workspace (or empty slot map).
    pub(crate) async fn retire_when_saved(
        &self,
        sid: &str,
        launch: &tokio_util::sync::CancellationToken,
        retire: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
        let slots = self.0.upgrade().ok_or("REPL manager unavailable")?;
        let mut ws = {
            let map = slots.lock().await;
            let mut owned = map.values().filter(|slot| {
                slot.watch.as_ref().is_some_and(|w| {
                    w.scope.scope().owner.as_deref() == Some(sid) && !w.scope.is_revoked()
                })
            });
            let Some(slot) = owned.next() else {
                return retire();
            };
            if owned.next().is_some() {
                return Err("Multiple active REPL workspaces; cannot safely restart".into());
            }
            slot.workspace
                .clone()
                .try_lock_owned()
                .map_err(|_| "REPL busy; review again")?
        };
        // A reset during preflight could have installed a new workspace for
        // the same SID. Do not force a save on behalf of the wrong launch.
        if launch.is_cancelled() {
            return Err(STALE.into());
        }
        // No slot-map or session lock spans checkpoint I/O. The bounce ticket
        // itself protects this flush from a concurrent graceful daemon drain.
        if ws.durable.as_ref().is_some_and(Durable::is_deferred) && !ws.flush_deferred().await {
            return Err("Unable to save REPL checkpoint".into());
        }
        let durable = ws.durable.as_ref().ok_or(STALE)?;
        if durable.lost() || durable.is_live_only() {
            return Err("REPL state cannot be restored; leaving agent running".into());
        }
        if durable.scope.is_revoked() {
            return Err(STALE.into());
        }
        retire()
    }
}

pub(super) struct Durable {
    pub scope: ScopeGuard,
    phase: Phase,
    pub(super) version: u64,
    restored: bool,
    failure: Option<String>,
    announced_live_only: Option<LiveOnlyReason>,
    pending_notice: Option<DurabilityNotice>,
    approx_bytes: Option<u64>,
    deferred_seq: u64,
    checkpoint_saves: u64,
}

enum Phase {
    Cold(Option<(Frontier, MountId)>),
    /// Intentionally reaped clean idle worker; keeps `workspace_id` and transparently
    /// cold-restores on the next op (including `ReplTarget::Attached`).
    Reaped {
        frontier: Frontier,
        mounts: MountId,
    },
    Idle {
        cursor: Cursor,
        frontier: Frontier,
        mounts: MountId,
        live_only: Option<LiveOnlyReason>,
    },
    /// DB row is already in `phase = 'flight'`; pending idle-coalesced checkpoint flush.
    Deferred(Box<DeferredState>),
    // Also the cancellation default while a fence or commit is outstanding.
    Lost,
}

impl Durable {
    pub fn lost(&self) -> bool {
        matches!(self.phase, Phase::Lost)
    }
    pub fn is_deferred(&self) -> bool {
        matches!(self.phase, Phase::Deferred(_))
    }
    pub fn is_cold(&self) -> bool {
        matches!(self.phase, Phase::Cold(_) | Phase::Reaped { .. })
    }
    pub fn is_live_only(&self) -> bool {
        match &self.phase {
            Phase::Idle { live_only, .. } => live_only.is_some(),
            Phase::Deferred(state) => state.live_only.is_some(),
            Phase::Cold(_) | Phase::Reaped { .. } | Phase::Lost => false,
        }
    }
    // Only eval allocates a submission ID. Both successful and guest-error
    // completions advance this frontier; restore resumes at its submission ID.
    pub fn completed_evaluations(&self) -> u64 {
        match &self.phase {
            Phase::Idle { frontier, .. }
            | Phase::Reaped { frontier, .. }
            | Phase::Cold(Some((frontier, _))) => frontier.submission,
            Phase::Deferred(state) => state.frontier.submission,
            Phase::Cold(None) | Phase::Lost => 0,
        }
    }
    pub fn durability_label(&self) -> &'static str {
        match &self.phase {
            Phase::Lost => "lost",
            Phase::Idle {
                live_only: Some(_), ..
            } => "live_only",
            Phase::Deferred(state) if state.live_only.is_some() => "live_only",
            Phase::Idle {
                live_only: None, ..
            }
            | Phase::Deferred(_)
            | Phase::Cold(_)
            | Phase::Reaped { .. } => "durable",
        }
    }
    pub fn approx_bytes(&self) -> Option<u64> {
        self.approx_bytes
    }
    pub fn header_suffix(&self) -> &'static str {
        if self.is_live_only() {
            " · live-only"
        } else {
            ""
        }
    }
    pub fn take_notice(&mut self, language_name: &str, spec: CheckpointSpec) -> String {
        let mut text = String::new();
        if std::mem::take(&mut self.restored) {
            text.push_str(&format!(
                "\n\nRestored {language_name} definitions. Earlier result IDs, history and captured output are unavailable."
            ));
        }
        if matches!(self.phase, Phase::Lost) {
            self.pending_notice = None;
            text.push_str("\n\nWarning: ");
            if let Some(reason) = &self.failure {
                text.push_str(reason);
                text.push_str(". ");
            }
            text.push_str(LOST);
            return text;
        }
        match self.pending_notice.take() {
            Some(DurabilityNotice::EnteredLiveOnly(reason)) => {
                text.push_str("\n\n");
                text.push_str(&reason.format_warning(spec));
                self.announced_live_only = Some(reason);
            }
            Some(DurabilityNotice::Restored) => {
                self.announced_live_only = None;
                text.push_str("\n\nWorkspace durability restored.");
            }
            Some(DurabilityNotice::Evicted(reason))
                if reason == crate::store::checkpoints::UPGRADE_REASON =>
            {
                text.push_str("\n\n");
                text.push_str(&reason);
            }
            Some(DurabilityNotice::Evicted(reason)) => {
                text.push_str(&format!("\n\nWorkspace started fresh ({reason})."));
            }
            None => {}
        }
        text
    }
}

pub(super) struct Selection {
    pub scope: ScopeGuard,
    pub original: Option<Arc<Mutex<ReplWorkspace>>>,
    pub(super) observation: JanetObservation,
}

impl ReplManager {
    pub(super) async fn select_janet(
        &self,
        language: Language,
        key: &mut WorkspaceKey,
        alias: Option<&str>,
        writer: &crate::pool::runtime::Writer,
        target: ReplTarget<'_>,
    ) -> Result<Selection, String> {
        // An attachment names exactly one existing slot. Recover the original
        // observation, not a freshly listed epoch or the attaching client's env.
        let (observation, prior, original) = match target {
            ReplTarget::Plain => (JanetObservation::Direct, None, None),
            ReplTarget::Room(route) => (JanetObservation::Room(route.clone()), None, None),
            ReplTarget::Managed(launch) => (JanetObservation::Managed(launch.clone()), None, None),
            ReplTarget::Attached(id) => {
                let slots = self.workspaces.lock().await;
                let mut matches = slots
                    .iter()
                    .filter(|(k, s)| s.visible() && k.matches(key) && s.meta.workspace_id == id);
                let (_, slot) = matches.next().ok_or(STALE)?;
                let watch = slot.watch.as_ref().ok_or(STALE)?;
                if matches.next().is_some() || watch.scope.is_revoked() {
                    return Err(STALE.into());
                }
                (
                    watch.observation.clone(),
                    Some(watch.scope.clone()),
                    Some(slot.workspace.clone()),
                )
            }
        };
        let scope = self
            .sessions
            .checkpoint_scope(
                language.id,
                &key.session_id,
                &key.cwd,
                alias,
                writer,
                &observation,
            )
            .map_err(|e| e.to_string())?;
        if prior.is_some_and(|old| !old.same_epoch(&scope)) {
            return Err(STALE.into());
        }
        const HINT: &str = "CANT_ROOM_CHANNEL";
        let channel = scope.partition().channel();
        if key
            .env
            .get(HINT)
            .is_some_and(|hint| hint.is_empty() || Some(hint.as_str()) != channel)
        {
            return Err(STALE.into());
        }
        if let Some(id) = channel {
            key.env.insert(HINT.into(), id.into());
        }
        Ok(Selection {
            scope,
            observation,
            original,
        })
    }

    /// Explicit, private integration opt-in for any guest language declaring
    /// `DurabilitySupport::Supported(_)`. Requires a direct executable and a
    /// private persistent store.
    #[doc(hidden)]
    pub fn with_durable_checkpoints(mut self) -> Result<Self, String> {
        self.validate_durable_guest(self.language())?;
        for guest in &self.additional_guests {
            self.validate_durable_guest(guest.as_ref())?;
        }
        self.store.enable_checkpoints().map_err(|e| e.to_string())?;
        if self.mixed_guests() {
            if !self.store.is_persistent() {
                return Err("Mixed guests require a persistent checkpoint store".into());
            }
            let mut available = Vec::new();
            for provider in std::iter::once(&self.language).chain(self.additional_guests.iter()) {
                let backend = match provider.identity().guest() {
                    Some(GuestId::Janet) => cant_protocol::daemon::Backend::Janet,
                    Some(GuestId::PsychoScript) => cant_protocol::daemon::Backend::PsychoScript,
                    Some(GuestId::Lua) => cant_protocol::daemon::Backend::Lua,
                    Some(GuestId::Monty) => cant_protocol::daemon::Backend::Monty,
                    None => continue,
                };
                if !available.contains(&backend) {
                    available.push(backend);
                }
            }
            available.push(cant_protocol::daemon::Backend::Native);
            self.comms
                .enable_mixed_backends_with(self.store.backend_policy()?, available);
        }
        if self.language.identity().integration().managed == Managed::Primary {
            self.comms.enable_repl_routes();
            self.sessions
                .enable_durable_launches(ManagedWorkspaces(Arc::downgrade(&self.workspaces)));
        }
        self.checkpoints = true;
        Ok(self)
    }

    fn validate_durable_guest(&self, language: &dyn GuestLanguage) -> Result<(), String> {
        let id = language.identity();
        let command = language.runner_command()?;
        if id.guest().is_none()
            || !matches!(language.durability(), DurabilitySupport::Supported(_))
            || !language.live_namespaces()
            || !command.args.is_empty()
            || !command.executable.is_direct()
            || !self.workspaces.try_lock().is_ok_and(|m| m.is_empty())
        {
            return Err(format!(
                "Expected a fresh direct durable {} manager.",
                id.name
            ));
        }
        let rows = self.sessions.preludes.snapshot_for(id)?;
        GenerationContracts::check_builtins(&self.catalog, language, &rows)
    }

    /// Override resolved REPL durability budgets (for integration tests).
    #[doc(hidden)]
    pub fn with_repl_budgets(mut self, budgets: ReplBudgets) -> Self {
        self.budgets = budgets;
        self
    }

    /// Flush all workspaces currently in `Phase::Deferred` to `Clean` concurrently,
    /// bounded by `budget` (used during graceful daemon drain/shutdown).
    pub async fn flush_deferred_checkpoints(&self, budget: std::time::Duration) -> usize {
        let list: Vec<Arc<Mutex<ReplWorkspace>>> = {
            let guard = self.workspaces.lock().await;
            guard.values().map(|v| Arc::clone(&v.workspace)).collect()
        };
        if list.is_empty() {
            return 0;
        }
        let mut set = tokio::task::JoinSet::new();
        for ws in list {
            set.spawn(async move { ws.lock().await.flush_deferred().await });
        }
        let mut flushed = 0usize;
        let _ = tokio::time::timeout(budget, async {
            while let Some(res) = set.join_next().await {
                if matches!(res, Ok(true)) {
                    flushed += 1;
                }
            }
        })
        .await;
        set.abort_all();
        flushed
    }

    /// Reap idle durable workers whose checkpoint is Clean on disk and idle for
    /// at least `budgets.idle_reap_after`. Never reaps busy, `Deferred`,
    /// `live_only`, or `Ephemeral` workspaces.
    pub async fn reap_idle_workers(&self) -> usize {
        let Some(reap_after) = self.budgets.idle_reap_after else {
            return 0;
        };
        let list: Vec<Arc<Mutex<ReplWorkspace>>> = {
            let guard = self.workspaces.lock().await;
            guard.values().map(|v| Arc::clone(&v.workspace)).collect()
        };
        let mut reaped = 0usize;
        for ws in list {
            if let Ok(mut guard) = ws.try_lock() {
                if guard.reap_if_idle(reap_after).await {
                    reaped += 1;
                }
            }
        }
        reaped
    }

    /// Spawn the background clean idle worker reaper tied to daemon lifecycle.
    /// Returns `None` when reaping is disabled (`repl_idle_reap_secs == 0`).
    pub(crate) fn spawn_idle_reaper(
        self: &Arc<Self>,
        stop: tokio_util::sync::CancellationToken,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let reap_after = self.budgets.idle_reap_after?;
        let interval = (reap_after / 4).clamp(
            std::time::Duration::from_millis(50),
            std::time::Duration::from_secs(60),
        );
        let mgr = Arc::clone(self);
        Some(tokio::spawn(async move {
            let mut tick = tokio::time::interval(interval);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await; // consume immediate 0s tick
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = tick.tick() => {
                        let _ = mgr.reap_idle_workers().await;
                    }
                }
            }
        }))
    }

    /// Start the background idle reaper returning an abort-on-drop guard (for integration tests).
    #[doc(hidden)]
    pub fn start_idle_reaper_for_test(self: &Arc<Self>) -> Option<AbortOnDropHandle<()>> {
        let stop = tokio_util::sync::CancellationToken::new();
        self.spawn_idle_reaper(stop).map(AbortOnDropHandle::new)
    }

    #[doc(hidden)]
    pub async fn workspace_checkpoint_stats(
        &self,
        key: &WorkspaceKey,
    ) -> Option<WorkspaceCheckpointStats> {
        let ws = self.workspace_mutex_for_test(key).await?;
        let guard = ws.lock().await;
        let d = guard.durable.as_ref()?;
        Some(WorkspaceCheckpointStats {
            alive: guard.executor.as_ref().is_some_and(|e| e.is_alive()),
            deferred: d.is_deferred(),
            cold: d.is_cold(),
            live_only: d.is_live_only(),
            lost: d.lost(),
            checkpoint_saves: d.checkpoint_saves,
            approx_bytes: d.approx_bytes,
        })
    }

    /// Abruptly terminate a workspace's runner child process without flushing
    /// deferred checkpoints (for crash-safety tests).
    #[doc(hidden)]
    pub async fn kill_workspace_runner_for_test(&self, key: &WorkspaceKey) -> bool {
        let Some(ws) = self.workspace_mutex_for_test(key).await else {
            return false;
        };
        let mut guard = ws.lock().await;
        if let Some(mut exec) = guard.executor.take() {
            exec.dispose().await;
            true
        } else {
            false
        }
    }
}

// The monitor holds no workspace or manager alive. Remove by epoch, never
// by key alone: a new workspace may have reused the same session and cwd.
pub(super) struct Watch {
    pub published: bool,
    pub scope: ScopeGuard,
    observation: JanetObservation,
    _task: AbortOnDropHandle<()>,
}
impl Watch {
    pub fn install(
        selected: &Selection,
        ws: &mut ReplWorkspace,
        slots: &Arc<Slots>,
        key: SlotKey,
    ) -> Self {
        let scope = selected.scope.clone();
        // Bind the exact admitted authority before publishing any metadata Arc.
        let launch = match &selected.observation {
            JanetObservation::Managed(id) => Some(id.clone()),
            _ => None,
        };
        Arc::get_mut(&mut ws.meta).expect("new workspace").authority =
            Some((scope.clone(), launch));
        ws.durable = Some(Durable {
            scope: scope.clone(),
            phase: Phase::Cold(None),
            version: ws.catalog.version(),
            restored: false,
            failure: None,
            announced_live_only: None,
            pending_notice: None,
            approx_bytes: None,
            deferred_seq: 0,
            checkpoint_saves: 0,
        });
        Self::monitor(selected, slots, key)
    }

    fn monitor(selected: &Selection, slots: &Arc<Slots>, key: SlotKey) -> Self {
        let scope = selected.scope.clone();
        let old = scope.clone();
        let weak = Arc::downgrade(slots);
        let task = tokio::spawn(async move {
            old.revoked().await;
            // A clean rotation parks the runner but still observes authority loss.
            if old.parked() {
                old.authority_revoked().cancelled().await;
            }
            if let Some(slots) = weak.upgrade() {
                retire(&slots, &key, &old).await;
            }
        });
        Self {
            scope,
            published: false,
            observation: selected.observation.clone(),
            _task: AbortOnDropHandle::new(task),
        }
    }
}

pub(super) async fn retire(slots: &Slots, key: &SlotKey, old: &ScopeGuard) {
    let mut map = slots.lock().await;
    if map
        .get(key)
        .and_then(|slot| slot.watch.as_ref())
        .is_some_and(|w| w.scope.same_epoch(old) && !old.parked())
    {
        map.remove(key);
    }
}

impl ReplWorkspace {
    // Only retire a dead child after committing to recovery, or when refusing
    // a stale attachment. A retryable mismatch leaves even its history intact.
    fn rotate_dead(&mut self) {
        let d = self.durable.as_mut().unwrap();
        if !matches!(d.phase, Phase::Idle { .. }) {
            return;
        }
        let Phase::Idle {
            frontier,
            mounts,
            live_only,
            ..
        } = std::mem::replace(&mut d.phase, Phase::Lost)
        else {
            unreachable!()
        };
        d.restored = false;
        d.announced_live_only = None;
        d.pending_notice = None;
        d.approx_bytes = None;
        self.executor = None;
        if live_only.is_some() {
            d.phase = Phase::Lost;
            self.sync_meta();
            return;
        }
        d.phase = Phase::Cold(Some((frontier, mounts)));
        self.installed_catalog = None;
        self.workspace_id = Uuid::new_v4().to_string();
        self.meta = Arc::new(WorkspaceMeta {
            authority: self.meta.authority.clone(),
            ..WorkspaceMeta::new(
                self.session_id.clone(),
                &self.cwd,
                self.workspace_id.clone(),
                self.language.identity(),
            )
        });
        self.outputs = Default::default();
        // Keep self.pins intact across worker exit/restart; explicit op="reset" clears them.
        self.file_coverage = Default::default();
        self.history.clear();
        self.retained_bytes = 0;
    }

    pub fn janet_loss(&mut self, loss: WorkspaceLoss) -> ReplToolResponse {
        let (id, console) = match loss {
            WorkspaceLoss::RuntimeFailure {
                submission_id,
                console,
                ..
            }
            | WorkspaceLoss::BudgetExceeded {
                submission_id,
                console,
                ..
            } => (submission_id, console),
            _ => (None, vec![]),
        };
        self.durable.as_mut().unwrap().phase = Phase::Lost;
        self.executor = None;
        self.sync_meta();
        ReplToolResponse {
            text: assemble_reply(&[self.header(id, "lost")], &format_console(&console)).0,
            is_error: true,
            workspace_id: self.workspace_id.clone(),
            generation: self.generation,
            submission_id: id,
            status: "lost".into(),
            raw_value: None,
            completion_names: Vec::new(),
        }
    }

    pub(super) fn checkpoint_spec(&self) -> CheckpointSpec {
        match self.language.durability() {
            DurabilitySupport::Supported(spec) => spec,
            DurabilitySupport::Ephemeral => CheckpointSpec::janet(),
        }
    }

    pub(super) fn select_checkpoint_mode(&self, eval_input_bytes: u64) -> CheckpointMode {
        let Some(d) = &self.durable else {
            return CheckpointMode::Inline;
        };
        let threshold = self.budgets.inline_checkpoint_max_bytes;
        if threshold == 0 {
            return CheckpointMode::Deferred;
        }
        if threshold >= self.budgets.max_snapshot_bytes as u64 {
            return CheckpointMode::Inline;
        }
        if matches!(d.phase, Phase::Deferred(_)) {
            return CheckpointMode::Deferred;
        }
        // When already live-only (no valid checkpoint on disk), run inline so a
        // recovery eval (e.g. clearing a huge binding) restores durability immediately.
        if d.is_live_only() {
            return CheckpointMode::Inline;
        }
        if d.approx_bytes.is_some_and(|b| b > threshold) || eval_input_bytes > threshold {
            CheckpointMode::Deferred
        } else {
            CheckpointMode::Inline
        }
    }

    pub async fn begin_durable(
        &mut self,
        run: &PreparedRun,
        reservations: Vec<u8>,
        submission: Option<u64>,
        mode: CheckpointMode,
    ) -> Option<Attempt<impl Send + use<>>> {
        let d = self.durable.as_mut()?;
        let previous = std::mem::replace(&mut d.phase, Phase::Lost);
        let meta = ResumeMeta {
            generation: self.generation,
            usage: self.usage,
            reservations,
        };
        let mut executor = self.executor.take()?;
        if !executor.checkpoint_idle() || self.catalog.version() != d.version {
            return None;
        }
        let ticket = self.sessions.checkpoint_ticket(&d.scope).ok()?;
        let (flight, frontier, mounts, live_only) = match previous {
            Phase::Idle {
                cursor,
                mut frontier,
                mounts,
                live_only,
            } => {
                frontier.attempt = frontier.attempt.checked_add(1)?;
                if let Some(id) = submission {
                    frontier.submission = id;
                }
                let flight = self
                    .store
                    .begin(&d.scope, &cursor, frontier.attempt)
                    .await
                    .map_err(|fault| d.failure = Some(fault.to_string()))
                    .ok()?;
                (flight, frontier, mounts, live_only)
            }
            Phase::Deferred(state) => {
                // Burst coalescing: DB row is already in `phase = 'flight'` with the
                // prior checkpoint invalidated. Drop the old timer and reuse the flight.
                let DeferredState {
                    flight,
                    mut frontier,
                    mounts,
                    live_only,
                    _cancel,
                    ..
                } = *state;
                drop(_cancel);
                if let Some(id) = submission {
                    frontier.submission = id;
                }
                (flight, frontier, mounts, live_only)
            }
            Phase::Cold(_) | Phase::Reaped { .. } | Phase::Lost => return None,
        };
        if d.scope.is_revoked() || self.catalog.version() != d.version {
            return None;
        }
        self.executor = Some(executor);
        Some(Attempt {
            flight,
            frontier,
            mounts,
            meta,
            run_id: run.id().to_owned(),
            live_only,
            mode,
            _ticket: ticket,
        })
    }

    fn arm_deferred(
        &mut self,
        flight: Flight,
        frontier: Frontier,
        mounts: MountId,
        meta: ResumeMeta,
        live_only: Option<LiveOnlyReason>,
    ) {
        let d = self.durable.as_mut().unwrap();
        d.deferred_seq = d.deferred_seq.wrapping_add(1);
        let token = d.deferred_seq;
        let scope = d.scope.clone();
        let generation = self.generation;
        let weak = self.weak_self.clone();
        let delay = self.budgets.idle_checkpoint_delay;
        let cancel = tokio_util::sync::CancellationToken::new();
        let timer_cancel = cancel.clone();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = scope.revoked() => return,
                _ = timer_cancel.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            let Some(ws_arc) = weak.upgrade() else {
                return;
            };
            let mut ws = tokio::select! {
                biased;
                _ = scope.revoked() => return,
                _ = timer_cancel.cancelled() => return,
                ws = ws_arc.lock() => ws,
            };
            ws.flush_deferred_if_matching(&scope, generation, token)
                .await;
        });
        d.phase = Phase::Deferred(Box::new(DeferredState {
            flight,
            frontier,
            mounts,
            meta,
            live_only,
            token,
            _cancel: CancelOnDrop(cancel),
        }));
    }

    async fn commit_snapshot_report(
        &mut self,
        flight: Flight,
        mounts: MountId,
        meta: ResumeMeta,
        report: CheckpointSnapshot,
    ) -> bool {
        let d = self.durable.as_mut().unwrap();
        let frontier = report.frontier;
        d.approx_bytes = Some(report.approx_bytes);
        let (save, report_issue) = match report.outcome {
            SnapshotOutcome::Image(body) => (
                Save::Image {
                    offer: report.offer,
                    frontier,
                    meta,
                    body,
                },
                None,
            ),
            SnapshotOutcome::Unavailable(issue) => {
                (Save::Unavailable, Some(LiveOnlyReason::from(issue)))
            }
        };
        let outcome = tokio::select! {
            biased;
            _ = d.scope.revoked() => return false,
            res = self.store.finish(&d.scope, flight, save) => res,
        };
        let Ok(outcome) = outcome else {
            return false;
        };
        if d.scope.is_revoked() {
            return false;
        }
        d.checkpoint_saves = d.checkpoint_saves.saturating_add(1);
        self.last_activity = Instant::now();
        match outcome {
            Outcome::Clean(cursor) => {
                if d.announced_live_only.take().is_some() {
                    d.pending_notice = Some(DurabilityNotice::Restored);
                } else if matches!(d.pending_notice, Some(DurabilityNotice::EnteredLiveOnly(_))) {
                    // Background live-only warning never shown before recovery; clear stale warning.
                    // Preserve any undelivered `Restored` or `Evicted` notice until `take_notice()`.
                    d.pending_notice = None;
                }
                d.phase = Phase::Idle {
                    cursor,
                    frontier,
                    mounts,
                    live_only: None,
                };
            }
            Outcome::LiveOnly { cursor, quota } => {
                let reason = report_issue.unwrap_or_else(|| {
                    if let Some((used_bytes, cap_bytes)) = quota {
                        LiveOnlyReason::GlobalQuota {
                            used_bytes,
                            cap_bytes,
                        }
                    } else {
                        LiveOnlyReason::Unsupported {
                            binding: None,
                            detail: "snapshot unavailable".into(),
                        }
                    }
                });
                if d.announced_live_only.as_ref().map(LiveOnlyReason::key) != Some(reason.key()) {
                    // Only mark `announced_live_only` once `take_notice()` actually emits the
                    // warning, so a background deferred flush cannot suppress delivery on the
                    // next inline eval.
                    d.pending_notice = Some(DurabilityNotice::EnteredLiveOnly(reason.clone()));
                } else if !matches!(d.pending_notice, Some(DurabilityNotice::EnteredLiveOnly(_))) {
                    d.pending_notice = None;
                }
                d.phase = Phase::Idle {
                    cursor,
                    frontier,
                    mounts,
                    live_only: Some(reason),
                };
            }
        }
        true
    }

    async fn flush_deferred_if_matching(
        &mut self,
        scope: &ScopeGuard,
        generation: u64,
        token: u64,
    ) -> bool {
        let matches = self.durable.as_ref().is_some_and(|d| {
            d.scope.same_epoch(scope)
                && !d.scope.is_revoked()
                && self.generation == generation
                && self.catalog.version() == d.version
                && matches!(&d.phase, Phase::Deferred(state) if state.token == token)
        });
        if !matches {
            return false;
        }
        let scope_ref = self.durable.as_ref().unwrap().scope.clone();
        let Ok(_ticket) = self.sessions.checkpoint_ticket(&scope_ref) else {
            return false;
        };
        self.flush_deferred_inner().await
    }

    async fn flush_deferred(&mut self) -> bool {
        let ready = self.durable.as_ref().is_some_and(|d| {
            !d.scope.is_revoked()
                && self.catalog.version() == d.version
                && matches!(&d.phase, Phase::Deferred(_))
        });
        if !ready {
            return false;
        }
        self.flush_deferred_inner().await
    }

    async fn flush_deferred_inner(&mut self) -> bool {
        let d = self.durable.as_mut().unwrap();
        let scope = d.scope.clone();
        let Phase::Deferred(state) = std::mem::replace(&mut d.phase, Phase::Lost) else {
            return false;
        };
        let DeferredState {
            flight,
            frontier,
            mounts,
            meta,
            _cancel,
            ..
        } = *state;
        drop(_cancel);
        let Some(mut executor) = self.executor.take() else {
            self.sync_meta();
            return false;
        };
        let report = tokio::select! {
            biased;
            _ = scope.revoked() => None,
            report = executor.request_checkpoint(frontier) => report,
        };
        let Some(report) = report else {
            executor.dispose().await;
            self.sync_meta();
            return false;
        };
        self.executor = Some(executor);
        let committed = self
            .commit_snapshot_report(flight, mounts, meta, report)
            .await;
        if !committed {
            if let Some(mut exec) = self.executor.take() {
                exec.dispose().await;
            }
        }
        self.sync_meta();
        committed
    }

    pub(super) async fn reap_if_idle(&mut self, reap_after: std::time::Duration) -> bool {
        if self.last_activity.elapsed() < reap_after {
            return false;
        }
        let can_reap = self.durable.as_ref().is_some_and(|d| {
            (!d.scope.is_revoked() || d.scope.parked())
                && matches!(
                    d.phase,
                    Phase::Idle {
                        live_only: None,
                        ..
                    }
                )
        });
        if !can_reap {
            return false;
        }
        let Some(mut executor) = self.executor.take() else {
            return false;
        };
        let d = self.durable.as_mut().unwrap();
        let Phase::Idle {
            frontier,
            mounts,
            live_only: None,
            ..
        } = std::mem::replace(&mut d.phase, Phase::Lost)
        else {
            unreachable!()
        };
        d.phase = Phase::Reaped { frontier, mounts };
        self.installed_catalog = None;
        // Clear ephemeral in-memory history/outputs to free memory and match the
        // cold-restore notice, while preserving `pins`, `workspace_id`, and `meta`.
        self.outputs = Default::default();
        self.file_coverage = Default::default();
        self.history.clear();
        self.retained_bytes = 0;
        self.sync_meta();
        executor.dispose().await;
        true
    }
}

pub(super) struct Attempt<T> {
    flight: Flight,
    frontier: Frontier,
    mounts: MountId,
    meta: ResumeMeta,
    run_id: String,
    live_only: Option<LiveOnlyReason>,
    mode: CheckpointMode,
    _ticket: T,
}

// Dropping the dispatch future bypasses the normal post-execution sync.
// Once the fence is in place, cancellation really does mean lost.
struct DispatchGuard<'a>(&'a mut ReplWorkspace);

impl Drop for DispatchGuard<'_> {
    fn drop(&mut self) {
        if self.0.durable.as_ref().is_some_and(Durable::lost) {
            self.0.sync_meta();
        }
    }
}

impl<T> Attempt<T> {
    pub async fn execute(
        self,
        ws: &mut ReplWorkspace,
        executor: &mut RunnerExecutor,
        run: PreparedRun,
        dispatch: Dispatch,
    ) -> Result<ExecutionOutput, ExecutorError> {
        let guard = DispatchGuard(ws);
        let ws = &mut *guard.0;
        let scope = ws.durable.as_ref().unwrap().scope.clone();
        let complete = tokio::select! {
            biased;
            _ = scope.revoked() => return Err(ExecutorError::Runtime {
                name: "WorkspaceExpired".into(), message: STALE.into(), console: vec![],
            }),
            result = executor.execute_prepared(run, dispatch) => result,
        };
        ws.last_activity = Instant::now();
        // After Complete, report/commit failure affects durability, not the
        // result of a possibly effectful call (including a guest error).
        if matches!(complete, Ok(_) | Err(ExecutorError::Guest { .. })) {
            match self.mode {
                CheckpointMode::Inline => {
                    let report = tokio::select! {
                        biased;
                        _ = scope.revoked() => None,
                        report = executor.checkpoint_report(self.run_id, self.frontier) => report,
                    };
                    if let Some(report) = report {
                        let _ = ws
                            .commit_snapshot_report(self.flight, self.mounts, self.meta, report)
                            .await;
                    }
                }
                CheckpointMode::Deferred => {
                    if !scope.is_revoked() {
                        ws.arm_deferred(
                            self.flight,
                            self.frontier,
                            self.mounts,
                            self.meta,
                            self.live_only,
                        );
                    }
                }
            }
        }
        complete
    }
}
