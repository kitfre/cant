//! Private checkpoint lifecycle. A live runner and the cursor returned for
//! that precise attempt move together. No retry after a dispatch fence.
mod admission;
#[cfg(test)]
mod tests;

pub(super) use admission::{Intent, Pending};

use super::*;
use crate::{
    executor::{janet::SnapshotOutcome, ExecutionOutput, PreparedRun},
    sessions::JanetObservation,
    store::janet::{Cursor, Flight, Outcome, ResumeMeta, Save, ScopeGuard},
};
use cant_protocol::runner::janet::{Frontier, Issue, MountId};
use tokio_util::task::AbortOnDropHandle;

pub(super) const STALE: &str = "Janet workspace expired; check the current attachment.";
const LOST: &str = "Janet workspace unavailable. External effects may remain. Nothing was replayed. Reset explicitly before continuing.";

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

    fn format_warning(&self) -> String {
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
                        " Clear large bindings to restore durability, e.g. `(def {} nil)`.",
                        top_bindings[0].0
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
                        " Clear large bindings to restore durability, e.g. `(def {} nil)`.",
                        top_bindings[0].0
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
                        " Clear large bindings to restore durability, e.g. `(def {} nil)`.",
                        top_bindings[0].0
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
                    "Warning: this workspace is live only (nesting depth in `{name}` exceeds {limit_depth} limit). Its latest state cannot survive worker exit. Flatten or clear it to restore durability, e.g. `(def {name} nil)`."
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
                    "Warning: this workspace is live only (unsupported value in `{name}`: {detail}). Its latest state cannot survive worker exit. Clear or replace it to restore durability, e.g. `(def {name} nil)`."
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

pub(super) struct Durable {
    pub scope: ScopeGuard,
    phase: Phase,
    pub(super) version: u64,
    restored: bool,
    failure: Option<String>,
    announced_live_only: Option<LiveOnlyReason>,
    pending_notice: Option<DurabilityNotice>,
    approx_bytes: Option<u64>,
}

enum Phase {
    Cold(Option<(Frontier, MountId)>),
    Idle {
        cursor: Cursor,
        frontier: Frontier,
        mounts: MountId,
        live_only: Option<LiveOnlyReason>,
    },
    // Also the cancellation default while a fence or commit is outstanding.
    Lost,
}

impl Durable {
    pub fn lost(&self) -> bool {
        matches!(self.phase, Phase::Lost)
    }
    pub fn is_live_only(&self) -> bool {
        matches!(
            self.phase,
            Phase::Idle {
                live_only: Some(_),
                ..
            }
        )
    }
    pub fn durability_label(&self) -> &'static str {
        match &self.phase {
            Phase::Lost => "lost",
            Phase::Idle {
                live_only: Some(_), ..
            } => "live_only",
            Phase::Idle {
                live_only: None, ..
            }
            | Phase::Cold(_) => "durable",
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
    pub fn take_notice(&mut self) -> String {
        let mut text = String::new();
        if std::mem::take(&mut self.restored) {
            text.push_str("\n\nRestored Janet definitions. Earlier result IDs, history and captured output are unavailable.");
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
                text.push_str(&reason.format_warning());
            }
            Some(DurabilityNotice::Restored) => {
                text.push_str("\n\nWorkspace durability restored.");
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
    observation: JanetObservation,
}

impl ReplManager {
    pub(super) async fn select_janet(
        &self,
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
                let mut matches = slots.iter().filter(|(k, s)| {
                    s.visible()
                        && k.sid == key.session_id
                        && k.cwd == key.cwd
                        && s.meta.workspace_id == id
                });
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
            .janet_scope(&key.session_id, &key.cwd, alias, writer, &observation)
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

    /// Explicit, private integration opt-in. The caller must supply a trusted
    /// direct Janet executable, not a wrapper, and a private persistent store.
    #[doc(hidden)]
    pub fn with_janet_checkpoints(mut self) -> Result<Self, String> {
        let id = self.language.identity();
        let command = self.language.runner_command()?;
        if id.id != "janet"
            || id.program_format != "janet"
            || !self.language.live_namespaces()
            || !command.args.is_empty()
            || !command.executable.is_direct()
            || !self.workspaces.try_lock().is_ok_and(|m| m.is_empty())
        {
            return Err("Expected a fresh direct Janet manager.".into());
        }
        let rows = self.sessions.preludes.snapshot()?;
        GenerationContracts::check_builtins(&self.catalog, self.language.as_ref(), &rows)?;
        self.store.enable_janet().map_err(|e| e.to_string())?;
        self.comms.enable_repl_routes();
        self.sessions.enable_janet_launches();
        self.checkpoints = true;
        Ok(self)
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
        if let JanetObservation::Managed(id) = &selected.observation {
            // The slot is still private. Bind before publishing any metadata Arc.
            Arc::get_mut(&mut ws.meta).expect("new workspace").managed =
                Some((id.clone(), scope.clone()));
        }
        ws.durable = Some(Durable {
            scope: scope.clone(),
            phase: Phase::Cold(None),
            version: ws.catalog.version(),
            restored: false,
            failure: None,
            announced_live_only: None,
            pending_notice: None,
            approx_bytes: None,
        });
        let old = scope.clone();
        let weak = Arc::downgrade(slots);
        let task = tokio::spawn(async move {
            old.revoked().await;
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
        .is_some_and(|w| w.scope.same_epoch(old))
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
            managed: self.meta.managed.clone(),
            ..WorkspaceMeta::new(
                self.session_id.clone(),
                &self.cwd,
                self.workspace_id.clone(),
                self.language.identity().id,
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
        }
    }

    pub async fn begin_janet(
        &mut self,
        run: &PreparedRun,
        reservations: Vec<u8>,
        submission: Option<u64>,
    ) -> Option<Attempt<impl Send + use<>>> {
        let d = self.durable.as_mut()?;
        let Phase::Idle {
            cursor,
            mut frontier,
            mounts,
            ..
        } = std::mem::replace(&mut d.phase, Phase::Lost)
        else {
            return None;
        };
        frontier.attempt = frontier.attempt.checked_add(1)?;
        if let Some(id) = submission {
            frontier.submission = id;
        }
        let meta = ResumeMeta {
            generation: self.generation,
            usage: self.usage,
            reservations,
        };
        let mut executor = self.executor.take()?;
        if !executor.janet_idle() || self.catalog.version() != d.version {
            return None;
        }
        let ticket = self.sessions.janet_ticket(&d.scope).ok()?;
        let flight = self
            .store
            .begin(&d.scope, &cursor, frontier.attempt)
            .await
            .map_err(|fault| d.failure = Some(fault.to_string()))
            .ok()?;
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
            _ticket: ticket,
        })
    }
}

pub(super) struct Attempt<T> {
    flight: Flight,
    frontier: Frontier,
    mounts: MountId,
    meta: ResumeMeta,
    run_id: String,
    _ticket: T,
}

impl<T> Attempt<T> {
    pub async fn execute(
        self,
        ws: &mut ReplWorkspace,
        executor: &mut RunnerExecutor,
        run: PreparedRun,
        dispatch: Dispatch,
    ) -> Result<ExecutionOutput, ExecutorError> {
        let d = ws.durable.as_mut().unwrap();
        let complete = tokio::select! {
            biased;
            _ = d.scope.revoked() => return Err(ExecutorError::Runtime {
                name: "WorkspaceExpired".into(), message: STALE.into(), console: vec![],
            }),
            result = executor.execute_prepared(run, dispatch) => result,
        };
        // After Complete, report/commit failure affects durability, not the
        // result of a possibly effectful call (including a guest error).
        if matches!(complete, Ok(_) | Err(ExecutorError::Guest { .. })) {
            let report = tokio::select! {
                biased;
                _ = d.scope.revoked() => None,
                report = executor.janet_report(self.run_id, self.frontier) => report,
            };
            if let Some(report) = report {
                let frontier = report.frontier;
                d.approx_bytes = Some(report.approx_bytes);
                let (save, report_issue) = match report.outcome {
                    SnapshotOutcome::Image(body) => (
                        Save::Image {
                            offer: report.offer,
                            frontier,
                            meta: self.meta,
                            body,
                        },
                        None,
                    ),
                    SnapshotOutcome::Unavailable(issue) => {
                        (Save::Unavailable, Some(LiveOnlyReason::from(issue)))
                    }
                };
                if let Ok(outcome) = ws.store.finish(&d.scope, self.flight, save).await {
                    if !d.scope.is_revoked() {
                        match outcome {
                            Outcome::Clean(cursor) => {
                                if d.announced_live_only.take().is_some() {
                                    d.pending_notice = Some(DurabilityNotice::Restored);
                                } else {
                                    d.pending_notice = None;
                                }
                                d.phase = Phase::Idle {
                                    cursor,
                                    frontier,
                                    mounts: self.mounts,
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
                                if d.announced_live_only.as_ref().map(LiveOnlyReason::key)
                                    != Some(reason.key())
                                {
                                    d.announced_live_only = Some(reason.clone());
                                    d.pending_notice =
                                        Some(DurabilityNotice::EnteredLiveOnly(reason.clone()));
                                } else {
                                    d.pending_notice = None;
                                }
                                d.phase = Phase::Idle {
                                    cursor,
                                    frontier,
                                    mounts: self.mounts,
                                    live_only: Some(reason),
                                };
                            }
                        }
                    }
                }
            }
        }
        complete
    }
}
