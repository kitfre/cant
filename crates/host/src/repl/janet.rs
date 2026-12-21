//! Private checkpoint lifecycle. A live runner and the cursor returned for
//! that precise attempt move together. No retry after a dispatch fence.
mod admission;
#[cfg(test)]
mod tests;

pub(super) use admission::{Intent, Pending};

use super::*;
use crate::{
    executor::{ExecutionOutput, PreparedRun},
    sessions::JanetObservation,
    store::janet::{Cursor, Flight, Outcome, ResumeMeta, Save, ScopeGuard},
};
use cant_protocol::runner::janet::{Frontier, MountId};
use tokio_util::task::AbortOnDropHandle;

pub(super) const STALE: &str = "Janet workspace expired; check the current attachment.";
const LOST: &str = "Janet workspace unavailable. External effects may remain. Nothing was replayed. Reset explicitly before continuing.";

pub(super) struct Durable {
    pub scope: ScopeGuard,
    phase: Phase,
    version: u64,
    restored: bool,
    failure: Option<String>,
}

enum Phase {
    Cold(Option<(Frontier, MountId)>),
    Idle {
        cursor: Cursor,
        frontier: Frontier,
        mounts: MountId,
        live_only: bool,
    },
    // Also the cancellation default while a fence or commit is outstanding.
    Lost,
}

impl Durable {
    pub fn lost(&self) -> bool {
        matches!(self.phase, Phase::Lost)
    }
    pub fn notice(&self) -> String {
        let mut text = String::new();
        if self.restored {
            text.push_str("\n\nRestored Janet definitions. Earlier result IDs, history and captured output are unavailable.");
        }
        match self.phase {
            Phase::Idle {
                live_only: true, ..
            } => {
                text.push_str("\n\nWarning: this workspace is live only. Its latest state cannot survive worker exit.");
            }
            Phase::Lost => {
                text.push_str("\n\nWarning: ");
                if let Some(reason) = &self.failure {
                    text.push_str(reason);
                    text.push_str(". ");
                }
                text.push_str(LOST);
            }
            _ => {}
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
        let Phase::Idle {
            frontier,
            mounts,
            live_only,
            ..
        } = d.phase
        else {
            return;
        };
        d.restored = false;
        self.executor = None;
        if live_only {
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
        self.pins = Default::default();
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
                let save = match report.image {
                    Some(body) => Save::Image {
                        offer: report.offer,
                        frontier,
                        meta: self.meta,
                        body,
                    },
                    _ => Save::Unavailable,
                };
                if let Ok(outcome) = ws.store.finish(&d.scope, self.flight, save).await {
                    let live_only = matches!(outcome, Outcome::LiveOnly(_));
                    let (Outcome::Clean(cursor) | Outcome::LiveOnly(cursor)) = outcome;
                    if !d.scope.is_revoked() {
                        d.phase = Phase::Idle {
                            cursor,
                            frontier,
                            mounts: self.mounts,
                            live_only,
                        };
                    }
                }
            }
        }
        complete
    }
}
