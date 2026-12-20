//! Private checkpoint lifecycle. A live runner and the cursor returned for
//! that precise attempt move together. No retry after a dispatch fence.
#[cfg(test)]
mod tests;

use super::*;
use crate::{
    executor::{ExecutionOutput, PreparedRun},
    store::janet::{Cursor, Flight, Outcome, ResumeMeta, Save, ScopeGuard},
};
use cant_protocol::runner::janet::Frontier;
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
    Cold(Option<Frontier>),
    Idle {
        cursor: Cursor,
        frontier: Frontier,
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
    route: Option<ReplRoomRoute>,
}

impl ReplManager {
    pub(super) async fn select_janet(
        &self,
        key: &mut WorkspaceKey,
        alias: Option<&str>,
        writer: &crate::pool::runtime::Writer,
        attached: Option<&str>,
        room: Option<&ReplRoomRoute>,
    ) -> Result<Selection, String> {
        // An attachment names exactly one existing slot. Recover the original
        // observation, not a freshly listed epoch or the attaching client's env.
        let (route, prior, original) = if let Some(id) = attached {
            let slots = self.workspaces.lock().await;
            let mut matches = slots.iter().filter(|(k, s)| {
                k.sid == key.session_id && k.cwd == key.cwd && s.meta.workspace_id == id
            });
            let (_, slot) = matches.next().ok_or(STALE)?;
            let watch = slot.watch.as_ref().ok_or(STALE)?;
            if matches.next().is_some() || watch.scope.is_revoked() {
                return Err(STALE.into());
            }
            (
                watch.route.clone(),
                Some(watch.scope.clone()),
                Some(slot.workspace.clone()),
            )
        } else {
            (room.cloned(), None, None)
        };
        let scope = self
            .sessions
            .janet_scope(&key.session_id, &key.cwd, alias, writer, route.as_ref())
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
            route,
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
            || !command.executable.is_absolute()
            || !self.sessions.preludes.snapshot().is_empty()
            || !self.workspaces.try_lock().is_ok_and(|m| m.is_empty())
        {
            return Err("Expected a fresh direct Janet manager without mounted preludes.".into());
        }
        self.store.enable_janet().map_err(|e| e.to_string())?;
        self.comms.enable_repl_routes();
        self.checkpoints = true;
        Ok(self)
    }
}

// The monitor holds no workspace or manager alive. Remove by epoch, never
// by key alone: a new workspace may have reused the same session and cwd.
pub(super) struct Watch {
    pub scope: ScopeGuard,
    route: Option<ReplRoomRoute>,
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
            route: selected.route.clone(),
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

// Never hold the map lock while waiting behind another turn. A queued
// caller must still name this very slot and epoch after taking its lock.
pub(super) async fn admit<'a>(
    slots: &Slots,
    map_key: &SlotKey,
    workspace: &'a Arc<Mutex<ReplWorkspace>>,
    owner: &ScopeGuard,
    attached: Option<&str>,
    request: &ReplRequest,
) -> Result<tokio::sync::MutexGuard<'a, ReplWorkspace>, String> {
    let mut ws = tokio::select! {
        biased;
        _ = owner.revoked() => return Err(STALE.into()),
        ws = workspace.lock() => ws,
    };
    let mut slots = slots.lock().await;
    let slot = slots
        .get_mut(map_key)
        .filter(|s| Arc::ptr_eq(&s.workspace, workspace))
        .ok_or(STALE)?;
    if owner.is_revoked()
        || !ws
            .durable
            .as_ref()
            .is_some_and(|d| d.scope.same_epoch(owner))
    {
        return Err(STALE.into());
    }
    if attached.is_some()
        || !matches!(
            request,
            ReplRequest::Reset | ReplRequest::Close | ReplRequest::History { .. }
        )
    {
        let live = ws.rotate_idle();
        slot.meta = ws.meta.clone();
        // Only a plain/routed request may open a cold graph. LiveOnly loss
        // retains its UUID, so UUID equality alone is not an attachment proof.
        if attached.is_some_and(|id| id != ws.workspace_id || !live) {
            return Err(STALE.into());
        }
    }
    Ok(ws)
}

impl ReplWorkspace {
    // Called under the slot lock, before admission. A dead idle child is
    // replaceable only from the exact committed frontier, never from LiveOnly.
    fn rotate_idle(&mut self) -> bool {
        let Some(d) = &mut self.durable else {
            return false;
        };
        d.restored = false;
        let Phase::Idle {
            frontier,
            live_only,
            ..
        } = d.phase
        else {
            return false;
        };
        if self
            .executor
            .as_mut()
            .is_some_and(RunnerExecutor::janet_idle)
        {
            return true;
        }
        self.executor = None;
        if live_only {
            d.phase = Phase::Lost;
            self.sync_meta();
            return false;
        }
        d.phase = Phase::Cold(Some(frontier));
        self.installed_catalog = None;
        self.workspace_id = Uuid::new_v4().to_string();
        self.meta = Arc::new(WorkspaceMeta::new(
            self.session_id.clone(),
            &self.cwd,
            self.workspace_id.clone(),
            self.language.identity().id,
        ));
        self.outputs = Default::default();
        self.pins = Default::default();
        self.file_coverage = Default::default();
        self.history.clear();
        self.retained_bytes = 0;
        false
    }

    pub async fn open_janet(&mut self) -> Option<()> {
        let d = self.durable.as_mut()?;
        if d.scope.is_revoked() || !self.sessions.preludes.snapshot().is_empty() {
            return None;
        }
        let expected = match d.phase {
            Phase::Idle { .. } => return Some(()),
            Phase::Lost => return None,
            Phase::Cold(expected) => expected,
        };
        let version = d.version;
        let command = self.language.runner_command().ok()?;
        let open = RunnerExecutor::open_janet(command, &self.store, &d.scope, |meta| {
            if meta.generation == 0 || meta.generation == u64::MAX || meta.usage.is_some() {
                return None;
            }
            let locks = GenerationContracts::unpack(
                &meta.reservations,
                &self.catalog,
                self.language.as_ref(),
            )?;
            (self.catalog.version() == version).then_some((meta.generation, locks))
        });
        let opened = tokio::select! {
            biased;
            _ = d.scope.revoked() => return None,
            ready = open => ready.map_err(|reason| d.failure = Some(reason.to_string())).ok()?,
        };
        if expected.is_some_and(|f| f != opened.frontier)
            || self.catalog.version() != version
            || d.scope.is_revoked()
        {
            return None;
        }
        if let Some((generation, locks)) = opened.restored {
            self.generation = generation;
            *self.meta.contracts.lock().unwrap() = locks;
            d.restored = true;
        }
        self.executor = Some(opened.executor);
        self.next_submission = opened.frontier.submission;
        d.phase = Phase::Idle {
            cursor: opened.cursor,
            frontier: opened.frontier,
            live_only: false,
        };
        self.sync_meta();
        Some(())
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
        contracts: &GenerationContracts,
        submission: Option<u64>,
    ) -> Option<Attempt<impl Send + use<>>> {
        let d = self.durable.as_mut()?;
        let Phase::Idle {
            cursor,
            mut frontier,
            ..
        } = std::mem::replace(&mut d.phase, Phase::Lost)
        else {
            return None;
        };
        frontier.attempt = frontier.attempt.checked_add(1)?;
        if let Some(id) = submission {
            frontier.submission = id;
        }
        let meta = contracts
            .pack(&self.catalog)
            .map(|reservations| ResumeMeta {
                generation: self.generation,
                usage: self.usage,
                reservations,
            });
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
            meta,
            run_id: run.id().to_owned(),
            _ticket: ticket,
        })
    }
}

pub(super) struct Attempt<T> {
    flight: Flight,
    frontier: Frontier,
    meta: Option<ResumeMeta>,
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
                let save = match (report.image, self.meta) {
                    (Some(body), Some(meta)) => Save::Image {
                        offer: report.offer,
                        frontier,
                        meta,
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
                            live_only,
                        };
                    }
                }
            }
        }
        complete
    }
}
