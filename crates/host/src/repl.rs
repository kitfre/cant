//! Persistent REPL workspace lifecycle, history, formatting, and multi-session manager.

mod catalog;
mod completion;
mod display;
mod durable;
pub(crate) mod modules;
use crate::adapter::AdapterHub;
use crate::capability::{
    Arguments, CallContext, Capability, CapabilityCatalog, CapabilityMeta, FileCoverageLedger,
};
use crate::comms::CommsHub;
use crate::config::GuestId;
use crate::executor::{
    encode_execution, ConsoleEntry, Dispatch, ExecutorError, PrepareError, RunnerExecutor,
};
use crate::jobs::JobManager;
use crate::language::{
    BindingPlan, Execution, Exposure, GuestLanguage, Language, Managed, Presentation,
};
use crate::sessions::driver::InteractiveLaunchConfig;
use crate::sessions::reply_routes::Snapshot;
use crate::sessions::{JanetObservation, ReplAdmission, SessionManager};
use crate::store::{RestartEvent, StateStore};
use cant_protocol::daemon::{
    AdapterScope, ReplLaunchId, ReplRequest, ReplRoomRoute, ReplToolResponse, RestartReason,
    WorkspaceKey, WorkspaceSummary,
};
use cant_protocol::display::Display;
use cant_protocol::runner::{
    Bindings, BudgetExceeded, ConsoleLevel, Program, RunnerExecution, RunnerReplOp, RunnerUsage,
    MAX_INPUTS_BYTES, MAX_SOURCE_BYTES,
};
use catalog::{CallCatalog, GenerationContracts, WorkspaceCatalog};
pub(crate) use durable::ManagedWorkspaces;
#[doc(hidden)]
pub use durable::WorkspaceCheckpointStats;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use uuid::Uuid;

const MAX_HISTORY_ENTRIES: usize = 100;
const MAX_HISTORY_BYTES: usize = 1024 * 1024;
const MAX_HISTORY_SOURCE_REPLY_BYTES: usize = 32 * 1024;
const MAX_REPLY_BYTES: usize = 50 * 1024;
const MAX_REPLY_LINES: usize = 2_000;

#[derive(Debug, Clone)]
struct Submission {
    id: u64,
    generation: u64,
    source: String,
    status: &'static str,
    duration_ms: u64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct WorkspaceLiveState {
    pub(crate) generation: u64,
    active: bool,
    pub(crate) usage: Option<RunnerUsage>,
    pub(crate) durable_evaluations: u64,
    pub(crate) durability: Option<&'static str>,
    pub(crate) approx_bytes: Option<u64>,
}

impl Default for WorkspaceLiveState {
    fn default() -> Self {
        Self {
            generation: 1,
            active: false,
            usage: None,
            durable_evaluations: 0,
            durability: None,
            approx_bytes: None,
        }
    }
}

/// Synchronized snapshot view of a workspace, shared with listings and capability calls.
/// `generation`, `active`, and `usage` update under one short lock so concurrent readers
/// never observe a new generation paired with the prior generation's usage.
pub struct WorkspaceMeta {
    session_id: String,
    cwd: String,
    workspace_id: String,
    pub(crate) language: Language,
    state: std::sync::Mutex<WorkspaceLiveState>,
    contracts: std::sync::Mutex<GenerationContracts>,
    pub(crate) ptys: crate::capabilities::pty::Terminals,
    // A durable scope need not be a managed launch (e.g. a room workspace).
    authority: Option<(crate::store::checkpoints::ScopeGuard, Option<ReplLaunchId>)>,
}

#[cfg(test)]
impl Default for WorkspaceMeta {
    fn default() -> Self {
        Self::new(
            String::new(),
            Path::new(""),
            String::new(),
            crate::language::JANET,
        )
    }
}

impl WorkspaceMeta {
    fn new(session_id: String, cwd: &Path, workspace_id: String, language: Language) -> Self {
        Self {
            session_id,
            cwd: cwd.to_string_lossy().into_owned(),
            workspace_id,
            language,
            state: Default::default(),
            contracts: Default::default(),
            ptys: Default::default(),
            authority: None,
        }
    }

    pub(crate) fn managed_caller(
        &self,
    ) -> Option<(&ReplLaunchId, &crate::store::checkpoints::ScopeGuard)> {
        let (scope, launch) = self.authority.as_ref()?;
        Some((launch.as_ref()?, scope))
    }

    pub(crate) fn module_scope(&self) -> Option<&crate::store::checkpoints::ScopeGuard> {
        self.authority.as_ref().map(|(scope, _)| scope)
    }

    // Neither a plain key nor a room route proves a managed launch.
    pub(crate) fn allows_session_tools(&self) -> bool {
        self.language
            .integration()
            .exposure
            .allows_session(self.managed_caller().is_some())
    }

    fn adapter_registrations(
        &self,
        adapters: &AdapterHub,
    ) -> Vec<(AdapterScope, Arc<dyn Capability>)> {
        if !self.allows_session_tools() {
            Vec::new()
        } else if let Some((id, _)) = self.managed_caller() {
            adapters.managed_registrations(id)
        } else {
            adapters.scoped_registrations(Some(&self.session_id))
        }
    }

    pub(crate) fn live_state(&self) -> WorkspaceLiveState {
        *self.state.lock().unwrap()
    }

    pub(crate) fn snapshot(&self) -> WorkspaceSummary {
        let state = self.live_state();
        WorkspaceSummary {
            session_id: self.session_id.clone(),
            cwd: self.cwd.clone(),
            language: self.language.id.into(),
            workspace_id: self.workspace_id.clone(),
            generation: state.generation,
            active: state.active,
            usage: state.usage,
            durability: state.durability.map(str::to_owned),
            approx_bytes: state.approx_bytes,
        }
    }
}

enum WorkspaceLoss {
    Cancelled,
    CatalogChanged,
    RuntimeFailure {
        submission_id: Option<u64>,
        error: String,
        console: Vec<ConsoleEntry>,
    },
    BudgetExceeded {
        submission_id: Option<u64>,
        exceeded: BudgetExceeded,
        console: Vec<ConsoleEntry>,
    },
}

impl WorkspaceLoss {
    fn reason(&self) -> RestartReason {
        match self {
            Self::Cancelled => RestartReason::Cancelled,
            Self::CatalogChanged => RestartReason::CatalogChanged,
            Self::RuntimeFailure { .. } => RestartReason::RuntimeFailure,
            Self::BudgetExceeded { exceeded, .. } => exceeded.kind.into(),
        }
    }
}

struct ReplWorkspace {
    workspace_id: String,
    session_id: String,
    cwd: PathBuf,
    disabled_namespaces: Vec<String>,
    worker_driver: String,
    language: Arc<dyn GuestLanguage>,
    catalog: Arc<CapabilityCatalog>,
    adapters: Arc<AdapterHub>,
    jobs: Arc<JobManager>,
    comms: Arc<CommsHub>,
    sessions: Arc<SessionManager>,
    store: Arc<StateStore>,
    meta: Arc<WorkspaceMeta>,
    file_coverage: Arc<FileCoverageLedger>,
    outputs: Arc<crate::capabilities::output::OutputStore>,
    pins: Arc<crate::capabilities::workspace::Pins>,
    executor: Option<RunnerExecutor>,
    durable: Option<durable::Durable>,
    budgets: crate::config::ReplBudgets,
    last_activity: Instant,
    weak_self: std::sync::Weak<Mutex<ReplWorkspace>>,
    installed_catalog: Option<WorkspaceCatalog>,
    generation: u64,
    /// Last runner-reported usage in this generation; it survives the runner's death
    /// so a restart can record what was lost.
    usage: Option<RunnerUsage>,
    next_submission: u64,
    history: VecDeque<Submission>,
    retained_bytes: usize,
}

enum Turn {
    Standard(Snapshot),
    Janet(Option<Box<Plan>>),
}

struct Plan {
    catalog: CallCatalog,
    contracts: GenerationContracts,
    reservations: Option<Vec<u8>>,
}

impl ReplWorkspace {
    fn check_attachment(&self, disabled_namespaces: &[String]) -> Result<(), String> {
        // Changing policy here would invalidate the live generation even on inspect.
        // Don't grant a namespace disabled by either side, or copy another client's env.
        if disabled_namespaces
            .iter()
            .any(|ns| !self.disabled_namespaces.contains(ns))
        {
            return Err(
                "Attached workspace has incompatible disabled namespaces; use a separate session."
                    .into(),
            );
        }
        Ok(())
    }

    fn new(key: WorkspaceKey, manager: &ReplManager, language: Arc<dyn GuestLanguage>) -> Self {
        let WorkspaceKey {
            session_id,
            cwd,
            disabled_namespaces,
            worker_driver,
            ..
        } = key;
        let cwd = PathBuf::from(cwd);
        let workspace_id = Uuid::new_v4().to_string();
        let meta = Arc::new(WorkspaceMeta::new(
            session_id.clone(),
            &cwd,
            workspace_id.clone(),
            language.identity(),
        ));
        Self {
            workspace_id,
            session_id,
            cwd,
            disabled_namespaces,
            worker_driver,
            language,
            catalog: Arc::clone(&manager.catalog),
            adapters: Arc::clone(&manager.adapters),
            jobs: Arc::clone(&manager.jobs),
            comms: Arc::clone(&manager.comms),
            sessions: Arc::clone(&manager.sessions),
            store: Arc::clone(&manager.store),
            meta,
            file_coverage: Arc::new(FileCoverageLedger::default()),
            outputs: Default::default(),
            pins: Default::default(),
            executor: None,
            durable: None,
            budgets: manager.budgets,
            last_activity: Instant::now(),
            weak_self: std::sync::Weak::new(),
            installed_catalog: None,
            generation: 1,
            usage: None,
            next_submission: 0,
            history: VecDeque::new(),
            retained_bytes: 0,
        }
    }

    fn sync_meta(&mut self) {
        let executor = self.executor.as_ref();
        let active = executor.is_some_and(|e| e.is_alive());
        // Reset, loss and idle reaping can preserve this metadata object. A
        // restored guest may keep an ID, never the worker's controlling TTY.
        if !active {
            self.meta.ptys.clear();
        }
        if let Some(usage) = executor.and_then(RunnerExecutor::usage) {
            self.usage = Some(usage);
        }
        let durable = self.durable.as_ref();
        *self.meta.state.lock().unwrap() = WorkspaceLiveState {
            generation: self.generation,
            active,
            usage: self.usage,
            durable_evaluations: durable.map_or(0, durable::Durable::completed_evaluations),
            durability: durable.map(durable::Durable::durability_label),
            approx_bytes: durable.and_then(durable::Durable::approx_bytes),
        };
    }

    fn record_restart(&self, reason: RestartReason, usage: Option<RunnerUsage>) {
        let usage = usage.unwrap_or_default();
        self.store.record_restart(RestartEvent {
            reason,
            session_id: self.session_id.clone(),
            cwd: self.cwd.to_string_lossy().into_owned(),
            evaluations: usage.evaluations,
            source_bytes: usage.source_bytes,
            timestamp_ms: crate::now_ms(),
        });
    }

    fn remember(&mut self, sub: Submission) {
        self.retained_bytes += sub.source.len();
        self.history.push_back(sub);
        while self.history.len() > MAX_HISTORY_ENTRIES || self.retained_bytes > MAX_HISTORY_BYTES {
            if let Some(evicted) = self.history.pop_front() {
                self.retained_bytes = self.retained_bytes.saturating_sub(evicted.source.len());
            }
        }
    }

    fn durable(&self) -> bool {
        self.durable.is_some()
    }

    async fn clear_workspace(&mut self) -> (u64, u64) {
        self.history.clear();
        self.pins = Default::default();
        // Durable registrations are weak. A revoked slot must not remove
        // pins already registered by its replacement.
        if !self.durable() {
            self.sessions.unregister_pins(&self.session_id);
            if let Some(canonical) = self.sessions.resolve_live_codex_session(&self.session_id) {
                self.sessions.unregister_pins(&canonical);
            }
        }
        self.retained_bytes = 0;
        self.drop_executor().await
    }

    async fn drop_executor(&mut self) -> (u64, u64) {
        let from = self.generation;
        let executor = self.executor.take();
        self.meta.ptys.shutdown().await;
        if let Some(mut exec) = executor {
            exec.dispose().await;
        }
        self.installed_catalog = None;
        *self.meta.contracts.lock().unwrap() = Default::default();
        self.outputs = Default::default();
        self.generation += 1;
        self.usage = None;
        self.sync_meta();
        (from, self.generation)
    }

    fn read_history(
        &self,
        id: Option<u64>,
        offset: Option<usize>,
        limit: Option<usize>,
    ) -> ReplToolResponse {
        let suffix = self
            .durable
            .as_ref()
            .map_or("", durable::Durable::header_suffix);
        if let Some(target_id) = id {
            if let Some(entry) = self.history.iter().find(|e| e.id == target_id) {
                let (source, truncated) =
                    truncate_utf8(&entry.source, MAX_HISTORY_SOURCE_REPLY_BYTES);
                let meta = json!({
                    "id": entry.id,
                    "generation": entry.generation,
                    "sourceBytes": entry.source.len(),
                    "status": entry.status,
                    "durationMs": entry.duration_ms,
                    "sourceTruncated": truncated,
                });
                let text = format!(
                    "repl · {} · g{} · ok{suffix}\n\n{}\n\nSource:\n{}",
                    self.workspace_id,
                    self.generation,
                    self.language.format_metadata(&meta),
                    source
                );
                return ReplToolResponse {
                    text,
                    is_error: false,
                    workspace_id: self.workspace_id.clone(),
                    generation: self.generation,
                    submission_id: None,
                    status: "ok".into(),
                    raw_value: Some(meta),
                    completion_names: Vec::new(),
                };
            } else {
                let text = format!(
                    "repl · {} · g{} · error{suffix}\n\nReplHistoryError: Submission #{target_id} is not retained in this workspace.",
                    self.workspace_id, self.generation
                );
                return ReplToolResponse {
                    text,
                    is_error: true,
                    workspace_id: self.workspace_id.clone(),
                    generation: self.generation,
                    submission_id: None,
                    status: "error".into(),
                    raw_value: None,
                    completion_names: Vec::new(),
                };
            }
        }

        let offset = offset.unwrap_or(0);
        let limit = limit.unwrap_or(20).clamp(1, 50);
        let total = self.history.len();
        let items: Vec<Value> = self
            .history
            .iter()
            .rev()
            .skip(offset)
            .take(limit)
            .map(|e| {
                json!({
                    "id": e.id,
                    "generation": e.generation,
                    "sourceBytes": e.source.len(),
                    "status": e.status,
                    "durationMs": e.duration_ms,
                })
            })
            .collect();
        let has_more = offset + items.len() < total;
        let value = json!({
            "items": items,
            "total": total,
            "hasMore": has_more,
            "nextOffset": if has_more { json!(offset + items.len()) } else { Value::Null },
            "workspaceActive": self.executor.as_ref().is_some_and(|e| e.is_alive()),
        });
        let text = format!(
            "repl · {} · g{} · ok{suffix}\n\n{}",
            self.workspace_id,
            self.generation,
            self.language.format_metadata(&value)
        );
        ReplToolResponse {
            text,
            is_error: false,
            workspace_id: self.workspace_id.clone(),
            generation: self.generation,
            submission_id: None,
            status: "ok".into(),
            raw_value: Some(value),
            completion_names: Vec::new(),
        }
    }

    #[cfg(test)]
    async fn run(&mut self, request: ReplRequest) -> ReplToolResponse {
        let reply = self.sessions.reply_routes.snapshot(&self.session_id);
        self.run_scoped(request, Turn::Standard(reply), BTreeMap::new())
            .await
    }

    async fn run_scoped(
        &mut self,
        request: ReplRequest,
        turn: Turn,
        env: BTreeMap<String, String>,
    ) -> ReplToolResponse {
        let mut response = self.run_inner(request, turn, env).await;
        redact_reply(self.language.identity(), &mut response);
        response
    }

    async fn run_inner(
        &mut self,
        request: ReplRequest,
        turn: Turn,
        env: BTreeMap<String, String>,
    ) -> ReplToolResponse {
        // Keep the original admission epoch for every operation, even those
        // which never acquire a runner or dispatch ticket (notably History).
        if self.durable.as_ref().is_some_and(|d| d.scope.is_revoked()) {
            return self.error_reply(None, "WorkspaceExpired", durable::STALE, None);
        }
        match request {
            ReplRequest::Reset | ReplRequest::Close => {
                if let Some(d) = &self.durable {
                    if self.store.forget(&d.scope).await.is_err() {
                        return self.error_reply(
                            None,
                            "CheckpointError",
                            "Could not confirm workspace removal.",
                            None,
                        );
                    }
                }
                let (verb, reason, state) = if matches!(request, ReplRequest::Reset) {
                    ("restarted", "reset", "empty")
                } else {
                    ("closed", "closed", "closed")
                };
                if matches!(request, ReplRequest::Reset) {
                    self.record_restart(RestartReason::Reset, self.usage);
                }
                let (from, to) = self.clear_workspace().await;
                {
                    self.durable = None;
                }
                let value = json!({"workspace":state});
                let text = format!(
                    "{}\n\nWorkspace {verb}: g{from} → g{to} ({reason}). Bindings, results, captured output, history and pins were discarded.\n\n{}",
                    self.header(None,"ok"),
                    self.language.format_metadata(&value)
                );
                return ReplToolResponse {
                    text,
                    is_error: false,
                    workspace_id: self.workspace_id.clone(),
                    generation: to,
                    submission_id: None,
                    status: "ok".into(),
                    raw_value: Some(value),
                    completion_names: Vec::new(),
                };
            }
            ReplRequest::History { id, offset, limit } => {
                return self.read_history(id, offset, limit)
            }
            _ => {}
        }
        let plan = match turn {
            Turn::Standard(reply) => match self.snapshot_catalog(&reply) {
                Ok((catalog, contracts)) => Plan {
                    catalog,
                    contracts,
                    reservations: None,
                },
                Err(loss) => return self.lost(loss).await,
            },
            Turn::Janet(Some(plan)) => *plan,
            Turn::Janet(None) => return self.janet_loss(WorkspaceLoss::Cancelled),
        };
        self.execute(request, plan, env).await
    }

    async fn lost(&mut self, loss: WorkspaceLoss) -> ReplToolResponse {
        if self.durable.is_some() {
            return self.janet_loss(loss);
        }
        let reason = loss.reason();
        let usage = match &loss {
            WorkspaceLoss::BudgetExceeded { exceeded, .. } => Some(exceeded.usage),
            _ => self.usage,
        };
        self.record_restart(reason, usage);
        let (from, to) = self.drop_executor().await;
        let message = format!("Workspace restarted: g{from} → g{to} ({}). Bindings, results and captured output were discarded. History and pins were retained. Nothing was replayed.", reason.as_str());
        let failure = match loss {
            WorkspaceLoss::RuntimeFailure {
                submission_id,
                error,
                console,
            } => Some((submission_id, error, console)),
            WorkspaceLoss::BudgetExceeded {
                submission_id,
                exceeded,
                console,
            } => Some((submission_id, exceeded.to_string(), console)),
            WorkspaceLoss::Cancelled | WorkspaceLoss::CatalogChanged => None,
        };
        let (text, submission_id) = match failure {
            Some((submission_id, error, console)) => {
                let leading = [
                    self.header(submission_id, "lost"),
                    format!("{message} External effects may remain."),
                    error,
                ];
                (
                    assemble_reply(&leading, &format_console(&console)).0,
                    submission_id,
                )
            }
            None => {
                let text = format!(
                    "{}\n\n{message}\n\nThis request wasn't executed. Continue explicitly in the new workspace.",
                    self.header(None,"lost")
                );
                (text, None)
            }
        };
        ReplToolResponse {
            text,
            is_error: true,
            workspace_id: self.workspace_id.clone(),
            generation: to,
            submission_id,
            status: "lost".into(),
            raw_value: None,
            completion_names: Vec::new(),
        }
    }

    fn plan_catalog(
        &self,
        reply: &Snapshot,
        disabled: &[String],
        rows: Vec<cant_protocol::runner::MountedPrelude>,
        contracts: &mut GenerationContracts,
    ) -> CallCatalog {
        CallCatalog::plan(
            &self.catalog,
            self.language.as_ref(),
            self.meta.adapter_registrations(&self.adapters),
            rows,
            reply,
            disabled,
            std::slice::from_mut(contracts),
        )
    }

    fn snapshot_catalog(
        &self,
        reply: &Snapshot,
    ) -> Result<(CallCatalog, GenerationContracts), WorkspaceLoss> {
        // A dropped in-flight executor must be reported as lost before accepting more work.
        if self.installed_catalog.is_some() && self.executor.is_none() {
            return Err(WorkspaceLoss::Cancelled);
        }
        let mut contracts = self.meta.contracts.lock().unwrap().clone();
        let plan = self.plan_catalog(
            reply,
            &self.disabled_namespaces,
            self.sessions
                .preludes
                .snapshot_for(self.language.identity())
                .map_err(|_| WorkspaceLoss::CatalogChanged)?,
            &mut contracts,
        );
        let refresh = self.language.live_namespaces()
            && self
                .executor
                .as_ref()
                .is_some_and(RunnerExecutor::additive_bindings);
        if self
            .installed_catalog
            .as_ref()
            .is_some_and(|prev| prev.requires_reset(&plan.installed, refresh))
            || !contracts.reserve_exports(&plan.preludes, self.language.as_ref())
        {
            return Err(WorkspaceLoss::CatalogChanged);
        }
        Ok((plan, contracts))
    }

    fn bind_catalog(
        &mut self,
        catalog: CallCatalog,
        contracts: GenerationContracts,
        env: BTreeMap<String, String>,
    ) -> Dispatch {
        let CallCatalog {
            installed,
            preludes: _,
            extra: extra_capabilities,
            exact_tools,
            projection,
            disabled_namespaces,
        } = catalog;
        self.installed_catalog = Some(installed);
        *self.meta.contracts.lock().unwrap() = contracts;

        let ctx = CallContext {
            cwd: self.cwd.clone(),
            session_id: self.session_id.clone(),
            worker_driver: self.worker_driver.clone(),
            disabled_namespaces,
            env,
            file_coverage: Arc::clone(&self.file_coverage),
            outputs: Arc::clone(&self.outputs),
            pins: Arc::clone(&self.pins),
            origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
                workspace: Arc::clone(&self.meta),
                bindings: projection,
            }),
            catalog: Arc::clone(&self.catalog),
            extra_capabilities,
            jobs: Arc::clone(&self.jobs),
            comms: Arc::clone(&self.comms),
            sessions: Arc::clone(&self.sessions),
        };

        Dispatch {
            ctx,
            exact_tools,
            scope: self.durable.as_ref().map(|d| d.scope.clone()),
        }
    }

    async fn execute(
        &mut self,
        request: ReplRequest,
        plan: Plan,
        env: BTreeMap<String, String>,
    ) -> ReplToolResponse {
        let Plan {
            mut catalog,
            contracts,
            reservations,
        } = plan;
        let mut source = String::new();
        let mut inputs = BTreeMap::new();
        let runner_op = match request {
            ReplRequest::Eval {
                code,
                inputs: values,
                ..
            } => {
                inputs = values;
                if code.len() > MAX_SOURCE_BYTES {
                    return self.error_reply(
                        None,
                        "ReplPreparationError",
                        "REPL code exceeds the 256 KiB limit.",
                        None,
                    );
                }
                let inputs_bytes = serde_json::to_vec(&inputs)
                    .map(|b| b.len())
                    .unwrap_or(usize::MAX);
                if inputs_bytes > MAX_INPUTS_BYTES {
                    return self.error_reply(
                        None,
                        "ReplPreparationError",
                        "REPL inputs exceed the 256 KiB limit.",
                        None,
                    );
                }
                source = code;
                let Some(next) = self.next_submission.checked_add(1) else {
                    return self.error_reply(
                        None,
                        "ReplPreparationError",
                        "Submission IDs exhausted. Reset the workspace.",
                        None,
                    );
                };
                RunnerReplOp::Eval {
                    submission_id: Some(next),
                    return_json: false,
                }
            }
            ReplRequest::Inspect {
                name,
                origin,
                offset,
                limit,
            } => RunnerReplOp::Inspect {
                name,
                origin,
                offset,
                limit: limit.map(|l| l.clamp(1, 50)),
            },
            ReplRequest::Search {
                query,
                origin,
                offset,
                limit,
            } => RunnerReplOp::Search {
                query,
                origin,
                offset,
                limit: limit.map(|l| l.clamp(1, 50)),
            },
            ReplRequest::Describe { name } => RunnerReplOp::Describe { name },
            ReplRequest::History { .. } | ReplRequest::Reset | ReplRequest::Close => unreachable!(),
        };

        // Once admitted, use only this call's projection. An empty search can
        // refresh the map after policy changes without submitting source.
        let show_map = match &runner_op {
            RunnerReplOp::Eval { .. } => {
                self.installed_catalog.is_none() || self.history.is_empty()
            }
            RunnerReplOp::Search {
                query,
                origin,
                offset,
                ..
            } => {
                query.as_deref().unwrap_or_default().is_empty()
                    && !matches!(origin, Some(cant_protocol::runner::ReplOrigin::User))
                    && offset.unwrap_or_default() == 0
            }
            _ => false,
        };
        let (submission_id, describe_name) = match &runner_op {
            RunnerReplOp::Eval { submission_id, .. } => (*submission_id, None),
            RunnerReplOp::Describe { name } => (None, Some(name.clone())),
            _ => (None, None),
        };

        self.last_activity = Instant::now();
        if self.executor.is_none() {
            let command = match self.language.runner_command() {
                Ok(p) => p,
                Err(msg) => return self.error_reply(None, "RunnerLaunchError", &msg, None),
            };
            self.executor =
                Some(RunnerExecutor::new(command).with_live_memory_mb(self.budgets.live_memory_mb));
        }
        let eval_input_bytes: u64 =
            (source.len() + inputs.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>()) as u64;
        let is_eval = submission_id.is_some();
        let checkpoint_mode = if self.durable.is_some() && is_eval {
            self.select_checkpoint_mode(eval_input_bytes)
        } else {
            cant_protocol::runner::CheckpointMode::Inline
        };
        let bindings = catalog.bindings();
        let execution = RunnerExecution {
            program: Program {
                format: self.language.identity().program_format.into(),
                source,
                repl: Some(runner_op),
            },
            inputs,
            script_bindings: vec![],
            bindings,
        };
        let source =
            submission_id.map(|_| crate::pool::runtime::redact(execution.program.source.clone()));
        let mut conflict = None;
        let prepared = match self
            .executor
            .as_mut()
            .unwrap()
            .prepare_with_checkpoint(
                execution,
                self.language.identity(),
                std::mem::take(&mut catalog.preludes),
                checkpoint_mode,
                modules::discover(
                    &self.meta,
                    &self.store,
                    &self.catalog,
                    catalog.projection.metas(),
                    self.sessions
                        .skill_roots()
                        .home_dir()
                        .map(Path::to_path_buf),
                    &mut conflict,
                ),
            )
            .await
        {
            Err(PrepareError::MountsChanged) => {
                return self.lost(WorkspaceLoss::CatalogChanged).await
            }
            Err(PrepareError::Frame(message)) => {
                self.sync_meta();
                return self.error_reply(None, "ReplPreparationError", &message, None);
            }
            Err(PrepareError::Startup(error)) => Err(error),
            Ok(prepared) => Ok(prepared),
        };
        // Publish the last completed submission before begin_durable installs
        // its cancellation sentinel. In-cell stats must not see that as loss.
        self.sync_meta();
        let (attempt, readonly_ticket) = if self.durable.is_some() && is_eval {
            let (Ok(run), Some(reservations)) = (&prepared, reservations) else {
                return self.janet_loss(WorkspaceLoss::Cancelled);
            };
            let Some(attempt) = self
                .begin_durable(run, reservations, submission_id, checkpoint_mode)
                .await
            else {
                return self.janet_loss(WorkspaceLoss::Cancelled);
            };
            (Some(attempt), None)
        } else if self.durable.is_some() {
            let idle = self
                .executor
                .as_mut()
                .is_some_and(RunnerExecutor::checkpoint_idle);
            let d = self.durable.as_ref().unwrap();
            if d.scope.is_revoked() || self.catalog.version() != d.version || !idle {
                return self.janet_loss(WorkspaceLoss::Cancelled);
            }
            let Ok(ticket) = self.sessions.checkpoint_ticket(&d.scope) else {
                return self.janet_loss(WorkspaceLoss::Cancelled);
            };
            if d.scope.is_revoked() {
                return self.janet_loss(WorkspaceLoss::Cancelled);
            }
            (None, Some(ticket))
        } else {
            (None, None)
        };
        let dispatch = self.bind_catalog(catalog, contracts, env);
        let projection = Arc::clone(
            &dispatch
                .ctx
                .execution()
                .expect("execution dispatch")
                .bindings,
        );
        // Record only source, never the separate literal inputs. If this future is
        // cancelled, the runner is killed on drop and the attempt stays marked lost.
        if let (Some(id), Some(source)) = (submission_id, source) {
            self.next_submission = id;
            self.remember(Submission {
                id,
                generation: self.generation,
                source,
                status: "lost",
                duration_ms: 0,
            });
        }
        let started = Instant::now();
        let mut executor = self.executor.take().unwrap();
        // A cancelled submission drops its executor without reaching sync_meta.
        struct OnCancel(Option<Arc<WorkspaceMeta>>);
        impl Drop for OnCancel {
            fn drop(&mut self) {
                if let Some(meta) = self.0.take() {
                    meta.ptys.clear();
                }
            }
        }
        let mut cancel = OnCancel(Some(self.meta.clone()));
        let project_modules = prepared.as_ref().is_ok_and(|run| run.project_modules);
        let module_warning = prepared
            .as_ref()
            .ok()
            .and_then(|run| run.module_warning)
            .or(conflict.as_deref());
        let exec_res = match prepared {
            Ok(run) if attempt.is_some() => {
                attempt
                    .unwrap()
                    .execute(self, &mut executor, run, dispatch)
                    .await
            }
            Ok(run) if self.durable.is_some() => {
                let scope = self.durable.as_ref().unwrap().scope.clone();
                tokio::select! {
                    biased;
                    _ = scope.revoked() => Err(ExecutorError::Runtime {
                        name: "WorkspaceExpired".into(),
                        message: durable::STALE.into(),
                        console: vec![],
                    }),
                    result = executor.execute_prepared(run, dispatch) => result,
                }
            }
            Ok(run) => executor.execute_prepared(run, dispatch).await,
            Err(error) => Err(error),
        };
        cancel.0 = None;
        drop(readonly_ticket);
        self.last_activity = Instant::now();
        if !executor.additive_bindings() {
            self.meta.contracts.lock().unwrap().sealed = true;
        }
        self.executor = Some(executor);
        if self.durable.as_ref().is_some_and(durable::Durable::lost) {
            self.executor = None;
        }
        self.sync_meta();
        if let Some(entry) = self
            .history
            .back_mut()
            .filter(|s| Some(s.id) == submission_id)
        {
            entry.duration_ms = started.elapsed().as_millis() as u64;
            entry.status = match &exec_res {
                Ok(_) => "ok",
                Err(ExecutorError::Guest { .. }) => "error",
                Err(ExecutorError::Runtime { .. } | ExecutorError::Budget { .. }) => "lost",
            };
        }

        match exec_res {
            Ok(mut output) => {
                let mut map = show_map.then(|| projection.intent_map());
                if project_modules {
                    modules::take_hint(&mut output.value, &mut map);
                }
                if let Some(warning) = module_warning {
                    let map = map.get_or_insert_default();
                    if !map.is_empty() {
                        map.push('\n');
                    }
                    map.push_str(warning);
                }
                let display =
                    display::take(self.language.identity(), submission_id, &mut output.value);
                let value = if let Some(name) = describe_name {
                    projection.post_describe(&name, output.value)
                } else {
                    output.value
                };
                self.format_ok_reply(submission_id, value, &output.console, display, map)
            }
            Err(ExecutorError::Guest {
                name,
                message,
                console,
            }) => {
                let message = match module_warning {
                    Some(warning) => format!("{warning}\n{message}"),
                    None => message,
                };
                self.error_reply(submission_id, &name, &message, Some(&console))
            }
            Err(ExecutorError::Runtime {
                name,
                message,
                console,
            }) => {
                self.lost(WorkspaceLoss::RuntimeFailure {
                    submission_id,
                    error: format!("{name}: {message}"),
                    console,
                })
                .await
            }
            Err(ExecutorError::Budget { exceeded, console }) => {
                self.lost(WorkspaceLoss::BudgetExceeded {
                    submission_id,
                    exceeded,
                    console,
                })
                .await
            }
        }
    }

    fn header(&mut self, submission_id: Option<u64>, status: &str) -> String {
        let sub = submission_id
            .map(|id| format!("/#{id}"))
            .unwrap_or_default();
        let suffix = self
            .durable
            .as_ref()
            .map_or("", durable::Durable::header_suffix);
        let header = format!(
            "repl · {} · g{}{sub} · {status}{suffix}",
            self.workspace_id, self.generation
        );
        let language_name = self.language.identity().name;
        let spec = self.checkpoint_spec();
        if let Some(d) = &mut self.durable {
            return header + &d.take_notice(language_name, spec);
        }
        header
    }

    fn error_reply(
        &mut self,
        submission_id: Option<u64>,
        name: &str,
        message: &str,
        guest_console: Option<&[ConsoleEntry]>,
    ) -> ReplToolResponse {
        let mut leading = vec![self.header(submission_id, "error")];
        if guest_console.is_some()
            && submission_id.is_some()
            && (!self.durable() || self.executor.is_some())
        {
            leading.push(
                "Workspace retained; partial state and external effects may remain. Inspect before retrying.".into(),
            );
        }
        leading.push(format!("{name}: {message}"));
        ReplToolResponse {
            text: assemble_reply(&leading, &format_console(guest_console.unwrap_or_default())).0,
            is_error: true,
            workspace_id: self.workspace_id.clone(),
            generation: self.generation,
            submission_id,
            status: "error".into(),
            raw_value: None,
            completion_names: Vec::new(),
        }
    }

    fn format_ok_reply(
        &mut self,
        submission_id: Option<u64>,
        mut value: Value,
        console: &[ConsoleEntry],
        display: Option<Display>,
        intent_map: Option<String>,
    ) -> ReplToolResponse {
        const ARROW: &str = "⇒ ";
        let mut leading = vec![self.header(submission_id, "ok")];
        leading.extend(intent_map.filter(|line| !line.is_empty()));
        let mut offset = ARROW.len();
        let mut parts: Vec<String> = Vec::new();

        if submission_id.is_some()
            && value.get("kind").and_then(Value::as_str)
                == Some(self.language.identity().program_format)
            && value.get("preview").and_then(Value::as_str).is_some()
        {
            if let Some(hint) = value.get("resultHint").and_then(Value::as_str) {
                offset += hint.len() + SEPARATOR.len();
                parts.push(hint.to_string());
            } else if value.get("truncated").and_then(Value::as_bool) == Some(true) {
                leading.push(
                    "Value preview truncated; retain the value in a definition and inspect smaller parts.".into(),
                );
            }
            let preview = value.get("preview").and_then(Value::as_str).unwrap();
            parts.push(format!("{ARROW}{preview}"));
        } else if !value.is_null() {
            parts.push(self.language.format_metadata(&value));
        }

        parts.extend(format_console(console));
        let (text, body_start) = assemble_reply(&leading, &parts);
        if let Some(wire) =
            display.and_then(|d| display::rebased(d, &value, &text, body_start, offset))
        {
            value["display"] = wire;
        }
        ReplToolResponse {
            text,
            is_error: false,
            workspace_id: self.workspace_id.clone(),
            generation: self.generation,
            submission_id,
            status: "ok".into(),
            raw_value: Some(value),
            completion_names: Vec::new(),
        }
    }
}

fn redact_reply(language: crate::language::Language, reply: &mut ReplToolResponse) {
    // Compare bytes, not lengths. Only marked replies need an original for
    // comparison, and only until the first change (including raw keys).
    let mut display = reply
        .raw_value
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|raw| raw.remove("display"))
        .filter(|_| !reply.is_error && reply.status == "ok" && reply.submission_id.is_some());
    reply.text = redact_text(std::mem::take(&mut reply.text), &mut display);
    if let Some(value) = &mut reply.raw_value {
        // A Janet view is a separate, all-or-nothing document. Never rebuild it
        // with substituted keys, or discard it for changes to console text.
        let view = value
            .as_object_mut()
            .filter(|_| language.integration().presentation == Presentation::AtomicView)
            .and_then(|raw| raw.remove("view"));
        redact_value(value, &mut display);
        if let Some(view) = view.filter(|v| unchanged_view(v, crate::pool::runtime::redact)) {
            value["view"] = view;
        }
        if let Some(wire) = display {
            value["display"] = wire;
        }
    }
}

fn unchanged_view(value: &Value, redact: fn(String) -> String) -> bool {
    match value {
        Value::String(text) => redact(text.clone()) == *text,
        Value::Array(items) => items.iter().all(|v| unchanged_view(v, redact)),
        Value::Object(fields) => fields
            .iter()
            .all(|(key, v)| redact(key.clone()) == *key && unchanged_view(v, redact)),
        _ => true,
    }
}

fn redact_text(text: String, display: &mut Option<Value>) -> String {
    let original = display.as_ref().map(|_| text.clone());
    let clean = crate::pool::runtime::redact(text);
    if original.is_some_and(|before| before != clean) {
        *display = None;
    }
    clean
}

fn redact_value(value: &mut Value, display: &mut Option<Value>) {
    match value {
        Value::String(s) => *s = redact_text(std::mem::take(s), display),
        Value::Array(a) => a.iter_mut().for_each(|v| redact_value(v, display)),
        Value::Object(map) => {
            for (key, mut v) in std::mem::take(map) {
                redact_value(&mut v, display);
                map.insert(redact_text(key, display), v);
            }
        }
        _ => (),
    }
}

const EVAL_SCRIPT_DEFAULT_TIMEOUT_MS: u64 = 30_000;
const EVAL_SCRIPT_MIN_TIMEOUT_MS: u64 = 1_000;
const EVAL_SCRIPT_MAX_TIMEOUT_MS: u64 = 120_000;

pub struct EvalScriptOutcome {
    pub ok: bool,
    pub value: Option<Value>,
    pub error: Option<String>,
    pub console: Vec<String>,
    pub duration_ms: u64,
}

fn format_script_console(entries: &[ConsoleEntry]) -> Vec<String> {
    entries
        .iter()
        .map(|entry| {
            entry
                .values
                .iter()
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => serde_json::to_string(other).unwrap_or_default(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

fn format_console(entries: &[ConsoleEntry]) -> Vec<String> {
    entries
        .iter()
        .map(|entry| {
            let label = match entry.level {
                ConsoleLevel::Log => "print",
                ConsoleLevel::Warn => "print.warn",
                ConsoleLevel::Error => "print.error",
            };
            let body = entry
                .values
                .iter()
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => serde_json::to_string(other).unwrap_or_default(),
                })
                .collect::<Vec<_>>()
                .join(" ");
            format!("{label}: {body}")
        })
        .collect()
}

fn truncate_utf8(text: &str, max_bytes: usize) -> (&str, bool) {
    if text.len() <= max_bytes {
        return (text, false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

const SEPARATOR: &str = "\n\n";

/// The body offset is available only if the *entire* body survived.
fn assemble_reply(leading: &[String], parts: &[String]) -> (String, Option<usize>) {
    let prefix = leading.join(SEPARATOR);
    if parts.is_empty() {
        return (prefix, None);
    }
    let body = parts.join(SEPARATOR);
    let suffix = "\n[REPL output truncated; return smaller values or paginate inspection/history.]";
    let byte_budget = MAX_REPLY_BYTES
        .saturating_sub(prefix.len())
        .saturating_sub(suffix.len())
        .saturating_sub(SEPARATOR.len());
    let line_budget = MAX_REPLY_LINES.saturating_sub(prefix.lines().count() + 3);

    let mut out = String::new();
    let mut truncated = false;
    for (idx, line) in body.split('\n').enumerate() {
        if idx >= line_budget {
            truncated = true;
            break;
        }
        let extra = if idx == 0 { line.len() } else { line.len() + 1 };
        if out.len() + extra > byte_budget {
            let rem = byte_budget.saturating_sub(out.len() + usize::from(idx > 0));
            if rem > 0 {
                if idx > 0 {
                    out.push('\n');
                }
                let (slice, _) = truncate_utf8(line, rem);
                out.push_str(slice);
            }
            truncated = true;
            break;
        }
        if idx > 0 {
            out.push('\n');
        }
        out.push_str(line);
    }

    if truncated {
        (format!("{prefix}{SEPARATOR}{out}{suffix}"), None)
    } else if out.is_empty() {
        (prefix, None)
    } else {
        let start = prefix.len() + SEPARATOR.len();
        (format!("{prefix}{SEPARATOR}{out}"), Some(start))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ReplTarget<'a> {
    Plain,
    Attached(&'a str),
    Room(&'a ReplRoomRoute),
    Managed(&'a ReplLaunchId),
}

pub(crate) struct AdmittedRequest<'a> {
    pub request: &'a ReplRequest,
    pub language: Language,
}

// A route epoch proves freshness at admission; only the stable partition
// belongs in the workspace key.
#[derive(Clone, PartialEq, Eq, Hash)]
struct SlotKey {
    guest: &'static str,
    sid: String,
    cwd: String,
    partition: crate::store::checkpoints::Partition,
}
impl SlotKey {
    fn matches(&self, key: &WorkspaceKey) -> bool {
        self.guest == key.language && self.sid == key.session_id && self.cwd == key.cwd
    }
}

type Slots = Mutex<HashMap<SlotKey, WorkspaceSlot>>;
struct WorkspaceSlot {
    watch: Option<durable::Watch>,
    meta: Arc<WorkspaceMeta>,
    workspace: Arc<Mutex<ReplWorkspace>>,
}

impl WorkspaceSlot {
    fn visible(&self) -> bool {
        if let Some(watch) = &self.watch {
            return watch.published && !watch.scope.is_revoked();
        }
        true
    }
}

/// Manages isolated workspaces by guest, original session, cwd and optional room.
pub struct ReplManager {
    pub(crate) pool_config: crate::config::CantConfig,
    language: Arc<dyn GuestLanguage>,
    additional_guests: Vec<Arc<dyn GuestLanguage>>,
    catalog: Arc<CapabilityCatalog>,
    adapters: Arc<AdapterHub>,
    jobs: Arc<JobManager>,
    store: Arc<StateStore>,
    comms: Arc<CommsHub>,
    sessions: Arc<SessionManager>,
    workspaces: Arc<Slots>,
    checkpoints: bool,
    budgets: crate::config::ReplBudgets,
    janet_runner_pin: Option<&'static str>,
    monty_runner_pin: Option<&'static str>,
    lua_runner_pin: Option<&'static str>,
    language_switch_lock: Arc<tokio::sync::Mutex<()>>,
}

impl ReplManager {
    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self::with_store(
            Arc::new(crate::language::StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(
                crate::jobs::driver::WorkerDriverRegistry::new(),
            ))),
            Arc::new(StateStore::in_memory()),
        )
    }

    #[cfg(test)]
    pub(crate) fn for_test_monty() -> Self {
        Self::with_store(
            Arc::new(crate::language::StubMontyLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(
                crate::jobs::driver::WorkerDriverRegistry::new(),
            ))),
            Arc::new(StateStore::in_memory()),
        )
    }

    pub fn with_store(
        language: Arc<dyn GuestLanguage>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
    ) -> Self {
        Self::with_launch(
            language,
            catalog,
            adapters,
            jobs,
            store,
            InteractiveLaunchConfig::default(),
        )
    }

    pub(crate) fn with_launch(
        language: Arc<dyn GuestLanguage>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
        launch: InteractiveLaunchConfig,
    ) -> Self {
        Self::build(language, Vec::new(), catalog, adapters, jobs, store, launch)
    }

    /// Explicit mixed-host opt-in. Make both guests known during session restore,
    /// without changing the primary guest for ordinary daemon requests.
    #[doc(hidden)]
    pub fn with_mixed_guests(
        primary: Arc<dyn GuestLanguage>,
        js: Arc<dyn GuestLanguage>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
        launch: InteractiveLaunchConfig,
    ) -> Result<Self, String> {
        Self::with_mixed_guests_list(primary, vec![js], catalog, adapters, jobs, store, launch)
    }

    /// Explicit mixed-host opt-in supporting multiple secondary guests (e.g.
    /// PsychoScript and Monty alongside a Janet primary).
    #[doc(hidden)]
    pub fn with_mixed_guests_list(
        primary: Arc<dyn GuestLanguage>,
        additional: Vec<Arc<dyn GuestLanguage>>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
        launch: InteractiveLaunchConfig,
    ) -> Result<Self, String> {
        if primary.identity().guest() != Some(GuestId::Janet) || additional.is_empty() {
            return Err("Expected a Janet primary and at least one secondary guest.".into());
        }
        let mut seen = Vec::new();
        for guest in &additional {
            let Some(id) = guest.identity().guest() else {
                return Err("Expected known secondary guest language.".into());
            };
            if id == GuestId::Janet || seen.contains(&id) {
                return Err(format!(
                    "Duplicate or invalid secondary guest '{}'.",
                    id.as_str()
                ));
            }
            seen.push(id);
        }
        Self::build(primary, additional, catalog, adapters, jobs, store, launch)
            .with_durable_checkpoints()
    }

    fn build(
        language: Arc<dyn GuestLanguage>,
        additional_guests: Vec<Arc<dyn GuestLanguage>>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
        launch: InteractiveLaunchConfig,
    ) -> Self {
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let mut sessions = SessionManager::build_with_languages(
            Arc::clone(&comms),
            launch,
            Some(Arc::clone(&store)),
            Arc::clone(&jobs),
            language.identity(),
            additional_guests
                .iter()
                .map(|guest| guest.identity())
                .collect(),
        );
        sessions.adapters = Arc::clone(&adapters);
        let sessions = Arc::new(sessions);
        let budgets = store.persistence_config().repl_budgets();
        Self {
            pool_config: Default::default(),
            language,
            additional_guests,
            catalog,
            adapters,
            jobs,
            store,
            comms,
            sessions,
            workspaces: Default::default(),
            checkpoints: false,
            budgets,
            janet_runner_pin: None,
            monty_runner_pin: None,
            lua_runner_pin: None,
            language_switch_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    // The previous epoch is fully shut down and we own the socket again.
    // Retain the configured language, catalog and drivers, not stopped jobs,
    // runners or session state. Rehydrate from the same store as a normal boot.
    pub(crate) fn reopen(&self) -> Result<Arc<Self>, String> {
        let mut persistence = self.pool_config.persistence.clone();
        persistence.enabled = self.store.is_persistent();
        persistence.data_dir = self.store.data_dir().map(Path::to_owned);
        let (store, notice) = StateStore::open(&persistence).map_err(|e| e.to_string())?;
        if let Some(notice) = notice {
            eprintln!("[cantd] {notice}");
        }
        let manager = Self::build(
            self.language.clone(),
            self.additional_guests.clone(),
            self.catalog.clone(),
            self.adapters.clone(),
            Arc::new(JobManager::new(self.jobs.drivers.clone())),
            Arc::new(store),
            self.sessions.launch.clone(),
        )
        .with_pool_config(self.pool_config.clone())
        .with_repl_budgets(self.budgets)
        .with_janet_runner_pin(self.janet_runner_pin)
        .with_monty_runner_pin(self.monty_runner_pin)
        .with_lua_runner_pin(self.lua_runner_pin);
        let manager = if self.checkpoints {
            manager.with_durable_checkpoints()?
        } else {
            manager
        };

        Ok(Arc::new(manager))
    }

    pub fn with_pool_config(mut self, cfg: crate::config::CantConfig) -> Self {
        self.budgets = cfg.persistence.repl_budgets();
        self.pool_config = cfg;
        self
    }

    pub fn with_janet_runner_pin(mut self, pin: Option<&'static str>) -> Self {
        self.janet_runner_pin = pin;
        self
    }

    pub fn with_lua_runner_pin(mut self, pin: Option<&'static str>) -> Self {
        self.lua_runner_pin = pin;
        self
    }

    pub fn with_monty_runner_pin(mut self, pin: Option<&'static str>) -> Self {
        self.monty_runner_pin = pin;
        self
    }

    pub(crate) fn runner_pin(&self, guest: GuestId) -> Option<&'static str> {
        match guest {
            GuestId::Janet => self.janet_runner_pin,
            GuestId::Lua => self.lua_runner_pin,
            GuestId::Monty => self.monty_runner_pin,
            GuestId::PsychoScript => None,
        }
    }

    pub(crate) fn language_switch_lock(&self) -> &Arc<tokio::sync::Mutex<()>> {
        &self.language_switch_lock
    }

    pub(crate) async fn drain_session(&self, sid: &str) {
        let workspaces = {
            let mut all = self.workspaces.lock().await;
            let keys: Vec<_> = all.keys().filter(|k| k.sid == sid).cloned().collect();
            keys.into_iter()
                .filter_map(|k| all.remove(&k))
                .collect::<Vec<_>>()
        };
        for slot in workspaces {
            slot.workspace.lock().await.clear_workspace().await;
        }
    }

    /// Evaluate a stateless one-shot script in any configured guest language
    /// (`janet`, `monty`, or `psychoscript`), returning a bounded native JSON
    /// value with zero workspace or checkpoint persistence. Dropping the future
    /// (e.g. client disconnect, timeout, or daemon shutdown) kills the runner.
    #[allow(clippy::too_many_arguments)]
    pub async fn eval_script(
        &self,
        cwd: String,
        language: cant_protocol::daemon::CodeBackend,
        code: String,
        inputs: BTreeMap<String, String>,
        bindings: BTreeMap<String, cant_protocol::daemon::EvalBinding>,
        disabled_namespaces: Vec<String>,
        env: BTreeMap<String, String>,
        timeout_ms: Option<u64>,
    ) -> EvalScriptOutcome {
        const RESERVED_KEYWORDS: &[&str] = &[
            "true",
            "false",
            "null",
            "nil",
            "def",
            "fn",
            "let",
            "var",
            "const",
            "function",
            "class",
            "import",
            "from",
            "export",
            "return",
            "if",
            "elif",
            "else",
            "for",
            "while",
            "do",
            "in",
            "is",
            "not",
            "and",
            "or",
            "try",
            "except",
            "catch",
            "finally",
            "throw",
            "raise",
            "with",
            "as",
            "pass",
            "break",
            "continue",
            "del",
            "delete",
            "lambda",
            "yield",
            "await",
            "async",
            "global",
            "nonlocal",
            "assert",
            "this",
            "super",
            "new",
            "void",
            "typeof",
            "instanceof",
            "switch",
            "case",
            "default",
            "debugger",
            "eval",
            "arguments",
            "enum",
            "implements",
            "interface",
            "package",
            "private",
            "protected",
            "public",
            "static",
            "constructor",
        ];
        fn validate_binding_value(value: &Value, depth: usize) -> Result<(), String> {
            const MAX_DEPTH: usize = 64;
            const SAFE_MAX: i64 = (1i64 << 53) - 1;
            const SAFE_MIN: i64 = -SAFE_MAX;
            if depth > MAX_DEPTH {
                return Err(format!("exceeds maximum nesting depth ({MAX_DEPTH})"));
            }
            match value {
                Value::Null | Value::Bool(_) | Value::String(_) => Ok(()),
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        if !(SAFE_MIN..=SAFE_MAX).contains(&i) {
                            return Err(format!(
                                "integer {i} outside safe JSON integer range ({SAFE_MIN}..={SAFE_MAX})"
                            ));
                        }
                        Ok(())
                    } else if let Some(u) = n.as_u64() {
                        if u > SAFE_MAX as u64 {
                            return Err(format!(
                                "integer {u} outside safe JSON integer range ({SAFE_MIN}..={SAFE_MAX})"
                            ));
                        }
                        Ok(())
                    } else {
                        let f = n.as_f64().ok_or("invalid JSON number")?;
                        if !f.is_finite() || f.abs() >= (1u64 << 53) as f64 {
                            return Err(format!("float {f} must be finite with magnitude < 2^53"));
                        }
                        Ok(())
                    }
                }
                Value::Array(items) => {
                    for item in items {
                        validate_binding_value(item, depth + 1)?;
                    }
                    Ok(())
                }
                Value::Object(map) => {
                    for v in map.values() {
                        validate_binding_value(v, depth + 1)?;
                    }
                    Ok(())
                }
            }
        }
        let started = Instant::now();
        let err_outcome = |msg: String, console: Vec<String>| EvalScriptOutcome {
            ok: false,
            value: None,
            error: Some(msg),
            console,
            duration_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
        };
        if cwd.trim().is_empty() || !Path::new(&cwd).is_absolute() {
            return err_outcome(
                "InvalidRequest: cwd must be an absolute directory path".into(),
                vec![],
            );
        }
        let cwd_path = match tokio::fs::metadata(&cwd).await {
            Ok(meta) if meta.is_dir() => tokio::fs::canonicalize(&cwd)
                .await
                .unwrap_or_else(|_| PathBuf::from(&cwd)),
            Ok(_) => {
                return err_outcome(
                    format!("InvalidRequest: cwd '{cwd}' is not a directory"),
                    vec![],
                );
            }
            Err(e) => {
                return err_outcome(
                    format!("InvalidRequest: cwd '{cwd}' is not accessible: {e}"),
                    vec![],
                );
            }
        };
        if code.len() > MAX_SOURCE_BYTES {
            return err_outcome(
                format!("ReplPreparationError: Script exceeds {MAX_SOURCE_BYTES}-byte limit"),
                vec![],
            );
        }
        if serde_json::to_vec(&inputs).map_or(true, |v| v.len() > MAX_INPUTS_BYTES) {
            return err_outcome(
                format!("ReplPreparationError: Script inputs exceed {MAX_INPUTS_BYTES}-byte limit"),
                vec![],
            );
        }
        if bindings.len() > cant_protocol::runner::MAX_SCRIPT_BINDINGS {
            return err_outcome(
                format!(
                    "InvalidRequest: Too many script bindings (max {})",
                    cant_protocol::runner::MAX_SCRIPT_BINDINGS
                ),
                vec![],
            );
        }
        if serde_json::to_vec(&bindings).map_or(true, |v| {
            v.len() > cant_protocol::runner::MAX_SCRIPT_BINDINGS_BYTES
        }) {
            return err_outcome(
                format!(
                    "ReplPreparationError: Script bindings exceed {}-byte limit",
                    cant_protocol::runner::MAX_SCRIPT_BINDINGS_BYTES
                ),
                vec![],
            );
        }
        let reserved = modules::reserved_roots(&self.catalog);
        let mut schema_compiler = crate::capability::semantic::BindingSchemaCompiler::new();
        let mut script_bindings = Vec::with_capacity(bindings.len());
        for (name, binding) in bindings {
            if !cant_protocol::runner::is_valid_module_name(&name)
                || reserved.contains(&name)
                || RESERVED_KEYWORDS.contains(&name.as_str())
            {
                return err_outcome(
                    format!("InvalidRequest: Invalid or reserved script binding name '{name}'"),
                    vec![],
                );
            }
            if let Err(e) = validate_binding_value(&binding.value, 0) {
                return err_outcome(
                    format!("InvalidRequest: Invalid value for binding '{name}': {e}"),
                    vec![],
                );
            }
            let schema_type = if let Some(raw_schema) = binding.schema {
                let ty = match schema_compiler.compile(&name, &raw_schema) {
                    Ok(ty) => ty,
                    Err(e) => {
                        return err_outcome(
                            format!("InvalidRequest: Invalid schema for binding '{name}': {e}"),
                            vec![],
                        );
                    }
                };
                if let Err(e) = ty.check_at(&binding.value, &name) {
                    return err_outcome(
                        format!("InvalidRequest: Binding '{name}' failed schema validation: {e}"),
                        vec![],
                    );
                }
                match serde_json::to_value(&ty) {
                    Ok(val) => Some(val),
                    Err(e) => {
                        return err_outcome(
                            format!("InvalidRequest: Cannot encode schema for '{name}': {e}"),
                            vec![],
                        );
                    }
                }
            } else {
                None
            };
            script_bindings.push(cant_protocol::runner::ScriptBinding {
                name,
                value: binding.value,
                schema_type,
            });
        }
        if serde_json::to_vec(&script_bindings).map_or(true, |v| {
            v.len() > cant_protocol::runner::MAX_SCRIPT_BINDINGS_BYTES
        }) {
            return err_outcome(
                format!(
                    "ReplPreparationError: Compiled script bindings exceed {}-byte limit",
                    cant_protocol::runner::MAX_SCRIPT_BINDINGS_BYTES
                ),
                vec![],
            );
        }
        let provider = match self.provider(language.as_str()) {
            Ok(p) => Arc::clone(p),
            Err(msg) => return err_outcome(format!("UnsupportedLanguage: {msg}"), vec![]),
        };
        let command = match provider.runner_command() {
            Ok(cmd) => cmd,
            Err(msg) => return err_outcome(format!("RunnerLaunchError: {msg}"), vec![]),
        };
        let timeout = std::time::Duration::from_millis(
            timeout_ms
                .unwrap_or(EVAL_SCRIPT_DEFAULT_TIMEOUT_MS)
                .clamp(EVAL_SCRIPT_MIN_TIMEOUT_MS, EVAL_SCRIPT_MAX_TIMEOUT_MS),
        );
        let disabled = Self::disabled_namespaces(provider.identity(), &disabled_namespaces, None);
        let mut contracts = [GenerationContracts::default()];
        let catalog = CallCatalog::plan(
            &self.catalog,
            provider.as_ref(),
            vec![],
            vec![],
            &Default::default(),
            &disabled,
            &mut contracts,
        );
        let execution = RunnerExecution {
            program: Program {
                format: provider.identity().program_format.into(),
                source: code,
                repl: Some(RunnerReplOp::Eval {
                    submission_id: Some(1),
                    return_json: true,
                }),
            },
            inputs,
            script_bindings,
            bindings: catalog.bindings(),
        };
        let meta = Arc::new(WorkspaceMeta::new(
            String::new(),
            &cwd_path,
            String::new(),
            provider.identity(),
        ));
        *meta.contracts.lock().unwrap() = contracts.into_iter().next().unwrap();
        let ctx = CallContext {
            cwd: cwd_path,
            session_id: String::new(),
            worker_driver: String::new(),
            disabled_namespaces: catalog.disabled_namespaces,
            env,
            file_coverage: Arc::new(FileCoverageLedger::default()),
            outputs: Default::default(),
            pins: Default::default(),
            origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
                workspace: meta,
                bindings: catalog.projection,
            }),
            catalog: Arc::clone(&self.catalog),
            extra_capabilities: catalog.extra,
            jobs: Arc::clone(&self.jobs),
            comms: Arc::clone(&self.comms),
            sessions: Arc::clone(&self.sessions),
        };
        let dispatch = Dispatch {
            ctx,
            exact_tools: catalog.exact_tools,
            scope: None,
        };
        let mut executor = RunnerExecutor::new(command)
            .with_live_memory_mb(self.budgets.live_memory_mb)
            .with_timeouts(timeout, timeout);
        let run_future = async {
            let prepared = executor
                .prepare_with_checkpoint(
                    execution,
                    provider.identity(),
                    vec![],
                    cant_protocol::runner::CheckpointMode::Inline,
                    async { Ok(vec![]) },
                )
                .await
                .map_err(|err| match err {
                    PrepareError::MountsChanged => ExecutorError::Runtime {
                        name: "CatalogChanged".into(),
                        message: "Mounted preludes changed".into(),
                        console: vec![],
                    },
                    PrepareError::Startup(error) => error,
                    PrepareError::Frame(message) => ExecutorError::Guest {
                        name: "ReplPreparationError".into(),
                        message,
                        console: vec![],
                    },
                })?;
            executor.execute_prepared(prepared, dispatch).await
        };
        let result = tokio::time::timeout(timeout, run_future).await;
        drop(executor);
        let duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let mut outcome = match result {
            Err(_) => EvalScriptOutcome {
                ok: false,
                value: None,
                error: Some(format!(
                    "TimeoutError: script exceeded {}ms timeout",
                    timeout.as_millis()
                )),
                console: vec![],
                duration_ms,
            },
            Ok(Err(ExecutorError::Guest {
                name,
                message,
                console,
            }))
            | Ok(Err(ExecutorError::Runtime {
                name,
                message,
                console,
            })) => EvalScriptOutcome {
                ok: false,
                value: None,
                error: Some(format!("{name}: {message}")),
                console: format_script_console(&console),
                duration_ms,
            },
            Ok(Err(ExecutorError::Budget { exceeded, console })) => EvalScriptOutcome {
                ok: false,
                value: None,
                error: Some(format!("BudgetExceeded: {exceeded}")),
                console: format_script_console(&console),
                duration_ms,
            },
            Ok(Ok(output)) => {
                let console = format_script_console(&output.console);
                match output.value.as_object().and_then(|m| m.get("json")).cloned() {
                    Some(value) => EvalScriptOutcome {
                        ok: true,
                        value: Some(value),
                        error: None,
                        console,
                        duration_ms,
                    },
                    None => EvalScriptOutcome {
                        ok: false,
                        value: None,
                        error: Some(
                            "JsonValueError: runner did not return a JSON value (check runner binary version)"
                                .into(),
                        ),
                        console,
                        duration_ms,
                    },
                }
            }
        };
        if let Some(value) = &mut outcome.value {
            redact_value(value, &mut None);
        }
        if let Some(error) = &mut outcome.error {
            *error = crate::pool::runtime::redact(std::mem::take(error));
        }
        for line in &mut outcome.console {
            *line = crate::pool::runtime::redact(std::mem::take(line));
        }
        outcome
    }

    pub fn store(&self) -> &Arc<StateStore> {
        &self.store
    }

    pub fn sessions(&self) -> &Arc<SessionManager> {
        &self.sessions
    }

    pub fn adapters(&self) -> &Arc<AdapterHub> {
        &self.adapters
    }

    pub(crate) fn mixed_guests(&self) -> bool {
        !self.additional_guests.is_empty()
    }

    fn provider(&self, id: &str) -> Result<&Arc<dyn GuestLanguage>, String> {
        std::iter::once(&self.language)
            .chain(self.additional_guests.iter())
            .find(|p| p.identity().id == id)
            .ok_or_else(|| {
                format!("Requested REPL language '{id}' is not available in this manager.")
            })
    }

    fn require_guest(&self, language: Language, requested: &str) -> Result<(), String> {
        if requested != language.id {
            if !self.additional_guests.is_empty() {
                return Err(format!(
                    "Requested REPL language '{requested}', but this workspace requires {}.",
                    language.name
                ));
            }
            return Err(format!(
                "Requested REPL language '{requested}', but this daemon runs {}. Reload the client or restart Cant after changing the configured language.",
                language.name
            ));
        }
        match language.integration().execution {
            Execution::Unsupported => Err(format!("Unsupported REPL language '{requested}'.")),
            Execution::Isolated if !self.checkpoints => {
                Err(format!("{} requires durable checkpoints.", language.name))
            }
            Execution::Isolated => Ok(()),
            Execution::Shared(_) => self.sessions.preludes.ready(),
        }
    }

    // Only a verified launch or room route exposes JS orchestration. Room callers
    // retain their usual visibility (including public and unbound sessions), not
    // the managed writer's adapters or replies. Plain and ToolInfo stay restricted.
    fn disabled_namespaces(
        language: Language,
        requested: &[String],
        observation: Option<&JanetObservation>,
    ) -> Vec<String> {
        let mut disabled = requested.to_vec();
        let policy = language.integration();
        let orchestration = match policy.exposure {
            Exposure::SessionId => true,
            Exposure::LaunchOnly => matches!(
                observation,
                Some(JanetObservation::Managed(_) | JanetObservation::Room(_))
            ),
            Exposure::None => false,
        };
        if !orchestration {
            disabled.extend(["agents", "sessions", "ctx.branch"].map(String::from));
        }
        if !matches!(policy.execution, Execution::Shared(_)) {
            disabled.push("room.setFn".into());
        }
        disabled
    }

    pub(crate) fn language(&self) -> &dyn GuestLanguage {
        self.language.as_ref()
    }

    pub fn catalog(&self) -> &Arc<CapabilityCatalog> {
        &self.catalog
    }

    pub fn jobs(&self) -> &Arc<JobManager> {
        &self.jobs
    }

    pub fn comms(&self) -> &Arc<CommsHub> {
        &self.comms
    }

    pub async fn run(
        &self,
        key: WorkspaceKey,
        request: ReplRequest,
    ) -> Result<ReplToolResponse, String> {
        self.run_target(key, request, ReplTarget::Plain, |_, _| ())
            .await
            .map(|(reply, ())| reply)
    }

    /// Explicit in-process selection only. A workspace key can confirm the
    /// caller's choice but never authorize a different provider.
    #[doc(hidden)]
    pub async fn run_guest(
        &self,
        guest: GuestId,
        key: WorkspaceKey,
        request: ReplRequest,
    ) -> Result<ReplToolResponse, String> {
        let provider = self.provider(guest.as_str())?;
        self.run_with_provider(provider, key, request, ReplTarget::Plain, |_, _| ())
            .await
            .map(|(reply, ())| reply)
    }

    #[doc(hidden)]
    pub async fn run_attached(
        &self,
        key: WorkspaceKey,
        workspace_id: &str,
        request: ReplRequest,
    ) -> Result<ReplToolResponse, String> {
        self.run_target(key, request, ReplTarget::Attached(workspace_id), |_, _| ())
            .await
            .map(|(reply, ())| reply)
    }

    /// Rejections return before `on_admitted`. Once admitted under the workspace
    /// lock, even a guest error returns a reply paired with the caller's receipt.
    pub(crate) async fn run_target<T>(
        &self,
        key: WorkspaceKey,
        request: ReplRequest,
        target: ReplTarget<'_>,
        on_admitted: impl FnOnce(ReplAdmission<'_>, AdmittedRequest<'_>) -> T,
    ) -> Result<(ReplToolResponse, T), String> {
        // Managed launches and room routes pin their own guest. Plain/attached
        // CLI requests on a mixed host may select any registered guest via
        // `key.language` (single-guest daemons still require `&self.language`).
        let provider = match target {
            ReplTarget::Room(route) if self.mixed_guests() => {
                match self.comms.room_backend(&key.session_id, route)? {
                    Some(backend) => self.provider(backend.as_str())?,
                    None => &self.language,
                }
            }
            ReplTarget::Managed(launch) if self.checkpoints => {
                let language = self.sessions.managed_launch_language(
                    &key.session_id,
                    &key.cwd,
                    &key.worker_driver,
                    launch,
                )?;
                self.provider(language.id)?
            }
            ReplTarget::Plain | ReplTarget::Attached(_) if self.mixed_guests() => {
                self.provider(&key.language)?
            }
            _ => &self.language,
        };
        self.run_with_provider(provider, key, request, target, on_admitted)
            .await
    }

    async fn run_with_provider<T>(
        &self,
        provider: &Arc<dyn GuestLanguage>,
        mut key: WorkspaceKey,
        request: ReplRequest,
        target: ReplTarget<'_>,
        on_admitted: impl FnOnce(ReplAdmission<'_>, AdmittedRequest<'_>) -> T,
    ) -> Result<(ReplToolResponse, T), String> {
        let language = provider.identity();
        self.require_guest(language, &key.language)?;
        if key.env.contains_key("CANT_REPL_LAUNCH") {
            return Err("REPL launch must not be forwarded in the workspace environment.".into());
        }
        let exposure = language.integration().exposure;
        if exposure != Exposure::SessionId
            && (matches!(target, ReplTarget::Attached(_))
                || (matches!(target, ReplTarget::Room(_)) && !self.mixed_guests()))
        {
            return Err("Room and attached REPL requests are not supported by this guest.".into());
        }
        let checkpoints = self.checkpoints;
        let attached = match target {
            ReplTarget::Attached(id) => Some(id),
            ReplTarget::Room(_route) if !checkpoints => {
                return Err("Room REPL routing is unavailable.".into());
            }
            ReplTarget::Managed(_launch) if !checkpoints => {
                return Err("Managed REPL routing is unavailable.".into());
            }
            _ => None,
        };
        let sid = key.session_id.clone();
        // Capture before waiting behind another submission, never borrow a later turn.
        let reply = if exposure.allows_session(matches!(target, ReplTarget::Managed(_))) {
            self.sessions.reply_routes.snapshot(&sid)
        } else {
            Snapshot::default()
        };
        let cwd_path = PathBuf::from(&key.cwd);
        // Resolve a live managed Codex thread identity (`codex-<thread>`) to its active
        // managed `sess_...` ID for pool admission and job delivery. Keep the
        // original workspace identity for MCP history and statusline keying.
        let pool_sid = self.sessions.resolve_live_codex_session(&key.session_id);
        if !checkpoints {
            self.sessions
                .check_legacy_guest(pool_sid.as_deref().unwrap_or(&sid), language)?;
        }
        let _writer = self.sessions.pool().guard_repl(
            pool_sid.as_deref().unwrap_or(&key.session_id),
            Path::new(&key.cwd),
        )?;
        let intent = if self.checkpoints {
            durable::Intent::capture(&self.sessions, &request, language)?
        } else {
            None
        };
        let selection = if self.checkpoints {
            Some(
                self.select_janet(language, &mut key, pool_sid.as_deref(), &_writer, target)
                    .await?,
            )
        } else {
            None
        };
        let scope = selection.as_ref().map(|s| &s.scope);
        let map_key = SlotKey {
            guest: language.id,
            sid: sid.clone(),
            cwd: key.cwd.clone(),
            partition: scope.map_or(crate::store::checkpoints::Partition::Unbound, |s| {
                s.partition().clone()
            }),
        };
        // Forward only this caller's environment; never retain it in the workspace.
        let incoming_env = std::mem::take(&mut key.env);
        let disabled_namespaces = Self::disabled_namespaces(
            language,
            &key.disabled_namespaces,
            selection.as_ref().map(|s| &s.observation),
        );
        let driver = key.worker_driver.clone();
        let workspace = {
            let mut guard = self.workspaces.lock().await;
            if let Some(owner) = scope {
                if owner.is_revoked() {
                    return Err(durable::STALE.into());
                }
                if let Some(slot) = guard.get_mut(&map_key) {
                    let old = slot.watch.as_ref().ok_or(durable::STALE)?;
                    if old.scope.parked() {
                        slot.resume_rotation(
                            selection.as_ref().unwrap(),
                            &self.workspaces,
                            &map_key,
                        )?;
                    } else if old.scope.is_revoked() {
                        guard.remove(&map_key);
                    } else if !old.scope.same_epoch(owner) {
                        return Err(durable::STALE.into());
                    }
                }
            }
            if let Some(id) = attached {
                guard
                    .get(&map_key)
                    .filter(|slot| slot.visible() && slot.meta.workspace_id == id)
                    .ok_or("Attached workspace no longer exists; check `cant workspaces`.")?
                    .workspace
                    .clone()
            } else {
                guard
                    .entry(map_key.clone())
                    .or_insert_with(|| {
                        let mut watch = None;
                        let mut meta = None;
                        let workspace = Arc::new_cyclic(|weak| {
                            let mut ws = ReplWorkspace::new(key, self, provider.clone());
                            ws.weak_self = weak.clone();
                            watch = selection.as_ref().map(|selected| {
                                durable::Watch::install(
                                    selected,
                                    &mut ws,
                                    &self.workspaces,
                                    map_key.clone(),
                                )
                            });
                            meta = Some(Arc::clone(&ws.meta));
                            Mutex::new(ws)
                        });
                        WorkspaceSlot {
                            watch,
                            meta: meta.unwrap(),
                            workspace,
                        }
                    })
                    .workspace
                    .clone()
            }
        };
        if let Some(previous) = selection.as_ref().and_then(|s| s.original.as_ref()) {
            if !Arc::ptr_eq(previous, &workspace) {
                return Err(durable::STALE.into());
            }
        }
        let is_close = matches!(request, ReplRequest::Close);
        let eval_meta = match &request {
            ReplRequest::Eval {
                code, tool_summary, ..
            } => Some((code.clone(), tool_summary.clone())),
            _ => None,
        };
        let admitted = if let Some(selected) = &selection {
            let pending = durable::Pending {
                slots: &self.workspaces,
                key: &map_key,
                workspace: &workspace,
                owner: &selected.scope,
                observation: &selected.observation,
                attached,
                disabled: &disabled_namespaces,
            };
            Some(pending.admit(intent, &reply).await?)
        } else {
            None
        };
        if !is_close && attached.is_none() {
            let harness = crate::comms::infer_harness_with_driver(&sid, &driver);
            self.comms.touch_peer(&sid, &cwd_path, harness);
        }
        let _active_guard = (!is_close).then(|| self.comms.acquire_active(&sid));
        let (mut ws, turn) = match admitted {
            Some(admitted) => admitted,
            None => (workspace.lock().await, Turn::Standard(reply)),
        };
        if attached.is_some() {
            if !ws.durable() {
                ws.check_attachment(&disabled_namespaces)?;
            }
        } else {
            ws.disabled_namespaces = disabled_namespaces;
            ws.worker_driver = driver;
        }
        if scope.is_some_and(|s| s.is_revoked()) {
            return Err(durable::STALE.into());
        }
        let admission = ReplAdmission::Plain(&sid);
        let admission = scope.map_or(admission, ReplAdmission::Janet);
        let receipt = on_admitted(
            admission,
            AdmittedRequest {
                request: &request,
                language,
            },
        );
        let frame_sid = pool_sid.unwrap_or_else(|| sid.clone());
        if let Some(pins) = scope.and_then(|s| self.sessions.take_carried_pins(s)) {
            ws.pins = pins;
        }
        let register = !is_close;
        let register = register
            && scope.is_none_or(|s| s.is_managed() && !matches!(request, ReplRequest::Reset));
        if register {
            self.sessions.register_pins(&frame_sid, &ws.pins, scope);
        }
        // An attachment can share the room slot. Only the routed request gets
        // hints, from the exact projection it is about to execute.
        let completions = match (target, &turn) {
            (ReplTarget::Room(route), Turn::Janet(Some(plan))) if eval_meta.is_some() => {
                Some((route, Arc::clone(&plan.catalog.projection)))
            }
            _ => None,
        };
        let mut resp = ws.run_scoped(request, turn, incoming_env).await;
        if let Some(owner) = scope {
            if owner.is_revoked() {
                durable::retire(&self.workspaces, &map_key, owner).await;
                return Ok((resp, receipt));
            }
            if let (Some((route, projection)), Some(guest)) = (completions, language.guest()) {
                // A backend switch can stale the route without revoking the slot.
                if !resp.is_error
                    && self
                        .comms
                        .check_repl_route(&sid, &route.channel_id, &route.epoch)
                        .is_ok()
                {
                    let bindings = projection.discovery();
                    resp.completion_names =
                        completion::names(guest, bindings.iter().map(|b| b.name));
                }
            }
            // Ownerless context and inboxes are SID-wide, not partitioned.
            // Never publish a passive frame or consume a sibling's suffix.
            if is_close || !owner.is_managed() {
                return Ok((resp, receipt));
            }
        }
        if is_close {
            self.sessions.unregister_pins(&frame_sid);
            if frame_sid != sid {
                self.sessions.unregister_pins(&sid);
            }
            // A managed peer belongs to its session, not to this REPL workspace.
            if !self.sessions.has_session(&sid) {
                self.comms.close_transient_peer(&sid);
            }
        } else if let Some((code, tool_summary)) = eval_meta {
            let summary = derive_repl_frame_summary(&code, tool_summary.as_deref());
            let body = format!(
                "```{}\n{}\n```\n\n{}",
                language.program_format,
                code.trim(),
                resp.text.trim()
            );
            let channel_id = self.sessions.room_channel_for_session(&frame_sid);
            let frame = Box::new(crate::store::context::NewContextFrame {
                session_id: frame_sid.clone(),
                channel_id,
                kind: crate::store::context::FrameKind::ReplEval,
                summary: Some(summary),
                body,
                pinned: false,
                refs: Some(json!({
                    "submissionId": resp.submission_id,
                    "generation": resp.generation,
                    "status": resp.status,
                    "isError": resp.is_error,
                })),
                created_at_ms: crate::now_ms(),
            });
            // Managed clients consume a single stream of settled notices. The
            // durable path must guard the destructive takes themselves: a check
            // here alone cannot protect a replacement inbox against reset.
            let ordinary = |frame| {
                self.store
                    .send(crate::store::StoreOp::AppendContextFrame(frame));
                let settled = self
                    .sessions
                    .has_session(&frame_sid)
                    .then(|| self.jobs.drain_notices(&frame_sid, true))
                    .filter(|batch| !batch.is_empty())
                    .map(|batch| crate::jobs::format_completions(&batch));
                [self.comms.take_env_delta_for_session(&sid), settled]
            };
            let suffix = if let Some(owner) = scope {
                self.store.send_janet_frame(owner, frame);
                let suffix = self.sessions.janet_suffix(owner, &sid, &frame_sid);
                if owner.is_revoked() {
                    return Ok((resp, receipt));
                }
                suffix
            } else {
                ordinary(frame)
            };
            for block in suffix.into_iter().flatten() {
                if !resp.text.is_empty() {
                    resp.text.push_str("\n\n");
                }
                resp.text.push_str(&block);
            }
            display::check_suffix(&mut resp);
        }
        Ok((resp, receipt))
    }

    async fn workspace_mutex_for_test(
        &self,
        key: &WorkspaceKey,
    ) -> Option<Arc<Mutex<ReplWorkspace>>> {
        self.workspaces
            .lock()
            .await
            .iter()
            .find(|(k, _)| {
                k.matches(key) && k.partition == crate::store::checkpoints::Partition::Unbound
            })
            .map(|(_, slot)| Arc::clone(&slot.workspace))
    }

    pub async fn list_workspaces(&self) -> Vec<WorkspaceSummary> {
        let guard = self.workspaces.lock().await;
        guard
            .values()
            .filter(|slot| slot.visible())
            .map(|slot| slot.meta.snapshot())
            .collect()
    }

    pub async fn tool_info(
        &self,
        language_id: &str,
        disabled_namespaces: &[String],
        session_id: Option<&str>,
    ) -> Result<(String, Value), String> {
        let lang = self.provider(language_id)?.as_ref();
        self.require_guest(lang.identity(), language_id)?;
        if session_id.is_some() && lang.identity().integration().exposure != Exposure::SessionId {
            return Err(format!(
                "{} discovery does not accept a session ID.",
                lang.identity().name
            ));
        }
        // Discovery has neither an authenticated launch nor a checkpoint.
        // Never consult a SID's providers, reply route or reservations here.
        let external = !self.checkpoints;
        let mut contracts = Vec::new();
        let mut reply = Default::default();
        if let Some(id) = session_id.filter(|_| external) {
            contracts.extend(
                self.workspaces
                    .lock()
                    .await
                    .values()
                    .filter(|s| s.visible() && s.meta.session_id == id)
                    .map(|s| s.meta.contracts.lock().unwrap().clone()),
            );
            reply = self.sessions.reply_routes.snapshot(id);
        }
        if contracts.is_empty() {
            contracts.push(
                if self.checkpoints && lang.identity().guest() == Some(GuestId::Janet) {
                    GenerationContracts::unscoped_janet()
                } else {
                    GenerationContracts::default()
                },
            );
        }
        let adapters = if external {
            self.adapters.scoped_registrations(session_id)
        } else {
            vec![]
        };
        let rows = self.sessions.preludes.snapshot_for(lang.identity())?;
        if self.checkpoints {
            GenerationContracts::check_builtins(&self.catalog, lang, &rows)?;
        }
        let plan = CallCatalog::plan(
            &self.catalog,
            lang,
            adapters,
            rows,
            &reply,
            &Self::disabled_namespaces(lang.identity(), disabled_namespaces, None),
            &mut contracts,
        );
        // No source or runner handshake is available here. Don't advertise an
        // external projection that cannot fit even an empty evaluation.
        if !plan.extra.is_empty() {
            encode_execution(
                "r1",
                RunnerExecution {
                    program: Program {
                        format: lang.identity().program_format.into(),
                        source: String::new(),
                        repl: Some(RunnerReplOp::Eval {
                            submission_id: Some(1),
                            return_json: false,
                        }),
                    },
                    inputs: BTreeMap::new(),
                    script_bindings: vec![],
                    bindings: plan.bindings(),
                },
                plan.preludes,
                cant_protocol::runner::CheckpointMode::Inline,
                Ok(vec![]),
            )?;
        }
        let description = plan.projection.tool_description();
        let schema = json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["op"],
            "properties": {
                "op": {
                    "type": "string",
                    "enum": ["eval", "inspect", "search", "describe", "history", "reset", "close"],
                    "description": "REPL operation to perform."
                },
                "code": {
                    "type": "string",
                    "maxLength": MAX_SOURCE_BYTES,
                    "description": lang.source_description()
                },
                "inputs": {
                    "type": "object",
                    "additionalProperties": { "type": "string" },
                    "description": lang.inputs_description()
                },
                "name": {
                    "type": "string",
                    "maxLength": 1024,
                    "description": "Binding name for inspect; required for describe."
                },
                "query": {
                    "type": "string",
                    "maxLength": 4096,
                    "description": "Search text."
                },
                "origin": {
                    "type": "string",
                    "enum": ["user", "all"],
                    "description": "Filter inspect/search bindings by origin."
                },
                "id": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "History submission id."
                },
                "offset": {
                    "type": "integer",
                    "minimum": 0
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 50
                },
                "sessionId": {
                    "type": "string",
                    "description": "Optional workspace session ID (injected automatically by hook)."
                },
                "cwd": {
                    "type": "string",
                    "description": "Optional working directory (injected automatically by hook)."
                },
                "language": {
                    "type": "string",
                    "enum": [lang.identity().id]
                }
            }
        });
        Ok((description, schema))
    }

    pub async fn shutdown(&self) {
        if self.checkpoints {
            let budget = self.sessions.drain_flush_budget();
            self.flush_deferred_checkpoints(budget).await;
        }
        self.sessions.shutdown_all();
        self.jobs.shutdown_all();
        self.sessions.finish_shutdown().await;
        if let Err(e) = self.sessions.pool().shutdown().await {
            eprintln!("[cantd] workspace shutdown: {e}");
        }
        let list: Vec<Arc<Mutex<ReplWorkspace>>> = {
            let mut guard = self.workspaces.lock().await;
            guard.drain().map(|(_, v)| v.workspace).collect()
        };
        // Dispose idle runners concurrently. Bound the tail of a stuck REPL
        // only after pooled writers have quiesced or been quarantined.
        let mut cleanup = tokio::task::JoinSet::new();
        for ws in list {
            cleanup.spawn(async move {
                ws.lock().await.clear_workspace().await;
            });
        }
        if tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while cleanup.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            cleanup.abort_all();
            eprintln!("[cantd] REPL cleanup exceeded grace period");
        }
        self.store.shutdown();
    }
}

const MAX_REPL_FRAME_SUMMARY_CHARS: usize = 120;

/// Sanitize and cap a one-line REPL frame summary (secret-redacted, control chars stripped).
fn sanitize_repl_summary(raw: &str, max_chars: usize) -> String {
    let redacted = crate::pool::runtime::redact(raw.to_owned());
    let mut out = String::new();
    let mut prev_ws = false;
    let mut count = 0usize;
    let cap = max_chars.max(1);
    for ch in redacted.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_ws && !out.is_empty() {
                if count >= cap {
                    out.pop();
                    out.push('…');
                    return out;
                }
                out.push(' ');
                count += 1;
                prev_ws = true;
            }
        } else {
            if count >= cap {
                out.pop();
                out.push('…');
                return out;
            }
            out.push(ch);
            count += 1;
            prev_ws = false;
        }
    }
    while out.ends_with(' ') {
        out.pop();
    }
    out
}

/// Extract top-level balanced S-expression forms from `code`, skipping blank space and `#` comments.
fn extract_sexp_forms(code: &str) -> Vec<&str> {
    let bytes = code.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut forms = Vec::new();
    while i < len {
        // Skip whitespace and `#` line comments.
        while i < len {
            let b = bytes[i];
            if b.is_ascii_whitespace() {
                i += 1;
            } else if b == b'#' {
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
            } else {
                break;
            }
        }
        if i >= len {
            break;
        }
        let start = i;
        let mut depth = 0usize;
        let mut in_string = false;
        let mut backtick_ticks = 0usize;
        let mut escaped = false;
        while i < len {
            let b = bytes[i];
            if backtick_ticks > 0 {
                if b == b'`' {
                    let mut run = 0usize;
                    while i + run < len && bytes[i + run] == b'`' {
                        run += 1;
                    }
                    i += run;
                    if run == backtick_ticks {
                        backtick_ticks = 0;
                    }
                    continue;
                }
                i += 1;
                continue;
            }
            if in_string {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == b'"' {
                    in_string = false;
                }
                i += 1;
                continue;
            }
            if b == b'#' {
                while i < len && bytes[i] != b'\n' {
                    i += 1;
                }
                if depth == 0 {
                    break;
                }
                continue;
            }
            if b == b'"' {
                in_string = true;
                i += 1;
                continue;
            }
            if b == b'`' {
                let mut run = 0usize;
                while i + run < len && bytes[i + run] == b'`' {
                    run += 1;
                }
                backtick_ticks = run;
                i += run;
                continue;
            }
            match b {
                b'(' | b'[' | b'{' => {
                    depth += 1;
                    i += 1;
                }
                b')' | b']' | b'}' => {
                    depth = depth.saturating_sub(1);
                    i += 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ if depth == 0 && b.is_ascii_whitespace() => {
                    break;
                }
                _ => {
                    i += 1;
                }
            }
        }
        let form = code[start..i].trim();
        if !form.is_empty() {
            forms.push(form);
        }
    }
    forms
}

/// Returns true if `s` contains an unquoted `(` (outside `"..."`, `` `...` ``, `'...'`, or `#` comments).
fn contains_unquoted_open_paren(s: &str) -> bool {
    let bytes = s.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;
    let mut backtick_ticks = 0usize;
    let mut escaped = false;
    while i < len {
        let b = bytes[i];
        if backtick_ticks > 0 {
            if b == b'`' {
                let mut run = 0usize;
                while i + run < len && bytes[i + run] == b'`' {
                    run += 1;
                }
                i += run;
                if run == backtick_ticks {
                    backtick_ticks = 0;
                }
                continue;
            }
            i += 1;
            continue;
        }
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'#' {
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'"' || b == b'\'' {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b == b'`' {
            let mut run = 0usize;
            while i + run < len && bytes[i + run] == b'`' {
                run += 1;
            }
            backtick_ticks = run;
            i += run;
            continue;
        }
        if b == b'(' {
            return true;
        }
        i += 1;
    }
    false
}

/// True for simple leading S-expression bindings like `(def repo "/workspace/demo")`
/// or `(var x 42)` whose RHS contains no nested call expression.
fn is_trivial_sexp_binding(form: &str) -> bool {
    let trimmed = form.trim();
    let Some(inner) = trimmed.strip_prefix('(') else {
        return false;
    };
    let inner = inner.strip_suffix(')').unwrap_or(inner).trim_start();
    let mut parts = inner.splitn(2, char::is_whitespace);
    let Some(head) = parts.next() else {
        return false;
    };
    if !matches!(head, "def" | "def-" | "var" | "var-" | "define") {
        return false;
    }
    let Some(rest) = parts.next().map(str::trim_start) else {
        return false;
    };
    // Binding name followed by value expression.
    let mut name_and_val = rest.splitn(2, char::is_whitespace);
    let Some(name) = name_and_val.next() else {
        return false;
    };
    if name.is_empty() || name.starts_with('(') {
        return false;
    }
    let Some(val) = name_and_val.next().map(str::trim) else {
        return false;
    };
    !val.is_empty() && !contains_unquoted_open_paren(val)
}

/// True for simple leading line assignments like `x = "..."` or `path = '/workspace/demo'`.
fn is_trivial_line_binding(line: &str) -> bool {
    let trimmed = line.trim();
    let bytes = trimmed.as_bytes();
    let Some(eq_idx) = bytes.iter().position(|&b| b == b'=') else {
        return false;
    };
    if eq_idx == 0 {
        return false;
    }
    if matches!(bytes[eq_idx - 1], b'!' | b'<' | b'>' | b'=') {
        return false;
    }
    if bytes.get(eq_idx + 1) == Some(&b'=') {
        return false;
    }
    let lhs = trimmed[..eq_idx].trim();
    if lhs.is_empty()
        || !lhs
            .bytes()
            .enumerate()
            .all(|(i, b)| (b.is_ascii_alphabetic() || b == b'_') || (i > 0 && b.is_ascii_digit()))
    {
        return false;
    }
    let rhs = trimmed[eq_idx + 1..].trim();
    !rhs.is_empty() && !contains_unquoted_open_paren(rhs)
}

/// Derive a clean, secret-redacted one-line summary for a `ReplEval` context frame.
/// Prefers `tool_summary` when non-empty; otherwise skips blank lines, `#` comments,
/// and trivial leading variable bindings to highlight the first meaningful expression.
pub(crate) fn derive_repl_frame_summary(code: &str, tool_summary: Option<&str>) -> String {
    if let Some(ts) = tool_summary {
        let cleaned = sanitize_repl_summary(ts, MAX_REPL_FRAME_SUMMARY_CHARS);
        if !cleaned.is_empty() {
            return cleaned;
        }
    }

    let first_non_comment_char = code
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('#'))
        .and_then(|l| l.chars().next());

    let candidate: Option<&str> = if first_non_comment_char == Some('(') {
        let forms = extract_sexp_forms(code);
        forms
            .iter()
            .copied()
            .find(|f| !is_trivial_sexp_binding(f))
            .or_else(|| forms.last().copied())
    } else {
        let lines: Vec<&str> = code
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .collect();
        lines
            .iter()
            .copied()
            .find(|l| !is_trivial_line_binding(l))
            .or_else(|| lines.last().copied())
    };

    let chosen = candidate
        .or_else(|| code.lines().map(str::trim).find(|l| !l.is_empty()))
        .unwrap_or("");
    sanitize_repl_summary(chosen, MAX_REPL_FRAME_SUMMARY_CHARS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner_process::RunnerCommand;
    use std::time::Duration;

    fn fixture() -> ReplWorkspace {
        let mgr = ReplManager::for_test();
        ReplWorkspace::new(
            WorkspaceKey {
                session_id: "demo".into(),
                cwd: "/workspace/demo".into(),
                language: "janet".into(),
                disabled_namespaces: vec![],
                worker_driver: "demo".into(),
                env: BTreeMap::new(),
            },
            &mgr,
            mgr.language.clone(),
        )
    }

    pub(super) fn runner(script: &str) -> RunnerExecutor {
        let setup = r#"echo '{"type":"ready","protocolVersion":1,"runner":{"id":"demo","programFormat":"janet","submissionIds":true}}'
            IFS= read -r frame || exit 1"#;
        RunnerExecutor::new(RunnerCommand {
            executable: "/bin/sh".into(),
            args: vec!["-c".into(), format!("{setup}\n{script}").into()],
        })
        .with_timeouts(Duration::from_millis(250), Duration::from_secs(3))
    }

    fn eval(code: &str) -> ReplRequest {
        ReplRequest::Eval {
            code: code.into(),
            inputs: BTreeMap::from([("text".into(), "orchid".into())]),
            tool_summary: None,
        }
    }

    impl ReplManager {
        pub(crate) async fn eval_for_test(&self, sid: &str, cwd: &Path) -> String {
            let key = WorkspaceKey {
                session_id: sid.into(),
                cwd: cwd.to_string_lossy().into_owned(),
                language: "janet".into(),
                disabled_namespaces: vec![],
                worker_driver: "agy".into(),
                env: BTreeMap::new(),
            };
            self.run(
                key.clone(),
                ReplRequest::History {
                    id: None,
                    offset: None,
                    limit: None,
                },
            )
            .await
            .unwrap();
            let ws = self.workspace_mutex_for_test(&key).await.unwrap();
            ws.lock().await.executor = Some(runner(
                r#"echo '{"type":"complete","runId":"r1","ok":true,"value":{"kind":"janet","preview":"42"}}'
                read -r frame"#,
            ));
            let reply = self.run(key, eval("42")).await.unwrap();
            assert!(!reply.is_error, "{}", reply.text);
            reply.text
        }
    }

    #[tokio::test]
    async fn adapter_dispatch_distinguishes_late_exact_claims_from_direct_paths() {
        use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};
        use cant_protocol::runner::HostCallRequest::{Path, Raw, Tool};
        let path = vec!["fixture".into(), "echo".into()];
        let exact = "fixture/echo";
        // A lower exact duplicate cannot displace the local winner. A lower
        // same-path claimant *can* stop fallback from a late Tool/Raw request.
        for (own, local_first) in [
            (exact, true),
            (exact, false),
            ("fallback", true),
            ("fallback", false),
        ] {
            let mut ws = fixture();
            ws.executor = Some(runner("exit 1"));
            let hub = ws.adapters.clone();
            let attach = |id: &str, scope, name: &str, api_path| {
                let (tx, rx) = tokio::sync::mpsc::channel(1);
                let (session, rejected) = hub.attach(
                    id.into(),
                    "demo".into(),
                    scope,
                    false,
                    None,
                    vec![ExternalCapabilitySpec {
                        tool_name: name.into(),
                        api_path,
                        description: "Demo".into(),
                        params_schema: json!({}),
                        result_schema: json!({}),
                        positional: None,
                    }],
                    tx,
                );
                assert!(rejected.is_empty());
                (session, rx)
            };
            let mut bind = || {
                let (plan, contracts) = ws.snapshot_catalog(&Default::default()).ok().unwrap();
                ws.bind_catalog(plan, contracts, BTreeMap::new())
            };
            let other_path = if own == exact {
                vec!["alternate".into(), "run".into()]
            } else {
                path.clone()
            };
            let global = || attach("global", AdapterScope::Global, exact, other_path.clone());
            let early = (!local_first).then(global);
            let (local, mut calls) = attach("local", AdapterScope::Session, own, path.clone());
            let before = local_first.then(&mut bind);
            let (_global, mut denied) = early.unwrap_or_else(global);
            for dispatch in before.into_iter().chain([bind()]) {
                for req in [
                    Tool {
                        name: exact.into(),
                        args: json!({}),
                    },
                    Raw {
                        name: exact.into(),
                        args: json!({}),
                    },
                    Path {
                        path: path.clone(),
                        args: json!({}),
                    },
                    Tool {
                        name: own.into(),
                        args: json!({}),
                    },
                ] {
                    let fallback = own != exact
                        && matches!(&req, Tool{name,..} | Raw{name,..} if name == exact);
                    let call = dispatch.call_for_test(req);
                    if fallback {
                        let err = tokio::time::timeout(Duration::from_secs(1), call)
                            .await
                            .unwrap()
                            .unwrap_err();
                        assert!(matches!(
                            err,
                            crate::capability::CapabilityError::NotFound(_)
                        ));
                        assert!(calls.try_recv().is_err());
                    } else {
                        let respond = async {
                            let Some(cant_protocol::daemon::WsServerFrame::InvokeCapability {
                                call_id,
                                tool_name,
                                ..
                            }) = calls.recv().await
                            else {
                                panic!("expected local call")
                            };
                            assert_eq!(tool_name, own);
                            local.resolve_result(&call_id, true, Some(json!(42)), None);
                        };
                        let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
                            tokio::join!(call, respond)
                        })
                        .await
                        .unwrap();
                        result.unwrap();
                    }
                    assert!(denied.try_recv().is_err());
                }
            }
        }
    }

    #[tokio::test]
    async fn adapter_dispatch_rechecks_registration_and_scope_after_binding() {
        use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};
        let mut ws = fixture();
        ws.executor = Some(runner("exit 1"));
        let hub = ws.adapters.clone();
        let spec = ExternalCapabilitySpec {
            tool_name: "demo/run".into(),
            api_path: vec!["demo".into(), "run".into()],
            description: "Run the demo".into(),
            params_schema: json!({}),
            result_schema: json!({}),
            positional: None,
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let attach = |id: &str, scope| {
            hub.attach(
                id.into(),
                "demo".into(),
                scope,
                false,
                None,
                vec![spec.clone()],
                tx.clone(),
            )
            .0
        };
        let mut bind = || {
            let (plan, contracts) = ws.snapshot_catalog(&Default::default()).ok().unwrap();
            ws.bind_catalog(plan, contracts, BTreeMap::new()).ctx
        };
        async fn denied(ctx: &CallContext) {
            let call = ctx.extra_capabilities[0].call(ctx, json!({}));
            let error = tokio::time::timeout(Duration::from_secs(1), call)
                .await
                .unwrap()
                .unwrap_err();
            assert!(matches!(
                error,
                crate::capability::CapabilityError::NotFound(_)
            ));
        }

        let original = attach("client", AdapterScope::Session);
        // A late exact tool still bars fallback at enqueue when its own
        // path loses to the already-connected local adapter.
        let mut hidden = spec.clone();
        hidden.tool_name = "other".into();
        hidden.api_path = vec!["demo".into(), "other".into()];
        original.set_capabilities(vec![spec.clone(), hidden.clone()]);
        let live = bind();
        hidden.tool_name = "demo.run".into();
        let loser = hub
            .attach(
                "loser".into(),
                "demo".into(),
                AdapterScope::Global,
                false,
                None,
                vec![hidden],
                tx.clone(),
            )
            .0;
        denied(&live).await;
        assert!(rx.try_recv().is_err());
        hub.detach(&loser);
        original.set_capabilities(vec![spec.clone()]);
        let stale = bind();
        let first = stale.extra_capabilities[0].incarnation();
        assert_ne!(first, 0);
        assert_eq!(bind().extra_capabilities[0].incarnation(), first);
        original.set_capabilities(vec![spec.clone()]);
        denied(&stale).await;
        let stale = bind();
        assert_ne!(first, stale.extra_capabilities[0].incarnation());
        // Saturate the old queue and leave it undrained through replacement.
        tx.try_send(cant_protocol::daemon::WsServerFrame::Response {
            id: "sat".into(),
            response: cant_protocol::daemon::DaemonResponse::Ok,
        })
        .unwrap();
        let busy = tokio::time::timeout(
            Duration::from_secs(1),
            stale.extra_capabilities[0].call(&stale, json!({})),
        )
        .await
        .unwrap()
        .unwrap_err();
        assert_eq!(busy.name(), "AdapterBusyError");
        assert!(original.pending_caps.lock().unwrap().is_empty());
        let replacement = attach("client", AdapterScope::Session);
        original.set_capabilities(vec![]);
        hub.detach(&original);
        denied(&stale).await;
        assert!(original.pending_caps.lock().unwrap().is_empty());
        assert!(matches!(
            rx.try_recv(),
            Ok(cant_protocol::daemon::WsServerFrame::Response {
                response: cant_protocol::daemon::DaemonResponse::Ok,
                ..
            })
        ));
        let current = bind();
        assert_eq!(current.extra_capabilities.len(), 1);
        hub.detach(&replacement);
        denied(&current).await;
        assert!(bind().extra_capabilities.is_empty());

        // An exact match from a different scope cannot inherit the old procedure.
        let global = attach("shared", AdapterScope::Global);
        assert!(bind().extra_capabilities.is_empty());
        let mut other = fixture();
        other.adapters = hub.clone();
        other.executor = Some(runner("exit 1"));
        let (plan, contracts) = other.snapshot_catalog(&Default::default()).ok().unwrap();
        let ctx = other.bind_catalog(plan, contracts, BTreeMap::new()).ctx;
        let _local = attach("local", AdapterScope::Session);
        denied(&ctx).await; // still attached but no longer the live winner
        let (plan, _) = other.snapshot_catalog(&Default::default()).ok().unwrap();
        assert!(plan.extra.is_empty()); // neither the new owner nor a fallback to the loser
        assert_eq!(bind().extra_capabilities.len(), 1);
        assert!(global.pending_caps.lock().unwrap().is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn loss_preserves_only_source_and_generation_until_explicit_clear() {
        let mut ws = fixture();
        ws.executor = Some(runner(
            r#"
            case "$frame" in *'"submissionId":1'*) ;; *) exit 1;; esac
            echo '{"type":"complete","runId":"r1","ok":true,"value":{"kind":"janet","preview":"abc","truncated":true,"resultHint":"Try (results/get 1)"}}'
            read -r frame
            exit 1"#,
        ));
        let ok = ws.run(eval("(define bloom (input 'text))")).await;
        assert!(ok.text.contains("Try (results/get 1)"), "{}", ok.text);
        assert!(!ok.text.contains("retain the value in a definition"));
        let pins = ws.pins.clone();
        let lost = ws.run(eval("bloom")).await;
        assert!(Arc::ptr_eq(&pins, &ws.pins));
        assert_eq!(lost.status, "lost");
        assert_eq!(lost.generation, 2);
        let list = ws.read_history(None, None, None).raw_value.unwrap();
        assert_eq!(list["total"], 2);
        assert_eq!(list["items"][0]["status"], "lost");
        assert_eq!(list["items"][1]["status"], "ok");
        assert_eq!(list["items"][0]["generation"], 1);
        let detail = ws.read_history(Some(1), None, None);
        assert!(detail.text.contains("(define bloom (input 'text))"));
        assert!(!detail.text.contains("orchid"));
        assert_eq!(detail.raw_value.unwrap()["generation"], 1);

        ws.executor = Some(runner(
            r#"
            case "$frame" in *'"submissionId":3'*) ;; *) exit 1;; esac
            echo '{"type":"complete","runId":"r1","ok":true}'"#,
        ));
        assert_eq!(ws.run(eval("3")).await.status, "ok");
        crate::capabilities::process::register(&ws.catalog);
        let changed = ws.run(eval("4")).await;
        assert!(changed.text.contains("catalog_changed"));
        assert_eq!(changed.submission_id, None);
        assert_eq!(ws.history.len(), 3);
        assert_eq!(
            ws.read_history(Some(3), None, None).raw_value.unwrap()["generation"],
            2
        );
        assert!(Arc::ptr_eq(&pins, &ws.pins));
        let reset = ws.run(ReplRequest::Reset).await;
        assert_eq!(reset.raw_value.unwrap()["workspace"], "empty");
        assert!(!Arc::ptr_eq(&pins, &ws.pins));
        assert!(ws.history.is_empty());
        assert_eq!(ws.retained_bytes, 0);
        ws.executor = Some(runner("exit 1"));
        assert_eq!(ws.run(eval("5")).await.submission_id, Some(4));
        let close = ws.run(ReplRequest::Close).await;
        assert_eq!(close.raw_value.unwrap()["workspace"], "closed");
        assert!(ws.history.is_empty());
        assert_eq!(ws.retained_bytes, 0);
    }

    #[tokio::test]
    async fn history_limits_apply_across_generations() {
        let mut ws = fixture();
        for id in 1..=MAX_HISTORY_ENTRIES + 1 {
            ws.remember(Submission {
                id: id as u64,
                generation: ws.generation,
                source: "1".into(),
                status: "ok",
                duration_ms: 1,
            });
        }
        assert_eq!(ws.history.front().unwrap().id, 2);
        ws.drop_executor().await;
        for n in 1..=MAX_HISTORY_BYTES / MAX_SOURCE_BYTES {
            ws.remember(Submission {
                id: (MAX_HISTORY_ENTRIES + 1 + n) as u64,
                generation: ws.generation,
                source: "a".repeat(MAX_SOURCE_BYTES),
                status: "ok",
                duration_ms: 1,
            });
        }
        assert_eq!(ws.retained_bytes, MAX_HISTORY_BYTES);
        assert_eq!(ws.history.front().unwrap().generation, 2);
        assert!(ws.read_history(Some(2), None, None).is_error);
    }

    struct WaitCall {
        meta: CapabilityMeta,
        dropped: tokio_util::sync::CancellationToken,
    }

    #[async_trait::async_trait]
    impl crate::capability::Capability for WaitCall {
        fn meta(&self) -> &CapabilityMeta {
            &self.meta
        }
        async fn call(
            &self,
            _: &CallContext,
            arg: Value,
        ) -> Result<Value, crate::capability::CapabilityError> {
            let _guard = self.dropped.clone().drop_guard();
            match arg.as_u64() {
                Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                None => std::future::pending().await,
            }
            Ok(Value::Null)
        }
    }

    fn register_wait(ws: &ReplWorkspace) -> tokio_util::sync::CancellationToken {
        let dropped = tokio_util::sync::CancellationToken::new();
        ws.catalog.register(Arc::new(WaitCall {
            meta: CapabilityMeta {
                tool_name: "wait".into(),
                api_path: vec!["wait".into()],
                description: String::new(),
                params_schema: json!({}),
                result_schema: json!({}),
                arguments: Arguments::Inferred,
            },
            dropped: dropped.clone(),
        }));
        dropped
    }

    #[tokio::test]
    async fn parallel_host_wait_outlives_guest_budget_then_guest_timer_resumes() {
        let mut ws = fixture();
        register_wait(&ws);
        ws.executor = Some(runner(
            r#"
            echo '{"type":"tool_call","runId":"r1","callId":"a","request":{"kind":"tool","name":"wait","args":20}}'
            echo '{"type":"tool_call","runId":"r1","callId":"b","request":{"kind":"tool","name":"wait","args":500}}'
            read -r first && read -r second || exit 1
            echo '{"type":"complete","runId":"r1","ok":true}'
            read -r frame || exit 1
            echo '{"type":"tool_call","runId":"r2","callId":"c","request":{"kind":"tool","name":"wait","args":10}}'
            read -r third || exit 1
            while :; do echo '{"type":"console","runId":"r2","level":"log","values":["tick"]}'; done"#,
        ));
        let ok = ws.run(eval("(parallel-calls (wait 20) (wait 500))")).await;
        assert_eq!(ok.status, "ok", "{}", ok.text);
        let lost = ws.run(eval("(wait 10) (loop)")).await;
        assert_eq!(lost.status, "lost");
        assert!(lost.text.contains("tick"), "{}", lost.text);
        assert!(
            lost.text.contains("guest execution time limit"),
            "{}",
            lost.text
        );
    }

    #[tokio::test]
    async fn absolute_deadline_cancels_outstanding_host_calls() {
        let mut ws = fixture();
        let dropped = register_wait(&ws);
        ws.executor = Some(runner(r#"
            echo '{"type":"tool_call","runId":"r1","callId":"a","request":{"kind":"tool","name":"wait","args":null}}'
            read -r frame"#).with_timeouts(Duration::from_millis(150), Duration::from_millis(300)));
        let lost = ws.run(eval("(wait)")).await;
        assert!(
            lost.text.contains("absolute wall-time limit"),
            "{}",
            lost.text
        );
        tokio::time::timeout(Duration::from_secs(1), dropped.cancelled())
            .await
            .expect("host work outlived the invocation");
        assert!(ws.executor.is_none());
    }

    #[tokio::test]
    async fn caller_cancellation_does_not_reuse_a_busy_runner() {
        let mut ws = fixture();
        ws.executor = Some(runner("read -r more"));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), ws.run(eval("(loop)")))
                .await
                .is_err()
        );
        assert!(ws.executor.is_none());
        let notice = ws.run(eval("2")).await;
        assert!(notice.text.contains("cancelled"));
        assert!(notice.submission_id.is_none());
        assert_eq!(notice.generation, 2);
        assert_eq!(ws.history.len(), 1);
        assert_eq!(ws.history[0].status, "lost");
    }

    #[tokio::test]
    async fn closing_unmanaged_repl_still_leaves_public_rooms() {
        let mgr = ReplManager::for_test();
        let key = WorkspaceKey {
            session_id: "visitor".into(),
            cwd: "/workspace/demo".into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "agy".into(),
            env: BTreeMap::new(),
        };
        let room = mgr
            .comms
            .open_channel(
                &key.session_id,
                Path::new(&key.cwd),
                crate::comms::OpenChannelOpts {
                    name: Some("garden".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        mgr.run(key, ReplRequest::Close).await.unwrap();
        assert!(mgr
            .comms
            .channel_summary(None, &room.id)
            .unwrap()
            .member_ids
            .is_empty());
    }

    #[tokio::test]
    async fn list_workspaces_does_not_block_while_workspace_is_running() {
        let mgr = ReplManager::for_test();
        let key = WorkspaceKey {
            session_id: "sess-busy".into(),
            cwd: "/tmp/repo".into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "agy".into(),
            env: BTreeMap::new(),
        };
        let _ = mgr
            .run(
                key.clone(),
                ReplRequest::History {
                    id: None,
                    offset: None,
                    limit: None,
                },
            )
            .await
            .unwrap();

        // Simulate an in-flight eval holding the workspace mutex.
        let ws_mutex = mgr.workspace_mutex_for_test(&key).await.unwrap();
        let _held = ws_mutex.lock().await;

        let summaries = tokio::time::timeout(Duration::from_millis(150), mgr.list_workspaces())
            .await
            .expect("list_workspaces deadlocked while workspace mutex was held");
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].session_id, "sess-busy");
        assert_eq!(summaries[0].cwd, "/tmp/repo");
        assert_eq!(summaries[0].generation, 1);

        drop(_held);
        let _ = mgr.run(key, ReplRequest::Reset).await.unwrap();
        let after_reset = mgr.list_workspaces().await;
        assert_eq!(after_reset[0].generation, 2);
        assert!(!after_reset[0].active);
    }

    #[tokio::test]
    async fn discovery_uses_the_admitted_projection_not_a_second_live_catalog() {
        use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};
        let mut ws = fixture();
        crate::capabilities::files::register(&ws.catalog);
        crate::capabilities::discovery::register(&ws.catalog);
        let spec = |tool: &str, path: &[&str]| ExternalCapabilitySpec {
            tool_name: tool.into(),
            api_path: path.iter().map(|s| (*s).into()).collect(),
            description: String::new(),
            params_schema: json!({}),
            result_schema: json!({}),
            positional: None,
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let (_, rejected) = ws.adapters.attach(
            "fixture".into(),
            ws.session_id.clone(),
            AdapterScope::Session,
            false,
            None,
            vec![
                spec("bad_hyphen", &["mcp", "demo-test", "get"]),
                spec("shadow_builtin", &["files", "read"]),
                spec("good", &["mcp", "demo_test", "get"]),
                spec("dup_extra", &["mcp", "demo_test", "get"]),
            ],
            tx,
        );
        assert_eq!(rejected.len(), 2);
        let (plan, contracts) = ws.snapshot_catalog(&Default::default()).ok().unwrap();
        let ctx = ws.bind_catalog(plan, contracts, BTreeMap::new()).ctx;
        crate::capabilities::llm::register(&ws.catalog);
        let describe = ws
            .catalog
            .get_by_api_path(&["capabilities".into(), "describe".into()])
            .unwrap();
        let names = [
            "files.read",
            "mcp/demo_test/get",
            "bad_hyphen",
            "dup_extra",
            "llm.map",
        ];
        let rows = describe.call(&ctx, json!({"names": names})).await.unwrap();
        assert_eq!(rows[0]["toolName"], "read");
        assert_eq!(rows[1]["toolName"], "good");
        assert_eq!(rows[1]["language"], "Stub");
        assert_eq!(rows[1]["signature"], "(mcp/demo_test/get)");
        assert!(rows.as_array().unwrap()[2..].iter().all(Value::is_null));
    }

    #[tokio::test]
    async fn unregistered_provider_cannot_inherit_the_primary_integration() {
        let language = Language {
            id: "other",
            ..crate::language::JANET
        };
        let mgr = ReplManager::for_test();
        assert!(mgr.require_guest(language, language.id).is_err());
        assert!(language.check_managed_driver("pi").is_err());
        assert!(!language.integration().exposure.allows_session(true));
        assert!(language.integration().calls == crate::language::HostCalls::None);
    }

    #[test]
    fn psychoscript_orchestration_requires_a_routed_workspace_and_respects_disables() {
        use crate::{capability::is_path_disabled, language::TEST_PSYCHOSCRIPT};
        use cant_protocol::daemon::ReplRouteEpoch;

        let launch = JanetObservation::Managed(ReplLaunchId("demo".into()));
        let room = JanetObservation::Room(ReplRoomRoute {
            channel_id: "ch-1".into(),
            epoch: ReplRouteEpoch("current".into()),
        });
        let requested = ["sessions/prompt".into(), "agents.start".into()];
        for (route, allowed) in [
            (None, false),
            (Some(&JanetObservation::Direct), false),
            (Some(&launch), true),
            (Some(&room), true),
        ] {
            let disabled = ReplManager::disabled_namespaces(TEST_PSYCHOSCRIPT, &requested, route);
            let enabled =
                |name: &str| !is_path_disabled(&crate::capability::tool_path(name), &disabled);
            for name in ["sessions.list", "ctx.branch", "agents.run"] {
                assert_eq!(enabled(name), allowed, "{name}");
            }
            for name in ["sessions.prompt", "agents.start", "room.setFn"] {
                assert!(!enabled(name), "{name}");
            }
            assert!(enabled("jobs.list"));
        }
    }

    #[tokio::test]
    async fn managed_target_and_forwarded_stamp_never_downgrade_to_plain() {
        let mgr = ReplManager::for_test();
        let mut key: WorkspaceKey = serde_json::from_value(json!({
            "sessionId": "demo", "cwd": "/workspace/demo", "language": "janet"
        }))
        .unwrap();
        let launch = ReplLaunchId(Uuid::new_v4().to_string());
        let reject = |_: ReplAdmission<'_>, _: AdmittedRequest<'_>| panic!("unexpected receipt");
        let result = mgr
            .run_target(key.clone(), eval("1"), ReplTarget::Managed(&launch), reject)
            .await;
        assert!(matches!(result, Err(reason) if reason.contains("unavailable")));
        key.env.insert("CANT_REPL_LAUNCH".into(), launch.0);
        let result = mgr
            .run_target(key, ReplRequest::Close, ReplTarget::Plain, reject)
            .await;
        assert!(matches!(result, Err(reason) if reason.contains("environment")));
        assert!(mgr.workspaces.lock().await.is_empty());
    }

    #[tokio::test]
    async fn only_active_language_can_access_the_workspace_and_history_does_not_start_the_runner() {
        let mgr = ReplManager::for_test();
        let mut key: WorkspaceKey = serde_json::from_value(json!({
            "sessionId": "demo", "cwd": "/workspace/demo", "language": "monty"
        }))
        .unwrap();
        assert!(mgr.tool_info(&key.language, &[], None).await.is_err());
        assert!(mgr.run(key.clone(), eval("1")).await.is_err());
        key.language = "janet".into();
        let (_, schema) = mgr.tool_info(&key.language, &[], None).await.unwrap();
        assert_eq!(schema["properties"]["language"]["enum"], json!(["janet"]));
        assert!(mgr.list_workspaces().await.is_empty());

        let history = ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        };
        assert!(!mgr.run(key.clone(), history).await.unwrap().is_error);
        let ws = mgr.workspace_mutex_for_test(&key).await.unwrap();
        let guard = ws.lock().await;
        assert!(guard.installed_catalog.is_none());
        assert!(guard.executor.is_none());
        let id = guard.workspace_id.clone();
        drop(guard);
        key.language = "monty".into();
        for op in [
            ReplRequest::Reset,
            ReplRequest::Close,
            ReplRequest::History {
                id: None,
                offset: None,
                limit: None,
            },
        ] {
            assert!(mgr.run(key.clone(), op).await.is_err());
        }
        let slots = mgr.list_workspaces().await;
        assert_eq!(slots.len(), 1);
        assert_eq!(slots[0].workspace_id, id);
        assert_eq!(slots[0].generation, 1);
    }

    #[tokio::test]
    async fn budget_exceeded_resets_usage_and_increments_durable_restart_counters() {
        let mut ws = fixture();
        crate::capabilities::workspace::register(&ws.catalog);
        ws.executor = Some(runner(
            r#"
            echo '{"type":"complete","runId":"r1","ok":true,"value":1,"usage":{"evaluations":5,"maxEvaluations":10000,"sourceBytes":256,"maxSources":1073741824}}'
            read -r second || exit 1
            echo '{"type":"fatal","error":{"name":"RunnerError","message":"budget"},"budget":{"kind":"evaluations","evaluations":10000,"maxEvaluations":10000,"sourceBytes":512,"maxSources":1073741824}}'
            "#,
        ));

        let ok = ws.run(eval("1")).await;
        assert_eq!(ok.status, "ok", "{}", ok.text);
        let snap1 = ws.meta.snapshot();
        assert_eq!(snap1.generation, 1);
        assert_eq!(
            snap1.usage,
            Some(RunnerUsage {
                evaluations: 5,
                max_evaluations: 10_000,
                source_bytes: 256,
                max_sources: 1024 * 1024 * 1024,
            })
        );

        let lost = ws.run(eval("2")).await;
        assert_eq!(lost.status, "lost", "{}", lost.text);
        assert!(lost.text.contains("budget_evaluations"), "{}", lost.text);
        assert_eq!(lost.generation, 2);

        // After budget recycle, live workspace usage resets while durable counters persist.
        let snap2 = ws.meta.snapshot();
        assert_eq!(snap2.generation, 2);
        assert_eq!(snap2.usage, None);
        let totals = ws.store.restart_totals(Some(&ws.session_id)).unwrap();
        assert_eq!(totals.budget_evaluations, 1);
        assert_eq!(totals.budget_sources, 0);
        assert_eq!(totals.total, 1);
        assert!(totals.last_restart_at_ms.is_some());

        // Second recycle via source budget + explicit Reset both accumulate monotonically.
        ws.executor = Some(runner(
            r#"
            echo '{"type":"fatal","error":{"name":"RunnerError","message":"src"},"budget":{"kind":"sources","evaluations":3,"maxEvaluations":10000,"sourceBytes":1073741824,"maxSources":1073741824}}'
            "#,
        ));
        let lost2 = ws.run(eval("3")).await;
        assert_eq!(lost2.status, "lost", "{}", lost2.text);
        assert!(lost2.text.contains("budget_sources"), "{}", lost2.text);
        let reset = ws.run(ReplRequest::Reset).await;
        assert_eq!(reset.status, "ok", "{}", reset.text);

        let totals = ws.store.restart_totals(Some(&ws.session_id)).unwrap();
        assert_eq!(totals.budget_evaluations, 1);
        assert_eq!(totals.budget_sources, 1);
        assert_eq!(totals.reset, 1);
        assert_eq!(totals.total, 3);

        // Verify `(workspace/stats)` projects current generation/usage + durable session restarts.
        let stats_cap = ws
            .catalog
            .get_by_api_path(&["workspace".into(), "stats".into()])
            .expect("workspace/stats registered");
        let ctx = CallContext {
            cwd: ws.cwd.clone(),
            session_id: ws.session_id.clone(),
            worker_driver: ws.worker_driver.clone(),
            disabled_namespaces: vec![],
            env: BTreeMap::new(),
            file_coverage: Arc::clone(&ws.file_coverage),
            outputs: Arc::clone(&ws.outputs),
            pins: Arc::clone(&ws.pins),
            origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
                workspace: Arc::clone(&ws.meta),
                bindings: ws.language.project(ws.catalog.metas()),
            }),
            catalog: Arc::clone(&ws.catalog),
            extra_capabilities: vec![],
            jobs: Arc::clone(&ws.jobs),
            comms: Arc::clone(&ws.comms),
            sessions: Arc::clone(&ws.sessions),
        };
        let stats = stats_cap.call(&ctx, json!({})).await.unwrap();
        assert_eq!(stats["generation"], json!(4));
        assert_eq!(stats["evaluations"], json!(0));
        assert_eq!(stats["sourceBytes"], json!(0));
        assert_eq!(stats["maxEvaluations"], Value::Null);
        assert_eq!(stats["maxSources"], Value::Null);
        assert_eq!(stats["durability"], Value::Null);
        assert_eq!(stats["approxBytes"], Value::Null);
        assert_eq!(stats["restarts"]["budgetEvaluations"], json!(1));
        assert_eq!(stats["restarts"]["budgetSources"], json!(1));
        assert_eq!(stats["restarts"]["reset"], json!(1));
        assert_eq!(stats["restarts"]["total"], json!(3));
    }

    #[tokio::test]
    async fn repl_eval_passively_records_redacted_durable_frame() {
        let mgr = ReplManager::for_test();
        let key = WorkspaceKey {
            session_id: "sess_repl_frame".into(),
            cwd: "/workspace/demo".into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "agy".into(),
            env: BTreeMap::new(),
        };
        let _ = mgr
            .run(
                key.clone(),
                ReplRequest::History {
                    id: None,
                    offset: None,
                    limit: None,
                },
            )
            .await
            .unwrap();
        {
            let ws_mutex = mgr.workspace_mutex_for_test(&key).await.unwrap();
            let mut ws = ws_mutex.lock().await;
            ws.executor = Some(runner(
                r#"echo '{"type":"complete","runId":"r1","ok":true,"value":{"kind":"janet","preview":"42","type":"number","truncated":false},"console":[]}'
                   read -r _next"#,
            ));
        }
        let resp = mgr
            .run(
                key.clone(),
                ReplRequest::Eval {
                    code: r#"(define token "cant_lease_replsecret12345678901234") (+ 20 22)"#
                        .into(),
                    inputs: BTreeMap::new(),
                    tool_summary: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(resp.status, "ok");

        // Flush store and confirm ReplEval frame was passively persisted with secret redacted.
        mgr.store().flush();
        let frames = mgr
            .store()
            .list_context_frames("sess_repl_frame", None, None, None, 10)
            .unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].kind, crate::store::context::FrameKind::ReplEval);
        let full = mgr
            .store()
            .get_context_frame(&frames[0].id)
            .unwrap()
            .unwrap();
        assert!(!full.body.contains("cant_lease_replsecret12345678901234"));
        assert!(full.body.contains("[redacted]"));
        assert!(full.body.contains("(+ 20 22)"));
    }

    #[test]
    fn derive_repl_frame_summary_uses_tool_summary_and_skips_trivial_defs() {
        // Explicit toolSummary wins, strips control chars, and caps at <= 120 chars.
        let s = derive_repl_frame_summary(
            "(def repo \"/workspace/demo\")\n(files/read \"a.rs\")",
            Some("  Inspect\ncheckpoint\tcode\x07  "),
        );
        assert_eq!(s, "Inspect checkpoint code");

        let long_ts = "a".repeat(200);
        let capped = derive_repl_frame_summary("(+ 1 2)", Some(&long_ts));
        assert!(capped.chars().count() <= MAX_REPL_FRAME_SUMMARY_CHARS);
        assert!(capped.ends_with('…'));

        // Empty/whitespace toolSummary falls back to code analysis:
        // skip comments + trivial leading `(def ...)` bindings and pick first meaningful expr.
        let derived = derive_repl_frame_summary(
            "# leading comment\n\n(def repo \"/workspace/demo\")\n(var count 3)\n(files/grep \"burst\" :path repo)\n",
            Some("   "),
        );
        assert_eq!(derived, "(files/grep \"burst\" :path repo)");

        // Non-trivial def (RHS contains a call) is kept as the first meaningful expression.
        let def_call = derive_repl_frame_summary(
            "(def root \"/workspace/demo\")\n(def hits (files/grep \"todo\" :path root))\n(length hits)",
            None,
        );
        assert_eq!(def_call, "(def hits (files/grep \"todo\" :path root))");

        // All-trivial defs pick the last top-level form; single def falls back to that def.
        let all_defs =
            derive_repl_frame_summary("(def a \"/workspace/a\")\n(def b \"/workspace/b\")", None);
        assert_eq!(all_defs, "(def b \"/workspace/b\")");
        assert_eq!(
            derive_repl_frame_summary("(def only \"/workspace/only\")", None),
            "(def only \"/workspace/only\")"
        );

        // Non-S-exp (line-based) leading simple assignments are also skipped.
        let py_style = derive_repl_frame_summary(
            "# setup\nrepo = \"/workspace/demo\"\ncount = 4\nmatches = grep(\"foo\", repo)\n",
            None,
        );
        assert_eq!(py_style, "matches = grep(\"foo\", repo)");
    }

    #[tokio::test]
    async fn passive_repl_frame_uses_tool_summary_without_status_duplication() {
        let mgr = ReplManager::for_test();
        let key = WorkspaceKey {
            session_id: "sess_repl_summary".into(),
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "agy".into(),
            env: BTreeMap::new(),
        };
        let _ = mgr
            .run(
                key.clone(),
                ReplRequest::History {
                    id: None,
                    offset: None,
                    limit: None,
                },
            )
            .await
            .unwrap();
        {
            let ws_mutex = mgr.workspace_mutex_for_test(&key).await.unwrap();
            let mut ws = ws_mutex.lock().await;
            ws.executor = Some(runner(
                r#"echo '{"type":"complete","runId":"r1","ok":true,"value":{"kind":"janet","preview":"1","type":"number","truncated":false},"console":[]}'
                   read -r _next"#,
            ));
        }
        let resp = mgr
            .run(
                key.clone(),
                ReplRequest::Eval {
                    code: "(def repo \"/workspace/demo\")\n(+ 1 2)".into(),
                    inputs: BTreeMap::new(),
                    tool_summary: Some("Check demo math".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(resp.status, "ok");
        mgr.store().flush();
        let frames = mgr
            .store()
            .list_context_frames("sess_repl_summary", None, None, None, 10)
            .unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].summary, "Check demo math");
        assert!(!frames[0].summary.contains("[#"));
    }
}
