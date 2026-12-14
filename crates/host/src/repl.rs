//! Persistent REPL workspace lifecycle, history, formatting, and multi-session manager.

use crate::adapter::AdapterHub;
use crate::capability::{
    merge_visible_metas, ArgumentMode, CallContext, CapabilityCatalog, CapabilityMeta,
    FileCoverageLedger,
};
use crate::comms::CommsHub;
use crate::executor::{ConsoleEntry, ExecutorError, RunnerExecutor};
use crate::jobs::JobManager;
use crate::language::{GuestLanguage, LanguageRegistry};
use crate::sessions::driver::InteractiveLaunchConfig;
use crate::sessions::SessionManager;
use crate::store::StateStore;
use cant_protocol::daemon::{ReplRequest, ReplToolResponse, WorkspaceKey, WorkspaceSummary};
use cant_protocol::runner::{
    Bindings, ConsoleLevel, Program, RunnerExecution, RunnerReplOp, MAX_INPUTS_BYTES,
    MAX_SOURCE_BYTES,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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

struct WorkspaceMeta {
    session_id: String,
    cwd: String,
    language: String,
    workspace_id: String,
    generation: AtomicU64,
    active: AtomicBool,
    replies: std::sync::Mutex<crate::sessions::reply_routes::Contracts>,
}

impl WorkspaceMeta {
    fn new(session_id: String, cwd: &Path, language: &str, workspace_id: String) -> Self {
        Self {
            session_id,
            cwd: cwd.to_string_lossy().into_owned(),
            language: language.to_string(),
            workspace_id,
            generation: AtomicU64::new(1),
            active: AtomicBool::new(false),
            replies: Default::default(),
        }
    }

    fn set_state(&self, generation: u64, active: bool) {
        self.generation.store(generation, Ordering::Release);
        self.active.store(active, Ordering::Release);
    }

    fn snapshot(&self) -> WorkspaceSummary {
        WorkspaceSummary {
            session_id: self.session_id.clone(),
            cwd: self.cwd.clone(),
            language: self.language.clone(),
            workspace_id: self.workspace_id.clone(),
            generation: self.generation.load(Ordering::Acquire),
            active: self.active.load(Ordering::Acquire),
        }
    }
}

struct WorkspaceCatalog {
    disabled_namespaces: Vec<String>,
    builtin_version: u64,
    adapters: Vec<CapabilityMeta>,
}

pub struct ReplWorkspace {
    workspace_id: String,
    session_id: String,
    cwd: PathBuf,
    disabled_namespaces: Vec<String>,
    worker_driver: String,
    env: BTreeMap<String, String>,
    language: Arc<dyn GuestLanguage>,
    catalog: Arc<CapabilityCatalog>,
    adapters: Arc<AdapterHub>,
    jobs: Arc<JobManager>,
    comms: Arc<CommsHub>,
    sessions: Arc<SessionManager>,
    meta: Arc<WorkspaceMeta>,
    file_coverage: Arc<FileCoverageLedger>,
    outputs: Arc<crate::capabilities::output::OutputStore>,
    pins: Arc<crate::capabilities::workspace::Pins>,
    executor: Option<RunnerExecutor>,
    installed_catalog: Option<WorkspaceCatalog>,
    generation: u64,
    next_submission: u64,
    history: VecDeque<Submission>,
    retained_bytes: usize,
}

impl ReplWorkspace {
    pub fn new(
        key: WorkspaceKey,
        language: Arc<dyn GuestLanguage>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        comms: Arc<CommsHub>,
        sessions: Arc<SessionManager>,
    ) -> Self {
        let WorkspaceKey {
            session_id,
            cwd,
            disabled_namespaces,
            worker_driver,
            env,
            ..
        } = key;
        let cwd = PathBuf::from(cwd);
        let workspace_id = Uuid::new_v4().to_string();
        let meta = Arc::new(WorkspaceMeta::new(
            session_id.clone(),
            &cwd,
            language.identity().id,
            workspace_id.clone(),
        ));
        Self {
            workspace_id,
            session_id,
            cwd,
            disabled_namespaces,
            worker_driver,
            env,
            language,
            catalog,
            adapters,
            jobs,
            comms,
            sessions,
            meta,
            file_coverage: Arc::new(FileCoverageLedger::default()),
            outputs: Default::default(),
            pins: Default::default(),
            executor: None,
            installed_catalog: None,
            generation: 1,
            next_submission: 0,
            history: VecDeque::new(),
            retained_bytes: 0,
        }
    }

    fn meta(&self) -> Arc<WorkspaceMeta> {
        Arc::clone(&self.meta)
    }

    fn sync_meta(&self) {
        let active = self.executor.as_ref().is_some_and(|e| e.is_alive());
        self.meta.set_state(self.generation, active);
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

    async fn clear_workspace(&mut self) -> (u64, u64) {
        self.history.clear();
        self.pins = Default::default();
        self.retained_bytes = 0;
        self.drop_executor().await
    }

    async fn drop_executor(&mut self) -> (u64, u64) {
        let from = self.generation;
        if let Some(mut exec) = self.executor.take() {
            exec.dispose().await;
        }
        self.installed_catalog = None;
        *self.meta.replies.lock().unwrap() = Default::default();
        self.outputs = Default::default();
        self.generation += 1;
        self.sync_meta();
        (from, self.generation)
    }

    fn read_history(
        &self,
        id: Option<u64>,
        offset: Option<usize>,
        limit: Option<usize>,
    ) -> ReplToolResponse {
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
                    "repl · {} · g{} · ok\n\n{}\n\nSource:\n{}",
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
                };
            } else {
                let text = format!(
                    "repl · {} · g{} · error\n\nReplHistoryError: Submission #{target_id} is not retained in this workspace.",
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
            "repl · {} · g{} · ok\n\n{}",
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
        }
    }

    /// Pre-spawn the persistent guest runner process without freezing capability bindings yet.
    /// Safe to race with external adapter attachment: `installed_catalog` stays `None` until the
    /// first real `run()` executes.
    pub async fn warm(&mut self) -> Result<(), String> {
        if self.installed_catalog.is_some() || self.executor.as_ref().is_some_and(|e| e.is_alive())
        {
            return Ok(());
        }
        if self.executor.is_none() {
            let command = self.language.runner_command()?;
            self.executor = Some(RunnerExecutor::new(command));
        }
        if let Err(err) = self.executor.as_mut().unwrap().warm().await {
            self.executor = None;
            self.sync_meta();
            return Err(format!("{err:?}"));
        }
        self.sync_meta();
        Ok(())
    }

    pub async fn run(&mut self, request: ReplRequest) -> ReplToolResponse {
        let reply = self.sessions.reply_routes.snapshot(&self.session_id);
        self.run_scoped(request, reply).await
    }

    async fn run_scoped(
        &mut self,
        request: ReplRequest,
        reply: crate::sessions::reply_routes::Snapshot,
    ) -> ReplToolResponse {
        let mut response = self.run_inner(request, reply).await;
        response.text = crate::pool::runtime::redact(response.text);
        if let Some(value) = &mut response.raw_value {
            redact_value(value);
        }
        response
    }

    async fn run_inner(
        &mut self,
        request: ReplRequest,
        reply: crate::sessions::reply_routes::Snapshot,
    ) -> ReplToolResponse {
        match request {
            ReplRequest::Reset => {
                let (from, to) = self.clear_workspace().await;
                let value = json!({ "workspace": "empty" });
                let text = format!(
                    "repl · {} · g{} · ok\n\nWorkspace restarted: g{} → g{} (reset). Bindings, results, captured output, history and pins were discarded.\n\n{}",
                    self.workspace_id,
                    to,
                    from,
                    to,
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
                };
            }
            ReplRequest::Close => {
                let (from, to) = self.clear_workspace().await;
                let value = json!({ "workspace": "closed" });
                let text = format!(
                    "repl · {} · g{} · ok\n\nWorkspace closed: g{} → g{} (closed). Bindings, results, captured output, history and pins were discarded.\n\n{}",
                    self.workspace_id,
                    to,
                    from,
                    to,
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
                };
            }
            ReplRequest::History { id, offset, limit } => {
                return self.read_history(id, offset, limit);
            }
            _ => {}
        }

        // Builtins and ordinary adapters still define the fixed catalog. Reply
        // procedures can arrive later and never carry authority between calls.
        let mut extra_capabilities = self.adapters.capabilities_for_session(&self.session_id);
        let builtin_version = self.catalog.version();
        let builtins = self.catalog.metas_filtered(&self.disabled_namespaces);
        let builtin_count = builtins.len();
        let mut metas =
            merge_visible_metas(builtins, &extra_capabilities, &self.disabled_namespaces);
        // Cancellation drops the in-flight executor. Do not silently warm a new
        // runner or submit more work as though the previous bindings survived.
        let cancelled = self.installed_catalog.is_some() && self.executor.is_none();
        if cancelled
            || self.installed_catalog.as_ref().is_some_and(|prev| {
                prev.disabled_namespaces != self.disabled_namespaces
                    || prev.builtin_version != builtin_version
                    || prev.adapters.as_slice() != &metas[builtin_count..]
            })
        {
            let reason = if cancelled {
                "cancelled"
            } else {
                "catalog_changed"
            };
            let (from, to) = self.drop_executor().await;
            let text = format!(
                "repl · {} · g{} · lost\n\nWorkspace restarted: g{} → g{} ({reason}). Bindings, results and captured output were discarded. History and pins were retained. Nothing was replayed.\n\nThis request wasn't executed. Continue explicitly in the new workspace.",
                self.workspace_id, to, from, to
            );
            return ReplToolResponse {
                text,
                is_error: true,
                workspace_id: self.workspace_id.clone(),
                generation: to,
                submission_id: None,
                status: "lost".into(),
                raw_value: None,
            };
        }

        let (source, inputs, runner_op, describe_name) = match request {
            ReplRequest::Eval { code, inputs } => {
                if code.len() > MAX_SOURCE_BYTES {
                    return self.error_reply(
                        None,
                        "ReplPreparationError",
                        "REPL code exceeds the 256 KiB limit.",
                        false,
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
                        false,
                    );
                }
                self.next_submission += 1;
                (
                    code,
                    inputs,
                    RunnerReplOp::Eval {
                        submission_id: Some(self.next_submission),
                    },
                    None,
                )
            }
            ReplRequest::Inspect {
                name,
                origin,
                offset,
                limit,
            } => (
                String::new(),
                BTreeMap::new(),
                RunnerReplOp::Inspect {
                    name,
                    origin,
                    offset,
                    limit: limit.map(|l| l.clamp(1, 50)),
                },
                None,
            ),
            ReplRequest::Search {
                query,
                origin,
                offset,
                limit,
            } => (
                String::new(),
                BTreeMap::new(),
                RunnerReplOp::Search {
                    query,
                    origin,
                    offset,
                    limit: limit.map(|l| l.clamp(1, 50)),
                },
                None,
            ),
            ReplRequest::Describe { name } => (
                String::new(),
                BTreeMap::new(),
                RunnerReplOp::Describe { name: name.clone() },
                Some(name),
            ),
            ReplRequest::History { .. } | ReplRequest::Reset | ReplRequest::Close => unreachable!(),
        };

        let submission_id = match &runner_op {
            RunnerReplOp::Eval { submission_id } => *submission_id,
            _ => None,
        };

        if self.executor.is_none() {
            let command = match self.language.runner_command() {
                Ok(p) => p,
                Err(msg) => {
                    return self.error_reply(submission_id, "RunnerLaunchError", &msg, false)
                }
            };
            self.executor = Some(RunnerExecutor::new(command));
        }
        self.installed_catalog
            .get_or_insert_with(|| WorkspaceCatalog {
                disabled_namespaces: self.disabled_namespaces.clone(),
                builtin_version,
                adapters: metas[builtin_count..].to_vec(),
            });
        reply.extend(
            &self.catalog,
            &mut extra_capabilities,
            &mut metas,
            &self.disabled_namespaces,
            self.language.as_ref(),
            std::slice::from_mut(&mut self.meta.replies.lock().unwrap()),
        );
        self.sync_meta();

        let api_paths: Vec<Vec<String>> = metas.iter().map(|m| m.api_path.clone()).collect();
        let spread_api_paths: Vec<Vec<String>> = metas
            .iter()
            .filter(|m| m.argument_mode == ArgumentMode::Spread)
            .map(|m| m.api_path.clone())
            .collect();
        let language_bindings = self.language.project_bindings(&metas);

        let execution = RunnerExecution {
            program: Program {
                format: self.language.identity().program_format.to_string(),
                source,
                repl: Some(runner_op),
            },
            inputs,
            bindings: Bindings {
                api_paths,
                spread_api_paths,
                language_bindings,
            },
        };

        let ctx = CallContext {
            cwd: self.cwd.clone(),
            session_id: self.session_id.clone(),
            language_id: self.language.identity().id.to_string(),
            worker_driver: self.worker_driver.clone(),
            disabled_namespaces: self.disabled_namespaces.clone(),
            env: self.env.clone(),
            file_coverage: Arc::clone(&self.file_coverage),
            outputs: Arc::clone(&self.outputs),
            pins: Arc::clone(&self.pins),
            catalog: Arc::clone(&self.catalog),
            extra_capabilities,
            language: Arc::clone(&self.language),
            jobs: Arc::clone(&self.jobs),
            comms: Arc::clone(&self.comms),
            sessions: Arc::clone(&self.sessions),
        };

        // Record only source, never the separate literal inputs. If this future is
        // cancelled, the runner is killed on drop and the attempt stays marked lost.
        if let Some(id) = submission_id {
            self.remember(Submission {
                id,
                generation: self.generation,
                source: crate::pool::runtime::redact(execution.program.source.clone()),
                status: "lost",
                duration_ms: 0,
            });
        }
        let started = Instant::now();
        let mut executor = self.executor.take().unwrap();
        let exec_res = executor.execute(execution, ctx).await;
        if !executor.additive_bindings() {
            self.meta.replies.lock().unwrap().seal();
        }
        self.executor = Some(executor);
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
                Err(ExecutorError::Runtime { .. }) => "lost",
            };
        }

        match exec_res {
            Ok(output) => {
                let value = if let Some(name) = describe_name {
                    self.language.post_describe(&name, output.value, &metas)
                } else {
                    output.value
                };
                self.format_ok_reply(submission_id, value, &output.console)
            }
            Err(ExecutorError::Guest {
                name,
                message,
                console,
            }) => {
                let mut leading = vec![self.header(submission_id, "error")];
                if submission_id.is_some() {
                    leading.push(
                        "Workspace retained; partial state and external effects may remain. Inspect before retrying.".into(),
                    );
                }
                leading.push(format!("{name}: {message}"));
                let text = assemble_reply(
                    &leading,
                    &format_console(&console, self.language.identity().console_prefix),
                );
                ReplToolResponse {
                    text,
                    is_error: true,
                    workspace_id: self.workspace_id.clone(),
                    generation: self.generation,
                    submission_id,
                    status: "error".into(),
                    raw_value: None,
                }
            }
            Err(ExecutorError::Runtime {
                name,
                message,
                console,
            }) => {
                let (from, to) = self.drop_executor().await;
                let leading = vec![
                    format!(
                        "repl · {} · g{}{} · lost",
                        self.workspace_id,
                        to,
                        submission_id.map(|id| format!("/#{id}")).unwrap_or_default()
                    ),
                    format!(
                        "Workspace restarted: g{from} → g{to} (runtime_failure). Bindings, results and captured output were discarded. History and pins were retained. Nothing was replayed. External effects may remain."
                    ),
                    format!("{name}: {message}"),
                ];
                let text = assemble_reply(
                    &leading,
                    &format_console(&console, self.language.identity().console_prefix),
                );
                ReplToolResponse {
                    text,
                    is_error: true,
                    workspace_id: self.workspace_id.clone(),
                    generation: to,
                    submission_id,
                    status: "lost".into(),
                    raw_value: None,
                }
            }
        }
    }

    fn header(&self, submission_id: Option<u64>, status: &str) -> String {
        let sub = submission_id
            .map(|id| format!("/#{id}"))
            .unwrap_or_default();
        format!(
            "repl · {} · g{}{sub} · {status}",
            self.workspace_id, self.generation
        )
    }

    fn error_reply(
        &self,
        submission_id: Option<u64>,
        name: &str,
        message: &str,
        state_may_have_changed: bool,
    ) -> ReplToolResponse {
        let mut leading = vec![self.header(submission_id, "error")];
        if state_may_have_changed {
            leading.push(
                "Workspace retained; partial state and external effects may remain. Inspect before retrying.".into(),
            );
        }
        leading.push(format!("{name}: {message}"));
        ReplToolResponse {
            text: leading.join("\n\n"),
            is_error: true,
            workspace_id: self.workspace_id.clone(),
            generation: self.generation,
            submission_id,
            status: "error".into(),
            raw_value: None,
        }
    }

    fn format_ok_reply(
        &self,
        submission_id: Option<u64>,
        value: Value,
        console: &[ConsoleEntry],
    ) -> ReplToolResponse {
        let result_kind = self.language.identity().result_kind;
        let mut leading = vec![self.header(submission_id, "ok")];
        let mut parts: Vec<String> = Vec::new();

        if submission_id.is_some()
            && value.get("kind").and_then(Value::as_str) == Some(result_kind)
            && value.get("preview").and_then(Value::as_str).is_some()
        {
            if let Some(hint) = value.get("resultHint").and_then(Value::as_str) {
                parts.push(hint.to_string());
            } else if value.get("truncated").and_then(Value::as_bool) == Some(true) {
                leading.push(
                    "Value preview truncated; retain the value in a definition and inspect smaller parts.".into(),
                );
            }
            let preview = value.get("preview").and_then(Value::as_str).unwrap();
            parts.push(format!("⇒ {preview}"));
        } else if !value.is_null() {
            parts.push(self.language.format_metadata(&value));
        }

        parts.extend(format_console(
            console,
            self.language.identity().console_prefix,
        ));
        let text = assemble_reply(&leading, &parts);
        ReplToolResponse {
            text,
            is_error: false,
            workspace_id: self.workspace_id.clone(),
            generation: self.generation,
            submission_id,
            status: "ok".into(),
            raw_value: Some(value),
        }
    }
}

fn redact_value(value: &mut Value) {
    use crate::pool::runtime::redact;
    match value {
        Value::String(s) => *s = redact(std::mem::take(s)),
        Value::Array(a) => a.iter_mut().for_each(redact_value),
        Value::Object(map) => {
            for (key, mut v) in std::mem::take(map) {
                redact_value(&mut v);
                map.insert(redact(key), v);
            }
        }
        _ => (),
    }
}

fn format_console(entries: &[ConsoleEntry], prefix: &str) -> Vec<String> {
    entries
        .iter()
        .map(|entry| {
            let label = match entry.level {
                ConsoleLevel::Log => prefix.to_string(),
                ConsoleLevel::Warn => format!("{prefix}.warn"),
                ConsoleLevel::Error => format!("{prefix}.error"),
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

fn assemble_reply(leading: &[String], parts: &[String]) -> String {
    let prefix = leading.join("\n\n");
    if parts.is_empty() {
        return prefix;
    }
    let body = parts.join("\n\n");
    let suffix = "\n[REPL output truncated; return smaller values or paginate inspection/history.]";
    let byte_budget = MAX_REPLY_BYTES
        .saturating_sub(prefix.len())
        .saturating_sub(suffix.len())
        .saturating_sub(2);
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
        format!("{prefix}\n\n{out}{suffix}")
    } else if out.is_empty() {
        prefix
    } else {
        format!("{prefix}\n\n{out}")
    }
}

struct WorkspaceSlot {
    meta: Arc<WorkspaceMeta>,
    workspace: Arc<Mutex<ReplWorkspace>>,
}

/// Manages isolated `ReplWorkspace` instances keyed by `(session_id, cwd, language)`.
pub struct ReplManager {
    pub(crate) pool_config: crate::config::CantConfig,
    languages: Arc<LanguageRegistry>,
    catalog: Arc<CapabilityCatalog>,
    adapters: Arc<AdapterHub>,
    jobs: Arc<JobManager>,
    store: Arc<StateStore>,
    comms: Arc<CommsHub>,
    sessions: Arc<SessionManager>,
    workspaces: Mutex<HashMap<(String, String, String), WorkspaceSlot>>,
}

impl ReplManager {
    pub fn new(
        languages: Arc<LanguageRegistry>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
    ) -> Self {
        Self::with_store(
            languages,
            catalog,
            adapters,
            jobs,
            Arc::new(StateStore::in_memory()),
        )
    }

    pub fn with_store(
        languages: Arc<LanguageRegistry>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
    ) -> Self {
        Self::with_launch(
            languages,
            catalog,
            adapters,
            jobs,
            store,
            InteractiveLaunchConfig::default(),
        )
    }

    pub(crate) fn with_launch(
        languages: Arc<LanguageRegistry>,
        catalog: Arc<CapabilityCatalog>,
        adapters: Arc<AdapterHub>,
        jobs: Arc<JobManager>,
        store: Arc<StateStore>,
        launch: InteractiveLaunchConfig,
    ) -> Self {
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let sessions = Arc::new(SessionManager::with_store(
            Arc::clone(&comms),
            launch,
            Arc::clone(&store),
        ));
        Self {
            pool_config: Default::default(),
            languages,
            catalog,
            adapters,
            jobs,
            store,
            comms,
            sessions,
            workspaces: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_pool_config(mut self, cfg: crate::config::CantConfig) -> Self {
        self.pool_config = cfg;
        self
    }

    pub(crate) async fn drain_session(&self, sid: &str) {
        let workspaces = {
            let mut all = self.workspaces.lock().await;
            let keys: Vec<_> = all.keys().filter(|(id, _, _)| id == sid).cloned().collect();
            keys.into_iter()
                .filter_map(|k| all.remove(&k))
                .collect::<Vec<_>>()
        };
        for slot in workspaces {
            slot.workspace.lock().await.clear_workspace().await;
        }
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

    pub fn languages(&self) -> &LanguageRegistry {
        &self.languages
    }

    pub fn catalog(&self) -> &CapabilityCatalog {
        &self.catalog
    }

    pub fn jobs(&self) -> &Arc<JobManager> {
        &self.jobs
    }

    pub fn comms(&self) -> &Arc<CommsHub> {
        &self.comms
    }

    /// Pre-warm a workspace's persistent guest runner in the background (idempotent and race-safe
    /// with concurrent `run()` calls because both synchronize on the per-workspace mutex).
    pub async fn warm_workspace(&self, key: WorkspaceKey) -> Result<(), String> {
        let lang = self
            .languages
            .get(&key.language)
            .ok_or_else(|| format!("Unsupported language: {}", key.language))?;
        let _writer = self
            .sessions
            .pool()
            .guard_repl(&key.session_id, Path::new(&key.cwd))?;
        let map_key = (
            key.session_id.clone(),
            key.cwd.clone(),
            key.language.clone(),
        );
        let workspace = {
            let mut guard = self.workspaces.lock().await;
            guard
                .entry(map_key)
                .or_insert_with(|| {
                    let ws = ReplWorkspace::new(
                        key,
                        lang,
                        Arc::clone(&self.catalog),
                        Arc::clone(&self.adapters),
                        Arc::clone(&self.jobs),
                        Arc::clone(&self.comms),
                        Arc::clone(&self.sessions),
                    );
                    let meta = ws.meta();
                    WorkspaceSlot {
                        meta,
                        workspace: Arc::new(Mutex::new(ws)),
                    }
                })
                .workspace
                .clone()
        };
        let mut ws = workspace.lock().await;
        ws.warm().await
    }

    /// Register a non-owning boot hook on `SessionManager` so every newly spawned or woken
    /// interactive session pre-warms its Steel runner in parallel with driver initialization.
    pub fn install_session_warmer(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        self.sessions.set_on_session_boot(Arc::new(move |session| {
            let Some(mgr) = weak.upgrade() else {
                return;
            };
            let mut env = BTreeMap::new();
            if let Some(ref ch) = session.channel_id {
                env.insert("CANT_ROOM_CHANNEL".to_string(), ch.clone());
            }
            let key = WorkspaceKey {
                session_id: session.id.clone(),
                cwd: session.cwd.clone(),
                language: "steel".into(),
                disabled_namespaces: Vec::new(),
                worker_driver: session.driver.clone(),
                env,
            };
            tokio::spawn(async move {
                let _ = mgr.warm_workspace(key).await;
            });
        }));
    }

    pub async fn run(
        &self,
        key: WorkspaceKey,
        request: ReplRequest,
    ) -> Result<ReplToolResponse, String> {
        let lang = self
            .languages
            .get(&key.language)
            .ok_or_else(|| format!("Unsupported language: {}", key.language))?;
        let sid = key.session_id.clone();
        // Capture before waiting behind another submission, never borrow a later turn.
        let reply = self.sessions.reply_routes.snapshot(&sid);
        let cwd_path = PathBuf::from(&key.cwd);
        let harness = crate::comms::infer_harness_with_driver(&sid, &key.worker_driver);
        let _writer = self
            .sessions
            .pool()
            .guard_repl(&key.session_id, Path::new(&key.cwd))?;
        let map_key = (
            key.session_id.clone(),
            key.cwd.clone(),
            key.language.clone(),
        );
        let incoming_env = key.env.clone();
        let disabled_namespaces = key.disabled_namespaces.clone();
        let driver = key.worker_driver.clone();
        let workspace = {
            let mut guard = self.workspaces.lock().await;
            guard
                .entry(map_key)
                .or_insert_with(|| {
                    let ws = ReplWorkspace::new(
                        key,
                        lang,
                        Arc::clone(&self.catalog),
                        Arc::clone(&self.adapters),
                        Arc::clone(&self.jobs),
                        Arc::clone(&self.comms),
                        Arc::clone(&self.sessions),
                    );
                    let meta = ws.meta();
                    WorkspaceSlot {
                        meta,
                        workspace: Arc::new(Mutex::new(ws)),
                    }
                })
                .workspace
                .clone()
        };
        let is_close = matches!(request, ReplRequest::Close);
        let is_eval = matches!(request, ReplRequest::Eval { .. });
        if !is_close {
            self.comms.touch_peer(&sid, &cwd_path, harness);
        }
        let _active_guard = (!is_close).then(|| self.comms.acquire_active(&sid));
        let mut ws = workspace.lock().await;
        // A warm runner is not a policy grant. Every invocation supplies its
        // own context; changing the installed namespace set invalidates bindings.
        ws.env = incoming_env;
        ws.disabled_namespaces = disabled_namespaces;
        ws.worker_driver = driver;
        let mut resp = ws.run_scoped(request, reply).await;
        if is_close {
            // A managed peer belongs to its session, not to this REPL workspace.
            if !self.sessions.has_session(&sid) {
                self.comms.close_transient_peer(&sid);
            }
        } else if is_eval {
            if let Some(delta) = self.comms.take_env_delta_for_session(&sid) {
                if !resp.text.is_empty() {
                    resp.text.push_str("\n\n");
                }
                resp.text.push_str(&delta);
            }
        }
        Ok(resp)
    }

    #[cfg(test)]
    async fn workspace_mutex_for_test(
        &self,
        key: &WorkspaceKey,
    ) -> Option<Arc<Mutex<ReplWorkspace>>> {
        let map_key = (
            key.session_id.clone(),
            key.cwd.clone(),
            key.language.clone(),
        );
        self.workspaces
            .lock()
            .await
            .get(&map_key)
            .map(|slot| Arc::clone(&slot.workspace))
    }

    pub async fn list_workspaces(&self) -> Vec<WorkspaceSummary> {
        let guard = self.workspaces.lock().await;
        guard.values().map(|slot| slot.meta.snapshot()).collect()
    }

    pub async fn tool_info(
        &self,
        language_id: &str,
        disabled_namespaces: &[String],
        session_id: Option<&str>,
    ) -> Result<(String, Value), String> {
        let lang = self
            .languages
            .get(language_id)
            .ok_or_else(|| format!("Unsupported language: {language_id}"))?;
        let mut extras = self.adapters.capabilities_for_optional_session(session_id);
        let mut metas = merge_visible_metas(
            self.catalog.metas_filtered(disabled_namespaces),
            &extras,
            disabled_namespaces,
        );
        if let Some(id) = session_id {
            // Session-level discovery has no cwd. Only advertise names that
            // fit every matching workspace, without reserving any new names.
            let mut contracts: Vec<_> = self
                .workspaces
                .lock()
                .await
                .values()
                .filter(|s| s.meta.session_id == id && s.meta.language == language_id)
                .map(|s| s.meta.replies.lock().unwrap().clone())
                .collect();
            if contracts.is_empty() {
                contracts.push(Default::default());
            }
            self.sessions.reply_routes.snapshot(id).extend(
                &self.catalog,
                &mut extras,
                &mut metas,
                disabled_namespaces,
                lang.as_ref(),
                &mut contracts,
            );
        }
        let description = lang.tool_description(&metas);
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
                    "description": "Optional guest language id (default: steel)."
                }
            }
        });
        Ok((description, schema))
    }

    pub async fn shutdown(&self) {
        self.sessions.shutdown_all();
        self.jobs.shutdown_all();
        if let Err(e) = self.sessions.pool().shutdown().await {
            eprintln!("[cantd] workspace shutdown: {e}");
        }
        let list: Vec<Arc<Mutex<ReplWorkspace>>> = {
            let mut guard = self.workspaces.lock().await;
            guard.drain().map(|(_, v)| v.workspace).collect()
        };
        for ws in list {
            let mut guard = ws.lock().await;
            let _ = guard.clear_workspace().await;
        }
        self.store.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::driver::WorkerDriverRegistry;
    use crate::language::LanguageIdentity;
    use crate::runner_process::RunnerCommand;
    use std::time::Duration;

    struct StubLang;
    impl GuestLanguage for StubLang {
        fn identity(&self) -> LanguageIdentity {
            LanguageIdentity {
                id: "steel",
                language: "Scheme",
                engine: "steel",
                program_format: "scheme",
                result_kind: "value",
                console_prefix: "",
            }
        }
        fn runner_command(&self) -> Result<RunnerCommand, String> {
            Err("stub".into())
        }
        fn project_bindings(&self, _: &[crate::capability::CapabilityMeta]) -> Value {
            json!([])
        }
        fn binding_name(
            &self,
            _: &[crate::capability::CapabilityMeta],
            m: &crate::capability::CapabilityMeta,
        ) -> String {
            m.api_path.join("/")
        }
        fn signature(
            &self,
            _: &[crate::capability::CapabilityMeta],
            m: &crate::capability::CapabilityMeta,
        ) -> String {
            format!("({})", m.api_path.join("/"))
        }
        fn tool_description(&self, _: &[crate::capability::CapabilityMeta]) -> String {
            "stub".into()
        }
        fn source_description(&self) -> &'static str {
            "code"
        }
        fn inputs_description(&self) -> &'static str {
            "inputs"
        }
        fn format_metadata(&self, v: &Value) -> String {
            v.to_string()
        }
        fn post_describe(
            &self,
            _: &str,
            v: Value,
            _: &[crate::capability::CapabilityMeta],
        ) -> Value {
            v
        }
    }

    fn make_manager() -> ReplManager {
        let mut langs = LanguageRegistry::new();
        langs.register(Arc::new(StubLang));
        let jobs = Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new())));
        let catalog = Arc::new(CapabilityCatalog::new());
        let adapters = Arc::new(AdapterHub::new());
        ReplManager::new(Arc::new(langs), catalog, adapters, jobs)
    }

    fn fixture() -> ReplWorkspace {
        let mgr = make_manager();
        ReplWorkspace::new(
            WorkspaceKey {
                session_id: "demo".into(),
                cwd: "/workspace/demo".into(),
                language: "steel".into(),
                disabled_namespaces: vec![],
                worker_driver: "demo".into(),
                env: BTreeMap::new(),
            },
            Arc::new(StubLang),
            mgr.catalog,
            mgr.adapters,
            mgr.jobs,
            mgr.comms,
            mgr.sessions,
        )
    }

    fn runner(script: &str) -> RunnerExecutor {
        let setup = r#"echo '{"type":"ready","protocolVersion":1,"runner":{"id":"demo","programFormat":"scheme","submissionIds":true}}'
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
        }
    }

    #[tokio::test]
    async fn loss_preserves_only_source_and_generation_until_explicit_clear() {
        let mut ws = fixture();
        ws.executor = Some(runner(
            r#"
            case "$frame" in *'"submissionId":1'*) ;; *) exit 1;; esac
            echo '{"type":"complete","runId":"r1","ok":true,"value":{"kind":"value","preview":"abc","truncated":true,"resultHint":"Try (result 1)"}}'
            read -r frame
            exit 1"#,
        ));
        let ok = ws.run(eval("(define bloom (input 'text))")).await;
        assert!(ok.text.contains("Try (result 1)"), "{}", ok.text);
        assert!(!ok.text.contains("retain the value in a definition"));
        let lost = ws.run(eval("bloom")).await;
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
        ws.run(ReplRequest::Reset).await;
        assert!(ws.history.is_empty());
        assert_eq!(ws.retained_bytes, 0);
        ws.executor = Some(runner("exit 1"));
        assert_eq!(ws.run(eval("5")).await.submission_id, Some(4));
        ws.run(ReplRequest::Close).await;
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
                argument_mode: ArgumentMode::Single,
                language_hints: serde_json::Map::new(),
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
        let mgr = make_manager();
        let key = WorkspaceKey {
            session_id: "visitor".into(),
            cwd: "/workspace/demo".into(),
            language: "steel".into(),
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
        let mgr = make_manager();
        let key = WorkspaceKey {
            session_id: "sess-busy".into(),
            cwd: "/tmp/repo".into(),
            language: "steel".into(),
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

    #[test]
    fn merge_session_metas_skips_invalid_and_duplicate_external_paths() {
        use crate::capability::{Capability, CapabilityError};
        use async_trait::async_trait;

        struct StubCap(CapabilityMeta);
        #[async_trait]
        impl Capability for StubCap {
            fn meta(&self) -> &CapabilityMeta {
                &self.0
            }
            async fn call(&self, _: &CallContext, _: Value) -> Result<Value, CapabilityError> {
                Ok(Value::Null)
            }
        }

        let meta = |tool: &str, path: &[&str]| CapabilityMeta {
            tool_name: tool.into(),
            api_path: path.iter().map(|s| (*s).into()).collect(),
            description: String::new(),
            params_schema: json!({}),
            result_schema: json!({}),
            argument_mode: ArgumentMode::Single,
            language_hints: serde_json::Map::new(),
        };

        let base = vec![meta("files_read", &["files", "read"])];
        let extras: Vec<Arc<dyn Capability>> = vec![
            Arc::new(StubCap(meta(
                "bad_hyphen",
                &["mcp", "agentic-review", "get"],
            ))),
            Arc::new(StubCap(meta("shadow_builtin", &["files", "read"]))),
            Arc::new(StubCap(meta("good_a", &["mcp", "agentic_review", "get"]))),
            Arc::new(StubCap(meta(
                "dup_extra",
                &["mcp", "agentic_review", "get"],
            ))),
        ];

        let merged = merge_visible_metas(base, &extras, &[]);
        let tools: Vec<&str> = merged.iter().map(|m| m.tool_name.as_str()).collect();
        assert_eq!(tools, vec!["files_read", "good_a"]);
    }

    #[tokio::test]
    async fn warm_workspace_leaves_installed_catalog_unfrozen_for_late_adapter_attach() {
        let mgr = make_manager();
        let key = WorkspaceKey {
            session_id: "sess-warm".into(),
            cwd: "/tmp/repo".into(),
            language: "steel".into(),
            disabled_namespaces: vec![],
            worker_driver: "pi".into(),
            env: BTreeMap::new(),
        };
        // StubLang fails runner_command(), so warm returns Err cleanly without poisoning state.
        assert!(mgr.warm_workspace(key.clone()).await.is_err());
        let ws = mgr.workspace_mutex_for_test(&key).await.unwrap();
        let guard = ws.lock().await;
        assert!(guard.installed_catalog.is_none());
        assert!(guard.executor.is_none());
    }
}
