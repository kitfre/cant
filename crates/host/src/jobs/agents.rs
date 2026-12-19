//! Single fresh-context workers (`agents/*`),
//! powered by the pluggable `WorkerDriver` (default: `agy acp` on your Google subscription).

use crate::capability::{
    ArgumentMode, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use crate::comms::{ChannelArg, WorkerPeerGuard};
use crate::jobs::driver::{ProgressCallback, WorkerOutcome, WorkerSpec};
use crate::jobs::{
    log_hint, non_empty_cwd, truncate_head_utf8, truncate_tail_utf8, JobManager, JobTiming,
    NotifyMode, MAX_OUTPUT_REPLY_BYTES,
};
use async_trait::async_trait;
use cant_protocol::daemon::{CompletionNotice, DaemonEvent, JobSummary};
use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES;
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_OUTSTANDING_DELEGATES: usize = 32;
const DEFAULT_FOREGROUND_TIMEOUT_SECS: u64 = 40;
const MAX_FOREGROUND_TIMEOUT_SECS: u64 = 45;
const MAX_MONITOR_BYTES: usize = 50 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum WorkerStatus {
    Queued,
    Running,
    Completed(WorkerOutcome),
    Failed(String),
    Cancelled,
}

impl WorkerStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed(_) => "completed",
            Self::Failed(_) => "failed",
            Self::Cancelled => "cancelled",
        }
    }
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed(_) | Self::Failed(_) | Self::Cancelled)
    }
}

pub struct DelegateJob {
    pub id: String,
    pub session_id: String,
    pub name: String,
    pub task: String,
    pub cwd: PathBuf,
    pub notify: NotifyMode,
    pub status: WorkerStatus,
    pub monitor: String,
    pub timing: JobTiming,
    pub cancel_token: CancellationToken,
}

impl DelegateJob {
    pub fn status_str(&self) -> &'static str {
        self.status.as_str()
    }
    pub fn elapsed_ms(&self) -> u64 {
        self.timing.elapsed_ms()
    }
    pub fn push_monitor(&mut self, chunk: &str) {
        self.monitor.push_str(chunk);
        if self.monitor.len() > MAX_MONITOR_BYTES {
            self.monitor = truncate_tail_utf8(&self.monitor, MAX_MONITOR_BYTES);
        }
    }
    pub fn tail(&self, max_bytes: usize) -> String {
        match &self.status {
            WorkerStatus::Completed(out) => truncate_tail_utf8(&out.text, max_bytes),
            WorkerStatus::Failed(error) if !self.monitor.is_empty() && error.len() < max_bytes => {
                let separator = if self.monitor.ends_with('\n') {
                    ""
                } else {
                    "\n"
                };
                let mut tail =
                    truncate_tail_utf8(&self.monitor, max_bytes - error.len() - separator.len());
                if !tail.is_empty() {
                    tail.push_str(separator);
                }
                tail.push_str(error);
                tail
            }
            WorkerStatus::Failed(error) => truncate_tail_utf8(error, max_bytes),
            _ => truncate_tail_utf8(&self.monitor, max_bytes),
        }
    }
    pub fn summary(&self) -> JobSummary {
        JobSummary {
            id: self.id.clone(),
            kind: "delegate".into(),
            name: self.name.clone(),
            session_id: self.session_id.clone(),
            status: self.status_str().into(),
            elapsed_ms: self.elapsed_ms(),
            started_at_ms: Some(self.timing.started_at_ms),
            finished_at_ms: self.timing.finished_at_ms(),
            summary: self.task.clone(),
            cwd: non_empty_cwd(&self.cwd),
        }
    }

    fn notice(&self) -> Option<CompletionNotice> {
        if self.notify == NotifyMode::Off {
            return None;
        }
        let text = match &self.status {
            WorkerStatus::Completed(out) => &out.text,
            WorkerStatus::Failed(error) => error,
            _ => return None,
        };
        Some(CompletionNotice {
            job_id: self.id.clone(),
            kind: "delegate".into(),
            name: self.name.clone(),
            status: self.status_str().into(),
            notify: self.notify.as_str().into(),
            summary: format!(
                "Delegate `{}` ({}) {} in {}ms — {}",
                self.name,
                self.id,
                self.status_str(),
                self.elapsed_ms(),
                text.chars().take(240).collect::<String>()
            ),
            exit_code: None,
            log_hint: Some(log_hint(&self.id)),
            revision: None,
            finished_at_ms: self.timing.finished_at_ms(),
        })
    }
}

pub fn cancel_delegate_job(job: &Arc<Mutex<DelegateJob>>) {
    let mut g = job.lock().unwrap();
    if !g.status.is_terminal() {
        g.status = WorkerStatus::Cancelled;
        g.timing.finish();
        g.cancel_token.cancel();
    }
}

fn parse_capabilities_opt(val: Option<&Value>) -> Option<Vec<String>> {
    val.and_then(Value::as_array).map(|arr| {
        arr.iter()
            .filter_map(|v| v.as_str().map(ToString::to_string))
            .collect()
    })
}

fn worker_driver<'a>(args: &'a Value, default: &'a str) -> Result<&'a str, CapabilityError> {
    match args.get("driver") {
        None => Ok(default),
        Some(value) => value
            .as_str()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                CapabilityError::invalid_args("driver", "Expected a nonempty worker driver ID.")
            }),
    }
}

fn resolve_worker_cwd(base: &Path, supplied: Option<&str>) -> PathBuf {
    match supplied {
        Some(p) if Path::new(p).is_absolute() => PathBuf::from(p),
        Some(p) => base.join(p),
        None => base.to_path_buf(),
    }
}

fn check_worker(ctx: &CallContext, cwd: &std::path::Path) -> Result<(), CapabilityError> {
    ctx.sessions
        .pool()
        .reject_bare(cwd)
        .map_err(|e| CapabilityError::exec("WorkspaceError", e))
}

struct Worker {
    driver: String,
    spec: WorkerSpec,
    peer: Option<WorkerPeerGuard>,
}

impl Worker {
    fn prepare(ctx: &CallContext, args: &Value, mode: Mode) -> Result<Self, CapabilityError> {
        check_worker(ctx, &ctx.cwd)?;
        let task = args
            .get("task")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| CapabilityError::invalid_args("task", "Missing 'task'."))?;
        let cwd = resolve_worker_cwd(&ctx.cwd, args.get("cwd").and_then(Value::as_str));
        check_worker(ctx, &cwd)?;
        let timeout = args.get("timeoutSec").and_then(Value::as_u64);
        Ok(Self {
            driver: worker_driver(args, &ctx.worker_driver)?.to_owned(),
            spec: WorkerSpec {
                name: args
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("agent")
                    .into(),
                task: task.into(),
                cwd,
                timeout_secs: match mode {
                    Mode::Run => Some(
                        timeout
                            .unwrap_or(DEFAULT_FOREGROUND_TIMEOUT_SECS)
                            .clamp(1, MAX_FOREGROUND_TIMEOUT_SECS),
                    ),
                    Mode::Start => timeout,
                },
                input: args.get("input").cloned(),
                output_schema: args.get("outputSchema").cloned(),
                model: args.get("model").and_then(Value::as_str).map(str::to_owned),
                capabilities: parse_capabilities_opt(args.get("capabilities")),
                session_id: None,
                channels: Vec::new(),
            },
            peer: None,
        })
    }

    fn attach(
        &mut self,
        ctx: &CallContext,
        args: &Value,
        id: &str,
        receipt: Option<&mut Value>,
    ) -> Result<(), CapabilityError> {
        let Some(arg) = ChannelArg::parse(args.get("channel"))
            .map_err(|e| CapabilityError::invalid_args("channel", e))?
        else {
            return Ok(());
        };
        let sid = format!("worker-{id}");
        let (guard, plan) = ctx
            .comms
            .attach_worker_to_channels(
                &ctx.session_id,
                &ctx.cwd,
                &sid,
                &self.spec.name,
                &self.spec.cwd,
                &arg,
            )
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        if let Some(receipt) = receipt {
            receipt["channelId"] = json!(plan.primary_channel_id);
            receipt["peer"] = json!(plan.peer_handle);
            if plan.channel_ids.len() > 1 {
                receipt["channels"] = json!(plan.channel_ids);
            }
        }
        self.peer = Some(guard);
        self.spec.task.push_str("\n\n");
        self.spec.task.push_str(&plan.prompt_block);
        self.spec.session_id = Some(sid);
        self.spec.channels = plan.channel_ids;
        Ok(())
    }

    async fn execute(
        self,
        jobs: &JobManager,
        job: Option<&Mutex<DelegateJob>>,
        cancel: CancellationToken,
        progress: ProgressCallback,
    ) -> Result<WorkerOutcome, String> {
        let driver = jobs
            .drivers
            .get(&self.driver)
            .ok_or_else(|| format!("Unknown worker driver '{}'.", self.driver))?;
        let _permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("Worker cancelled while queued.".into()),
            res = jobs.worker_pool.acquire() => res.map_err(|_| "Worker pool closed.".to_string())?,
        };
        if let Some(job) = job {
            let mut g = job.lock().unwrap();
            if g.status == WorkerStatus::Cancelled {
                return Err("Worker cancelled while queued.".into());
            }
            g.status = WorkerStatus::Running;
            jobs.emit_event(&g.session_id, DaemonEvent::JobUpdated { job: g.summary() });
        }
        driver.run(self.spec, progress, cancel).await
    }

    fn start(
        mut self,
        ctx: &CallContext,
        args: &Value,
        id: String,
    ) -> Result<Value, CapabilityError> {
        let notify = NotifyMode::parse(args.get("notify").and_then(Value::as_str))
            .map_err(|e| CapabilityError::invalid_args("agents.start", e))?;
        let mut receipt =
            json!({"id":id, "name":self.spec.name, "status":"queued", "notify":notify.as_str()});
        let jobs = Arc::clone(&ctx.jobs);
        let session_id = ctx.sessions.job_owner(&ctx.session_id);
        let managed = jobs.managed_owner(&session_id);
        let cancel = CancellationToken::new();
        let job = {
            let mut map = jobs.delegates.lock().unwrap();
            if map
                .values()
                .filter(|j| !j.lock().unwrap().status.is_terminal())
                .count()
                >= MAX_OUTSTANDING_DELEGATES
            {
                return Err(CapabilityError::exec(
                    "JobLimitError",
                    format!(
                        "At most {MAX_OUTSTANDING_DELEGATES} delegate jobs may be outstanding."
                    ),
                ));
            }
            let task = self.spec.task.chars().take(120).collect();
            self.attach(ctx, args, &id, Some(&mut receipt))?;
            let job = DelegateJob {
                id: id.clone(),
                session_id: session_id.clone(),
                name: self.spec.name.clone(),
                task,
                cwd: self.spec.cwd.clone(),
                notify,
                status: WorkerStatus::Queued,
                monitor: String::new(),
                timing: JobTiming::start(),
                cancel_token: cancel.clone(),
            };
            let summary = job.summary();
            let job = Arc::new(Mutex::new(job));
            map.insert(id.clone(), Arc::clone(&job));
            jobs.emit_event(&session_id, DaemonEvent::JobUpdated { job: summary });
            job
        };
        tokio::spawn(async move {
            let progress_job = Arc::clone(&job);
            let events = Arc::clone(&jobs);
            let progress: ProgressCallback = Arc::new(move |chunk| {
                let mut g = progress_job.lock().unwrap();
                if !g.status.is_terminal() {
                    g.push_monitor(&chunk);
                    events.emit_event(
                        &g.session_id,
                        DaemonEvent::JobOutput {
                            id: id.clone(),
                            chunk,
                        },
                    );
                }
            });
            let result = self.execute(&jobs, Some(&job), cancel, progress).await;
            let mut g = job.lock().unwrap();
            if g.status == WorkerStatus::Cancelled {
                return;
            }
            g.status = match result {
                Ok(outcome) => WorkerStatus::Completed(outcome),
                Err(error) => WorkerStatus::Failed(error),
            };
            g.timing.finish();
            jobs.emit_event(&session_id, DaemonEvent::JobUpdated { job: g.summary() });
            // Under the job lock, like scripts: inspection never races the notice.
            if let Some(n) = g.notice() {
                jobs.publish_notice(session_id, n, managed);
            }
        });
        Ok(receipt)
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Start,
    Run,
}
struct Agents(CapabilityMeta, Mode);
#[async_trait]
impl Capability for Agents {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let mut worker = Worker::prepare(ctx, &args, self.1)?;
        let id = format!("bgdel_{}", &Uuid::new_v4().simple().to_string()[..12]);
        {
            let _gate = ctx
                .sessions
                .admit()
                .map_err(|e| CapabilityError::exec("DaemonDraining", e))?;
            match self.1 {
                Mode::Start => return worker.start(ctx, &args, id),
                Mode::Run => worker.attach(ctx, &args, &id, None)?,
            }
        }
        let out = worker
            .execute(&ctx.jobs, None, CancellationToken::new(), Arc::new(|_| {}))
            .await
            .map_err(|e| {
                let (mut message, truncated) = truncate_head_utf8(&e, MAX_OUTPUT_REPLY_BYTES);
                if truncated {
                    message.push_str("… [error truncated]");
                }
                CapabilityError::exec("AgentRunError", message)
            })?;
        Ok(worker_output(json!({}), &out))
    }
}

/// Prefer intact structured fields over a duplicate JSON text preview. Reserve
/// space for the ToolResult envelope (r<u64>, call_<u64>), flags and newline.
fn worker_output(mut reply: Value, out: &WorkerOutcome) -> Value {
    let mut remaining =
        DEFAULT_MAX_PROTOCOL_BYTES - 256 - serde_json::to_vec(&reply).unwrap().len();
    for (key, field) in [("data", &out.data), ("usage", &out.usage)] {
        reply[key] = Value::Null;
        if let Some(value) = field {
            let bytes = serde_json::to_vec(value).unwrap().len();
            if bytes <= remaining {
                reply[key] = value.clone();
                remaining -= bytes;
            } else {
                reply[format!("{key}Oversize")] = json!(true);
            }
        }
    }
    // Each input byte expands to at most six bytes (\u00xx) inside a JSON string.
    let (text, truncated) =
        truncate_head_utf8(&out.text, MAX_OUTPUT_REPLY_BYTES.min(remaining / 6));
    reply["text"] = Value::String(text);
    reply["textTruncated"] = json!(truncated);
    reply
}

struct AgentsResult(CapabilityMeta);
#[async_trait]
impl Capability for AgentsResult {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let id = args
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| CapabilityError::invalid_args("agents.result", "Missing 'id'."))?;
        let owner = ctx.sessions.job_owner(&ctx.session_id);
        let job = ctx
            .jobs
            .delegates
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| {
                CapabilityError::exec("JobNotFoundError", format!("No delegate job '{id}'."))
            })?;
        let g = job.lock().unwrap();
        if g.session_id != owner {
            return Err(CapabilityError::exec(
                "JobOwnershipError",
                "Delegate job belongs to another session.",
            ));
        }
        if g.status.is_terminal() {
            ctx.jobs.dismiss_notice(&owner, id);
        }
        let (name, truncated) = truncate_head_utf8(&g.name, MAX_OUTPUT_REPLY_BYTES);
        let mut result = json!({
            "id": g.id, "name": name, "status": g.status_str(), "durationMs": g.elapsed_ms(),
        });
        if truncated {
            result["nameTruncated"] = json!(true);
        }
        match &g.status {
            WorkerStatus::Completed(out) => return Ok(worker_output(result, out)),
            WorkerStatus::Failed(e) => {
                let (error, truncated) = truncate_head_utf8(e, MAX_OUTPUT_REPLY_BYTES);
                result["error"] = Value::String(error);
                result["errorTruncated"] = json!(truncated);
            }
            _ => {}
        }
        Ok(result)
    }
}

fn steel_hints(positional: &[&str], keywords: &[(&str, &str)]) -> Map<String, Value> {
    let mut inner = Map::new();
    if !positional.is_empty() {
        inner.insert("positional".into(), json!(positional));
    }
    if !keywords.is_empty() {
        let mut kw = Map::new();
        for (field, k) in keywords {
            kw.insert((*field).into(), Value::String((*k).into()));
        }
        inner.insert("keywords".into(), Value::Object(kw));
    }
    let mut m = Map::new();
    m.insert("steel".into(), Value::Object(inner));
    m
}

pub fn register(catalog: &CapabilityCatalog) {
    for (mode, method, description) in [
        (Mode::Start, "start", "Launch one background worker. Returns a receipt; use agents/result with its id even when notify is off."),
        (Mode::Run, "run", "Run one foreground worker (40s default, 45s max), returning text, data and usage."),
    ] {
        let mut schema = json!({
            "type":"object",
            "additionalProperties": false,
            "required": ["task"],
            "properties": {
                "task": { "type": "string" },
                "name": { "type": "string" },
                "input": {},
                "cwd": {"type":"string"},
                "capabilities": { "type": "array", "items": { "type": "string" } },
                "driver": { "type": "string", "description": "Worker driver ID; defaults to the workspace driver." },
                "model": { "type": "string" },
                "timeoutSec": { "type": "integer", "minimum": 1, "maximum": 45 },
                "outputSchema": { "type": "object" },
                "channel": { "description": "Attach worker to a channel: true, channel/#room name, or array of channel names." }
            }
        });
        if let Mode::Start = mode {
            schema["properties"]["notify"] = json!({ "type": "string", "enum": ["active", "passive", "off"] });
            schema["properties"]["timeoutSec"] = json!({ "type": "integer", "minimum": 0 });
        }
        let result_schema = match mode {
            Mode::Start => json!({
                "type": "object",
                "required": ["id", "name", "status", "notify"],
                "properties": {
                    "id": { "type": "string" },
                    "name": { "type": "string" },
                    "status": { "type": "string", "enum": ["queued"] },
                    "notify": { "type": "string", "enum": ["active", "passive", "off"] },
                    "channelId": { "type": "string" },
                    "peer": { "type": "string" },
                    "channels": { "type": "array", "items": { "type": "string" } }
                }
            }),
            Mode::Run => json!({
                "type": "object",
                "required": ["data", "usage", "text", "textTruncated"],
                "properties": {
                    "data": {},
                    "dataOversize": { "type": "boolean" },
                    "usage": {},
                    "usageOversize": { "type": "boolean" },
                    "text": { "type": "string" },
                    "textTruncated": { "type": "boolean" }
                }
            }),
        };
        catalog.register(Arc::new(Agents(CapabilityMeta {
            tool_name: format!("__cant_agents_{method}"),
            api_path: vec!["agents".into(), method.into()],
            description: description.into(),
            params_schema: schema,
            result_schema,
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["task"], &[("timeoutSec", "timeout-seconds")]),
        }, mode)));
    }

    catalog.register(Arc::new(AgentsResult(CapabilityMeta {
        tool_name: "__cant_agents_result".into(),
        api_path: vec!["agents".into(), "result".into()],
        description: "Read worker status or final text, structured data and usage by job id. Only the owning session may read results."
            .into(),
        params_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["id"],
            "properties": { "id": { "type": "string" } }
        }),
        result_schema: json!({
            "type": "object",
            "required": ["id", "name", "status", "durationMs"],
            "properties": {
                "id": { "type": "string" },
                "name": { "type": "string" },
                "nameTruncated": { "type": "boolean" },
                "status": { "type": "string", "enum": ["queued", "running", "completed", "failed", "cancelled"] },
                "durationMs": { "type": "integer" },
                "data": {},
                "dataOversize": { "type": "boolean" },
                "usage": {},
                "usageOversize": { "type": "boolean" },
                "text": { "type": "string" },
                "textTruncated": { "type": "boolean" },
                "error": { "type": "string" },
                "errorTruncated": { "type": "boolean" }
            }
        }),
        argument_mode: ArgumentMode::Single,
        language_hints: steel_hints(&["id"], &[]),
    })));
}

#[cfg(test)]
mod lifecycle_tests;
