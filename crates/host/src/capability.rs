//! Approval-free capability registry and execution context.

use crate::capabilities::output::OutputStore;
use crate::comms::CommsHub;
use crate::jobs::JobManager;
use crate::sessions::SessionManager;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CapabilityError {
    #[error("No capability is registered for {0}.")]
    NotFound(String),
    #[error("Capability {0} is disabled in this workspace profile.")]
    Disabled(String),
    #[error("Invalid arguments for {tool}: {message}")]
    InvalidArgs { tool: String, message: String },
    #[error("{name}: {message}")]
    Execution { name: String, message: String },
}

impl CapabilityError {
    pub fn name(&self) -> &str {
        match self {
            CapabilityError::NotFound(_) => "CapabilityNotFoundError",
            CapabilityError::Disabled(_) => "CapabilityDisabledError",
            CapabilityError::InvalidArgs { .. } => "ToolArgumentError",
            CapabilityError::Execution { name, .. } => name.as_str(),
        }
    }

    pub fn message(&self) -> String {
        match self {
            CapabilityError::Execution { message, .. } => message.clone(),
            other => other.to_string(),
        }
    }

    pub fn exec(name: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Execution {
            name: name.into(),
            message: message.into(),
        }
    }

    pub fn invalid_args(tool: impl Into<String>, message: impl Into<String>) -> Self {
        Self::InvalidArgs {
            tool: tool.into(),
            message: message.into(),
        }
    }
}

mod arguments;
pub mod semantic;
pub use arguments::{Arguments, CallShape, Field};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityMeta {
    pub tool_name: String,
    pub api_path: Vec<String>,
    pub description: String,
    pub params_schema: Value,
    pub result_schema: Value,
    pub arguments: Arguments,
}

impl CapabilityMeta {
    pub fn public_name(&self) -> String {
        self.api_path.join(".")
    }
}

/// Path fallback shared by name-based calls, discovery and catalog admission.
pub(crate) fn tool_path(name: &str) -> Vec<String> {
    name.strip_prefix("tools.")
        .unwrap_or(name)
        .split(['.', '/'])
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

pub fn is_path_disabled(api_path: &[String], disabled: &[String]) -> bool {
    if disabled.is_empty() {
        return false;
    }
    let dotted = api_path.join(".");
    disabled.iter().any(|entry| {
        let norm = entry.trim().replace('/', ".");
        if norm.is_empty() {
            return false;
        }
        dotted == norm
            || dotted.starts_with(&format!("{norm}."))
            || api_path.first().is_some_and(|first| first == &norm)
    })
}

/// Tracks line ranges read per canonical file path + SHA-256 digest within a workspace session,
/// enforcing safe `files/replace` only after full-file read coverage.
#[derive(Debug, Default)]
pub struct FileCoverageLedger {
    entries: Mutex<HashMap<PathBuf, CoverageEntry>>,
}

#[derive(Debug, Clone)]
struct CoverageEntry {
    sha256: String,
    total_lines: usize,
    ranges: Vec<(usize, usize)>,
}

impl FileCoverageLedger {
    pub fn record_complete(&self, canonical_path: PathBuf, sha256: String, total_lines: usize) {
        let mut guard = self.entries.lock().unwrap();
        guard.insert(
            canonical_path,
            CoverageEntry {
                sha256,
                total_lines,
                ranges: vec![(1, total_lines.max(1))],
            },
        );
    }

    pub fn record_chunk(
        &self,
        canonical_path: PathBuf,
        sha256: String,
        total_lines: usize,
        start_line: usize,
        end_line: usize,
    ) -> bool {
        let mut guard = self.entries.lock().unwrap();
        let entry = guard
            .entry(canonical_path)
            .or_insert_with(|| CoverageEntry {
                sha256: sha256.clone(),
                total_lines,
                ranges: Vec::new(),
            });
        if entry.sha256 != sha256 || entry.total_lines != total_lines {
            entry.sha256 = sha256;
            entry.total_lines = total_lines;
            entry.ranges.clear();
        }
        entry.ranges.push((start_line, end_line));
        entry.ranges.sort_by_key(|r| r.0);
        let mut merged: Vec<(usize, usize)> = Vec::new();
        for (s, e) in entry.ranges.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1.saturating_add(1) {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        entry.ranges = merged;
        Self::is_complete(entry)
    }

    pub fn has_complete(&self, canonical_path: &PathBuf, expected_sha256: &str) -> bool {
        let guard = self.entries.lock().unwrap();
        guard
            .get(canonical_path)
            .is_some_and(|e| e.sha256.eq_ignore_ascii_case(expected_sha256) && Self::is_complete(e))
    }

    fn is_complete(entry: &CoverageEntry) -> bool {
        entry.ranges.len() == 1 && entry.ranges[0].0 == 1 && entry.ranges[0].1 >= entry.total_lines
    }
}

pub(crate) fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub(crate) fn req_str<'a>(
    args: &'a Value,
    key: &str,
    tool: &str,
) -> Result<&'a str, CapabilityError> {
    opt_str(args, key).ok_or_else(|| {
        CapabilityError::invalid_args(tool, format!("Missing required string argument '{key}'."))
    })
}

#[derive(Clone)]
pub struct ExecutionContext {
    pub workspace: Arc<crate::repl::WorkspaceMeta>,
    /// Exactly the projection sent to this submission, not a second live catalog.
    pub bindings: Arc<dyn crate::language::BindingPlan>,
}

#[derive(Clone)]
pub enum CallOrigin {
    Execution(ExecutionContext),
    Control {
        launch: Option<cant_protocol::daemon::ReplLaunchId>,
        // Metadata for rendering existing room content and skill documents only.
        language: crate::language::Language,
    },
}

#[derive(Clone)]
pub struct CallContext {
    pub cwd: PathBuf,
    pub session_id: String,
    pub worker_driver: String,
    pub disabled_namespaces: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub file_coverage: Arc<FileCoverageLedger>,
    pub outputs: Arc<OutputStore>,
    pub pins: Arc<crate::capabilities::workspace::Pins>,
    pub origin: CallOrigin,
    pub catalog: Arc<CapabilityCatalog>,
    pub extra_capabilities: Vec<Arc<dyn Capability>>,
    pub jobs: Arc<JobManager>,
    pub comms: Arc<CommsHub>,
    pub sessions: Arc<SessionManager>,
}

impl CallContext {
    pub(crate) fn language(&self) -> crate::language::Language {
        match &self.origin {
            CallOrigin::Execution(exec) => exec.workspace.language,
            CallOrigin::Control { language, .. } => *language,
        }
    }

    pub(crate) fn execution(&self) -> Result<&ExecutionContext, CapabilityError> {
        match &self.origin {
            CallOrigin::Execution(exec) => Ok(exec),
            CallOrigin::Control { .. } => Err(CapabilityError::Disabled("execution".into())),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_language(&mut self, language: crate::language::Language) {
        let CallOrigin::Execution(exec) = &mut self.origin else {
            unreachable!()
        };
        Arc::get_mut(&mut exec.workspace).unwrap().language = language;
    }

    /// Merge session-forwarded environment variables underneath explicit per-call overrides.
    pub fn merged_env(&self, overrides: BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut env = self.env.clone();
        env.extend(overrides);
        env
    }
}

pub type DeliveryRollback = Box<dyn FnOnce() + Send>;

/// Process-local route identity, not an authorization token. Never reuse socket IDs,
/// call shapes or allocation addresses to identify a new registration or reply turn.
pub(crate) fn next_incarnation() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .expect("exhausted capability incarnations")
}

#[async_trait]
pub trait Capability: Send + Sync {
    fn meta(&self) -> &CapabilityMeta;
    /// Zero for static capabilities. Dynamic registrations change even on identical schemas.
    fn incarnation(&self) -> u64 {
        0
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError>;
    /// Tool/Raw may have resolved via path fallback. Keep the requested name
    /// available to dynamic providers until the request is actually enqueued.
    async fn call_named(
        &self,
        ctx: &CallContext,
        args: Value,
        _name: &str,
    ) -> Result<Value, CapabilityError> {
        self.call(ctx, args).await
    }
    /// Undo a successful allocation only if the runner never received the
    /// tool result. An error in a later guest expression is not a rollback.
    fn delivery_rollback(&self, _ctx: &CallContext, _result: &Value) -> Option<DeliveryRollback> {
        None
    }
}

#[derive(Default)]
struct CatalogInner {
    version: u64,
    order: Vec<String>,
    by_tool_name: HashMap<String, Arc<dyn Capability>>,
    by_api_path: HashMap<Vec<String>, Arc<dyn Capability>>,
}

#[derive(Default)]
pub struct CapabilityCatalog {
    inner: RwLock<CatalogInner>,
}

impl CapabilityCatalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, capability: Arc<dyn Capability>) {
        let meta = capability.meta();
        let mut guard = self.inner.write().unwrap();
        if !guard.by_tool_name.contains_key(&meta.tool_name) {
            guard.order.push(meta.tool_name.clone());
        }
        guard
            .by_api_path
            .insert(meta.api_path.clone(), Arc::clone(&capability));
        guard
            .by_tool_name
            .insert(meta.tool_name.clone(), capability);
        guard.version += 1;
    }

    pub fn version(&self) -> u64 {
        self.inner.read().unwrap().version
    }

    pub fn list(&self) -> Vec<Arc<dyn Capability>> {
        let guard = self.inner.read().unwrap();
        guard
            .order
            .iter()
            .filter_map(|name| guard.by_tool_name.get(name).cloned())
            .collect()
    }

    pub fn metas(&self) -> Vec<CapabilityMeta> {
        self.list().into_iter().map(|c| c.meta().clone()).collect()
    }

    pub fn get_by_api_path(&self, path: &[String]) -> Option<Arc<dyn Capability>> {
        self.inner.read().unwrap().by_api_path.get(path).cloned()
    }

    pub fn get_by_tool_name(&self, name: &str) -> Option<Arc<dyn Capability>> {
        self.inner.read().unwrap().by_tool_name.get(name).cloned()
    }
}

/// Render a compact, human- and agent-readable return-shape summary directly
/// from a capability's JSON `result_schema`, e.g.
/// `"{bindings: [{doc, key, kind, ownerHandle, rev, shape, updatedMs}], channelId, rev}"`
/// or `"[{apiPath, argumentMode, binding, description, language, name, toolName}]"`.
pub fn format_result_shape(schema: &Value) -> String {
    format_shape_inner(schema, 0)
}

fn format_shape_inner(schema: &Value, depth: usize) -> String {
    let Some(obj) = schema.as_object() else {
        return "any".into();
    };
    if obj.is_empty() {
        return "any".into();
    }
    if let Some(variants) = obj.get("oneOf").and_then(Value::as_array) {
        let parts: Vec<String> = variants
            .iter()
            .map(|v| format_shape_inner(v, depth))
            .collect();
        if !parts.is_empty() {
            return parts.join(" | ");
        }
    }
    if let Some(types) = obj.get("type").and_then(Value::as_array) {
        let names: Vec<&str> = types.iter().filter_map(Value::as_str).collect();
        if !names.is_empty() {
            return names.join(" | ");
        }
    }
    match obj.get("type").and_then(Value::as_str) {
        Some("object") => {
            if let Some(props) = obj.get("properties").and_then(Value::as_object) {
                if !props.is_empty() {
                    if depth >= 2 {
                        return "object".into();
                    }
                    let required: Option<HashSet<&str>> = obj
                        .get("required")
                        .and_then(Value::as_array)
                        .map(|arr| arr.iter().filter_map(Value::as_str).collect());
                    let fields: Vec<String> = props
                        .iter()
                        .map(|(k, v)| {
                            let opt = required
                                .as_ref()
                                .is_some_and(|req| !req.contains(k.as_str()));
                            let key_label = if opt { format!("{k}?") } else { k.clone() };
                            match v.get("type").and_then(Value::as_str) {
                                Some("array") => {
                                    format!("{key_label}: {}", format_shape_inner(v, depth + 1))
                                }
                                Some("object") if v.get("properties").is_some() && depth == 0 => {
                                    format!("{key_label}: {}", format_shape_inner(v, depth + 1))
                                }
                                _ => key_label,
                            }
                        })
                        .collect();
                    return format!("{{{}}}", fields.join(", "));
                }
            }
            if let Some(additional) = obj.get("additionalProperties") {
                if additional == &Value::Bool(true) {
                    return "object<string, any>".into();
                }
                if additional.is_object() {
                    return format!(
                        "object<string, {}>",
                        format_shape_inner(additional, depth + 1)
                    );
                }
            }
            "object".into()
        }
        Some("array") => match obj.get("items") {
            Some(items) => format!("[{}]", format_shape_inner(items, depth)),
            None => "[any]".into(),
        },
        Some(other) => other.into(),
        None => "any".into(),
    }
}
