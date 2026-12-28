//! Pure, depth-1 sub-LM calls: `llm/ask` and `llm/map`.
//!
//! Pi uses a single SDK completion, not an agent session (see `pi`).
//! AGY runs headless `agy` (`--no-server`) in a throwaway sandbox with an isolated
//! `HOME` / `XDG_*` profile (copying only cached OAuth credentials when present, never user
//! hooks, plugins, rules, skills, or MCP configs), a workspace containing only a tool-less
//! custom agent, deny-all permission settings, stripped `CANT_*` env vars, and `CANT_SUB_LLM=1`.
//! Prompts travel over stdin as one `stream-json` user event so payload size and leading dashes
//! never reach argv. Each child runs in a supervised process group (`GroupChild::supervise_group`)
//! so descendants are killed on leader exit, overflow, timeout, or caller cancellation.
//! This isolates the backend profile and cooperatively blocks Cant recursion; it is not an OS
//! container or VM sandbox against arbitrary same-user processes.

mod pi;

use crate::capability::{
    Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use crate::config::{CantConfig, LlmConfig, LlmDriver};
use crate::pool::runtime::GroupChild;
use crate::quota::is_quota_exhausted;
use async_trait::async_trait;
use cant_protocol::daemon::SUB_LLM_ENV;
use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::task::JoinSet;
use tokio_util::task::AbortOnDropHandle;

const DEFAULT_MODEL: &str = "gemini-helium-low";

impl LlmDriver {
    fn as_str(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Pi => "pi",
        }
    }

    fn native_model(self) -> &'static str {
        match self {
            Self::Agy => DEFAULT_MODEL,
            Self::Pi => pi::DEFAULT_MODEL,
        }
    }
}

const DEFAULT_CONCURRENCY: u64 = 4;
const MAX_CONCURRENCY: usize = 8;
const DEFAULT_MAX_ITEMS: u64 = 64;
const MAX_ITEMS: u64 = 128;
const MAX_INPUT_BYTES: usize = 128 * 1024;
const MAX_PROMPT_BYTES: usize = 32 * 1024;
const MAX_SCHEMA_BYTES: usize = 32 * 1024;
const MAX_MODEL_BYTES: usize = 128;
const DEFAULT_TIMEOUT_SECS: u64 = 60;
const MIN_TIMEOUT_SECS: u64 = 5;
const MAX_TIMEOUT_SECS: u64 = 300;
const MAX_STDOUT_BYTES: usize = 16 * 1024 * 1024;
const STDERR_TAIL_BYTES: usize = 2 * 1024;

/// Strictly below `DEFAULT_MAX_PROTOCOL_BYTES` (2 MiB), leaving 128 KiB headroom for the
/// runner `ParentMessage::ToolResult` wrapper.
const MAX_REPLY_BYTES: usize = DEFAULT_MAX_PROTOCOL_BYTES - 128 * 1024;
const MAX_ERROR_MESSAGE_BYTES: usize = 384;
/// Worst-case serialized byte size of one `kind: "size"` fallback row (ASCII message + metadata).
const SIZE_ERROR_RESERVE_BYTES: usize = 400;
const SIZE_ERROR_MESSAGE: &str = "response exceeded aggregate reply budget (1920 KiB)";

const AGENT: &str = "cant-sub-llm";
/// `excludeDefaultComponents` drops Antigravity's default prompt and tool set. `finish` is
/// the one tool kept: `agy --json-schema` delivers `structured_output` through it.
const AGENT_MD: &str = "---
name: cant-sub-llm
description: Pure text function for Cant llm/ask and llm/map.
excludeDefaultComponents: true
subagent: false
tools:
  - finish
---
You are a pure function inside a data pipeline. Answer the request directly and only from the provided input.
";
/// Beneath the tool-less agent: deny rules beat every allow rule and permission mode.
const DENY_ALL: &[&str] = &[
    "read_file(*)",
    "write_file(*)",
    "read_url(*)",
    "execute_url(*)",
    "download_url(*)",
    "command(*)",
    "mcp(*)",
];

const JSON_SCHEMA_TYPES: &[&str] = &[
    "null", "boolean", "object", "array", "number", "string", "integer",
];

/// Operator configuration resolved against the hard bounds.
#[derive(Debug, Clone)]
struct Backend {
    default_driver: LlmDriver,
    // Pin one SDK per batch without probing a Pi installation on AGY calls.
    pi: OnceLock<Result<pi::Launch, &'static str>>,
    agy_binary: OsString,
    default_model: String,
    fallback: Option<(LlmDriver, String)>,
    max_concurrency: usize,
    default_timeout_secs: u64,
    /// Optional real user home directory from which cached OAuth credentials are copied into
    /// each turn's isolated profile (`None` in offline fake-binary tests).
    auth_profile_home: Option<PathBuf>,
    /// Optional `<cant_data_dir>/llm-usage` directory for appending JSONL usage records.
    usage_dir: Option<PathBuf>,
    /// Optional calling session/channel/language attribution for `llm-usage` rows.
    usage_attribution: crate::usage_log::UsageAttribution,
    #[cfg(test)]
    timeout_override: Option<Duration>,
    #[cfg(test)]
    max_stdout_override: Option<usize>,
    #[cfg(test)]
    max_reply_bytes_override: Option<usize>,
}

impl Backend {
    fn from_config(config: &LlmConfig) -> Self {
        let default_driver = config.default_driver.unwrap_or_default();
        let fallback = config.fallback_driver.map(|driver| {
            let model = config
                .fallback_model
                .as_deref()
                .map(str::trim)
                .filter(|m| !m.is_empty())
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| driver.native_model().into());
            (driver, model)
        });
        Self {
            default_driver,
            pi: OnceLock::new(),
            agy_binary: config
                .binary
                .clone()
                .filter(|p| !p.as_os_str().is_empty())
                .map(OsString::from)
                .or_else(|| std::env::var_os("CANT_AGY_BIN").filter(|p| !p.is_empty()))
                .unwrap_or_else(|| "agy".into()),
            default_model: config
                .default_model
                .as_deref()
                .map(str::trim)
                .filter(|m| !m.is_empty())
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| default_driver.native_model().into()),
            fallback,
            max_concurrency: config
                .max_concurrency
                .unwrap_or(MAX_CONCURRENCY)
                .clamp(1, MAX_CONCURRENCY),
            default_timeout_secs: config
                .default_timeout_seconds
                .unwrap_or(DEFAULT_TIMEOUT_SECS)
                .clamp(MIN_TIMEOUT_SECS, MAX_TIMEOUT_SECS),
            auth_profile_home: std::env::var_os("HOME")
                .filter(|h| !h.is_empty())
                .map(PathBuf::from),
            usage_dir: None,
            usage_attribution: crate::usage_log::UsageAttribution::default(),
            #[cfg(test)]
            timeout_override: None,
            #[cfg(test)]
            max_stdout_override: None,
            #[cfg(test)]
            max_reply_bytes_override: None,
        }
    }

    fn effective_timeout(&self, turn_timeout_secs: u64) -> Duration {
        #[cfg(test)]
        if let Some(override_dur) = self.timeout_override {
            return override_dur;
        }
        Duration::from_secs(turn_timeout_secs)
    }

    fn effective_max_stdout(&self) -> usize {
        #[cfg(test)]
        if let Some(limit) = self.max_stdout_override {
            return limit;
        }
        MAX_STDOUT_BYTES
    }

    fn effective_max_reply_bytes(&self) -> usize {
        #[cfg(test)]
        if let Some(limit) = self.max_reply_bytes_override {
            return limit;
        }
        MAX_REPLY_BYTES
    }
}

/// Validated settings shared by every turn of one call.
#[derive(Debug)]
struct Turn {
    driver: LlmDriver,
    model: String,
    schema: Option<String>,
    schema_value: Option<Value>,
    timeout_secs: u64,
}

impl Turn {
    fn parse(tool: &str, args: &Value, backend: &Backend) -> Result<Self, CapabilityError> {
        let driver = match args.get("driver") {
            None => backend.default_driver,
            Some(value) => LlmDriver::deserialize(value)
                .map_err(|_| invalid(tool, "'driver' must be 'agy' or 'pi'."))?,
        };
        let model = match args.get("model") {
            None | Some(Value::Null) if driver == backend.default_driver => {
                backend.default_model.clone()
            }
            None | Some(Value::Null) => driver.native_model().into(),
            Some(Value::String(model)) => model.trim().to_string(),
            Some(_) => return Err(invalid(tool, "'model' must be a string.")),
        };
        if model.is_empty()
            || model.len() > MAX_MODEL_BYTES
            || model.starts_with('-')
            || model.chars().any(char::is_control)
        {
            return Err(invalid(tool, "Invalid model ID."));
        }
        if driver == LlmDriver::Pi && !pi::valid_model(&model) {
            return Err(invalid(tool, "Pi requires an exact provider/model ID."));
        }
        let (schema, schema_value) = match args.get("schema") {
            None | Some(Value::Null) => (None, None),
            Some(schema) => {
                let text = validate_schema(tool, schema)?;
                if driver == LlmDriver::Pi {
                    pi::validate_schema(&model, schema).map_err(|msg| invalid(tool, msg))?;
                }
                (Some(text), Some(schema.clone()))
            }
        };
        let timeout_secs = opt_u64(tool, args, "timeoutSeconds")?
            .unwrap_or(backend.default_timeout_secs)
            .clamp(MIN_TIMEOUT_SECS, MAX_TIMEOUT_SECS);
        Ok(Self {
            driver,
            model,
            schema,
            schema_value,
            timeout_secs,
        })
    }

    /// Every value is attached with `=`, so none can be read as another flag.
    fn agy_argv(&self, sandbox: &Path) -> Vec<OsString> {
        let mut argv: Vec<OsString> = vec![
            "--no-server".into(),
            "--input-format=stream-json".into(),
            "--output-format=stream-json".into(),
            "--disable-slash-commands".into(),
            format!("--agent={AGENT}").into(),
            format!("--model={}", self.model).into(),
            format!("--print-timeout={}s", self.timeout_secs).into(),
            path_flag("--settings=", &sandbox.join("settings.json")),
        ];
        if self.schema.is_some() {
            argv.push(path_flag("--json-schema=", &sandbox.join("schema.json")));
        }
        argv
    }
}

fn path_flag(flag: &str, path: &Path) -> OsString {
    let mut arg = OsString::from(flag);
    arg.push(path);
    arg
}

fn invalid(tool: &str, message: impl Into<String>) -> CapabilityError {
    CapabilityError::invalid_args(tool, message)
}

fn opt_u64(tool: &str, args: &Value, key: &str) -> Result<Option<u64>, CapabilityError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| invalid(tool, format!("'{key}' must be a non-negative integer."))),
    }
}

fn is_valid_json_schema_type(name: &str) -> bool {
    JSON_SCHEMA_TYPES.contains(&name)
}

fn validate_schema(tool: &str, schema: &Value) -> Result<String, CapabilityError> {
    let Some(fields) = schema.as_object().filter(|fields| !fields.is_empty()) else {
        return Err(invalid(
            tool,
            "'schema' must be a non-empty JSON Schema object.",
        ));
    };
    let valid_type = match fields.get("type") {
        None => true,
        Some(Value::String(name)) => is_valid_json_schema_type(name),
        Some(Value::Array(types)) => {
            !types.is_empty()
                && types
                    .iter()
                    .all(|t| t.as_str().is_some_and(is_valid_json_schema_type))
        }
        Some(_) => false,
    };
    if !valid_type {
        return Err(invalid(
            tool,
            "'schema.type' must be a valid JSON Schema type (null, boolean, object, array, number, string, integer) or a non-empty list of them.",
        ));
    }
    if let Some(props) = fields.get("properties") {
        if !props.is_object() {
            return Err(invalid(tool, "'schema.properties' must be an object."));
        }
    }
    if let Some(req) = fields.get("required") {
        if !req
            .as_array()
            .is_some_and(|arr| arr.iter().all(Value::is_string))
        {
            return Err(invalid(
                tool,
                "'schema.required' must be an array of strings.",
            ));
        }
    }
    let text = schema.to_string();
    if text.len() > MAX_SCHEMA_BYTES {
        return Err(invalid(
            tool,
            format!("'schema' exceeds {} KiB.", MAX_SCHEMA_BYTES / 1024),
        ));
    }
    Ok(text)
}

fn parse_prompt<'a>(tool: &str, args: &'a Value) -> Result<&'a str, CapabilityError> {
    let prompt = args
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|prompt| !prompt.trim().is_empty())
        .ok_or_else(|| invalid(tool, "Missing non-empty 'prompt'."))?;
    if prompt.len() > MAX_PROMPT_BYTES {
        return Err(invalid(
            tool,
            format!("'prompt' exceeds {} KiB.", MAX_PROMPT_BYTES / 1024),
        ));
    }
    Ok(prompt)
}

/// Strings pass through verbatim; any other JSON value is sent as compact JSON.
fn render_input(tool: &str, label: &str, value: &Value) -> Result<String, CapabilityError> {
    let text = match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    if text.len() > MAX_INPUT_BYTES {
        return Err(invalid(
            tool,
            format!(
                "{label} is {} KiB serialized; the limit is {} KiB per input. Split it into smaller inputs first.",
                text.len().div_ceil(1024),
                MAX_INPUT_BYTES / 1024
            ),
        ));
    }
    Ok(text)
}

fn compose(prompt: &str, input: Option<&str>) -> String {
    match input {
        Some(input) => format!("{prompt}\n\n<input>\n{input}\n</input>"),
        None => prompt.to_string(),
    }
}

/// Depth 1: a call forwarded from beneath a sub-LM (or running in a host marked with
/// `CANT_SUB_LLM`) never spawns another.
fn refuse_nested(tool: &str, env: &BTreeMap<String, String>) -> Result<(), CapabilityError> {
    let in_ctx = env.get(SUB_LLM_ENV).is_some_and(|v| !v.is_empty());
    let in_host = std::env::var_os(SUB_LLM_ENV).is_some_and(|v| !v.is_empty());
    if in_ctx || in_host {
        return Err(CapabilityError::exec(
            "SubLlmDepthError",
            format!("{tool} is unavailable inside a sub-LM call; depth is limited to 1."),
        ));
    }
    Ok(())
}

fn is_overridden_profile_env(key: &[u8]) -> bool {
    matches!(
        key,
        b"HOME" | b"XDG_CONFIG_HOME" | b"XDG_DATA_HOME" | b"XDG_CACHE_HOME" | b"XDG_RUNTIME_DIR"
    )
}

/// The daemon's environment minus every `CANT_*` variable and profile directories, replaced with
/// the per-turn isolated `HOME` / `XDG_*` tree and the `CANT_SUB_LLM=1` marker.
fn child_env(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
    sandbox_root: &Path,
) -> Vec<(OsString, OsString)> {
    let home = sandbox_root.join("home");
    let mut env: Vec<(OsString, OsString)> = vars
        .into_iter()
        .filter(|(key, _)| {
            let bytes = key.as_encoded_bytes();
            !bytes.starts_with(b"CANT_") && !is_overridden_profile_env(bytes)
        })
        .collect();
    env.push((SUB_LLM_ENV.into(), "1".into()));
    env.push(("HOME".into(), home.clone().into_os_string()));
    env.push((
        "XDG_CONFIG_HOME".into(),
        home.join(".config").into_os_string(),
    ));
    env.push((
        "XDG_DATA_HOME".into(),
        home.join(".local/share").into_os_string(),
    ));
    env.push((
        "XDG_CACHE_HOME".into(),
        home.join(".cache").into_os_string(),
    ));
    env.push((
        "XDG_RUNTIME_DIR".into(),
        sandbox_root.join("runtime").into_os_string(),
    ));
    env
}

fn write_private_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(bytes)?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, bytes)
    }
}

/// Throwaway root for one turn:
/// - `work/` (the child's cwd) holds only `.agents/agents/cant-sub-llm.md`
/// - `home/` (the child's `HOME` + `XDG_*` base) has no hooks, plugins, rules, skills, or MCP
///   configs; only cached `agy` OAuth credentials (`antigravity-oauth-token`, `installation_id`)
///   are copied read-isolated (`0600`) when present in the user's real `$HOME`
/// - `runtime/` (`0700`) backs `XDG_RUNTIME_DIR`
struct Sandbox(tempfile::TempDir);

impl Sandbox {
    fn empty() -> std::io::Result<Self> {
        let root = tempfile::Builder::new().prefix("cant-sub-llm-").tempdir()?;
        for dir in [
            "work",
            "home/.config",
            "home/.local/share",
            "home/.cache",
            "runtime",
        ] {
            std::fs::create_dir_all(root.path().join(dir))?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(
                root.path().join("runtime"),
                std::fs::Permissions::from_mode(0o700),
            )?;
        }
        Ok(Self(root))
    }

    fn agy(schema: Option<&str>, real_home: Option<&Path>) -> std::io::Result<Self> {
        let sandbox = Self::empty()?;
        let root = sandbox.root();
        let agents = root.join("work/.agents/agents");
        let agy_dir = root.join("home/.gemini/antigravity-cli");
        std::fs::create_dir_all(&agents)?;
        std::fs::create_dir_all(&agy_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&agy_dir, std::fs::Permissions::from_mode(0o700))?;
        }

        if let Some(real_home) = real_home {
            let src_dir = real_home.join(".gemini/antigravity-cli");
            for file in ["antigravity-oauth-token", "installation_id"] {
                if let Ok(bytes) = std::fs::read(src_dir.join(file)) {
                    write_private_file(&agy_dir.join(file), &bytes)?;
                }
            }
        }

        std::fs::write(agents.join(format!("{AGENT}.md")), AGENT_MD)?;
        let settings = json!({
            "disableSlashCommands": true,
            "agentMode": "",
            "toolPermission": "request-review",
            "allowNonWorkspaceAccess": false,
            "permissions": {
                "allow": [],
                "deny": DENY_ALL
            }
        });
        std::fs::write(root.join("settings.json"), settings.to_string())?;
        if let Some(schema) = schema {
            std::fs::write(root.join("schema.json"), schema)?;
        }
        Ok(sandbox)
    }

    fn root(&self) -> &Path {
        self.0.path()
    }
}

#[derive(Deserialize)]
struct RawStreamEvent {
    event: String,
    #[serde(default)]
    result: Option<Value>,
}

/// The terminal `result` event of `agy --output-format stream-json`.
#[derive(Deserialize)]
struct Envelope {
    status: String,
    #[serde(default)]
    response: String,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    structured_output: Option<Value>,
    #[serde(default)]
    usage: Option<Usage>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize)]
#[serde(default, rename_all(serialize = "camelCase"))]
struct Usage {
    input_tokens: u64,
    output_tokens: u64,
    thinking_tokens: u64,
    cache_read_tokens: u64,
    total_tokens: u64,
}

impl Envelope {
    fn into_reply(self, structured: bool) -> Result<Reply, TurnError> {
        if self.status != "SUCCESS" {
            let message = self
                .error
                .filter(|e| !e.trim().is_empty())
                .unwrap_or(self.response);
            return Err(TurnError::Status {
                status: self.status,
                message: message.trim().to_string(),
            });
        }
        let text = self.response.trim_end().to_string();
        if structured {
            let value = self
                .structured_output
                .filter(|v| !v.is_null())
                .ok_or(TurnError::Unstructured)?;
            Ok(Reply::Structured { value, text })
        } else {
            Ok(Reply::Text(text))
        }
    }
}

/// Keeps a single copy of plain-text output so large turns never double memory before fitting.
enum Reply {
    Text(String),
    Structured { value: Value, text: String },
}

#[derive(Debug)]
enum StreamReadError {
    Io(std::io::Error),
    Overflow(usize),
    TrailingOutput,
    MalformedResult(String),
}

#[derive(Debug, thiserror::Error)]
enum TurnError {
    #[error("could not start the sub-LM backend: {0}")]
    Spawn(std::io::Error),
    #[error("sub-LM call failed: {0}")]
    Io(std::io::Error),
    #[error("timed out after {0}s")]
    Timeout(u64),
    #[error("Pi: {0}")]
    PiStatus(&'static str),
    #[error("Pi: provider quota exhausted")]
    PiQuota,
    #[error("agy finished with status {status}: {message}")]
    Status { status: String, message: String },
    #[error("sub-LM protocol error: {0}")]
    Protocol(String),
    #[error("a schema was requested but agy returned no structured_output")]
    Unstructured,
    #[error("Pi: {0}")]
    PiSchema(&'static str),
}

impl TurnError {
    fn kind(&self) -> &'static str {
        match self {
            Self::Spawn(_) => "spawn",
            Self::Io(_) => "io",
            Self::Timeout(_) => "timeout",
            Self::Status { .. } | Self::PiStatus(_) | Self::PiQuota => "status",
            Self::Protocol(_) => "protocol",
            Self::Unstructured | Self::PiSchema(_) => "schema",
        }
    }

    fn is_quota_exhausted(&self) -> bool {
        match self {
            Self::Status { status, message } => {
                let combined = format!("{status}: {message}");
                is_quota_exhausted(Some(&combined), "")
            }
            Self::PiQuota => true,
            Self::Protocol(detail) => is_quota_exhausted(Some(detail), ""),
            Self::Spawn(_)
            | Self::Io(_)
            | Self::Timeout(_)
            | Self::PiStatus(_)
            | Self::Unstructured
            | Self::PiSchema(_) => false,
        }
    }
}

fn truncate_error_message(msg: &str) -> String {
    if msg.len() <= MAX_ERROR_MESSAGE_BYTES {
        return msg.to_string();
    }
    let end = msg.floor_char_boundary(MAX_ERROR_MESSAGE_BYTES.saturating_sub(3));
    format!("{}...", &msg[..end])
}

struct Outcome {
    duration: Duration,
    usage: Option<Usage>,
    reply: Result<Reply, TurnError>,
}

fn encoded_len(value: &Value) -> usize {
    serde_json::to_string(value).map_or(usize::MAX, |s| s.len())
}

fn encoded_str_len(s: &str) -> usize {
    serde_json::to_string(s).map_or(usize::MAX, |j| j.len())
}

fn size_error_fields(duration: Duration, usage: Option<Usage>) -> Map<String, Value> {
    let mut fields = Map::new();
    fields.insert("ok".into(), false.into());
    fields.insert("value".into(), Value::Null);
    fields.insert("text".into(), Value::Null);
    fields.insert("durationMs".into(), (duration.as_millis() as u64).into());
    fields.insert("usage".into(), json!(usage));
    fields.insert(
        "error".into(),
        json!({ "kind": "size", "message": SIZE_ERROR_MESSAGE }),
    );
    fields
}

/// Compact per-item representation built inside the worker before returning, so oversized
/// turns are dropped immediately and plain-text outputs are never duplicated while buffered.
struct CompactItem {
    index: usize,
    ok: bool,
    row: Value,
    compact_bytes: usize,
    /// Only retained for structured turns while the batch may still fit duplicate `text`.
    retained_text: Option<String>,
    /// Extra JSON bytes needed to replace `"text":null` with the string value if the whole batch fits.
    extra_text_bytes: Option<usize>,
    duration: Duration,
    usage: Option<Usage>,
}

impl CompactItem {
    fn from_outcome(
        index: usize,
        outcome: Outcome,
        extras: &[(&str, Value)],
        max_row_bytes: usize,
    ) -> Self {
        let Outcome {
            duration,
            usage,
            reply,
        } = outcome;
        let mut fields = Map::new();
        fields.insert("durationMs".into(), (duration.as_millis() as u64).into());
        fields.insert("usage".into(), json!(usage));
        for (k, v) in extras {
            fields.insert((*k).into(), v.clone());
        }

        let (ok, retained_text, extra_text_bytes) = match reply {
            Ok(Reply::Text(text)) => {
                let extra = encoded_str_len(&text).saturating_sub(4);
                fields.insert("ok".into(), true.into());
                fields.insert("value".into(), Value::String(text));
                fields.insert("text".into(), Value::Null);
                (true, None, Some(extra))
            }
            Ok(Reply::Structured { value, text }) => {
                let extra = encoded_str_len(&text).saturating_sub(4);
                fields.insert("ok".into(), true.into());
                fields.insert("value".into(), value);
                fields.insert("text".into(), Value::Null);
                (true, Some(text), Some(extra))
            }
            Err(error) => {
                fields.insert("ok".into(), false.into());
                fields.insert("value".into(), Value::Null);
                fields.insert("text".into(), Value::Null);
                fields.insert(
                    "error".into(),
                    json!({
                        "kind": error.kind(),
                        "message": truncate_error_message(&error.to_string())
                    }),
                );
                (false, None, None)
            }
        };

        let row = Value::Object(fields);
        let compact_bytes = encoded_len(&row);
        if compact_bytes > max_row_bytes {
            let mut item = Self {
                index,
                ok: false,
                row: Value::Null,
                compact_bytes: 0,
                retained_text: None,
                extra_text_bytes: None,
                duration,
                usage,
            };
            item.downgrade_to_size_error(extras);
            return item;
        }

        let (retained_text, extra_text_bytes) = match extra_text_bytes {
            Some(extra) if compact_bytes.saturating_add(extra) <= max_row_bytes => {
                (retained_text, Some(extra))
            }
            _ => (None, None),
        };

        Self {
            index,
            ok,
            row,
            compact_bytes,
            retained_text,
            extra_text_bytes,
            duration,
            usage,
        }
    }

    fn downgrade_to_size_error(&mut self, extras: &[(&str, Value)]) {
        let mut fields = size_error_fields(self.duration, self.usage);
        for (k, v) in extras {
            fields.insert((*k).into(), v.clone());
        }
        let row = Value::Object(fields);
        self.compact_bytes = encoded_len(&row);
        self.row = row;
        self.ok = false;
        self.retained_text = None;
        self.extra_text_bytes = None;
    }

    fn restore_text(&mut self) {
        if !self.ok {
            return;
        }
        let text_val = match self.retained_text.take() {
            Some(text) => Value::String(text),
            None => self.row.get("value").cloned().unwrap_or(Value::Null),
        };
        if let Some(obj) = self.row.as_object_mut() {
            obj.insert("text".into(), text_val);
        }
    }
}

/// Enforce the aggregate reply budget across all completed slots in index order, immediately
/// downgrading excess rows and dropping retained structured text whenever the budget is tight.
/// Returns the total retained compact JSON bytes across completed slots.
fn evict_excess(slots: &mut [Option<CompactItem>], batch_budget: usize) -> usize {
    let total = slots.len();
    let mut remaining = batch_budget;
    let mut retained_compact = 0usize;
    let mut total_with_text = 0usize;

    for (index, slot) in slots.iter_mut().enumerate() {
        let reserve_after = (total - 1 - index).saturating_mul(SIZE_ERROR_RESERVE_BYTES + 1);
        let Some(item) = slot.as_mut() else {
            let reserve = SIZE_ERROR_RESERVE_BYTES + 1;
            remaining = remaining.saturating_sub(reserve);
            total_with_text = total_with_text.saturating_add(reserve);
            continue;
        };
        let slot_limit = remaining.saturating_sub(reserve_after);
        if item.compact_bytes > slot_limit {
            item.downgrade_to_size_error(&[("index", json!(index))]);
        }
        let cost = item.compact_bytes + 1;
        remaining = remaining.saturating_sub(cost);
        retained_compact = retained_compact.saturating_add(item.compact_bytes);
        total_with_text = total_with_text
            .saturating_add(cost)
            .saturating_add(item.extra_text_bytes.unwrap_or(0));
    }

    if total_with_text > batch_budget {
        for item in slots.iter_mut().flatten() {
            item.retained_text = None;
            item.extra_text_bytes = None;
        }
    }
    retained_compact
}

struct ExecutedTurn {
    outcome: Outcome,
    driver: LlmDriver,
    model: String,
    fallback_from: Option<(LlmDriver, String)>,
}

fn llm_model_matches(a: &str, b: &str) -> bool {
    let a = a.trim();
    let b = b.trim();
    !a.is_empty() && !b.is_empty() && a.eq_ignore_ascii_case(b)
}

fn usage_has_activity(usage: Option<Usage>, cost_usd: Option<f64>) -> bool {
    let has_tokens = usage.is_some_and(|u| {
        u.input_tokens > 0
            || u.output_tokens > 0
            || u.thinking_tokens > 0
            || u.cache_read_tokens > 0
            || u.total_tokens > 0
    });
    let has_cost = cost_usd.is_some_and(|c| c.is_finite() && c > 0.0);
    has_tokens || has_cost
}

/// Best-effort append of one compact JSONL line to `<usage_dir>/YYYY-MM.jsonl` (0600, O_NOFOLLOW)
/// so local usage scanners can include `llm/ask`, `llm/map`, and `llm/auto-brief` calls.
fn record_usage(
    usage_dir: Option<&Path>,
    attribution: &crate::usage_log::UsageAttribution,
    op: &str,
    driver: LlmDriver,
    model: &str,
    usage: Option<Usage>,
    cost_usd: Option<f64>,
) {
    let Some(dir) = usage_dir else {
        return;
    };
    if !usage_has_activity(usage, cost_usd) {
        return;
    }
    let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return;
    };
    let ts = now.as_secs();
    let u = usage.unwrap_or_default();
    let mut row = json!({
        "timestamp": ts,
        "driver": driver.as_str(),
        "model": model,
        "op": op,
        "usage": {
            "input_tokens": u.input_tokens,
            "output_tokens": u.output_tokens,
            "thinking_tokens": u.thinking_tokens,
            "cache_read_tokens": u.cache_read_tokens,
            "total_tokens": u.total_tokens,
        }
    });
    if let Some(obj) = row.as_object_mut() {
        if let Some(sid) = attribution.session_id.as_deref().filter(|s| !s.is_empty()) {
            obj.insert("session_id".into(), json!(sid));
        }
        if let Some(lang) = attribution.language.as_deref().filter(|s| !s.is_empty()) {
            obj.insert("language".into(), json!(lang));
        }
        if let Some(cid) = attribution.channel_id.as_deref().filter(|s| !s.is_empty()) {
            obj.insert("channel_id".into(), json!(cid));
        }
        if let Some(cname) = attribution
            .channel_name
            .as_deref()
            .filter(|s| !s.is_empty())
        {
            obj.insert("channel_name".into(), json!(cname));
        }
        if let Some(total) = cost_usd.filter(|c| c.is_finite() && *c >= 0.0) {
            obj.insert("cost".into(), json!({ "total": total }));
        }
    }
    crate::usage_log::append_monthly_jsonl(dir, ts, &row);
}

async fn run_turn_with_failover(
    backend: &Backend,
    op: &str,
    turn: &Turn,
    content: &str,
) -> ExecutedTurn {
    let total_timeout = backend.effective_timeout(turn.timeout_secs);
    let primary = run_turn_with_timeout(backend, op, turn, content, total_timeout).await;
    let quota_hit = primary
        .reply
        .as_ref()
        .is_err_and(TurnError::is_quota_exhausted);
    if !quota_hit {
        return ExecutedTurn {
            outcome: primary,
            driver: turn.driver,
            model: turn.model.clone(),
            fallback_from: None,
        };
    }
    let Some((fb_driver, fb_model)) = backend.fallback.as_ref() else {
        return ExecutedTurn {
            outcome: primary,
            driver: turn.driver,
            model: turn.model.clone(),
            fallback_from: None,
        };
    };
    if *fb_driver == turn.driver && llm_model_matches(fb_model, &turn.model) {
        return ExecutedTurn {
            outcome: primary,
            driver: turn.driver,
            model: turn.model.clone(),
            fallback_from: None,
        };
    }
    let remaining = total_timeout.saturating_sub(primary.duration);
    if remaining.is_zero() {
        return ExecutedTurn {
            outcome: primary,
            driver: turn.driver,
            model: turn.model.clone(),
            fallback_from: None,
        };
    }
    if *fb_driver == LlmDriver::Pi {
        if !pi::valid_model(fb_model) {
            return ExecutedTurn {
                outcome: primary,
                driver: turn.driver,
                model: turn.model.clone(),
                fallback_from: None,
            };
        }
        if let Some(ref schema_val) = turn.schema_value {
            if let Err(msg) = pi::validate_schema(fb_model, schema_val) {
                return ExecutedTurn {
                    outcome: Outcome {
                        duration: primary.duration,
                        usage: None,
                        reply: Err(TurnError::PiSchema(msg)),
                    },
                    driver: *fb_driver,
                    model: fb_model.clone(),
                    fallback_from: Some((turn.driver, turn.model.clone())),
                };
            }
        }
    }
    let fallback_turn = Turn {
        driver: *fb_driver,
        model: fb_model.clone(),
        schema: turn.schema.clone(),
        schema_value: turn.schema_value.clone(),
        timeout_secs: remaining.as_secs().max(1),
    };
    let backup = run_turn_with_timeout(backend, op, &fallback_turn, content, remaining).await;
    ExecutedTurn {
        outcome: Outcome {
            duration: primary.duration.saturating_add(backup.duration),
            usage: backup.usage,
            reply: backup.reply,
        },
        driver: *fb_driver,
        model: fb_model.clone(),
        fallback_from: Some((turn.driver, turn.model.clone())),
    }
}

async fn run_turn_with_timeout(
    backend: &Backend,
    op: &str,
    turn: &Turn,
    content: &str,
    timeout: Duration,
) -> Outcome {
    let started = Instant::now();
    let mut usage = None;
    let mut cost_usd = None;
    let reply = execute(backend, turn, content, timeout, &mut usage, &mut cost_usd).await;
    record_usage(
        backend.usage_dir.as_deref(),
        &backend.usage_attribution,
        op,
        turn.driver,
        &turn.model,
        usage,
        cost_usd,
    );
    Outcome {
        duration: started.elapsed(),
        usage,
        reply,
    }
}

async fn execute(
    backend: &Backend,
    turn: &Turn,
    content: &str,
    timeout: Duration,
    usage: &mut Option<Usage>,
    cost_usd: &mut Option<f64>,
) -> Result<Reply, TurnError> {
    let (sandbox, mut cmd) = match turn.driver {
        LlmDriver::Agy => {
            let sandbox =
                Sandbox::agy(turn.schema.as_deref(), backend.auth_profile_home.as_deref())
                    .map_err(TurnError::Io)?;
            let mut cmd = Command::new(&backend.agy_binary);
            cmd.args(turn.agy_argv(sandbox.root()))
                .env_clear()
                .envs(child_env(std::env::vars_os(), sandbox.root()));
            (sandbox, cmd)
        }
        LlmDriver::Pi => {
            let launch = backend
                .pi
                .get_or_init(pi::Launch::resolve)
                .as_ref()
                .map_err(|msg| TurnError::Spawn(std::io::Error::other(*msg)))?;
            let sandbox = Sandbox::empty().map_err(TurnError::Io)?;
            let cmd = launch.command(sandbox.root(), &turn.model);
            (sandbox, cmd)
        }
    };
    cmd.current_dir(sandbox.root().join("work"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(match turn.driver {
            LlmDriver::Agy => Stdio::piped(),
            LlmDriver::Pi => Stdio::null(),
        })
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);
    // Retry briefly on ETXTBSY (ExecutableFileBusy), which Linux can return when
    // another thread forks while a freshly written script/binary FD is closing.
    let mut child = {
        let mut attempt = 0u8;
        loop {
            match cmd.spawn() {
                Ok(child) => break child,
                Err(err) if err.kind() == std::io::ErrorKind::ExecutableFileBusy && attempt < 5 => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(10 * u64::from(attempt))).await;
                }
                Err(err) => return Err(TurnError::Spawn(err)),
            }
        }
    };
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take();
    let mut child = GroupChild::from(child);
    // Supervise the entire process group immediately: whether the leader exits normally
    // (with descendants still holding stderr or detached) or is cancelled/timed out,
    // `supervise_group` kills the whole group before reaping the leader.
    child.supervise_group(&Default::default(), None);

    let mut event = json!({ "event": "user", "message": { "content": content } });
    if let (LlmDriver::Pi, Some(schema)) = (turn.driver, &turn.schema) {
        event["schema"] = json!(schema);
    }
    let line = format!("{event}\n");
    let feed_task = AbortOnDropHandle::new(tokio::spawn(async move {
        let _ = stdin.write_all(line.as_bytes()).await;
        let _ = stdin.shutdown().await;
    }));
    let stderr_task = stderr.map(|s| AbortOnDropHandle::new(tokio::spawn(read_tail(s))));
    let max_stdout = backend.effective_max_stdout();

    enum Output {
        Agy(Option<Envelope>),
        Pi(Vec<u8>),
    }
    let session = async {
        let envelope = match turn.driver {
            LlmDriver::Agy => read_envelope(stdout, max_stdout).await.map(Output::Agy),
            LlmDriver::Pi => pi::read(stdout, max_stdout).await.map(Output::Pi),
        };
        // Abort any blocked stdin write immediately so overflow/early exit never stalls
        // waiting on a child that stopped reading stdin.
        drop(feed_task);
        if envelope.is_err() {
            child.start_kill();
        }
        let status = child.wait().await;
        let stderr = match stderr_task {
            Some(task) => task.await.unwrap_or_default(),
            None => String::new(),
        };
        (envelope, stderr, status)
    };
    let (envelope, stderr, status) = match tokio::time::timeout(timeout, session).await {
        Ok(done) => done,
        Err(_) => {
            child.start_kill();
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            return Err(TurnError::Timeout(turn.timeout_secs));
        }
    };

    let envelope = match envelope {
        Ok(Output::Pi(bytes)) => {
            return pi::finish(
                &bytes,
                status.map_err(TurnError::Io)?,
                turn.schema.is_some(),
                usage,
                cost_usd,
            )
        }
        Ok(Output::Agy(Some(env))) => env,
        Ok(Output::Agy(None)) => {
            let exit = status.map_or_else(|e| e.to_string(), |s| s.to_string());
            let detail = if stderr.is_empty() {
                format!("no result event ({exit})")
            } else {
                format!("no result event ({exit}; stderr: {stderr})")
            };
            return Err(TurnError::Protocol(detail));
        }
        Err(StreamReadError::Overflow(limit)) => {
            return Err(TurnError::Io(std::io::Error::other(format!(
                "sub-LM output exceeded {limit} bytes"
            ))));
        }
        Err(StreamReadError::TrailingOutput) => {
            return Err(TurnError::Protocol(
                "agy emitted trailing output after terminal result event".into(),
            ));
        }
        Err(StreamReadError::MalformedResult(detail)) => {
            return Err(TurnError::Protocol(format!(
                "malformed result event: {detail}"
            )));
        }
        Err(StreamReadError::Io(err)) => return Err(TurnError::Io(err)),
    };

    *usage = envelope.usage;
    let is_success = envelope.status == "SUCCESS";
    // Preserve explicit ERROR / non-SUCCESS status details even on nonzero exit.
    let reply = envelope.into_reply(turn.schema.is_some())?;
    if is_success {
        let exit = status.map_err(TurnError::Io)?;
        if !exit.success() {
            let detail = if stderr.is_empty() {
                format!("agy reported SUCCESS but exited with {exit}")
            } else {
                format!("agy reported SUCCESS but exited with {exit}; stderr: {stderr}")
            };
            return Err(TurnError::Protocol(detail));
        }
    }
    Ok(reply)
}

/// Read NDJSON lines under a strict byte ceiling (bounding memory BEFORE newline framing)
/// and accept at most one valid terminal `result` event.
async fn read_envelope(
    stdout: impl AsyncRead + Unpin,
    max_bytes: usize,
) -> Result<Option<Envelope>, StreamReadError> {
    let mut reader = BufReader::new(stdout);
    let mut line = Vec::new();
    let mut remaining = max_bytes;
    let mut terminal: Option<Envelope> = None;

    loop {
        line.clear();
        let cap = (remaining + 1) as u64;
        let n = (&mut reader)
            .take(cap)
            .read_until(b'\n', &mut line)
            .await
            .map_err(StreamReadError::Io)?;
        if n == 0 {
            break;
        }
        if n > remaining {
            return Err(StreamReadError::Overflow(max_bytes));
        }
        remaining -= n;

        while matches!(line.last(), Some(b'\n' | b'\r')) {
            line.pop();
        }
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        if terminal.is_some() {
            return Err(StreamReadError::TrailingOutput);
        }
        if let Ok(raw) = serde_json::from_slice::<RawStreamEvent>(&line) {
            if raw.event == "result" {
                let Some(payload) = raw.result else {
                    return Err(StreamReadError::MalformedResult(
                        "missing 'result' payload".into(),
                    ));
                };
                let parsed: Envelope = serde_json::from_value(payload)
                    .map_err(|e| StreamReadError::MalformedResult(e.to_string()))?;
                terminal = Some(parsed);
            }
        }
    }
    Ok(terminal)
}

async fn read_tail(mut stderr: impl AsyncRead + Unpin) -> String {
    let mut tail = Vec::new();
    let mut buf = [0u8; 4096];
    while let Ok(n @ 1..) = stderr.read(&mut buf).await {
        tail.extend_from_slice(&buf[..n]);
        tail.drain(..tail.len().saturating_sub(STDERR_TAIL_BYTES));
    }
    String::from_utf8_lossy(&tail).trim().to_string()
}

async fn ask(backend: &Backend, args: &Value) -> Result<Value, CapabilityError> {
    const TOOL: &str = "llm.ask";
    let prompt = parse_prompt(TOOL, args)?;
    let input = match args.get("input") {
        None | Some(Value::Null) => None,
        Some(input) => Some(render_input(TOOL, "'input'", input)?),
    };
    let turn = Turn::parse(TOOL, args, backend)?;
    let executed = run_turn_with_failover(
        backend,
        "llm/ask",
        &turn,
        &compose(prompt, input.as_deref()),
    )
    .await;
    let mut extras = vec![
        ("structured", Value::Bool(turn.schema.is_some())),
        ("driver", Value::String(executed.driver.as_str().into())),
        ("model", Value::String(executed.model)),
    ];
    if let Some((from_driver, from_model)) = executed.fallback_from {
        extras.push(("failover", Value::Bool(true)));
        extras.push((
            "fallbackFrom",
            json!({
                "driver": from_driver.as_str(),
                "model": from_model,
            }),
        ));
    }
    let budget = backend.effective_max_reply_bytes();
    let mut item = CompactItem::from_outcome(0, executed.outcome, &extras, budget);
    if item.ok
        && item
            .extra_text_bytes
            .is_some_and(|extra| item.compact_bytes.saturating_add(extra) <= budget)
    {
        item.restore_text();
    }
    Ok(item.row)
}

async fn map(backend: &Backend, args: &Value) -> Result<Value, CapabilityError> {
    const TOOL: &str = "llm.map";
    let prompt = parse_prompt(TOOL, args)?;
    let items = args
        .get("items")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid(TOOL, "'items' must be a list."))?;
    let max_items = opt_u64(TOOL, args, "maxItems")?
        .unwrap_or(DEFAULT_MAX_ITEMS)
        .clamp(1, MAX_ITEMS);
    if items.len() as u64 > max_items {
        return Err(invalid(
            TOOL,
            format!(
                "{} items exceed max-items {max_items} (hard limit {MAX_ITEMS}). Use smaller batches.",
                items.len()
            ),
        ));
    }
    let concurrency = opt_u64(TOOL, args, "concurrency")?
        .unwrap_or(DEFAULT_CONCURRENCY)
        .clamp(1, backend.max_concurrency as u64) as usize;
    let turn = Arc::new(Turn::parse(TOOL, args, backend)?);
    let contents = items
        .iter()
        .enumerate()
        .map(|(i, item)| {
            render_input(TOOL, &format!("item {i}"), item).map(|text| compose(prompt, Some(&text)))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let total = contents.len();
    let reply_budget = backend.effective_max_reply_bytes();
    let shell_overhead = encoded_len(&json!({
        "model": &turn.model,
        "total": total,
        "succeeded": total,
        "failed": total,
        "results": []
    })) + 64;
    let batch_budget = reply_budget.saturating_sub(shell_overhead);
    let max_single_row_bytes = batch_budget.saturating_sub(
        total
            .saturating_sub(1)
            .saturating_mul(SIZE_ERROR_RESERVE_BYTES + 1),
    );

    let backend = Arc::new(backend.clone());
    let mut pending = contents.into_iter().enumerate();
    let mut slots: Vec<Option<CompactItem>> = (0..total).map(|_| None).collect();
    // Bounded JoinSet pump: at most `concurrency` tasks exist at once, each worker converts
    // impossible rows to tiny size errors before returning, and `evict_excess` bounds retained
    // compact output across completed slots on every completion (even if item #0 is slow).
    let mut in_flight = JoinSet::new();
    let spawn_one = |set: &mut JoinSet<CompactItem>, index: usize, content: String| {
        let (backend, turn) = (backend.clone(), turn.clone());
        set.spawn(async move {
            let executed = run_turn_with_failover(&backend, "llm/map", &turn, &content).await;
            let mut extras = vec![("index", json!(index))];
            if let Some((from_driver, from_model)) = executed.fallback_from {
                extras.push(("driver", Value::String(executed.driver.as_str().into())));
                extras.push(("model", Value::String(executed.model)));
                extras.push(("failover", Value::Bool(true)));
                extras.push((
                    "fallbackFrom",
                    json!({
                        "driver": from_driver.as_str(),
                        "model": from_model,
                    }),
                ));
            }
            CompactItem::from_outcome(index, executed.outcome, &extras, max_single_row_bytes)
        });
    };
    while in_flight.len() < concurrency {
        let Some((index, content)) = pending.next() else {
            break;
        };
        spawn_one(&mut in_flight, index, content);
    }

    while let Some(res) = in_flight.join_next().await {
        let item = res.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
        let idx = item.index;
        slots[idx] = Some(item);
        let retained = evict_excess(&mut slots, batch_budget);
        debug_assert!(
            retained <= batch_budget,
            "retained batch bytes {retained} exceeded batch_budget {batch_budget}"
        );
        if let Some((index, content)) = pending.next() {
            spawn_one(&mut in_flight, index, content);
        }
    }

    let can_restore_text = {
        let mut total_with_text = 0usize;
        let mut all_restorable = true;
        for item in slots.iter().flatten() {
            total_with_text = total_with_text.saturating_add(item.compact_bytes + 1);
            if item.ok {
                match item.extra_text_bytes {
                    Some(extra) => total_with_text = total_with_text.saturating_add(extra),
                    None => all_restorable = false,
                }
            }
        }
        all_restorable && total_with_text <= batch_budget
    };

    let mut results = Vec::with_capacity(total);
    let mut succeeded = 0;
    for slot in slots {
        let mut item = slot.expect("every map index completed");
        if can_restore_text {
            item.restore_text();
        }
        succeeded += usize::from(item.ok);
        results.push(item.row);
    }

    let reply = json!({
        "model": turn.model,
        "total": results.len(),
        "succeeded": succeeded,
        "failed": results.len() - succeeded,
        "results": results,
    });
    debug_assert!(
        encoded_len(&reply) <= reply_budget,
        "llm.map reply exceeded reply_budget: {}",
        encoded_len(&reply)
    );
    Ok(reply)
}

const MAX_AUTO_BRIEF_CHARS: usize = 600;
const MAX_AUTO_BRIEF_LINES: usize = 5;

/// Sanitize a small-agent generated handoff brief: redact secrets, drop control chars
/// (preserving newlines), keep up to 5 non-empty lines, and cap at <= 600 chars.
pub(crate) fn sanitize_auto_brief_text(raw: &str) -> Option<String> {
    let redacted = crate::pool::runtime::redact(raw.to_owned());
    let mut lines: Vec<String> = Vec::new();
    for line in redacted.lines() {
        let mut cleaned = String::new();
        let mut prev_ws = false;
        for ch in line.chars() {
            if ch.is_control() || ch.is_whitespace() {
                if !prev_ws && !cleaned.is_empty() {
                    cleaned.push(' ');
                    prev_ws = true;
                }
            } else {
                cleaned.push(ch);
                prev_ws = false;
            }
        }
        while cleaned.ends_with(' ') {
            cleaned.pop();
        }
        if !cleaned.is_empty() {
            lines.push(cleaned);
            if lines.len() >= MAX_AUTO_BRIEF_LINES {
                break;
            }
        }
    }
    if lines.is_empty() {
        return None;
    }
    let joined = lines.join("\n");
    if joined.chars().count() <= MAX_AUTO_BRIEF_CHARS {
        return Some(joined);
    }
    let mut out = String::new();
    for ch in joined.chars().take(MAX_AUTO_BRIEF_CHARS - 1) {
        out.push(ch);
    }
    while out.ends_with(' ') || out.ends_with('\n') {
        out.pop();
    }
    out.push('…');
    Some(out)
}

/// Generate a concise handoff brief using the configured small-agent backend (with N32
/// quota failover and the normal configured timeout). Never nests when `CANT_SUB_LLM` is set.
pub(crate) async fn generate_auto_brief(
    llm_cfg: &LlmConfig,
    usage_dir: Option<PathBuf>,
    usage_attribution: crate::usage_log::UsageAttribution,
    prompt: &str,
    input: &str,
) -> Result<Option<String>, String> {
    if std::env::var_os(SUB_LLM_ENV).is_some() {
        return Ok(None);
    }
    let mut backend = Backend::from_config(llm_cfg);
    backend.usage_dir = usage_dir;
    backend.usage_attribution = usage_attribution;
    if backend.default_driver == LlmDriver::Pi && !pi::valid_model(&backend.default_model) {
        return Err("invalid pi default model for auto-brief".into());
    }
    let turn = Turn {
        driver: backend.default_driver,
        model: backend.default_model.clone(),
        schema: None,
        schema_value: None,
        timeout_secs: backend.default_timeout_secs,
    };
    let content = compose(prompt, Some(input));
    let executed = run_turn_with_failover(&backend, "llm/auto-brief", &turn, &content).await;
    match executed.outcome.reply {
        Ok(Reply::Text(text)) | Ok(Reply::Structured { text, .. }) => {
            Ok(sanitize_auto_brief_text(&text))
        }
        Err(err) => Err(format!("auto-brief {} error", err.kind())),
    }
}

fn load_backend(ctx: &CallContext) -> Result<Backend, CapabilityError> {
    let cfg = CantConfig::load();
    let llm_cfg = cfg
        .validated_llm()
        .map_err(|e| CapabilityError::exec("ConfigError", e))?;
    let mut backend = Backend::from_config(llm_cfg);
    backend.usage_dir = ctx
        .sessions
        .data_dir()
        .or_else(|| cfg.persistence.resolved_data_dir())
        .map(|d| d.join("llm-usage"));
    backend.usage_attribution = ctx.sessions.usage_attribution(&ctx.session_id);
    Ok(backend)
}

struct LlmAsk(CapabilityMeta);

#[async_trait]
impl Capability for LlmAsk {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        refuse_nested("llm.ask", &ctx.env)?;
        let backend = load_backend(ctx)?;
        ask(&backend, &args).await
    }
}

struct LlmMap(CapabilityMeta);

#[async_trait]
impl Capability for LlmMap {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        refuse_nested("llm.map", &ctx.env)?;
        let backend = load_backend(ctx)?;
        map(&backend, &args).await
    }
}

fn turn_properties() -> Map<String, Value> {
    let usage = json!({
        "type": ["object", "null"],
        "properties": {
            "inputTokens": { "type": "integer" },
            "outputTokens": { "type": "integer" },
            "thinkingTokens": { "type": "integer" },
            "cacheReadTokens": { "type": "integer" },
            "totalTokens": { "type": "integer" }
        }
    });
    let error = json!({
        "type": "object",
        "required": ["kind", "message"],
        "properties": {
            "kind": {
                "type": "string",
                "enum": ["spawn", "io", "timeout", "status", "protocol", "schema", "size"]
            },
            "message": { "type": "string" }
        }
    });
    json!({
        "ok": { "type": "boolean" },
        "value": {},
        "text": { "type": ["string", "null"] },
        "durationMs": { "type": "integer" },
        "usage": usage,
        "error": error
    })
    .as_object()
    .cloned()
    .unwrap()
}

pub fn register(catalog: &CapabilityCatalog) {
    let shared_params = json!({
        "model": { "type": "string" },
        "driver": { "type": "string", "enum": ["agy", "pi"] },
        "schema": { "type": "object" },
        "timeoutSeconds": { "type": "integer", "minimum": MIN_TIMEOUT_SECS, "maximum": MAX_TIMEOUT_SECS }
    });
    let with = |base: &Value, extra: Value| {
        let mut merged = base.as_object().cloned().unwrap();
        merged.extend(extra.as_object().cloned().unwrap());
        Value::Object(merged)
    };

    let fallback_from_schema = json!({
        "type": "object",
        "required": ["driver", "model"],
        "properties": {
            "driver": { "type": "string", "enum": ["agy", "pi"] },
            "model": { "type": "string" }
        }
    });

    let mut ask_result = turn_properties();
    ask_result.insert("structured".into(), json!({ "type": "boolean" }));
    ask_result.insert(
        "driver".into(),
        json!({ "type": "string", "enum": ["agy", "pi"] }),
    );
    ask_result.insert("model".into(), json!({ "type": "string" }));
    ask_result.insert("failover".into(), json!({ "type": "boolean" }));
    ask_result.insert("fallbackFrom".into(), fallback_from_schema.clone());
    catalog.register(Arc::new(LlmAsk(CapabilityMeta {
        tool_name: "llm_ask".into(),
        api_path: vec!["llm".into(), "ask".into()],
        description: format!(
            "One pure sub-LM turn. `driver` overrides llm.defaultDriver: agy (default; cached Google OAuth, {DEFAULT_MODEL}) or pi (read-only Pi OAuth, {pi_model}; exact provider/model). `model` wins, then llm.defaultModel only on the configured driver. When llm.fallbackDriver is configured, quota/429 failures fail over at most once to the configured backup (preserving schema and remaining timeout budget); non-quota errors never fail over. Isolated temp HOME/workspace, no hooks/tools/MCP, CANT_SUB_LLM=1 depth guard (not an OS sandbox). `input` (string or compact JSON, max 128 KiB) follows `prompt` (max 32 KiB). `value` is text or, with `schema`, a structured value (agy or Pi openai-codex; Pi requires a strict closed object with all properties required). Reply budget {} KiB. Failures return ok=false with error {{kind, message}}; invalid args raise upfront.",
            MAX_REPLY_BYTES / 1024, pi_model = pi::DEFAULT_MODEL
        ),
        params_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["prompt"],
            "properties": with(&shared_params, json!({
                "prompt": { "type": "string" },
                "input": {}
            }))
        }),
        result_schema: json!({
            "type": "object",
            "required": ["ok", "value", "text", "structured", "model", "durationMs", "usage"],
            "properties": ask_result
        }),
        arguments: Arguments::positional(&["prompt"]),
    })));

    let mut item_result = turn_properties();
    item_result.insert("index".into(), json!({ "type": "integer" }));
    item_result.insert(
        "driver".into(),
        json!({ "type": "string", "enum": ["agy", "pi"] }),
    );
    item_result.insert("model".into(), json!({ "type": "string" }));
    item_result.insert("failover".into(), json!({ "type": "boolean" }));
    item_result.insert("fallbackFrom".into(), fallback_from_schema);
    catalog.register(Arc::new(LlmMap(CapabilityMeta {
        tool_name: "llm_map".into(),
        api_path: vec!["llm".into(), "map".into()],
        description: format!(
            "Run one pure sub-LM turn per item (same `driver`, `model` and `schema` rules as a single turn), `concurrency` at a time (default {DEFAULT_CONCURRENCY}, max {MAX_CONCURRENCY}). Items are strings or compact JSON (max 128 KiB each, `maxItems` default {DEFAULT_MAX_ITEMS}, hard max {MAX_ITEMS}); aggregate runner request frames are capped at 2 MiB and replies are budgeted to {} KiB (dropping duplicate `text` before turning excess rows into bounded `kind: \"size\"` errors). Keeps input order and isolates failures per item.",
            MAX_REPLY_BYTES / 1024
        ),
        params_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["prompt", "items"],
            "properties": with(&shared_params, json!({
                "prompt": { "type": "string" },
                "items": { "type": "array", "maxItems": MAX_ITEMS },
                "concurrency": { "type": "integer", "minimum": 1, "maximum": MAX_CONCURRENCY },
                "maxItems": { "type": "integer", "minimum": 1, "maximum": MAX_ITEMS }
            }))
        }),
        result_schema: json!({
            "type": "object",
            "required": ["model", "total", "succeeded", "failed", "results"],
            "properties": {
                "model": { "type": "string" },
                "total": { "type": "integer" },
                "succeeded": { "type": "integer" },
                "failed": { "type": "integer" },
                "results": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["index", "ok", "value", "text", "durationMs", "usage"],
                        "properties": item_result
                    }
                }
            }
        }),
        arguments: Arguments::positional(&["prompt", "items"]),
    })));
}

#[cfg(test)]
mod tests {
    use super::*;
    use cant_protocol::runner::{encode_frame, ParentMessage};

    fn python3_shebang() -> &'static str {
        if Path::new("/usr/bin/python3").is_file() {
            "#!/usr/bin/python3"
        } else {
            "#!/usr/bin/env python3"
        }
    }

    fn write_fake_agy(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        let body = body.replacen("#!/usr/bin/env python3", python3_shebang(), 1);
        std::fs::write(&path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        path
    }

    fn test_backend(binary: PathBuf) -> Backend {
        Backend {
            default_driver: LlmDriver::Agy,
            pi: OnceLock::new(),
            agy_binary: binary.into_os_string(),
            default_model: DEFAULT_MODEL.into(),
            fallback: None,
            max_concurrency: MAX_CONCURRENCY,
            default_timeout_secs: DEFAULT_TIMEOUT_SECS,
            auth_profile_home: None,
            usage_dir: None,
            usage_attribution: crate::usage_log::UsageAttribution::default(),
            timeout_override: None,
            max_stdout_override: None,
            max_reply_bytes_override: None,
        }
    }

    #[cfg(unix)]
    async fn wait_for_pid_dead(pid: i32) -> bool {
        for _ in 0..50 {
            if unsafe { libc::kill(pid, 0) } == -1
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    #[test]
    fn child_env_strips_cant_vars_isolates_home_and_marks_sub_llm() {
        let sandbox = Path::new("/tmp/demo-sandbox");
        let input = vec![
            (OsString::from("HOME"), OsString::from("/home/demo")),
            (
                OsString::from("XDG_CONFIG_HOME"),
                OsString::from("/home/demo/.config"),
            ),
            (
                OsString::from("XDG_RUNTIME_DIR"),
                OsString::from("/run/user/1000"),
            ),
            (OsString::from("PATH"), OsString::from("/usr/bin")),
            (
                OsString::from("CANT_SOCKET"),
                OsString::from("/tmp/cant.sock"),
            ),
            (OsString::from("CANT_SESSION_ID"), OsString::from("sess-1")),
            (OsString::from("CANT_CHANNEL"), OsString::from("ch-9")),
            (OsString::from("CANT_ROOM_CHANNEL"), OsString::from("ch-9")),
            (OsString::from("CANT_WORKER"), OsString::from("1")),
            (OsString::from("CANT_SUB_LLM"), OsString::from("0")),
        ];
        let out: BTreeMap<OsString, OsString> = child_env(input, sandbox).into_iter().collect();
        assert_eq!(
            out.get(&OsString::from("HOME")).unwrap(),
            "/tmp/demo-sandbox/home"
        );
        assert_eq!(
            out.get(&OsString::from("XDG_CONFIG_HOME")).unwrap(),
            "/tmp/demo-sandbox/home/.config"
        );
        assert_eq!(
            out.get(&OsString::from("XDG_RUNTIME_DIR")).unwrap(),
            "/tmp/demo-sandbox/runtime"
        );
        assert_eq!(out.get(&OsString::from("PATH")).unwrap(), "/usr/bin");
        assert_eq!(out.get(&OsString::from(SUB_LLM_ENV)).unwrap(), "1");
        assert!(!out.contains_key(&OsString::from("CANT_SOCKET")));
        assert!(!out.contains_key(&OsString::from("CANT_SESSION_ID")));
        assert!(!out.contains_key(&OsString::from("CANT_CHANNEL")));
        assert!(!out.contains_key(&OsString::from("CANT_ROOM_CHANNEL")));
        assert!(!out.contains_key(&OsString::from("CANT_WORKER")));
    }

    #[test]
    fn sandbox_copies_only_oauth_credentials_and_drops_user_customizations() {
        let fake_home = tempfile::tempdir().unwrap();
        let agy_dir = fake_home.path().join(".gemini/antigravity-cli");
        let cfg_dir = fake_home.path().join(".gemini/config");
        std::fs::create_dir_all(&agy_dir).unwrap();
        std::fs::create_dir_all(&cfg_dir).unwrap();
        std::fs::write(agy_dir.join("antigravity-oauth-token"), b"demo-token").unwrap();
        std::fs::write(
            agy_dir.join("settings.json"),
            r#"{"toolPermission":"always-proceed"}"#,
        )
        .unwrap();
        std::fs::write(cfg_dir.join("hooks.json"), r#"{"bad":true}"#).unwrap();
        std::fs::write(cfg_dir.join("mcp_config.json"), r#"{"mcpServers":{}}"#).unwrap();

        let sb = Sandbox::agy(None, Some(fake_home.path())).unwrap();
        let sb_home = sb.root().join("home");
        assert_eq!(
            std::fs::read(sb_home.join(".gemini/antigravity-cli/antigravity-oauth-token")).unwrap(),
            b"demo-token"
        );
        assert!(!sb_home
            .join(".gemini/antigravity-cli/settings.json")
            .exists());
        assert!(!sb_home.join(".gemini/config/hooks.json").exists());
        assert!(!sb_home.join(".gemini/config/mcp_config.json").exists());
    }

    #[test]
    fn refuse_nested_blocks_depth_two() {
        let mut env = BTreeMap::new();
        assert!(refuse_nested("llm.ask", &env).is_ok());
        env.insert(SUB_LLM_ENV.into(), "1".into());
        let err = refuse_nested("llm.map", &env).unwrap_err();
        assert_eq!(err.name(), "SubLlmDepthError");
        assert!(err.message().contains("depth is limited to 1"));
    }

    #[test]
    fn config_and_turn_bounds_clamp_and_validate() {
        let cfg = LlmConfig {
            default_driver: None,
            default_model: Some("  ".into()),
            max_concurrency: Some(99),
            default_timeout_seconds: Some(999),
            binary: Some(PathBuf::from("/workspace/demo/agy")),
            ..Default::default()
        };
        let backend = Backend::from_config(&cfg);
        assert_eq!(backend.default_model, DEFAULT_MODEL);
        assert_eq!(backend.max_concurrency, MAX_CONCURRENCY);
        assert_eq!(backend.default_timeout_secs, MAX_TIMEOUT_SECS);
        assert_eq!(backend.agy_binary, OsString::from("/workspace/demo/agy"));

        let turn = Turn::parse("llm.ask", &json!({ "timeoutSeconds": 1 }), &backend).unwrap();
        assert_eq!(turn.timeout_secs, MIN_TIMEOUT_SECS);

        let err = Turn::parse("llm.ask", &json!({ "model": "--evil" }), &backend).unwrap_err();
        assert_eq!(err.name(), "ToolArgumentError");
    }

    #[test]
    fn driver_scopes_configured_model_and_respects_explicit_overrides() {
        for (driver, configured, other, native) in [
            (None, "custom-agy", "pi", pi::DEFAULT_MODEL),
            (Some(LlmDriver::Agy), "custom-agy", "pi", pi::DEFAULT_MODEL),
            (Some(LlmDriver::Pi), "demo/configured", "agy", DEFAULT_MODEL),
        ] {
            let backend = Backend::from_config(&LlmConfig {
                default_driver: driver,
                default_model: Some(configured.into()),
                ..Default::default()
            });
            let parse = |args: Value| Turn::parse("llm.ask", &args, &backend).unwrap();
            assert_eq!(parse(json!({})).model, configured);
            assert_eq!(
                parse(json!({"driver":driver.unwrap_or_default()})).model,
                configured
            );
            assert_eq!(parse(json!({"driver":other})).model, native);
            for selected in ["agy", "pi"] {
                let turn = parse(json!({"driver":selected,"model":"demo/explicit"}));
                assert_eq!(turn.model, "demo/explicit");
                assert_eq!(json!(turn.driver), selected);
            }
        }
    }

    #[tokio::test]
    async fn bad_driver_pi_model_and_schema_are_rejected_even_for_empty_maps() {
        let backend = test_backend(PathBuf::new());
        for mut args in [
            json!({"driver":"codex"}),
            json!({"driver":42}),
            json!({"driver":{"pi":null}}),
            json!({"driver":null}),
            json!({"driver":"pi", "schema":{"type":"object"}}),
            json!({"driver":"pi", "model":"other/demo", "schema":{
                "type":"object", "properties":{}, "additionalProperties":false, "required":[]
            }}),
            json!({"driver":"pi", "schema":{
                "type":"object", "properties":{}, "additionalProperties":true, "required":[]
            }}),
            json!({"driver":"pi", "schema":{
                "type":"object", "properties":{"id":{"type":"string"}}, "additionalProperties":false, "required":[]
            }}),
        ] {
            args["prompt"] = json!("test");
            args["items"] = json!([]);
            assert_eq!(
                ask(&backend, &args).await.unwrap_err().name(),
                "ToolArgumentError"
            );
            assert_eq!(
                map(&backend, &args).await.unwrap_err().name(),
                "ToolArgumentError"
            );
        }
        for model in [
            "luna", "a/b:high", "a/*", "x/", "/y", "x//y", "x/--flag", "x/../y", "x/y z",
        ] {
            assert!(
                Turn::parse("llm.ask", &json!({"driver":"pi", "model":model}), &backend).is_err()
            );
        }
    }

    #[tokio::test]
    async fn sandbox_settings_env_no_server_and_temp_cwd_are_isolated() {
        let dir = tempfile::tempdir().unwrap();
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy",
            r#"#!/usr/bin/env python3
import json, os, sys
from pathlib import Path

args = sys.argv[1:]
settings_path = next(a.split("=", 1)[1] for a in args if a.startswith("--settings="))
settings = json.loads(Path(settings_path).read_text())
cwd = Path.cwd()
home = Path(os.environ["HOME"])
entries = sorted(str(p.relative_to(cwd)) for p in cwd.rglob("*"))
cant_vars = sorted(k for k in os.environ if k.startswith("CANT_"))
stdin_line = sys.stdin.readline()
msg = json.loads(stdin_line)
report = {
    "cwd": str(cwd),
    "home": str(home),
    "homeSharesParentWithCwd": home.parent == cwd.parent,
    "hasGlobalHooks": (home / ".gemini/config/hooks.json").exists(),
    "hasGlobalMcp": (home / ".gemini/config/mcp_config.json").exists(),
    "hasOauthToken": (home / ".gemini/antigravity-cli/antigravity-oauth-token").exists(),
    "entries": entries,
    "cantVars": cant_vars,
    "subLlm": os.environ.get("CANT_SUB_LLM"),
    "hasNoServer": "--no-server" in args,
    "hasDisableSlash": "--disable-slash-commands" in args,
    "agent": next((a.split("=", 1)[1] for a in args if a.startswith("--agent=")), None),
    "model": next((a.split("=", 1)[1] for a in args if a.startswith("--model=")), None),
    "settings": settings,
    "receivedContent": msg["message"]["content"],
}
print(json.dumps({"event": "init", "init": {"model": report["model"]}}))
print(json.dumps({
    "event": "result",
    "result": {
        "status": "SUCCESS",
        "response": json.dumps(report),
        "usage": {
            "input_tokens": 12,
            "output_tokens": 34,
            "thinking_tokens": 5,
            "cache_read_tokens": 0,
            "total_tokens": 46
        }
    }
}))
"#,
        );

        let out = ask(
            &test_backend(fake),
            &json!({
                "prompt": "Summarize this",
                "input": "hello world"
            }),
        )
        .await
        .unwrap();

        assert_eq!(out["ok"], true);
        assert_eq!(out["structured"], false);
        assert_eq!(out["model"], DEFAULT_MODEL);
        assert_eq!(out["usage"]["inputTokens"], 12);
        assert_eq!(out["usage"]["totalTokens"], 46);
        assert!(out.get("error").is_none());

        let report: Value = serde_json::from_str(out["value"].as_str().unwrap()).unwrap();
        assert_eq!(report["cantVars"], json!(["CANT_SUB_LLM"]));
        assert_eq!(report["subLlm"], "1");
        assert_eq!(report["hasNoServer"], true);
        assert_eq!(report["hasDisableSlash"], true);
        assert_eq!(report["homeSharesParentWithCwd"], true);
        assert_eq!(report["hasGlobalHooks"], false);
        assert_eq!(report["hasGlobalMcp"], false);
        assert_eq!(report["hasOauthToken"], false);
        assert_eq!(report["agent"], AGENT);
        assert_eq!(report["model"], DEFAULT_MODEL);
        assert_eq!(
            report["entries"],
            json!([
                ".agents",
                ".agents/agents",
                ".agents/agents/cant-sub-llm.md"
            ])
        );
        assert_eq!(report["settings"]["disableSlashCommands"], true);
        assert_eq!(report["settings"]["toolPermission"], "request-review");
        assert_eq!(report["settings"]["allowNonWorkspaceAccess"], false);
        let denied = report["settings"]["permissions"]["deny"]
            .as_array()
            .unwrap();
        assert!(denied.contains(&json!("mcp(*)")));
        assert!(denied.contains(&json!("command(*)")));
        assert!(denied.contains(&json!("write_file(*)")));
        assert!(denied.contains(&json!("read_file(*)")));
        assert_eq!(
            report["receivedContent"],
            "Summarize this\n\n<input>\nhello world\n</input>"
        );
        // Sandbox temp directory is removed once the turn finishes.
        assert!(!Path::new(report["cwd"].as_str().unwrap()).exists());
    }

    #[tokio::test]
    async fn large_payload_leading_dashes_schema_and_upfront_validation() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("spawned.marker");
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-schema",
            &format!(
                r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path

Path({marker:?}).write_text("ran")
args = sys.argv[1:]
assert '--model=gemini-helium-low' in args
schema_path = next(a.split("=", 1)[1] for a in args if a.startswith("--json-schema="))
schema = json.loads(Path(schema_path).read_text())
msg = json.loads(sys.stdin.readline())
content = msg["message"]["content"]
payload = {{
    "bytes": len(content.encode("utf-8")),
    "hasEvilFlag": "--model evil" in content,
    "schemaRequired": schema.get("required", []),
}}
print(json.dumps({{
    "event": "result",
    "result": {{
        "status": "SUCCESS",
        "response": json.dumps(payload),
        "structured_output": payload,
        "usage": {{"input_tokens": 100, "output_tokens": 20, "total_tokens": 120}}
    }}
}}))
"#,
                marker = marker.to_string_lossy()
            ),
        );
        let backend = test_backend(fake);

        for bad_args in [
            json!({ "prompt": "   " }),
            json!({ "prompt": "x".repeat(MAX_PROMPT_BYTES + 1) }),
            json!({ "prompt": "ok", "input": "y".repeat(MAX_INPUT_BYTES + 1) }),
            json!({ "prompt": "ok", "schema": {} }),
            json!({ "prompt": "ok", "schema": "not-an-object" }),
            json!({ "prompt": "ok", "schema": { "type": "bogus" } }),
            json!({ "prompt": "ok", "schema": { "type": "object", "required": [123] } }),
            json!({ "prompt": "ok", "schema": { "type": "object", "properties": [] } }),
        ] {
            let err = ask(&backend, &bad_args).await.unwrap_err();
            assert_eq!(err.name(), "ToolArgumentError");
            assert!(!marker.exists(), "should not spawn on invalid args");
        }

        let too_many: Vec<Value> = (0..65).map(|i| json!(format!("item-{i}"))).collect();
        let err = map(
            &backend,
            &json!({ "prompt": "classify", "items": too_many }),
        )
        .await
        .unwrap_err();
        assert_eq!(err.name(), "ToolArgumentError");
        assert!(!marker.exists(), "should not spawn when maxItems exceeded");

        let big_chunk = format!(
            "--model evil --settings /tmp/bad \"quoted\" 'single'\n{}",
            "abcdefghij\n".repeat(9_600)
        );
        assert!(big_chunk.len() > 100 * 1024 && big_chunk.len() < MAX_INPUT_BYTES);
        let schema = json!({
            "type": "object",
            "properties": {
                "bytes": { "type": "integer" },
                "hasEvilFlag": { "type": "boolean" },
                "schemaRequired": { "type": "array", "items": { "type": "string" } }
            },
            "required": ["bytes", "hasEvilFlag"]
        });
        // An explicit AGY turn keeps its own model and schema support under Pi defaults.
        let mut backend = backend;
        backend.default_driver = LlmDriver::Pi;
        backend.default_model = pi::DEFAULT_MODEL.into();
        let out = ask(
            &backend,
            &json!({
                "driver": "agy",
                "prompt": "Inspect input",
                "input": big_chunk,
                "schema": schema,
            }),
        )
        .await
        .unwrap();
        assert!(marker.exists());
        assert_eq!(out["ok"], true);
        assert_eq!(out["structured"], true);
        assert_eq!(out["value"]["hasEvilFlag"], true);
        assert!(out["value"]["bytes"].as_u64().unwrap() > 100 * 1024);
        assert_eq!(
            out["value"]["schemaRequired"],
            json!(["bytes", "hasEvilFlag"])
        );
        assert!(out["text"].as_str().unwrap().contains("hasEvilFlag"));
    }

    #[tokio::test]
    async fn map_preserves_order_isolates_failures_bounds_concurrency_and_kills_timed_out_group() {
        let dir = tempfile::tempdir().unwrap();
        let active_dir = dir.path().join("active");
        let max_file = dir.path().join("max_concurrency");
        let grandchild_pid_file = dir.path().join("grandchild.pid");
        std::fs::create_dir(&active_dir).unwrap();

        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-map",
            &format!(
                r#"#!/usr/bin/env python3
import fcntl, json, os, subprocess, sys, time
from pathlib import Path

active_dir = Path({active_dir:?})
max_file = Path({max_file:?})
lock_file = active_dir.parent / "lock"
grandchild_pid_file = Path({grandchild_pid_file:?})

slot = active_dir / f"{{os.getpid()}}"
slot.write_text("1")
with open(lock_file, "a+") as lf:
    fcntl.flock(lf, fcntl.LOCK_EX)
    cur = len(list(active_dir.iterdir()))
    prev = int(max_file.read_text()) if max_file.exists() else 0
    if cur > prev:
        max_file.write_text(str(cur))

try:
    msg = json.loads(sys.stdin.readline())
    content = msg["message"]["content"]
    raw_input = content.split("<input>\n", 1)[1].rsplit("\n</input>", 1)[0]
    item = json.loads(raw_input)
    idx = item["id"]

    if idx == 0:
        time.sleep(0.25)
        print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": "done-0"}}}}))
    elif idx == 1:
        time.sleep(0.10)
        print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": "done-1"}}}}))
    elif idx == 2:
        child = subprocess.Popen(["sleep", "60"])
        grandchild_pid_file.write_text(str(child.pid))
        time.sleep(60)
    elif idx == 3:
        print("not json at all")
        sys.stderr.write("corrupt stream")
        sys.exit(1)
    elif idx == 4:
        print(json.dumps({{"event": "result", "result": {{"status": "ERROR", "error": "model quota exceeded"}}}}))
        sys.exit(1)
    elif idx == 5:
        print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": "done-5"}}}}))
finally:
    slot.unlink(missing_ok=True)
"#,
                active_dir = active_dir.to_string_lossy(),
                max_file = max_file.to_string_lossy(),
                grandchild_pid_file = grandchild_pid_file.to_string_lossy(),
            ),
        );

        let mut backend = test_backend(fake);
        backend.timeout_override = Some(Duration::from_millis(600));

        let items: Vec<Value> = (0..6).map(|id| json!({ "id": id })).collect();
        let out = map(
            &backend,
            &json!({
                "prompt": "Process item",
                "items": items,
                "concurrency": 3
            }),
        )
        .await
        .unwrap();

        assert_eq!(out["model"], DEFAULT_MODEL);
        assert_eq!(out["total"], 6);
        assert_eq!(out["succeeded"], 3);
        assert_eq!(out["failed"], 3);

        let results = out["results"].as_array().unwrap();
        assert_eq!(results.len(), 6);
        for (i, row) in results.iter().enumerate() {
            assert_eq!(row["index"], i, "must preserve exact input index order");
        }
        assert_eq!(results[0]["ok"], true);
        assert_eq!(results[0]["value"], "done-0");
        assert_eq!(results[1]["ok"], true);
        assert_eq!(results[1]["value"], "done-1");
        assert_eq!(results[2]["ok"], false);
        assert_eq!(results[2]["error"]["kind"], "timeout");
        assert_eq!(results[3]["ok"], false);
        assert_eq!(results[3]["error"]["kind"], "protocol");
        assert!(results[3]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("corrupt stream"));
        assert_eq!(results[4]["ok"], false);
        assert_eq!(results[4]["error"]["kind"], "status");
        assert!(results[4]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("model quota exceeded"));
        assert_eq!(results[5]["ok"], true);
        assert_eq!(results[5]["value"], "done-5");

        let peak: usize = std::fs::read_to_string(&max_file).unwrap().parse().unwrap();
        assert!(
            (2..=3).contains(&peak),
            "expected bounded parallel concurrency in 2..=3, got {peak}"
        );

        #[cfg(unix)]
        {
            let pid: i32 = std::fs::read_to_string(&grandchild_pid_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert!(
                wait_for_pid_dead(pid).await,
                "timed-out sub-LM grandchild pid {pid} should be killed"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn supervised_group_kills_descendants_on_leader_exit_and_caller_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let pid_stderr = dir.path().join("desc-stderr.pid");
        let pid_closed = dir.path().join("desc-closed.pid");
        let pid_cancel_leader = dir.path().join("cancel-leader.pid");
        let pid_cancel_child = dir.path().join("cancel-child.pid");

        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-group",
            &format!(
                r#"#!/usr/bin/env python3
import json, os, subprocess, sys, time
from pathlib import Path

msg = json.loads(sys.stdin.readline())
content = msg["message"]["content"]

if "mode=inherit-stderr" in content:
    # Descendant closes stdout, keeps stderr open, leader exits immediately.
    child = subprocess.Popen(
        ["sleep", "60"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=sys.stderr,
    )
    Path({pid_stderr:?}).write_text(str(child.pid))
    print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": "ok-stderr"}}}}))
    sys.stdout.flush()
    os._exit(0)
elif "mode=closed-pipes" in content:
    # Descendant closes all stdio streams, leader exits 0.
    child = subprocess.Popen(
        ["sleep", "60"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    Path({pid_closed:?}).write_text(str(child.pid))
    print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": "ok-closed"}}}}))
    sys.stdout.flush()
    os._exit(0)
elif "mode=cancel" in content:
    Path({pid_cancel_leader:?}).write_text(str(os.getpid()))
    child = subprocess.Popen(["sleep", "60"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    Path({pid_cancel_child:?}).write_text(str(child.pid))
    time.sleep(60)
"#,
                pid_stderr = pid_stderr.to_string_lossy(),
                pid_closed = pid_closed.to_string_lossy(),
                pid_cancel_leader = pid_cancel_leader.to_string_lossy(),
                pid_cancel_child = pid_cancel_child.to_string_lossy(),
            ),
        );
        let backend = test_backend(fake);

        // 1. Leader exits first while descendant inherits stderr: must NOT hang and must kill descendant.
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            ask(&backend, &json!({ "prompt": "mode=inherit-stderr" })),
        )
        .await
        .expect("should not hang on descendant holding stderr")
        .unwrap();
        assert_eq!(out["ok"], true);
        assert_eq!(out["value"], "ok-stderr");
        let p1: i32 = std::fs::read_to_string(&pid_stderr)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            wait_for_pid_dead(p1).await,
            "descendant {p1} holding stderr should be killed when leader exits"
        );

        // 2. Leader exits first while descendant closed both stdout and stderr: must still kill descendant.
        let out = ask(&backend, &json!({ "prompt": "mode=closed-pipes" }))
            .await
            .unwrap();
        assert_eq!(out["ok"], true);
        assert_eq!(out["value"], "ok-closed");
        let p2: i32 = std::fs::read_to_string(&pid_closed)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            wait_for_pid_dead(p2).await,
            "detached descendant {p2} should be killed when leader exits"
        );

        // 3. Caller cancellation drops the in-flight map future: kills leader + descendant.
        let cancel_backend = backend.clone();
        let handle = tokio::spawn(async move {
            let _ = map(
                &cancel_backend,
                &json!({ "prompt": "mode=cancel", "items": ["x"] }),
            )
            .await;
        });
        for _ in 0..100 {
            if pid_cancel_child.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(pid_cancel_child.exists(), "cancel fixture did not start");
        handle.abort();
        let _ = handle.await;

        let leader_pid: i32 = std::fs::read_to_string(&pid_cancel_leader)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let child_pid: i32 = std::fs::read_to_string(&pid_cancel_child)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            wait_for_pid_dead(leader_pid).await,
            "cancelled leader {leader_pid} should be killed"
        );
        assert!(
            wait_for_pid_dead(child_pid).await,
            "cancelled descendant {child_pid} should be killed"
        );
    }

    #[tokio::test]
    async fn unterminated_stdout_overflow_cancels_blocked_stdin_and_kills_promptly() {
        let dir = tempfile::tempdir().unwrap();
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-flood",
            r#"#!/usr/bin/env python3
import sys, time
# Intentionally NEVER read stdin (so a large stdin payload blocks the pipe writer),
# and stream an unterminated single line well past the stdout byte cap.
chunk = b"A" * 16384
while True:
    try:
        sys.stdout.buffer.write(chunk)
        sys.stdout.buffer.flush()
    except BrokenPipeError:
        time.sleep(60)
"#,
        );
        let mut backend = test_backend(fake);
        backend.max_stdout_override = Some(64 * 1024);
        backend.timeout_override = Some(Duration::from_secs(10));

        // 110 KiB payload > OS pipe buffer (64 KiB on Linux), so stdin write blocks if unread.
        let big_input = "z".repeat(110 * 1024);
        let started = Instant::now();
        let out = ask(&backend, &json!({ "prompt": "flood", "input": big_input }))
            .await
            .unwrap();
        assert_eq!(out["ok"], false);
        assert_eq!(out["error"]["kind"], "io");
        assert!(out["error"]["message"]
            .as_str()
            .unwrap()
            .contains("exceeded"));
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "overflow should kill immediately rather than stalling on blocked stdin: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn reply_budget_fits_runner_protocol_frame_for_64_item_batches_and_oversized_ask() {
        let dir = tempfile::tempdir().unwrap();
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-size",
            r#"#!/usr/bin/env python3
import json, sys
msg = json.loads(sys.stdin.readline())
content = msg["message"]["content"]
# Read target byte size from prompt prefix "bytes=<N>"
size = int(content.split("bytes=", 1)[1].split()[0])
print(json.dumps({
    "event": "result",
    "result": {
        "status": "SUCCESS",
        "response": "x" * size,
        "usage": {"input_tokens": 5, "output_tokens": 10, "total_tokens": 15}
    }
}))
"#,
        );
        let backend = test_backend(fake);

        // 1. 64 items x 16 KiB plain text: previously exceeded 2 MiB via duplicated text+value.
        // With budget-aware deduplication, all 64 succeed and encode cleanly inside runner limit.
        let items: Vec<Value> = (0..64).map(|i| json!(i)).collect();
        let out_16k = map(
            &backend,
            &json!({ "prompt": "bytes=16384", "items": items, "concurrency": 8 }),
        )
        .await
        .unwrap();
        assert_eq!(out_16k["total"], 64);
        assert_eq!(out_16k["succeeded"], 64);
        assert_eq!(out_16k["failed"], 0);
        for row in out_16k["results"].as_array().unwrap() {
            assert_eq!(row["ok"], true);
            assert_eq!(row["value"].as_str().unwrap().len(), 16384);
        }
        let frame_16k = encode_frame(
            &ParentMessage::ToolResult {
                run_id: "run-1".into(),
                call_id: "call-1".into(),
                ok: true,
                value: Some(out_16k),
                error: None,
            },
            DEFAULT_MAX_PROTOCOL_BYTES,
        )
        .expect("64 x 16 KiB map reply must fit within runner protocol frame limit");
        assert!(frame_16k.len() <= DEFAULT_MAX_PROTOCOL_BYTES + 1);

        // 2. 64 items x 48 KiB (~3 MiB raw): earlier rows keep full value, excess rows become
        // bounded kind="size" errors so no sibling is lost to ProtocolError.
        let out_48k = map(
            &backend,
            &json!({ "prompt": "bytes=49152", "items": items, "concurrency": 8 }),
        )
        .await
        .unwrap();
        assert_eq!(out_48k["total"], 64);
        let succeeded = out_48k["succeeded"].as_u64().unwrap();
        let failed = out_48k["failed"].as_u64().unwrap();
        assert!(succeeded > 30 && failed > 0 && succeeded + failed == 64);
        let rows = out_48k["results"].as_array().unwrap();
        assert_eq!(rows[0]["ok"], true);
        assert_eq!(rows[0]["value"].as_str().unwrap().len(), 49152);
        assert_eq!(rows[63]["ok"], false);
        assert_eq!(rows[63]["error"]["kind"], "size");
        let frame_48k = encode_frame(
            &ParentMessage::ToolResult {
                run_id: "run-2".into(),
                call_id: "call-2".into(),
                ok: true,
                value: Some(out_48k),
                error: None,
            },
            DEFAULT_MAX_PROTOCOL_BYTES,
        )
        .expect("64 x 48 KiB map reply must stay under runner protocol frame limit");
        assert!(frame_48k.len() <= DEFAULT_MAX_PROTOCOL_BYTES + 1);

        // 3. Single llm/ask returning > 2 MiB converts cleanly to kind="size" inside runner limit.
        let big_ask = ask(&backend, &json!({ "prompt": "bytes=2200000" }))
            .await
            .unwrap();
        assert_eq!(big_ask["ok"], false);
        assert_eq!(big_ask["error"]["kind"], "size");
        encode_frame(
            &ParentMessage::ToolResult {
                run_id: "run-3".into(),
                call_id: "call-3".into(),
                ok: true,
                value: Some(big_ask),
                error: None,
            },
            DEFAULT_MAX_PROTOCOL_BYTES,
        )
        .expect("oversized ask reply must still fit within runner protocol frame limit");
    }

    #[tokio::test]
    async fn incremental_batch_budget_evicts_oversized_siblings_with_slow_first_item() {
        let dir = tempfile::tempdir().unwrap();
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-budget",
            r#"#!/usr/bin/env python3
import json, sys, time
msg = json.loads(sys.stdin.readline())
content = msg["message"]["content"]
raw_input = content.split("<input>\n", 1)[1].rsplit("\n</input>", 1)[0]
item = json.loads(raw_input)
idx = item["id"]
size = item["bytes"]
if item.get("delayMs", 0) > 0:
    time.sleep(item["delayMs"] / 1000.0)
print(json.dumps({
    "event": "result",
    "result": {
        "status": "SUCCESS",
        "response": f"{idx}:" + ("a" * max(0, size - len(f"{idx}:"))),
        "usage": {"input_tokens": 1, "output_tokens": 2, "total_tokens": 3}
    }
}))
"#,
        );
        let mut backend = test_backend(fake);
        backend.max_reply_bytes_override = Some(64 * 1024);

        // Item 0 is slow (250ms, 16 KiB); item 2 is impossible on its own (120 KiB > 64 KiB
        // budget, converted inside the worker before returning); items 1 and 3..11 finish fast
        // with 16 KiB each and must be incrementally evicted without crowding out slow item 0.
        let items: Vec<Value> = (0..12)
            .map(|id| match id {
                0 => json!({ "id": 0, "bytes": 16384, "delayMs": 250 }),
                2 => json!({ "id": 2, "bytes": 122880, "delayMs": 0 }),
                _ => json!({ "id": id, "bytes": 16384, "delayMs": 0 }),
            })
            .collect();
        let out = map(
            &backend,
            &json!({ "prompt": "budget test", "items": items, "concurrency": 4 }),
        )
        .await
        .unwrap();

        assert!(
            encoded_len(&out) <= 64 * 1024,
            "reduced-budget map reply exceeded 64 KiB: {}",
            encoded_len(&out)
        );
        let rows = out["results"].as_array().unwrap();
        assert_eq!(rows.len(), 12);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row["index"], i);
        }
        // Slow item 0 keeps priority; impossible item 2 is downgraded; later siblings past budget
        // become bounded kind="size" errors; duplicate text stays null when tight.
        assert_eq!(rows[0]["ok"], true);
        assert!(rows[0]["value"].as_str().unwrap().starts_with("0:"));
        assert_eq!(rows[0]["value"].as_str().unwrap().len(), 16384);
        assert!(rows[0]["text"].is_null());
        assert_eq!(rows[1]["ok"], true);
        assert_eq!(rows[2]["ok"], false);
        assert_eq!(rows[2]["error"]["kind"], "size");
        assert_eq!(rows[3]["ok"], true);
        for row in &rows[4..] {
            assert_eq!(row["ok"], false);
            assert_eq!(row["error"]["kind"], "size");
        }
        assert_eq!(out["succeeded"], 3);
        assert_eq!(out["failed"], 9);

        // When the whole batch fits with duplicate text under the same 64 KiB ceiling, text is restored.
        let small: Vec<Value> = (0..4)
            .map(|id| json!({ "id": id, "bytes": 1024, "delayMs": 0 }))
            .collect();
        let out_small = map(
            &backend,
            &json!({ "prompt": "small batch", "items": small, "concurrency": 4 }),
        )
        .await
        .unwrap();
        assert_eq!(out_small["succeeded"], 4);
        for row in out_small["results"].as_array().unwrap() {
            assert_eq!(row["text"], row["value"]);
        }
    }

    #[tokio::test]
    async fn strict_terminal_result_requires_clean_exit_and_single_valid_result() {
        let dir = tempfile::tempdir().unwrap();
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-strict",
            r#"#!/usr/bin/env python3
import json, sys
msg = json.loads(sys.stdin.readline())
content = msg["message"]["content"]
if "case=success-exit1" in content:
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "partial"}}))
    sys.stderr.write("crashed after result")
    sys.exit(1)
elif "case=double-result" in content:
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "first"}}))
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "second"}}))
elif "case=trailing-truncated" in content:
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "first"}}))
    sys.stdout.write('{"event":"result","result":{"status":')
    sys.stdout.flush()
elif "case=malformed-result" in content:
    print(json.dumps({"event": "result", "result": "not-an-object"}))
elif "case=error-exit1" in content:
    print(json.dumps({"event": "result", "result": {"status": "ERROR", "error": "invalid model"}}))
    sys.exit(1)
"#,
        );
        let backend = test_backend(fake);

        let r1 = ask(&backend, &json!({ "prompt": "case=success-exit1" }))
            .await
            .unwrap();
        assert_eq!(r1["ok"], false);
        assert_eq!(r1["error"]["kind"], "protocol");
        assert!(r1["error"]["message"]
            .as_str()
            .unwrap()
            .contains("crashed after result"));

        let r2 = ask(&backend, &json!({ "prompt": "case=double-result" }))
            .await
            .unwrap();
        assert_eq!(r2["ok"], false);
        assert_eq!(r2["error"]["kind"], "protocol");
        assert!(r2["error"]["message"]
            .as_str()
            .unwrap()
            .contains("trailing"));

        let r2b = ask(&backend, &json!({ "prompt": "case=trailing-truncated" }))
            .await
            .unwrap();
        assert_eq!(r2b["ok"], false);
        assert_eq!(r2b["error"]["kind"], "protocol");
        assert!(r2b["error"]["message"]
            .as_str()
            .unwrap()
            .contains("trailing"));

        let r3 = ask(&backend, &json!({ "prompt": "case=malformed-result" }))
            .await
            .unwrap();
        assert_eq!(r3["ok"], false);
        assert_eq!(r3["error"]["kind"], "protocol");
        assert!(r3["error"]["message"]
            .as_str()
            .unwrap()
            .contains("malformed"));

        let r4 = ask(&backend, &json!({ "prompt": "case=error-exit1" }))
            .await
            .unwrap();
        assert_eq!(r4["ok"], false);
        assert_eq!(r4["error"]["kind"], "status");
        assert!(r4["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid model"));
    }

    #[tokio::test]
    async fn handles_missing_structured_output_spawn_failure_and_empty_items() {
        let dir = tempfile::tempdir().unwrap();
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-unstructured",
            r#"#!/usr/bin/env python3
import json, sys
_ = sys.stdin.readline()
print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "response": "plain text"}}))
"#,
        );
        let out = ask(
            &test_backend(fake),
            &json!({
                "prompt": "Return JSON",
                "schema": { "type": "object", "properties": { "a": { "type": "integer" } } }
            }),
        )
        .await
        .unwrap();
        assert_eq!(out["ok"], false);
        assert_eq!(out["structured"], true);
        assert_eq!(out["error"]["kind"], "schema");

        let missing = test_backend(dir.path().join("does-not-exist"));
        let out = ask(&missing, &json!({ "prompt": "hi" })).await.unwrap();
        assert_eq!(out["ok"], false);
        assert_eq!(out["error"]["kind"], "spawn");

        let empty = map(&missing, &json!({ "prompt": "hi", "items": [] }))
            .await
            .unwrap();
        assert_eq!(empty["total"], 0);
        assert_eq!(empty["succeeded"], 0);
        assert_eq!(empty["failed"], 0);
        assert_eq!(empty["results"], json!([]));
    }

    #[tokio::test]
    async fn quota_failover_switches_once_skips_non_quota_and_reloads_live_config() {
        let dir = tempfile::tempdir().unwrap();
        let calls_log = dir.path().join("calls.log");
        let fake = write_fake_agy(
            dir.path(),
            "fake-agy-failover",
            &format!(
                r#"#!/usr/bin/env python3
import json, sys
model = next((a.split("=", 1)[1] for a in sys.argv[1:] if a.startswith("--model=")), "")
msg = json.loads(sys.stdin.readline())
content = msg["message"]["content"]
with open({calls_log:?}, "a", encoding="utf-8") as fh:
    fh.write(f"{{model}}\n")
if "case=non-quota" in content:
    print(json.dumps({{"event": "result", "result": {{"status": "ERROR", "error": "invalid JSON schema"}}}}))
    sys.exit(1)
if "case=both-quota" in content:
    print(json.dumps({{"event": "result", "result": {{"status": "ERROR", "error": "HTTP 429 Too Many Requests"}}}}))
    sys.exit(1)
if model == "primary-model":
    if "item=ok" in content:
        print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": "primary-ok"}}}}))
    else:
        print(json.dumps({{"event": "result", "result": {{"status": "ERROR", "error": "model quota exceeded"}}}}))
        sys.exit(1)
elif model == "backup-model":
    print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS", "response": f"backup-answer:{{content}}"}}}}))
else:
    print(json.dumps({{"event": "result", "result": {{"status": "ERROR", "error": f"unexpected model {{model}}"}}}}))
    sys.exit(1)
"#,
                calls_log = calls_log.to_string_lossy()
            ),
        );

        let reset_log = || {
            let _ = std::fs::remove_file(&calls_log);
        };
        let call_count = || {
            std::fs::read_to_string(&calls_log)
                .map(|s| s.lines().count())
                .unwrap_or(0)
        };

        // 1. Live config reload: start WITHOUT fallbackDriver -> quota fails without retry.
        let cfg_path = dir.path().join("config.json");
        std::fs::write(
            &cfg_path,
            json!({
                "llm": {
                    "defaultDriver": "agy",
                    "defaultModel": "primary-model",
                    "binary": fake,
                }
            })
            .to_string(),
        )
        .unwrap();
        let cfg1 = CantConfig::load_from(&cfg_path);
        let backend1 = Backend::from_config(cfg1.validated_llm().unwrap());
        reset_log();
        let no_fb = ask(&backend1, &json!({ "prompt": "hello" })).await.unwrap();
        assert_eq!(no_fb["ok"], false);
        assert_eq!(no_fb["model"], "primary-model");
        assert!(no_fb.get("failover").is_none());
        assert_eq!(call_count(), 1);

        // Update config.json live with fallbackDriver + fallbackModel -> next call fails over ONCE!
        std::fs::write(
            &cfg_path,
            json!({
                "llm": {
                    "defaultDriver": "agy",
                    "defaultModel": "primary-model",
                    "fallbackDriver": "agy",
                    "fallbackModel": "backup-model",
                    "binary": fake,
                }
            })
            .to_string(),
        )
        .unwrap();
        let cfg2 = CantConfig::load_from(&cfg_path);
        let backend = Backend::from_config(cfg2.validated_llm().unwrap());

        reset_log();
        let ok = ask(&backend, &json!({ "prompt": "hello" })).await.unwrap();
        assert_eq!(ok["ok"], true);
        assert_eq!(ok["driver"], "agy");
        assert_eq!(ok["model"], "backup-model");
        assert_eq!(ok["failover"], true);
        assert_eq!(
            ok["fallbackFrom"],
            json!({ "driver": "agy", "model": "primary-model" })
        );
        assert_eq!(ok["value"], "backup-answer:hello");
        assert_eq!(call_count(), 2);

        // 2. Non-quota error MUST NOT trigger failover (exactly 1 attempt).
        reset_log();
        let non_quota = ask(&backend, &json!({ "prompt": "case=non-quota" }))
            .await
            .unwrap();
        assert_eq!(non_quota["ok"], false);
        assert_eq!(non_quota["model"], "primary-model");
        assert!(non_quota.get("failover").is_none());
        assert_eq!(call_count(), 1);

        // 3. Both primary and backup return 429 -> fails cleanly after 1 fallback attempt (2 total).
        reset_log();
        let both = ask(&backend, &json!({ "prompt": "case=both-quota" }))
            .await
            .unwrap();
        assert_eq!(both["ok"], false);
        assert_eq!(both["model"], "backup-model");
        assert_eq!(both["failover"], true);
        assert_eq!(
            both["fallbackFrom"],
            json!({ "driver": "agy", "model": "primary-model" })
        );
        assert_eq!(call_count(), 2);

        // 4. Primary already equals backup (driver, model), including different casing -> MUST NOT self-retry (1 attempt).
        for same_model in ["backup-model", "BACKUP-MODEL"] {
            reset_log();
            let same = ask(
                &backend,
                &json!({ "prompt": "case=both-quota", "model": same_model }),
            )
            .await
            .unwrap();
            assert_eq!(same["ok"], false);
            assert!(same["model"]
                .as_str()
                .unwrap()
                .eq_ignore_ascii_case("backup-model"));
            assert!(same.get("failover").is_none());
            assert_eq!(call_count(), 1);
        }

        // 5. llm/map fails over only quota-exhausted items and preserves order and non-quota isolation.
        reset_log();
        let mapped = map(
            &backend,
            &json!({
                "prompt": "classify",
                "items": ["item=ok", "item=quota", "case=non-quota"],
                "concurrency": 2
            }),
        )
        .await
        .unwrap();
        assert_eq!(mapped["total"], 3);
        assert_eq!(mapped["succeeded"], 2);
        assert_eq!(mapped["failed"], 1);
        let rows = mapped["results"].as_array().unwrap();
        assert_eq!(rows[0]["ok"], true);
        assert_eq!(rows[0]["value"], "primary-ok");
        assert!(rows[0].get("failover").is_none());
        assert_eq!(rows[1]["ok"], true);
        assert_eq!(rows[1]["driver"], "agy");
        assert_eq!(rows[1]["model"], "backup-model");
        assert_eq!(rows[1]["failover"], true);
        assert!(rows[1]["value"]
            .as_str()
            .unwrap()
            .contains("backup-answer:"));
        assert_eq!(rows[2]["ok"], false);
        assert!(rows[2].get("failover").is_none());
        assert_eq!(call_count(), 4);

        // 6. Schema compatibility is never silently ignored when failing over from agy -> pi.
        let pi_fb_backend = Backend::from_config(&LlmConfig {
            default_driver: Some(LlmDriver::Agy),
            default_model: Some("primary-model".into()),
            fallback_driver: Some(LlmDriver::Pi),
            fallback_model: Some("openai-codex/gpt-6-luna".into()),
            binary: Some(fake),
            ..Default::default()
        });
        reset_log();
        let bad_schema = ask(
            &pi_fb_backend,
            &json!({
                "prompt": "structured",
                "schema": { "type": "object", "properties": { "a": { "type": "integer" } } }
            }),
        )
        .await
        .unwrap();
        assert_eq!(bad_schema["ok"], false);
        assert_eq!(bad_schema["error"]["kind"], "schema");
        assert_eq!(bad_schema["driver"], "pi");
        assert_eq!(bad_schema["failover"], true);
        assert_eq!(call_count(), 1);
    }

    #[test]
    fn llm_usage_jsonl_logs_completed_turns_and_skips_symlinks() {
        assert_eq!(crate::usage_log::utc_year_month(0), (1970, 1));
        assert_eq!(crate::usage_log::utc_year_month(1_798_410_500), (2026, 12));

        let dir = tempfile::tempdir().unwrap();
        let usage_dir = dir.path().join("llm-usage");
        let usage = Usage {
            input_tokens: 420,
            output_tokens: 95,
            thinking_tokens: 12,
            cache_read_tokens: 128,
            total_tokens: 655,
        };
        let attr = crate::usage_log::UsageAttribution {
            session_id: Some("sess_abc".into()),
            language: Some("psychoscript".into()),
            channel_id: Some("ch-34".into()),
            channel_name: Some("kea".into()),
        };
        let empty = crate::usage_log::UsageAttribution::default();
        record_usage(
            Some(&usage_dir),
            &attr,
            "llm/ask",
            LlmDriver::Pi,
            "openai-codex/gpt-5.4-mini",
            Some(usage),
            Some(0.00125),
        );
        // Zero-token / no-cost calls write nothing.
        record_usage(
            Some(&usage_dir),
            &empty,
            "llm/map",
            LlmDriver::Agy,
            "gemini-helium-low",
            Some(Usage::default()),
            None,
        );
        record_usage(
            Some(&usage_dir),
            &empty,
            "llm/map",
            LlmDriver::Agy,
            "gemini-helium-low",
            None,
            None,
        );

        let entries: Vec<_> = std::fs::read_dir(&usage_dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(entries.len(), 1);
        let file = &entries[0];
        let body = std::fs::read_to_string(file).unwrap();
        let lines: Vec<_> = body.lines().collect();
        assert_eq!(lines.len(), 1);
        let row: Value = serde_json::from_str(lines[0]).unwrap();
        assert!(row["timestamp"].as_u64().unwrap() > 1_700_000_000);
        assert_eq!(row["driver"], "pi");
        assert_eq!(row["model"], "openai-codex/gpt-5.4-mini");
        assert_eq!(row["op"], "llm/ask");
        assert_eq!(row["session_id"], "sess_abc");
        assert_eq!(row["language"], "psychoscript");
        assert_eq!(row["channel_id"], "ch-34");
        assert_eq!(row["channel_name"], "kea");
        assert_eq!(row["usage"]["input_tokens"], 420);
        assert_eq!(row["usage"]["output_tokens"], 95);
        assert_eq!(row["usage"]["thinking_tokens"], 12);
        assert_eq!(row["usage"]["cache_read_tokens"], 128);
        assert_eq!(row["usage"]["total_tokens"], 655);
        assert!((row["cost"]["total"].as_f64().unwrap() - 0.00125).abs() < 1e-9);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(file).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);

            // Symlinked target is safely skipped via O_NOFOLLOW.
            let target = dir.path().join("outside.txt");
            std::fs::write(&target, "untouched").unwrap();
            std::fs::remove_file(file).unwrap();
            std::os::unix::fs::symlink(&target, file).unwrap();
            record_usage(
                Some(&usage_dir),
                &empty,
                "llm/ask",
                LlmDriver::Agy,
                "gemini-helium-low",
                Some(usage),
                None,
            );
            assert_eq!(std::fs::read_to_string(&target).unwrap(), "untouched");
        }
    }
}
