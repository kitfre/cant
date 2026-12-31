//! REPL request/response payloads, workspace keys, and forwarded environment helpers.

use crate::runner::{BudgetKind, ReplOrigin, RunnerUsage};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Guest IDs supported by this release. Use ping for the guests enabled on a daemon.
pub const SUPPORTED_GUEST_LANGUAGES: &[&str] = &["janet", "monty", "psychoscript", "lua"];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum ReplRequest {
    Eval {
        code: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        inputs: BTreeMap<String, String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "toolSummary"
        )]
        tool_summary: Option<String>,
    },
    Inspect {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<ReplOrigin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    Search {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        query: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin: Option<ReplOrigin>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    Describe {
        name: String,
    },
    History {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    Reset,
    Close,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceKey {
    pub session_id: String,
    pub cwd: String,
    #[serde(default = "default_language")]
    pub language: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_namespaces: Vec<String>,
    #[serde(default = "default_worker_driver")]
    pub worker_driver: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

/// Cooperative depth-1 marker set on `llm/*` child processes. Non-hook `cant` CLI/MCP entry
/// points exit before socket lookup when set, `cant hook` short-circuits, and `llm/*` refuses
/// nested calls when forwarded via `WorkspaceKey.env`. Not an OS sandbox against raw socket access.
pub const SUB_LLM_ENV: &str = "CANT_SUB_LLM";

const FORWARDED_ENV_PREFIXES: &[&str] = &["BEAVER_", "CARGO_", "SCCACHE_"];
const FORWARDED_ENV_KEYS: &[&str] = &[
    "CANT_ROOM_CHANNEL",
    SUB_LLM_ENV,
    "RUSTFLAGS",
    "RUSTC_WRAPPER",
    "RUSTC_WORKSPACE_WRAPPER",
    "GOCACHE",
    "GOMODCACHE",
    "GOPATH",
    "UV_CACHE_DIR",
    "PIP_CACHE_DIR",
    "VIRTUAL_ENV",
    "NPM_CONFIG_CACHE",
    "PNPM_HOME",
    "TMPDIR",
];

/// Collect build/cache and automation environment variables from a caller's
/// environment so daemon-hosted commands inherit session-scoped overrides
/// (plus any comma-separated variable names listed in `CANT_FORWARD_ENV`).
/// Skip entries that can't be represented as JSON strings on the wire.
pub fn forwarded_env() -> BTreeMap<String, String> {
    collect_forwarded_env(
        std::env::vars_os()
            .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?))),
    )
}

pub(super) fn collect_forwarded_env<I, K, V>(vars: I) -> BTreeMap<String, String>
where
    I: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    let all: BTreeMap<String, String> = vars
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect();
    let extra: Vec<String> = all
        .get("CANT_FORWARD_ENV")
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let auto_wrapper = all.get("CANT_POOL_RUSTC_WRAPPER").cloned();
    all.into_iter()
        .filter(|(key, value)| {
            if key == "RUSTC_WRAPPER" {
                return value.is_empty() || auto_wrapper.as_ref() != Some(value);
            }
            key != "CANT_POOL_RUSTC_WRAPPER"
                && !matches!(key.as_str(), "CANT_REPL_LAUNCH" | "CANT_AGY_CWD")
                && !value.is_empty()
                && (FORWARDED_ENV_PREFIXES
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
                    || FORWARDED_ENV_KEYS.contains(&key.as_str())
                    || extra.iter().any(|name| name == key))
        })
        .collect()
}

pub(crate) fn default_language() -> String {
    "janet".to_string()
}

fn default_worker_driver() -> String {
    "agy".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExternalCapabilitySpec {
    pub tool_name: String,
    pub api_path: Vec<String>,
    pub description: String,
    #[serde(default)]
    pub params_schema: Value,
    #[serde(default)]
    pub result_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub positional: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ExternalWorkerSpec {
    pub name: String,
    pub task: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub channels: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct WorkspaceSummary {
    pub session_id: String,
    pub cwd: String,
    pub language: String,
    pub workspace_id: String,
    pub generation: u64,
    pub active: bool,
    /// Runner lifetime usage in this generation; absent until a submission completes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<RunnerUsage>,
    /// Checkpoint durability status (`"durable"`, `"live_only"`, or `"lost"`), when durable checkpoints are active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub durability: Option<String>,
    /// Approximate heap/snapshot size in bytes from the latest checkpoint pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approx_bytes: Option<u64>,
}

/// Why a persistent REPL workspace was discarded for a fresh generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RestartReason {
    BudgetEvaluations,
    BudgetSources,
    RuntimeFailure,
    CatalogChanged,
    Cancelled,
    Reset,
}

impl RestartReason {
    pub const ALL: [Self; 6] = [
        Self::BudgetEvaluations,
        Self::BudgetSources,
        Self::RuntimeFailure,
        Self::CatalogChanged,
        Self::Cancelled,
        Self::Reset,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::BudgetEvaluations => "budget_evaluations",
            Self::BudgetSources => "budget_sources",
            Self::RuntimeFailure => "runtime_failure",
            Self::CatalogChanged => "catalog_changed",
            Self::Cancelled => "cancelled",
            Self::Reset => "reset",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.as_str() == raw)
    }
}

impl From<BudgetKind> for RestartReason {
    fn from(kind: BudgetKind) -> Self {
        match kind {
            BudgetKind::Evaluations => Self::BudgetEvaluations,
            BudgetKind::Sources => Self::BudgetSources,
        }
    }
}

/// Durable REPL workspace restart counts by reason.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReplRestartTotals {
    pub total: u64,
    pub budget_evaluations: u64,
    pub budget_sources: u64,
    pub runtime_failure: u64,
    pub catalog_changed: u64,
    pub cancelled: u64,
    pub reset: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_restart_at_ms: Option<u64>,
}

impl ReplRestartTotals {
    pub fn add(&mut self, reason: RestartReason, count: u64, at_ms: u64) {
        let slot = match reason {
            RestartReason::BudgetEvaluations => &mut self.budget_evaluations,
            RestartReason::BudgetSources => &mut self.budget_sources,
            RestartReason::RuntimeFailure => &mut self.runtime_failure,
            RestartReason::CatalogChanged => &mut self.catalog_changed,
            RestartReason::Cancelled => &mut self.cancelled,
            RestartReason::Reset => &mut self.reset,
        };
        *slot += count;
        self.total += count;
        self.last_restart_at_ms = self.last_restart_at_ms.max(Some(at_ms));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReplToolResponse {
    pub text: String,
    pub is_error: bool,
    pub workspace_id: String,
    pub generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<u64>,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_value: Option<Value>,
    /// Optional callable names from a successful human room eval, not a grant.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub completion_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RejectedCapability {
    pub tool_name: String,
    pub api_path: Vec<String>,
    pub reason: String,
}
