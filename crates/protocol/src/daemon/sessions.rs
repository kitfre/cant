//! Managed interactive session, model-catalog, context-usage, and permission wire types.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Starting,
    Idle,
    Running,
    WaitingPermission,
    Hibernated,
    Interrupted,
    Stopped,
    Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BounceAgent {
    pub session_id: String,
    pub handle: Option<String>,
    pub role: AgentRole,
    pub action: BounceAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BounceAction {
    Restart,
    OnWake,
    Skip {
        reason: String,
    },
    /// The replacement process was launched; normal session events report initialization.
    Restarting,
    Failed {
        reason: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ResumeMode {
    Native,
    ContextReplay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum AgentRole {
    #[default]
    Peer,
    Steward,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ModelOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HarnessModelSupport {
    pub driver: String,
    pub raw_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<String>,
    #[serde(default)]
    pub thinking: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct CatalogModel {
    pub canonical_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub harnesses: Vec<HarnessModelSupport>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ModelSwitchMode {
    InPlace,
    Resumed,
    DeferredOnWake,
    Handoff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum CwdSwitchMode {
    Unchanged,
    DeferredOnWake,
    DeferredAfterTurn,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct SessionSummary {
    pub id: String,
    pub driver: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub available_models: Vec<ModelOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default)]
    pub role: AgentRole,
    pub status: SessionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_mode: Option<ResumeMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupted_turn_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_turn_metrics: Option<TurnMetrics>,
    /// Latest context-window occupancy of the current driver conversation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_usage: Option<ContextUsage>,
    /// Active durable context checkpoint applied to (or awaiting) this session's handle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_checkpoint_id: Option<String>,
    /// Effective auto-rotation threshold percent for this session's driver (`None` = disabled).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_rotate_percent: Option<u8>,
    /// Telemetry summary for the session's active (or most recently created) durable checkpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_checkpoint_stats: Option<CheckpointTelemetry>,
    /// Worker node ID when running on a remote node (`None` = local Hub).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<super::NodeId>,
    /// Worker node display name when running on a remote node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum CheckpointBriefSource {
    Manual,
    AutoBrief,
    Carried,
    #[default]
    Empty,
}

impl CheckpointBriefSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::AutoBrief => "auto_brief",
            Self::Carried => "carried",
            Self::Empty => "empty",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "manual" => Some(Self::Manual),
            "auto_brief" => Some(Self::AutoBrief),
            "carried" => Some(Self::Carried),
            "empty" => Some(Self::Empty),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct CheckpointTelemetry {
    pub checkpoint_id: String,
    pub trigger: String,
    pub seed_tokens: u64,
    pub full_count: u32,
    pub stub_count: u32,
    pub folded_count: u32,
    pub burst_folded_count: u32,
    pub pins_count: u32,
    pub brief_source: CheckpointBriefSource,
    pub digest_inlined: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ContextUsageSource {
    /// The harness reported the tokens occupying its active context window.
    Exact,
    /// The harness estimated occupancy (e.g. trailing messages since its last usage report).
    Estimated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum CompactionCeilingSource {
    /// Explicitly advertised by the harness over its wire protocol.
    Wire,
    /// Derived from the harness's native configuration or documented formula.
    Config,
    /// Calibrated automatically from an observed harness auto-compaction drop.
    Observed,
}

impl CompactionCeilingSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Wire => "wire",
            Self::Config => "config",
            Self::Observed => "observed",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "wire" => Some(Self::Wire),
            "config" => Some(Self::Config),
            "observed" => Some(Self::Observed),
            _ => None,
        }
    }
}

/// Context-window occupancy as reported by a session's harness. The window is
/// nonzero by construction, so the percentage is always finite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ContextUsage {
    pub used_tokens: u64,
    pub context_window: std::num::NonZeroU64,
    pub source: ContextUsageSource,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_seq: Option<u64>,
    /// Effective observed model that produced this sample (independent of any
    /// configured user alias in `SessionSummary::model`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Effective compaction ceiling (tokens) when lower than or equal to `context_window`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_ceiling: Option<std::num::NonZeroU64>,
    /// Provenance of `compaction_ceiling`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_ceiling_source: Option<CompactionCeilingSource>,
}

impl ContextUsage {
    /// Construct a context usage sample, returning `None` if `context_window == 0`.
    pub fn new(
        used_tokens: u64,
        context_window: u64,
        source: ContextUsageSource,
        updated_at_ms: u64,
        turn_seq: Option<u64>,
    ) -> Option<Self> {
        Some(Self {
            used_tokens,
            context_window: std::num::NonZeroU64::new(context_window)?,
            source,
            updated_at_ms,
            turn_seq,
            model: None,
            compaction_ceiling: None,
            compaction_ceiling_source: None,
        })
    }

    /// Attach a compaction ceiling and source, clamping the ceiling to `context_window`.
    pub fn with_compaction_ceiling(
        mut self,
        ceiling: std::num::NonZeroU64,
        source: CompactionCeilingSource,
    ) -> Self {
        self.set_compaction_ceiling(Some((ceiling, source)));
        self
    }

    /// Set or clear the compaction ceiling and source, clamping any ceiling to `context_window`.
    pub fn set_compaction_ceiling(
        &mut self,
        ceiling: Option<(std::num::NonZeroU64, CompactionCeilingSource)>,
    ) {
        match ceiling {
            Some((c, src)) => {
                self.compaction_ceiling = Some(c.min(self.context_window));
                self.compaction_ceiling_source = Some(src);
            }
            None => {
                self.compaction_ceiling = None;
                self.compaction_ceiling_source = None;
            }
        }
    }

    /// Effective context budget (clamped compaction ceiling if present, otherwise `context_window`).
    pub fn effective_window(&self) -> std::num::NonZeroU64 {
        self.compaction_ceiling
            .map_or(self.context_window, |c| c.min(self.context_window))
    }

    /// Share of the effective window in use. May exceed 100 when a harness overruns its ceiling/window.
    pub fn percent(&self) -> f64 {
        self.used_tokens as f64 * 100.0 / self.effective_window().get() as f64
    }

    /// Share of the raw model `context_window` in use.
    pub fn raw_window_percent(&self) -> f64 {
        self.used_tokens as f64 * 100.0 / self.context_window.get() as f64
    }
}

/// Per-turn phase timing breakdown for interactive sessions (ms).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct TurnMetrics {
    pub turn_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub init_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttft_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_text_ms: Option<u64>,
    pub tool_calls: u32,
    pub tool_exec_ms: u64,
    pub turn_total_ms: u64,
}

impl TurnMetrics {
    /// Approximate wall time spent outside tool execution (LLM prefill/thinking/streaming + protocol).
    pub fn llm_ms(&self) -> u64 {
        self.turn_total_ms.saturating_sub(self.tool_exec_ms)
    }
}

/// Transient local preview of an agent's REPL result, not a room message.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct SessionPreview {
    pub session_id: String,
    pub call_id: String,
    pub revision: u64,
    pub view: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct SessionActivityRecord {
    pub id: i64,
    pub session_id: String,
    pub turn_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    pub kind: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Live syntax tag (at most 64 UTF-8 bytes, no controls). Absent for legacy records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::display::optional"
    )]
    pub display: Option<crate::display::Display>,
    #[serde(default)]
    pub is_error: bool,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequest {
    pub request_id: String,
    /// Unix milliseconds when Cant registered the pending request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_at_ms: Option<u64>,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default)]
    pub options: Vec<PermissionOption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct SessionTurn {
    pub seq: u64,
    pub role: String,
    pub text: String,
    pub timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<TurnMetrics>,
}
