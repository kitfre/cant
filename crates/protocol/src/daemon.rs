//! Client <-> Daemon Protocol v2 (HTTP/1.1 + WebSocket).
//!
//! Shared by the Antigravity MCP bridge, CLI clients, Pi adapter, and future harness adapters
//! (Claude Code, Codex, etc.).

pub use crate::pool::*;
use crate::runner::{BudgetKind, ReplOrigin};
pub use crate::runner::{MountedPrelude, PreludeExport, RunnerUsage};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Guest IDs supported by this release. Use ping for the guests enabled on a daemon.
pub const SUPPORTED_GUEST_LANGUAGES: &[&str] = &["janet", "monty", "psychoscript"];

#[derive(Debug, Clone, Serialize, Deserialize)]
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

fn collect_forwarded_env<I, K, V>(vars: I) -> BTreeMap<String, String>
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HarnessKind {
    Pi,
    Antigravity,
    Codex,
    Cli,
    Worker,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerReachability {
    Push,
    Listening,
    Active,
    Idle,
}

/// Transport reachability is a hint, never proof of managed turn admission.
pub use PeerReachability as TransportHint;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum UnmanagedDelivery {
    Woken,
    Pushed,
    Queued,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NotAddressedReason {
    NotMentioned,
    OtherHomeRoom,
    ImportedHistory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeferReason {
    AwaitingAdmission,
    Recovering,
    InterruptedHold,
    Backpressure,
    AutoPaused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FailReason {
    Stopped,
    Errored,
    Unauthorized,
    WakeFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum TurnDisposition {
    Persisted,
    Enqueued,
    NotAddressed {
        reason: NotAddressedReason,
    },
    Deferred {
        reason: DeferReason,
        persisted: bool,
    },
    Failed {
        reason: FailReason,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryOutcome {
    Unmanaged(UnmanagedDelivery),
    Managed(TurnDisposition),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeliveryStatus {
    Pushed,
    Woken,
    Queued,
    Persisted,
    Enqueued,
    NotAddressed,
    Deferred,
    Failed,
}

impl DeliveryOutcome {
    pub fn status(self) -> DeliveryStatus {
        match self {
            Self::Unmanaged(UnmanagedDelivery::Pushed) => DeliveryStatus::Pushed,
            Self::Unmanaged(UnmanagedDelivery::Woken) => DeliveryStatus::Woken,
            Self::Unmanaged(UnmanagedDelivery::Queued) => DeliveryStatus::Queued,
            Self::Managed(TurnDisposition::Persisted) => DeliveryStatus::Persisted,
            Self::Managed(TurnDisposition::Enqueued) => DeliveryStatus::Enqueued,
            Self::Managed(TurnDisposition::NotAddressed { .. }) => DeliveryStatus::NotAddressed,
            Self::Managed(TurnDisposition::Deferred { .. }) => DeliveryStatus::Deferred,
            Self::Managed(TurnDisposition::Failed { .. }) => DeliveryStatus::Failed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryReport {
    pub peer: String,
    pub handle: String,
    pub transport: TransportHint,
    pub delivery: DeliveryOutcome,
    /// Compatibility summary of `delivery`, not of `transport`.
    pub status: DeliveryStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerSummary {
    pub id: String,
    pub handle: String,
    pub cwd: String,
    pub harness: HarnessKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub reachability: PeerReachability,
    pub last_seen_ms: u64,
    pub stale: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelKind {
    Direct,
    Room,
}

/// Room admission policy. Direct threads are always member-only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChannelVisibility {
    #[default]
    Public,
    Private,
}

/// Display a streamed reply just after the messages committed when its first
/// text appeared. Concurrent replies sharing an anchor use start order. Never
/// use this position as a delivery, unread or history cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplyPosition {
    pub after_seq: u64,
    pub ordinal: u64,
}

/// Server-stamped source at send time, independent of subsequent room changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageOrigin {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_name: Option<String>,
    #[serde(default)]
    pub is_hub: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<MessageOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<crate::conversation::HistoricalOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_position: Option<ReplyPosition>,
    pub seq: u64,
    pub channel_id: String,
    pub from: String,
    pub from_handle: String,
    pub body: String,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelNotice {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<MessageOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_position: Option<ReplyPosition>,
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    pub seq: u64,
    pub from: String,
    pub from_handle: String,
    pub from_harness: HarnessKind,
    pub body: String,
    pub truncated: bool,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelWorkspace {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChannelWorkspaceInput {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// A present null clears the group; serde's default handles an absent field.
pub fn deserialize_group_patch<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomPrompts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub common: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steward: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer: Option<String>,
}

impl RoomPrompts {
    pub fn is_empty(&self) -> bool {
        self.common.is_none() && self.steward.is_none() && self.peer.is_none()
    }

    pub fn normalized(self) -> Option<Self> {
        let clean =
            |opt: Option<String>| opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        let norm = Self {
            common: clean(self.common),
            steward: clean(self.steward),
            peer: clean(self.peer),
        };
        (!norm.is_empty()).then_some(norm)
    }

    pub fn for_role(&self, role: AgentRole) -> Option<&str> {
        match role {
            AgentRole::Steward => self.steward.as_deref(),
            AgentRole::Peer => self.peer.as_deref(),
        }
    }
}

/// Observed interactive process launch. Not a credential or part of the workspace key.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReplLaunchId(pub String);

impl std::fmt::Debug for ReplLaunchId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplLaunchId(<redacted>)")
    }
}

/// Backends selectable on an opt-in mixed host, not daemon primary languages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    Janet,
    PsychoScript,
}

impl Backend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Janet => "janet",
            Self::PsychoScript => "psychoscript",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackendChange {
    Default {
        guest: Backend,
    },
    Channel {
        /// Explicit null means inherit; an omitted choice is not confirmation.
        #[serde(deserialize_with = "Deserialize::deserialize")]
        guest: Option<Backend>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendPin {
    pub session_id: String,
    /// May predate mixed support or refer to an unavailable guest.
    pub guest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendSettings {
    pub channel_id: Option<String>,
    pub revision: String,
    pub available: Vec<Backend>,
    pub default: Backend,
    pub channel_override: Option<Backend>,
    pub route: Option<ReplRouteEpoch>,
    pub pins: Vec<BackendPin>,
}

/// Observed channel incarnation for REPL dispatch, not a credential or a durable key.
/// Mixed room epochs carry a dispatch hint (mixed:v1:backend:base:nonce).
/// Only backend switches preserve the base while replacing the nonce.
/// Clients must return the entire observation; the daemon resolves the provider.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReplRouteEpoch(pub String);

// Losing an optional observation must invalidate the cached route, not discard
// a channel update or reset. Dispatch requests still require a typed epoch.
fn observed_epoch<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ReplRouteEpoch>, D::Error> {
    Ok(match Value::deserialize(deserializer)? {
        Value::String(epoch) => Some(ReplRouteEpoch(epoch)),
        _ => None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplRoomRoute {
    pub channel_id: String,
    pub epoch: ReplRouteEpoch,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelSummary {
    pub id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "observed_epoch"
    )]
    pub repl_route_epoch: Option<ReplRouteEpoch>,
    pub kind: ChannelKind,
    #[serde(default)]
    pub visibility: ChannelVisibility,
    #[serde(default)]
    pub last_activity_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    pub closed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub members: Vec<String>,
    pub member_ids: Vec<String>,
    pub message_count: usize,
    pub unread: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<ChannelWorkspace>,
    #[serde(default)]
    pub workspaces_rev: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub hub: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompts: Option<RoomPrompts>,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_at: Option<u64>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RoomBindingKind {
    Value {
        value: Value,
    },
    Fn {
        /// Stamped by the publishing host. Untagged persisted functions predate other guests.
        #[serde(default = "default_language")]
        language: String,
        source: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        params: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomBinding {
    pub key: String,
    #[serde(flatten)]
    pub kind: RoomBindingKind,
    pub owner_handle: String,
    pub owner_session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
    pub shape: String,
    pub rev: u64,
    pub updated_ms: u64,
}

/// Exact Room Env binding identity, not the room's current revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoomBindingRevision {
    pub key: String,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoomChangeOp {
    Added,
    Updated,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomEnvChange {
    pub rev: u64,
    pub key: String,
    pub op: RoomChangeOp,
    pub by_handle: String,
    pub by_session_id: String,
    pub shape: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoomEnvSnapshot {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_name: Option<String>,
    pub rev: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bindings: Vec<RoomBinding>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_changes: Vec<RoomEnvChange>,
}

/// Metadata for a single retained revision of a room document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentMeta {
    pub id: String,
    pub title: String,
    pub revision: u64,
    /// Source agent session, not the publisher. None for a direct edit.
    pub author: Option<String>,
    pub restored_from: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum DocumentRequest {
    List,
    History {
        id: String,
    },
    Get {
        id: String,
        revision: Option<u64>,
    },
    Create {
        id: String,
        title: String,
        author: Option<String>,
        value: Value,
    },
    Update {
        id: String,
        expected: u64,
        author: Option<String>,
        value: Value,
    },
    Restore {
        id: String,
        expected: u64,
        from: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum DocumentReply {
    List { entries: Vec<DocumentMeta> },
    History { entries: Vec<DocumentMeta> },
    Document { meta: DocumentMeta, value: Value },
    Saved { meta: DocumentMeta },
    Conflict { current: u64 },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AdapterScope {
    #[default]
    Session,
    Global,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct BounceAgent {
    pub session_id: String,
    pub handle: Option<String>,
    pub role: AgentRole,
    pub action: BounceAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(rename_all = "snake_case")]
pub enum ResumeMode {
    Native,
    ContextReplay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRole {
    #[default]
    Peer,
    Steward,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(rename_all = "snake_case")]
pub enum ModelSwitchMode {
    InPlace,
    Resumed,
    DeferredOnWake,
    Handoff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CwdSwitchMode {
    Unchanged,
    DeferredOnWake,
    DeferredAfterTurn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplUpgradeAction {
    Upgrade,
    Restore,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReplUpgradePlan {
    Unavailable {
        reason: String,
    },
    Ready {
        /// Opaque identifier for the exact plan shown to the user.
        revision: String,
        action: ReplUpgradeAction,
        summary: String,
        warnings: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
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
#[serde(rename_all = "snake_case")]
pub enum ContextUsageSource {
    /// The harness reported the tokens occupying its active context window.
    Exact,
    /// The harness estimated occupancy (e.g. trailing messages since its last usage report).
    Estimated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
pub struct SessionPreview {
    pub session_id: String,
    pub call_id: String,
    pub revision: u64,
    pub view: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(rename_all = "camelCase")]
pub struct SearchMessageHit {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_name: Option<String>,
    pub seq: u64,
    pub from_handle: String,
    pub snippet: String,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplCheckpointEntry {
    pub language: String,
    pub sid: String,
    pub tier: String,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
    pub last_used_at_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplCheckpointStats {
    pub active_count: u64,
    pub hibernated_count: u64,
    pub stopped_count: u64,
    pub standalone_count: u64,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
    pub max_bytes: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub top_largest: Vec<ReplCheckpointEntry>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriverSessionStorageStats {
    pub active_files: u64,
    pub active_bytes: u64,
    pub stopped_files: u64,
    pub stopped_bytes: u64,
    pub orphan_files: u64,
    pub orphan_bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageStatusSummary {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<String>,
    pub db_bytes: u64,
    #[serde(default)]
    pub db_live_bytes: u64,
    #[serde(default)]
    pub db_freelist_bytes: u64,
    pub blobs_bytes: u64,
    #[serde(default)]
    pub checkpoints_bytes: u64,
    pub driver_sessions_bytes: u64,
    pub total_bytes: u64,
    pub max_total_bytes: u64,
    pub channel_count: u64,
    pub open_channel_count: u64,
    pub closed_channel_count: u64,
    pub pinned_channel_count: u64,
    pub message_count: u64,
    pub session_count: u64,
    pub blob_count: u64,
    #[serde(default)]
    pub repl_checkpoints: ReplCheckpointStats,
    #[serde(default)]
    pub driver_sessions: DriverSessionStorageStats,
    #[serde(default)]
    pub reclaimable_bytes: u64,
    #[serde(default)]
    pub repl_restarts: ReplRestartTotals,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageGcReport {
    pub dry_run: bool,
    pub expired_blobs: usize,
    pub expired_closed_rooms: usize,
    #[serde(default)]
    pub expired_ephemeral_rooms: usize,
    #[serde(default)]
    pub pruned_stopped_sessions: usize,
    #[serde(default)]
    pub pruned_checkpoints: usize,
    pub budget_evicted_blobs: usize,
    pub budget_evicted_rooms: usize,
    pub orphan_files_removed: usize,
    #[serde(default)]
    pub orphan_driver_session_files: usize,
    #[serde(default)]
    pub orphan_checkpoint_files: usize,
    #[serde(default)]
    pub freelist_reclaimed_bytes: u64,
    pub freed_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(rename_all = "camelCase")]
pub struct SessionTurn {
    pub seq: u64,
    pub role: String,
    pub text: String,
    pub timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<TurnMetrics>,
}

/// Explicit registration and override targets. Workbench built-ins come from SessionStart only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillScope {
    Workspace(String),
    Room(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SkillOrigin {
    Room,
    Workspace,
    Workbench,
    SharedGlobal,
    SharedRepo,
    HarnessLocal { driver: String },
}

impl SkillOrigin {
    pub fn default_enabled(&self) -> bool {
        !matches!(self, Self::HarnessLocal { .. })
    }

    pub fn label(&self) -> String {
        match self {
            Self::Room => "room".into(),
            Self::Workspace => "workspace".into(),
            Self::Workbench => "workbench".into(),
            Self::SharedGlobal => "shared_global".into(),
            Self::SharedRepo => "shared_repo".into(),
            Self::HarnessLocal { driver } => format!("harness_local:{driver}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillDeliveryMode {
    /// Explicitly staged by Cant via validated snapshot (e.g. Pi `--skill`).
    StagedExact,
    /// Expected native auto-discovery by that harness (not verified against driver config).
    NativeAssumed,
    /// Advertised in `[room skills]` launch index and readable via `(skills/read)`.
    BridgedIndex,
    /// Disabled or conflicting in Cant, but harness may still auto-load its own dir;
    /// marked disabled in launch prompt.
    PromptSuppressed,
    /// Excluded from this driver (e.g. not bridged or suppressed via Pi `--no-skills`).
    Disabled,
    /// Harness-local skill belonging to another driver and not opted in.
    Inactive,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriverSkillDelivery {
    pub driver: String,
    pub mode: SkillDeliveryMode,
}

/// Maximum byte length of a single skill document (`SKILL.md`).
pub const MAX_SKILL_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum SkillRequest {
    Add {
        scope: SkillScope,
        markdown: String,
    },
    Remove {
        scope: SkillScope,
        name: String,
    },
    List {
        scope: SkillScope,
        cwd: String,
    },
    /// Read a single skill document on demand without leaking bodies into `SkillCatalogEntry`.
    Read {
        scope: SkillScope,
        name: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<String>,
    },
    SetEnabled {
        scope: SkillScope,
        name: String,
        #[serde(default)]
        enabled: Option<bool>,
    },
}

/// One row per distinct document, including withheld conflicts. Never its body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillCatalogEntry {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub digest: String,
    pub origin: SkillOrigin,
    pub sources: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub conflict: bool,
    pub default_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_override: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_override: Option<bool>,
    pub effective_enabled: bool,
    pub delivery: Vec<DriverSkillDelivery>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonRequest {
    MountPrelude {
        name: String,
        #[serde(default = "default_language")]
        language: String,
        #[serde(default)]
        preview_kinds: Vec<String>,
        source: String,
        #[serde(default)]
        exports: Vec<PreludeExport>,
    },
    ListPreludes,
    UnmountPrelude {
        name: String,
    },
    Skills {
        session_id: String,
        request: SkillRequest,
    },
    Ping,
    Status,
    Repl {
        key: WorkspaceKey,
        request: ReplRequest,
    },
    /// A distinct request so older daemons cannot silently execute it unscoped.
    ReplRoomV1 {
        key: WorkspaceKey,
        request: ReplRequest,
        route: ReplRoomRoute,
    },
    /// A managed process must never fall back to unscoped dispatch on an older daemon.
    ReplManagedV1 {
        key: WorkspaceKey,
        launch: ReplLaunchId,
        request: ReplRequest,
    },
    /// Same-connection preflight for agy's auxiliary MCP requests, not a REPL admission.
    CheckAgyLaunchV1 {
        session_id: String,
        cwd: String,
        launch: ReplLaunchId,
    },
    /// Same-stream preflight only for managed PsychoScript MCP auxiliary requests.
    CheckManagedLaunchV1 {
        driver: String,
        session_id: String,
        cwd: String,
        launch: ReplLaunchId,
    },
    /// Use the selected live workspace's policy without creating a new workspace.
    ReplAttached {
        key: WorkspaceKey,
        request: ReplRequest,
        workspace_id: String,
    },
    ListWorkspaces,
    ToolInfo {
        #[serde(default = "default_language")]
        language: String,
        #[serde(default)]
        disabled_namespaces: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    ListJobs {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    JobTail {
        id: String,
        #[serde(default = "default_tail_bytes")]
        max_bytes: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    StartScriptJob {
        session_id: String,
        cwd: String,
        script: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(default = "default_notify_mode")]
        notify: String,
    },
    CancelJob {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    DismissNotice {
        session_id: String,
        job_id: String,
    },
    DrainNotices {
        session_id: String,
        #[serde(default)]
        include_passive: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        harness: Option<HarnessKind>,
    },
    ListPeers {
        #[serde(default)]
        include_stale: bool,
    },
    ListChannels {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default)]
        include_closed: bool,
    },
    Conversation {
        session_id: String,
        handle: String,
        request: crate::conversation::Request,
    },
    ChannelRead {
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default = "default_channel_read_limit")]
        limit: usize,
    },
    /// Local administration only: forget one absent member by exact IDs.
    ChannelForget {
        channel_id: String,
        member_id: String,
    },
    ChannelSend {
        target: String,
        /// After ChannelSent, keep this socket open for sequential InvokeCapability calls
        /// from one live reply turn. Answer each with its matching AdapterResult.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reply_capabilities: Vec<ExternalCapabilitySpec>,
        body: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    /// Create only. A separate request ensures older daemons cannot silently open public rooms.
    ChannelOpenPrivate {
        session_id: String,
        handle: String,
        cwd: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        prompts: RoomPrompts,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group: Option<String>,
        /// Omission preserves the legacy cwd mount; an explicit [] mounts nothing.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspaces: Option<Vec<ChannelWorkspace>>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ephemeral: bool,
    },
    ChannelOpen {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        topic: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        workspaces: Vec<ChannelWorkspace>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompts: Option<RoomPrompts>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        ephemeral: bool,
    },
    ChannelSetPrompts {
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompts: Option<RoomPrompts>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    ChannelAddWorkspace {
        channel: String,
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    ChannelRemoveWorkspace {
        channel: String,
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    ChannelSetWorkspaces {
        channel_id: String,
        workspaces: Vec<ChannelWorkspaceInput>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_workspaces_rev: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    /// Local workbench only. Review the exact writers eligible for refresh.
    ChannelBouncePreview {
        channel_id: String,
    },
    /// Register the workbench snapshot and renew only the reviewed idle writers.
    ChannelBounce {
        channel_id: String,
        revision: String,
        documents: Vec<String>,
    },
    /// Local workbench only. Refresh an open room's workbench skill snapshot without starting a session.
    ChannelSetWorkbenchSkills {
        channel_id: String,
        documents: Vec<String>,
    },
    /// Patch an open room. Omitted fields are unchanged; an empty topic clears it.
    ChannelUpdate {
        channel: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_group_patch"
        )]
        group: Option<Option<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        topic: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        visibility: Option<ChannelVisibility>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pinned: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        hub: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ephemeral: Option<bool>,
    },
    ChannelClose {
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    ChannelPin {
        channel: String,
        pinned: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    /// Local workbench only. Never resolve names or implicitly archive an active room.
    ChannelDelete {
        session_id: String,
        channel_id: String,
        expected_name: String,
        archived_at: u64,
    },
    /// Local workbench only. Immediately discard an ephemeral channel and its sessions.
    /// Never resolves name aliases or deletes non-ephemeral rooms.
    ChannelDeleteEphemeral {
        session_id: String,
        channel_id: String,
    },
    /// Local workbench only. Never resolve names or reset archived/closed rooms.
    ChannelReset {
        session_id: String,
        channel_id: String,
    },
    /// Like ChannelReset, but retain one exact shared `room/<name>` value if present.
    /// A distinct request so older daemons cannot silently discard the value.
    ChannelResetKeeping {
        session_id: String,
        channel_id: String,
        keep_key: String,
    },
    ChannelArchive {
        channel: String,
        archived: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    SearchMessages {
        query: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    StorageStatus,
    StorageGc {
        #[serde(default)]
        dry_run: bool,
    },
    SessionStart {
        driver: String,
        cwd: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_prompt: Option<String>,
        #[serde(default)]
        role: AgentRole,
        /// Trusted workbench snapshot for this room. Omit to reuse, send [] to clear.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workbench_skills: Option<Vec<String>>,
    },
    SessionStartPooled {
        workspace: crate::pool::WorkspaceOptions,
        driver: String,
        cwd: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        handle: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_prompt: Option<String>,
        #[serde(default)]
        role: AgentRole,
        /// Trusted workbench snapshot for this room. Omit to reuse, send [] to clear.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workbench_skills: Option<Vec<String>>,
    },
    WorkspacePool {
        request: crate::pool::PoolRequest,
    },
    SessionPrompt {
        session_id: String,
        prompt: String,
    },
    SessionPermissionRespond {
        session_id: String,
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        option_id: Option<String>,
    },
    SessionCancel {
        session_id: String,
    },
    SessionRename {
        session_id: String,
        handle: String,
    },
    SessionSetModel {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        driver: Option<String>,
        model: String,
        /// Explicit trapdoor: bypasses catalog validation while still requiring a valid driver and non-empty model.
        #[serde(default)]
        force: bool,
    },
    SessionSetCwd {
        session_id: String,
        cwd: String,
    },
    SessionReset {
        session_id: String,
    },
    SessionReplUpgradePreview {
        channel_id: String,
        session_id: String,
    },
    /// Apply the confirmed plan. On error, preview again rather than retrying.
    SessionReplUpgradeApply {
        channel_id: String,
        session_id: String,
        action: ReplUpgradeAction,
        revision: String,
    },
    ModelsList {
        #[serde(default)]
        refresh: bool,
    },
    SessionStop {
        session_id: String,
    },
    SessionRemove {
        session_id: String,
    },
    SessionResume {
        session_id: String,
        #[serde(default)]
        retry_interrupted: bool,
    },
    ListSessions,
    SessionHistory {
        session_id: String,
    },
    SessionActivities {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    /// Local Kea client identity and exact open room ID (not a room alias).
    SessionPreviews {
        session_id: String,
        channel_id: String,
    },
    RoomDocument {
        channel_id: String,
        session_id: String,
        request: DocumentRequest,
    },
    /// Local Kea only: invoke a pinned shared function, never client-supplied source.
    RoomCompute {
        channel_id: String,
        session_id: String,
        key: String,
        revision: u64,
        state: Value,
    },
    /// Distinct RPC so an older daemon cannot silently omit the requested input.
    RoomComputeData {
        channel_id: String,
        session_id: String,
        key: String,
        revision: u64,
        state: Value,
        data: String,
    },
    RoomEnvSnapshot {
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    RoomEnvSet {
        channel: String,
        name: String,
        value: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        doc: Option<String>,
        #[serde(default = "default_true")]
        shared: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },
    /// Distinct RPC so an older daemon cannot silently perform an unconditional write.
    RoomEnvCompareAndSet {
        channel: String,
        name: String,
        value: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        doc: Option<String>,
        #[serde(default)]
        shared: bool,
        /// Missing or null requires absence. Otherwise match the exact positive binding
        /// revision, not the room revision. Zero is invalid.
        #[serde(default)]
        expected_rev: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
    },

    /// Attach a persistent bidirectional harness adapter (e.g. Pi) for reverse-RPC capabilities & workers.
    AttachAdapter {
        /// Request the daemon-wide early rotation callback on this connection.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        rotation_policy_v1: bool,
        #[serde(default)]
        private_room_aware: bool,
        adapter_id: String,
        session_id: String,
        #[serde(default)]
        scope: AdapterScope,
        #[serde(default)]
        capabilities: Vec<ExternalCapabilitySpec>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker_driver: Option<String>,
    },
    /// A single interactive launch's session-scoped capabilities, never a worker.
    AttachManagedV1 {
        session_id: String,
        launch: ReplLaunchId,
        adapter_id: String,
        scope: AdapterScope,
        private_room_aware: bool,
        capabilities: Vec<ExternalCapabilitySpec>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker_driver: Option<String>,
    },
    /// Replace the entire managed list. Revisions start at one on each connection.
    UpdateManagedCapabilitiesV1 {
        revision: u64,
        capabilities: Vec<ExternalCapabilitySpec>,
    },
    /// Update the attached adapter's live external capability list (e.g. when MCP servers connect/disconnect).
    UpdateCapabilities {
        capabilities: Vec<ExternalCapabilitySpec>,
    },

    RequestDaemonRestart {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drain_timeout_secs: Option<u64>,
    },
    /// Trusted local control socket only. No channel selects the default alone.
    BackendSettings {
        channel_id: Option<String>,
    },
    SetBackend {
        channel_id: Option<String>,
        revision: String,
        change: BackendChange,
    },
    /// Persist a new default REPL guest language in `config.json` and optionally
    /// schedule a graceful daemon restart to adopt it.
    SetGuestLanguage {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        language: String,
        #[serde(default)]
        restart: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        drain_timeout_secs: Option<u64>,
    },
    ClientSignal {
        session_id: String,
        target: String,
        kind: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    DrainShutdown {
        drain_ms: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        restart: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        force: bool,
    },
    Shutdown,
}

fn default_tail_bytes() -> usize {
    16 * 1024
}

fn default_channel_read_limit() -> usize {
    50
}

fn default_notify_mode() -> String {
    "active".into()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
#[serde(rename_all = "camelCase")]
pub struct DaemonStatusSnapshot {
    pub version: String,
    pub pid: u32,
    pub workspaces: Vec<WorkspaceSummary>,
    #[serde(default)]
    pub repl_restarts: ReplRestartTotals,
    /// Configured global context auto-rotation threshold percent (`None` = disabled).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_rotate_percent: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobSummary {
    pub id: String,
    pub kind: String,
    pub name: String,
    pub session_id: String,
    pub status: String,
    pub elapsed_ms: u64,
    /// Wall-clock Unix milliseconds; `elapsed_ms` remains monotonic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at_ms: Option<u64>,
    /// Captured on the terminal transition, absent while running or on legacy hosts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompletionNotice {
    pub job_id: String,
    pub kind: String,
    pub name: String,
    pub status: String,
    pub notify: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Janet expression that reads the full log, e.g. `(jobs/tail "<id>")`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_hint: Option<String>,
    /// Short VCS revision of the job's cwd at start, when cheaply available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum DaemonEvent {
    ClientSignal {
        target: String,
        kind: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel_id: Option<String>,
        from_session_id: String,
        from_handle: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    WorkspacePoolUpdated {
        snapshot: crate::pool::PoolSnapshot,
    },
    JobUpdated {
        job: JobSummary,
    },
    JobOutput {
        id: String,
        chunk: String,
    },
    JobCompleted {
        notice: CompletionNotice,
    },
    ChannelMessage {
        notice: ChannelNotice,
    },
    ChannelUpdated {
        channel: ChannelSummary,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_message: Option<ChannelMessage>,
    },
    ChannelDeleted {
        channel_id: String,
    },
    ChannelReset {
        channel: ChannelSummary,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pruned_session_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reset_sessions: Vec<SessionSummary>,
    },
    RoomEnvUpdated {
        channel_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel_name: Option<String>,
        rev: u64,
        change: Box<RoomEnvChange>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding: Option<Box<RoomBinding>>,
    },
    RoomWatchTriggered {
        channel_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel_name: Option<String>,
        watch_id: String,
        change: Box<RoomEnvChange>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
    },
    SessionUpdated {
        session: SessionSummary,
    },
    SessionRemoved {
        session_id: String,
    },
    SessionReset {
        session: SessionSummary,
    },
    SessionDelta {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply_position: Option<ReplyPosition>,
        session_id: String,
        text: String,
    },
    SessionActivity {
        session_id: String,
        summary: String,
        active: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tool_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        language: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::display::optional"
        )]
        display: Option<crate::display::Display>,
    },
    SessionPermissionRequested {
        request: PermissionRequest,
    },
    SessionPermissionResolved {
        session_id: String,
        request_id: String,
    },
    SessionTurnCompleted {
        session_id: String,
        metrics: TurnMetrics,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
#[serde(rename_all = "camelCase")]
pub struct RejectedCapability {
    pub tool_name: String,
    pub api_path: Vec<String>,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainPhase {
    Queued,
    Initializing,
    Running,
    Finalizing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainSession {
    pub session_id: String,
    pub channel_id: Option<String>,
    pub handle: Option<String>,
    pub phase: DrainPhase,
    pub turn_seq: Option<u64>,
    pub pending_permissions: usize,
    pub queued: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonResponse {
    RestartScheduled {
        already_scheduled: bool,
        active_turns: usize,
    },
    BackendSettings {
        settings: BackendSettings,
    },
    GuestLanguageSet {
        language: String,
        previous: String,
        restart_scheduled: bool,
        active_turns: usize,
    },
    ClientSignaled {
        target: String,
        kind: String,
    },
    PreludeMounted {
        name: String,
        sha256: String,
        updated: bool,
    },
    Preludes {
        preludes: Vec<MountedPrelude>,
    },
    Draining {
        remaining_ms: u64,
        total: usize,
        sessions: Vec<DrainSession>,
        queued: usize,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        supervised: bool,
    },
    WorkspacePool {
        reply: crate::pool::PoolReply,
    },
    ChannelDeleted {
        channel_id: String,
    },
    ChannelReset {
        channel: ChannelSummary,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pruned_session_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reset_sessions: Vec<SessionSummary>,
    },
    SkillCatalog {
        entries: Vec<SkillCatalogEntry>,
    },
    /// On-demand full skill document returned by `SkillRequest::Read`.
    /// `editable` is `true` for non-conflicted scoped DB skills (`Room`/`Workspace`) and
    /// non-conflicted writable local disk skills; `false` for embedded `Workbench` built-ins,
    /// read-only disk files, or conflicted catalog entries.
    SkillDocument {
        name: String,
        origin: SkillOrigin,
        digest: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<String>,
        markdown: String,
        editable: bool,
    },
    Pong {
        version: String,
        pid: u32,
        languages: Vec<String>,
        drivers: Vec<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        supervised: bool,
    },
    Status {
        status: DaemonStatusSnapshot,
    },
    Repl(ReplToolResponse),
    Workspaces {
        workspaces: Vec<WorkspaceSummary>,
    },
    Jobs {
        jobs: Vec<JobSummary>,
    },
    ScriptJobStarted {
        job: JobSummary,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pid: Option<u32>,
    },
    JobTail {
        id: String,
        kind: String,
        status: String,
        output: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<JobSummary>,
    },
    Notices {
        notices: Vec<CompletionNotice>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        channel_messages: Vec<ChannelNotice>,
    },
    Peers {
        peers: Vec<PeerSummary>,
    },
    Channels {
        channels: Vec<ChannelSummary>,
    },
    Conversation {
        response: crate::conversation::Response,
    },
    ChannelMessages {
        channel: ChannelSummary,
        messages: Vec<ChannelMessage>,
    },
    ChannelSent {
        channel_id: String,
        message: ChannelMessage,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        deliveries: Vec<DeliveryReport>,
    },
    ChannelOpened {
        channel: ChannelSummary,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<ChannelMessage>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        deliveries: Vec<DeliveryReport>,
    },
    ChannelBouncePlan {
        channel_id: String,
        revision: String,
        agents: Vec<BounceAgent>,
    },
    ChannelBounced {
        channel_id: String,
        agents: Vec<BounceAgent>,
    },
    ChannelUpdatedResp {
        channel: ChannelSummary,
    },
    RoomDocument {
        channel_id: String,
        reply: DocumentReply,
    },
    RoomCompute {
        channel_id: String,
        key: String,
        revision: u64,
        value: Value,
    },
    RoomComputeData {
        channel_id: String,
        key: String,
        revision: u64,
        value: Value,
        data: RoomBindingRevision,
    },
    RoomEnv {
        snapshot: RoomEnvSnapshot,
    },
    SessionStarted {
        session: SessionSummary,
    },
    SessionActivities {
        session_id: String,
        activities: Vec<SessionActivityRecord>,
    },
    SessionPreviews {
        channel_id: String,
        entries: Vec<SessionPreview>,
    },
    SearchResults {
        hits: Vec<SearchMessageHit>,
    },
    StorageStatus {
        status: StorageStatusSummary,
    },
    StorageGc {
        report: StorageGcReport,
    },
    SessionRenamed {
        session: SessionSummary,
    },
    SessionModelSet {
        session: SessionSummary,
        mode: ModelSwitchMode,
    },
    SessionCwdSet {
        session: SessionSummary,
        mode: CwdSwitchMode,
    },
    SessionReset {
        session: SessionSummary,
    },
    SessionReplUpgradePlan {
        channel_id: String,
        session_id: String,
        plan: ReplUpgradePlan,
    },
    SessionReplUpgraded {
        channel_id: String,
        session_id: String,
        action: ReplUpgradeAction,
        summary: String,
    },
    ModelsList {
        models: Vec<CatalogModel>,
    },
    Sessions {
        sessions: Vec<SessionSummary>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pending_permissions: Vec<PermissionRequest>,
    },
    SessionHistoryResp {
        session: SessionSummary,
        turns: Vec<SessionTurn>,
    },
    ToolInfo {
        name: String,
        description: String,
        input_schema: Value,
    },
    AdapterAttached {
        /// Present only if this connection owns the callback.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        rotation_policy_v1: bool,
        adapter_id: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        rejected_capabilities: Vec<RejectedCapability>,
    },
    /// The entire managed capability batch was accepted on this connection.
    ManagedCapabilitiesUpdated {
        revision: u64,
    },
    Ok,
    Error {
        message: String,
    },
}

/// Protocol v2 version constant advertised by `GET /v2/health`.
pub const PROTOCOL_V2: u8 = 2;

impl DaemonRequest {
    /// Requests whose lifecycle is bound to a persistent `/v2/ws` connection and
    /// therefore rejected on stateless `POST /v2/rpc`.
    pub fn is_ws_only(&self) -> bool {
        match self {
            Self::AttachAdapter { .. }
            | Self::AttachManagedV1 { .. }
            | Self::UpdateCapabilities { .. }
            | Self::UpdateManagedCapabilitiesV1 { .. } => true,
            Self::ChannelSend {
                reply_capabilities, ..
            } => !reply_capabilities.is_empty(),
            _ => false,
        }
    }
}

impl DaemonEvent {
    /// Ephemeral high-frequency streaming events omit `seq` and are never stored
    /// in the durable replay ring so token streaming cannot evict state events.
    pub fn is_ephemeral(&self) -> bool {
        matches!(self, Self::SessionDelta { .. } | Self::JobOutput { .. })
    }
}

/// Response body returned by `GET /v2/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub protocol: u8,
    pub version: String,
    pub pid: u32,
    #[serde(default)]
    pub supervised: bool,
    pub languages: Vec<String>,
    pub drivers: Vec<String>,
    pub epoch: String,
    pub earliest_seq: u64,
    pub latest_seq: u64,
}

/// Reason a client must re-fetch snapshots before resuming live tailing on `/v2/ws`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResyncReason {
    EpochChanged,
    CursorEvicted,
    CursorAhead,
}

/// Client → Server UTF-8 JSON Text frames on `GET /v2/ws`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum WsClientFrame {
    Sync {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default = "default_true")]
        include_channels: bool,
        #[serde(default)]
        include_channel_updates: bool,
        #[serde(default)]
        include_workspace_pool: bool,
        #[serde(default = "default_true")]
        include_output: bool,
    },
    Request {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
        request: DaemonRequest,
    },
    AdapterResult {
        call_id: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    AdapterWorkerProgress {
        call_id: String,
        chunk: String,
    },
}

/// Server → Client UTF-8 JSON Text frames on `GET /v2/ws`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum WsServerFrame {
    Response {
        id: String,
        response: DaemonResponse,
    },
    Event {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        event: DaemonEvent,
    },
    ResyncRequired {
        epoch: String,
        earliest_seq: u64,
        latest_seq: u64,
        reason: ResyncReason,
    },
    Synced {
        epoch: String,
        seq: u64,
    },
    InvokeCapability {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller_session_id: Option<String>,
        call_id: String,
        tool_name: String,
        args: Value,
    },
    RunWorker {
        call_id: String,
        spec: ExternalWorkerSpec,
    },
    CancelWorker {
        call_id: String,
    },
    RotationPolicyV1 {
        call_id: String,
        session_id: String,
        channel_id: String,
        driver: String,
        used_tokens: u64,
        effective_window: u64,
        threshold: u8,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::{collect_forwarded_env, JobSummary, PermissionRequest};

    #[test]
    fn managed_adapter_requires_explicit_launch_scope_and_versioned_updates() {
        use super::{DaemonRequest, DaemonResponse};
        use serde_json::json;

        let attach = json!({
            "type":"attach_managed_v1", "session_id":"visitor", "launch":"demo-launch",
            "adapter_id":"demo", "scope":"session", "private_room_aware":true, "capabilities":[]
        });
        for field in ["launch", "scope", "capabilities"] {
            let mut incomplete = attach.clone();
            incomplete.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<DaemonRequest>(incomplete).is_err());
        }
        let mut update = json!({"type":"update_managed_capabilities_v1", "capabilities":[]});
        assert!(serde_json::from_value::<DaemonRequest>(update.clone()).is_err());
        update["revision"] = json!(1);
        for wire in [attach, update] {
            let req: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
            assert!(!format!("{req:?}").contains("demo-launch"));
            assert_eq!(serde_json::to_value(req).unwrap(), wire);
        }
        let ack = json!({"type":"managed_capabilities_updated", "revision":1});
        let reply: DaemonResponse = serde_json::from_value(ack.clone()).unwrap();
        assert!(matches!(
            reply,
            DaemonResponse::ManagedCapabilitiesUpdated { revision: 1 }
        ));
        assert_eq!(serde_json::to_value(reply).unwrap(), ack);
    }

    #[test]
    fn repl_managed_v1_requires_a_launch_and_cannot_decode_as_legacy() {
        use super::{DaemonRequest, ReplLaunchId};
        use serde_json::json;

        #[derive(serde::Deserialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        enum Legacy {
            #[serde(rename = "repl")]
            Plain,
            ReplRoomV1,
            ReplAttached,
        }

        let mut wire = json!({
            "type": "repl_managed_v1", "request": {"op": "close"},
            "key": {"sessionId": "visitor", "cwd": "/workspace/demo", "language": "janet", "workerDriver": "pi"}
        });
        assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
        wire["launch"] = json!(null);
        assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
        wire["launch"] = json!("demo-launch");
        let req: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert!(
            matches!(&req, DaemonRequest::ReplManagedV1 { launch: ReplLaunchId(id), .. } if id == "demo-launch")
        );
        assert!(!format!("{req:?}").contains("demo-launch"));
        assert_eq!(serde_json::to_value(req).unwrap(), wire);
        assert!(serde_json::from_value::<Legacy>(wire.clone()).is_err());

        for mut old in [
            json!({"type":"repl"}),
            json!({"type":"repl_attached", "workspace_id":"live"}),
            json!({"type":"repl_room_v1", "route":{"channelId":"ch-1", "epoch":"generation"}}),
        ] {
            old["request"] = wire["request"].clone();
            old["key"] = wire["key"].clone();
            let req: DaemonRequest = serde_json::from_value(old.clone()).unwrap();
            assert_eq!(serde_json::to_value(req).unwrap(), old);
            serde_json::from_value::<Legacy>(old).unwrap();
        }
    }

    #[test]
    fn repl_completion_names_are_optional() {
        use super::ReplToolResponse;
        use serde_json::json;

        let legacy = json!({
            "text": "ok", "isError": false, "workspaceId": "demo", "generation": 1,
            "submissionId": 1, "status": "ok"
        });
        let mut reply: ReplToolResponse = serde_json::from_value(legacy.clone()).unwrap();
        assert!(reply.completion_names.is_empty());
        assert_eq!(serde_json::to_value(&reply).unwrap(), legacy);
        reply.completion_names.push("tools/demo/read".into());
        let wire = serde_json::to_value(reply).unwrap();
        assert_eq!(wire["completionNames"], json!(["tools/demo/read"]));
    }

    #[test]
    fn repl_room_v1_requires_a_route_but_old_summaries_still_decode() {
        use super::{ChannelSummary, DaemonRequest};
        use serde_json::json;

        let legacy = json!({
            "id": "ch-1", "kind": "room", "closed": false, "members": [],
            "memberIds": [], "messageCount": 0, "unread": 0
        });
        let channel: ChannelSummary = serde_json::from_value(legacy.clone()).unwrap();
        assert!(channel.repl_route_epoch.is_none());
        assert!(serde_json::to_value(channel)
            .unwrap()
            .get("replRouteEpoch")
            .is_none());
        let mut wire = json!({
            "type": "repl_room_v1", "request": {"op": "reset"},
            "key": {"sessionId": "visitor", "cwd": "/workspace/demo", "language": "janet", "workerDriver": "pi"}
        });
        assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
        wire["route"] = json!({"channelId":"ch-1"});
        assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
        // A bad observation must revoke the route, not hide the entire update.
        // The same malformed value in a dispatch request remains an error.
        for bad in [json!(null), json!(false), json!(7), json!({}), json!(["x"])] {
            let mut updated = legacy.clone();
            updated["replRouteEpoch"] = bad.clone();
            updated["closed"] = json!(true);
            let channel: ChannelSummary = serde_json::from_value(updated).unwrap();
            assert!(channel.closed);
            assert!(channel.repl_route_epoch.is_none());
            wire["route"]["epoch"] = bad;
            assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
        }
        let mut published = legacy;
        published["replRouteEpoch"] = json!("generation");
        let channel: ChannelSummary = serde_json::from_value(published).unwrap();
        wire["route"]["epoch"] = json!(channel.repl_route_epoch.unwrap());
        let req: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(req).unwrap(), wire);
    }

    #[test]
    fn channel_reset_keeping_is_a_distinct_request_with_a_required_key() {
        use super::DaemonRequest;
        use serde_json::json;

        let mut wire = json!({"type":"channel_reset", "session_id":"local", "channel_id":"ch-1"});
        let reset: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(reset).unwrap(), wire);
        wire["type"] = json!("channel_reset_keeping");
        assert!(serde_json::from_value::<DaemonRequest>(wire.clone()).is_err());
        wire["keep_key"] = json!("room/outline");
        let keeping: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(keeping).unwrap(), wire);
    }

    #[test]
    fn steward_controls_round_trip_with_and_without_optional_fields() {
        use super::{DaemonRequest, DaemonResponse};
        use serde_json::json;
        for wire in [
            json!({"type":"request_daemon_restart","session_id":"s"}),
            json!({"type":"request_daemon_restart","session_id":"s","reason":"update","drain_timeout_secs":8}),
            json!({"type":"client_signal","session_id":"s","target":"web","kind":"refresh"}),
            json!({"type":"client_signal","session_id":"s","target":"web","kind":"refresh","reason":"update"}),
        ] {
            let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        }
        for wire in [
            json!({"type":"restart_scheduled","already_scheduled":false,"active_turns":2}),
            json!({"type":"client_signaled","target":"web","kind":"refresh"}),
        ] {
            let parsed: DaemonResponse = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        }
        for wire in [
            json!({"kind":"event","seq":1,"event":{"event":"client_signal","target":"web","kind":"refresh","from_session_id":"s","from_handle":"lead"}}),
            json!({"kind":"event","seq":2,"event":{"event":"client_signal","target":"web","kind":"refresh","from_session_id":"s","from_handle":"lead","channel_id":"ch-1","reason":"update"}}),
        ] {
            let parsed: super::WsServerFrame = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        }
    }

    #[test]
    fn room_hub_and_message_origin_are_backward_compatible() {
        use super::{ChannelMessage, ChannelSummary, DaemonRequest};
        use serde_json::json;

        let mut room: ChannelSummary = serde_json::from_value(json!({
            "id":"ch-1", "kind":"room", "closed":false, "members":[], "memberIds":[],
            "messageCount":0, "unread":0
        }))
        .unwrap();
        assert!(!room.hub);
        room.hub = true;
        let wire = serde_json::to_value(room).unwrap();
        assert_eq!(wire["hub"], true);
        assert!(serde_json::from_value::<ChannelSummary>(wire).unwrap().hub);

        for hub in [None, Some(false), Some(true)] {
            let mut patch = json!({"type":"channel_update", "channel":"ch-1"});
            if let Some(flag) = hub {
                patch["hub"] = json!(flag);
            }
            let request: DaemonRequest = serde_json::from_value(patch.clone()).unwrap();
            assert!(
                matches!(request, DaemonRequest::ChannelUpdate {hub: value, ..} if value == hub)
            );
            assert_eq!(serde_json::to_value(request).unwrap(), patch);
        }

        let mut wire = json!({"seq":1, "channelId":"ch-2", "from":"s", "fromHandle":"lead",
            "body":"hello", "timestampMs":100});
        let plain: ChannelMessage = serde_json::from_value(wire.clone()).unwrap();
        assert!(plain.origin.is_none());
        assert_eq!(serde_json::to_value(plain).unwrap(), wire);
        wire["origin"] = json!({"channelId":"ch-1", "channelName":"garden", "isHub":true});
        let post: ChannelMessage = serde_json::from_value(wire.clone()).unwrap();
        assert!(post.origin.as_ref().unwrap().is_hub);
        assert_eq!(serde_json::to_value(post).unwrap(), wire);
    }

    #[test]
    fn channel_update_distinguishes_absent_null_and_named_groups() {
        use super::DaemonRequest;
        use serde_json::json;
        for expected in [None, Some(None), Some(Some("Workbench".to_owned()))] {
            let mut wire = json!({"type":"channel_update", "channel":"ch-1", "topic":"Ideas"});
            if let Some(value) = &expected {
                wire["group"] = json!(value);
            }
            let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
            assert!(
                matches!(&parsed, DaemonRequest::ChannelUpdate {group,..} if group == &expected)
            );
            assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        }
    }

    #[test]
    fn room_env_compare_and_set_has_a_distinct_wire_tag_and_defaults_to_absent() {
        use super::DaemonRequest;
        use serde_json::json;

        let mut wire = json!({"type":"room_env_compare_and_set", "channel":"ch-1",
            "name":"room/notes", "value":["draft"]});
        let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert!(matches!(
            parsed,
            DaemonRequest::RoomEnvCompareAndSet {
                expected_rev: None,
                shared: false,
                ..
            }
        ));

        wire["expected_rev"] = json!(4);
        wire["shared"] = json!(true);
        let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    }

    #[test]
    fn room_document_wire_uses_nested_action_and_result() {
        use super::{DaemonRequest, DaemonResponse};
        use serde_json::json;

        let request = json!({"type":"room_document", "channel_id":"ch-1", "session_id":"kea-demo",
            "request":{"action":"restore", "id":"map", "expected":3, "from":1}});
        let parsed: DaemonRequest = serde_json::from_value(request.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), request);

        let reply = json!({"type":"room_document", "channel_id":"ch-1",
            "reply":{"result":"saved", "meta":{"id":"map", "title":"Map", "revision":4,
                "author":"agent", "restored_from":1}}});
        let parsed: DaemonResponse = serde_json::from_value(reply.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), reply);
    }

    #[test]
    fn session_previews_wire_is_snake_case_and_view_only() {
        use super::{DaemonRequest, DaemonResponse, SessionPreview};
        use serde_json::json;

        let request = DaemonRequest::SessionPreviews {
            session_id: "kea-demo".into(),
            channel_id: "ch-1".into(),
        };
        assert_eq!(
            serde_json::to_value(request).unwrap(),
            json!({"type":"session_previews","session_id":"kea-demo","channel_id":"ch-1"})
        );
        let view = json!({"kind":"demo.card/v1","type":"text","text":"Hello"});
        let response = DaemonResponse::SessionPreviews {
            channel_id: "ch-1".into(),
            entries: vec![SessionPreview {
                session_id: "agent".into(),
                call_id: "repl-1".into(),
                revision: 1,
                view: view.clone(),
            }],
        };
        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({"type":"session_previews","channel_id":"ch-1","entries":[{
                "session_id":"agent","call_id":"repl-1","revision":1,"view":view
            }]})
        );
    }

    #[test]
    fn session_repl_upgrade_wire_requires_explicit_confirmation() {
        use super::{DaemonRequest, DaemonResponse};
        use serde_json::json;

        let preview = json!({"type":"session_repl_upgrade_preview", "channel_id":"ch-1", "session_id":"demo"});
        let apply = json!({"type":"session_repl_upgrade_apply", "channel_id":"ch-1", "session_id":"demo",
            "action":"upgrade", "revision":"opaque"});
        for request in [preview, apply.clone()] {
            let parsed: DaemonRequest = serde_json::from_value(request.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), request);
        }
        for field in ["action", "revision"] {
            let mut incomplete = apply.clone();
            incomplete.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<DaemonRequest>(incomplete).is_err());
        }

        for response in [
            json!({"type":"session_repl_upgrade_plan", "channel_id":"ch-1", "session_id":"demo",
                "plan":{"kind":"unavailable", "reason":"busy"}}),
            json!({"type":"session_repl_upgrade_plan", "channel_id":"ch-1", "session_id":"demo",
                "plan":{"kind":"ready", "revision":"opaque", "action":"upgrade",
                    "summary":"Switch workers", "warnings":["Definitions will be parked"]}}),
            json!({"type":"session_repl_upgraded", "channel_id":"ch-1", "session_id":"demo",
                "action":"restore", "summary":"Restored workspace"}),
        ] {
            let parsed: DaemonResponse = serde_json::from_value(response.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), response);
        }
    }

    #[test]
    fn auto_wrapper_does_not_escape_into_mcp_workspace_key() {
        for (wrapper, expected) in [
            ("", Some("")),
            ("/bin/demo", None),
            ("/bin/custom", Some("/bin/custom")),
        ] {
            let env = collect_forwarded_env([
                ("CANT_POOL_RUSTC_WRAPPER", "/bin/demo"),
                ("RUSTC_WRAPPER", wrapper),
            ]);
            assert_eq!(env.get("RUSTC_WRAPPER").map(String::as_str), expected);
        }
    }

    #[test]
    fn collect_forwarded_env_selects_cache_beaver_and_explicit_vars() {
        let env = collect_forwarded_env([
            ("CARGO_TARGET_DIR", "/cache/target"),
            ("BEAVER_WORKSPACE", "/repo/spindle"),
            ("SCCACHE_DIR", "/cache/sccache"),
            ("RUSTC_WRAPPER", "sccache"),
            (
                "CANT_FORWARD_ENV",
                "CUSTOM_TOOL_CACHE, EMPTY_VAR, CANT_REPL_LAUNCH, CANT_AGY_CWD",
            ),
            ("CANT_REPL_LAUNCH", "demo-launch"),
            ("CANT_AGY_CWD", "/workspace/demo"),
            ("CANT_SUB_LLM", "1"),
            ("CUSTOM_TOOL_CACHE", "/cache/custom"),
            ("EMPTY_VAR", ""),
            ("TERM", "xterm-256color"),
            ("SSH_AUTH_SOCK", "/tmp/agent.sock"),
        ]);
        assert_eq!(
            env.get("CARGO_TARGET_DIR").map(String::as_str),
            Some("/cache/target")
        );
        assert_eq!(
            env.get("BEAVER_WORKSPACE").map(String::as_str),
            Some("/repo/spindle")
        );
        assert_eq!(env.get(super::SUB_LLM_ENV).map(String::as_str), Some("1"));
        assert_eq!(
            env.get("SCCACHE_DIR").map(String::as_str),
            Some("/cache/sccache")
        );
        assert_eq!(
            env.get("RUSTC_WRAPPER").map(String::as_str),
            Some("sccache")
        );
        assert_eq!(
            env.get("CUSTOM_TOOL_CACHE").map(String::as_str),
            Some("/cache/custom")
        );
        assert!(!env.contains_key("EMPTY_VAR"));
        assert!(!env.contains_key("CANT_REPL_LAUNCH"));
        assert!(!env.contains_key("CANT_AGY_CWD"));
        assert!(!env.contains_key("TERM"));
        assert!(!env.contains_key("SSH_AUTH_SOCK"));
    }

    #[test]
    fn reply_position_is_optional_and_does_not_replace_the_message_cursor() {
        use super::{ChannelMessage, DaemonEvent, ReplyPosition};
        let original = serde_json::json!({"seq": 8, "channelId": "room", "from": "s",
            "fromHandle": "helper", "body": "hello", "timestampMs": 100});
        let mut msg: ChannelMessage = serde_json::from_value(original.clone()).unwrap();
        assert_eq!(serde_json::to_value(&msg).unwrap(), original);
        msg.reply_position = Some(ReplyPosition {
            after_seq: 5,
            ordinal: 2,
        });
        let row = serde_json::to_value(&msg).unwrap();
        assert_eq!(row["seq"], 8);
        assert_eq!(
            row["replyPosition"],
            serde_json::json!({"afterSeq":5,"ordinal":2})
        );
        let delta = serde_json::json!({"event":"session_delta", "session_id":"s", "text":"hello"});
        let event: DaemonEvent = serde_json::from_value(delta.clone()).unwrap();
        assert_eq!(serde_json::to_value(event).unwrap(), delta);
    }

    #[test]
    fn job_summary_cwd_roundtrip_and_backwards_compat() {
        let with_cwd = JobSummary {
            id: "bg-1".into(),
            kind: "script".into(),
            name: "cargo test".into(),
            session_id: "sess-1".into(),
            status: "running".into(),
            elapsed_ms: 42,
            started_at_ms: Some(1_700_000_000_000),
            finished_at_ms: None,
            summary: "cargo test".into(),
            cwd: Some("/workspace/demo".into()),
        };
        let json_with = serde_json::to_value(&with_cwd).unwrap();
        assert_eq!(json_with["cwd"], "/workspace/demo");
        assert_eq!(json_with["startedAtMs"], 1_700_000_000_000_u64);
        assert!(json_with.get("finishedAtMs").is_none());
        let parsed_with: JobSummary = serde_json::from_value(json_with).unwrap();
        assert_eq!(parsed_with.cwd.as_deref(), Some("/workspace/demo"));

        let without_cwd = JobSummary {
            cwd: None,
            ..with_cwd
        };
        let json_without = serde_json::to_value(&without_cwd).unwrap();
        assert!(json_without.get("cwd").is_none());
        let parsed_without: JobSummary = serde_json::from_value(json_without).unwrap();
        assert_eq!(parsed_without.cwd, None);
    }

    #[test]
    fn legacy_inbox_payloads_have_no_invented_wall_time() {
        let job: JobSummary = serde_json::from_value(serde_json::json!({
            "id":"job", "kind":"script", "name":"Check", "sessionId":"worker",
            "status":"failed", "elapsedMs":123, "summary":"Check docs"
        }))
        .unwrap();
        assert_eq!((job.started_at_ms, job.finished_at_ms), (None, None));
        let request: PermissionRequest = serde_json::from_value(serde_json::json!({
            "requestId":"permission", "sessionId":"worker", "title":"Review"
        }))
        .unwrap();
        assert_eq!(request.requested_at_ms, None);
        assert!(serde_json::to_value(request)
            .unwrap()
            .get("requestedAtMs")
            .is_none());
    }

    #[test]
    fn skill_read_and_document_wire_roundtrip_keeps_catalog_body_free() {
        use super::{
            DaemonRequest, DaemonResponse, SkillCatalogEntry, SkillOrigin, SkillRequest, SkillScope,
        };
        use serde_json::json;

        let minimal_read = json!({
            "type": "skills",
            "session_id": "owner-1",
            "request": {
                "action": "read",
                "scope": { "room": "ch-1" },
                "name": "demo-skill"
            }
        });
        let parsed_min: DaemonRequest = serde_json::from_value(minimal_read.clone()).unwrap();
        assert!(matches!(
            &parsed_min,
            DaemonRequest::Skills {
                request: SkillRequest::Read {
                    scope: SkillScope::Room(id),
                    name,
                    cwd: None,
                    digest: None,
                },
                ..
            } if id == "ch-1" && name == "demo-skill"
        ));
        assert_eq!(serde_json::to_value(&parsed_min).unwrap(), minimal_read);

        let full_read = json!({
            "type": "skills",
            "session_id": "owner-1",
            "request": {
                "action": "read",
                "scope": { "workspace": "/workspace/demo" },
                "name": "demo-skill",
                "cwd": "/workspace/demo",
                "digest": "abcd"
            }
        });
        let parsed_full: DaemonRequest = serde_json::from_value(full_read.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed_full).unwrap(), full_read);

        // Unknown fields on SkillRequest::Read are rejected (deny_unknown_fields).
        let mut unknown = full_read.clone();
        unknown["request"]["extra"] = json!(true);
        assert!(serde_json::from_value::<DaemonRequest>(unknown).is_err());

        let db_doc = json!({
            "type": "skill_document",
            "name": "demo-skill",
            "origin": { "kind": "room" },
            "digest": "0123",
            "markdown": "---\nname: demo-skill\n---\nBody.\n",
            "editable": true
        });
        let parsed_db: DaemonResponse = serde_json::from_value(db_doc.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed_db).unwrap(), db_doc);

        let disk_doc = json!({
            "type": "skill_document",
            "name": "repo-skill",
            "origin": { "kind": "shared_repo" },
            "digest": "4567",
            "path": "/workspace/demo/.agents/skills/repo-skill/SKILL.md",
            "markdown": "---\nname: repo-skill\n---\nBody.\n",
            "editable": false
        });
        let parsed_disk: DaemonResponse = serde_json::from_value(disk_doc.clone()).unwrap();
        assert_eq!(serde_json::to_value(&parsed_disk).unwrap(), disk_doc);

        // SkillCatalogEntry remains strictly body-free.
        let entry = SkillCatalogEntry {
            name: "demo-skill".into(),
            description: Some("Demo".into()),
            digest: "0123".into(),
            origin: SkillOrigin::Room,
            sources: vec!["room:ch-1".into()],
            path: None,
            conflict: false,
            default_enabled: true,
            room_override: None,
            workspace_override: None,
            effective_enabled: true,
            delivery: Vec::new(),
        };
        let entry_json = serde_json::to_value(&entry).unwrap();
        assert!(entry_json.get("markdown").is_none());
    }

    #[test]
    fn ephemeral_channel_wire_roundtrip_and_legacy_defaults() {
        use super::{ChannelSummary, DaemonRequest, StorageGcReport};
        use serde_json::json;

        // Legacy ChannelSummary without ephemeral / expiresAtMs deserializes cleanly.
        let legacy_summary: ChannelSummary = serde_json::from_value(json!({
            "id": "ch-1",
            "kind": "room",
            "closed": false,
            "members": [],
            "memberIds": [],
            "messageCount": 0,
            "unread": 0
        }))
        .unwrap();
        assert!(!legacy_summary.ephemeral);
        assert_eq!(legacy_summary.expires_at_ms, None);
        assert!(serde_json::to_value(&legacy_summary)
            .unwrap()
            .get("expiresAtMs")
            .is_none());

        // Ephemeral summary carries ephemeral=true and expiresAtMs.
        let eph_wire = json!({
            "id": "ch-2",
            "kind": "room",
            "closed": false,
            "members": [],
            "memberIds": [],
            "messageCount": 1,
            "unread": 0,
            "ephemeral": true,
            "expiresAtMs": 1_700_086_400_000_u64
        });
        let eph: ChannelSummary = serde_json::from_value(eph_wire).unwrap();
        assert!(eph.ephemeral);
        assert_eq!(eph.expires_at_ms, Some(1_700_086_400_000));
        let reencoded = serde_json::to_value(&eph).unwrap();
        assert_eq!(reencoded["ephemeral"], true);
        assert_eq!(reencoded["expiresAtMs"], 1_700_086_400_000_u64);

        // Legacy StorageGcReport without expiredEphemeralRooms defaults to 0.
        let legacy_gc: StorageGcReport = serde_json::from_value(json!({
            "dryRun": false,
            "expiredBlobs": 1,
            "expiredClosedRooms": 2,
            "budgetEvictedBlobs": 0,
            "budgetEvictedRooms": 0,
            "orphanFilesRemoved": 0,
            "freedBytes": 64
        }))
        .unwrap();
        assert_eq!(legacy_gc.expired_ephemeral_rooms, 0);
        assert_eq!(legacy_gc.pruned_stopped_sessions, 0);
        assert_eq!(legacy_gc.pruned_checkpoints, 0);
        assert_eq!(legacy_gc.orphan_driver_session_files, 0);
        assert_eq!(legacy_gc.orphan_checkpoint_files, 0);
        assert_eq!(legacy_gc.freelist_reclaimed_bytes, 0);

        let legacy_status: super::StorageStatusSummary = serde_json::from_value(json!({
            "enabled": true,
            "dbBytes": 100,
            "blobsBytes": 20,
            "driverSessionsBytes": 10,
            "totalBytes": 130,
            "maxTotalBytes": 1024,
            "channelCount": 1,
            "openChannelCount": 1,
            "closedChannelCount": 0,
            "pinnedChannelCount": 0,
            "messageCount": 2,
            "sessionCount": 1,
            "blobCount": 0
        }))
        .unwrap();
        assert_eq!(legacy_status.db_freelist_bytes, 0);
        assert_eq!(legacy_status.checkpoints_bytes, 0);
        assert_eq!(legacy_status.reclaimable_bytes, 0);
        assert!(legacy_status.repl_checkpoints.top_largest.is_empty());

        // Legacy ChannelOpen / ChannelOpenPrivate / ChannelUpdate omitting ephemeral default cleanly.
        let legacy_open: DaemonRequest = serde_json::from_value(json!({
            "type": "channel_open",
            "name": "general"
        }))
        .unwrap();
        assert!(matches!(
            legacy_open,
            DaemonRequest::ChannelOpen {
                ephemeral: false,
                ..
            }
        ));
        assert!(serde_json::to_value(&legacy_open)
            .unwrap()
            .get("ephemeral")
            .is_none());

        let eph_open: DaemonRequest = serde_json::from_value(json!({
            "type": "channel_open",
            "name": "scratch-1",
            "ephemeral": true
        }))
        .unwrap();
        assert!(matches!(
            eph_open,
            DaemonRequest::ChannelOpen {
                ephemeral: true,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&eph_open).unwrap()["ephemeral"], true);

        let eph_priv: DaemonRequest = serde_json::from_value(json!({
            "type": "channel_open_private",
            "session_id": "kea-demo",
            "handle": "demo",
            "cwd": "/workspace/demo",
            "prompts": {},
            "ephemeral": true
        }))
        .unwrap();
        assert!(matches!(
            eph_priv,
            DaemonRequest::ChannelOpenPrivate {
                ephemeral: true,
                ..
            }
        ));

        let promote: DaemonRequest = serde_json::from_value(json!({
            "type": "channel_update",
            "channel": "ch-2",
            "name": "saved",
            "ephemeral": false
        }))
        .unwrap();
        assert!(matches!(
            promote,
            DaemonRequest::ChannelUpdate {
                ephemeral: Some(false),
                ..
            }
        ));
        assert_eq!(serde_json::to_value(&promote).unwrap()["ephemeral"], false);

        let discard_wire = json!({
            "type": "channel_delete_ephemeral",
            "session_id": "kea-demo",
            "channel_id": "ch-2"
        });
        let discard: DaemonRequest = serde_json::from_value(discard_wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&discard).unwrap(), discard_wire);
    }

    #[test]
    fn context_usage_effective_window_percents_and_serde_compat() {
        use super::{CompactionCeilingSource, ContextUsage, ContextUsageSource};
        use std::num::NonZeroU64;

        // Legacy payload without compaction ceiling fields deserializes cleanly.
        let legacy: ContextUsage = serde_json::from_value(serde_json::json!({
            "usedTokens": 100_000,
            "contextWindow": 1_000_000,
            "source": "exact",
            "updatedAtMs": 1_700_000_000_000_u64,
            "turnSeq": 4,
            "model": "demo-model"
        }))
        .unwrap();
        assert_eq!(legacy.compaction_ceiling, None);
        assert_eq!(legacy.compaction_ceiling_source, None);
        assert_eq!(legacy.effective_window().get(), 1_000_000);
        assert!((legacy.percent() - 10.0).abs() < 1e-9);
        assert!((legacy.raw_window_percent() - 10.0).abs() < 1e-9);
        let serialized_legacy = serde_json::to_value(&legacy).unwrap();
        assert!(serialized_legacy.get("compactionCeiling").is_none());
        assert!(serialized_legacy.get("compactionCeilingSource").is_none());

        // With ceiling < context_window: percent() uses effective_window, raw_window_percent() uses context_window.
        let with_ceiling = ContextUsage::new(
            160_000,
            1_000_000,
            ContextUsageSource::Exact,
            1_700_000_000_123,
            Some(5),
        )
        .unwrap()
        .with_compaction_ceiling(
            NonZeroU64::new(200_000).unwrap(),
            CompactionCeilingSource::Observed,
        );
        assert_eq!(with_ceiling.effective_window().get(), 200_000);
        assert!((with_ceiling.percent() - 80.0).abs() < 1e-9);
        assert!((with_ceiling.raw_window_percent() - 16.0).abs() < 1e-9);
        let json = serde_json::to_value(&with_ceiling).unwrap();
        assert_eq!(json["compactionCeiling"], 200_000);
        assert_eq!(json["compactionCeilingSource"], "observed");
        let round_trip: ContextUsage = serde_json::from_value(json).unwrap();
        assert_eq!(round_trip, with_ceiling);

        // Ceiling larger than context_window is clamped to context_window.
        let clamped = ContextUsage::new(
            100_000,
            200_000,
            ContextUsageSource::Exact,
            1_700_000_000_456,
            None,
        )
        .unwrap()
        .with_compaction_ceiling(
            NonZeroU64::new(500_000).unwrap(),
            CompactionCeilingSource::Wire,
        );
        assert_eq!(clamped.compaction_ceiling.unwrap().get(), 200_000);
        assert_eq!(clamped.effective_window().get(), 200_000);
        assert!((clamped.percent() - 50.0).abs() < 1e-9);

        // Even if deserialized with an unclamped ceiling > context_window, effective_window clamps.
        let unclamped: ContextUsage = serde_json::from_value(serde_json::json!({
            "usedTokens": 100_000,
            "contextWindow": 200_000,
            "source": "exact",
            "updatedAtMs": 1_700_000_000_789_u64,
            "compactionCeiling": 400_000,
            "compactionCeilingSource": "config"
        }))
        .unwrap();
        assert_eq!(unclamped.effective_window().get(), 200_000);
        assert!((unclamped.percent() - 50.0).abs() < 1e-9);
    }

    #[test]
    fn backend_inheritance_requires_an_explicit_choice() {
        use super::{Backend, BackendChange};
        let parse = serde_json::from_str::<BackendChange>;
        assert_eq!(
            parse(r#"{"kind":"channel","guest":null}"#).unwrap(),
            BackendChange::Channel { guest: None }
        );
        assert_eq!(
            parse(r#"{"kind":"default","guest":"psychoscript"}"#).unwrap(),
            BackendChange::Default {
                guest: Backend::PsychoScript
            }
        );
        assert!(parse(r#"{"kind":"channel"}"#).is_err());
        assert!(parse(r#"{"kind":"default","guest":null}"#).is_err());
        assert!(parse(r#"{"kind":"channel","guest":"monty"}"#).is_err());
    }

    #[test]
    fn set_guest_language_request_and_response_roundtrip() {
        use super::{DaemonRequest, DaemonResponse};
        let minimal: DaemonRequest =
            serde_json::from_str(r#"{"type":"set_guest_language","language":"monty"}"#).unwrap();
        match minimal {
            DaemonRequest::SetGuestLanguage {
                session_id,
                language,
                restart,
                drain_timeout_secs,
            } => {
                assert_eq!(session_id, None);
                assert_eq!(language, "monty");
                assert!(!restart);
                assert_eq!(drain_timeout_secs, None);
            }
            other => panic!("unexpected request: {other:?}"),
        }

        let full = DaemonRequest::SetGuestLanguage {
            session_id: Some("sid-1".into()),
            language: "janet".into(),
            restart: true,
            drain_timeout_secs: Some(15),
        };
        let wire = serde_json::to_value(&full).unwrap();
        assert_eq!(wire["type"], "set_guest_language");
        assert_eq!(wire["session_id"], "sid-1");
        assert_eq!(wire["language"], "janet");
        assert_eq!(wire["restart"], true);
        assert_eq!(wire["drain_timeout_secs"], 15);
        let parsed: DaemonRequest = serde_json::from_value(wire).unwrap();
        assert!(matches!(
            parsed,
            DaemonRequest::SetGuestLanguage {
                session_id: Some(ref sid),
                ref language,
                restart: true,
                drain_timeout_secs: Some(15),
            } if sid == "sid-1" && language == "janet"
        ));

        let resp = DaemonResponse::GuestLanguageSet {
            language: "monty".into(),
            previous: "janet".into(),
            restart_scheduled: true,
            active_turns: 2,
        };
        let resp_wire = serde_json::to_value(&resp).unwrap();
        assert_eq!(resp_wire["type"], "guest_language_set");
        assert_eq!(resp_wire["language"], "monty");
        assert_eq!(resp_wire["previous"], "janet");
        assert_eq!(resp_wire["restart_scheduled"], true);
        assert_eq!(resp_wire["active_turns"], 2);
        let resp_parsed: DaemonResponse = serde_json::from_value(resp_wire).unwrap();
        assert!(matches!(
            resp_parsed,
            DaemonResponse::GuestLanguageSet {
                ref language,
                ref previous,
                restart_scheduled: true,
                active_turns: 2,
            } if language == "monty" && previous == "janet"
        ));
    }

    #[test]
    fn session_turn_metrics_serde_backwards_compatible() {
        use super::{SessionTurn, TurnMetrics};

        let legacy: SessionTurn =
            serde_json::from_str(r#"{"seq":1,"role":"assistant","text":"hello","timestampMs":42}"#)
                .unwrap();
        assert_eq!(legacy.metrics, None);
        let legacy_wire = serde_json::to_value(&legacy).unwrap();
        assert!(legacy_wire.get("metrics").is_none());

        let metrics = TurnMetrics {
            turn_seq: 1,
            init_ms: Some(120),
            ttft_ms: Some(250),
            first_text_ms: Some(310),
            tool_calls: 2,
            tool_exec_ms: 400,
            turn_total_ms: 900,
        };
        let with_metrics = SessionTurn {
            seq: 2,
            role: "assistant".into(),
            text: "done".into(),
            timestamp_ms: 99,
            metrics: Some(metrics.clone()),
        };
        let wire = serde_json::to_value(&with_metrics).unwrap();
        assert_eq!(wire["metrics"]["turnSeq"], 1);
        assert_eq!(wire["metrics"]["toolCalls"], 2);
        assert_eq!(wire["metrics"]["turnTotalMs"], 900);
        let parsed: SessionTurn = serde_json::from_value(wire).unwrap();
        assert_eq!(parsed, with_metrics);
        assert_eq!(parsed.metrics, Some(metrics));
    }

    #[test]
    fn channel_set_workbench_skills_round_trips_and_requires_documents() {
        use super::DaemonRequest;
        use serde_json::json;

        for wire in [
            json!({
                "type": "channel_set_workbench_skills",
                "channel_id": "ch-1",
                "documents": ["---\nname: kea-apps\ndescription: Views.\n---\nBody.\n"]
            }),
            json!({
                "type": "channel_set_workbench_skills",
                "channel_id": "ch-1",
                "documents": []
            }),
        ] {
            let parsed: DaemonRequest = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        }

        // Omitting `documents` must fail so callers cannot accidentally wipe room skills.
        let missing_docs = json!({
            "type": "channel_set_workbench_skills",
            "channel_id": "ch-1"
        });
        assert!(serde_json::from_value::<DaemonRequest>(missing_docs).is_err());
    }
}
