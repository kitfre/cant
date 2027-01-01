//! Peer, channel, room-environment, document, and backend-routing wire types.

use super::{default_language, AgentRole};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum UnmanagedDelivery {
    Woken,
    Pushed,
    Queued,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum NotAddressedReason {
    NotMentioned,
    OtherHomeRoom,
    ImportedHistory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum DeferReason {
    AwaitingAdmission,
    Recovering,
    InterruptedHold,
    Backpressure,
    AutoPaused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum FailReason {
    Stopped,
    Errored,
    Unauthorized,
    WakeFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub enum DeliveryOutcome {
    Unmanaged(UnmanagedDelivery),
    Managed(TurnDisposition),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum ChannelKind {
    Direct,
    Room,
}

/// Room admission policy. Direct threads are always member-only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReplyPosition {
    pub after_seq: u64,
    pub ordinal: u64,
}

/// Server-stamped source at send time, independent of subsequent room changes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct MessageOrigin {
    pub channel_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_name: Option<String>,
    #[serde(default)]
    pub is_hub: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ChannelWorkspace {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct ReplLaunchId(pub String);

impl std::fmt::Debug for ReplLaunchId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReplLaunchId(<redacted>)")
    }
}

/// A language accepted by stateless execution. Native sessions never evaluate code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum CodeBackend {
    Janet,
    PsychoScript,
    Monty,
    Lua,
}

impl CodeBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Janet => "janet",
            Self::PsychoScript => "psychoscript",
            Self::Monty => "monty",
            Self::Lua => "lua",
        }
    }
}

/// Backends selectable on an opt-in mixed host, not daemon primary languages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum Backend {
    Janet,
    PsychoScript,
    Monty,
    Lua,
    Native,
}

impl Backend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Janet => "janet",
            Self::PsychoScript => "psychoscript",
            Self::Monty => "monty",
            Self::Lua => "lua",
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

#[cfg(feature = "schema")]
impl schemars::JsonSchema for BackendChange {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("BackendChange")
    }

    fn json_schema(gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let backend_ref = gen.subschema_for::<Backend>();
        schemars::json_schema!({
            "oneOf": [
                {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["kind", "guest"],
                    "properties": {
                        "kind": { "type": "string", "const": "default" },
                        "guest": backend_ref
                    }
                },
                {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["kind", "guest"],
                    "properties": {
                        "kind": { "type": "string", "const": "channel" },
                        "guest": {
                            "description": "Explicit null means inherit; an omitted choice is not confirmation.",
                            "anyOf": [
                                backend_ref,
                                { "type": "null" }
                            ]
                        }
                    }
                }
            ]
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct BackendPin {
    pub session_id: String,
    /// May predate mixed support or refer to an unavailable guest.
    pub guest: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct ReplRoomRoute {
    pub channel_id: String,
    pub epoch: ReplRouteEpoch,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RoomBindingRevision {
    pub key: String,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum RoomChangeOp {
    Added,
    Updated,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DocumentMeta {
    pub id: String,
    pub title: String,
    pub revision: u64,
    /// Source agent session, not the publisher. None for a direct edit.
    pub author: Option<String>,
    pub restored_from: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum DocumentReply {
    List { entries: Vec<DocumentMeta> },
    History { entries: Vec<DocumentMeta> },
    Document { meta: DocumentMeta, value: Value },
    Saved { meta: DocumentMeta },
    Conflict { current: u64 },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum AdapterScope {
    #[default]
    Session,
    Global,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
