//! Remote worker node identity, policy, inventory, transfer, and `/v2/node` WebSocket wire types.

use super::{AgentRole, Backend, ContextUsage, PermissionRequest};
use crate::pool::{Revision, SlotId, SlotSummary, SlotVersion, Vcs};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;

/// Cryptographically derived worker node identifier (`node_<16 hex>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct NodeId(pub String);

impl NodeId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Cryptographically derived Hub daemon identifier (`hub_<16 hex>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct HubId(pub String);

impl HubId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for HubId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Logical repository key shared across Hub and Nodes (`[a-z0-9][a-z0-9._-]{0,63}`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct RepoKey(String);

impl RepoKey {
    /// Returns true if `raw` matches `[a-z0-9][a-z0-9._-]{0,63}`.
    pub fn is_valid(raw: &str) -> bool {
        let bytes = raw.as_bytes();
        if bytes.is_empty() || bytes.len() > 64 {
            return false;
        }
        let first_ok = matches!(bytes[0], b'a'..=b'z' | b'0'..=b'9');
        first_ok
            && bytes
                .iter()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
    }

    pub fn parse(raw: impl Into<String>) -> Result<Self, &'static str> {
        let s = raw.into();
        if Self::is_valid(&s) {
            Ok(Self(s))
        } else {
            Err("invalid repo key: expected [a-z0-9][a-z0-9._-]{0,63}")
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RepoKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for RepoKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(raw).map_err(serde::de::Error::custom)
    }
}

/// Live connectivity and trust status of an enrolled worker node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum NodeHealth {
    Online,
    Degraded,
    Offline,
    Revoked,
}

/// Non-sensitive host capability facts self-reported by a worker node.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct NodeCapabilities {
    #[serde(default)]
    pub os: String,
    #[serde(default)]
    pub arch: String,
    #[serde(default)]
    pub cpu_cores: u32,
    #[serde(default)]
    pub memory_gib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub drivers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backends: Vec<Backend>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub toolchains: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

/// Public Hub summary of an enrolled worker node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct NodeSummary {
    pub id: NodeId,
    pub name: String,
    pub status: NodeHealth,
    pub os: String,
    pub arch: String,
    pub cpu_cores: u32,
    pub memory_gib: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub drivers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backends: Vec<Backend>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub toolchains: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(default)]
    pub allow_private_rooms: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_repos: Vec<RepoKey>,
    #[serde(default)]
    pub active_sessions: u32,
    pub last_seen_ms: u64,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

/// Repository and slot inventory reported by a worker node for one `RepoKey`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct NodeRepoInventory {
    pub repo_key: RepoKey,
    pub vcs: Vcs,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub root_commits: Vec<Revision>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub slot_limit: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slots: Vec<SlotSummary>,
}

/// Direction of a single-use bulk HTTP bundle transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum TransferDirection {
    Upload,
    Download,
}

/// Hub-minted single-use authorization for `/v2/node/transfers/<transfer_id>`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct TransferGrant {
    pub transfer_id: String,
    pub direction: TransferDirection,
    pub token: String,
    pub url_path: String,
    pub max_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_sha256: Option<String>,
    pub expires_at_ms: u64,
}

impl fmt::Debug for TransferGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransferGrant")
            .field("transfer_id", &self.transfer_id)
            .field("direction", &self.direction)
            .field("token", &"[redacted]")
            .field("url_path", &self.url_path)
            .field("max_bytes", &self.max_bytes)
            .field("expected_sha256", &self.expected_sha256)
            .field("expires_at_ms", &self.expires_at_ms)
            .finish()
    }
}

/// Hub-computed policy summary echoed to the worker node in `Ready`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct NodePolicySummary {
    #[serde(default)]
    pub allow_private_rooms: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_repos: Vec<RepoKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_sessions: Option<u32>,
}

/// Active assignment reported by a reconnecting node during `Authenticate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct NodeActiveAssignment {
    pub assignment_id: String,
    pub lease_epoch: u64,
    pub session_id: String,
    pub slot_id: SlotId,
    pub last_event_seq: u64,
}

/// Reconciliation directive sent by Hub in `Ready` for each active assignment reported on reconnect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "action",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ReconcileAction {
    Keep {
        assignment_id: String,
        lease_epoch: u64,
        #[serde(default)]
        last_acked_event_seq: u64,
    },
    Revoke {
        assignment_id: String,
        lease_epoch: u64,
        reason: String,
    },
}

/// Sequenced session event forwarded from a worker node to Hub.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum RemoteSessionEvent {
    Delta {
        text: String,
    },
    Progress {
        status: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Activity {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        kind: String,
        summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        language: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<String>,
        #[serde(default)]
        is_error: bool,
    },
    PermissionRequest {
        request: PermissionRequest,
    },
    ObservedModel {
        model: String,
    },
    ContextUsage {
        usage: ContextUsage,
    },
    TurnTokenUsage {
        input_tokens: u64,
        output_tokens: u64,
        #[serde(default)]
        cache_read_tokens: u64,
        #[serde(default)]
        cache_write_tokens: u64,
    },
    TurnComplete {
        text: String,
    },
    Exited {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// Hub -> Node control-plane WebSocket frame on `wss://<hub>/v2/node`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsNodeHubFrame {
    Challenge {
        hub_id: HubId,
        hub_nonce: String,
        conn_id: String,
        hub_ed25519_sig: String,
        hub_mldsa65_sig: String,
    },
    Ready {
        epoch: String,
        hub_time_ms: u64,
        policy: NodePolicySummary,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        reconcile: Vec<ReconcileAction>,
    },
    Ping {
        ts_ms: u64,
    },
    StartSession {
        assignment_id: String,
        lease_epoch: u64,
        session_id: String,
        repo_key: RepoKey,
        base_ref: String,
        base_rev: Revision,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reverse_bundle_transfer: Option<TransferGrant>,
        driver: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest: Option<Backend>,
        #[serde(default)]
        role: AgentRole,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        system_prompt: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        skills_snapshot: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        initial_prompt: Option<String>,
    },
    PromptSession {
        assignment_id: String,
        lease_epoch: u64,
        turn_seq: u64,
        prompt: String,
        idempotency_key: String,
    },
    CancelSession {
        assignment_id: String,
        lease_epoch: u64,
    },
    StopSession {
        assignment_id: String,
        lease_epoch: u64,
    },
    RevokeAssignment {
        assignment_id: String,
        lease_epoch: u64,
        reason: String,
    },
    PermissionDecision {
        assignment_id: String,
        lease_epoch: u64,
        request_id: String,
        allow: bool,
    },
    SkillsUpdated {
        assignment_id: String,
        lease_epoch: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        skills_snapshot: Vec<String>,
    },
    ControlResponse {
        call_id: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    SlotDiff {
        req_id: String,
        slot_id: SlotId,
        base_rev: Revision,
        max_bytes: u32,
    },
    SlotReadFile {
        req_id: String,
        slot_id: SlotId,
        rel_path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
    SlotCreateBundle {
        req_id: String,
        slot_id: SlotId,
        base_rev: Revision,
        expected_head: Revision,
        transfer: TransferGrant,
    },
    SlotReset {
        req_id: String,
        slot_id: SlotId,
        expected_version: SlotVersion,
        confirm: bool,
    },
    SlotRefresh {
        req_id: String,
        slot_id: SlotId,
    },
}

/// Node -> Hub control-plane WebSocket frame on `wss://<hub>/v2/node`.
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsNodeClientFrame {
    Hello {
        protocol: u8,
        auth_alg: String,
        node_id: NodeId,
        client_nonce: String,
    },
    Enroll {
        protocol: u8,
        auth_alg: String,
        token_secret: String,
        node_name: String,
        ed25519_pk: String,
        mldsa65_pk: String,
        client_nonce: String,
        ed25519_sig: String,
        mldsa65_sig: String,
    },
    Authenticate {
        ed25519_sig: String,
        mldsa65_sig: String,
        capabilities: NodeCapabilities,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        repos: Vec<NodeRepoInventory>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        active_assignments: Vec<NodeActiveAssignment>,
    },
    RotateKey {
        new_ed25519_pk: String,
        new_mldsa65_pk: String,
        challenge_nonce: String,
        old_ed25519_sig: String,
        old_mldsa65_sig: String,
        new_ed25519_sig: String,
        new_mldsa65_sig: String,
    },
    Pong {
        ts_ms: u64,
    },
    InventoryUpdated {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        repos: Vec<NodeRepoInventory>,
    },
    AssignmentAck {
        assignment_id: String,
        lease_epoch: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slot_id: Option<SlotId>,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        missing_base: Option<Vec<Revision>>,
    },
    SessionEvent {
        assignment_id: String,
        lease_epoch: u64,
        event_seq: u64,
        turn_seq: u64,
        event: RemoteSessionEvent,
    },
    ControlToolsRequest {
        call_id: String,
        assignment_id: String,
        lease_epoch: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        disabled_namespaces: Vec<String>,
    },
    ControlCallRequest {
        call_id: String,
        assignment_id: String,
        lease_epoch: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        disabled_namespaces: Vec<String>,
        tool: String,
        arguments: Value,
    },
    RpcResult {
        req_id: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
}

impl fmt::Debug for WsNodeClientFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hello {
                protocol,
                auth_alg,
                node_id,
                client_nonce,
            } => f
                .debug_struct("Hello")
                .field("protocol", protocol)
                .field("auth_alg", auth_alg)
                .field("node_id", node_id)
                .field("client_nonce", client_nonce)
                .finish(),
            Self::Enroll {
                protocol,
                auth_alg,
                token_secret: _,
                node_name,
                ed25519_pk,
                mldsa65_pk,
                client_nonce,
                ed25519_sig,
                mldsa65_sig,
            } => f
                .debug_struct("Enroll")
                .field("protocol", protocol)
                .field("auth_alg", auth_alg)
                .field("token_secret", &"[redacted]")
                .field("node_name", node_name)
                .field("ed25519_pk", ed25519_pk)
                .field("mldsa65_pk", mldsa65_pk)
                .field("client_nonce", client_nonce)
                .field("ed25519_sig", ed25519_sig)
                .field("mldsa65_sig", mldsa65_sig)
                .finish(),
            Self::Authenticate {
                ed25519_sig,
                mldsa65_sig,
                capabilities,
                repos,
                active_assignments,
            } => f
                .debug_struct("Authenticate")
                .field("ed25519_sig", ed25519_sig)
                .field("mldsa65_sig", mldsa65_sig)
                .field("capabilities", capabilities)
                .field("repos", repos)
                .field("active_assignments", active_assignments)
                .finish(),
            Self::RotateKey {
                new_ed25519_pk,
                new_mldsa65_pk,
                challenge_nonce,
                old_ed25519_sig,
                old_mldsa65_sig,
                new_ed25519_sig,
                new_mldsa65_sig,
            } => f
                .debug_struct("RotateKey")
                .field("new_ed25519_pk", new_ed25519_pk)
                .field("new_mldsa65_pk", new_mldsa65_pk)
                .field("challenge_nonce", challenge_nonce)
                .field("old_ed25519_sig", old_ed25519_sig)
                .field("old_mldsa65_sig", old_mldsa65_sig)
                .field("new_ed25519_sig", new_ed25519_sig)
                .field("new_mldsa65_sig", new_mldsa65_sig)
                .finish(),
            Self::Pong { ts_ms } => f.debug_struct("Pong").field("ts_ms", ts_ms).finish(),
            Self::InventoryUpdated { repos } => f
                .debug_struct("InventoryUpdated")
                .field("repos", repos)
                .finish(),
            Self::AssignmentAck {
                assignment_id,
                lease_epoch,
                slot_id,
                ok,
                error,
                missing_base,
            } => f
                .debug_struct("AssignmentAck")
                .field("assignment_id", assignment_id)
                .field("lease_epoch", lease_epoch)
                .field("slot_id", slot_id)
                .field("ok", ok)
                .field("error", error)
                .field("missing_base", missing_base)
                .finish(),
            Self::SessionEvent {
                assignment_id,
                lease_epoch,
                event_seq,
                turn_seq,
                event,
            } => f
                .debug_struct("SessionEvent")
                .field("assignment_id", assignment_id)
                .field("lease_epoch", lease_epoch)
                .field("event_seq", event_seq)
                .field("turn_seq", turn_seq)
                .field("event", event)
                .finish(),
            Self::ControlToolsRequest {
                call_id,
                assignment_id,
                lease_epoch,
                disabled_namespaces,
            } => f
                .debug_struct("ControlToolsRequest")
                .field("call_id", call_id)
                .field("assignment_id", assignment_id)
                .field("lease_epoch", lease_epoch)
                .field("disabled_namespaces", disabled_namespaces)
                .finish(),
            Self::ControlCallRequest {
                call_id,
                assignment_id,
                lease_epoch,
                disabled_namespaces,
                tool,
                arguments,
            } => f
                .debug_struct("ControlCallRequest")
                .field("call_id", call_id)
                .field("assignment_id", assignment_id)
                .field("lease_epoch", lease_epoch)
                .field("disabled_namespaces", disabled_namespaces)
                .field("tool", tool)
                .field("arguments", arguments)
                .finish(),
            Self::RpcResult {
                req_id,
                ok,
                value,
                error,
            } => f
                .debug_struct("RpcResult")
                .field("req_id", req_id)
                .field("ok", ok)
                .field("value", value)
                .field("error", error)
                .finish(),
        }
    }
}
