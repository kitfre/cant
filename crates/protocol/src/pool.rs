//! Workspace pool wire values. Public observations never carry lease credentials.

use crate::daemon::{NodeHealth, NodeId, NodeSummary, RepoKey};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, path::PathBuf};

macro_rules! identifier {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
        #[serde(transparent)]
        pub struct $name(pub String);
    };
}
identifier!(RepoId);
identifier!(SlotId);
identifier!(Revision);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct LeaseId(pub String);

impl fmt::Debug for LeaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LeaseId([redacted])")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(transparent)]
pub struct SlotVersion(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LeaseOwner {
    Session {
        session_id: String,
        handle: Option<String>,
        channel_id: Option<String>,
    },
    External {
        client: String,
        run_id: String,
        expires_at_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SlotState {
    Idle,
    Leased {
        owner: LeaseOwner,
        task: String,
        base_ref: String,
        base_rev: Revision,
        leased_at_ms: u64,
    },
    ReadyToLand {
        last_owner: LeaseOwner,
        task: String,
        base_ref: String,
        head_rev: Revision,
        commit_count: u32,
    },
    Dirty {
        last_owner: LeaseOwner,
        task: String,
        reason: DirtyReason,
    },
}

impl SlotState {
    /// A released slot still belongs to its last owner until reconciliation.
    pub fn owner(&self) -> Option<&LeaseOwner> {
        match self {
            Self::Leased { owner, .. } => Some(owner),
            Self::ReadyToLand { last_owner, .. } | Self::Dirty { last_owner, .. } => {
                Some(last_owner)
            }
            Self::Idle => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DirtyReason {
    Edits,
    Conflict,
    Drift,
    WriterUnverified,
    Missing,
    Incomplete,
    Unsafe,
    Fenced,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum SccacheMode {
    #[default]
    Auto,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SccacheStatus {
    Active,
    Off,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum Vcs {
    Jj,
    Git,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum OverlayMode {
    #[default]
    Copy,
    Symlink,
    Seed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OverlayEntry {
    pub path: PathBuf,
    #[serde(default)]
    pub mode: OverlayMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct UnavailableRepo {
    pub repo: PathBuf,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct PoolSnapshot {
    pub epoch: String,
    pub rev: u64,
    pub repos: Vec<RepoSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable_repos: Vec<UnavailableRepo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<NodeSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct RepoSummary {
    pub id: RepoId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_key: Option<RepoKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_commit: Option<Revision>,
    pub repo: PathBuf,
    pub vcs: Vcs,
    pub limit: u32,
    #[serde(default)]
    pub base_ref: Option<String>,
    /// Configured mode, not the observed status of any individual slot.
    #[serde(default)]
    pub sccache: Option<SccacheMode>,
    pub overlay: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay_entries: Vec<OverlayEntry>,
    pub run_cmd: Option<Vec<String>>,
    pub slots: Vec<SlotSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct SlotSummary {
    pub id: SlotId,
    pub path: PathBuf,
    pub version: SlotVersion,
    pub state: SlotState,
    pub base_rev: Option<Revision>,
    pub head_rev: Option<Revision>,
    /// Single-line work description, absent for idle slots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_subject: Option<String>,
    /// Short jj change ID or Git commit ID for display, never a review fence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_label: Option<String>,
    pub ahead: Option<u32>,
    pub observed_at_ms: Option<u64>,
    pub busy: bool,
    pub sccache: SccacheStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<NodeId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_status: Option<NodeHealth>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct LeaseGrant {
    pub slot_id: SlotId,
    pub path: PathBuf,
    pub base_rev: Revision,
    pub lease_id: LeaseId,
    pub env: BTreeMap<String, String>,
    pub expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum PoolError {
    Exhausted,
    Busy,
    StaleLease,
    Changed,
    Conflict,
    Unsupported,
    Unsafe,
    RecoveryRequired,
    PersistenceUnavailable,
    InvalidConfig,
    InvalidRequest,
    NotFound,
}

impl fmt::Display for PoolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Exhausted => "no reusable workspace within the configured limit",
            Self::Busy => "workspace pool is busy",
            Self::StaleLease => "workspace lease is stale",
            Self::Changed => "workspace observation changed",
            Self::Conflict => "workspace has conflicts",
            Self::Unsupported => "unsupported workspace operation",
            Self::Unsafe => "unsafe workspace path or operation",
            Self::RecoveryRequired => "workspace needs operator recovery",
            Self::PersistenceUnavailable => "workspace persistence unavailable",
            Self::InvalidConfig => "invalid workspace pool configuration",
            Self::InvalidRequest => "invalid workspace pool request",
            Self::NotFound => "unknown workspace or repository",
        })
    }
}
impl std::error::Error for PoolError {}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceOptions {
    pub task: Option<String>,
    pub base_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(
    tag = "op",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum PoolRequest {
    List {
        repo: Option<PathBuf>,
    },
    Acquire {
        repo: PathBuf,
        task: Option<String>,
        base_ref: Option<String>,
        client: Option<String>,
        run_id: Option<String>,
        ttl_ms: Option<u64>,
    },
    Renew {
        slot_id: SlotId,
        lease_id: LeaseId,
        ttl_ms: u64,
    },
    Release {
        slot_id: SlotId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lease_id: Option<LeaseId>,
    },
    Land {
        slot_id: SlotId,
        lease_id: Option<LeaseId>,
        session_id: Option<String>,
        expected_version: SlotVersion,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_ref: Option<String>,
    },
    Discard {
        slot_id: SlotId,
        lease_id: Option<LeaseId>,
        session_id: Option<String>,
        expected_version: SlotVersion,
        confirm: bool,
    },
    Reset {
        slot_id: SlotId,
        expected_version: SlotVersion,
        #[serde(alias = "confirm")]
        confirmed: bool,
    },
    Refresh {
        slot_id: SlotId,
    },
    UpsertRepo {
        repo: PathBuf,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        slots: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_ref: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sccache: Option<SccacheMode>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        overlay: Option<Vec<OverlayEntry>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_cmd: Option<Vec<String>>,
    },
    RemoveRepo {
        repo: PathBuf,
        #[serde(default)]
        prune_disk: bool,
    },
    EditSlot {
        slot_id: SlotId,
        expected_version: SlotVersion,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        task: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base_ref: Option<String>,
    },
    RemoveSlot {
        slot_id: SlotId,
        expected_version: SlotVersion,
        #[serde(alias = "confirmed")]
        confirm: bool,
    },
    Diff {
        slot_id: SlotId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes: Option<u64>,
    },
    ReadFile {
        slot_id: SlotId,
        rel_path: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(
    clippy::large_enum_variant,
    reason = "Keep the public Updated { slot: SlotSummary } API without boxing each update"
)]
pub enum PoolReply {
    Snapshot {
        snapshot: PoolSnapshot,
    },
    Granted {
        grant: LeaseGrant,
    },
    Updated {
        slot: SlotSummary,
    },
    #[serde(rename_all = "camelCase")]
    Diff {
        slot_id: SlotId,
        base_ref: String,
        base_rev: Option<Revision>,
        head_rev: Option<Revision>,
        stat: String,
        diff: String,
        truncated: bool,
    },
    #[serde(rename_all = "camelCase")]
    FileContent {
        content: String,
        truncated: bool,
        total_lines: u32,
    },
    Failed {
        code: PoolError,
        message: String,
    },
}
