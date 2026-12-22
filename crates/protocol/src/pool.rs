//! Workspace pool wire values. Public observations never carry lease credentials.

use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, path::PathBuf};

macro_rules! identifier {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);
    };
}
identifier!(RepoId);
identifier!(SlotId);
identifier!(Revision);

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LeaseId(pub String);

impl fmt::Debug for LeaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LeaseId([redacted])")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SlotVersion(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(rename_all = "snake_case")]
pub enum DirtyReason {
    Edits,
    Conflict,
    Drift,
    WriterUnverified,
    Missing,
    Incomplete,
    Unsafe,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SccacheMode {
    #[default]
    Auto,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SccacheStatus {
    Active,
    Off,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Vcs {
    Jj,
    Git,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolSnapshot {
    pub epoch: String,
    pub rev: u64,
    pub repos: Vec<RepoSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoSummary {
    pub id: RepoId,
    pub repo: PathBuf,
    pub vcs: Vcs,
    pub limit: u32,
    #[serde(default)]
    pub base_ref: Option<String>,
    /// Configured mode, not the observed status of any individual slot.
    #[serde(default)]
    pub sccache: Option<SccacheMode>,
    pub overlay: Vec<PathBuf>,
    pub run_cmd: Option<Vec<String>>,
    pub slots: Vec<SlotSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceOptions {
    pub task: Option<String>,
    pub base_ref: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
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
        lease_id: LeaseId,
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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(
    clippy::large_enum_variant,
    reason = "Keep the public Updated { slot: SlotSummary } API without boxing each update"
)]
pub enum PoolReply {
    Snapshot { snapshot: PoolSnapshot },
    Granted { grant: LeaseGrant },
    Updated { slot: SlotSummary },
    Failed { code: PoolError, message: String },
}
