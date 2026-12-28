//! Storage status, GC reports, daemon status snapshots, jobs, and drain-status wire types.

use super::{ReplRestartTotals, WorkspaceSummary};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DrainPhase {
    Queued,
    Initializing,
    Running,
    Finalizing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct DrainSession {
    pub session_id: String,
    pub channel_id: Option<String>,
    pub handle: Option<String>,
    pub phase: DrainPhase,
    pub turn_seq: Option<u64>,
    pub pending_permissions: usize,
    pub queued: usize,
}
