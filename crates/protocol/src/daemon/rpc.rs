//! Top-level daemon RPC request, event, and response enums.

use super::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ControlToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

/// Caller-supplied structured value projected as a top-level guest binding
/// for stateless `DaemonRequest::EvalScript`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct EvalBinding {
    pub value: Value,
    /// Optional JSON Schema (Cant's object/record schema subset). When provided,
    /// validated host-side and projected as a typed frozen record in Monty and a
    /// keyword-keyed struct in Janet. When omitted, projected as plain native JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    ControlTools {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        launch: Option<ReplLaunchId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default)]
        disabled_namespaces: Vec<String>,
    },
    ControlCall {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        launch: Option<ReplLaunchId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default)]
        disabled_namespaces: Vec<String>,
        tool: String,
        arguments: Value,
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
        #[cfg_attr(feature = "schema", schemars(extend("x-nullable-patch" = true)))]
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
        /// Optional explicit backend override for this session.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest: Option<Backend>,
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
        /// Optional explicit backend override for this session.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        guest: Option<Backend>,
        /// Optional target node selector (`node_id`, `node_name`, or `"local"`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node: Option<String>,
        /// Optional required node labels for remote placement.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        labels: Vec<String>,
    },
    WorkspacePool {
        request: crate::pool::PoolRequest,
    },
    ListNodes,
    NodePolicyUpdate {
        node_id: NodeId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allow_private_rooms: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        allowed_repos: Option<Vec<RepoKey>>,
        #[serde(default)]
        revoke: bool,
    },
    NodeCreateToken {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_secs: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        allowed_repos: Vec<RepoKey>,
        #[serde(default)]
        allow_private_rooms: bool,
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
    /// Stateless one-shot script evaluation in any configured guest language,
    /// returning a guest-language-agnostic JSON value with zero workspace or
    /// checkpoint persistence.
    EvalScript {
        cwd: String,
        language: CodeBackend,
        code: String,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        inputs: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        bindings: BTreeMap<String, EvalBinding>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        disabled_namespaces: Vec<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        env: BTreeMap<String, String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_ms: Option<u64>,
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
        /// Request the daemon-wide new-session guest policy callback on this connection.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        guest_policy_v1: bool,
        #[serde(default)]
        private_room_aware: bool,
        adapter_id: String,
        session_id: String,
        #[serde(default)]
        scope: AdapterScope,
        #[serde(default)]
        capabilities: Vec<ExternalCapabilitySpec>,
        /// Validated SKILL.md documents available while this adapter is connected.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        workbench_skills: Vec<String>,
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
        /// Omit to preserve the current documents; an empty list clears them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workbench_skills: Option<Vec<String>>,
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

fn deserialize_some_value<'de, D>(de: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(de).map(Some)
}

pub(super) fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    Nodes {
        nodes: Vec<NodeSummary>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node_listen: Option<String>,
    },
    NodeToken {
        join_token: String,
        expires_at_ms: u64,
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
    EvalScript {
        ok: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_some_value"
        )]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        console: Vec<String>,
        duration_ms: u64,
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
    ControlTools {
        tools: Vec<ControlToolSpec>,
    },
    ControlCall {
        ok: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_some_value"
        )]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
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
        /// Present only if this connection owns the guest policy callback.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        guest_policy_v1: bool,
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
