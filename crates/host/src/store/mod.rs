//! Durable daemon state store (`cant.db` SQLite WAL + content-addressed `zstd` blobs).
//!
//! All SQLite and blob I/O executes on a single dedicated background writer thread (`cant-store`),
//! keeping `CommsHub` and `SessionManager` sync `Mutex` locks non-blocking while providing
//! batched transactions, startup hydration, epoch-based crash reconciliation, and bounded GC.

#[cfg(test)]
mod activity_tests;
mod backend;
pub mod blobs;
pub(crate) mod checkpoints;
pub mod context;
mod documents;
pub mod gc;
pub mod nodes;
pub mod object_store;
mod pool;
mod restarts;
pub mod schema;
mod skills;

pub(crate) use self::backend::BackendPolicy;
use self::blobs::BlobStore;
use self::gc::{compute_stats, run_gc_with_options, GcOptions, GcReport, StorageStats};
pub(crate) use self::restarts::RestartEvent;
pub use self::schema::DbOpenError;
use self::schema::{open_in_memory, open_or_recover_disk, DbLockGuard, DEFAULT_DB_LOCK_TIMEOUT};
use crate::comms::coordination::{Coordination, NoticeKey, Pending, RecoveryFence};
use crate::config::{GuestId, PersistenceConfig, SessionGuest};
use crate::now_ms;
use crate::sessions::TurnAudience;
use cant_protocol::daemon::{
    AgentRole, Backend, ChannelKind, ChannelMessage, ChannelVisibility, ChannelWorkspace,
    CompactionCeilingSource, ContextUsage, ModelOption, ResumeMode, RoomBinding, RoomBindingKind,
    RoomBindingRevision, RoomChangeOp, RoomEnvChange, RoomPrompts, SessionStatus, SessionSummary,
    SessionTurn, TurnMetrics,
};
pub use cant_protocol::daemon::{
    SearchMessageHit as SearchHit, SessionActivityRecord as PersistedActivity, StorageGcReport,
    StorageStatusSummary,
};
use cant_protocol::display::Display;
use cant_protocol::runner::MountedPrelude;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Mutex;
use std::thread::JoinHandle;
use uuid::Uuid;

const MAX_FTS_BODY_BYTES: usize = 64 * 1024;
const MAX_PERSISTED_CHANGELOG: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelRow {
    pub id: String,
    pub kind: ChannelKind,
    #[serde(default)]
    pub visibility: ChannelVisibility,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub closed: bool,
    pub summary: Option<String>,
    pub pinned: bool,
    pub archived_at: Option<u64>,
    #[serde(default)]
    pub ephemeral: bool,
    #[serde(default)]
    pub group: Option<String>,
    #[serde(default)]
    pub hub: bool,
    #[serde(default)]
    pub workspaces_rev: u64,
    pub workspaces: Vec<ChannelWorkspace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompts: Option<RoomPrompts>,
    pub members: BTreeSet<String>,
    pub read_cursors: HashMap<String, u64>,
    pub notified_cursors: HashMap<String, u64>,
    pub next_seq: u64,
    pub env_rev: u64,
    pub next_watch_seq: u64,
    pub created_at: u64,
    pub updated_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PersistedWatch {
    pub watch_id: String,
    pub watcher_session_id: String,
    pub watcher_handle: String,
    pub pattern_json: String,
    pub filter_json: String,
    pub once: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PersistedChannel {
    pub(crate) workbench_skills: Vec<String>,
    pub row: ChannelRow,
    pub messages: Vec<ChannelMessage>,
    pub(crate) unavailable_bodies: BTreeSet<u64>,
    pub bindings: Vec<RoomBinding>,
    pub changelog: Vec<RoomEnvChange>,
    pub watches: Vec<PersistedWatch>,
    pub(crate) pending: Vec<(NoticeKey, Pending)>,
}

#[derive(Debug, Clone, Default)]
pub struct CommsSnapshot {
    pub(crate) headless: Vec<(NoticeKey, Pending)>,
    pub next_channel_num: u64,
    pub channels: Vec<PersistedChannel>,
}

#[derive(Debug, Clone)]
pub struct SessionRow {
    pub summary: SessionSummary,
    /// Absent or unreadable pins cannot authorize a managed launch.
    pub repl_guest: Option<SessionGuest>,
    /// Only an explicit guest override disables policy re-roll on rotation.
    pub guest_pinned: bool,
    pub daemon_epoch_id: Option<String>,
    pub driver_handle_json: Option<String>,
    pub in_flight_turn_seq: Option<u64>,
    pub interrupted_turn_seq: Option<u64>,
    pub resume_mode: Option<String>,
    pub system_prompt: Option<String>,
    pub next_turn_seq: u64,
    pub created_at: u64,
    pub updated_at: u64,
    pub checkpoint_seed_pending: bool,
}

#[derive(Debug, Clone)]
pub struct PersistedSession {
    pub(crate) left_room: bool,
    pub(crate) recovery_attempted_seq: Option<u64>,
    pub imported_through: Option<u64>,
    pub interrupted_audience: TurnAudience,
    pub row: SessionRow,
    pub turns: Vec<SessionTurn>,
    pub activities: Vec<PersistedActivity>,
}

#[derive(Debug, Clone, Default)]
pub struct SessionsSnapshot {
    pub sessions: Vec<PersistedSession>,
}

/// Privacy-safe aggregate REPL evaluation metrics for a single session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionReplEvalSummary {
    pub evals: u64,
    pub ok: u64,
    pub errors: u64,
    pub retry_evals: u64,
    pub max_error_streak: u64,
    pub language: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CompactionCeilingKey {
    pub driver: String,
    pub driver_version: String,
    pub model: String,
    pub context_window: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionCeilingRow {
    pub driver: String,
    pub driver_version: String,
    pub model: String,
    pub context_window: u64,
    pub ceiling_tokens: u64,
    pub source: CompactionCeilingSource,
    pub observed_at_ms: u64,
}

impl CompactionCeilingRow {
    pub fn key(&self) -> CompactionCeilingKey {
        CompactionCeilingKey {
            driver: self.driver.clone(),
            driver_version: self.driver_version.clone(),
            model: self.model.clone(),
            context_window: self.context_window,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EpochReconciliation {
    pub hibernated: usize,
    pub interrupted: usize,
}

#[derive(Debug, Clone)]
pub enum StoreOp {
    MountPrelude(MountedPrelude),
    UnmountPrelude {
        language: &'static str,
        name: String,
    },
    Atomic(Vec<StoreOp>),
    RequireUnmanaged(String),
    LeaveRoom(ChannelRow, String),
    RevokePeer {
        session_id: String,
        public_only: bool,
    },
    FenceRecovery(RecoveryFence),
    PutNotice(NoticeKey, Box<Pending>),
    DisarmWatch(NoticeKey),
    DeleteNotice(NoticeKey, u64),
    SetNextChannelNum(u64),
    UpsertChannel(ChannelRow),
    /// Visibility change to public or protected membership loss, not a routine post.
    ChangeChannelRoute(ChannelRow),
    /// Upsert and revoke non-member watches in the same transaction.
    PrivatizeChannel(ChannelRow),
    SetDefaultBackend(Backend),
    SetChannelBackend {
        channel_id: String,
        guest: Option<Backend>,
    },
    SetWorkbenchSkills {
        channel_id: String,
        documents: Vec<String>,
    },

    InsertMessage {
        channel_id: String,
        message: ChannelMessage,
    },
    UpsertRoomBinding {
        channel_id: String,
        env_rev: u64,
        binding: RoomBinding,
        change: RoomEnvChange,
    },
    DeleteRoomBinding {
        channel_id: String,
        env_rev: u64,
        key: String,
        change: RoomEnvChange,
    },
    UpsertRoomWatch {
        channel_id: String,
        next_watch_seq: u64,
        watch: PersistedWatch,
    },
    DeleteRoomWatch {
        channel_id: String,
        watch_id: String,
    },
    UpsertSession(Box<SessionRow>),
    StopSession(String),
    DeleteSession(String),
    InsertTurn {
        session_id: String,
        next_turn_seq: u64,
        turn: SessionTurn,
        audience: TurnAudience,
    },
    InsertActivity {
        session_id: String,
        turn_seq: u64,
        call_id: Option<String>,
        kind: String,
        summary: String,
        code: Option<String>,
        language: Option<String>,
        output: Option<String>,
        display: Option<Display>,
        is_error: bool,
        timestamp_ms: u64,
    },
    ClaimTurn {
        parked: Option<u64>,
        session_id: String,
        turn_seq: u64,
        daemon_epoch_id: String,
    },
    ReleaseTurnClaim {
        session_id: String,
        turn_seq: u64,
        epoch: String,
        status: SessionStatus,
        clear_interrupted: bool,
        error: Option<String>,
        context_usage: Option<ContextUsage>,
    },
    UpdateDriverHandle {
        session_id: String,
        driver_handle_json: Option<String>,
    },
    SetChannelWorkspaces {
        channel_id: String,
        workspaces: Vec<ChannelWorkspace>,
        detached: Vec<String>,
        rev: u64,
        updated_at: u64,
    },
    SetChannelPinned {
        channel_id: String,
        pinned: bool,
    },
    AppendContextFrame(Box<context::NewContextFrame>),
    RotateSession {
        cwd: String,
        switch_guest: Option<SessionGuest>,
        session_id: String,
        active_checkpoint_id: String,
        updated_at: u64,
    },
    SetSessionCwd {
        session_id: String,
        cwd: String,
        active_checkpoint_id: String,
        deferred: bool,
        updated_at: u64,
    },
    SetPendingRotation {
        session_id: String,
        checkpoint_id: Option<String>,
    },
    DeleteSessionContext {
        session_id: String,
    },
    UpsertCompactionCeiling(CompactionCeilingRow),
    SetChannelArchived {
        hub: bool,
        channel_id: String,
        updated_at: u64,
        archived_at: Option<u64>,
    },
}

enum StoreCmd {
    DeleteChannel {
        id: String,
        reply: Sender<Result<(), String>>,
    },
    ResetSession {
        session_id: String,
        status: SessionStatus,
        updated_at: u64,
        reply: Sender<Result<(), String>>,
    },
    ResetChannel {
        channel: Box<ChannelRow>,
        retained: Option<RoomBindingRevision>,
        pruned_session_ids: Vec<String>,
        reset_session_ids: Vec<String>,
        reset_status: SessionStatus,
        reply: Sender<Result<(), String>>,
    },
    Janet(checkpoints::Command),
    Document(documents::Command),
    Pool(pool::Command),
    Nodes(nodes::Command),
    Restarts(restarts::Command),
    Skills(skills::Command),
    Context(context::Command),
    Write(Box<StoreOp>),
    Commit {
        op: Box<StoreOp>,
        reply: Sender<Result<(), String>>,
    },
    LoadPreludes(&'static str, Sender<Result<Vec<MountedPrelude>, String>>),
    LoadBackendPolicy(Sender<Result<BackendPolicy, String>>),
    LoadComms(Sender<Result<CommsSnapshot, String>>),
    LoadSessions(Sender<Result<SessionsSnapshot, String>>),
    HealthPing(tokio::sync::oneshot::Sender<bool>),
    AdoptLegacyGuest {
        guest: GuestId,
        session_ids: Option<Vec<String>>,
        reply: Sender<Result<(), String>>,
    },
    LoadCompactionCeilings(Sender<Result<Vec<CompactionCeilingRow>, String>>),
    LoadActivities {
        session_id: String,
        limit: usize,
        reply: Sender<Result<Vec<PersistedActivity>, String>>,
    },
    SummarizeSessionReplEvals {
        session_id: String,
        reply: Sender<Result<SessionReplEvalSummary, String>>,
    },
    ReconcileEpoch {
        current_epoch: String,
        reply: Sender<Result<EpochReconciliation, String>>,
    },
    Stats(Sender<Result<StorageStats, String>>),
    Gc {
        dry_run: bool,
        include_ephemeral: bool,
        full_vacuum: bool,
        reply: Sender<Result<GcReport, String>>,
    },
    Search {
        query: String,
        limit: usize,
        reply: Sender<Result<Vec<SearchHit>, String>>,
    },
    Flush(Sender<()>),
    Shutdown(Sender<()>),
}

pub struct StateStore {
    janet: std::sync::Arc<checkpoints::Registry>,
    objects: Option<std::sync::Arc<dyn object_store::ObjectStore>>,
    tx: Sender<StoreCmd>,
    worker: Mutex<Option<JoinHandle<()>>>,
    lock_guard: Mutex<Option<DbLockGuard>>,
    daemon_epoch_id: String,
    data_dir: Option<PathBuf>,
    persistent: bool,
    ephemeral_room_ttl_ms: u64,
    persistence: PersistenceConfig,
    pub(crate) max_blob_bytes: usize,
}

impl StateStore {
    /// Ephemeral in-memory store (used in unit tests or when `persistence.enabled == false`).
    pub fn in_memory() -> Self {
        Self::in_memory_with_config(PersistenceConfig {
            enabled: false,
            ..Default::default()
        })
    }

    pub fn in_memory_with_config(mut cfg: PersistenceConfig) -> Self {
        cfg.enabled = false;
        let conn = open_in_memory().expect("open in-memory cant store");
        let blobs =
            BlobStore::with_object_store(None, cfg.inline_threshold_bytes, cfg.max_blob_bytes);
        Self::spawn(conn, None, blobs, None, cfg, false, None)
    }

    /// Open the durable on-disk store according to `cfg` (returns in-memory store if disabled).
    pub fn open(cfg: &PersistenceConfig) -> Result<(Self, Option<String>), DbOpenError> {
        Self::open_with_lock_timeout(cfg, DEFAULT_DB_LOCK_TIMEOUT)
    }

    pub(crate) fn open_with_lock_timeout(
        cfg: &PersistenceConfig,
        lock_timeout: std::time::Duration,
    ) -> Result<(Self, Option<String>), DbOpenError> {
        if !cfg.enabled {
            return Ok((Self::in_memory_with_config(cfg.clone()), None));
        }
        let Some(data_dir) = cfg.resolved_data_dir() else {
            return Err(DbOpenError::NoDataDir);
        };
        let lock_path = data_dir.join("cant.db.lock");
        let lock_guard = DbLockGuard::acquire(&lock_path, lock_timeout)?;
        let db_path = data_dir.join("cant.db");
        let driver_sessions_dir = data_dir.join("driver-sessions");
        let (conn, notice) = open_or_recover_disk(&db_path, &lock_guard)?;
        let objects: std::sync::Arc<dyn object_store::ObjectStore> =
            std::sync::Arc::new(object_store::FsObjectStore::new(data_dir));
        let blobs = BlobStore::with_object_store(
            Some(objects),
            cfg.inline_threshold_bytes,
            cfg.max_blob_bytes,
        );
        let store = Self::spawn(
            conn,
            Some(db_path),
            blobs,
            Some(driver_sessions_dir),
            cfg.clone(),
            true,
            Some(lock_guard),
        );
        Ok((store, notice))
    }

    fn spawn(
        conn: Connection,
        db_path: Option<PathBuf>,
        blobs: BlobStore,
        driver_sessions_dir: Option<PathBuf>,
        cfg: PersistenceConfig,
        persistent: bool,
        lock_guard: Option<DbLockGuard>,
    ) -> Self {
        let daemon_epoch_id = format!("ep_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let _ = conn.execute(
            "INSERT INTO meta(key, value) VALUES ('daemon_epoch_id', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![&daemon_epoch_id],
        );
        let data_dir = db_path
            .as_ref()
            .and_then(|p| p.parent().map(Path::to_path_buf));
        let ephemeral_room_ttl_ms = cfg.ephemeral_room_ttl_ms();
        let persistence = cfg.clone();
        let max_blob_bytes = blobs.max_blob_bytes();
        let objects = blobs.objects().cloned();
        let (tx, rx) = mpsc::channel::<StoreCmd>();
        let registry = std::sync::Arc::new(checkpoints::Registry::default());
        let janet = registry.clone();
        let handle = std::thread::Builder::new()
            .name("cant-store".into())
            .spawn(move || {
                run_actor(conn, db_path, blobs, driver_sessions_dir, cfg, rx, registry);
            })
            .expect("spawn cant-store thread");
        Self {
            tx,
            janet,
            objects,
            worker: Mutex::new(Some(handle)),
            lock_guard: Mutex::new(lock_guard),
            daemon_epoch_id,
            data_dir,
            persistent,
            ephemeral_room_ttl_ms,
            persistence,
            max_blob_bytes,
        }
    }

    pub(crate) fn objects(&self) -> Option<std::sync::Arc<dyn object_store::ObjectStore>> {
        self.objects.clone()
    }

    pub fn ephemeral_room_ttl_ms(&self) -> u64 {
        self.ephemeral_room_ttl_ms
    }

    pub(crate) fn persistence_config(&self) -> &PersistenceConfig {
        &self.persistence
    }

    pub fn daemon_epoch_id(&self) -> &str {
        &self.daemon_epoch_id
    }

    pub fn is_persistent(&self) -> bool {
        self.persistent
    }

    pub fn data_dir(&self) -> Option<&Path> {
        self.data_dir.as_deref()
    }

    pub fn pi_session_path(&self, session_id: &str) -> Option<PathBuf> {
        if !self.persistent || session_id.contains('/') || session_id.is_empty() {
            return None;
        }
        let dir = self.data_dir.as_ref()?.join("driver-sessions").join("pi");
        let _ = std::fs::create_dir_all(&dir);
        Some(dir.join(format!("{session_id}.jsonl")))
    }

    /// Allocate a brand-new unused Pi JSONL session file path for a rotated session.
    /// Never reuses an existing file so Pi starts genuinely fresh instead of resuming.
    pub fn fresh_pi_session_path(&self, session_id: &str, checkpoint_id: &str) -> Option<PathBuf> {
        if !self.persistent || session_id.contains('/') || session_id.is_empty() {
            return None;
        }
        let dir = self.data_dir.as_ref()?.join("driver-sessions").join("pi");
        let _ = std::fs::create_dir_all(&dir);
        let safe_cp: String = checkpoint_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(32)
            .collect();
        let base = if safe_cp.is_empty() {
            format!("{session_id}-rot")
        } else {
            format!("{session_id}-{safe_cp}")
        };
        let candidate = dir.join(format!("{base}.jsonl"));
        if !candidate.exists() {
            return Some(candidate);
        }
        for _ in 0..8 {
            let nonce = &uuid::Uuid::new_v4().simple().to_string()[..8];
            let p = dir.join(format!("{base}-{nonce}.jsonl"));
            if !p.exists() {
                return Some(p);
            }
        }
        Some(dir.join(format!("{base}-{}.jsonl", uuid::Uuid::new_v4().simple())))
    }

    /// Remove the primary and any rotated Pi JSONL files belonging to `session_id`.
    pub fn remove_pi_session_files(&self, session_id: &str) {
        if !self.persistent || session_id.contains('/') || session_id.is_empty() {
            return;
        }
        let Some(data_dir) = self.data_dir.as_ref() else {
            return;
        };
        let pi_dir = data_dir.join("driver-sessions").join("pi");
        let exact = format!("{session_id}.jsonl");
        let prefix = format!("{session_id}-");
        if let Ok(entries) = std::fs::read_dir(&pi_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
                    if name == exact || (name.starts_with(&prefix) && name.ends_with(".jsonl")) {
                        let _ = std::fs::remove_file(&path);
                    }
                }
            }
        }
    }

    /// Best effort: enqueue without awaiting a commit.
    pub fn send(&self, op: StoreOp) {
        let _ = self.tx.send(StoreCmd::Write(Box::new(op)));
    }

    fn ask<T>(
        &self,
        command: impl FnOnce(Sender<Result<T, String>>) -> StoreCmd,
    ) -> Result<T, String> {
        let (reply, rx) = mpsc::channel();
        self.tx
            .send(command(reply))
            .map_err(|_| "store actor closed".to_owned())?;
        rx.recv().map_err(|_| "store actor dropped".to_owned())?
    }

    /// Run a single write in its own transaction and wait for the commit result.
    pub(crate) fn commit(&self, op: StoreOp) -> Result<(), String> {
        self.ask(|reply| StoreCmd::Commit {
            op: Box::new(op),
            reply,
        })
    }

    pub(crate) fn load_preludes(
        &self,
        language: &'static str,
    ) -> Result<Vec<MountedPrelude>, String> {
        self.ask(|reply| StoreCmd::LoadPreludes(language, reply))
    }

    pub fn load_comms_snapshot(&self) -> Result<CommsSnapshot, String> {
        self.ask(StoreCmd::LoadComms)
    }

    pub fn load_sessions_snapshot(&self) -> Result<SessionsSnapshot, String> {
        self.ask(StoreCmd::LoadSessions)
    }

    /// Apply an operator-confirmed guest before hydrating managed sessions.
    /// None selects bulk adoption. Only an explicit, nonempty list can resolve
    /// conflicting checkpoints; all named sessions must be unpinned.
    pub fn adopt_legacy_guest(
        &self,
        guest: GuestId,
        session_ids: Option<Vec<String>>,
    ) -> Result<(), String> {
        if !self.is_persistent() {
            return Err("legacy guest adoption requires a persistent store".into());
        }
        if !matches!(guest, GuestId::Janet | GuestId::Monty) {
            return Err("legacy managed sessions can only adopt janet or monty".into());
        }
        self.ask(|reply| StoreCmd::AdoptLegacyGuest {
            guest,
            session_ids,
            reply,
        })
    }

    pub fn load_compaction_ceilings(&self) -> Result<Vec<CompactionCeilingRow>, String> {
        self.ask(StoreCmd::LoadCompactionCeilings)
    }

    pub fn upsert_compaction_ceiling(&self, row: CompactionCeilingRow) -> Result<(), String> {
        self.commit(StoreOp::UpsertCompactionCeiling(row))
    }

    pub fn load_session_activities(
        &self,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<PersistedActivity>, String> {
        self.ask(|reply| StoreCmd::LoadActivities {
            session_id: session_id.to_string(),
            limit,
            reply,
        })
    }

    /// Compute privacy-safe aggregate REPL eval counters for `session_id` without
    /// loading prompts, code bodies, or error text.
    pub fn summarize_session_repl_evals(
        &self,
        session_id: &str,
    ) -> Result<SessionReplEvalSummary, String> {
        self.ask(|reply| StoreCmd::SummarizeSessionReplEvals {
            session_id: session_id.to_string(),
            reply,
        })
    }

    pub fn reconcile_previous_epoch(&self) -> Result<EpochReconciliation, String> {
        self.ask(|reply| StoreCmd::ReconcileEpoch {
            current_epoch: self.daemon_epoch_id.clone(),
            reply,
        })
    }

    pub fn storage_stats(&self) -> Result<StorageStats, String> {
        self.ask(StoreCmd::Stats)
    }

    /// Acknowledge only after prior writes have drained and the entire deletion commits.
    pub(crate) fn delete_channel(&self, id: &str) -> Result<(), String> {
        self.ask(|reply| StoreCmd::DeleteChannel {
            id: id.to_owned(),
            reply,
        })
    }

    /// Acknowledge only after prior writes have drained and the session reset commits.
    pub(crate) fn reset_session(
        &self,
        session_id: &str,
        status: SessionStatus,
        updated_at: u64,
    ) -> Result<(), String> {
        self.ask(|reply| StoreCmd::ResetSession {
            session_id: session_id.to_owned(),
            status,
            updated_at,
            reply,
        })
    }

    /// Acknowledge only after prior writes have drained and the room reset commits.
    pub(crate) fn reset_channel(
        &self,
        channel: ChannelRow,
        retained: Option<RoomBindingRevision>,
        pruned_session_ids: Vec<String>,
        reset_session_ids: Vec<String>,
        reset_status: SessionStatus,
    ) -> Result<(), String> {
        self.ask(|reply| StoreCmd::ResetChannel {
            channel: Box::new(channel),
            retained,
            pruned_session_ids,
            reset_session_ids,
            reset_status,
            reply,
        })
    }

    pub fn run_gc(&self, dry_run: bool) -> Result<GcReport, String> {
        self.ask(|reply| StoreCmd::Gc {
            dry_run,
            include_ephemeral: true,
            full_vacuum: true,
            reply,
        })
    }

    pub(crate) fn run_gc_without_ephemeral(
        &self,
        dry_run: bool,
        full_vacuum: bool,
    ) -> Result<GcReport, String> {
        self.ask(|reply| StoreCmd::Gc {
            dry_run,
            include_ephemeral: false,
            full_vacuum,
            reply,
        })
    }

    pub fn search_messages(&self, query: &str, limit: usize) -> Result<Vec<SearchHit>, String> {
        self.ask(|reply| StoreCmd::Search {
            query: query.to_string(),
            limit,
            reply,
        })
    }

    pub fn append_context_frame(
        &self,
        req: context::NewContextFrame,
    ) -> Result<context::ContextFrameMeta, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::AppendFrame {
                req: Box::new(req),
                reply,
            })
        })
    }

    pub fn list_context_frames(
        &self,
        session_id: &str,
        since_cp_id: Option<String>,
        kind: Option<context::FrameKind>,
        pinned: Option<bool>,
        limit: usize,
    ) -> Result<Vec<context::ContextFrameMeta>, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::ListFrames {
                session_id: session_id.to_owned(),
                since_cp_id,
                kind,
                pinned,
                limit,
                reply,
            })
        })
    }

    pub fn get_context_frame(&self, id: &str) -> Result<Option<context::ContextFrame>, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::GetFrame {
                id: id.to_owned(),
                reply,
            })
        })
    }

    pub fn set_context_frame_pinned(
        &self,
        session_id: &str,
        id: &str,
        pinned: bool,
    ) -> Result<bool, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::SetPinned {
                session_id: session_id.to_owned(),
                id: id.to_owned(),
                pinned,
                reply,
            })
        })
    }

    pub fn fold_context_frames(
        &self,
        session_id: &str,
        channel_id: Option<String>,
        ids: Vec<String>,
        as_text: String,
        created_at_ms: u64,
    ) -> Result<context::ContextFrameMeta, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::FoldFrames {
                session_id: session_id.to_owned(),
                channel_id,
                ids,
                as_text,
                created_at_ms,
                reply,
            })
        })
    }

    pub fn slice_context_frames(
        &self,
        session_id: &str,
        since_cp_id: Option<String>,
        kinds: Option<Vec<context::FrameKind>>,
        explicit_ids: Option<Vec<String>>,
        opts: context::SliceOptions,
    ) -> Result<context::SliceProjection, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::Slice {
                session_id: session_id.to_owned(),
                since_cp_id,
                kinds,
                explicit_ids,
                opts: Box::new(opts),
                reply,
            })
        })
    }

    pub fn create_context_checkpoint(
        &self,
        req: context::CreateCheckpointRequest,
    ) -> Result<context::ContextCheckpoint, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::CreateCheckpoint {
                req: Box::new(req),
                reply,
            })
        })
    }

    pub fn list_context_checkpoints(
        &self,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<context::ContextCheckpointMeta>, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::ListCheckpoints {
                session_id: session_id.to_owned(),
                limit,
                reply,
            })
        })
    }

    pub fn get_context_checkpoint(
        &self,
        id: &str,
    ) -> Result<Option<context::ContextCheckpoint>, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::GetCheckpoint {
                id: id.to_owned(),
                reply,
            })
        })
    }

    pub fn clone_checkpoint_for_branch(
        &self,
        src_cp_id: &str,
        src_session_id: &str,
        dst_session_id: &str,
        dst_channel_id: Option<String>,
        created_at_ms: u64,
    ) -> Result<context::ContextCheckpoint, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::CloneCheckpointForBranch {
                src_cp_id: src_cp_id.to_owned(),
                src_session_id: src_session_id.to_owned(),
                dst_session_id: dst_session_id.to_owned(),
                dst_channel_id,
                created_at_ms,
                reply,
            })
        })
    }

    pub fn consume_pending_checkpoint_seed(
        &self,
        session_id: &str,
        expected_cp_id: &str,
    ) -> Result<String, String> {
        self.ask(|reply| {
            StoreCmd::Context(context::Command::ConsumePendingSeed {
                session_id: session_id.to_owned(),
                expected_cp_id: expected_cp_id.to_owned(),
                reply,
            })
        })
    }

    /// Lightweight async probe routed through the SQLite actor thread.
    /// Returns `true` only if the actor loop and SQLite connection respond.
    pub async fn health_ping(&self) -> bool {
        let (tx, rx) = tokio::sync::oneshot::channel();
        if self.tx.send(StoreCmd::HealthPing(tx)).is_err() {
            return false;
        }
        rx.await.unwrap_or(false)
    }

    pub fn flush(&self) {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(StoreCmd::Flush(tx)).is_ok() {
            let _ = rx.recv();
        }
    }

    pub fn shutdown(&self) {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(StoreCmd::Shutdown(tx)).is_ok() {
            let _ = rx.recv();
        }
        if let Ok(mut guard) = self.worker.lock() {
            if let Some(h) = guard.take() {
                let _ = h.join();
            }
        }
        if let Ok(mut lock) = self.lock_guard.lock() {
            let _ = lock.take();
        }
    }
}

impl Drop for StateStore {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run_actor(
    mut conn: Connection,
    db_path: Option<PathBuf>,
    blobs: BlobStore,
    driver_sessions_dir: Option<PathBuf>,
    cfg: PersistenceConfig,
    rx: Receiver<StoreCmd>,
    janet: std::sync::Arc<checkpoints::Registry>,
) {
    while let Ok(cmd) = rx.recv() {
        match cmd {
            StoreCmd::Write(first_op) => {
                // Coalesce burst writes into a single SQLite transaction.
                let mut batch = vec![*first_op];
                let mut deferred: Option<StoreCmd> = None;
                while batch.len() < 128 {
                    match rx.try_recv() {
                        Ok(StoreCmd::Write(op)) => batch.push(*op),
                        Ok(other) => {
                            deferred = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                match apply_batch_collecting(
                    &mut conn,
                    &blobs,
                    &batch,
                    cfg.max_context_frames_per_session,
                ) {
                    Err(e) => eprintln!("cant-store write error: {e}"),
                    Ok(revoked_blobs) => {
                        checkpoints::sidecar::delete_sidecars_from(
                            blobs.objects().map(|o| o.as_ref()),
                            &revoked_blobs,
                        );
                        for op in &batch {
                            janet.committed(&conn, op);
                        }
                    }
                }
                if let Some(next) = deferred {
                    if handle_control(
                        next,
                        &mut conn,
                        db_path.as_deref(),
                        &blobs,
                        driver_sessions_dir.as_deref(),
                        &cfg,
                        &janet,
                    ) {
                        break;
                    }
                }
            }
            other => {
                if handle_control(
                    other,
                    &mut conn,
                    db_path.as_deref(),
                    &blobs,
                    driver_sessions_dir.as_deref(),
                    &cfg,
                    &janet,
                ) {
                    break;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_control(
    cmd: StoreCmd,
    conn: &mut Connection,
    db_path: Option<&Path>,
    blobs: &BlobStore,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    janet: &checkpoints::Registry,
) -> bool {
    let objects = blobs.objects().map(|o| o.as_ref());
    match cmd {
        StoreCmd::Janet(command) => {
            command.execute(conn, janet, cfg, blobs);
            false
        }
        // run_actor always handles Write itself, including deferred batches.
        StoreCmd::Write(_) => unreachable!("batched by run_actor"),
        StoreCmd::Commit { op, reply } => {
            let result = match apply_batch_collecting(
                conn,
                blobs,
                std::slice::from_ref(&op),
                cfg.max_context_frames_per_session,
            ) {
                Ok(revoked_blobs) => {
                    checkpoints::sidecar::delete_sidecars_from(objects, &revoked_blobs);
                    janet.committed(conn, &op);
                    Ok(())
                }
                Err(e) => Err(e),
            };
            let _ = reply.send(result);
            false
        }
        StoreCmd::Pool(command) => {
            command.execute(conn);
            false
        }
        StoreCmd::Nodes(command) => {
            command.execute(conn);
            false
        }
        StoreCmd::Document(command) => {
            command.execute(conn);
            false
        }
        StoreCmd::Restarts(command) => {
            command.execute(conn);
            false
        }
        StoreCmd::Skills(command) => {
            command.execute(conn);
            false
        }
        StoreCmd::Context(command) => {
            command.execute(conn, blobs, cfg.max_context_frames_per_session);
            false
        }
        StoreCmd::LoadPreludes(language, reply) => {
            let _ = reply.send(load_preludes(conn, language));
            false
        }
        StoreCmd::LoadBackendPolicy(reply) => {
            let _ = reply.send(backend::load(conn));
            false
        }
        StoreCmd::LoadComms(reply) => {
            let _ = reply.send(load_comms(conn, blobs));
            false
        }
        StoreCmd::LoadSessions(reply) => {
            let _ = reply.send(load_sessions(conn, blobs));
            false
        }
        StoreCmd::AdoptLegacyGuest {
            guest,
            session_ids,
            reply,
        } => {
            let _ = reply.send(adopt_legacy_guest(conn, guest, session_ids.as_deref()));
            false
        }
        StoreCmd::LoadCompactionCeilings(reply) => {
            let _ = reply.send(load_compaction_ceilings(conn));
            false
        }
        StoreCmd::LoadActivities {
            session_id,
            limit,
            reply,
        } => {
            let _ = reply.send(load_activities(conn, blobs, &session_id, limit));
            false
        }
        StoreCmd::SummarizeSessionReplEvals { session_id, reply } => {
            let _ = reply.send(summarize_session_repl_evals(conn, &session_id));
            false
        }
        StoreCmd::ReconcileEpoch {
            current_epoch,
            reply,
        } => {
            let _ = reply.send(reconcile_epoch(conn, &current_epoch));
            false
        }
        StoreCmd::Stats(reply) => {
            let _ = reply.send(compute_stats(
                conn,
                db_path,
                blobs,
                driver_sessions_dir,
                cfg,
                Some(janet),
                now_ms(),
            ));
            false
        }
        StoreCmd::DeleteChannel { id, reply } => {
            let result = (|| {
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let revoked_blobs = gc::delete_channel_and_fts(&tx, &id)?;
                tx.commit().map_err(|e| e.to_string())?;
                checkpoints::sidecar::delete_sidecars_from(objects, &revoked_blobs);
                janet.revoke_home(&id);
                Ok(())
            })();
            let _ = reply.send(result);
            false
        }
        StoreCmd::ResetSession {
            session_id,
            status,
            updated_at,
            reply,
        } => {
            let result = (|| {
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let revoked_blobs =
                    gc::reset_session_tx(&tx, &session_id, status_to_str(status), updated_at)?;
                tx.commit().map_err(|e| e.to_string())?;
                checkpoints::sidecar::delete_sidecars_from(objects, &revoked_blobs);
                janet.revoke_owner(&session_id);
                Ok(())
            })();
            let _ = reply.send(result);
            false
        }
        StoreCmd::ResetChannel {
            channel,
            retained,
            pruned_session_ids,
            reset_session_ids,
            reset_status,
            reply,
        } => {
            let result = (|| {
                let tx = conn.transaction().map_err(|e| e.to_string())?;
                let id = channel.id.clone();
                let mut revoked_blobs = gc::reset_channel_tx(
                    &tx,
                    &channel,
                    retained.as_ref(),
                    &pruned_session_ids,
                    &reset_session_ids,
                    status_to_str(reset_status),
                )?;
                apply_op_collecting(
                    &tx,
                    blobs,
                    &StoreOp::UpsertChannel(*channel),
                    cfg.max_context_frames_per_session,
                    &mut revoked_blobs,
                )?;
                tx.commit().map_err(|e| e.to_string())?;
                checkpoints::sidecar::delete_sidecars_from(objects, &revoked_blobs);
                janet.revoke_home(&id);
                Ok(())
            })();
            let _ = reply.send(result);
            false
        }
        StoreCmd::Gc {
            dry_run,
            include_ephemeral,
            full_vacuum,
            reply,
        } => {
            let result = run_gc_with_options(
                conn,
                db_path,
                blobs,
                driver_sessions_dir,
                cfg,
                Some(janet),
                GcOptions {
                    now_ms: now_ms(),
                    dry_run,
                    include_ephemeral,
                    full_vacuum,
                },
            );
            if !dry_run {
                janet.prune(conn);
            }
            let _ = reply.send(result);
            false
        }
        StoreCmd::Search {
            query,
            limit,
            reply,
        } => {
            let _ = reply.send(search_fts(conn, &query, limit));
            false
        }
        StoreCmd::HealthPing(reply) => {
            let ok = conn
                .query_row("SELECT 1", [], |r| r.get::<_, i64>(0))
                .is_ok();
            let _ = reply.send(ok);
            false
        }
        StoreCmd::Flush(reply) => {
            let _ = reply.send(());
            false
        }
        StoreCmd::Shutdown(reply) => {
            janet.revoke_all();
            if db_path.is_some() {
                let freelist: u64 = conn
                    .pragma_query_value(None, "freelist_count", |r| r.get::<_, i64>(0))
                    .unwrap_or(0)
                    .max(0) as u64;
                let pages = freelist.min(gc::PERIODIC_VACUUM_MAX_PAGES);
                gc::run_incremental_vacuum(conn, Some(pages));
                let _ = conn.execute_batch(
                    "PRAGMA main.wal_checkpoint(TRUNCATE);
                     PRAGMA local.wal_checkpoint(TRUNCATE);
                     PRAGMA optimize;",
                );
            }
            let _ = reply.send(());
            true
        }
    }
}

fn record_blob_meta(conn: &Connection, hash: &str, raw_bytes: usize, compressed_bytes: usize) {
    let ts = now_ms() as i64;
    let _ = conn.execute(
        "INSERT INTO blobs(hash, raw_bytes, compressed_bytes, created_at, last_accessed_at)
         VALUES (?1, ?2, ?3, ?4, ?4)
         ON CONFLICT(hash) DO UPDATE SET last_accessed_at = excluded.last_accessed_at",
        params![hash, raw_bytes as i64, compressed_bytes as i64, ts],
    );
}

fn apply_batch_collecting(
    conn: &mut Connection,
    blobs: &BlobStore,
    ops: &[StoreOp],
    max_context_frames: usize,
) -> Result<Vec<String>, String> {
    let tx = conn
        .transaction()
        .map_err(|e| format!("begin write tx: {e}"))?;
    let mut revoked_blobs = Vec::new();
    for op in ops {
        apply_op_collecting(&tx, blobs, op, max_context_frames, &mut revoked_blobs)?;
    }
    tx.commit().map_err(|e| format!("commit write tx: {e}"))?;
    Ok(revoked_blobs)
}

#[cfg(test)]
fn apply_batch(
    conn: &mut Connection,
    blobs: &BlobStore,
    ops: &[StoreOp],
    max_context_frames: usize,
) -> Result<(), String> {
    apply_batch_collecting(conn, blobs, ops, max_context_frames).map(|_| ())
}

impl ChannelRow {
    fn protected(&self) -> bool {
        self.kind == ChannelKind::Direct || self.visibility == ChannelVisibility::Private
    }
}

fn kind_to_str(kind: ChannelKind) -> &'static str {
    match kind {
        ChannelKind::Direct => "direct",
        ChannelKind::Room => "room",
    }
}

fn str_to_kind(s: &str) -> ChannelKind {
    match s {
        "direct" => ChannelKind::Direct,
        _ => ChannelKind::Room,
    }
}

fn role_to_str(role: AgentRole) -> &'static str {
    match role {
        AgentRole::Peer => "peer",
        AgentRole::Steward => "steward",
    }
}

fn str_to_role(s: &str) -> AgentRole {
    match s {
        "steward" => AgentRole::Steward,
        _ => AgentRole::Peer,
    }
}

fn status_to_str(status: SessionStatus) -> &'static str {
    serde_json::to_value(status)
        .ok()
        .and_then(|v| {
            v.as_str().map(|s| match s {
                "starting" => "starting",
                "idle" => "idle",
                "running" => "running",
                "waiting_permission" => "waiting_permission",
                "stopped" => "stopped",
                "error" => "error",
                "hibernated" => "hibernated",
                "interrupted" => "interrupted",
                _ => "idle",
            })
        })
        .unwrap_or("idle")
}

fn str_to_status(s: &str) -> SessionStatus {
    serde_json::from_value(serde_json::Value::String(s.to_string())).unwrap_or(SessionStatus::Idle)
}

fn op_to_str(op: RoomChangeOp) -> &'static str {
    match op {
        RoomChangeOp::Added => "added",
        RoomChangeOp::Updated => "updated",
        RoomChangeOp::Removed => "removed",
    }
}

fn str_to_op(s: &str) -> RoomChangeOp {
    match s {
        "added" => RoomChangeOp::Added,
        "removed" => RoomChangeOp::Removed,
        _ => RoomChangeOp::Updated,
    }
}

// SQLite triggers may return success with zero affected rows (RAISE(IGNORE)).
// Never let a dependent write commit unless its prerequisite actually happened.
fn require_one(rows: usize, operation: &str) -> Result<(), String> {
    if rows == 1 {
        Ok(())
    } else {
        Err(format!("{operation}: expected one row, got {rows}"))
    }
}

// A scoped delete can legitimately affect zero rows. Verify its postcondition
// before committing so a trigger cannot silently ignore even one revocation.
fn revoke_all(conn: &Connection, scope: &str, args: &[&dyn rusqlite::ToSql]) -> Result<(), String> {
    conn.execute(&format!("DELETE FROM {scope}"), args)
        .map_err(|e| e.to_string())?;
    let remaining: bool = conn
        .query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM {scope})"),
            args,
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    if remaining {
        return Err("Revocation rejected".into());
    }
    Ok(())
}

/// Authority loss (unlike REPL reset/close) revokes admissions and images
/// with the same scope predicate in the same transaction.
fn revoke_workspaces(
    conn: &Connection,
    where_clause: &'static str,
    args: &[&dyn rusqlite::ToSql],
) -> Result<Vec<String>, String> {
    checkpoints::revoke_admissions(conn, where_clause, args)?;
    delete_checkpoints(conn, where_clause, args)
}

/// Delete matching rows from `repl_checkpoints`, verifying the postcondition so a
/// trigger cannot silently ignore revocation, and return their sidecar `blob_id`s
/// for post-commit file cleanup.
fn delete_checkpoints(
    conn: &Connection,
    where_clause: &'static str,
    args: &[&dyn rusqlite::ToSql],
) -> Result<Vec<String>, String> {
    let mut blob_ids = Vec::new();
    {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT blob_id FROM repl_checkpoints WHERE blob_id IS NOT NULL AND ({where_clause})"
            ))
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(args, |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())?;
        for id in rows.flatten() {
            blob_ids.push(id);
        }
    }
    revoke_all(
        conn,
        &format!("repl_checkpoints WHERE {where_clause}"),
        args,
    )?;
    Ok(blob_ids)
}

fn apply_op(
    conn: &Connection,
    blobs: &BlobStore,
    op: &StoreOp,
    max_context_frames: usize,
) -> Result<(), String> {
    let mut ignored = Vec::new();
    apply_op_collecting(conn, blobs, op, max_context_frames, &mut ignored)
}

fn apply_op_collecting(
    conn: &Connection,
    blobs: &BlobStore,
    op: &StoreOp,
    max_context_frames: usize,
    revoked_blobs: &mut Vec<String>,
) -> Result<(), String> {
    match op {
        StoreOp::MountPrelude(p) => {
            conn.execute(
                "INSERT OR REPLACE INTO mounted_preludes
                (name, language, preview_kinds_json, source, exports_json, sha256, updated_ms)
                VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    p.name,
                    p.language,
                    serde_json::to_string(&p.preview_kinds).map_err(|e| e.to_string())?,
                    p.source,
                    serde_json::to_string(&p.exports).map_err(|e| e.to_string())?,
                    p.sha256,
                    now_ms()
                ],
            )
            .map_err(|e| e.to_string())?;
        }
        StoreOp::UnmountPrelude { language, name } => {
            conn.execute(
                "DELETE FROM mounted_preludes WHERE language=?1 AND name=?2",
                params![language, name],
            )
            .map_err(|e| e.to_string())?;
        }
        StoreOp::RequireUnmanaged(sid) => {
            let managed: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1)",
                    [sid],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            if managed {
                return Err("Cannot forget a managed session.".into());
            }
        }
        StoreOp::LeaveRoom(row, sid) => {
            gc::prune_recovery_child(conn, sid, Some(&row.id))?;
            apply_op_collecting(
                conn,
                blobs,
                &if row.protected() {
                    StoreOp::ChangeChannelRoute(row.clone())
                } else {
                    StoreOp::UpsertChannel(row.clone())
                },
                max_context_frames,
                revoked_blobs,
            )?;
            conn.execute(
                "UPDATE sessions SET left_room=1 WHERE id=?1 AND channel_id=?2",
                params![sid, row.id],
            )
            .map_err(|e| e.to_string())?;
            let home: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND channel_id=?2)",
                    params![sid, row.id],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            if home {
                revoked_blobs.extend(revoke_workspaces(
                    conn,
                    "home=?1 AND owner=?2",
                    params![row.id, sid],
                )?);
            }
            let room = (!home).then_some(row.id.as_str());
            revoke_all(
                conn,
                "room_env_watches WHERE watcher_session_id=?1 AND (?2 IS NULL OR channel_id=?2)",
                params![sid, room],
            )?;
            revoke_all(conn, "coordination WHERE (recipient=?1 OR child_id=?1) AND (?2 IS NULL OR channel_id=?2)", params![sid, room])?;
        }
        StoreOp::RevokePeer {
            session_id,
            public_only,
        } => {
            gc::prune_recovery_child(conn, session_id, None)?;
            // A managed home requires membership even in a public room.
            revoked_blobs.extend(revoke_workspaces(
                conn,
                "owner=?1 AND home IS NOT NULL AND
                 (NOT ?2 OR home IN (SELECT id FROM channels WHERE private=0))",
                params![session_id, public_only],
            )?);
            revoke_all(
                conn,
                "room_env_watches WHERE watcher_session_id=?1 AND
                (NOT ?2 OR channel_id IN (SELECT id FROM channels WHERE private=0))",
                params![session_id, public_only],
            )?;
            revoke_all(
                conn,
                "coordination WHERE recipient=?1 OR child_id=?1",
                params![session_id],
            )?;
        }
        StoreOp::Atomic(ops) => {
            for op in ops {
                apply_op_collecting(conn, blobs, op, max_context_frames, revoked_blobs)?;
            }
        }
        StoreOp::DisarmWatch(key) => {
            let n = conn
                .execute(
                    "DELETE FROM room_env_watches WHERE channel_id=?1 AND watch_id=?2
                 AND watcher_session_id=?3 AND once=1",
                    params![key.room, key.cause, key.recipient],
                )
                .map_err(|e| e.to_string())?;
            require_one(n, "disarm watch")?;
        }
        StoreOp::FenceRecovery(fence) => {
            // All or nothing: stale snapshots cannot spend a recovery attempt.
            if let Some((id, seq)) = &fence.recipient {
                let n = match &fence.room {
                    Some(room) => conn.execute(
                        "UPDATE sessions SET recovery_attempted_seq = ?2
                        WHERE id = ?1 AND interrupted_turn_seq = ?2 AND channel_id = ?3
                        AND status = 'interrupted' AND recovery_attempted_seq IS NOT ?2",
                        params![id, seq, room],
                    ),
                    None => conn.execute(
                        "UPDATE sessions SET recovery_attempted_seq = ?2
                        WHERE id = ?1 AND interrupted_turn_seq = ?2 AND channel_id IS NULL
                        AND status = 'interrupted' AND recovery_attempted_seq IS NOT ?2",
                        params![id, seq],
                    ),
                }
                .map_err(|e| e.to_string())?;
                if n != 1 {
                    return Err("Recovery snapshot changed".into());
                }
            }
            if !fence.children.is_empty() {
                let Some(room) = &fence.room else {
                    return Err("Child recovery requires a room".into());
                };
                for child in &fence.children {
                    let n = conn
                        .execute(
                            "UPDATE sessions SET recovery_attempted_seq = ?2
                            WHERE id = ?1 AND interrupted_turn_seq = ?2 AND channel_id = ?3
                            AND parent_session_id = ?4 AND status = 'interrupted' AND role = 'peer'
                            AND recovery_attempted_seq IS NOT ?2",
                            params![child.id, child.seq, room, child.parent],
                        )
                        .map_err(|e| e.to_string())?;
                    if n != 1 {
                        return Err("Recovery snapshot changed".into());
                    }
                }
            }
        }
        StoreOp::PutNotice(key, pending) => {
            let notice = &pending.notice;
            let child = match notice {
                Coordination::ChildEnded { child_id, .. } => Some(child_id),
                _ => None,
            };
            let json = serde_json::to_string(notice).map_err(|e| e.to_string())?;
            let n = conn.execute(
                "INSERT INTO coordination(channel_id, recipient, cause, revision, payload, child_id, wake_eligible, queue_order)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) ON CONFLICT(channel_id, recipient, cause) DO UPDATE
                SET revision=excluded.revision, payload=excluded.payload, wake_eligible=excluded.wake_eligible
                WHERE coordination.queue_order=excluded.queue_order",
                params![key.room, key.recipient, key.cause, notice.revision(), json, child, pending.wake, pending.order],
            )
            .map_err(|e| e.to_string())?;
            require_one(n, "put notice")?;
        }
        StoreOp::DeleteNotice(key, revision) => {
            let n = conn.execute(
                "DELETE FROM coordination WHERE channel_id IS ?1 AND recipient=?2 AND cause=?3 AND revision=?4",
                params![key.room,key.recipient,key.cause,revision],
            ).map_err(|e|e.to_string())?;
            if n != 1 {
                return Err("Pending notice changed".into());
            }
        }
        StoreOp::SetNextChannelNum(n) => {
            let n = conn
                .execute(
                    "INSERT INTO meta(key, value) VALUES ('next_channel_num', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![n.to_string()],
                )
                .map_err(|e| format!("set next_channel_num: {e}"))?;
            require_one(n, "set next_channel_num")?;
        }
        StoreOp::UpsertChannel(row)
        | StoreOp::ChangeChannelRoute(row)
        | StoreOp::PrivatizeChannel(row) => {
            let ws_json = serde_json::to_string(&row.workspaces).unwrap_or_else(|_| "[]".into());
            let prompts_json = row
                .prompts
                .as_ref()
                .and_then(|p| serde_json::to_string(p).ok());
            let members_vec: Vec<&String> = row.members.iter().collect();
            let members_json = serde_json::to_string(&members_vec).unwrap_or_else(|_| "[]".into());
            let read_json =
                serde_json::to_string(&row.read_cursors).unwrap_or_else(|_| "{}".into());
            let notif_json =
                serde_json::to_string(&row.notified_cursors).unwrap_or_else(|_| "{}".into());
            let n = conn.execute(
                "INSERT INTO channels(
                    id, kind, name, topic, closed, summary, pinned, archived_at,
                    workspaces_json, members_json, read_cursors_json, notified_cursors_json,
                    next_seq, env_rev, next_watch_seq, created_at, updated_at, prompts_json, private, group_name, workspaces_rev, is_hub, ephemeral
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23)
                 ON CONFLICT(id) DO UPDATE SET
                    kind=excluded.kind, name=excluded.name, topic=excluded.topic,
                    closed=excluded.closed, summary=excluded.summary,
                    pinned=excluded.pinned, archived_at=excluded.archived_at,
                    workspaces_json=excluded.workspaces_json,
                    group_name=excluded.group_name, workspaces_rev=excluded.workspaces_rev,
                    is_hub=excluded.is_hub, ephemeral=excluded.ephemeral,
                    members_json=excluded.members_json,
                    read_cursors_json=excluded.read_cursors_json,
                    notified_cursors_json=excluded.notified_cursors_json,
                    next_seq=excluded.next_seq, env_rev=excluded.env_rev,
                    next_watch_seq=excluded.next_watch_seq,
                    updated_at=excluded.updated_at,
                    prompts_json=excluded.prompts_json, private=excluded.private",
                params![
                    row.id,
                    kind_to_str(row.kind),
                    row.name,
                    row.topic,
                    row.closed as i64,
                    row.summary,
                    row.pinned as i64,
                    row.archived_at.map(|v| v as i64),
                    ws_json,
                    members_json,
                    read_json,
                    notif_json,
                    row.next_seq as i64,
                    row.env_rev as i64,
                    row.next_watch_seq as i64,
                    row.created_at as i64,
                    row.updated_at as i64,
                    prompts_json,
                    row.visibility == ChannelVisibility::Private,
                    row.group, row.workspaces_rev, row.hub, row.ephemeral as i64,
                ],
            )
            .map_err(|e| format!("upsert channel {}: {e}", row.id))?;
            require_one(n, "upsert channel")?;
            if row.closed {
                revoked_blobs.extend(revoke_workspaces(conn, "home = ?1", params![row.id])?);
                revoke_all(conn, "room_env_watches WHERE managed_session_id IN (SELECT id FROM sessions WHERE channel_id=?1)", params![row.id])?;
                revoke_all(
                    conn,
                    "coordination WHERE channel_id=?1
                     OR recipient IN (SELECT id FROM sessions WHERE channel_id=?1)",
                    params![row.id],
                )?;
            }
            if matches!(
                op,
                StoreOp::ChangeChannelRoute(_) | StoreOp::PrivatizeChannel(_)
            ) && row.protected()
            {
                // The original viewer and (for aliases) the managed home owner
                // must both still be admitted. Never revive an image on rejoin.
                revoked_blobs.extend(revoke_workspaces(
                    conn,
                    "home=?1 AND
                     (sid NOT IN (SELECT value FROM json_each(?2)) OR
                     (owner IS NOT NULL AND owner NOT IN (SELECT value FROM json_each(?2))))",
                    params![row.id, members_json],
                )?);
            }
            if matches!(op, StoreOp::PrivatizeChannel(_)) {
                revoke_all(
                    conn,
                    "room_env_watches WHERE channel_id = ?1
                     AND watcher_session_id NOT IN (SELECT value FROM json_each(?2))",
                    params![row.id, members_json],
                )?;
                revoke_all(
                    conn,
                    "coordination WHERE channel_id=?1
                     AND recipient NOT IN (SELECT value FROM json_each(?2))",
                    params![row.id, members_json],
                )?;
            }
        }
        StoreOp::SetDefaultBackend(guest) => backend::set_default(conn, *guest)?,
        StoreOp::SetChannelBackend { channel_id, guest } => {
            backend::set_channel(conn, channel_id, *guest)?;
        }
        StoreOp::SetWorkbenchSkills {
            channel_id,
            documents,
        } => {
            let json = serde_json::to_string(documents).map_err(|e| e.to_string())?;
            conn.execute(
                "UPDATE channels SET workbench_skills_json = ?2 WHERE id = ?1",
                params![channel_id, json],
            )
            .map_err(|e| format!("save workbench skills: {e}"))?;
        }
        StoreOp::InsertMessage {
            channel_id,
            message,
        } => {
            let payload = blobs.put_text(&message.body)?;
            if let Some(ref h) = payload.blob_hash {
                record_blob_meta(conn, h, payload.raw_bytes, payload.compressed_bytes);
            }
            let n = conn
                .execute(
                    "INSERT OR REPLACE INTO channel_messages(
                    channel_id, seq, from_id, from_handle, body, body_blob_hash, body_raw_bytes,
                    timestamp_ms, history_json, reply_position_json, origin_json
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![
                        channel_id,
                        message.seq as i64,
                        message.from,
                        message.from_handle,
                        payload.inline_text,
                        payload.blob_hash,
                        payload.raw_bytes as i64,
                        message.timestamp_ms as i64,
                        message
                            .history
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(|e| format!("serialize historical origin: {e}"))?,
                        message
                            .reply_position
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(|e| format!("serialize reply position: {e}"))?,
                        message
                            .origin
                            .as_ref()
                            .map(serde_json::to_string)
                            .transpose()
                            .map_err(|e| format!("serialize message origin: {e}"))?,
                    ],
                )
                .map_err(|e| format!("insert message {channel_id}#{}: {e}", message.seq))?;
            require_one(n, "insert message")?;
            // A bulk import already wrote its final sequence and activity time.
            if message.history.is_none() {
                let _ = conn.execute(
                    "UPDATE channels SET next_seq = MAX(next_seq, ?2), updated_at = ?3 WHERE id = ?1",
                    params![channel_id, message.seq as i64, message.timestamp_ms as i64],
                );
            }
            // Index intentional chat message in FTS5 (capped at 64 KiB).
            let fts_body = if message.body.len() <= MAX_FTS_BODY_BYTES {
                &message.body
            } else {
                let mut end = MAX_FTS_BODY_BYTES;
                while end > 0 && !message.body.is_char_boundary(end) {
                    end -= 1;
                }
                &message.body[..end]
            };
            let rowid: Option<i64> = conn
                .query_row(
                    "SELECT rowid FROM channel_messages WHERE channel_id = ?1 AND seq = ?2",
                    params![channel_id, message.seq as i64],
                    |r| r.get(0),
                )
                .optional()
                .unwrap_or(None);
            if let Some(rid) = rowid {
                let _ = conn.execute(
                    "DELETE FROM local.search_fts WHERE rowid = ?1",
                    params![rid],
                );
                let _ = conn.execute(
                    "INSERT INTO local.search_fts(rowid, from_handle, body) VALUES (?1, ?2, ?3)",
                    params![rid, message.from_handle, fts_body],
                );
            }
        }
        StoreOp::UpsertRoomBinding {
            channel_id,
            env_rev,
            binding,
            change,
        } => {
            let raw_kind = serde_json::to_string(&binding.kind)
                .map_err(|e| format!("serialize room binding {}: {e}", binding.key))?;
            let payload = blobs.put_text(&raw_kind)?;
            if let Some(ref h) = payload.blob_hash {
                record_blob_meta(conn, h, payload.raw_bytes, payload.compressed_bytes);
            }
            conn.execute(
                "INSERT INTO room_env_bindings(
                    channel_id, key, kind_json, value_blob_hash, value_raw_bytes,
                    owner_handle, owner_session_id, doc, shape, rev, updated_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
                 ON CONFLICT(channel_id, key) DO UPDATE SET
                    kind_json=excluded.kind_json,
                    value_blob_hash=excluded.value_blob_hash,
                    value_raw_bytes=excluded.value_raw_bytes,
                    owner_handle=excluded.owner_handle,
                    owner_session_id=excluded.owner_session_id,
                    doc=excluded.doc, shape=excluded.shape,
                    rev=excluded.rev, updated_ms=excluded.updated_ms",
                params![
                    channel_id,
                    binding.key,
                    payload.inline_text,
                    payload.blob_hash,
                    payload.raw_bytes as i64,
                    binding.owner_handle,
                    binding.owner_session_id,
                    binding.doc,
                    binding.shape,
                    binding.rev as i64,
                    binding.updated_ms as i64,
                ],
            )
            .map_err(|e| format!("upsert room binding {}: {e}", binding.key))?;
            insert_room_change(conn, channel_id, *env_rev, change)?;
        }
        StoreOp::DeleteRoomBinding {
            channel_id,
            env_rev,
            key,
            change,
        } => {
            conn.execute(
                "DELETE FROM room_env_bindings WHERE channel_id = ?1 AND key = ?2",
                params![channel_id, key],
            )
            .map_err(|e| format!("delete room binding {key}: {e}"))?;
            insert_room_change(conn, channel_id, *env_rev, change)?;
        }
        StoreOp::UpsertRoomWatch {
            channel_id,
            next_watch_seq,
            watch,
        } => {
            conn.execute(
                "INSERT OR REPLACE INTO room_env_watches(
                    channel_id, watch_id, watcher_session_id, watcher_handle,
                    pattern_json, filter_json, once, note, managed_session_id
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,(SELECT id FROM sessions WHERE id=?3))",
                params![
                    channel_id,
                    watch.watch_id,
                    watch.watcher_session_id,
                    watch.watcher_handle,
                    watch.pattern_json,
                    watch.filter_json,
                    watch.once as i64,
                    watch.note,
                ],
            )
            .map_err(|e| format!("upsert room watch: {e}"))?;
            conn.execute(
                "UPDATE channels SET next_watch_seq = MAX(next_watch_seq, ?2) WHERE id = ?1",
                params![channel_id, *next_watch_seq as i64],
            )
            .map_err(|e| e.to_string())?;
        }
        StoreOp::DeleteRoomWatch {
            channel_id,
            watch_id,
        } => {
            let n = conn
                .execute(
                    "DELETE FROM room_env_watches WHERE channel_id = ?1 AND watch_id = ?2",
                    params![channel_id, watch_id],
                )
                .map_err(|e| e.to_string())?;
            require_one(n, "delete room watch")?;
        }
        StoreOp::UpsertSession(row) => {
            let available_models_json: Option<String> = if row.summary.available_models.is_empty() {
                None
            } else {
                serde_json::to_string(&row.summary.available_models).ok()
            };
            let context_usage_json: Option<String> = row
                .summary
                .context_usage
                .as_ref()
                .and_then(|u| serde_json::to_string(u).ok());
            conn.execute(
                "INSERT INTO sessions(
                    id, channel_id, parent_session_id, driver, cwd, model, available_models_json,
                    handle, role, status,
                    daemon_epoch_id, driver_handle_json, in_flight_turn_seq, interrupted_turn_seq,
                    resume_mode, system_prompt, last_error, next_turn_seq, created_at, updated_at,
                    context_usage_json, active_checkpoint_id, checkpoint_seed_pending, repl_guest, guest_pinned
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25)
                 ON CONFLICT(id) DO UPDATE SET
                    channel_id=excluded.channel_id,
                    parent_session_id=excluded.parent_session_id,
                    driver=excluded.driver, cwd=excluded.cwd, model=excluded.model,
                    available_models_json=CASE WHEN excluded.driver = sessions.driver THEN COALESCE(excluded.available_models_json, sessions.available_models_json) ELSE excluded.available_models_json END,
                    handle=excluded.handle, role=excluded.role, status=excluded.status,
                    daemon_epoch_id=COALESCE(excluded.daemon_epoch_id, sessions.daemon_epoch_id),
                    driver_handle_json=CASE WHEN excluded.driver = sessions.driver THEN COALESCE(excluded.driver_handle_json, sessions.driver_handle_json) ELSE excluded.driver_handle_json END,
                    in_flight_turn_seq=excluded.in_flight_turn_seq,
                    interrupted_turn_seq=excluded.interrupted_turn_seq,
                    resume_mode=COALESCE(excluded.resume_mode, sessions.resume_mode),
                    system_prompt=COALESCE(excluded.system_prompt, sessions.system_prompt),
                    last_error=excluded.last_error,
                    next_turn_seq=MAX(sessions.next_turn_seq, excluded.next_turn_seq),
                    updated_at=excluded.updated_at,
                    context_usage_json=excluded.context_usage_json,
                    active_checkpoint_id=COALESCE(excluded.active_checkpoint_id, sessions.active_checkpoint_id),
                    checkpoint_seed_pending=excluded.checkpoint_seed_pending",
                params![
                    row.summary.id,
                    row.summary.channel_id,
                    row.summary.parent_session_id,
                    row.summary.driver,
                    row.summary.cwd,
                    row.summary.model,
                    available_models_json,
                    row.summary.handle,
                    role_to_str(row.summary.role),
                    status_to_str(row.summary.status),
                    row.daemon_epoch_id,
                    row.driver_handle_json,
                    row.in_flight_turn_seq.map(|v| v as i64),
                    row.interrupted_turn_seq.map(|v| v as i64),
                    row.resume_mode,
                    row.system_prompt,
                    row.summary.last_error,
                    row.next_turn_seq as i64,
                    row.created_at as i64,
                    row.updated_at as i64,
                    context_usage_json,
                    row.summary.active_checkpoint_id,
                    if row.checkpoint_seed_pending { 1i64 } else { 0i64 },
                    row.repl_guest.map(SessionGuest::as_str),
                    row.guest_pinned,
                ],
            )
            .map_err(|e| format!("upsert session {}: {e}", row.summary.id))?;
        }
        StoreOp::StopSession(session_id) => {
            let n = conn
                .execute(
                    "UPDATE sessions SET status='stopped', in_flight_turn_seq=NULL,
                interrupted_turn_seq=NULL, updated_at=?2 WHERE id=?1",
                    params![session_id, now_ms()],
                )
                .map_err(|e| format!("stop session {session_id}: {e}"))?;
            require_one(n, "stop session")?;
        }
        StoreOp::DeleteSession(session_id) => {
            revoked_blobs.extend(revoke_workspaces(conn, "owner = ?1", params![session_id])?);
            let n = conn
                .execute("DELETE FROM sessions WHERE id = ?1", params![session_id])
                .map_err(|e| format!("delete session {session_id}: {e}"))?;
            require_one(n, "delete session")?;
        }
        StoreOp::InsertTurn {
            session_id,
            next_turn_seq,
            turn,
            audience,
        } => {
            // Never truncate an admitted input or its retry after a cap change.
            let payload = if turn.role == "user" {
                blobs.put_lossless_text(&turn.text)?
            } else {
                blobs.put_text(&turn.text)?
            };
            if let Some(ref h) = payload.blob_hash {
                record_blob_meta(conn, h, payload.raw_bytes, payload.compressed_bytes);
            }
            let metrics_json = turn
                .metrics
                .as_ref()
                .map(|m| {
                    serde_json::to_string(m).map_err(|e| format!("serialize turn metrics: {e}"))
                })
                .transpose()?;
            let channel_id: Option<String> = conn
                .query_row(
                    "SELECT channel_id FROM sessions WHERE id = ?1",
                    params![session_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| format!("lookup session channel {session_id}: {e}"))?
                .flatten();
            let in_context =
                !turn.text.trim().is_empty() && matches!(turn.role.as_str(), "user" | "assistant");
            let (frame_id, frame_seq, frame_kind, summary, approx_tokens, refs_json) = if in_context
            {
                let next_seq = context::next_frame_seq(conn, session_id)?;
                let fid = context::allocate_frame_id(
                    conn,
                    session_id,
                    next_seq,
                    &turn.role,
                    turn.timestamp_ms,
                    &turn.text,
                )?;
                let summary = context::make_redacted_summary(&turn.text);
                let tokens = context::estimate_tokens(payload.raw_bytes);
                let refs = format!(r#"{{"turnSeq":{}}}"#, turn.seq);
                (
                    Some(fid),
                    Some(next_seq),
                    Some(turn.role.as_str()),
                    summary,
                    tokens as i64,
                    Some(refs),
                )
            } else {
                (None, None, None, String::new(), 0i64, None)
            };
            let n = conn
                .execute(
                    "INSERT INTO session_events(
                        session_id, channel_id, event_kind, in_context,
                        frame_id, frame_seq, frame_kind,
                        turn_seq, role, room_reply, direct, metrics_json,
                        summary, body, body_blob_hash, byte_len, approx_tokens,
                        pinned, refs_json, created_at_ms
                     ) VALUES (?1,?2,'turn',?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,0,?17,?18)",
                    params![
                        session_id,
                        channel_id,
                        in_context as i64,
                        frame_id,
                        frame_seq,
                        frame_kind,
                        turn.seq as i64,
                        turn.role,
                        *audience == TurnAudience::Room,
                        *audience == TurnAudience::Direct,
                        metrics_json,
                        summary,
                        payload.inline_text,
                        payload.blob_hash,
                        payload.raw_bytes as i64,
                        approx_tokens,
                        refs_json,
                        turn.timestamp_ms as i64,
                    ],
                )
                .map_err(|e| format!("insert turn {session_id}#{}: {e}", turn.seq))?;
            require_one(n, "insert turn")?;
            if in_context && max_context_frames > 0 {
                let _ = context::prune_session_frames(conn, session_id, max_context_frames)?;
            }
            let n = conn
                .execute(
                    "UPDATE sessions SET next_turn_seq = MAX(next_turn_seq, ?2), updated_at = ?3 WHERE id = ?1",
                    params![session_id, *next_turn_seq as i64, turn.timestamp_ms as i64],
                )
                .map_err(|e| e.to_string())?;
            require_one(n, "advance turn sequence")?;
        }
        StoreOp::InsertActivity {
            session_id,
            turn_seq,
            call_id,
            kind,
            summary,
            code,
            language,
            output,
            display,
            is_error,
            timestamp_ms,
        } => {
            let (output_preview, output_blob_hash, output_raw_bytes) = if let Some(out) = output {
                let p = blobs.put_text(out)?;
                if let Some(ref h) = p.blob_hash {
                    record_blob_meta(conn, h, p.raw_bytes, p.compressed_bytes);
                }
                (Some(p.inline_text), p.blob_hash, p.raw_bytes)
            } else {
                (None, None, 0)
            };
            // put_text can middle-truncate before computing raw_bytes. Only carry
            // ranges if the entire original output survives storage unchanged.
            let display_json = display.as_ref().and_then(|display| {
                let text = output.as_deref()?;
                if text.len() > blobs.max_blob_bytes() || !display.valid_for(text) {
                    return None;
                }
                serde_json::to_string(&StoredDisplay {
                    spilled: output_blob_hash.is_some(),
                    hash: blake3::hash(text.as_bytes()).to_hex().to_string(),
                    display,
                })
                .ok()
            });
            let code_preview = code
                .as_deref()
                .map(|c| blobs::middle_truncate_utf8(c, 8192));
            let channel_id: Option<String> = conn
                .query_row(
                    "SELECT channel_id FROM sessions WHERE id = ?1",
                    params![session_id],
                    |r| r.get(0),
                )
                .optional()
                .ok()
                .flatten()
                .flatten();
            conn.execute(
                "INSERT INTO session_events(
                    session_id, channel_id, event_kind, in_context,
                    turn_seq, call_id, activity_kind, summary, code_preview,
                    body, body_blob_hash, byte_len, is_error, created_at_ms, language, display_json
                 ) VALUES (?1,?2,'activity',0,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
                params![
                    session_id,
                    channel_id,
                    *turn_seq as i64,
                    call_id,
                    kind,
                    summary,
                    code_preview,
                    output_preview,
                    output_blob_hash,
                    output_raw_bytes as i64,
                    *is_error as i64,
                    *timestamp_ms as i64,
                    language,
                    display_json,
                ],
            )
            .map_err(|e| format!("insert activity {session_id}: {e}"))?;
        }
        StoreOp::ClaimTurn {
            parked,
            session_id,
            turn_seq,
            daemon_epoch_id,
        } => {
            let n = conn.execute(
                "UPDATE sessions SET in_flight_turn_seq = ?2, daemon_epoch_id = ?3,
                    updated_at = ?4, status='running', last_error=NULL,
                    interrupted_turn_seq = ?5 WHERE id = ?1 AND status != 'stopped' AND in_flight_turn_seq IS NULL",
                params![session_id, *turn_seq as i64, daemon_epoch_id, now_ms() as i64, parked],
            ).map_err(|e|e.to_string())?;
            if n != 1 {
                return Err("Missing turn claimant".into());
            }
        }
        StoreOp::ReleaseTurnClaim {
            session_id,
            turn_seq,
            epoch,
            status,
            clear_interrupted,
            error,
            context_usage,
        } => {
            let context_usage_json = context_usage
                .as_ref()
                .and_then(|u| serde_json::to_string(u).ok());
            let n = conn.execute(
                "UPDATE sessions SET in_flight_turn_seq=NULL,
                    interrupted_turn_seq=CASE WHEN ?8 THEN NULL ELSE interrupted_turn_seq END,
                    updated_at=?2, status=?3, last_error=?4, context_usage_json=?7
                 WHERE id=?1 AND in_flight_turn_seq=?5 AND daemon_epoch_id=?6 AND status!='stopped'",
                params![session_id,now_ms() as i64,status_to_str(*status),error,turn_seq,epoch,context_usage_json,*clear_interrupted],
            ).map_err(|e| e.to_string())?;
            require_one(n, "release turn claim")?;
        }
        StoreOp::UpdateDriverHandle {
            session_id,
            driver_handle_json,
        } => {
            let _ = conn.execute(
                "UPDATE sessions
                 SET context_usage_json = CASE WHEN driver_handle_json IS ?2 THEN context_usage_json ELSE NULL END,
                     driver_handle_json = ?2,
                     updated_at = ?3
                 WHERE id = ?1",
                params![session_id, driver_handle_json, now_ms() as i64],
            );
        }
        StoreOp::SetChannelWorkspaces {
            channel_id,
            workspaces,
            detached,
            rev,
            updated_at,
        } => {
            if !detached.is_empty() {
                pool::check_detach(conn, channel_id, detached)?;
            }
            let json = serde_json::to_string(workspaces).map_err(|e| e.to_string())?;
            let n = conn
                .execute(
                    "UPDATE channels SET workspaces_json=?2, workspaces_rev=?3, updated_at=?4
                     WHERE id=?1 AND workspaces_rev = ?3 - 1",
                    params![channel_id, json, rev, updated_at],
                )
                .map_err(|e| format!("update workspaces: {e}"))?;
            require_one(n, "update workspaces")?;
        }
        StoreOp::SetChannelPinned { channel_id, pinned } => {
            let _ = conn.execute(
                "UPDATE channels SET pinned = ?2, updated_at = ?3 WHERE id = ?1",
                params![channel_id, *pinned as i64, now_ms() as i64],
            );
        }
        StoreOp::AppendContextFrame(req) => {
            let _ = context::append_frame(conn, blobs, req, max_context_frames)?;
        }
        StoreOp::RotateSession {
            cwd,
            switch_guest,
            session_id,
            active_checkpoint_id,
            updated_at,
        } => {
            let cp_owned: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM context_checkpoints WHERE id = ?1 AND session_id = ?2",
                    params![active_checkpoint_id, session_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| format!("verify rotation checkpoint {active_checkpoint_id}: {e}"))?;
            if cp_owned.is_none() {
                return Err(format!(
                    "Unknown or unowned rotation checkpoint '{active_checkpoint_id}' for session '{session_id}'."
                ));
            }
            let n = conn
                .execute(
                    "UPDATE sessions
                     SET status = 'hibernated',
                         driver_handle_json = NULL,
                         context_usage_json = NULL,
                         resume_mode = NULL,
                         active_checkpoint_id = ?2,
                         checkpoint_seed_pending = 1,
                         pending_rotation_cp_id = NULL,
                         updated_at = ?3,
                         repl_guest = COALESCE(?4, repl_guest)
                     WHERE id = ?1 AND status != 'stopped' AND (?4 IS NULL OR guest_pinned = 0) AND cwd = ?5",
                    params![
                        session_id,
                        active_checkpoint_id,
                        *updated_at as i64,
                        switch_guest.map(SessionGuest::as_str),
                        cwd
                    ],
                )
                .map_err(|e| format!("rotate session {session_id}: {e}"))?;
            require_one(n, "rotate session")?;
            if switch_guest.is_some() {
                // A later A → B → A must not resurrect cleared bindings. Keep the
                // admission (including module files) and unrelated directories intact.
                revoked_blobs.extend(delete_checkpoints(
                    conn,
                    "owner = ?1 AND cwd = (SELECT cwd FROM sessions WHERE id = ?1)
                     AND home IS (SELECT channel_id FROM sessions WHERE id = ?1)",
                    params![session_id],
                )?);
            }
        }
        StoreOp::SetSessionCwd {
            session_id,
            cwd,
            active_checkpoint_id,
            deferred,
            updated_at,
        } => {
            let cp_owned: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM context_checkpoints WHERE id = ?1 AND session_id = ?2",
                    params![active_checkpoint_id, session_id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| format!("verify cwd checkpoint {active_checkpoint_id}: {e}"))?;
            if cp_owned.is_none() {
                return Err(format!(
                    "Unknown or unowned checkpoint '{active_checkpoint_id}' for session '{session_id}'."
                ));
            }
            let n = if *deferred {
                conn.execute(
                    "UPDATE sessions
                     SET cwd = ?2,
                         driver_handle_json = NULL,
                         active_checkpoint_id = ?3,
                         checkpoint_seed_pending = 1,
                         pending_rotation_cp_id = ?3,
                         updated_at = ?4
                     WHERE id = ?1 AND status != 'stopped'",
                    params![session_id, cwd, active_checkpoint_id, *updated_at as i64],
                )
            } else {
                conn.execute(
                    "UPDATE sessions
                     SET cwd = ?2,
                         status = 'hibernated',
                         driver_handle_json = NULL,
                         context_usage_json = NULL,
                         resume_mode = NULL,
                         last_error = NULL,
                         interrupted_turn_seq = NULL,
                         active_checkpoint_id = ?3,
                         checkpoint_seed_pending = 1,
                         pending_rotation_cp_id = NULL,
                         updated_at = ?4
                     WHERE id = ?1 AND status != 'stopped'",
                    params![session_id, cwd, active_checkpoint_id, *updated_at as i64],
                )
            }
            .map_err(|e| format!("set session cwd {session_id}: {e}"))?;
            require_one(n, "set session cwd")?;
        }
        StoreOp::SetPendingRotation {
            session_id,
            checkpoint_id,
        } => {
            if let Some(cp_id) = checkpoint_id {
                let n = conn
                    .execute(
                        "UPDATE sessions
                         SET pending_rotation_cp_id = ?2
                         WHERE id = ?1
                           AND status != 'stopped'
                           AND EXISTS (
                               SELECT 1 FROM context_checkpoints
                               WHERE id = ?2 AND session_id = ?1
                           )",
                        params![session_id, cp_id],
                    )
                    .map_err(|e| format!("set pending rotation {session_id}: {e}"))?;
                require_one(n, "set pending rotation")?;
            } else {
                conn.execute(
                    "UPDATE sessions SET pending_rotation_cp_id = NULL WHERE id = ?1",
                    params![session_id],
                )
                .map_err(|e| format!("clear pending rotation {session_id}: {e}"))?;
            }
        }
        StoreOp::DeleteSessionContext { session_id } => {
            conn.execute(
                "DELETE FROM session_events WHERE session_id = ?1 AND event_kind = 'context_frame'",
                params![session_id],
            )
            .map_err(|e| format!("delete session context frames {session_id}: {e}"))?;
            conn.execute(
                "UPDATE session_events SET in_context = 0, frame_id = NULL, frame_seq = NULL, frame_kind = NULL, pinned = 0 WHERE session_id = ?1 AND event_kind = 'turn' AND in_context = 1",
                params![session_id],
            )
            .map_err(|e| format!("demote session turn context frames {session_id}: {e}"))?;
            conn.execute(
                "DELETE FROM context_checkpoints WHERE session_id = ?1",
                params![session_id],
            )
            .map_err(|e| format!("delete session context checkpoints {session_id}: {e}"))?;
        }
        StoreOp::UpsertCompactionCeiling(row) => {
            upsert_compaction_ceiling_row(conn, row)?;
        }
        StoreOp::SetChannelArchived {
            hub,
            channel_id,
            archived_at,
            updated_at,
        } => {
            let n = conn
                .execute(
                    "UPDATE channels SET archived_at = ?2, updated_at = ?3, is_hub = ?4 WHERE id = ?1",
                    params![channel_id, archived_at, updated_at, hub],
                )
                .map_err(|e| format!("archive room: {e}"))?;
            require_one(n, "archive room")?;
            if archived_at.is_some() {
                conn.execute(
                    "DELETE FROM coordination WHERE
                     (channel_id=?1 OR recipient IN (SELECT id FROM sessions WHERE channel_id=?1))",
                    [channel_id],
                )
                .map_err(|e| e.to_string())?;
            }
        }
    }
    Ok(())
}

fn insert_room_change(
    conn: &Connection,
    channel_id: &str,
    env_rev: u64,
    change: &RoomEnvChange,
) -> Result<(), String> {
    conn.execute(
        "INSERT OR REPLACE INTO room_env_changes(
            channel_id, rev, key, op, by_handle, by_session_id, shape, diff, doc, timestamp_ms
         ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![
            channel_id,
            change.rev as i64,
            change.key,
            op_to_str(change.op),
            change.by_handle,
            change.by_session_id,
            change.shape,
            change.diff,
            change.doc,
            change.timestamp_ms as i64,
        ],
    )
    .map_err(|e| format!("insert room_env_change: {e}"))?;
    conn.execute(
        "UPDATE channels SET env_rev = MAX(env_rev, ?2), updated_at = ?3 WHERE id = ?1",
        params![channel_id, env_rev as i64, change.timestamp_ms as i64],
    )
    .map_err(|e| e.to_string())?;
    // Keep changelog bounded per channel.
    let min_keep = env_rev.saturating_sub(MAX_PERSISTED_CHANGELOG as u64) as i64;
    if min_keep > 0 {
        let _ = conn.execute(
            "DELETE FROM room_env_changes WHERE channel_id = ?1 AND rev <= ?2",
            params![channel_id, min_keep],
        );
    }
    Ok(())
}

fn optional_json<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    index: usize,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(index)?
        .map(|raw| {
            serde_json::from_str(&raw).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    index,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })
        })
        .transpose()
}

fn load_preludes(conn: &Connection, language: &str) -> Result<Vec<MountedPrelude>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT name, language, preview_kinds_json, source, exports_json, sha256
        FROM mounted_preludes WHERE language=?1 ORDER BY name",
        )
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map([language], |row| {
            Ok((
                row.get(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get(3)?,
                row.get::<_, String>(4)?,
                row.get(5)?,
            ))
        })
        .map_err(|e| e.to_string())?;
    let mut loaded = Vec::new();
    for row in rows {
        let (name, language, kinds, source, exports, sha256) = row.map_err(|e| e.to_string())?;
        let (Ok(preview_kinds), Ok(exports)) =
            (serde_json::from_str(&kinds), serde_json::from_str(&exports))
        else {
            if matches!(language.as_str(), "janet" | "monty") {
                return Err(format!("Malformed stored {language} prelude JSON."));
            }
            eprintln!("cant: ignoring prelude with malformed stored JSON");
            continue;
        };
        loaded.push(MountedPrelude {
            name,
            language,
            preview_kinds,
            source,
            exports,
            sha256,
        });
    }
    Ok(loaded)
}

fn load_notices(conn: &Connection, cid: Option<&str>) -> Result<Vec<(NoticeKey, Pending)>, String> {
    let mut stmt = conn
            .prepare(
                "SELECT recipient, cause, payload, wake_eligible, queue_order FROM coordination WHERE channel_id IS ?1
                AND recipient IN (SELECT id FROM coordination_owners)",
            )
            .map_err(|e| e.to_string())?;
    let mut pending = Vec::new();
    let mut rows = stmt.query([&cid]).map_err(|e| e.to_string())?;
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let key = NoticeKey {
            room: cid.map(str::to_owned),
            recipient: row.get(0).map_err(|e| e.to_string())?,
            cause: row.get(1).map_err(|e| e.to_string())?,
        };
        let payload: String = row.get(2).map_err(|e| e.to_string())?;
        pending.push((
            key,
            Pending {
                notice: serde_json::from_str(&payload).map_err(|e| e.to_string())?,
                wake: row.get(3).map_err(|e| e.to_string())?,
                order: row.get(4).map_err(|e| e.to_string())?,
            },
        ));
    }
    Ok(pending)
}

fn load_comms(conn: &Connection, blobs: &BlobStore) -> Result<CommsSnapshot, String> {
    let next_channel_num: u64 = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'next_channel_num'",
            [],
            |r| r.get::<_, String>(0),
        )
        .optional()
        .map_err(|e| format!("read next_channel_num: {e}"))?
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    let mut ch_stmt = conn
        .prepare(
            "SELECT id, kind, name, topic, closed, summary, pinned, archived_at,
                    workspaces_json, members_json, read_cursors_json, notified_cursors_json,
                    next_seq, env_rev, next_watch_seq, created_at, updated_at, prompts_json, private, workbench_skills_json, group_name, workspaces_rev, is_hub, ephemeral
             FROM channels ORDER BY created_at ASC",
        )
        .map_err(|e| format!("prepare load channels: {e}"))?;

    let rows: Vec<(ChannelRow, Option<String>)> = ch_stmt
        .query_map([], |r| {
            let ws_json: String = r.get(8)?;
            let members_json: String = r.get(9)?;
            let read_json: String = r.get(10)?;
            let notif_json: String = r.get(11)?;
            let prompts_json: Option<String> = r.get(17)?;
            let prompts = prompts_json
                .and_then(|s| serde_json::from_str::<RoomPrompts>(&s).ok())
                .and_then(RoomPrompts::normalized);
            let row = ChannelRow {
                id: r.get(0)?,
                kind: str_to_kind(&r.get::<_, String>(1)?),
                visibility: if r.get::<_, bool>(18)? {
                    ChannelVisibility::Private
                } else {
                    ChannelVisibility::Public
                },
                name: r.get(2)?,
                topic: r.get(3)?,
                group: r.get(20)?,
                workspaces_rev: r.get(21)?,
                hub: r.get(22)?,
                closed: r.get::<_, i64>(4)? != 0,
                summary: r.get(5)?,
                pinned: r.get::<_, i64>(6)? != 0,
                archived_at: r.get::<_, Option<i64>>(7)?.map(|v| v.max(0) as u64),
                ephemeral: r.get::<_, i64>(23)? != 0,
                workspaces: serde_json::from_str(&ws_json).unwrap_or_default(),
                prompts,
                members: serde_json::from_str(&members_json).unwrap_or_default(),
                read_cursors: serde_json::from_str(&read_json).unwrap_or_default(),
                notified_cursors: serde_json::from_str(&notif_json).unwrap_or_default(),
                next_seq: r.get::<_, i64>(12)?.max(0) as u64,
                env_rev: r.get::<_, i64>(13)?.max(0) as u64,
                next_watch_seq: r.get::<_, i64>(14)?.max(0) as u64,
                created_at: r.get::<_, i64>(15)?.max(0) as u64,
                updated_at: r.get::<_, i64>(16)?.max(0) as u64,
            };
            Ok((row, r.get(19)?))
        })
        .map_err(|e| format!("query channels: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    drop(ch_stmt);

    let mut channels = Vec::with_capacity(rows.len());
    for (row, skills) in rows {
        let cid = row.id.clone();
        let mut unavailable_bodies = BTreeSet::new();
        let messages = {
            let mut stmt = conn
                .prepare(
                    "SELECT seq, from_id, from_handle, body, body_blob_hash, body_raw_bytes,
                            timestamp_ms, history_json, reply_position_json, origin_json
                     FROM channel_messages WHERE channel_id = ?1 ORDER BY seq ASC",
                )
                .map_err(|e| format!("prepare load messages: {e}"))?;
            let out: Vec<ChannelMessage> = stmt
                .query_map(params![&cid], |r| {
                    let inline: String = r.get(3)?;
                    let hash: Option<String> = r.get(4)?;
                    let raw_bytes = r.get::<_, i64>(5)?.max(0) as usize;
                    let seq = r.get::<_, i64>(0)?.max(0) as u64;
                    let body = blobs
                        .resolve_text(&inline, hash.as_deref(), raw_bytes)
                        .unwrap_or_else(|preview| {
                            unavailable_bodies.insert(seq);
                            preview
                        });
                    Ok(ChannelMessage {
                        history: optional_json(r, 7)?,
                        reply_position: optional_json(r, 8)?,
                        origin: r.get::<_, Option<String>>(9)?.and_then(|raw| {
                            // Provenance is optional; a bad stamp must not hide room history.
                            serde_json::from_str(raw.trim()).unwrap_or_else(|error| {
                                tracing::warn!(channel = %cid, seq, %error, "ignoring malformed origin_json");
                                None
                            })
                        }),
                        seq,
                        channel_id: cid.clone(),
                        from: r.get(1)?,
                        from_handle: r.get(2)?,
                        body,
                        timestamp_ms: r.get::<_, i64>(6)?.max(0) as u64,
                    })
                })
                .map_err(|e| format!("query messages: {e}"))?
                .collect::<Result<_, _>>()
                .map_err(|e| format!("read channel message: {e}"))?;
            out
        };

        let bindings = {
            let mut stmt = conn
                .prepare(
                    "SELECT key, kind_json, value_blob_hash, value_raw_bytes,
                            owner_handle, owner_session_id, doc, shape, rev, updated_ms
                     FROM room_env_bindings WHERE channel_id = ?1 ORDER BY key ASC",
                )
                .map_err(|e| format!("prepare load bindings: {e}"))?;
            let out: Vec<RoomBinding> = stmt
                .query_map(params![&cid], |r| {
                    let inline: String = r.get(1)?;
                    let hash: Option<String> = r.get(2)?;
                    let raw_bytes = r.get::<_, i64>(3)?.max(0) as usize;
                    let resolved = blobs.get_text(&inline, hash.as_deref(), raw_bytes);
                    let kind: RoomBindingKind =
                        serde_json::from_str(&resolved).unwrap_or(RoomBindingKind::Value {
                            value: serde_json::Value::String(resolved),
                        });
                    Ok(RoomBinding {
                        key: r.get(0)?,
                        kind,
                        owner_handle: r.get(4)?,
                        owner_session_id: r.get(5)?,
                        doc: r.get(6)?,
                        shape: r.get(7)?,
                        rev: r.get::<_, i64>(8)?.max(0) as u64,
                        updated_ms: r.get::<_, i64>(9)?.max(0) as u64,
                    })
                })
                .map_err(|e| format!("query bindings: {e}"))?
                .flatten()
                .collect();
            out
        };

        let changelog = {
            let mut stmt = conn
                .prepare(
                    "SELECT rev, key, op, by_handle, by_session_id, shape, diff, doc, timestamp_ms
                     FROM room_env_changes WHERE channel_id = ?1 ORDER BY rev ASC",
                )
                .map_err(|e| format!("prepare load changelog: {e}"))?;
            let out: Vec<RoomEnvChange> = stmt
                .query_map(params![&cid], |r| {
                    Ok(RoomEnvChange {
                        rev: r.get::<_, i64>(0)?.max(0) as u64,
                        key: r.get(1)?,
                        op: str_to_op(&r.get::<_, String>(2)?),
                        by_handle: r.get(3)?,
                        by_session_id: r.get(4)?,
                        shape: r.get(5)?,
                        diff: r.get(6)?,
                        doc: r.get(7)?,
                        timestamp_ms: r.get::<_, i64>(8)?.max(0) as u64,
                    })
                })
                .map_err(|e| format!("query changelog: {e}"))?
                .flatten()
                .collect();
            out
        };

        let watches = {
            let mut stmt = conn
                .prepare(
                    "SELECT watch_id, watcher_session_id, watcher_handle, pattern_json, filter_json, once, note
                     FROM room_env_watches WHERE channel_id = ?1 AND (managed_session_id IS NULL
                         OR managed_session_id IN (SELECT id FROM coordination_owners))",
                )
                .map_err(|e| format!("prepare load watches: {e}"))?;
            let out: Vec<PersistedWatch> = stmt
                .query_map(params![&cid], |r| {
                    Ok(PersistedWatch {
                        watch_id: r.get(0)?,
                        watcher_session_id: r.get(1)?,
                        watcher_handle: r.get(2)?,
                        pattern_json: r.get(3)?,
                        filter_json: r.get(4)?,
                        once: r.get::<_, i64>(5)? != 0,
                        note: r.get(6)?,
                    })
                })
                .map_err(|e| format!("query watches: {e}"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            out
        };

        let pending = load_notices(conn, Some(&cid))?;
        channels.push(PersistedChannel {
            pending,
            unavailable_bodies,
            workbench_skills: skills
                .and_then(|json| serde_json::from_str(&json).ok())
                .unwrap_or_default(),
            row,
            messages,
            bindings,
            changelog,
            watches,
        });
    }

    Ok(CommsSnapshot {
        headless: load_notices(conn, None)?,
        next_channel_num,
        channels,
    })
}

fn adopt_legacy_guest(
    conn: &mut Connection,
    guest: GuestId,
    session_ids: Option<&[String]>,
) -> Result<(), String> {
    // Only SQL NULL is legacy. Unknown or malformed non-NULL pins must survive
    // both adoption and routine upserts, even when hydrated as None.
    let err = |e| format!("adopt legacy guest: {e}");
    let Some(ids) = session_ids else {
        conn.execute(
            "UPDATE sessions SET repl_guest = ?1 WHERE repl_guest IS NULL
             AND NOT EXISTS (SELECT 1 FROM repl_checkpoints
                             WHERE owner = sessions.id AND language IS NOT ?1)",
            [guest.as_str()],
        )
        .map_err(err)?;
        return Ok(());
    };
    if ids.is_empty() {
        return Err("explicit legacy adoption requires at least one session ID".into());
    }
    let tx = conn.transaction().map_err(err)?;
    for id in ids {
        let updated = tx
            .execute(
                "UPDATE sessions SET repl_guest = ?1 WHERE id = ?2 AND repl_guest IS NULL",
                params![guest.as_str(), id],
            )
            .map_err(err)?;
        if updated != 1 {
            return Err(format!(
                "cannot adopt session {id}: not found, repeated or already pinned"
            ));
        }
    }
    tx.commit().map_err(err)
}

fn load_sessions(conn: &Connection, blobs: &BlobStore) -> Result<SessionsSnapshot, String> {
    let mut stmt = conn
        .prepare(
            "SELECT id, channel_id, parent_session_id, driver, cwd, model, available_models_json,
                    handle, role, status,
                    daemon_epoch_id, driver_handle_json, in_flight_turn_seq, interrupted_turn_seq,
                    resume_mode, system_prompt, last_error, next_turn_seq, created_at, updated_at,
                    left_room, recovery_attempted_seq, context_usage_json, active_checkpoint_id, checkpoint_seed_pending, repl_guest, guest_pinned
             FROM sessions ORDER BY created_at ASC",
        )
        .map_err(|e| format!("prepare load sessions: {e}"))?;
    let rows = stmt
        .query_map([], |r| {
            let available_models: Vec<ModelOption> = r
                .get::<_, Option<String>>(6)?
                .and_then(|raw| serde_json::from_str(&raw).ok())
                .unwrap_or_default();
            let interrupted_turn_seq = r.get::<_, Option<i64>>(13)?.map(|v| v.max(0) as u64);
            let resume_mode: Option<String> = r.get(14)?;
            let parsed_resume_mode = resume_mode.as_deref().and_then(|s| match s {
                "native" => Some(ResumeMode::Native),
                "context_replay" => Some(ResumeMode::ContextReplay),
                _ => None,
            });
            let context_usage: Option<ContextUsage> = r
                .get::<_, Option<String>>(22)?
                .and_then(|raw| serde_json::from_str(&raw).ok());
            let active_checkpoint_id: Option<String> = r.get(23)?;
            let checkpoint_seed_pending: bool = r.get::<_, i64>(24)? != 0;
            Ok((
                r.get::<_, bool>(20)?,
                r.get::<_, Option<u64>>(21)?,
                SessionRow {
                    summary: SessionSummary {
                        id: r.get(0)?,
                        channel_id: r.get(1)?,
                        parent_session_id: r.get(2)?,
                        driver: r.get(3)?,
                        cwd: r.get(4)?,
                        model: r.get(5)?,
                        available_models,
                        handle: r.get(7)?,
                        role: str_to_role(&r.get::<_, String>(8)?),
                        status: str_to_status(&r.get::<_, String>(9)?),
                        last_error: r.get(16)?,
                        resume_mode: parsed_resume_mode,
                        interrupted_turn_seq,
                        last_turn_metrics: None,
                        context_usage,
                        active_checkpoint_id,
                        auto_rotate_percent: None,
                        last_checkpoint_stats: None,
                        node_id: None,
                        node_name: None,
                    },
                    guest_pinned: r.get(26)?,
                    repl_guest: r.get_ref(25)?.as_str().ok().and_then(|id| id.parse().ok()),
                    daemon_epoch_id: r.get(10)?,
                    driver_handle_json: r.get(11)?,
                    in_flight_turn_seq: r.get::<_, Option<i64>>(12)?.map(|v| v.max(0) as u64),
                    interrupted_turn_seq,
                    resume_mode,
                    system_prompt: r.get(15)?,
                    next_turn_seq: r.get::<_, i64>(17)?.max(0) as u64,
                    created_at: r.get::<_, i64>(18)?.max(0) as u64,
                    updated_at: r.get::<_, i64>(19)?.max(0) as u64,
                    checkpoint_seed_pending,
                },
            ))
        })
        .map_err(|e| format!("query sessions: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    drop(stmt);

    let mut imports = conn
        .prepare("SELECT session_id, last_seq FROM conversation_imports")
        .map_err(|e| format!("prepare imported sessions: {e}"))?;
    let imported = imports
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
        })
        .map_err(|e| format!("query imported sessions: {e}"))?
        .collect::<Result<HashMap<_, _>, _>>()
        .map_err(|e| format!("read imported sessions: {e}"))?;
    let mut sessions = Vec::with_capacity(rows.len());
    for (left_room, recovery_attempted_seq, mut row) in rows {
        let sid = row.summary.id.clone();
        let checkpoint = row
            .summary
            .active_checkpoint_id
            .as_deref()
            .and_then(|cp_id| {
                context::get_checkpoint(conn, cp_id)
                    .ok()
                    .flatten()
                    .filter(|cp| cp.session_id == sid)
            })
            .or_else(|| context::latest_checkpoint(conn, &sid).ok().flatten());
        if let Some(cp) = checkpoint {
            row.summary.last_checkpoint_stats = Some(cp.telemetry());
        }
        let mut interrupted_audience = TurnAudience::Coordination;
        let turns = {
            let mut tstmt = conn
                .prepare(
                    "SELECT turn_seq, role, COALESCE(body, ''), body_blob_hash, byte_len, created_at_ms, room_reply, direct, metrics_json
                     FROM session_events
                     WHERE session_id = ?1 AND event_kind = 'turn'
                     ORDER BY turn_seq ASC",
                )
                .map_err(|e| format!("prepare load turns: {e}"))?;
            let out: Vec<SessionTurn> = tstmt
                .query_map(params![&sid], |r| {
                    let seq: u64 = r.get(0)?;
                    let inline: String = r.get(2)?;
                    let hash: Option<String> = r.get(3)?;
                    let raw_bytes = r.get::<_, i64>(4)?.max(0) as usize;
                    let text = blobs.resolve_text(&inline, hash.as_deref(), raw_bytes);
                    let unavailable = text.is_err();
                    let metrics =
                        parse_turn_metrics(&sid, seq, r.get::<_, rusqlite::types::Value>(8)?);
                    let turn = SessionTurn {
                        seq,
                        role: r.get(1)?,
                        text: text.unwrap_or_else(|preview| preview),
                        timestamp_ms: r.get::<_, i64>(5)?.max(0) as u64,
                        metrics,
                    };
                    if Some(turn.seq) == row.interrupted_turn_seq && turn.role == "user" {
                        interrupted_audience = if r.get::<_, bool>(7)? {
                            TurnAudience::Direct
                        } else if r.get::<_, bool>(6)? {
                            TurnAudience::Room
                        } else {
                            TurnAudience::Coordination
                        };
                        // Never treat a display preview as an executable retry.
                        if unavailable {
                            return Ok(None);
                        }
                    }
                    Ok(Some(turn))
                })
                .map_err(|e| format!("query turns: {e}"))?
                .filter_map(Result::transpose)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            out
        };
        let activities = load_activities(conn, blobs, &sid, 200)?;
        sessions.push(PersistedSession {
            left_room,
            recovery_attempted_seq,
            imported_through: imported.get(&sid).copied(),
            interrupted_audience,
            row,
            turns,
            activities,
        });
    }
    Ok(SessionsSnapshot { sessions })
}

fn parse_turn_metrics(
    session_id: &str,
    seq: u64,
    value: rusqlite::types::Value,
) -> Option<TurnMetrics> {
    match value {
        rusqlite::types::Value::Null => None,
        rusqlite::types::Value::Text(raw) => {
            match serde_json::from_str::<TurnMetrics>(raw.trim()) {
                Ok(metrics) => Some(metrics),
                Err(error) => {
                    tracing::warn!(
                        session_id,
                        seq,
                        %error,
                        "ignoring malformed session_turns.metrics_json"
                    );
                    None
                }
            }
        }
        other => {
            tracing::warn!(
                session_id,
                seq,
                column_type = ?other.data_type(),
                "ignoring non-text session_turns.metrics_json"
            );
            None
        }
    }
}

pub(crate) fn validate_compaction_ceiling_row(
    row: &CompactionCeilingRow,
) -> Result<(String, String, String, i64, i64, i64), String> {
    let driver = row.driver.trim().to_ascii_lowercase();
    if driver.is_empty() {
        return Err("compaction ceiling driver must be non-empty".into());
    }
    let driver_version = row.driver_version.trim().to_string();
    if driver_version.is_empty() {
        return Err("compaction ceiling driver_version must be non-empty".into());
    }
    let model = row.model.trim().to_string();
    if model.is_empty() {
        return Err("compaction ceiling model must be non-empty".into());
    }
    if row.context_window == 0 {
        return Err("compaction ceiling context_window must be > 0".into());
    }
    if row.ceiling_tokens == 0 {
        return Err("compaction ceiling ceiling_tokens must be > 0".into());
    }
    if row.ceiling_tokens > row.context_window {
        return Err(format!(
            "compaction ceiling {} exceeds context_window {}",
            row.ceiling_tokens, row.context_window
        ));
    }
    let context_window = i64::try_from(row.context_window)
        .map_err(|_| "compaction ceiling context_window out of SQLite integer range".to_string())?;
    let ceiling_tokens = i64::try_from(row.ceiling_tokens)
        .map_err(|_| "compaction ceiling ceiling_tokens out of SQLite integer range".to_string())?;
    let observed_at_ms = i64::try_from(row.observed_at_ms)
        .map_err(|_| "compaction ceiling observed_at_ms out of SQLite integer range".to_string())?;
    Ok((
        driver,
        driver_version,
        model,
        context_window,
        ceiling_tokens,
        observed_at_ms,
    ))
}

fn upsert_compaction_ceiling_row(
    conn: &Connection,
    row: &CompactionCeilingRow,
) -> Result<(), String> {
    let (driver, driver_version, model, context_window, ceiling_tokens, observed_at_ms) =
        validate_compaction_ceiling_row(row)?;
    conn.execute(
        "INSERT INTO local.context_compaction_ceilings (
            driver, driver_version, model, context_window, ceiling_tokens, source, observed_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(driver, driver_version, model, context_window) DO UPDATE SET
            ceiling_tokens = excluded.ceiling_tokens,
            source = excluded.source,
            observed_at_ms = excluded.observed_at_ms
         WHERE excluded.observed_at_ms >= local.context_compaction_ceilings.observed_at_ms",
        params![
            driver,
            driver_version,
            model,
            context_window,
            ceiling_tokens,
            row.source.as_str(),
            observed_at_ms,
        ],
    )
    .map_err(|e| format!("upsert compaction ceiling: {e}"))?;
    Ok(())
}

fn load_compaction_ceilings(conn: &Connection) -> Result<Vec<CompactionCeilingRow>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT driver, driver_version, model, context_window, ceiling_tokens, source, observed_at_ms
             FROM local.context_compaction_ceilings",
        )
        .map_err(|e| format!("prepare load compaction ceilings: {e}"))?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, i64>(6)?,
            ))
        })
        .map_err(|e| format!("query compaction ceilings: {e}"))?;
    let mut out = Vec::new();
    for item in rows {
        let (driver, driver_version, model, cw, ceil, src, observed) =
            item.map_err(|e| format!("read compaction ceiling row: {e}"))?;
        let Some(source) = CompactionCeilingSource::parse(&src) else {
            continue;
        };
        let (Ok(context_window), Ok(ceiling_tokens), Ok(observed_at_ms)) = (
            u64::try_from(cw),
            u64::try_from(ceil),
            u64::try_from(observed),
        ) else {
            continue;
        };
        let row = CompactionCeilingRow {
            driver: driver.trim().to_ascii_lowercase(),
            driver_version: driver_version.trim().to_string(),
            model: model.trim().to_string(),
            context_window,
            ceiling_tokens,
            source,
            observed_at_ms,
        };
        if validate_compaction_ceiling_row(&row).is_ok() {
            out.push(row);
        }
    }
    Ok(out)
}

// GC (including older daemons) clears the blob hash but keeps a preview,
// which can have the same byte length as the original. Remember the spill.
// A storage-only checksum also catches substitutions of equal-length output.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDisplay<T> {
    spilled: bool,
    hash: String,
    display: T,
}

const MAX_STORED_DISPLAY_BYTES: usize = cant_protocol::display::MAX_BYTES
    + r#"{"spilled":false,"hash":"","display":}"#.len()
    + 2 * blake3::OUT_LEN;

// A bad optional carrier or annotation must not turn into a row error: both
// hydration and history should still receive the activity and any usable text.
fn activity_output(
    row: &rusqlite::Row<'_>,
    blobs: &BlobStore,
) -> (Option<String>, Option<Display>) {
    let Ok(preview) = row.get::<_, String>(7) else {
        return (None, None);
    };
    let (Ok(hash), Ok(raw)) = (row.get::<_, Option<String>>(8), row.get::<_, usize>(9)) else {
        return (Some(preview), None);
    };
    let text = match blobs.resolve_text(&preview, hash.as_deref(), raw) {
        Ok(text) => text,
        Err(fallback) => return (Some(fallback), None),
    };
    let display = row.get_ref(13).ok().and_then(|cell| {
        let json = cell.as_str().ok()?;
        let stored: StoredDisplay<Display> = serde_json::from_str(json).ok()?;
        (stored.spilled == hash.is_some()
            && text.len() == raw
            && stored.hash == blake3::hash(text.as_bytes()).to_hex().as_str()
            && stored.display.valid_for(&text))
        .then_some(stored.display)
    });
    (Some(text), display)
}

fn load_activities(
    conn: &Connection,
    blobs: &BlobStore,
    session_id: &str,
    limit: usize,
) -> Result<Vec<PersistedActivity>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT id, session_id, turn_seq, call_id, activity_kind, summary, code_preview,
                    body, body_blob_hash, byte_len, is_error, created_at_ms, language,
                    CASE WHEN activity_kind = 'repl eval' AND is_error = 0 AND call_id <> '' AND language = 'python'
                              AND typeof(display_json) = 'text' AND octet_length(display_json) <= ?3
                         THEN display_json END
             FROM session_events
             WHERE session_id = ?1 AND event_kind = 'activity'
             ORDER BY id DESC LIMIT ?2",
        )
        .map_err(|e| format!("prepare load activities: {e}"))?;
    let bindings = params![session_id, limit as i64, MAX_STORED_DISPLAY_BYTES];
    let mut rows: Vec<PersistedActivity> = stmt
        .query_map(bindings, |r| {
            let (output, display) = activity_output(r, blobs);
            Ok(PersistedActivity {
                id: r.get(0)?,
                session_id: r.get(1)?,
                turn_seq: r.get::<_, i64>(2)?.max(0) as u64,
                call_id: r.get(3)?,
                kind: r.get(4)?,
                summary: r.get(5)?,
                code: r.get(6)?,
                language: r.get(12).ok(),
                output,
                display,
                is_error: r.get::<_, i64>(10)? != 0,
                timestamp_ms: r.get::<_, i64>(11)?.max(0) as u64,
            })
        })
        .map_err(|e| format!("query activities: {e}"))?
        .flatten()
        .collect();
    rows.reverse();
    Ok(rows)
}

fn summarize_eval_outcomes<I>(outcomes: I) -> SessionReplEvalSummary
where
    I: IntoIterator<Item = (bool, Option<String>)>,
{
    let mut summary = SessionReplEvalSummary::default();
    let mut prev_error = false;
    let mut current_error_streak: u64 = 0;
    for (is_error, lang) in outcomes {
        summary.evals = summary.evals.saturating_add(1);
        if prev_error {
            summary.retry_evals = summary.retry_evals.saturating_add(1);
        }
        if is_error {
            summary.errors = summary.errors.saturating_add(1);
            current_error_streak = current_error_streak.saturating_add(1);
            summary.max_error_streak = summary.max_error_streak.max(current_error_streak);
        } else {
            summary.ok = summary.ok.saturating_add(1);
            current_error_streak = 0;
        }
        prev_error = is_error;
        if let Some(lang) = lang.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
            summary.language = Some(lang);
        }
    }
    summary
}

fn summarize_session_repl_evals(
    conn: &Connection,
    session_id: &str,
) -> Result<SessionReplEvalSummary, String> {
    let mut act_stmt = conn
        .prepare(
            "SELECT is_error, language
             FROM session_events
             WHERE session_id = ?1
               AND event_kind = 'activity'
               AND activity_kind = 'repl eval'
             ORDER BY id ASC",
        )
        .map_err(|e| format!("prepare summarize repl eval activities: {e}"))?;
    let activity_rows: Vec<(bool, Option<String>)> = act_stmt
        .query_map(params![session_id], |r| {
            Ok((r.get::<_, i64>(0)? != 0, r.get::<_, Option<String>>(1)?))
        })
        .map_err(|e| format!("query repl eval activities: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("read repl eval activity row: {e}"))?;

    let mut summary = if !activity_rows.is_empty() {
        summarize_eval_outcomes(activity_rows)
    } else {
        let mut frame_stmt = conn
            .prepare(
                "SELECT is_error, refs_json, language
                 FROM session_events
                 WHERE session_id = ?1
                   AND event_kind = 'context_frame'
                   AND frame_kind = 'repl_eval'
                 ORDER BY id ASC",
            )
            .map_err(|e| format!("prepare summarize repl eval frames: {e}"))?;
        let frame_rows: Vec<(bool, Option<String>)> = frame_stmt
            .query_map(params![session_id], |r| {
                let col_err = r.get::<_, i64>(0)? != 0;
                let refs_json: Option<String> = r.get(1)?;
                let refs_err = refs_json
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                    .and_then(|v| v.get("isError").and_then(|b| b.as_bool()))
                    .unwrap_or(false);
                let lang: Option<String> = r.get(2)?;
                Ok((col_err || refs_err, lang))
            })
            .map_err(|e| format!("query repl eval frames: {e}"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("read repl eval frame row: {e}"))?;
        summarize_eval_outcomes(frame_rows)
    };

    if summary.evals > 0 && summary.language.is_none() {
        let guest: Option<String> = conn
            .query_row(
                "SELECT repl_guest FROM sessions WHERE id = ?1",
                params![session_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("lookup session guest language: {e}"))?
            .flatten()
            .map(|s: String| s.trim().to_string())
            .filter(|s| !s.is_empty());
        summary.language = guest;
    }

    Ok(summary)
}

fn reconcile_epoch(
    conn: &mut Connection,
    current_epoch: &str,
) -> Result<EpochReconciliation, String> {
    let tx = conn
        .transaction()
        .map_err(|e| format!("begin reconcile_epoch: {e}"))?;
    tx.execute_batch(
        "DELETE FROM room_env_watches WHERE managed_session_id IS NOT NULL
             AND managed_session_id NOT IN (SELECT id FROM coordination_owners);
         DELETE FROM coordination WHERE recipient NOT IN (SELECT id FROM coordination_owners);
         UPDATE sessions SET pending_rotation_cp_id = NULL WHERE pending_rotation_cp_id IS NOT NULL;",
    )
    .map_err(|e| format!("prune orphan coordination: {e}"))?;
    let interrupted = tx
        .execute(
            "UPDATE sessions
             SET status = 'interrupted',
                 interrupted_turn_seq = COALESCE(interrupted_turn_seq, in_flight_turn_seq),
                 in_flight_turn_seq = NULL,
                 last_error = COALESCE(last_error, 'Interrupted by daemon restart')
             WHERE COALESCE(daemon_epoch_id, '') != ?1
               AND status NOT IN ('stopped', 'error')
               AND (in_flight_turn_seq IS NOT NULL OR (interrupted_turn_seq IS NOT NULL AND status != 'interrupted'))",
            params![current_epoch],
        )
        .map_err(|e| format!("reconcile interrupted: {e}"))?;
    let hibernated = tx
        .execute(
            "UPDATE sessions
             SET status = 'hibernated'
             WHERE COALESCE(daemon_epoch_id, '') != ?1
               AND status IN ('starting', 'idle', 'running', 'waiting_permission')",
            params![current_epoch],
        )
        .map_err(|e| format!("reconcile hibernated: {e}"))?;
    tx.commit()
        .map_err(|e| format!("commit reconcile_epoch: {e}"))?;
    Ok(EpochReconciliation {
        hibernated,
        interrupted,
    })
}

fn search_fts(conn: &Connection, query: &str, limit: usize) -> Result<Vec<SearchHit>, String> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    // Quote each token safely so punctuation/hyphens never trigger FTS5 syntax errors.
    let fts_query: String = trimmed
        .split_whitespace()
        .map(|tok| format!("\"{}\"*", tok.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mut stmt = conn
        .prepare(
            "SELECT m.channel_id, c.name, m.seq, m.from_handle, m.body, m.timestamp_ms
             FROM local.search_fts f
             JOIN main.channel_messages m ON m.rowid = f.rowid
             LEFT JOIN main.channels c ON c.id = m.channel_id
             WHERE search_fts MATCH ?1
             ORDER BY m.timestamp_ms DESC
             LIMIT ?2",
        )
        .map_err(|e| format!("prepare fts search: {e}"))?;
    let hits = stmt
        .query_map(params![fts_query, limit.clamp(1, 100) as i64], |r| {
            let body: String = r.get(4)?;
            let snippet = blobs::middle_truncate_utf8(&body, 240);
            Ok(SearchHit {
                channel_id: r.get(0)?,
                channel_name: r.get(1)?,
                seq: r.get::<_, i64>(2)?.max(0) as u64,
                from_handle: r.get(3)?,
                snippet,
                timestamp_ms: r.get::<_, i64>(5)?.max(0) as u64,
            })
        })
        .map_err(|e| format!("query fts search: {e}"))?
        .flatten()
        .collect();
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn legacy_session_list_is_exact_and_atomic() {
        let mut db = open_in_memory().unwrap();
        db.execute_batch(
            "INSERT INTO sessions(id,driver,cwd,created_at,updated_at,repl_guest) VALUES
                ('first','pi','/workspace/demo',1,1,NULL),
                ('second','pi','/workspace/demo',1,1,NULL),
                ('other','pi','/workspace/demo',1,1,NULL),
                ('pinned','pi','/workspace/demo',1,1,'janet');",
        )
        .unwrap();
        let adopt = |db: &mut Connection, ids: &[&str]| {
            let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
            adopt_legacy_guest(db, GuestId::Janet, Some(&ids))
        };
        assert!(adopt(&mut db, &[]).is_err());
        for invalid in ["missing", "first", "pinned"] {
            assert!(adopt(&mut db, &["first", invalid]).is_err(), "{invalid}");
        }
        // The same first ID must still be available after each failed transaction.
        adopt(&mut db, &["first", "second"]).unwrap();
        let unpinned: String = db
            .query_row(
                "SELECT group_concat(id) FROM sessions WHERE repl_guest IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(unpinned, "other");
    }

    #[test]
    fn only_explicit_adoption_pins_legacy_sessions_and_never_repins() {
        use GuestId::{Janet, Monty};

        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let path = dir.path().join("cant.db");
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        StateStore::open(&cfg).unwrap().0.shutdown();
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "INSERT INTO sessions(id,driver,cwd,created_at,updated_at,repl_guest) VALUES
                ('legacy','pi','/workspace/demo',1,1,NULL),
                ('matched','pi','/workspace/demo',1,1,NULL),
                ('mixed','pi','/workspace/demo',1,1,NULL),
                ('other','pi','/workspace/demo',1,1,NULL),
                ('unknown','pi','/workspace/demo',1,1,'future'),
                ('corrupt','pi','/workspace/demo',1,1,CAST(x'ff' AS TEXT)),
                ('blob','pi','/workspace/demo',1,1,CAST('janet' AS BLOB));
             INSERT INTO repl_checkpoints(language,sid,cwd,owner) VALUES
                ('monty','legacy','/workspace/demo',NULL),
                ('janet','matched','/workspace/demo','matched'),
                ('janet','mixed','/workspace/demo','mixed'),
                ('monty','mixed','/workspace/demo','mixed'),
                ('future','alias','/workspace/demo','other');",
            )
            .unwrap();
        let (store, _) = StateStore::open(&cfg).unwrap();
        let rows = || {
            store
                .load_sessions_snapshot()
                .unwrap()
                .sessions
                .into_iter()
                .map(|s| (s.row.summary.id.clone(), s.row))
                .collect::<HashMap<_, _>>()
        };
        assert!(store
            .adopt_legacy_guest(GuestId::PsychoScript, None)
            .is_err());
        let initial = rows();
        assert_eq!(initial.len(), 7);
        assert!(initial.values().all(|row| row.repl_guest.is_none()));

        // A fresh insert sets its pin. An upsert can update other fields but
        // must not fill a legacy NULL, repair a bad pin or replace a valid one.
        let mut row = initial["legacy"].clone();
        row.repl_guest = Some(Monty.into());
        for id in ["legacy", "unknown", "fresh"] {
            row.summary.id = id.into();
            store
                .commit(StoreOp::UpsertSession(Box::new(row.clone())))
                .unwrap();
        }
        row.repl_guest = Some(Janet.into());
        row.updated_at = 2;
        store.commit(StoreOp::UpsertSession(Box::new(row))).unwrap();
        assert_eq!(rows()["fresh"].updated_at, 2);
        store.adopt_legacy_guest(Janet, None).unwrap();
        store.adopt_legacy_guest(Janet, None).unwrap();
        let bulk = rows();
        assert_eq!(bulk["legacy"].repl_guest, Some(Janet.into()));
        assert_eq!(bulk["matched"].repl_guest, Some(Janet.into()));
        assert_eq!(bulk["fresh"].repl_guest, Some(Monty.into()));
        for id in ["mixed", "other", "unknown", "corrupt", "blob"] {
            assert_eq!(bulk[id].repl_guest, None, "{id}");
        }
        store
            .adopt_legacy_guest(Monty, Some(vec!["mixed".into()]))
            .unwrap();
        for id in ["mixed", "missing", "unknown", "corrupt", "blob"] {
            assert!(
                store
                    .adopt_legacy_guest(Janet, Some(vec![id.into()]))
                    .is_err(),
                "{id}"
            );
        }
        let scoped = rows();
        assert_eq!(scoped["mixed"].repl_guest, Some(Monty.into()));
        assert_eq!(scoped["other"].repl_guest, None);
        store.shutdown();
        let db = Connection::open(path).unwrap();
        let checkpoints: i64 = db
            .query_row("SELECT count(*) FROM repl_checkpoints", [], |r| r.get(0))
            .unwrap();
        assert_eq!(checkpoints, 5);
    }

    #[test]
    fn janet_cold_access_loss_is_atomic_even_without_image_support() {
        let mut db = open_in_memory().unwrap();
        let blobs = BlobStore::new(None, 1024, 4096);
        db.execute_batch(
            "INSERT INTO channels(id,kind,created_at,updated_at,members_json)
             VALUES ('orchard','room',1,1,json_array('chief','guest'));
             INSERT INTO sessions(id,driver,cwd,channel_id,created_at,updated_at)
             VALUES ('chief','demo','/workspace/demo','orchard',1,1);
             INSERT INTO repl_checkpoints(sid,cwd,home,owner) VALUES
             ('guest','/workspace/demo',NULL,NULL),
             ('guest','/workspace/demo','orchard',NULL),
             ('codex-demo','/workspace/demo','orchard','chief'),
             ('chief','/workspace/demo','orchard','chief');",
        )
        .unwrap();
        for home in [None, Some("orchard")] {
            assert!(db.execute("INSERT INTO repl_checkpoints(sid,cwd,home) VALUES ('guest','/workspace/demo',?1)", [home]).is_err());
        }
        let count = |db: &Connection| {
            db.query_row("SELECT count(*) FROM repl_checkpoints", [], |r| {
                r.get::<_, usize>(0)
            })
            .unwrap()
        };
        let mut row = load_comms(&db, &blobs).unwrap().channels.remove(0).row;
        row.visibility = ChannelVisibility::Private;
        db.execute_batch("CREATE TRIGGER reject BEFORE DELETE ON repl_checkpoints BEGIN SELECT RAISE(IGNORE); END;").unwrap();
        assert!(apply_batch(
            &mut db,
            &blobs,
            &[StoreOp::PrivatizeChannel(row.clone())],
            0
        )
        .is_err());
        assert_eq!(count(&db), 4);
        assert_eq!(
            load_comms(&db, &blobs).unwrap().channels[0].row.visibility,
            ChannelVisibility::Public
        );
        db.execute_batch("DROP TRIGGER reject").unwrap();
        apply_batch(
            &mut db,
            &blobs,
            &[StoreOp::PrivatizeChannel(row.clone())],
            0,
        )
        .unwrap();
        assert_eq!(count(&db), 3); // no borrowed alias access
        row.members.remove("guest");
        apply_batch(
            &mut db,
            &blobs,
            &[StoreOp::ChangeChannelRoute(row.clone())],
            0,
        )
        .unwrap();
        assert_eq!(count(&db), 2);
        row.visibility = ChannelVisibility::Public;
        row.members.clear();
        apply_batch(
            &mut db,
            &blobs,
            &[StoreOp::LeaveRoom(row, "chief".into())],
            0,
        )
        .unwrap();
        assert_eq!(count(&db), 1);
        assert!(db
            .query_row("SELECT home IS NULL FROM repl_checkpoints", [], |r| r
                .get::<_, bool>(0))
            .unwrap());
    }

    #[test]
    fn disk_roundtrip_with_blobs_missing_blob_fallback_and_gc() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            max_total_mb: 64,
            blob_ttl_days: 7,
            closed_room_ttl_days: 30,
            max_blob_bytes: 256 * 1024,
            inline_threshold_bytes: 1024,
            ..Default::default()
        };

        let big_body = "alpha-beta-gamma ".repeat(400); // ~6.8 KiB > 1 KiB threshold
        let big_output = "cargo test output line\n".repeat(300);
        let old_ts = now_ms().saturating_sub(20 * 24 * 60 * 60 * 1000);

        {
            let (store, notice) = StateStore::open(&cfg).expect("open store");
            assert!(notice.is_none());
            store.send(StoreOp::SetNextChannelNum(3));
            store.send(StoreOp::UpsertChannel(ChannelRow {
                id: "ch-3".into(),
                kind: ChannelKind::Room,
                visibility: ChannelVisibility::Public,
                name: Some("design".into()),
                topic: Some("persistence".into()),
                closed: false,
                summary: None,
                pinned: false,
                archived_at: None,
                ephemeral: false,
                group: None,
                hub: false,
                workspaces_rev: 0,
                workspaces: vec![],
                prompts: None,
                members: BTreeSet::from(["human".to_string()]),
                read_cursors: HashMap::new(),
                notified_cursors: HashMap::new(),
                next_seq: 1,
                env_rev: 1,
                next_watch_seq: 0,
                created_at: old_ts,
                updated_at: old_ts,
            }));
            store.send(StoreOp::InsertMessage {
                channel_id: "ch-3".into(),
                message: ChannelMessage {
                    origin: None,
                    history: None,
                    reply_position: None,
                    seq: 1,
                    channel_id: "ch-3".into(),
                    from: "human".into(),
                    from_handle: "kitfre".into(),
                    body: big_body.clone(),
                    timestamp_ms: old_ts,
                },
            });
            store.send(StoreOp::UpsertRoomBinding {
                channel_id: "ch-3".into(),
                env_rev: 1,
                binding: RoomBinding {
                    key: "room/goal".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"title": "Persist everything"}),
                    },
                    owner_handle: "kitfre".into(),
                    owner_session_id: "human".into(),
                    doc: Some("goal".into()),
                    shape: "obj".into(),
                    rev: 1,
                    updated_ms: old_ts,
                },
                change: RoomEnvChange {
                    rev: 1,
                    key: "room/goal".into(),
                    op: RoomChangeOp::Added,
                    by_handle: "kitfre".into(),
                    by_session_id: "human".into(),
                    shape: "obj".into(),
                    diff: None,
                    doc: Some("goal".into()),
                    timestamp_ms: old_ts,
                },
            });
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                guest_pinned: false,
                repl_guest: Some(GuestId::Janet.into()),
                summary: SessionSummary {
                    id: "sess_abc".into(),
                    channel_id: Some("ch-3".into()),
                    parent_session_id: None,
                    driver: "pi".into(),
                    cwd: "/tmp".into(),
                    model: None,
                    available_models: Vec::new(),
                    handle: Some("steward".into()),
                    role: AgentRole::Steward,
                    status: SessionStatus::Idle,
                    last_error: None,
                    resume_mode: None,
                    interrupted_turn_seq: None,
                    last_turn_metrics: None,
                    context_usage: None,
                    active_checkpoint_id: None,
                    auto_rotate_percent: None,
                    last_checkpoint_stats: None,
                    node_id: None,
                    node_name: None,
                },
                daemon_epoch_id: Some(store.daemon_epoch_id().to_string()),
                driver_handle_json: Some("{\"piSessionFile\":\"/tmp/a.jsonl\"}".into()),
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                next_turn_seq: 1,
                created_at: old_ts,
                updated_at: old_ts,
                checkpoint_seed_pending: false,
            })));
            store.send(StoreOp::InsertActivity {
                session_id: "sess_abc".into(),
                turn_seq: 1,
                call_id: Some("call-1".into()),
                kind: "tool".into(),
                summary: "cargo test".into(),
                code: Some("cargo test".into()),
                language: None,
                output: Some(big_output.clone()),
                display: None,
                is_error: false,
                timestamp_ms: old_ts,
            });
            store.flush();
            store.shutdown();
        }

        // Reopen from disk — simulate daemon restart.
        let (store2, notice2) = StateStore::open(&cfg).expect("reopen store");
        assert!(notice2.is_none());
        let comms = store2.load_comms_snapshot().expect("load comms");
        assert_eq!(comms.next_channel_num, 3);
        assert_eq!(comms.channels.len(), 1);
        assert_eq!(comms.channels[0].messages[0].body, big_body);
        assert_eq!(comms.channels[0].bindings.len(), 1);
        assert_eq!(comms.channels[0].bindings[0].key, "room/goal");

        let hits = store2
            .search_messages("alpha-beta", 10)
            .expect("fts search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].channel_id, "ch-3");

        // Run GC: old activity blob (>7d) expires while keeping preview + chat intact.
        let gc = store2.run_gc(false).expect("run gc");
        assert_eq!(gc.expired_blobs, 1);
        let acts = store2
            .load_session_activities("sess_abc", 10)
            .expect("acts");
        assert_eq!(acts.len(), 1);
        let pruned_out = acts[0].output.as_deref().unwrap_or("");
        assert!(
            pruned_out.contains("stored in compressed blob")
                || pruned_out.contains("cargo test output line")
        );
        assert!(pruned_out.len() < big_output.len());

        let stats = store2.storage_stats().expect("stats");
        assert!(stats.enabled);
        assert_eq!(stats.channel_count, 1);
        assert_eq!(stats.message_count, 1);
        store2.shutdown();
    }

    #[test]
    fn epoch_reconciliation_hibernates_idle_and_marks_in_flight_interrupted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let ts = now_ms();
        {
            let (store, _) = StateStore::open(&cfg).expect("open 1");
            let ep = store.daemon_epoch_id().to_string();
            for (sid, status, in_flight) in [
                ("sess_idle", SessionStatus::Idle, None),
                ("sess_busy", SessionStatus::Running, Some(7)),
                ("sess_stop", SessionStatus::Stopped, None),
            ] {
                store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                    guest_pinned: false,
                    repl_guest: Some(GuestId::Janet.into()),
                    summary: SessionSummary {
                        id: sid.into(),
                        channel_id: Some("ch-1".into()),
                        parent_session_id: None,
                        driver: "pi".into(),
                        cwd: "/tmp".into(),
                        model: None,
                        available_models: Vec::new(),
                        handle: Some(sid.into()),
                        role: AgentRole::Peer,
                        status,
                        last_error: None,
                        resume_mode: None,
                        interrupted_turn_seq: None,
                        last_turn_metrics: None,
                        context_usage: None,
                        active_checkpoint_id: None,
                        auto_rotate_percent: None,
                        last_checkpoint_stats: None,
                        node_id: None,
                        node_name: None,
                    },
                    daemon_epoch_id: Some(ep.clone()),
                    driver_handle_json: None,
                    in_flight_turn_seq: in_flight,
                    interrupted_turn_seq: None,
                    resume_mode: None,
                    system_prompt: None,
                    next_turn_seq: in_flight.unwrap_or(1),
                    created_at: ts,
                    updated_at: ts,
                    checkpoint_seed_pending: false,
                })));
            }
            store.flush();
            store.shutdown();
        }

        // Second boot gets a fresh epoch and reconciles prior epoch sessions.
        let (store2, _) = StateStore::open(&cfg).expect("open 2");
        let rec = store2.reconcile_previous_epoch().expect("reconcile");
        assert_eq!(rec.hibernated, 1);
        assert_eq!(rec.interrupted, 1);

        let snap = store2.load_sessions_snapshot().expect("load sessions");
        let by_id: HashMap<String, SessionSummary> = snap
            .sessions
            .into_iter()
            .map(|s| (s.row.summary.id.clone(), s.row.summary))
            .collect();
        assert_eq!(by_id["sess_idle"].status, SessionStatus::Hibernated);
        assert_eq!(by_id["sess_busy"].status, SessionStatus::Interrupted);
        assert_eq!(by_id["sess_busy"].interrupted_turn_seq, Some(7));
        assert_eq!(by_id["sess_stop"].status, SessionStatus::Stopped);
        store2.shutdown();
    }

    #[test]
    fn comms_hub_restart_preserves_ids_messages_board_and_pin_protection() {
        use crate::comms::{
            env::{CasExpectation, RoomSetOpts},
            CommsHub, OpenChannelOpts,
        };
        use std::sync::Arc;

        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            closed_room_ttl_days: 7,
            ..Default::default()
        };

        let cwd = std::path::Path::new("/tmp");
        {
            let (store, _) = StateStore::open(&cfg).expect("open");
            let store = Arc::new(store);
            let hub = CommsHub::with_store(Arc::clone(&store));
            let opened = hub
                .open_channel(
                    "human",
                    cwd,
                    OpenChannelOpts {
                        name: Some("roadmap".into()),
                        message: Some("Let's ship persistence!".into()),
                        ..Default::default()
                    },
                )
                .expect("open room");
            assert_eq!(opened.channel.id, "ch-1");
            hub.pin_channel(Some("human"), "ch-1", true).expect("pin");
            hub.room_env_set(
                "human",
                Some("ch-1"),
                RoomSetOpts {
                    name: "goal".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"milestone": 1}),
                    },
                    doc: Some("active goal".into()),
                    shared: true,
                    expectation: CasExpectation::Any,
                },
            )
            .expect("set room/goal");
            store.flush();
            store.shutdown();
        }

        // Reopen hub after simulated cant restart.
        let (store2, _) = StateStore::open(&cfg).expect("reopen");
        let store2 = Arc::new(store2);
        let hub2 = CommsHub::with_store(Arc::clone(&store2));
        let list = hub2.list_channels(Some("human"), true);
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].id, "ch-1");
        assert!(list[0].pinned);
        assert_eq!(list[0].message_count, 1);

        // Opening a second room allocates ch-2 (no ch-1 collision!).
        let opened2 = hub2
            .open_channel(
                "human",
                cwd,
                OpenChannelOpts {
                    name: Some("second".into()),
                    ..Default::default()
                },
            )
            .expect("open 2");
        assert_eq!(opened2.channel.id, "ch-2");

        let env_snap = hub2
            .room_env_snapshot(Some("human"), "ch-1")
            .expect("room env");
        assert_eq!(env_snap.rev, 1);
        assert_eq!(env_snap.bindings.len(), 1);
        assert_eq!(env_snap.bindings[0].key, "room/goal");
        store2.shutdown();
    }

    #[test]
    fn channel_prompts_persist_across_reopen_and_v1_migration() {
        use crate::comms::CommsHub;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");

        // Simulate a v1 database (without prompts_json column) to verify v1 -> v2 migration.
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE channels (
                    id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    name TEXT,
                    topic TEXT,
                    closed INTEGER NOT NULL DEFAULT 0,
                    summary TEXT,
                    pinned INTEGER NOT NULL DEFAULT 0,
                    archived_at INTEGER,
                    workspaces_json TEXT NOT NULL DEFAULT '[]',
                    members_json TEXT NOT NULL DEFAULT '[]',
                    read_cursors_json TEXT NOT NULL DEFAULT '{}',
                    notified_cursors_json TEXT NOT NULL DEFAULT '{}',
                    next_seq INTEGER NOT NULL DEFAULT 0,
                    env_rev INTEGER NOT NULL DEFAULT 0,
                    next_watch_seq INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE channel_messages (
                    channel_id TEXT NOT NULL, seq INTEGER NOT NULL, from_id TEXT NOT NULL,
                    from_handle TEXT NOT NULL, body TEXT NOT NULL, body_blob_hash TEXT,
                    body_raw_bytes INTEGER NOT NULL DEFAULT 0, timestamp_ms INTEGER NOT NULL,
                    PRIMARY KEY (channel_id, seq)
                );
                CREATE TABLE room_env_bindings (
                    channel_id TEXT NOT NULL, key TEXT NOT NULL, kind_json TEXT NOT NULL,
                    value_blob_hash TEXT, value_raw_bytes INTEGER NOT NULL DEFAULT 0,
                    owner_handle TEXT NOT NULL, owner_session_id TEXT NOT NULL, doc TEXT,
                    shape TEXT NOT NULL, rev INTEGER NOT NULL, updated_ms INTEGER NOT NULL,
                    PRIMARY KEY (channel_id, key)
                );
                CREATE TABLE room_env_changes (
                    channel_id TEXT NOT NULL, rev INTEGER NOT NULL, key TEXT NOT NULL,
                    op TEXT NOT NULL, by_handle TEXT NOT NULL, by_session_id TEXT NOT NULL,
                    shape TEXT NOT NULL, diff TEXT, doc TEXT, timestamp_ms INTEGER NOT NULL,
                    PRIMARY KEY (channel_id, rev)
                );
                CREATE TABLE room_env_watches (
                    channel_id TEXT NOT NULL, watch_id TEXT NOT NULL, watcher_session_id TEXT NOT NULL,
                    watcher_handle TEXT NOT NULL, pattern_json TEXT NOT NULL, filter_json TEXT NOT NULL,
                    once INTEGER NOT NULL DEFAULT 0, note TEXT,
                    PRIMARY KEY (channel_id, watch_id)
                );
                CREATE TABLE sessions (
                    id TEXT PRIMARY KEY, channel_id TEXT, parent_session_id TEXT,
                    driver TEXT NOT NULL, cwd TEXT NOT NULL, model TEXT, handle TEXT,
                    role TEXT NOT NULL DEFAULT 'peer', status TEXT NOT NULL DEFAULT 'idle',
                    daemon_epoch_id TEXT, driver_handle_json TEXT, in_flight_turn_seq INTEGER,
                    interrupted_turn_seq INTEGER, resume_mode TEXT, system_prompt TEXT,
                    last_error TEXT, next_turn_seq INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
                );
                CREATE TABLE session_turns (
                    session_id TEXT NOT NULL, seq INTEGER NOT NULL, role TEXT NOT NULL,
                    text TEXT NOT NULL, text_blob_hash TEXT, text_raw_bytes INTEGER NOT NULL DEFAULT 0,
                    timestamp_ms INTEGER NOT NULL, PRIMARY KEY (session_id, seq)
                );
                CREATE TABLE session_activities (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL,
                    turn_seq INTEGER NOT NULL DEFAULT 0, call_id TEXT, kind TEXT NOT NULL,
                    summary TEXT NOT NULL, code_preview TEXT, output_preview TEXT,
                    output_blob_hash TEXT, output_raw_bytes INTEGER NOT NULL DEFAULT 0,
                    is_error INTEGER NOT NULL DEFAULT 0, timestamp_ms INTEGER NOT NULL
                );
                CREATE TABLE blobs (
                    hash TEXT PRIMARY KEY, raw_bytes INTEGER NOT NULL, compressed_bytes INTEGER NOT NULL,
                    created_at INTEGER NOT NULL, last_accessed_at INTEGER NOT NULL
                );
                INSERT INTO channels(id, kind, name, created_at, updated_at)
                VALUES ('ch-1', 'room', 'legacy', 100, 100);
                PRAGMA user_version = 1;",
            )
            .unwrap();
        }

        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let expected_prompts = RoomPrompts {
            common: Some("shared room rules".into()),
            steward: Some("steward prompt".into()),
            peer: Some("peer prompt".into()),
        };

        {
            let (store, notice) = StateStore::open(&cfg).expect("migrate v1 -> v2");
            assert!(notice.is_none(), "unexpected recovery notice: {notice:?}");
            let store = Arc::new(store);
            let hub = CommsHub::with_store(Arc::clone(&store));
            let channels = hub.list_channels(Some("human"), true);
            assert_eq!(channels.len(), 1);
            assert_eq!(channels[0].name.as_deref(), Some("legacy"));
            assert_eq!(channels[0].visibility, ChannelVisibility::Public);
            assert!(channels[0].prompts.is_none());

            let updated = hub
                .set_channel_prompts(Some("human"), "#legacy", Some(expected_prompts.clone()))
                .expect("set prompts");
            assert_eq!(updated.prompts.as_ref(), Some(&expected_prompts));
            store.flush();
            store.shutdown();
        }

        {
            let (store2, notice) = StateStore::open(&cfg).expect("reopen migrated");
            assert!(notice.is_none());
            let store2 = Arc::new(store2);
            let hub2 = CommsHub::with_store(Arc::clone(&store2));
            let channels = hub2.list_channels(Some("human"), true);
            assert_eq!(channels.len(), 1);
            assert_eq!(channels[0].prompts.as_ref(), Some(&expected_prompts));
            store2.shutdown();
        }
    }

    fn corrupt_backups(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".corrupt."))
            .collect()
    }

    #[test]
    fn schema_too_new_returns_err_without_quarantining() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sentinel (k TEXT PRIMARY KEY);
                 INSERT INTO sentinel(k) VALUES ('keep-me');
                 PRAGMA user_version = 999;",
            )
            .unwrap();
        }
        let original_bytes = std::fs::read(&db_path).unwrap();

        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let err = match StateStore::open(&cfg) {
            Ok(_) => panic!("expected SchemaTooNew error"),
            Err(err) => err,
        };
        assert!(
            matches!(
                err,
                DbOpenError::SchemaTooNew {
                    found: 999,
                    supported: schema::CURRENT_SCHEMA_VERSION,
                }
            ),
            "unexpected error: {err:?}"
        );
        assert!(
            corrupt_backups(dir.path()).is_empty(),
            "SchemaTooNew must never quarantine cant.db"
        );
        assert_eq!(
            std::fs::read(&db_path).unwrap(),
            original_bytes,
            "cant.db bytes must remain untouched on SchemaTooNew"
        );
    }

    #[test]
    fn held_lock_and_concurrent_open_return_locked_without_quarantining() {
        use std::fs::OpenOptions;
        use std::time::Duration;

        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };

        let (store1, notice) = StateStore::open(&cfg).expect("open store1");
        assert!(notice.is_none());
        store1.send(StoreOp::UpsertChannel(ChannelRow {
            id: "ch-1".into(),
            kind: ChannelKind::Room,
            visibility: ChannelVisibility::Public,
            name: Some("demo-room".into()),
            topic: None,
            closed: false,
            summary: None,
            pinned: false,
            archived_at: None,
            ephemeral: false,
            group: None,
            hub: false,
            workspaces_rev: 0,
            workspaces: vec![],
            prompts: None,
            members: BTreeSet::from(["human".to_string()]),
            read_cursors: HashMap::new(),
            notified_cursors: HashMap::new(),
            next_seq: 0,
            env_rev: 0,
            next_watch_seq: 0,
            created_at: 100,
            updated_at: 100,
        }));
        store1.flush();

        // Concurrent open while store1 is alive must fail with Locked and never quarantine.
        let err = match StateStore::open_with_lock_timeout(&cfg, Duration::from_millis(120)) {
            Ok(_) => panic!("expected Locked error on concurrent open"),
            Err(err) => err,
        };
        assert!(
            matches!(err, DbOpenError::Locked { .. }),
            "unexpected error: {err:?}"
        );
        assert!(
            corrupt_backups(dir.path()).is_empty(),
            "lock contention must never quarantine cant.db"
        );

        store1.shutdown();

        // Externally held cant.db.lock must also fail cleanly without modifying cant.db.
        let lock_path = dir.path().join("cant.db.lock");
        let db_path = dir.path().join("cant.db");
        let db_bytes_before = std::fs::read(&db_path).unwrap();
        let external_lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        external_lock.try_lock().expect("acquire external lock");

        let err = match StateStore::open_with_lock_timeout(&cfg, Duration::from_millis(120)) {
            Ok(_) => panic!("expected Locked error on external lock"),
            Err(err) => err,
        };
        assert!(
            matches!(err, DbOpenError::Locked { .. }),
            "unexpected error: {err:?}"
        );
        assert!(corrupt_backups(dir.path()).is_empty());
        assert_eq!(std::fs::read(&db_path).unwrap(), db_bytes_before);

        // Releasing the external lock within the default retry window allows clean handoff.
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            drop(external_lock);
        });
        let (store2, notice2) = StateStore::open(&cfg).expect("handoff open after lock release");
        releaser.join().unwrap();
        assert!(notice2.is_none());
        let snap = store2.load_comms_snapshot().expect("load comms");
        assert_eq!(snap.channels.len(), 1);
        assert_eq!(snap.channels[0].row.name.as_deref(), Some("demo-room"));
        store2.shutdown();
    }

    #[test]
    fn genuine_corrupt_db_quarantines_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");
        let garbage = b"not a valid sqlite database header at all";
        std::fs::write(&db_path, garbage).unwrap();

        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let (store, notice) = StateStore::open(&cfg).expect("recover corrupt db");
        let notice = notice.expect("expected quarantine recovery notice");
        assert!(
            notice.contains("Quarantined corrupt"),
            "unexpected recovery notice: {notice}"
        );

        let backups = corrupt_backups(dir.path());
        let quarantined = backups
            .iter()
            .find(|name| name.starts_with("cant.db.corrupt.") && !name.ends_with("-wal"))
            .unwrap_or_else(|| {
                panic!("expected quarantined cant.db.corrupt.<ts>, found: {backups:?}")
            });
        assert_eq!(
            std::fs::read(dir.path().join(quarantined)).unwrap(),
            garbage,
            "quarantined backup should preserve original corrupt bytes"
        );

        let snap = store.load_comms_snapshot().expect("fresh db works");
        assert!(snap.channels.is_empty());
        store.shutdown();
    }

    #[test]
    fn v20_to_v21_migration_and_compaction_ceiling_round_trip_and_version_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");

        // Exercise the v21 migration by removing its table and resetting user_version.
        {
            let cfg = PersistenceConfig {
                enabled: true,
                data_dir: Some(dir.path().to_path_buf()),
                ..PersistenceConfig::default()
            };
            let (store0, notice0) = StateStore::open(&cfg).expect("open fresh store");
            assert!(notice0.is_none());
            store0.shutdown();

            let conn = rusqlite::Connection::open(&db_path).expect("open raw sqlite");
            conn.execute_batch(
                "DROP INDEX idx_channels_ephemeral_updated;
                 ALTER TABLE channels DROP COLUMN ephemeral;
                 DROP TABLE repl_checkpoints;
                 DROP TRIGGER IF EXISTS delete_session_context;
                 DROP TABLE session_events;
                 CREATE TABLE session_turns (
                     session_id TEXT NOT NULL,
                     seq INTEGER NOT NULL,
                     role TEXT NOT NULL,
                     text TEXT NOT NULL,
                     text_blob_hash TEXT,
                     text_raw_bytes INTEGER NOT NULL DEFAULT 0,
                     timestamp_ms INTEGER NOT NULL,
                     room_reply INTEGER NOT NULL DEFAULT 0,
                     direct INTEGER NOT NULL DEFAULT 0,
                     PRIMARY KEY (session_id, seq)
                 );
                 CREATE TABLE session_activities (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     session_id TEXT NOT NULL,
                     turn_seq INTEGER NOT NULL DEFAULT 0,
                     call_id TEXT,
                     kind TEXT NOT NULL,
                     summary TEXT NOT NULL DEFAULT '',
                     code_preview TEXT,
                     output_preview TEXT,
                     output_blob_hash TEXT,
                     output_raw_bytes INTEGER NOT NULL DEFAULT 0,
                     is_error INTEGER NOT NULL DEFAULT 0,
                     timestamp_ms INTEGER NOT NULL
                 );
                 DROP TABLE IF EXISTS context_compaction_ceilings;
                 PRAGMA user_version = 20;",
            )
            .expect("downgrade to v20");
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(dir.path().join(format!("local.db{suffix}")));
            }
            let uv: u32 = conn
                .pragma_query_value(None, "user_version", |r| r.get(0))
                .unwrap();
            assert_eq!(uv, 20);
        }

        // Reopen with StateStore::open: must migrate cleanly v20 -> v21 without data loss or notice.
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let (store, notice) = StateStore::open(&cfg).expect("migrate v20 -> v21");
        assert!(notice.is_none(), "unexpected notice: {notice:?}");
        assert!(store.load_compaction_ceilings().unwrap().is_empty());

        // Validation rejects invalid rows.
        for bad in [
            CompactionCeilingRow {
                driver: "   ".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 200_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
            CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "".into(),
                context_window: 1_000_000,
                ceiling_tokens: 200_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
            CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 0,
                ceiling_tokens: 200_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
            CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 0,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
            CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "   ".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 200_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
            CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: (i64::MAX as u64) + 1,
                ceiling_tokens: 200_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
            CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 200_000,
                ceiling_tokens: 250_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 100,
            },
        ] {
            assert!(
                store.upsert_compaction_ceiling(bad.clone()).is_err(),
                "expected validation error for {bad:?}"
            );
        }

        // Insert 1.6.1 ceiling, update it in place, verify older timestamp cannot overwrite newer,
        // and verify 1.7.0 stays isolated.
        store
            .upsert_compaction_ceiling(CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 200_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 1_000,
            })
            .expect("insert 1.6.1");
        store
            .upsert_compaction_ceiling(CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 220_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 2_000,
            })
            .expect("update 1.6.1");
        // Older observed_at_ms MUST NOT clobber the newer 220_000@2000 row.
        store
            .upsert_compaction_ceiling(CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.6.1".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 90_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 1_500,
            })
            .expect("stale write safely ignored");
        store
            .upsert_compaction_ceiling(CompactionCeilingRow {
                driver: "agy".into(),
                driver_version: "1.7.0".into(),
                model: "demo-model".into(),
                context_window: 1_000_000,
                ceiling_tokens: 400_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 3_000,
            })
            .expect("insert 1.7.0");
        store.shutdown();

        // Reopen and verify persistence + version isolation.
        let conn = rusqlite::Connection::open(&db_path).expect("open raw sqlite");
        let uv: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(uv, schema::CURRENT_SCHEMA_VERSION);
        drop(conn);

        let (store2, notice2) = StateStore::open(&cfg).expect("reopen migrated database");
        assert!(notice2.is_none());
        let rows = store2.load_compaction_ceilings().expect("load ceilings");
        assert_eq!(rows.len(), 2);
        let r161 = rows
            .iter()
            .find(|r| r.driver_version == "1.6.1")
            .expect("1.6.1 row");
        assert_eq!(r161.ceiling_tokens, 220_000);
        assert_eq!(r161.observed_at_ms, 2_000);
        assert_eq!(r161.source, CompactionCeilingSource::Observed);
        let r170 = rows
            .iter()
            .find(|r| r.driver_version == "1.7.0")
            .expect("1.7.0 row");
        assert_eq!(r170.ceiling_tokens, 400_000);
        assert_eq!(r170.observed_at_ms, 3_000);
        store2.shutdown();
    }

    #[test]
    fn ephemeral_room_gc_expires_idle_and_protects_pinned_promoted_and_busy_sessions() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ephemeral_room_ttl_hours: 1,
            inline_threshold_bytes: 64,
            ..Default::default()
        };
        let now = now_ms();
        let old_ts = now.saturating_sub(2 * 60 * 60 * 1000);

        let make_channel = |id: &str, ephemeral: bool, pinned: bool, ts: u64| ChannelRow {
            id: id.into(),
            kind: ChannelKind::Room,
            visibility: ChannelVisibility::Public,
            name: Some(id.into()),
            topic: None,
            closed: false,
            summary: None,
            pinned,
            archived_at: None,
            ephemeral,
            group: None,
            hub: false,
            workspaces_rev: 0,
            workspaces: vec![],
            prompts: None,
            members: BTreeSet::from(["human".to_string()]),
            read_cursors: HashMap::new(),
            notified_cursors: HashMap::new(),
            next_seq: 1,
            env_rev: 1,
            next_watch_seq: 0,
            created_at: ts,
            updated_at: ts,
        };
        let make_session =
            |sid: &str, cid: &str, status: SessionStatus, interrupted: Option<u64>| SessionRow {
                guest_pinned: false,
                repl_guest: Some(GuestId::Janet.into()),
                summary: SessionSummary {
                    id: sid.into(),
                    channel_id: Some(cid.into()),
                    parent_session_id: None,
                    driver: "pi".into(),
                    cwd: "/workspace/demo".into(),
                    model: None,
                    available_models: Vec::new(),
                    handle: Some("helper".into()),
                    role: AgentRole::Steward,
                    status,
                    last_error: None,
                    resume_mode: None,
                    interrupted_turn_seq: interrupted,
                    last_turn_metrics: None,
                    context_usage: None,
                    active_checkpoint_id: None,
                    auto_rotate_percent: None,
                    last_checkpoint_stats: None,
                    node_id: None,
                    node_name: None,
                },
                daemon_epoch_id: None,
                driver_handle_json: None,
                in_flight_turn_seq: matches!(status, SessionStatus::Running).then_some(1),
                interrupted_turn_seq: interrupted,
                resume_mode: None,
                system_prompt: None,
                checkpoint_seed_pending: false,
                next_turn_seq: 1,
                created_at: old_ts,
                updated_at: old_ts,
            };

        let (store, notice) = StateStore::open(&cfg).expect("open store");
        assert!(notice.is_none());

        // 1. Expired idle ephemeral room (MUST expire along with message, blob, env, and idle session).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-expired",
            true,
            false,
            old_ts,
        )));
        store.send(StoreOp::InsertMessage {
            channel_id: "ch-expired".into(),
            message: ChannelMessage {
                origin: None,
                history: None,
                reply_position: None,
                seq: 1,
                channel_id: "ch-expired".into(),
                from: "human".into(),
                from_handle: "demo".into(),
                body: "ephemeral-blob-needle ".repeat(20),
                timestamp_ms: old_ts,
            },
        });
        store.send(StoreOp::UpsertRoomBinding {
            channel_id: "ch-expired".into(),
            env_rev: 1,
            binding: RoomBinding {
                key: "room/tmp".into(),
                kind: RoomBindingKind::Value {
                    value: json!("bye"),
                },
                owner_handle: "demo".into(),
                owner_session_id: "human".into(),
                doc: None,
                shape: "str".into(),
                rev: 1,
                updated_ms: old_ts,
            },
            change: RoomEnvChange {
                rev: 1,
                key: "room/tmp".into(),
                op: RoomChangeOp::Added,
                by_handle: "demo".into(),
                by_session_id: "human".into(),
                shape: "str".into(),
                diff: None,
                doc: None,
                timestamp_ms: old_ts,
            },
        });
        store.send(StoreOp::UpsertSession(Box::new(make_session(
            "sess_idle_eph",
            "ch-expired",
            SessionStatus::Idle,
            None,
        ))));
        let pi_file = store.pi_session_path("sess_idle_eph").unwrap();
        std::fs::write(&pi_file, "session-log").unwrap();

        // 2. Fresh ephemeral room (MUST NOT expire).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-fresh", true, false, now,
        )));
        // 3. Pinned old ephemeral room (MUST NOT expire).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-pinned",
            true,
            true,
            old_ts,
        )));
        // 4. Promoted old persistent room (MUST NOT expire).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-promoted",
            false,
            false,
            old_ts,
        )));
        // 5. Old ephemeral room with running session (MUST NOT expire).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-running",
            true,
            false,
            old_ts,
        )));
        store.send(StoreOp::UpsertSession(Box::new(make_session(
            "sess_running",
            "ch-running",
            SessionStatus::Running,
            None,
        ))));
        // 6. Old ephemeral room with interrupted turn (MUST NOT expire).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-interrupted",
            true,
            false,
            old_ts,
        )));
        store.send(StoreOp::UpsertSession(Box::new(make_session(
            "sess_interrupted",
            "ch-interrupted",
            SessionStatus::Hibernated,
            Some(1),
        ))));
        // 7. Old ephemeral room with waiting_permission session (MUST NOT expire).
        store.send(StoreOp::UpsertChannel(make_channel(
            "ch-perm", true, false, old_ts,
        )));
        store.send(StoreOp::UpsertSession(Box::new(make_session(
            "sess_perm",
            "ch-perm",
            SessionStatus::WaitingPermission,
            None,
        ))));
        store.flush();

        // Dry run counts only ch-expired without deleting.
        let dry = store.run_gc(true).expect("dry-run gc");
        assert_eq!(dry.expired_ephemeral_rooms, 1);
        assert!(pi_file.exists());
        assert_eq!(store.load_comms_snapshot().unwrap().channels.len(), 7);

        // Real run deletes ch-expired + its session, FTS, blobs, and Pi file; preserves all 6 others.
        let applied = store.run_gc(false).expect("apply gc");
        assert_eq!(applied.expired_ephemeral_rooms, 1);
        assert!(!pi_file.exists());
        assert!(store
            .search_messages("ephemeral-blob-needle", 10)
            .unwrap()
            .is_empty());
        let remaining: BTreeSet<String> = store
            .load_comms_snapshot()
            .unwrap()
            .channels
            .into_iter()
            .map(|c| c.row.id)
            .collect();
        assert_eq!(
            remaining,
            BTreeSet::from([
                "ch-fresh".to_string(),
                "ch-pinned".to_string(),
                "ch-promoted".to_string(),
                "ch-running".to_string(),
                "ch-interrupted".to_string(),
                "ch-perm".to_string(),
            ])
        );
        let sess_ids: BTreeSet<String> = store
            .load_sessions_snapshot()
            .unwrap()
            .sessions
            .into_iter()
            .map(|s| s.row.summary.id)
            .collect();
        assert!(!sess_ids.contains("sess_idle_eph"));
        assert_eq!(sess_ids.len(), 3);
        store.shutdown();

        // TTL = 0 disables auto-expiry completely.
        let mut disabled_cfg = cfg;
        disabled_cfg.ephemeral_room_ttl_hours = 0;
        let (store_disabled, _) = StateStore::open(&disabled_cfg).expect("open disabled ttl");
        store_disabled.send(StoreOp::UpsertChannel(make_channel(
            "ch-no-ttl",
            true,
            false,
            1,
        )));
        store_disabled.flush();
        let report = store_disabled.run_gc(false).expect("gc disabled");
        assert_eq!(report.expired_ephemeral_rooms, 0);
        assert!(store_disabled
            .load_comms_snapshot()
            .unwrap()
            .channels
            .iter()
            .any(|c| c.row.id == "ch-no-ttl"));
        store_disabled.shutdown();
    }

    #[test]
    fn gc_fixes_all_four_disk_leaks_and_dry_run_is_non_mutating() {
        use std::os::unix::fs::PermissionsExt;
        use std::time::{Duration, SystemTime};

        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let data_dir = dir.path().canonicalize().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(data_dir.clone()),
            max_total_mb: 256,
            repl_snapshots_max_mb: 64,
            stopped_session_ttl_days: 14,
            hibernated_checkpoint_ttl_days: 7,
            standalone_checkpoint_ttl_days: 3,
            blob_ttl_days: 365, // isolate stopped-session pruning from blob_ttl
            ..Default::default()
        };
        let (store, _) = StateStore::open(&cfg).expect("open store");
        store.enable_janet().unwrap();

        let now = now_ms();
        let old_20d = now.saturating_sub(20 * 24 * 60 * 60 * 1000) as i64;
        let old_10d = now.saturating_sub(10 * 24 * 60 * 60 * 1000) as i64;
        let old_5d = now.saturating_sub(5 * 24 * 60 * 60 * 1000) as i64;

        // Seed rooms, sessions, chat messages, turns, and large activities with blobs.
        let db = Connection::open(data_dir.join("cant.db")).unwrap();
        db.execute_batch(&format!(
            "INSERT INTO channels(id,kind,closed,pinned,members_json,created_at,updated_at) VALUES
             ('ch-open','room',0,0,json_array('sess-stop-open','sess-hib-old'),1,{now}),
             ('ch-pin','room',0,1,json_array('sess-stop-pin'),1,{now});
             INSERT INTO sessions(id,driver,cwd,channel_id,status,created_at,updated_at) VALUES
             ('sess-stop-open','pi','/workspace/demo','ch-open','stopped',1,{old_20d}),
             ('sess-stop-pin','pi','/workspace/demo','ch-pin','stopped',1,{old_20d}),
             ('sess-hib-old','pi','/workspace/demo','ch-open','hibernated',1,{old_10d});
             INSERT INTO channel_messages(channel_id,seq,from_id,from_handle,body,timestamp_ms) VALUES
             ('ch-open',1,'guide','guide','keep this chat',{old_20d});
             INSERT INTO session_events(session_id,event_kind,in_context,turn_seq,role,body,created_at_ms) VALUES
             ('sess-stop-open','turn',0,1,'user','keep this turn',{old_20d});"
        ))
        .unwrap();

        // Leak 1: create a sizable SQLite freelist (> 200 pages) by inserting & deleting rows.
        db.execute_batch(
            "CREATE TABLE _tmp_bloat(id INTEGER PRIMARY KEY, payload BLOB);
             WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 300)
             INSERT INTO _tmp_bloat SELECT x, randomblob(4096) FROM cnt;
             DROP TABLE _tmp_bloat;",
        )
        .unwrap();
        let freelist_before: u64 = db
            .pragma_query_value(None, "freelist_count", |r| r.get::<_, i64>(0))
            .unwrap() as u64;
        assert!(
            freelist_before >= 200,
            "expected substantial freelist, got {freelist_before}"
        );

        // Leak 2: stopped open-room session vs stopped pinned-room session artifacts.
        let long_out = "x".repeat(40_000);
        store.send(StoreOp::InsertActivity {
            session_id: "sess-stop-open".into(),
            turn_seq: 1,
            call_id: Some("c1".into()),
            kind: "repl".into(),
            summary: "big".into(),
            code: Some("1".into()),
            language: Some("janet".into()),
            output: Some(long_out.clone()),
            display: None,
            is_error: false,
            timestamp_ms: now,
        });
        store.send(StoreOp::InsertActivity {
            session_id: "sess-stop-pin".into(),
            turn_seq: 1,
            call_id: Some("c2".into()),
            kind: "repl".into(),
            summary: "big".into(),
            code: Some("1".into()),
            language: Some("janet".into()),
            output: Some(long_out),
            display: None,
            is_error: false,
            timestamp_ms: now,
        });
        store.flush();

        let pi_dir = data_dir.join("driver-sessions").join("pi");
        std::fs::create_dir_all(&pi_dir).unwrap();
        let pi_stop_open = pi_dir.join("sess-stop-open.jsonl");
        let pi_stop_pin = pi_dir.join("sess-stop-pin.jsonl");
        let pi_ghost_old = pi_dir.join("ghost-old.jsonl");
        let pi_ghost_fresh = pi_dir.join("ghost-fresh.jsonl");
        std::fs::write(&pi_stop_open, vec![b'a'; 8192]).unwrap();
        std::fs::write(&pi_stop_pin, vec![b'b'; 8192]).unwrap();
        std::fs::write(&pi_ghost_old, vec![b'c'; 8192]).unwrap();
        std::fs::write(&pi_ghost_fresh, vec![b'd'; 4096]).unwrap();

        let two_hours_ago = SystemTime::now() - Duration::from_secs(2 * 3600);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&pi_ghost_old)
            .unwrap()
            .set_modified(two_hours_ago)
            .unwrap();

        // Leak 4: expired unowned checkpoint, expired hibernated checkpoint, stopped checkpoint,
        // pinned checkpoint, plus orphan >1h and fresh <1h `.ckpt.zst` files.
        let ckpt_dir = data_dir.join("checkpoints");
        let mk_ckpt = |sid: &str,
                       owner: Option<&str>,
                       home: Option<&str>,
                       ts: i64|
         -> (String, PathBuf) {
            let bid = checkpoints::sidecar::fresh_blob_id();
            let comp =
                checkpoints::sidecar::write_sidecar(&ckpt_dir, &bid, &vec![0x33u8; 8192]).unwrap();
            db.execute(
                "INSERT INTO repl_checkpoints(
                    language,sid,cwd,owner,home,epoch,revision,phase,attempt,header,reservations,tag,
                    blob_id,raw_bytes,compressed_bytes,created_at_ms,last_used_at_ms
                 ) VALUES ('janet',?1,'/workspace/demo',?2,?3,zeroblob(16),1,'clean',1,x'',x'',zeroblob(32),?4,8192,?5,?6,?6)",
                params![sid, owner, home, bid, comp as i64, ts],
            )
            .unwrap();
            let p = checkpoints::sidecar::blob_path(&ckpt_dir, &bid).unwrap();
            (bid, p)
        };
        let (_b1, ckpt_stop_open) = mk_ckpt(
            "sess-stop-open",
            Some("sess-stop-open"),
            Some("ch-open"),
            old_20d,
        );
        let (_b2, ckpt_stop_pin) = mk_ckpt(
            "sess-stop-pin",
            Some("sess-stop-pin"),
            Some("ch-pin"),
            old_20d,
        );
        let (_b3, ckpt_hib_old) = mk_ckpt(
            "sess-hib-old",
            Some("sess-hib-old"),
            Some("ch-open"),
            old_10d,
        );
        let (_b4, ckpt_unowned_old) = mk_ckpt("standalone-old", None, None, old_5d);

        let orphan_old_id = checkpoints::sidecar::fresh_blob_id();
        checkpoints::sidecar::write_sidecar(&ckpt_dir, &orphan_old_id, b"orphan-old").unwrap();
        let orphan_old_path = checkpoints::sidecar::blob_path(&ckpt_dir, &orphan_old_id).unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&orphan_old_path)
            .unwrap()
            .set_modified(two_hours_ago)
            .unwrap();

        let orphan_fresh_id = checkpoints::sidecar::fresh_blob_id();
        checkpoints::sidecar::write_sidecar(&ckpt_dir, &orphan_fresh_id, b"orphan-fresh").unwrap();
        let orphan_fresh_path =
            checkpoints::sidecar::blob_path(&ckpt_dir, &orphan_fresh_id).unwrap();

        // Check upgraded `storage_stats()`.
        let stats = store.storage_stats().expect("storage_stats");
        assert!(stats.db_freelist_bytes > 0);
        assert!(stats.reclaimable_bytes > stats.db_freelist_bytes);
        assert_eq!(stats.repl_checkpoints.active_count, 1); // pinned checkpoint
        assert_eq!(stats.repl_checkpoints.hibernated_count, 1);
        assert_eq!(stats.repl_checkpoints.stopped_count, 1);
        assert_eq!(stats.repl_checkpoints.standalone_count, 1);
        assert!(!stats.repl_checkpoints.top_largest.is_empty());
        assert_eq!(stats.driver_sessions.orphan_files, 2);
        assert_eq!(stats.driver_sessions.stopped_files, 2);

        let freelist_before_dry: u64 = db
            .pragma_query_value(None, "freelist_count", |r| r.get::<_, i64>(0))
            .unwrap() as u64;
        assert!(freelist_before_dry >= 200);
        // Dry-run GC previews accurately and mutates ZERO files/rows.
        let dry = store.run_gc(true).expect("gc dry-run");
        assert!(dry.dry_run);
        assert_eq!(dry.pruned_stopped_sessions, 1);
        assert_eq!(dry.pruned_checkpoints, 3); // stop-open + hib-old + standalone-old
        assert_eq!(dry.orphan_driver_session_files, 1); // only >1h ghost-old
        assert_eq!(dry.orphan_checkpoint_files, 1); // only >1h orphan_old
        assert!(dry.freelist_reclaimed_bytes > 0);
        assert!(dry.freed_bytes > dry.freelist_reclaimed_bytes);
        assert!(pi_stop_open.exists() && pi_ghost_old.exists() && pi_ghost_fresh.exists());
        assert!(ckpt_stop_open.exists() && ckpt_hib_old.exists() && ckpt_unowned_old.exists());
        assert!(orphan_old_path.exists() && orphan_fresh_path.exists());
        let freelist_after_dry: u64 = db
            .pragma_query_value(None, "freelist_count", |r| r.get::<_, i64>(0))
            .unwrap() as u64;
        assert_eq!(freelist_after_dry, freelist_before_dry);

        // Real GC executes full reclaim cleanly!
        let applied = store.run_gc(false).expect("gc apply");
        assert!(!applied.dry_run);
        assert_eq!(applied.pruned_stopped_sessions, 1);
        assert_eq!(applied.pruned_checkpoints, 3);
        assert_eq!(applied.orphan_driver_session_files, 1);
        assert_eq!(applied.orphan_checkpoint_files, 1);
        assert!(applied.freelist_reclaimed_bytes > 0);

        // 1) Freelist reclaimed completely!
        let freelist_after: u64 = db
            .pragma_query_value(None, "freelist_count", |r| r.get::<_, i64>(0))
            .unwrap() as u64;
        assert_eq!(
            freelist_after, 0,
            "explicit gc must reclaim entire freelist"
        );

        // 2) Stopped open-room artifacts pruned while session row, chat messages, and turns survive;
        //    pinned channel artifacts stay completely untouched!
        assert!(!pi_stop_open.exists());
        assert!(!ckpt_stop_open.exists());
        assert!(pi_stop_pin.exists());
        assert!(ckpt_stop_pin.exists());
        let open_sess_exists: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE id='sess-stop-open')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let chat_count: u64 = db
            .query_row(
                "SELECT COUNT(*) FROM channel_messages WHERE channel_id='ch-open'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let turn_count: u64 = db
            .query_row(
                "SELECT COUNT(*) FROM session_events WHERE session_id='sess-stop-open' AND event_kind='turn'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let (open_blob, open_preview_len): (Option<String>, usize) = db
            .query_row(
                "SELECT body_blob_hash, octet_length(body) FROM session_events WHERE session_id='sess-stop-open' AND event_kind='activity'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let pin_blob: Option<String> = db
            .query_row(
                "SELECT body_blob_hash FROM session_events WHERE session_id='sess-stop-pin' AND event_kind='activity'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(open_sess_exists && chat_count == 1 && turn_count == 1);
        assert!(open_blob.is_none());
        assert!(open_preview_len <= 1024);
        assert!(pin_blob.is_some());

        // 3) Hibernated expired checkpoint marked phase='evicted' and sidecar deleted.
        let hib_phase: String = db
            .query_row(
                "SELECT phase FROM repl_checkpoints WHERE sid='sess-hib-old'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hib_phase, "evicted");
        assert!(!ckpt_hib_old.exists());

        // 4) Unowned expired checkpoint & >1h orphans deleted; <1h fresh orphans preserved!
        assert!(!ckpt_unowned_old.exists());
        assert!(!pi_ghost_old.exists());
        assert!(
            pi_ghost_fresh.exists(),
            "fresh <1h orphan .jsonl must be preserved"
        );
        assert!(!orphan_old_path.exists());
        assert!(
            orphan_fresh_path.exists(),
            "fresh <1h orphan .ckpt.zst must be preserved"
        );

        store.shutdown();
    }

    #[test]
    fn gc_preserves_pi_prefix_siblings_flight_fences_no_key_hibernated_and_dry_run_budget() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_dir = dir.path().canonicalize().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(data_dir.clone()),
            max_total_mb: 1, // 1 MiB budget to exercise Step 4b dry-run
            stopped_session_ttl_days: 14,
            hibernated_checkpoint_ttl_days: 7,
            standalone_checkpoint_ttl_days: 3,
            closed_room_ttl_days: 90,
            ..Default::default()
        };
        // Note: intentionally do NOT call `enable_janet()` and do NOT create `janet.key`.
        let (store, _) = StateStore::open(&cfg).expect("open store");
        let now = now_ms();
        let old_20d = now.saturating_sub(20 * 24 * 60 * 60 * 1000) as i64;
        let old_10d = now.saturating_sub(10 * 24 * 60 * 60 * 1000) as i64;

        let db = Connection::open(data_dir.join("cant.db")).unwrap();
        db.execute_batch(&format!(
            "INSERT INTO channels(id,kind,closed,pinned,members_json,created_at,updated_at) VALUES
             ('ch-open','room',0,0,json_array('foo','foo-bar','hib-nokey'),1,{now}),
             ('ch-closed-1','room',1,0,json_array('s-c1'),1,{old_10d}),
             ('ch-closed-2','room',1,0,json_array('s-c2'),1,{now});
             INSERT INTO sessions(id,driver,cwd,channel_id,status,created_at,updated_at) VALUES
             ('foo','pi','/workspace/demo','ch-open','stopped',1,{old_20d}),
             ('foo-bar','pi','/workspace/demo','ch-open','running',1,{now}),
             ('hib-nokey','pi','/workspace/demo','ch-open','hibernated',1,{old_10d}),
             ('s-c1','pi','/workspace/demo','ch-closed-1','stopped',1,{old_10d}),
             ('s-c2','pi','/workspace/demo','ch-closed-2','stopped',1,{now});"
        ))
        .unwrap();

        // 1) Pi filename prefix collision: `foo` (stopped) vs `foo-bar` (active).
        let pi_dir = data_dir.join("driver-sessions").join("pi");
        std::fs::create_dir_all(&pi_dir).unwrap();
        let foo_main = pi_dir.join("foo.jsonl");
        let foo_rot = pi_dir.join("foo-cp1.jsonl");
        let foobar_main = pi_dir.join("foo-bar.jsonl");
        let foobar_rot = pi_dir.join("foo-bar-cp1.jsonl");
        let c1_pi = pi_dir.join("s-c1.jsonl");
        let c2_pi = pi_dir.join("s-c2.jsonl");
        std::fs::write(&foo_main, vec![b'a'; 4096]).unwrap();
        std::fs::write(&foo_rot, vec![b'a'; 4096]).unwrap();
        std::fs::write(&foobar_main, vec![b'b'; 4096]).unwrap();
        std::fs::write(&foobar_rot, vec![b'b'; 4096]).unwrap();
        // Make ch-closed-1 large (1.2 MiB) and ch-closed-2 small (8 KiB) so evicting ONLY ch-closed-1
        // brings total back under 1 MiB!
        std::fs::write(&c1_pi, vec![b'c'; 1200 * 1024]).unwrap();
        std::fs::write(&c2_pi, vec![b'd'; 8192]).unwrap();

        // 2) Standalone `phase='flight'` crash fence (>3d old) must NEVER be deleted by standalone TTL.
        // 3) Hibernated checkpoint with no `janet.key` must be skipped (never written with all-zero tag).
        db.execute_batch(&format!(
            "INSERT INTO repl_checkpoints(
                language,sid,cwd,owner,home,epoch,revision,phase,attempt,header,reservations,tag,
                blob_id,raw_bytes,compressed_bytes,created_at_ms,last_used_at_ms
             ) VALUES
             ('janet','standalone-flight','/workspace/demo',NULL,NULL,zeroblob(16),1,'flight',1,x'',x'',zeroblob(32),NULL,0,0,{old_10d},{old_10d}),
             ('janet','hib-nokey','/workspace/demo','hib-nokey','ch-open',zeroblob(16),1,'clean',1,x'',x'',zeroblob(32),NULL,64,64,{old_10d},{old_10d});"
        ))
        .unwrap();

        // Dry-run Step 4b must evict ONLY 1 closed room (ch-closed-1), NOT both closed rooms!
        let dry = store.run_gc(true).expect("gc dry-run");
        assert_eq!(dry.budget_evicted_rooms, 1);
        assert_eq!(dry.pruned_checkpoints, 0); // flight preserved, no-key hibernated skipped!
        assert!(foo_main.exists() && foobar_main.exists() && c1_pi.exists() && c2_pi.exists());

        // Apply GC.
        let applied = store.run_gc(false).expect("gc apply");
        assert_eq!(applied.budget_evicted_rooms, 1);
        assert_eq!(applied.pruned_checkpoints, 0);
        // `foo`'s files deleted; `foo-bar`'s files untouched!
        assert!(!foo_main.exists() && !foo_rot.exists());
        assert!(foobar_main.exists() && foobar_rot.exists());
        // `ch-closed-1` evicted; `ch-closed-2` preserved!
        assert!(!c1_pi.exists() && c2_pi.exists());
        // Standalone `flight` fence preserved!
        let flight_exists: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM repl_checkpoints WHERE sid='standalone-flight' AND phase='flight')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(flight_exists);
        // No `janet.key` created and `hib-nokey` stayed untouched (never stamped with all-zero evicted tag)!
        assert!(!data_dir.join("janet.key").exists());
        let hib_phase: String = db
            .query_row(
                "SELECT phase FROM repl_checkpoints WHERE sid='hib-nokey'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hib_phase, "clean");

        store.shutdown();
    }

    #[test]
    fn session_turns_metrics_round_trip_and_corrupt_json_resilience() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        let valid_metrics = TurnMetrics {
            turn_seq: 1,
            init_ms: Some(80),
            ttft_ms: Some(140),
            first_text_ms: Some(190),
            tool_calls: 2,
            tool_exec_ms: 300,
            turn_total_ms: 750,
        };
        {
            let (store, notice) = StateStore::open(&cfg).expect("open store");
            assert!(notice.is_none());
            store
                .commit(StoreOp::UpsertSession(Box::new(SessionRow {
                    guest_pinned: false,
                    repl_guest: Some(GuestId::Janet.into()),
                    summary: SessionSummary {
                        id: "sess-metrics".into(),
                        channel_id: None,
                        parent_session_id: None,
                        driver: "pi".into(),
                        cwd: "/workspace/demo".into(),
                        model: None,
                        available_models: Vec::new(),
                        handle: None,
                        role: AgentRole::Peer,
                        status: SessionStatus::Idle,
                        last_error: None,
                        resume_mode: None,
                        interrupted_turn_seq: None,
                        last_turn_metrics: None,
                        context_usage: None,
                        active_checkpoint_id: None,
                        auto_rotate_percent: None,
                        last_checkpoint_stats: None,
                        node_id: None,
                        node_name: None,
                    },
                    daemon_epoch_id: None,
                    driver_handle_json: None,
                    in_flight_turn_seq: None,
                    interrupted_turn_seq: None,
                    resume_mode: None,
                    system_prompt: None,
                    next_turn_seq: 0,
                    created_at: 100,
                    updated_at: 100,
                    checkpoint_seed_pending: false,
                })))
                .unwrap();
            for (seq, role, text, metrics) in [
                (1, "user", "prompt 1", None),
                (2, "assistant", "reply 1", Some(valid_metrics.clone())),
                (3, "assistant", "corrupt json", None),
                (4, "assistant", "wrong shape", None),
                (5, "assistant", "blob cell", None),
            ] {
                store
                    .commit(StoreOp::InsertTurn {
                        session_id: "sess-metrics".into(),
                        next_turn_seq: seq,
                        turn: SessionTurn {
                            seq,
                            role: role.into(),
                            text: text.into(),
                            timestamp_ms: 100 + seq,
                            metrics,
                        },
                        audience: TurnAudience::Coordination,
                    })
                    .unwrap();
            }
            store.shutdown();
        }

        // Inject malformed JSON, wrong JSON schema, and a non-text BLOB cell directly into SQLite.
        {
            let db = Connection::open(dir.path().join("cant.db")).unwrap();
            db.execute_batch(
                "UPDATE session_events SET metrics_json = '{not valid json' WHERE session_id = 'sess-metrics' AND event_kind = 'turn' AND turn_seq = 3;
                 UPDATE session_events SET metrics_json = '{\"turnSeq\":\"oops\"}' WHERE session_id = 'sess-metrics' AND event_kind = 'turn' AND turn_seq = 4;
                 UPDATE session_events SET metrics_json = X'deadbeef' WHERE session_id = 'sess-metrics' AND event_kind = 'turn' AND turn_seq = 5;",
            )
            .unwrap();
        }

        let (store, notice) = StateStore::open(&cfg).expect("reopen with corrupt metrics_json");
        assert!(
            notice.is_none(),
            "corrupt metrics_json must never quarantine db"
        );
        let snap = store
            .load_sessions_snapshot()
            .expect("load snapshot must succeed");
        assert_eq!(snap.sessions.len(), 1);
        let turns = &snap.sessions[0].turns;
        assert_eq!(turns.len(), 5);
        assert_eq!(turns[0].metrics, None);
        assert_eq!(turns[1].metrics, Some(valid_metrics));
        assert_eq!(turns[2].text, "corrupt json");
        assert_eq!(turns[2].metrics, None);
        assert_eq!(turns[3].text, "wrong shape");
        assert_eq!(turns[3].metrics, None);
        assert_eq!(turns[4].text, "blob cell");
        assert_eq!(turns[4].metrics, None);
        store.shutdown();
    }
}
