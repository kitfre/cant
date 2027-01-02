//! SQLite schema, pragmas, migrations, and corrupt-DB quarantine for `cantd`.

use rusqlite::{Connection, ErrorCode, OptionalExtension};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const CURRENT_SCHEMA_VERSION: u32 = 33;

pub(crate) const DEFAULT_DB_LOCK_TIMEOUT: Duration = Duration::from_millis(1500);
const DB_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[derive(Debug, thiserror::Error)]
pub enum DbOpenError {
    #[error("state store database is corrupt ({context}): {detail}")]
    Corrupt {
        context: &'static str,
        detail: String,
    },

    #[error("state store lock is held by another cantd instance ({})", path.display())]
    Locked { path: PathBuf },

    #[error("state store database is busy ({context}): {detail}")]
    Busy {
        context: &'static str,
        detail: String,
    },

    #[error("cant.db schema version {found} is newer than supported v{supported}")]
    SchemaTooNew { found: u32, supported: u32 },

    #[error("state store migration failed ({context}): {detail}")]
    Migration {
        context: &'static str,
        detail: String,
    },

    #[error("state store I/O error ({context}): {source}")]
    Io {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },

    #[error("state store sqlite error ({context}): {source}")]
    Sqlite {
        context: &'static str,
        #[source]
        source: rusqlite::Error,
    },

    #[error("unable to resolve cant data directory (HOME/XDG_DATA_HOME/CANT_DATA_DIR unset)")]
    NoDataDir,
}

/// Proof that this process holds an exclusive `flock` on `<data_dir>/cant.db.lock`.
///
/// Required by [`open_or_recover_disk`] so SQLite opening, migrations, and
/// corrupt-DB quarantine can never run without store exclusivity.
pub(crate) struct DbLockGuard {
    _file: File,
}

impl DbLockGuard {
    pub(crate) fn acquire(lock_path: &Path, timeout: Duration) -> Result<Self, DbOpenError> {
        if let Some(parent) = lock_path.parent() {
            fs::create_dir_all(parent).map_err(|source| DbOpenError::Io {
                context: "create data dir",
                source,
            })?;
        }
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)
            .map_err(|source| DbOpenError::Io {
                context: "open cant.db.lock",
                source,
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(lock_path, fs::Permissions::from_mode(0o600));
        }

        let deadline = Instant::now() + timeout;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(Self { _file: file }),
                Err(TryLockError::WouldBlock) => {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(DbOpenError::Locked {
                            path: lock_path.to_path_buf(),
                        });
                    }
                    std::thread::sleep(DB_LOCK_POLL_INTERVAL.min(deadline - now));
                }
                Err(TryLockError::Error(source)) => {
                    return Err(DbOpenError::Io {
                        context: "lock cant.db.lock",
                        source,
                    });
                }
            }
        }
    }
}

fn classify_sqlite_error(context: &'static str, err: rusqlite::Error) -> DbOpenError {
    match err.sqlite_error_code() {
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => DbOpenError::Corrupt {
            context,
            detail: err.to_string(),
        },
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => DbOpenError::Busy {
            context,
            detail: err.to_string(),
        },
        _ => DbOpenError::Sqlite {
            context,
            source: err,
        },
    }
}

fn classify_migration_error(context: &'static str, err: rusqlite::Error) -> DbOpenError {
    match classify_sqlite_error(context, err) {
        DbOpenError::Sqlite { context, source } => DbOpenError::Migration {
            context,
            detail: source.to_string(),
        },
        other => other,
    }
}

const MIGRATION_V1: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS channels (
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

CREATE TABLE IF NOT EXISTS channel_messages (
    channel_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    from_id TEXT NOT NULL,
    from_handle TEXT NOT NULL,
    body TEXT NOT NULL,
    body_blob_hash TEXT,
    body_raw_bytes INTEGER NOT NULL DEFAULT 0,
    timestamp_ms INTEGER NOT NULL,
    PRIMARY KEY (channel_id, seq),
    FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_channel_messages_ts ON channel_messages(channel_id, timestamp_ms);

CREATE TABLE IF NOT EXISTS room_env_bindings (
    channel_id TEXT NOT NULL,
    key TEXT NOT NULL,
    kind_json TEXT NOT NULL,
    value_blob_hash TEXT,
    value_raw_bytes INTEGER NOT NULL DEFAULT 0,
    owner_handle TEXT NOT NULL,
    owner_session_id TEXT NOT NULL,
    doc TEXT,
    shape TEXT NOT NULL,
    rev INTEGER NOT NULL,
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (channel_id, key),
    FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS room_env_changes (
    channel_id TEXT NOT NULL,
    rev INTEGER NOT NULL,
    key TEXT NOT NULL,
    op TEXT NOT NULL,
    by_handle TEXT NOT NULL,
    by_session_id TEXT NOT NULL,
    shape TEXT NOT NULL,
    diff TEXT,
    doc TEXT,
    timestamp_ms INTEGER NOT NULL,
    PRIMARY KEY (channel_id, rev),
    FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS room_env_watches (
    channel_id TEXT NOT NULL,
    watch_id TEXT NOT NULL,
    watcher_session_id TEXT NOT NULL,
    watcher_handle TEXT NOT NULL,
    pattern_json TEXT NOT NULL,
    filter_json TEXT NOT NULL,
    once INTEGER NOT NULL DEFAULT 0,
    note TEXT,
    PRIMARY KEY (channel_id, watch_id),
    FOREIGN KEY (channel_id) REFERENCES channels(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    channel_id TEXT,
    parent_session_id TEXT,
    driver TEXT NOT NULL,
    cwd TEXT NOT NULL,
    model TEXT,
    handle TEXT,
    role TEXT NOT NULL DEFAULT 'peer',
    status TEXT NOT NULL DEFAULT 'idle',
    daemon_epoch_id TEXT,
    driver_handle_json TEXT,
    in_flight_turn_seq INTEGER,
    interrupted_turn_seq INTEGER,
    resume_mode TEXT,
    system_prompt TEXT,
    last_error TEXT,
    next_turn_seq INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_channel ON sessions(channel_id);

CREATE TABLE IF NOT EXISTS session_turns (
    session_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    role TEXT NOT NULL,
    text TEXT NOT NULL,
    text_blob_hash TEXT,
    text_raw_bytes INTEGER NOT NULL DEFAULT 0,
    timestamp_ms INTEGER NOT NULL,
    PRIMARY KEY (session_id, seq),
    FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS session_activities (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    turn_seq INTEGER NOT NULL DEFAULT 0,
    call_id TEXT,
    kind TEXT NOT NULL,
    summary TEXT NOT NULL,
    code_preview TEXT,
    output_preview TEXT,
    output_blob_hash TEXT,
    output_raw_bytes INTEGER NOT NULL DEFAULT 0,
    is_error INTEGER NOT NULL DEFAULT 0,
    timestamp_ms INTEGER NOT NULL,
    FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_session_activities_sess ON session_activities(session_id, id);

CREATE TABLE IF NOT EXISTS blobs (
    hash TEXT PRIMARY KEY,
    raw_bytes INTEGER NOT NULL,
    compressed_bytes INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    last_accessed_at INTEGER NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS search_fts USING fts5(
    from_handle,
    body,
    content='',
    contentless_delete=1
);
"#;

const MIGRATION_V2: &str = r#"
ALTER TABLE channels ADD COLUMN prompts_json TEXT;
"#;

const MIGRATION_V3: &str = r#"
ALTER TABLE sessions ADD COLUMN available_models_json TEXT;
"#;

const MIGRATION_V4: &str = r#"
ALTER TABLE channels ADD COLUMN private INTEGER NOT NULL DEFAULT 0 CHECK(private IN (0, 1));
"#;

const MIGRATION_V5: &str = r#"
ALTER TABLE channel_messages ADD COLUMN history_json TEXT;
CREATE TABLE conversation_imports (
    request_key TEXT PRIMARY KEY,
    intent TEXT NOT NULL,
    source_key TEXT NOT NULL,
    created_room INTEGER NOT NULL,
    import_id TEXT NOT NULL UNIQUE,
    channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    session_id TEXT NOT NULL UNIQUE,
    first_seq INTEGER NOT NULL,
    last_seq INTEGER NOT NULL,
    UNIQUE (source_key, channel_id)
);
CREATE UNIQUE INDEX import_new_room ON conversation_imports(source_key) WHERE created_room;
"#;

const MIGRATION_V6: &str = r#"
ALTER TABLE channel_messages ADD COLUMN reply_position_json TEXT;
"#;

const MIGRATION_V7: &str = r#"
ALTER TABLE channels ADD COLUMN workbench_skills_json TEXT;
"#;

const MIGRATION_V8: &str = r#"
CREATE TABLE scoped_skills (
    channel_id TEXT REFERENCES channels(id) ON DELETE CASCADE,
    workspace TEXT,
    name TEXT NOT NULL,
    markdown TEXT NOT NULL,
    CHECK ((channel_id IS NULL) <> (workspace IS NULL)),
    UNIQUE (channel_id, name),
    UNIQUE (workspace, name)
);
"#;

const MIGRATION_V9: &str = r#"
CREATE TABLE room_documents (
    channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    title TEXT NOT NULL,
    author TEXT,
    restored_from INTEGER,
    value_json TEXT NOT NULL,
    PRIMARY KEY (channel_id, id, revision)
);
"#;

const MIGRATION_V10: &str = r#"
ALTER TABLE session_turns ADD COLUMN room_reply INTEGER NOT NULL DEFAULT 0 CHECK(room_reply IN (0, 1));
"#;

const MIGRATION_V11: &str = r#"
CREATE TABLE pool_slots (
    slot_id TEXT PRIMARY KEY NOT NULL,
    repo_key TEXT NOT NULL,
    slot_no INTEGER NOT NULL CHECK(slot_no > 0),
    version INTEGER NOT NULL CHECK(version > 0),
    record_json TEXT NOT NULL,
    UNIQUE(repo_key, slot_no)
);
-- Provenance outlives the session, including reset, deletion and crash recovery.
CREATE TABLE pool_bindings (
    session_id TEXT PRIMARY KEY NOT NULL,
    slot_id TEXT NOT NULL REFERENCES pool_slots(slot_id),
    generation INTEGER NOT NULL CHECK(generation > 0)
);
"#;

const MIGRATION_V12: &str = r#"
ALTER TABLE sessions ADD COLUMN recovery_attempted_seq INTEGER;
ALTER TABLE room_env_watches ADD COLUMN managed_session_id TEXT REFERENCES sessions(id) ON DELETE CASCADE;
UPDATE room_env_watches SET managed_session_id = watcher_session_id
WHERE watcher_session_id IN (SELECT id FROM sessions);
ALTER TABLE sessions ADD COLUMN left_room INTEGER NOT NULL DEFAULT 0;
CREATE VIEW coordination_owners AS
    SELECT s.id FROM sessions s LEFT JOIN channels c ON c.id=s.channel_id
    WHERE s.status!='stopped' AND (s.channel_id IS NULL OR c.closed=0);
CREATE TABLE coordination (
    channel_id TEXT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    recipient TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    cause TEXT NOT NULL,
    child_id TEXT REFERENCES sessions(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY(channel_id, recipient, cause)
);
-- Distinguish explicit departures from legacy missing public memberships.
CREATE TRIGGER bound_membership AFTER UPDATE OF members_json ON channels
WHEN old.members_json != new.members_json BEGIN
    UPDATE sessions SET left_room = id NOT IN (SELECT value FROM json_each(new.members_json))
    WHERE channel_id = new.id AND (id IN (SELECT value FROM json_each(old.members_json))
        OR id IN (SELECT value FROM json_each(new.members_json)));
END;
CREATE TRIGGER stop_coordination AFTER UPDATE OF status ON sessions WHEN new.status='stopped' BEGIN
    DELETE FROM room_env_watches WHERE managed_session_id = new.id;
    DELETE FROM coordination WHERE recipient = new.id OR child_id = new.id;
END;
"#;

const MIGRATION_V13: &str = r#"
CREATE TABLE mounted_preludes (
    name TEXT PRIMARY KEY,
    language TEXT NOT NULL,
    preview_kinds_json TEXT NOT NULL,
    source TEXT NOT NULL,
    exports_json TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    updated_ms INTEGER NOT NULL
);
"#;

const MIGRATION_V14: &str = r#"
ALTER TABLE channels ADD COLUMN group_name TEXT;
ALTER TABLE channels ADD COLUMN workspaces_rev INTEGER NOT NULL DEFAULT 0;
"#;

const MIGRATION_V15: &str = r#"
ALTER TABLE session_turns ADD COLUMN direct INTEGER NOT NULL DEFAULT 0
    CHECK(direct IN (0, 1) AND (direct=0 OR room_reply=0));
"#;

const MIGRATION_V16: &str = r#"
DROP TRIGGER stop_coordination;
ALTER TABLE coordination RENAME TO coordination_v15;
CREATE TABLE coordination (
    channel_id TEXT REFERENCES channels(id) ON DELETE CASCADE,
    recipient TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    cause TEXT NOT NULL,
    child_id TEXT REFERENCES sessions(id) ON DELETE CASCADE,
    revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    wake_eligible INTEGER NOT NULL DEFAULT 1,
    queue_order INTEGER NOT NULL,
    PRIMARY KEY(channel_id, recipient, cause)
);
CREATE UNIQUE INDEX headless_notice ON coordination(recipient, cause) WHERE channel_id IS NULL;
INSERT INTO coordination(channel_id, recipient, cause, child_id, revision, payload, wake_eligible, queue_order)
    SELECT channel_id, recipient, cause, child_id, revision, payload, cause NOT LIKE 'recovery:%', rowid
    FROM coordination_v15;
DROP TABLE coordination_v15;
CREATE TRIGGER stop_coordination AFTER UPDATE OF status ON sessions WHEN new.status='stopped' BEGIN
    DELETE FROM room_env_watches WHERE managed_session_id = new.id;
    DELETE FROM coordination WHERE recipient = new.id OR child_id = new.id;
END;
"#;

const MIGRATION_V17: &str = r#"
ALTER TABLE channels ADD COLUMN is_hub INTEGER NOT NULL DEFAULT 0 CHECK(is_hub IN (0, 1));
ALTER TABLE channel_messages ADD COLUMN origin_json TEXT;
UPDATE channels SET is_hub = 1 WHERE id IN (
    SELECT id FROM (
        SELECT id, row_number() OVER (PARTITION BY group_name ORDER BY created_at, id) AS position
        FROM channels
        WHERE group_name IS NOT NULL AND kind = 'room' AND closed = 0 AND archived_at IS NULL
    ) WHERE position = 1
);
CREATE UNIQUE INDEX idx_channels_one_active_hub_per_group ON channels(group_name)
    WHERE group_name IS NOT NULL AND is_hub = 1 AND archived_at IS NULL AND closed = 0;
"#;

const MIGRATION_V18: &str = r#"
CREATE TABLE skill_overrides (
    scope_kind TEXT NOT NULL CHECK (scope_kind IN ('room', 'workspace')),
    scope_key TEXT NOT NULL,
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (scope_kind, scope_key, name)
);
CREATE TRIGGER delete_room_skill_overrides AFTER DELETE ON channels BEGIN
    DELETE FROM skill_overrides WHERE scope_kind = 'room' AND scope_key = old.id;
END;
"#;

const MIGRATION_V19: &str = r#"
ALTER TABLE sessions ADD COLUMN context_usage_json TEXT;
CREATE TABLE repl_restarts (
    id INTEGER PRIMARY KEY,
    reason TEXT NOT NULL,
    session_id TEXT NOT NULL,
    cwd TEXT NOT NULL,
    evaluations INTEGER NOT NULL,
    source_bytes INTEGER NOT NULL,
    timestamp_ms INTEGER NOT NULL
);
CREATE INDEX idx_repl_restarts_session ON repl_restarts(session_id, reason);
CREATE TABLE repl_restart_totals (
    reason TEXT PRIMARY KEY,
    count INTEGER NOT NULL,
    last_ms INTEGER NOT NULL
);
"#;

const MIGRATION_V20: &str = r#"
ALTER TABLE sessions ADD COLUMN active_checkpoint_id TEXT;
ALTER TABLE sessions ADD COLUMN checkpoint_seed_pending INTEGER NOT NULL DEFAULT 0 CHECK (checkpoint_seed_pending IN (0, 1));
ALTER TABLE sessions ADD COLUMN pending_rotation_cp_id TEXT;
CREATE TABLE context_frames (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    channel_id TEXT,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('user', 'assistant', 'repl_eval', 'receipt', 'digest', 'fold')),
    summary TEXT NOT NULL,
    body TEXT NOT NULL,
    body_blob_hash TEXT,
    byte_len INTEGER NOT NULL,
    approx_tokens INTEGER NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
    refs_json TEXT,
    created_at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX idx_context_frames_session_seq ON context_frames(session_id, seq);
CREATE INDEX idx_context_frames_session_pinned ON context_frames(session_id, pinned, seq);
CREATE INDEX idx_context_frames_channel ON context_frames(channel_id, created_at_ms);

CREATE TABLE context_checkpoints (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    channel_id TEXT,
    parent_cp_id TEXT,
    brief TEXT NOT NULL,
    projected_seed TEXT NOT NULL,
    frame_refs_json TEXT NOT NULL,
    pins_json TEXT NOT NULL,
    digest_rev INTEGER,
    total_approx_tokens INTEGER NOT NULL,
    trigger TEXT NOT NULL CHECK (trigger IN ('manual', 'auto_threshold', 'repl_recycle')),
    created_at_ms INTEGER NOT NULL
);
CREATE INDEX idx_context_checkpoints_session ON context_checkpoints(session_id, created_at_ms DESC);
CREATE INDEX idx_context_checkpoints_channel ON context_checkpoints(channel_id, created_at_ms DESC);

CREATE TRIGGER delete_session_context AFTER DELETE ON sessions BEGIN
    DELETE FROM context_frames WHERE session_id = old.id;
    DELETE FROM context_checkpoints WHERE session_id = old.id;
END;
"#;

const MIGRATION_V21: &str = r#"
CREATE TABLE IF NOT EXISTS context_compaction_ceilings (
    driver TEXT NOT NULL,
    driver_version TEXT NOT NULL,
    model TEXT NOT NULL,
    context_window INTEGER NOT NULL CHECK (context_window > 0),
    ceiling_tokens INTEGER NOT NULL CHECK (ceiling_tokens > 0 AND ceiling_tokens <= context_window),
    source TEXT NOT NULL CHECK (source IN ('wire', 'config', 'observed')),
    observed_at_ms INTEGER NOT NULL,
    PRIMARY KEY (driver, driver_version, model, context_window)
);
"#;

// Mount names belong to the guest, not the installation. The version gate also
// keeps older hosts (which ignore function provenance) from reopening this DB.
const MIGRATION_V22: &str = r#"
ALTER TABLE mounted_preludes RENAME TO mounted_preludes_v21;
CREATE TABLE mounted_preludes (
    name TEXT NOT NULL,
    language TEXT NOT NULL,
    preview_kinds_json TEXT NOT NULL,
    source TEXT NOT NULL,
    exports_json TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    updated_ms INTEGER NOT NULL,
    PRIMARY KEY (language, name)
);
INSERT INTO mounted_preludes SELECT * FROM mounted_preludes_v21;
DROP TABLE mounted_preludes_v21;

-- The active guest at read time cannot identify the language of past activity.
ALTER TABLE session_activities ADD COLUMN language TEXT;
"#;

// Always installed: a host without image support must still honor revocations.
// The table names the language. NULL is the unbound partition, not a wildcard.
// Check untrusted checkpoint fields in the actor, not via CHECK/NOT NULL:
// quick_check would quarantine the whole store for one unusable image.
const MIGRATION_V23: &str = r#"
CREATE TABLE janet_checkpoints (
    sid TEXT NOT NULL, cwd TEXT NOT NULL,
    owner TEXT REFERENCES sessions(id) ON DELETE CASCADE,
    home TEXT REFERENCES channels(id) ON DELETE CASCADE,
    slot TEXT, lease INTEGER,
    epoch BLOB, revision INTEGER, phase TEXT, attempt INTEGER,
    header BLOB, reservations BLOB, body BLOB, tag BLOB,
    UNIQUE (sid, cwd, home)
);
CREATE UNIQUE INDEX janet_unbound ON janet_checkpoints(sid, cwd) WHERE home IS NULL;
CREATE INDEX janet_owner ON janet_checkpoints(owner);
CREATE INDEX janet_home ON janet_checkpoints(home);
CREATE INDEX janet_slot ON janet_checkpoints(slot);
"#;

const MIGRATION_V24: &str = r#"
ALTER TABLE channels ADD COLUMN ephemeral INTEGER NOT NULL DEFAULT 0 CHECK(ephemeral IN (0, 1));
CREATE INDEX idx_channels_ephemeral_updated ON channels(ephemeral, pinned, updated_at) WHERE ephemeral = 1;
"#;

// Language-agnostic REPL checkpoints with sidecar zstd bodies under `<data_dir>/checkpoints/`.
// Untrusted checkpoint fields remain nullable without CHECK constraints so quick_check
// never quarantines the entire database for one damaged checkpoint row.
const MIGRATION_V25_DDL: &str = r#"
CREATE TABLE repl_checkpoints (
    language TEXT NOT NULL DEFAULT 'janet',
    sid TEXT NOT NULL,
    cwd TEXT NOT NULL,
    owner TEXT REFERENCES sessions(id) ON DELETE CASCADE,
    home TEXT REFERENCES channels(id) ON DELETE CASCADE,
    slot TEXT,
    lease INTEGER,
    epoch BLOB,
    revision INTEGER,
    phase TEXT,
    attempt INTEGER,
    header BLOB,
    reservations BLOB,
    tag BLOB,
    blob_id TEXT,
    raw_bytes INTEGER NOT NULL DEFAULT 0,
    compressed_bytes INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL DEFAULT 0,
    last_used_at_ms INTEGER NOT NULL DEFAULT 0,
    evicted_reason TEXT,
    UNIQUE (language, sid, cwd, home)
);
CREATE UNIQUE INDEX repl_checkpoints_unbound ON repl_checkpoints(language, sid, cwd) WHERE home IS NULL;
CREATE INDEX repl_checkpoints_owner ON repl_checkpoints(owner);
CREATE INDEX repl_checkpoints_home ON repl_checkpoints(home);
CREATE INDEX repl_checkpoints_slot ON repl_checkpoints(slot);
CREATE INDEX repl_checkpoints_blob_id ON repl_checkpoints(blob_id) WHERE blob_id IS NOT NULL;
CREATE INDEX repl_checkpoints_lru ON repl_checkpoints(phase, last_used_at_ms);
"#;

// NULL identifies the mixed-host default; every other row belongs to a room.
// Validate guest names on read, not via CHECK (see v25 quick_check above).
const MIGRATION_V29: &str = r#"
CREATE TABLE IF NOT EXISTS backend_policy (
    channel_id TEXT UNIQUE REFERENCES channels(id) ON DELETE CASCADE,
    guest TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS backend_default ON backend_policy(1) WHERE channel_id IS NULL;
INSERT INTO backend_policy(channel_id, guest)
    SELECT NULL, 'janet' WHERE NOT EXISTS (SELECT 1 FROM backend_policy WHERE channel_id IS NULL);
"#;

const MIGRATION_V33: &str = r#"
CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    ed25519_pk BLOB NOT NULL,
    mldsa65_pk BLOB NOT NULL,
    key_version INTEGER NOT NULL DEFAULT 1,
    allow_private_rooms INTEGER NOT NULL DEFAULT 0,
    allowed_repos_json TEXT NOT NULL DEFAULT '[]',
    labels_json TEXT NOT NULL DEFAULT '[]',
    capabilities_json TEXT NOT NULL DEFAULT '{}',
    created_at_ms INTEGER NOT NULL,
    last_seen_ms INTEGER NOT NULL,
    revoked_at_ms INTEGER
);

CREATE TABLE IF NOT EXISTS node_enrollment_tokens (
    token_hash BLOB PRIMARY KEY,
    name TEXT,
    allowed_repos_json TEXT NOT NULL DEFAULT '[]',
    allow_private_rooms INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    used_at_ms INTEGER,
    used_by_node_id TEXT
);

CREATE TABLE IF NOT EXISTS node_assignments (
    assignment_id TEXT PRIMARY KEY,
    node_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    repo_key TEXT NOT NULL,
    lease_epoch INTEGER NOT NULL,
    base_rev TEXT NOT NULL,
    state TEXT NOT NULL,
    last_event_seq INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS node_assignments_node_state
    ON node_assignments(node_id, state);
CREATE INDEX IF NOT EXISTS node_assignments_session
    ON node_assignments(session_id);
"#;

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn configure_connection(conn: &Connection, on_disk: bool) -> Result<(), DbOpenError> {
    if on_disk {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")
            .map_err(|e| classify_sqlite_error("pragma auto_vacuum", e))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| classify_sqlite_error("pragma journal_mode", e))?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(|e| classify_sqlite_error("pragma synchronous", e))?;
    }
    conn.pragma_update(None, "foreign_keys", "ON")
        .map_err(|e| classify_sqlite_error("pragma foreign_keys", e))?;
    Ok(())
}

fn run_migrations_with_dir(
    conn: &mut Connection,
    version: u32,
    data_dir: Option<&Path>,
) -> Result<(), DbOpenError> {
    if version > CURRENT_SCHEMA_VERSION {
        return Err(DbOpenError::SchemaTooNew {
            found: version,
            supported: CURRENT_SCHEMA_VERSION,
        });
    }
    if version < 1 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v1 migration", e))?;
        tx.execute_batch(MIGRATION_V1)
            .map_err(|e| classify_migration_error("apply v1 migration", e))?;
        tx.pragma_update(None, "user_version", 1u32)
            .map_err(|e| classify_migration_error("set user_version v1", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v1 migration", e))?;
    }
    if version < 2 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v2 migration", e))?;
        tx.execute_batch(MIGRATION_V2)
            .map_err(|e| classify_migration_error("apply v2 migration", e))?;
        tx.pragma_update(None, "user_version", 2u32)
            .map_err(|e| classify_migration_error("set user_version v2", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v2 migration", e))?;
    }
    if version < 3 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v3 migration", e))?;
        tx.execute_batch(MIGRATION_V3)
            .map_err(|e| classify_migration_error("apply v3 migration", e))?;
        tx.pragma_update(None, "user_version", 3u32)
            .map_err(|e| classify_migration_error("set user_version v3", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v3 migration", e))?;
    }
    if version < 4 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v4 migration", e))?;
        tx.execute_batch(MIGRATION_V4)
            .map_err(|e| classify_migration_error("apply v4 migration", e))?;
        tx.pragma_update(None, "user_version", 4u32)
            .map_err(|e| classify_migration_error("set user_version v4", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v4 migration", e))?;
    }
    if version < 5 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v5 migration", e))?;
        tx.execute_batch(MIGRATION_V5)
            .map_err(|e| classify_migration_error("apply v5 migration", e))?;
        tx.pragma_update(None, "user_version", 5u32)
            .map_err(|e| classify_migration_error("set user_version v5", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v5 migration", e))?;
    }
    if version < 6 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v6 migration", e))?;
        tx.execute_batch(MIGRATION_V6)
            .map_err(|e| classify_migration_error("apply v6 migration", e))?;
        tx.pragma_update(None, "user_version", 6u32)
            .map_err(|e| classify_migration_error("set user_version v6", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v6 migration", e))?;
    }
    if version < 7 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v7 migration", e))?;
        tx.execute_batch(MIGRATION_V7)
            .map_err(|e| classify_migration_error("apply v7 migration", e))?;
        tx.pragma_update(None, "user_version", 7u32)
            .map_err(|e| classify_migration_error("set user_version v7", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v7 migration", e))?;
    }
    if version < 8 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v8 migration", e))?;
        tx.execute_batch(MIGRATION_V8)
            .map_err(|e| classify_migration_error("apply v8 migration", e))?;
        tx.pragma_update(None, "user_version", 8u32)
            .map_err(|e| classify_migration_error("set user_version v8", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v8 migration", e))?;
    }
    if version < 9 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v9 migration", e))?;
        tx.execute_batch(MIGRATION_V9)
            .map_err(|e| classify_migration_error("apply v9 migration", e))?;
        tx.pragma_update(None, "user_version", 9u32)
            .map_err(|e| classify_migration_error("set user_version v9", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v9 migration", e))?;
    }
    if version < 10 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v10 migration", e))?;
        tx.execute_batch(MIGRATION_V10)
            .map_err(|e| classify_migration_error("apply v10 migration", e))?;
        tx.pragma_update(None, "user_version", 10u32)
            .map_err(|e| classify_migration_error("set user_version v10", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v10 migration", e))?;
    }
    if version < 11 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v11 migration", e))?;
        tx.execute_batch(MIGRATION_V11)
            .map_err(|e| classify_migration_error("apply v11 migration", e))?;
        tx.pragma_update(None, "user_version", 11u32)
            .map_err(|e| classify_migration_error("set user_version v11", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v11 migration", e))?;
    }
    if version < 12 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v12 migration", e))?;
        tx.execute_batch(MIGRATION_V12)
            .map_err(|e| classify_migration_error("apply v12 migration", e))?;
        tx.pragma_update(None, "user_version", 12u32)
            .map_err(|e| classify_migration_error("set user_version v12", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v12 migration", e))?;
    }
    if version < 13 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v13 migration", e))?;
        tx.execute_batch(MIGRATION_V13)
            .map_err(|e| classify_migration_error("apply v13 migration", e))?;
        tx.pragma_update(None, "user_version", 13u32)
            .map_err(|e| classify_migration_error("set user_version v13", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v13 migration", e))?;
    }
    if version < 14 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v14 migration", e))?;
        tx.execute_batch(MIGRATION_V14)
            .map_err(|e| classify_migration_error("apply v14 migration", e))?;
        tx.pragma_update(None, "user_version", 14u32)
            .map_err(|e| classify_migration_error("set user_version v14", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v14 migration", e))?;
    }
    if version < 15 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v15 migration", e))?;
        tx.execute_batch(MIGRATION_V15)
            .map_err(|e| classify_migration_error("apply v15 migration", e))?;
        tx.pragma_update(None, "user_version", 15u32)
            .map_err(|e| classify_migration_error("set user_version v15", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v15 migration", e))?;
    }
    if version < 16 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v16 migration", e))?;
        tx.execute_batch(MIGRATION_V16)
            .map_err(|e| classify_migration_error("apply v16 migration", e))?;
        tx.pragma_update(None, "user_version", 16u32)
            .map_err(|e| classify_migration_error("set user_version v16", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v16 migration", e))?;
    }
    if version < 17 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v17 migration", e))?;
        tx.execute_batch(MIGRATION_V17)
            .map_err(|e| classify_migration_error("apply v17 migration", e))?;
        tx.pragma_update(None, "user_version", 17u32)
            .map_err(|e| classify_migration_error("set user_version v17", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v17 migration", e))?;
    }
    if version < 18 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v18 migration", e))?;
        tx.execute_batch(MIGRATION_V18)
            .map_err(|e| classify_migration_error("apply v18 migration", e))?;
        tx.pragma_update(None, "user_version", 18u32)
            .map_err(|e| classify_migration_error("set user_version v18", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v18 migration", e))?;
    }
    if version < 19 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v19 migration", e))?;
        tx.execute_batch(MIGRATION_V19)
            .map_err(|e| classify_migration_error("apply v19 migration", e))?;
        tx.pragma_update(None, "user_version", 19u32)
            .map_err(|e| classify_migration_error("set user_version v19", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v19 migration", e))?;
    }
    if version < 20 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v20 migration", e))?;
        tx.execute_batch(MIGRATION_V20)
            .map_err(|e| classify_migration_error("apply v20 migration", e))?;
        tx.pragma_update(None, "user_version", 20u32)
            .map_err(|e| classify_migration_error("set user_version v20", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v20 migration", e))?;
    }
    if version < 21 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v21 migration", e))?;
        tx.execute_batch(MIGRATION_V21)
            .map_err(|e| classify_migration_error("apply v21 migration", e))?;
        tx.pragma_update(None, "user_version", 21u32)
            .map_err(|e| classify_migration_error("set user_version v21", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v21 migration", e))?;
    }
    if version < 22 {
        let tx = conn
            .transaction()
            .map_err(|e| classify_migration_error("begin v22 migration", e))?;
        tx.execute_batch(MIGRATION_V22)
            .map_err(|e| classify_migration_error("apply v22 migration", e))?;
        tx.pragma_update(None, "user_version", 22u32)
            .map_err(|e| classify_migration_error("set user_version v22", e))?;
        tx.commit()
            .map_err(|e| classify_migration_error("commit v22 migration", e))?;
    }
    if version < 23 {
        let migration = |e| classify_migration_error("v23 Janet checkpoints", e);
        let tx = conn.transaction().map_err(migration)?;
        tx.execute_batch(MIGRATION_V23).map_err(migration)?;
        tx.pragma_update(None, "user_version", 23u32)
            .map_err(migration)?;
        tx.commit().map_err(migration)?;
    }
    if version < 24 {
        let migration = |e| classify_migration_error("v24 ephemeral channels", e);
        let tx = conn.transaction().map_err(migration)?;
        tx.execute_batch(MIGRATION_V24).map_err(migration)?;
        tx.pragma_update(None, "user_version", 24u32)
            .map_err(migration)?;
        tx.commit().map_err(migration)?;
    }
    if version < 25 {
        migrate_v25_repl_checkpoints(conn, data_dir)?;
    }
    if version < 26 {
        migrate_v26_turn_metrics(conn)?;
    }
    if version < 27 {
        migrate_v27_checkpoint_telemetry(conn)?;
    }
    if version < 28 {
        migrate_v28_session_guest(conn)?;
    }
    if version < 29 {
        let migration = |e| classify_migration_error("v29 backend policy", e);
        let tx = conn.transaction().map_err(migration)?;
        tx.execute_batch(MIGRATION_V29).map_err(migration)?;
        tx.pragma_update(None, "user_version", 29u32)
            .map_err(migration)?;
        tx.commit().map_err(migration)?;
    }
    attach_and_init_local(conn, data_dir)?;
    if version < 30 {
        migrate_v30_split_local_db(conn)?;
    }
    if version < 31 {
        // Some v22 stores predate the optional display extension on session_activities.
        ensure_activity_display(conn)?;
        migrate_v31_session_events(conn)?;
    }
    if version < 32 {
        let migration = |e| classify_migration_error("v32 explicit guest override", e);
        let tx = conn.transaction().map_err(migration)?;
        let compatible = tx
            .query_row(
                "SELECT type = 'INTEGER' COLLATE NOCASE AND [notnull] = 1 AND dflt_value IS '0'
             FROM pragma_table_info('sessions') WHERE name = 'guest_pinned' COLLATE NOCASE",
                [],
                |r| r.get::<_, bool>(0),
            )
            .optional()
            .map_err(migration)?;
        match compatible {
            None => tx
                .execute_batch(
                    "ALTER TABLE sessions ADD COLUMN guest_pinned INTEGER NOT NULL DEFAULT 0;",
                )
                .map_err(migration)?,
            Some(true) => (),
            Some(false) => {
                return Err(DbOpenError::Migration {
                    context: "v32 explicit guest override",
                    detail: "expected guest_pinned INTEGER NOT NULL DEFAULT 0".into(),
                })
            }
        }
        tx.pragma_update(None, "user_version", 32u32)
            .map_err(migration)?;
        tx.commit().map_err(migration)?;
    }
    if version < 33 {
        let migration = |e| classify_migration_error("v33 distributed nodes", e);
        let tx = conn.transaction().map_err(migration)?;
        tx.execute_batch(MIGRATION_V33).map_err(migration)?;
        tx.pragma_update(None, "user_version", 33u32)
            .map_err(migration)?;
        tx.commit().map_err(migration)?;
    }
    ensure_local_fts_seeded(conn, data_dir)?;
    if data_dir.is_some() && version < CURRENT_SCHEMA_VERSION {
        let _ = conn.execute_batch(
            "PRAGMA main.wal_checkpoint(TRUNCATE);
             PRAGMA local.wal_checkpoint(TRUNCATE);",
        );
    }
    Ok(())
}

const LOCAL_SCHEMA_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS local.local_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS local.pool_slots (
    slot_id TEXT PRIMARY KEY NOT NULL,
    repo_key TEXT NOT NULL,
    slot_no INTEGER NOT NULL CHECK(slot_no > 0),
    version INTEGER NOT NULL CHECK(version > 0),
    record_json TEXT NOT NULL,
    UNIQUE(repo_key, slot_no)
);
CREATE TABLE IF NOT EXISTS local.pool_bindings (
    session_id TEXT PRIMARY KEY NOT NULL,
    slot_id TEXT NOT NULL REFERENCES pool_slots(slot_id),
    generation INTEGER NOT NULL CHECK(generation > 0)
);
CREATE TABLE IF NOT EXISTS local.repl_restarts (
    id INTEGER PRIMARY KEY,
    reason TEXT NOT NULL,
    session_id TEXT NOT NULL,
    cwd TEXT NOT NULL,
    evaluations INTEGER NOT NULL,
    source_bytes INTEGER NOT NULL,
    timestamp_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS local.idx_repl_restarts_session
    ON repl_restarts(session_id, reason);
CREATE TABLE IF NOT EXISTS local.repl_restart_totals (
    reason TEXT PRIMARY KEY,
    count INTEGER NOT NULL,
    last_ms INTEGER NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS local.search_fts USING fts5(
    from_handle,
    body,
    tokenize='unicode61'
);
CREATE TABLE IF NOT EXISTS local.context_compaction_ceilings (
    driver TEXT NOT NULL,
    driver_version TEXT NOT NULL,
    model TEXT NOT NULL,
    context_window INTEGER NOT NULL CHECK (context_window > 0),
    ceiling_tokens INTEGER NOT NULL CHECK (ceiling_tokens > 0 AND ceiling_tokens <= context_window),
    source TEXT NOT NULL CHECK (source IN ('wire', 'config', 'observed')),
    observed_at_ms INTEGER NOT NULL,
    PRIMARY KEY (driver, driver_version, model, context_window)
);
"#;

fn remove_local_db_files(path: &Path) {
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let p = if suffix.is_empty() {
            path.to_path_buf()
        } else {
            path.with_file_name(format!("local.db{suffix}"))
        };
        let _ = fs::remove_file(&p);
    }
}

fn local_is_attached(conn: &Connection) -> bool {
    conn.prepare("PRAGMA database_list")
        .and_then(|mut stmt| {
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let name: String = row.get(1)?;
                if name == "local" {
                    return Ok(true);
                }
            }
            Ok(false)
        })
        .unwrap_or(false)
}

fn is_recoverable_local_corruption(err: &DbOpenError) -> bool {
    match err {
        DbOpenError::Corrupt { .. } => true,
        DbOpenError::Sqlite { source, .. } => {
            let msg = source.to_string();
            msg.contains("fts5") || msg.contains("malformed") || msg.contains("corrupt")
        }
        _ => false,
    }
}

fn attach_and_init_local(
    conn: &mut Connection,
    data_dir: Option<&Path>,
) -> Result<(), DbOpenError> {
    let local_db = "local";
    if local_is_attached(conn) {
        match conn
            .execute_batch(LOCAL_SCHEMA_DDL)
            .map_err(|e| classify_sqlite_error("init local schema", e))
        {
            Ok(()) => return Ok(()),
            Err(ref e) if data_dir.is_some() && is_recoverable_local_corruption(e) => {
                let _ = conn.execute("DETACH DATABASE local", []);
            }
            Err(e) => return Err(e),
        }
    }
    let Some(dir) = data_dir else {
        conn.execute("ATTACH DATABASE ':memory:' AS local", [])
            .map_err(|e| classify_sqlite_error("attach in-memory local.db", e))?;
        conn.execute_batch(LOCAL_SCHEMA_DDL)
            .map_err(|e| classify_sqlite_error("init in-memory local schema", e))?;
        return Ok(());
    };

    let local_path = dir.join("local.db");
    let init_local = |c: &Connection| -> Result<(), DbOpenError> {
        let path_str = local_path.to_str().ok_or_else(|| DbOpenError::Io {
            context: "local.db path must be valid UTF-8",
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "non-UTF-8 local.db path",
            ),
        })?;
        c.execute("ATTACH DATABASE ?1 AS local", [path_str])
            .map_err(|e| classify_sqlite_error("attach local.db", e))?;
        let check: String = c
            .pragma_query_value(Some(local_db), "quick_check", |r| r.get(0))
            .map_err(|e| classify_sqlite_error("pragma local.quick_check", e))?;
        if check != "ok" {
            return Err(DbOpenError::Corrupt {
                context: "pragma local.quick_check",
                detail: check,
            });
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(&local_path, fs::Permissions::from_mode(0o600));
        }
        c.pragma_update(Some(local_db), "auto_vacuum", "INCREMENTAL")
            .map_err(|e| classify_sqlite_error("pragma local.auto_vacuum", e))?;
        c.pragma_update(Some(local_db), "journal_mode", "WAL")
            .map_err(|e| classify_sqlite_error("pragma local.journal_mode", e))?;
        c.pragma_update(Some(local_db), "synchronous", "NORMAL")
            .map_err(|e| classify_sqlite_error("pragma local.synchronous", e))?;
        c.execute_batch(LOCAL_SCHEMA_DDL)
            .map_err(|e| classify_sqlite_error("init local schema", e))?;
        Ok(())
    };

    match init_local(conn) {
        Ok(()) => Ok(()),
        Err(ref e) if is_recoverable_local_corruption(e) => {
            // local.db contains only host-local runtime state and rebuildable caches:
            // discard corrupt local.db files and initialize a clean local database.
            // Never bubble DbOpenError::Corrupt from local.db into cant.db quarantine.
            let _ = conn.execute("DETACH DATABASE local", []);
            remove_local_db_files(&local_path);
            init_local(conn).map_err(|e| match e {
                DbOpenError::Corrupt { context, detail } => {
                    DbOpenError::Migration { context, detail }
                }
                other => other,
            })
        }
        Err(e) => {
            let _ = conn.execute("DETACH DATABASE local", []);
            Err(e)
        }
    }
}

fn main_table_exists(tx: &rusqlite::Transaction<'_>, name: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM main.sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |r| r.get(0),
    )
}

fn migrate_v30_split_local_db(conn: &mut Connection) -> Result<(), DbOpenError> {
    let migration = |e| classify_migration_error("v30 split local.db", e);
    let tx = conn.transaction().map_err(migration)?;

    if main_table_exists(&tx, "pool_slots").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO local.pool_slots(slot_id, repo_key, slot_no, version, record_json)
             SELECT slot_id, repo_key, slot_no, version, record_json FROM main.pool_slots",
            [],
        )
        .map_err(migration)?;
    }
    if main_table_exists(&tx, "pool_bindings").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO local.pool_bindings(session_id, slot_id, generation)
             SELECT session_id, slot_id, generation FROM main.pool_bindings",
            [],
        )
        .map_err(migration)?;
    }
    if main_table_exists(&tx, "repl_restarts").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO local.repl_restarts(id, reason, session_id, cwd, evaluations, source_bytes, timestamp_ms)
             SELECT id, reason, session_id, cwd, evaluations, source_bytes, timestamp_ms FROM main.repl_restarts",
            [],
        )
        .map_err(migration)?;
    }
    if main_table_exists(&tx, "repl_restart_totals").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO local.repl_restart_totals(reason, count, last_ms)
             SELECT reason, count, last_ms FROM main.repl_restart_totals",
            [],
        )
        .map_err(migration)?;
    }
    if main_table_exists(&tx, "context_compaction_ceilings").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO local.context_compaction_ceilings(
                driver, driver_version, model, context_window, ceiling_tokens, source, observed_at_ms
             )
             SELECT driver, driver_version, model, context_window, ceiling_tokens, source, observed_at_ms
             FROM main.context_compaction_ceilings",
            [],
        )
        .map_err(migration)?;
    }

    tx.execute_batch(
        "DROP TABLE IF EXISTS main.pool_bindings;
         DROP TABLE IF EXISTS main.pool_slots;
         DROP INDEX IF EXISTS main.idx_repl_restarts_session;
         DROP TABLE IF EXISTS main.repl_restarts;
         DROP TABLE IF EXISTS main.repl_restart_totals;
         DROP TABLE IF EXISTS main.search_fts;
         DROP TABLE IF EXISTS main.context_compaction_ceilings;",
    )
    .map_err(migration)?;

    tx.pragma_update(Some("main"), "user_version", 30u32)
        .map_err(migration)?;
    tx.commit().map_err(migration)
}

const MIGRATION_V31_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS session_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    channel_id TEXT,
    event_kind TEXT NOT NULL CHECK (event_kind IN ('turn', 'activity', 'context_frame')),
    in_context INTEGER NOT NULL DEFAULT 0 CHECK (in_context IN (0, 1)),
    frame_id TEXT UNIQUE,
    frame_seq INTEGER,
    frame_kind TEXT CHECK (frame_kind IS NULL OR frame_kind IN ('user', 'assistant', 'repl_eval', 'receipt', 'digest', 'fold')),
    turn_seq INTEGER,
    role TEXT,
    room_reply INTEGER NOT NULL DEFAULT 0 CHECK (room_reply IN (0, 1)),
    direct INTEGER NOT NULL DEFAULT 0 CHECK (direct IN (0, 1)),
    metrics_json TEXT,
    call_id TEXT,
    activity_kind TEXT,
    summary TEXT NOT NULL DEFAULT '',
    code_preview TEXT,
    body TEXT,
    body_blob_hash TEXT,
    byte_len INTEGER NOT NULL DEFAULT 0,
    approx_tokens INTEGER NOT NULL DEFAULT 0,
    pinned INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
    refs_json TEXT,
    display_json TEXT,
    is_error INTEGER NOT NULL DEFAULT 0 CHECK (is_error IN (0, 1)),
    language TEXT,
    created_at_ms INTEGER NOT NULL,
    CHECK (
        (in_context = 0 AND frame_id IS NULL AND frame_seq IS NULL)
        OR (in_context = 1 AND frame_id IS NOT NULL AND frame_seq IS NOT NULL AND frame_kind IS NOT NULL)
    )
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_session_events_turn
    ON session_events(session_id, turn_seq) WHERE event_kind = 'turn';
CREATE UNIQUE INDEX IF NOT EXISTS idx_session_events_frame_seq
    ON session_events(session_id, frame_seq) WHERE frame_seq IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_session_events_context_pinned
    ON session_events(session_id, pinned, frame_seq) WHERE in_context = 1;
CREATE INDEX IF NOT EXISTS idx_session_events_context_channel
    ON session_events(channel_id, created_at_ms) WHERE in_context = 1;
CREATE INDEX IF NOT EXISTS idx_session_events_activities
    ON session_events(session_id, id DESC) WHERE event_kind = 'activity';
CREATE INDEX IF NOT EXISTS idx_session_events_blob
    ON session_events(body_blob_hash) WHERE body_blob_hash IS NOT NULL;
DROP TRIGGER IF EXISTS delete_session_context;
CREATE TRIGGER delete_session_context AFTER DELETE ON sessions BEGIN
    DELETE FROM session_events WHERE session_id = old.id;
    DELETE FROM context_checkpoints WHERE session_id = old.id;
END;
"#;

fn migrate_v31_session_events(conn: &mut Connection) -> Result<(), DbOpenError> {
    let migration = |e| classify_migration_error("v31 session_events", e);
    let tx = conn.transaction().map_err(migration)?;
    tx.execute_batch(MIGRATION_V31_DDL).map_err(migration)?;

    if main_table_exists(&tx, "context_frames").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO session_events (
                session_id, channel_id, event_kind, in_context,
                frame_id, frame_seq, frame_kind,
                summary, body, body_blob_hash, byte_len, approx_tokens,
                pinned, refs_json, created_at_ms
             )
             SELECT session_id, channel_id, 'context_frame', 1,
                    id, seq, kind,
                    summary, body, body_blob_hash, byte_len, approx_tokens,
                    pinned, refs_json, created_at_ms
             FROM main.context_frames
             ORDER BY created_at_ms ASC, session_id ASC, seq ASC",
            [],
        )
        .map_err(migration)?;
    }

    if main_table_exists(&tx, "session_turns").map_err(migration)? {
        tx.execute(
            "INSERT OR IGNORE INTO session_events (
                session_id, channel_id, event_kind, in_context,
                turn_seq, role, room_reply, direct, metrics_json,
                body, body_blob_hash, byte_len, created_at_ms
             )
             SELECT t.session_id, s.channel_id, 'turn', 0,
                    t.seq, t.role, t.room_reply, t.direct, t.metrics_json,
                    t.text, t.text_blob_hash, t.text_raw_bytes, t.timestamp_ms
             FROM main.session_turns t
             LEFT JOIN main.sessions s ON s.id = t.session_id
             ORDER BY t.timestamp_ms ASC, t.session_id ASC, t.seq ASC",
            [],
        )
        .map_err(migration)?;
    }

    if main_table_exists(&tx, "session_activities").map_err(migration)? {
        tx.execute(
            "INSERT INTO session_events (
                session_id, channel_id, event_kind, in_context,
                turn_seq, call_id, activity_kind, summary, code_preview,
                body, body_blob_hash, byte_len, display_json, is_error, language, created_at_ms
             )
             SELECT a.session_id, s.channel_id, 'activity', 0,
                    a.turn_seq, a.call_id, a.kind, a.summary, a.code_preview,
                    a.output_preview, a.output_blob_hash, a.output_raw_bytes,
                    a.display_json, a.is_error, a.language, a.timestamp_ms
             FROM main.session_activities a
             LEFT JOIN main.sessions s ON s.id = a.session_id
             ORDER BY a.id ASC",
            [],
        )
        .map_err(migration)?;
    }

    tx.execute_batch(
        "DROP TABLE IF EXISTS main.context_frames;
         DROP TABLE IF EXISTS main.session_turns;
         DROP TABLE IF EXISTS main.session_activities;",
    )
    .map_err(migration)?;

    tx.pragma_update(Some("main"), "user_version", 31u32)
        .map_err(migration)?;
    tx.commit().map_err(migration)
}

fn seed_local_fts(conn: &mut Connection) -> Result<(), DbOpenError> {
    let err = |e| classify_sqlite_error("seed local.search_fts", e);
    let seeded: Option<String> = conn
        .query_row(
            "SELECT value FROM local.local_meta WHERE key = 'fts_seeded'",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(err)?;
    if seeded.as_deref() == Some("1") {
        return Ok(());
    }
    let tx = conn.transaction().map_err(err)?;
    tx.execute("DELETE FROM local.search_fts", [])
        .map_err(err)?;
    tx.execute(
        "INSERT INTO local.search_fts(rowid, from_handle, body)
         SELECT rowid, from_handle, body FROM main.channel_messages",
        [],
    )
    .map_err(err)?;
    tx.execute(
        "INSERT OR REPLACE INTO local.local_meta(key, value) VALUES ('fts_seeded', '1')",
        [],
    )
    .map_err(err)?;
    tx.commit().map_err(err)
}

fn ensure_local_fts_seeded(
    conn: &mut Connection,
    data_dir: Option<&Path>,
) -> Result<(), DbOpenError> {
    match seed_local_fts(conn) {
        Ok(()) => Ok(()),
        Err(ref e) if data_dir.is_some() && is_recoverable_local_corruption(e) => {
            // SQLite PRAGMA quick_check does not validate FTS5 shadow tables.
            // Reset local.db once and retry before treating the error as cant.db corruption.
            let dir = data_dir.expect("checked is_some");
            let _ = conn.execute("DETACH DATABASE local", []);
            remove_local_db_files(&dir.join("local.db"));
            attach_and_init_local(conn, data_dir)?;
            seed_local_fts(conn)
        }
        Err(e) => Err(e),
    }
}

fn run_migrations(conn: &mut Connection, version: u32) -> Result<(), DbOpenError> {
    run_migrations_with_dir(conn, version, None)
}

fn migrate_v25_repl_checkpoints(
    conn: &mut Connection,
    data_dir: Option<&Path>,
) -> Result<(), DbOpenError> {
    use cant_protocol::runner::checkpoint::MAX_BODY;
    use rusqlite::types::Value;

    let migration = |e| classify_migration_error("v25 repl_checkpoints", e);
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let checkpoints_dir = data_dir.map(|d| d.join("checkpoints"));
    let mut created_blobs: Vec<String> = Vec::new();

    let result: Result<(), DbOpenError> = (|| {
        let tx = conn.transaction().map_err(migration)?;
        tx.execute_batch(MIGRATION_V25_DDL).map_err(migration)?;

        // Copy existing rows from janet_checkpoints without reading oversized/corrupt blobs into RAM.
        let mut rows_meta: Vec<(i64, [Value; 13], String, i64)> = Vec::new();
        {
            let mut stmt = tx
                .prepare(
                    "SELECT rowid, sid, cwd, owner, home, slot, lease, epoch, revision,
                            phase, attempt, header, reservations, tag,
                            typeof(body),
                            CASE WHEN typeof(body) = 'blob' THEN octet_length(body) ELSE 0 END
                     FROM janet_checkpoints",
                )
                .map_err(migration)?;
            let mapped = stmt
                .query_map([], |r| {
                    let rowid: i64 = r.get(0)?;
                    let vals = [
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                        r.get(10)?,
                        r.get(11)?,
                        r.get(12)?,
                        r.get(13)?,
                    ];
                    let body_type: String = r.get(14)?;
                    let body_len: i64 = r.get(15)?;
                    Ok((rowid, vals, body_type, body_len))
                })
                .map_err(migration)?;
            for item in mapped {
                rows_meta.push(item.map_err(migration)?);
            }
        }

        for (rowid, vals, body_type, body_len) in rows_meta {
            let is_clean = matches!(&vals[8], Value::Text(s) if s == "clean");
            let mut blob_id: Option<String> = None;
            let mut raw_bytes: i64 = body_len.max(0);
            let mut compressed_bytes: i64 = 0;

            if is_clean && body_type == "blob" && body_len > 0 && (body_len as usize) <= MAX_BODY {
                if let Some(dir) = checkpoints_dir.as_deref() {
                    let body: Vec<u8> = tx
                        .query_row(
                            "SELECT body FROM janet_checkpoints WHERE rowid = ?1",
                            [rowid],
                            |r| r.get(0),
                        )
                        .map_err(migration)?;
                    let id = format!("v2-{}", uuid::Uuid::new_v4().simple());
                    let comp = super::checkpoints::sidecar::write_sidecar(dir, &id, &body)
                        .map_err(|source| DbOpenError::Io {
                            context: "migrate v24 checkpoint body to sidecar",
                            source,
                        })?;
                    created_blobs.push(id.clone());
                    blob_id = Some(id);
                    raw_bytes = body.len() as i64;
                    compressed_bytes = comp as i64;
                }
            }

            tx.execute(
                "INSERT INTO repl_checkpoints (
                    language, sid, cwd, owner, home, slot, lease, epoch, revision,
                    phase, attempt, header, reservations, tag,
                    blob_id, raw_bytes, compressed_bytes, created_at_ms, last_used_at_ms, evicted_reason
                ) VALUES (
                    'janet', ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                    ?9, ?10, ?11, ?12, ?13,
                    ?14, ?15, ?16, ?17, ?17, NULL
                )",
                rusqlite::params![
                    vals[0],
                    vals[1],
                    vals[2],
                    vals[3],
                    vals[4],
                    vals[5],
                    vals[6],
                    vals[7],
                    vals[8],
                    vals[9],
                    vals[10],
                    vals[11],
                    vals[12],
                    blob_id,
                    raw_bytes,
                    compressed_bytes,
                    now_ms,
                ],
            )
            .map_err(migration)?;
        }

        tx.execute_batch("DROP TABLE janet_checkpoints;")
            .map_err(migration)?;
        tx.pragma_update(None, "user_version", 25u32)
            .map_err(migration)?;
        tx.commit().map_err(migration)?;
        Ok(())
    })();

    if result.is_err() {
        super::checkpoints::sidecar::delete_sidecars(checkpoints_dir.as_deref(), &created_blobs);
    }
    result
}

fn migrate_v26_turn_metrics(conn: &mut Connection) -> Result<(), DbOpenError> {
    let migration = |e| classify_migration_error("v26 turn_metrics", e);
    let tx = conn.transaction().map_err(migration)?;
    if !main_table_exists(&tx, "session_turns").map_err(migration)? {
        tx.pragma_update(None, "user_version", 26u32)
            .map_err(migration)?;
        return tx.commit().map_err(migration);
    }
    let compatible = tx
        .query_row(
            "SELECT type = 'TEXT' COLLATE NOCASE AND [notnull] = 0 AND dflt_value IS NULL
             FROM pragma_table_info('session_turns') WHERE name = 'metrics_json' COLLATE NOCASE",
            [],
            |r| r.get::<_, bool>(0),
        )
        .optional()
        .map_err(migration)?;
    match compatible {
        None => tx
            .execute_batch("ALTER TABLE session_turns ADD COLUMN metrics_json TEXT;")
            .map_err(migration)?,
        Some(true) => (),
        Some(false) => {
            return Err(DbOpenError::Migration {
                context: "v26 turn_metrics",
                detail: "expected nullable metrics_json TEXT without a default".into(),
            })
        }
    }
    tx.pragma_update(None, "user_version", 26u32)
        .map_err(migration)?;
    tx.commit().map_err(migration)
}

fn migrate_v27_checkpoint_telemetry(conn: &mut Connection) -> Result<(), DbOpenError> {
    let migration = |e| classify_migration_error("v27 checkpoint_telemetry", e);
    let tx = conn.transaction().map_err(migration)?;
    let compatible = tx
        .query_row(
            "SELECT type = 'TEXT' COLLATE NOCASE AND [notnull] = 0 AND dflt_value IS NULL
             FROM pragma_table_info('context_checkpoints') WHERE name = 'telemetry_json' COLLATE NOCASE",
            [],
            |r| r.get::<_, bool>(0),
        )
        .optional()
        .map_err(migration)?;
    match compatible {
        None => tx
            .execute_batch("ALTER TABLE context_checkpoints ADD COLUMN telemetry_json TEXT;")
            .map_err(migration)?,
        Some(true) => (),
        Some(false) => {
            return Err(DbOpenError::Migration {
                context: "v27 checkpoint_telemetry",
                detail: "expected nullable telemetry_json TEXT without a default".into(),
            })
        }
    }
    tx.pragma_update(None, "user_version", 27u32)
        .map_err(migration)?;
    tx.commit().map_err(migration)
}

// Older sessions never recorded a guest. Leave them unpinned until explicit
// adoption; neither the current configuration nor a checkpoint proves origin.
fn migrate_v28_session_guest(conn: &mut Connection) -> Result<(), DbOpenError> {
    let migration = |e| classify_migration_error("v28 session guest", e);
    let tx = conn.transaction().map_err(migration)?;
    let compatible = tx
        .query_row(
            "SELECT type = 'TEXT' COLLATE NOCASE AND [notnull] = 0 AND dflt_value IS NULL
             FROM pragma_table_info('sessions') WHERE name = 'repl_guest' COLLATE NOCASE",
            [],
            |r| r.get::<_, bool>(0),
        )
        .optional()
        .map_err(migration)?;
    match compatible {
        None => tx
            .execute_batch("ALTER TABLE sessions ADD COLUMN repl_guest TEXT;")
            .map_err(migration)?,
        Some(true) => (),
        Some(false) => {
            return Err(DbOpenError::Migration {
                context: "v28 session guest",
                detail: "expected nullable repl_guest TEXT without a default".into(),
            })
        }
    }
    tx.pragma_update(None, "user_version", 28u32)
        .map_err(migration)?;
    tx.commit().map_err(migration)
}

fn ensure_activity_display(conn: &mut Connection) -> Result<(), DbOpenError> {
    let migration = |e| classify_migration_error("ensure activity display", e);
    let tx = conn.transaction().map_err(migration)?;
    if !main_table_exists(&tx, "session_activities").map_err(migration)? {
        return Ok(());
    }
    let compatible = tx
        .query_row(
            "SELECT type = 'TEXT' COLLATE NOCASE AND [notnull] = 0 AND dflt_value IS NULL
             FROM pragma_table_info('session_activities') WHERE name = 'display_json' COLLATE NOCASE",
            [],
            |r| r.get::<_, bool>(0),
        )
        .optional()
        .map_err(migration)?;
    match compatible {
        None => tx
            .execute_batch("ALTER TABLE session_activities ADD COLUMN display_json TEXT;")
            .map_err(migration)?,
        Some(true) => (),
        Some(false) => {
            return Err(DbOpenError::Migration {
                context: "ensure activity display",
                detail: "expected nullable display_json TEXT without a default".into(),
            })
        }
    }
    tx.commit().map_err(migration)
}

fn quarantine_corrupt_db(path: &Path) {
    let ts = now_secs();
    let base_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("cant.db");
    for suffix in ["", "-wal", "-shm"] {
        let src = if suffix.is_empty() {
            path.to_path_buf()
        } else {
            path.with_file_name(format!("{base_name}{suffix}"))
        };
        if src.exists() {
            let dst = path.with_file_name(format!("{base_name}.corrupt.{ts}{suffix}"));
            let _ = fs::rename(&src, &dst);
        }
    }
    if let Some(parent) = path.parent() {
        remove_local_db_files(&parent.join("local.db"));
    }
}

pub fn open_in_memory() -> Result<Connection, DbOpenError> {
    let mut conn =
        Connection::open_in_memory().map_err(|e| classify_sqlite_error("open in-memory db", e))?;
    conn.pragma_update(None, "busy_timeout", 5000i64)
        .map_err(|e| classify_sqlite_error("pragma busy_timeout", e))?;
    configure_connection(&conn, false)?;
    run_migrations(&mut conn, 0)?;
    Ok(conn)
}

pub(crate) fn open_or_recover_disk(
    path: &Path,
    _lock: &DbLockGuard,
) -> Result<(Connection, Option<String>), DbOpenError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|source| DbOpenError::Io {
            context: "create data dir",
            source,
        })?;
    }
    let try_open = || -> Result<Connection, DbOpenError> {
        let mut conn =
            Connection::open(path).map_err(|e| classify_sqlite_error("open cant.db", e))?;
        conn.pragma_update(None, "busy_timeout", 5000i64)
            .map_err(|e| classify_sqlite_error("pragma busy_timeout", e))?;
        // Read-only integrity and version checks run BEFORE write pragmas so a
        // newer schema version is rejected without modifying cant.db on disk.
        let check: String = conn
            .pragma_query_value(None, "quick_check", |r| r.get(0))
            .map_err(|e| classify_sqlite_error("pragma quick_check", e))?;
        if check != "ok" {
            return Err(DbOpenError::Corrupt {
                context: "pragma quick_check",
                detail: check,
            });
        }
        let version: u32 = conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| classify_sqlite_error("read user_version", e))?;
        if version > CURRENT_SCHEMA_VERSION {
            return Err(DbOpenError::SchemaTooNew {
                found: version,
                supported: CURRENT_SCHEMA_VERSION,
            });
        }
        configure_connection(&conn, true)?;
        run_migrations_with_dir(&mut conn, version, path.parent())?;
        Ok(conn)
    };

    match try_open() {
        Ok(conn) => Ok((conn, None)),
        // Only genuine SQLite corruption may quarantine cant.db; never Locked,
        // Busy, SchemaTooNew, Migration, or I/O errors.
        Err(first_err @ DbOpenError::Corrupt { .. }) if path.exists() => {
            quarantine_corrupt_db(path);
            let conn = try_open()?;
            Ok((
                conn,
                Some(format!(
                    "Quarantined corrupt {} ({first_err}) and initialized fresh state store.",
                    path.display()
                )),
            ))
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PersistenceConfig;
    use crate::store::{StateStore, StoreOp};
    use cant_protocol::daemon::{ChannelMessage, ReplyPosition};

    #[test]
    fn janet_logical_damage_never_quarantines_other_state_without_opt_in() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        StateStore::open(&cfg).unwrap().0.shutdown();
        let path = dir.path().join("cant.db");
        Connection::open(&path).unwrap().execute_batch(
            "INSERT INTO meta VALUES ('marker','retained');
             INSERT INTO repl_checkpoints
                 (language,sid,cwd,epoch,revision,phase,attempt,header,reservations,tag,blob_id,raw_bytes,compressed_bytes,created_at_ms,last_used_at_ms)
             VALUES ('janet','demo','/workspace/demo',zeroblob(16),1,'clean',1,x'01',x'',zeroblob(32),'bad-blob-id',1048577,0,1,1);"
        ).unwrap();
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(notice.is_none());
        assert!(!dir.path().join("janet.key").exists());
        let db = Connection::open(path).unwrap();
        assert_eq!(
            db.query_row("SELECT value FROM meta WHERE key='marker'", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "retained"
        );
        assert_eq!(
            db.query_row("SELECT raw_bytes FROM repl_checkpoints", [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            1048577
        );
        store.shutdown();
    }

    #[test]
    fn janet_v23_upgrades_v22_even_without_image_support() {
        let mut db = open_in_memory().unwrap();
        db.execute_batch(
            "DROP INDEX idx_channels_ephemeral_updated;
            ALTER TABLE channels DROP COLUMN ephemeral;
            DROP TABLE repl_checkpoints;
            INSERT INTO meta VALUES ('demo', 'kept'); PRAGMA user_version=22;",
        )
        .unwrap();
        run_migrations(&mut db, 22).unwrap();
        // A feature-off host must still clear a cold alias on managed reset.
        let tx = db.transaction().unwrap();
        tx.execute_batch(
            "INSERT INTO sessions(id,driver,cwd,created_at,updated_at)
             VALUES ('demo','demo','/workspace/demo',1,1);
             INSERT INTO repl_checkpoints
                (language,sid,cwd,owner,epoch,revision,phase,attempt,header,reservations,tag,created_at_ms,last_used_at_ms)
             VALUES ('janet','codex-demo','/workspace/demo','demo',zeroblob(16),1,'flight',1,x'',x'',zeroblob(32),1,1);",
        ).unwrap();
        crate::store::gc::reset_session_tx(&tx, "demo", "stopped", 2).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            db.query_row("SELECT value FROM meta WHERE key='demo'", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "kept"
        );
        assert_eq!(
            db.query_row("SELECT count(*) FROM repl_checkpoints", [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
    }

    #[test]
    fn migrates_v24_janet_checkpoints_losslessly_to_v25_sidecar() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        let conn = Connection::open(&path).unwrap();
        configure_connection(&conn, true).unwrap();
        for (ver, sql) in [
            (1u32, MIGRATION_V1),
            (2, MIGRATION_V2),
            (3, MIGRATION_V3),
            (4, MIGRATION_V4),
            (5, MIGRATION_V5),
            (6, MIGRATION_V6),
            (7, MIGRATION_V7),
            (8, MIGRATION_V8),
            (9, MIGRATION_V9),
            (10, MIGRATION_V10),
            (11, MIGRATION_V11),
            (12, MIGRATION_V12),
            (13, MIGRATION_V13),
            (14, MIGRATION_V14),
            (15, MIGRATION_V15),
            (16, MIGRATION_V16),
            (17, MIGRATION_V17),
            (18, MIGRATION_V18),
            (19, MIGRATION_V19),
            (20, MIGRATION_V20),
            (21, MIGRATION_V21),
            (22, MIGRATION_V22),
            (23, MIGRATION_V23),
            (24, MIGRATION_V24),
        ] {
            conn.execute_batch(sql).unwrap();
            conn.pragma_update(None, "user_version", ver).unwrap();
        }
        let body = vec![0x5au8; 4096];
        conn.execute(
            "INSERT INTO janet_checkpoints
                (sid,cwd,epoch,revision,phase,attempt,header,reservations,body,tag)
             VALUES ('clean-ws','/workspace/demo',zeroblob(16),2,'clean',1,x'7b7d',x'',?1,zeroblob(32))",
            rusqlite::params![body],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO janet_checkpoints
                (sid,cwd,epoch,revision,phase,attempt,header,reservations,body,tag)
             VALUES ('flight-ws','/workspace/demo',zeroblob(16),1,'flight',1,x'',x'',x'',zeroblob(32))",
            [],
        )
        .unwrap();
        drop(conn);

        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(notice.is_none(), "unexpected notice: {notice:?}");
        store.shutdown();

        let db = Connection::open(&path).unwrap();
        assert_eq!(
            db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
        let old_exists: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='janet_checkpoints')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!old_exists);

        let (lang, phase, blob_id, raw_bytes, comp_bytes): (
            String,
            String,
            Option<String>,
            u64,
            u64,
        ) = db
            .query_row(
                "SELECT language, phase, blob_id, raw_bytes, compressed_bytes
                 FROM repl_checkpoints WHERE sid='clean-ws'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(lang, "janet");
        assert_eq!(phase, "clean");
        let blob_id = blob_id.expect("clean row migrated to sidecar");
        assert!(blob_id.starts_with("v2-"));
        assert_eq!(raw_bytes, 4096);
        assert!(comp_bytes > 0 && comp_bytes < raw_bytes);
        let ckpt_dir = dir.path().join("checkpoints");
        let restored = crate::store::checkpoints::sidecar::read_sidecar_bounded(
            &ckpt_dir,
            &blob_id,
            raw_bytes,
            None,
            64 << 20,
        )
        .unwrap();
        assert_eq!(restored, vec![0x5au8; 4096]);

        let (f_phase, f_blob): (String, Option<String>) = db
            .query_row(
                "SELECT phase, blob_id FROM repl_checkpoints WHERE sid='flight-ws'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(f_phase, "flight");
        assert!(f_blob.is_none());
    }

    #[test]
    fn migrates_v10_to_pool_schema_without_replacing_existing_data() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open(dir.path().join("cant.db")).unwrap();
        for migration in [
            MIGRATION_V1,
            MIGRATION_V2,
            MIGRATION_V3,
            MIGRATION_V4,
            MIGRATION_V5,
            MIGRATION_V6,
            MIGRATION_V7,
            MIGRATION_V8,
            MIGRATION_V9,
            MIGRATION_V10,
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO meta(key,value) VALUES ('demo','retained'); PRAGMA user_version=10;",
        )
        .unwrap();
        run_migrations(&mut conn, 10).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
        assert_eq!(
            conn.query_row("SELECT value FROM meta WHERE key='demo'", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "retained"
        );
        conn.execute_batch("INSERT INTO pool_slots VALUES ('slot-a','repo',1,1,'{}'); INSERT INTO pool_bindings VALUES ('demo','slot-a',1);").unwrap();
        assert!(conn
            .execute_batch("INSERT INTO pool_slots VALUES ('slot-b','repo',1,1,'{}');")
            .is_err());
    }

    #[test]
    fn migrates_v13_rooms_and_preludes_and_reopens_topic_edits() {
        use crate::comms::{ChannelUpdate, CommsHub};
        use cant_protocol::daemon::ChannelWorkspaceInput;
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        let conn = Connection::open(&path).unwrap();
        for sql in [
            MIGRATION_V1,
            MIGRATION_V2,
            MIGRATION_V3,
            MIGRATION_V4,
            MIGRATION_V5,
            MIGRATION_V6,
            MIGRATION_V7,
            MIGRATION_V8,
            MIGRATION_V9,
            MIGRATION_V10,
            MIGRATION_V11,
            MIGRATION_V12,
            MIGRATION_V13,
        ] {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO channels(id,kind,name,topic,created_at,updated_at)
            VALUES ('ch-1','room','garden','Herbs',1,1);
            INSERT INTO mounted_preludes VALUES ('demo','steel','[]','(define a 1)','[]','abc',1);
            PRAGMA user_version=13;",
        )
        .unwrap();
        let source = dir.path().canonicalize().unwrap().join("repo");
        let alias = dir.path().join("alias");
        fs::create_dir(&source).unwrap();
        std::os::unix::fs::symlink(&source, &alias).unwrap();
        let legacy = serde_json::json!([{"path":alias,"addedBy":"guide"}]);
        conn.execute(
            "UPDATE channels SET workspaces_json=?1 WHERE id='ch-1'",
            [legacy.to_string()],
        )
        .unwrap();
        drop(conn);
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let hub = CommsHub::with_store(store.clone());
        let room = hub.channel_summary(None, "ch-1").unwrap();
        assert_eq!(room.topic.as_deref(), Some("Herbs"));
        assert_eq!((room.group, room.workspaces_rev), (None, 0));
        let update: ChannelUpdate =
            serde_json::from_str(r#"{"channel":"ch-1","group":"  Home  "}"#).unwrap();
        hub.update_channel(None, None, update, |_| 0).unwrap();
        hub.join_channel("guest", dir.path(), "ch-1").unwrap();
        let mount = ChannelWorkspaceInput {
            path: source.display().to_string(),
            label: Some("Demo".into()),
        };
        hub.set_workspaces(Some("guest"), "ch-1", vec![mount], Some(0))
            .unwrap();
        store.shutdown();
        drop(hub);
        drop(store);
        let store = Arc::new(StateStore::open(&cfg).unwrap().0);
        let room = CommsHub::with_store(store.clone())
            .channel_summary(None, "ch-1")
            .unwrap();
        assert_eq!(room.group.as_deref(), Some("Home"));
        assert_eq!(room.workspaces_rev, 1);
        assert_eq!(room.workspaces.len(), 1);
        assert_eq!(room.workspaces[0].path, source.to_str().unwrap());
        assert_eq!(room.workspaces[0].added_by.as_deref(), Some("guide"));
        assert_eq!(room.workspaces[0].label.as_deref(), Some("Demo"));
        let conn = Connection::open(&path).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
        assert_eq!(
            conn.query_row(
                "SELECT source FROM mounted_preludes WHERE name='demo'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "(define a 1)"
        );
        store.shutdown();
    }

    #[test]
    fn migrates_v12_preserving_existing_rows() {
        let mut conn = Connection::open_in_memory().unwrap();
        for migration in [
            MIGRATION_V1,
            MIGRATION_V2,
            MIGRATION_V3,
            MIGRATION_V4,
            MIGRATION_V5,
            MIGRATION_V6,
            MIGRATION_V7,
            MIGRATION_V8,
            MIGRATION_V9,
            MIGRATION_V10,
            MIGRATION_V11,
            MIGRATION_V12,
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO meta(key,value) VALUES ('demo','retained'); PRAGMA user_version=12;",
        )
        .unwrap();
        run_migrations(&mut conn, 12).unwrap();
        let row: (String, usize) = conn
            .query_row(
                "SELECT value, (SELECT count(*) FROM mounted_preludes) FROM meta WHERE key='demo'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(row, ("retained".into(), 0));
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
    }

    #[test]
    fn migrates_v11_with_parked_session() {
        let mut conn = Connection::open_in_memory().unwrap();
        for migration in [
            MIGRATION_V1,
            MIGRATION_V2,
            MIGRATION_V3,
            MIGRATION_V4,
            MIGRATION_V5,
            MIGRATION_V6,
            MIGRATION_V7,
            MIGRATION_V8,
            MIGRATION_V9,
            MIGRATION_V10,
            MIGRATION_V11,
        ] {
            conn.execute_batch(migration).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO sessions(id, driver, cwd, interrupted_turn_seq, created_at, updated_at)
             VALUES ('demo','pi','/workspace/demo',3,1,1); PRAGMA user_version=11;",
        )
        .unwrap();
        run_migrations(&mut conn, 11).unwrap();
        let migrated: (u64, Option<u64>, bool, u64) = conn
            .query_row(
                "SELECT interrupted_turn_seq, recovery_attempted_seq, left_room,
                    (SELECT count(*) FROM coordination) FROM sessions",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(migrated, (3, None, false, 0));
    }

    fn create_v15(old: &Connection) {
        configure_connection(old, false).unwrap();
        for migration in [
            MIGRATION_V1,
            MIGRATION_V2,
            MIGRATION_V3,
            MIGRATION_V4,
            MIGRATION_V5,
            MIGRATION_V6,
            MIGRATION_V7,
            MIGRATION_V8,
            MIGRATION_V9,
            MIGRATION_V10,
            MIGRATION_V11,
            MIGRATION_V12,
            MIGRATION_V13,
            MIGRATION_V14,
            MIGRATION_V15,
        ] {
            old.execute_batch(migration).unwrap();
        }
    }

    #[test]
    fn hubs_v17_backfill_only_oldest_active_rooms_and_enforce_uniqueness() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        let db = Connection::open(&path).unwrap();
        create_v15(&db);
        db.execute_batch(MIGRATION_V16).unwrap();
        db.execute_batch(
            "PRAGMA user_version=16;
            INSERT INTO channels(id,kind,group_name,created_at,updated_at,archived_at,closed) VALUES
                ('archived','room','A',1,1,1,0), ('closed','room','A',1,1,NULL,1),
                ('dm','direct','A',1,1,NULL,0), ('plain','room',NULL,1,1,NULL,0),
                ('c','room','A',2,2,NULL,0), ('b','room','A',2,2,NULL,0),
                ('a','room','A',3,3,NULL,0), ('d','room','B',3,3,NULL,0);",
        )
        .unwrap();
        drop(db);
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let store = StateStore::open(&cfg).unwrap().0;
        let db = Connection::open(&path).unwrap();
        let hubs = db
            .prepare("SELECT id FROM channels WHERE is_hub ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(hubs, ["b", "d"]);
        let err = db
            .execute("UPDATE channels SET is_hub=1 WHERE id='c'", [])
            .unwrap_err();
        assert_eq!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::ConstraintViolation)
        );
        let origin = cant_protocol::daemon::MessageOrigin {
            channel_id: "b".into(),
            channel_name: Some("garden".into()),
            is_hub: true,
        };
        store
            .commit(StoreOp::InsertMessage {
                channel_id: "c".into(),
                message: ChannelMessage {
                    seq: 1,
                    channel_id: "c".into(),
                    from: "s".into(),
                    from_handle: "lead".into(),
                    body: "hello".into(),
                    timestamp_ms: 4,
                    history: None,
                    reply_position: None,
                    origin: Some(origin.clone()),
                },
            })
            .unwrap();
        store.shutdown();
        drop(db);
        let reopened = StateStore::open(&cfg).unwrap().0;
        let room = reopened
            .load_comms_snapshot()
            .unwrap()
            .channels
            .into_iter()
            .find(|ch| ch.row.id == "c")
            .unwrap();
        assert_eq!(room.messages[0].origin.as_ref(), Some(&origin));
        reopened.shutdown();
    }

    #[test]
    fn restarts_v19_upgrades_v18_in_place_and_matches_a_fresh_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        let db = Connection::open(&path).unwrap();
        create_v15(&db);
        for migration in [MIGRATION_V16, MIGRATION_V17, MIGRATION_V18] {
            db.execute_batch(migration).unwrap();
        }
        db.execute_batch(
            "INSERT INTO channels(id,kind,created_at,updated_at) VALUES ('ch-1','room',1,1);
             INSERT INTO sessions(id,channel_id,driver,cwd,created_at,updated_at)
                 VALUES ('guide','ch-1','pi','/workspace/demo',1,1);
             INSERT INTO skill_overrides(scope_kind,scope_key,name,enabled,updated_ms)
                 VALUES ('room','ch-1','demo',0,1);
             PRAGMA user_version=18;",
        )
        .unwrap();
        drop(db);
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let store = StateStore::open(&cfg).unwrap().0;
        store.record_restart(crate::store::RestartEvent {
            reason: cant_protocol::daemon::RestartReason::BudgetSources,
            session_id: "guide".into(),
            cwd: "/workspace/demo".into(),
            evaluations: 3,
            source_bytes: 9,
            timestamp_ms: 5,
        });
        let totals = store.restart_totals(Some("guide")).unwrap();
        assert_eq!((totals.budget_sources, totals.total), (1, 1));
        assert_eq!(store.storage_stats().unwrap().repl_restarts, totals);
        // Verify context_usage_json persists across reopen and clears on reset_session.
        let mut hydrated = store
            .load_sessions_snapshot()
            .unwrap()
            .sessions
            .into_iter()
            .find(|s| s.row.summary.id == "guide")
            .unwrap();
        assert_eq!(hydrated.row.summary.context_usage, None);
        let usage = cant_protocol::daemon::ContextUsage::new(
            42_000,
            200_000,
            cant_protocol::daemon::ContextUsageSource::Exact,
            1_000,
            Some(1),
        )
        .unwrap();
        hydrated.row.summary.context_usage = Some(usage.clone());
        store
            .commit(StoreOp::UpsertSession(Box::new(hydrated.row.clone())))
            .unwrap();
        store.shutdown();

        let reopened = StateStore::open(&cfg).unwrap().0;
        let loaded = reopened
            .load_sessions_snapshot()
            .unwrap()
            .sessions
            .into_iter()
            .find(|s| s.row.summary.id == "guide")
            .unwrap();
        assert_eq!(loaded.row.summary.context_usage, Some(usage));
        reopened
            .reset_session(
                "guide",
                cant_protocol::daemon::SessionStatus::Hibernated,
                2_000,
            )
            .unwrap();
        let after_reset = reopened
            .load_sessions_snapshot()
            .unwrap()
            .sessions
            .into_iter()
            .find(|s| s.row.summary.id == "guide")
            .unwrap();
        assert_eq!(after_reset.row.summary.context_usage, None);
        reopened.shutdown();

        let db = Connection::open(&path).unwrap();
        let count = |sql: &str| db.query_row(sql, [], |r| r.get::<_, u32>(0)).unwrap();
        assert_eq!(count("PRAGMA user_version"), CURRENT_SCHEMA_VERSION);
        assert_eq!(count("SELECT count(*) FROM channels"), 1);
        assert_eq!(count("SELECT count(*) FROM sessions WHERE id='guide'"), 1);
        assert_eq!(count("SELECT count(*) FROM skill_overrides"), 1);
        let sessions_cols = |db: &Connection| {
            db.prepare("PRAGMA table_info(sessions)")
                .unwrap()
                .query_map([], |r| r.get::<_, String>(1))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert!(sessions_cols(&db).iter().any(|c| c == "context_usage_json"));
        assert_eq!(
            sessions_cols(&db),
            sessions_cols(&open_in_memory().unwrap())
        );
        let local_db = Connection::open(dir.path().join("local.db")).unwrap();
        let schema = |db: &Connection, master: &str| {
            db.prepare(&format!(
                "SELECT type, name, sql FROM {master} WHERE name LIKE '%repl_restart%' ORDER BY name"
            ))
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
        };
        assert!(schema(&db, "sqlite_master").is_empty());
        let migrated = schema(&local_db, "sqlite_master");
        assert_eq!(migrated.len(), 4, "{migrated:?}");
        assert_eq!(
            migrated,
            schema(&open_in_memory().unwrap(), "local.sqlite_master")
        );

        db.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION + 1)
            .unwrap();
        drop(db);
        assert!(matches!(
            StateStore::open(&cfg),
            Err(DbOpenError::SchemaTooNew { found, supported })
                if found == CURRENT_SCHEMA_VERSION + 1 && supported == CURRENT_SCHEMA_VERSION
        ));
    }

    #[test]
    fn coordination_v16_migrates_wake_intent_and_accepts_headless_inputs() {
        let mut old = Connection::open_in_memory().unwrap();
        create_v15(&old);
        old.execute_batch("INSERT INTO channels(id,kind,created_at,updated_at) VALUES ('ch-1','room',1,1);
            INSERT INTO sessions(id,channel_id,driver,cwd,created_at,updated_at) VALUES ('guide','ch-1','pi','/workspace/demo',1,1);
            INSERT INTO coordination(channel_id,recipient,cause,revision,payload) VALUES
                ('ch-1','guide','dm:1',1,'first'), ('ch-1','guide','recovery:demo',1,'second');
            PRAGMA user_version=15;").unwrap();
        run_migrations(&mut old, 15).unwrap();
        let rows = old
            .prepare("SELECT payload,wake_eligible FROM coordination ORDER BY queue_order")
            .unwrap()
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows, [("first".into(), true), ("second".into(), false)]);
        old.execute_batch("UPDATE sessions SET status='stopped' WHERE id='guide';")
            .unwrap();
        for db in [old, open_in_memory().unwrap()] {
            assert_eq!(
                db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                    .unwrap(),
                CURRENT_SCHEMA_VERSION
            );
            db.execute_batch("INSERT INTO sessions(id,driver,cwd,created_at,updated_at) VALUES ('worker','pi','/workspace/demo',1,1);
                INSERT INTO coordination(recipient,cause,revision,payload,queue_order) VALUES ('worker','prompt:1',1,'task',1);").unwrap();
            assert_eq!(
                db.query_row("SELECT sum(wake_eligible) FROM coordination", [], |r| r
                    .get::<_, u64>(0))
                    .unwrap(),
                1
            );
            db.execute_batch("DELETE FROM sessions WHERE id='worker'")
                .unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM coordination", [], |r| r
                    .get::<_, u64>(0))
                    .unwrap(),
                0
            );
        }
    }

    #[test]
    fn only_the_exact_interrupted_user_turn_can_opt_into_a_room_reply() {
        use crate::sessions::TurnAudience::{Coordination, Room};
        use cant_protocol::daemon::SessionTurn;

        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        {
            let conn = Connection::open(dir.path().join("cant.db")).unwrap();
            for migration in [
                MIGRATION_V1,
                MIGRATION_V2,
                MIGRATION_V3,
                MIGRATION_V4,
                MIGRATION_V5,
                MIGRATION_V6,
                MIGRATION_V7,
                MIGRATION_V8,
                MIGRATION_V9,
            ] {
                conn.execute_batch(migration).unwrap();
            }
            conn.execute_batch(
                "INSERT INTO sessions(id, channel_id, driver, cwd, created_at, updated_at)
                 VALUES ('peer', 'ch-1', 'pi', '/workspace/demo', 1, 1);
                 INSERT INTO session_turns(session_id, seq, role, text, timestamp_ms)
                 VALUES ('peer', 1, 'user', 'Legacy prompt', 1);
                 PRAGMA user_version = 9;",
            )
            .unwrap();
        }
        {
            let (store, _) = StateStore::open(&cfg).expect("migrate v9");
            for (seq, role, audience) in [
                (2, "user", Room),
                (3, "assistant", Room),
                (4, "user", Coordination),
            ] {
                store.send(StoreOp::InsertTurn {
                    session_id: "peer".into(),
                    next_turn_seq: seq,
                    turn: SessionTurn {
                        seq,
                        role: role.into(),
                        text: format!("Turn {seq}"),
                        timestamp_ms: seq,
                        metrics: None,
                    },
                    audience,
                });
            }
            store.shutdown();
        }

        let (store, _) = StateStore::open(&cfg).expect("reopen migrated store");
        for (seq, expected) in [
            (1, Coordination), // legacy
            (2, Room),
            (3, Coordination), // assistant
            (4, Coordination),
            (5, Coordination), // missing
        ] {
            store.send(StoreOp::ClaimTurn {
                parked: None,
                session_id: "peer".into(),
                turn_seq: seq,
                daemon_epoch_id: "previous".into(),
            });
            store.reconcile_previous_epoch().unwrap();
            let snap = store.load_sessions_snapshot().unwrap();
            let session = &snap.sessions[0];
            assert_eq!(session.turns.len(), 4);
            assert_eq!(session.row.interrupted_turn_seq, Some(seq));
            assert_eq!(session.interrupted_audience, expected, "turn {seq}");
        }
        store.shutdown();
    }

    #[test]
    fn v5_messages_stay_unpositioned_and_new_replies_keep_position_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        {
            let conn = Connection::open(dir.path().join("cant.db")).unwrap();
            for migration in [
                MIGRATION_V1,
                MIGRATION_V2,
                MIGRATION_V3,
                MIGRATION_V4,
                MIGRATION_V5,
            ] {
                conn.execute_batch(migration).unwrap();
            }
            conn.execute_batch(
                r#"INSERT INTO channels(id, kind, next_seq, created_at, updated_at)
                   VALUES ('ch-1', 'room', 1, 100, 100);
                   INSERT INTO channel_messages(channel_id, seq, from_id, from_handle, body, timestamp_ms, history_json)
                   VALUES ('ch-1', 1, 'source', 'author', 'Earlier note', 100,
                           '{"importId":"sample","role":"user","timestampKnown":true}');
                   PRAGMA user_version = 5;"#,
            ).unwrap();
        }

        let position = ReplyPosition {
            after_seq: 1,
            ordinal: u64::MAX,
        };
        {
            let (store, notice) = StateStore::open(&cfg).expect("migrate v5");
            assert!(notice.is_none());
            // The human message arrives while the reply is still streaming.
            for (seq, sender, reply_position) in [(2, "human", None), (3, "agent", Some(position))]
            {
                store.send(StoreOp::InsertMessage {
                    channel_id: "ch-1".into(),
                    message: ChannelMessage {
                        origin: None,
                        history: None,
                        reply_position,
                        seq,
                        channel_id: "ch-1".into(),
                        from: sender.into(),
                        from_handle: sender.into(),
                        body: format!("Message {seq}"),
                        timestamp_ms: 100 + seq,
                    },
                });
            }
            store.flush();
            store.shutdown();
        }

        let (store, notice) = StateStore::open(&cfg).expect("reopen migrated store");
        assert!(notice.is_none());
        let snapshot = store.load_comms_snapshot().unwrap();
        let channel = &snapshot.channels[0];
        assert_eq!(channel.row.next_seq, 3);
        assert_eq!(
            channel.messages[0].history.as_ref().unwrap().import_id,
            "sample"
        );
        assert_eq!(
            channel
                .messages
                .iter()
                .map(|m| (m.seq, m.reply_position))
                .collect::<Vec<_>>(),
            [(1, None), (2, None), (3, Some(position))]
        );
        store.shutdown();
    }

    #[test]
    fn migrates_v19_to_v20_preserving_sessions_and_matching_fresh_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        {
            let conn = Connection::open(&path).unwrap();
            for migration in [
                MIGRATION_V1,
                MIGRATION_V2,
                MIGRATION_V3,
                MIGRATION_V4,
                MIGRATION_V5,
                MIGRATION_V6,
                MIGRATION_V7,
                MIGRATION_V8,
                MIGRATION_V9,
                MIGRATION_V10,
                MIGRATION_V11,
                MIGRATION_V12,
                MIGRATION_V13,
                MIGRATION_V14,
                MIGRATION_V15,
                MIGRATION_V16,
                MIGRATION_V17,
                MIGRATION_V18,
                MIGRATION_V19,
            ] {
                conn.execute_batch(migration).unwrap();
            }
            conn.execute_batch(
                "INSERT INTO sessions(id, driver, cwd, role, status, next_turn_seq, created_at, updated_at, context_usage_json)
                 VALUES ('sess_legacy', 'agy', '/workspace/demo', 'peer', 'hibernated', 2, 100, 200,
                         '{\"usedTokens\":1000,\"contextWindow\":10000,\"source\":\"exact\",\"updatedAtMs\":200}');
                 INSERT INTO session_activities(session_id, turn_seq, kind, summary, code_preview, timestamp_ms)
                 VALUES ('sess_legacy', 1, 'repl eval', 'done', '(+ 1 2)', 150);
                 PRAGMA user_version = 19;",
            )
            .unwrap();
        }

        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let (store, notice) = StateStore::open(&cfg).expect("migrate v19 to v20");
        assert!(notice.is_none());
        let snap = store.load_sessions_snapshot().unwrap();
        assert_eq!(snap.sessions.len(), 1);
        assert_eq!(snap.sessions[0].row.summary.id, "sess_legacy");
        assert_eq!(snap.sessions[0].row.summary.active_checkpoint_id, None);
        assert!(snap.sessions[0].row.summary.context_usage.is_some());
        let legacy = &snap.sessions[0].activities[0];
        assert_eq!(legacy.turn_seq, 1);
        assert_eq!(legacy.code.as_deref(), Some("(+ 1 2)"));
        assert_eq!(legacy.language, None);
        store.shutdown();

        let upgraded = Connection::open(&path).unwrap();
        let fresh = open_in_memory().unwrap();
        assert_eq!(
            upgraded
                .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
        let schema_objects = |conn: &Connection| -> Vec<(String, String)> {
            let mut stmt = conn
                .prepare(
                    "SELECT type, name FROM sqlite_master
                     WHERE name IN ('session_events', 'context_checkpoints', 'delete_session_context',
                                    'idx_session_events_turn', 'idx_session_events_frame_seq',
                                    'idx_session_events_context_pinned', 'idx_session_events_context_channel',
                                    'idx_session_events_activities', 'idx_session_events_blob',
                                    'idx_context_checkpoints_session', 'idx_context_checkpoints_channel')
                     ORDER BY type, name",
                )
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        };
        assert_eq!(schema_objects(&upgraded), schema_objects(&fresh));
        assert_eq!(schema_objects(&upgraded).len(), 11);
    }

    #[test]
    fn migrates_v23_to_v24_preserving_channels_and_matching_fresh_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        {
            let conn = Connection::open(&path).unwrap();
            for migration in [
                MIGRATION_V1,
                MIGRATION_V2,
                MIGRATION_V3,
                MIGRATION_V4,
                MIGRATION_V5,
                MIGRATION_V6,
                MIGRATION_V7,
                MIGRATION_V8,
                MIGRATION_V9,
                MIGRATION_V10,
                MIGRATION_V11,
                MIGRATION_V12,
                MIGRATION_V13,
                MIGRATION_V14,
                MIGRATION_V15,
                MIGRATION_V16,
                MIGRATION_V17,
                MIGRATION_V18,
                MIGRATION_V19,
                MIGRATION_V20,
                MIGRATION_V21,
                MIGRATION_V22,
                MIGRATION_V23,
            ] {
                conn.execute_batch(migration).unwrap();
            }
            conn.execute_batch(
                "INSERT INTO channels(id, kind, name, created_at, updated_at)
                 VALUES ('ch-1', 'room', 'general', 100, 200);
                 PRAGMA user_version = 23;",
            )
            .unwrap();
        }

        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let (store, notice) = StateStore::open(&cfg).expect("migrate v23 to v24");
        assert!(notice.is_none());
        let snap = store.load_comms_snapshot().unwrap();
        assert_eq!(snap.channels.len(), 1);
        assert_eq!(snap.channels[0].row.id, "ch-1");
        assert_eq!(snap.channels[0].row.name.as_deref(), Some("general"));
        assert!(!snap.channels[0].row.ephemeral);
        store.shutdown();

        let upgraded = Connection::open(&path).unwrap();
        let fresh = open_in_memory().unwrap();
        assert_eq!(
            upgraded
                .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            CURRENT_SCHEMA_VERSION
        );
        let idx_sql = |conn: &Connection| -> Option<String> {
            conn.query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'idx_channels_ephemeral_updated'",
                [],
                |r| r.get(0),
            )
            .optional()
            .unwrap()
        };
        assert!(idx_sql(&upgraded).is_some());
        assert_eq!(idx_sql(&upgraded), idx_sql(&fresh));
    }

    #[test]
    fn migrates_v25_to_v26_session_turns_metrics_json() {
        use cant_protocol::daemon::{SessionTurn, TurnMetrics};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        {
            let mut conn = Connection::open(&path).unwrap();
            configure_connection(&conn, true).unwrap();
            for (ver, sql) in [
                (1u32, MIGRATION_V1),
                (2, MIGRATION_V2),
                (3, MIGRATION_V3),
                (4, MIGRATION_V4),
                (5, MIGRATION_V5),
                (6, MIGRATION_V6),
                (7, MIGRATION_V7),
                (8, MIGRATION_V8),
                (9, MIGRATION_V9),
                (10, MIGRATION_V10),
                (11, MIGRATION_V11),
                (12, MIGRATION_V12),
                (13, MIGRATION_V13),
                (14, MIGRATION_V14),
                (15, MIGRATION_V15),
                (16, MIGRATION_V16),
                (17, MIGRATION_V17),
                (18, MIGRATION_V18),
                (19, MIGRATION_V19),
                (20, MIGRATION_V20),
                (21, MIGRATION_V21),
                (22, MIGRATION_V22),
                (23, MIGRATION_V23),
                (24, MIGRATION_V24),
            ] {
                conn.execute_batch(sql).unwrap();
                conn.pragma_update(None, "user_version", ver).unwrap();
            }
            migrate_v25_repl_checkpoints(&mut conn, Some(dir.path())).unwrap();
            ensure_activity_display(&mut conn).unwrap();
            conn.execute_batch(
                "INSERT INTO sessions(id, driver, cwd, role, status, next_turn_seq, created_at, updated_at)
                 VALUES ('sess-v25', 'pi', '/workspace/demo', 'peer', 'idle', 2, 100, 200);
                 INSERT INTO session_turns(session_id, seq, role, text, timestamp_ms)
                 VALUES
                   ('sess-v25', 1, 'user', 'legacy question', 110),
                   ('sess-v25', 2, 'assistant', 'legacy answer', 120);",
            )
            .unwrap();
        }

        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let expected_metrics = TurnMetrics {
            turn_seq: 3,
            init_ms: Some(45),
            ttft_ms: Some(120),
            first_text_ms: Some(150),
            tool_calls: 3,
            tool_exec_ms: 210,
            turn_total_ms: 600,
        };
        {
            let (store, notice) = StateStore::open(&cfg).expect("migrate v25 to v26");
            assert!(notice.is_none(), "unexpected notice: {notice:?}");
            let snap = store.load_sessions_snapshot().unwrap();
            assert_eq!(snap.sessions.len(), 1);
            let turns = &snap.sessions[0].turns;
            assert_eq!(turns.len(), 2);
            assert_eq!(turns[0].metrics, None);
            assert_eq!(turns[1].metrics, None);

            store.send(StoreOp::InsertTurn {
                session_id: "sess-v25".into(),
                next_turn_seq: 3,
                turn: SessionTurn {
                    seq: 3,
                    role: "user".into(),
                    text: "new question".into(),
                    timestamp_ms: 210,
                    metrics: None,
                },
                audience: crate::sessions::TurnAudience::Coordination,
            });
            store.send(StoreOp::InsertTurn {
                session_id: "sess-v25".into(),
                next_turn_seq: 4,
                turn: SessionTurn {
                    seq: 4,
                    role: "assistant".into(),
                    text: "new answer".into(),
                    timestamp_ms: 220,
                    metrics: Some(expected_metrics.clone()),
                },
                audience: crate::sessions::TurnAudience::Coordination,
            });
            store.flush();
            store.shutdown();
        }

        // Verify idempotency: rewinding user_version to 25 when metrics_json already exists succeeds cleanly.
        {
            let db = Connection::open(&path).unwrap();
            assert_eq!(
                db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                    .unwrap(),
                CURRENT_SCHEMA_VERSION
            );
            db.pragma_update(None, "user_version", 25u32).unwrap();
        }
        let (store, notice) = StateStore::open(&cfg).expect("idempotent v25->v26 reopen");
        assert!(notice.is_none(), "unexpected notice: {notice:?}");
        let snap = store.load_sessions_snapshot().unwrap();
        let turns = &snap.sessions[0].turns;
        assert_eq!(turns.len(), 4);
        assert_eq!(turns[0].metrics, None);
        assert_eq!(turns[1].metrics, None);
        assert_eq!(turns[2].metrics, None);
        assert_eq!(turns[3].metrics, Some(expected_metrics));
        store.shutdown();
    }

    #[test]
    fn v32_preserves_assigned_guest_without_inventing_an_override() {
        let mut db = open_in_memory().unwrap();
        db.execute_batch(
            "ALTER TABLE sessions DROP COLUMN guest_pinned;
            INSERT INTO sessions(id,driver,cwd,created_at,updated_at,repl_guest)
            VALUES ('demo','pi','/workspace/demo',1,1,'monty');
            PRAGMA user_version=31;",
        )
        .unwrap();
        run_migrations(&mut db, 31).unwrap();
        let pinned = |db: &Connection| {
            db.query_row(
                "SELECT guest_pinned FROM sessions WHERE repl_guest='monty'",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
        };
        assert!(!pinned(&db));
        db.execute_batch("UPDATE sessions SET guest_pinned=1; PRAGMA user_version=31;")
            .unwrap();
        run_migrations(&mut db, 31).unwrap();
        assert!(pinned(&db));
    }

    #[test]
    fn v28_leaves_legacy_sessions_unpinned_and_preserves_existing_pins_on_replay() {
        let mut db = open_in_memory().unwrap();
        db.execute_batch(
            "ALTER TABLE sessions DROP COLUMN repl_guest;
             INSERT INTO sessions(id,driver,cwd,created_at,updated_at)
                VALUES ('demo','pi','/workspace/demo',1,1);
             INSERT INTO repl_checkpoints(sid,cwd,owner)
                VALUES ('demo','/workspace/demo','demo');
             PRAGMA user_version=27;",
        )
        .unwrap();
        run_migrations(&mut db, 27).unwrap();
        let pin = |db: &Connection| {
            db.query_row("SELECT repl_guest FROM sessions", [], |r| {
                r.get::<_, Option<String>>(0)
            })
            .unwrap()
        };
        assert_eq!(pin(&db), None);
        db.execute_batch("UPDATE sessions SET repl_guest='monty'; PRAGMA user_version=27;")
            .unwrap();
        run_migrations(&mut db, 27).unwrap();
        assert_eq!(pin(&db).as_deref(), Some("monty"));
    }

    #[test]
    fn v26_to_v27_checkpoint_telemetry_migration_is_idempotent_and_hydrates_legacy_rows() {
        use crate::config::PersistenceConfig;
        use crate::store::StateStore;
        use cant_protocol::daemon::CheckpointBriefSource;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cant.db");
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };

        // Seed a v26 database without `telemetry_json` on `context_checkpoints`.
        {
            let mut db = Connection::open(&path).unwrap();
            run_migrations(&mut db, 0).unwrap();
            db.execute_batch(
                "DROP TRIGGER IF EXISTS delete_session_context;
                CREATE TABLE context_checkpoints_v26 (
                    id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    channel_id TEXT,
                    parent_cp_id TEXT,
                    brief TEXT NOT NULL,
                    projected_seed TEXT NOT NULL,
                    frame_refs_json TEXT NOT NULL,
                    pins_json TEXT NOT NULL,
                    digest_rev INTEGER,
                    total_approx_tokens INTEGER NOT NULL,
                    trigger TEXT NOT NULL CHECK (trigger IN ('manual', 'auto_threshold', 'repl_recycle')),
                    created_at_ms INTEGER NOT NULL
                );
                DROP TABLE context_checkpoints;
                ALTER TABLE context_checkpoints_v26 RENAME TO context_checkpoints;
                CREATE TRIGGER delete_session_context AFTER DELETE ON sessions BEGIN
                    DELETE FROM context_frames WHERE session_id = old.id;
                    DELETE FROM context_checkpoints WHERE session_id = old.id;
                END;
                INSERT INTO sessions (
                    id, driver, cwd, role, status, next_turn_seq, created_at, updated_at,
                    active_checkpoint_id, checkpoint_seed_pending
                ) VALUES
                    ('sess-v26-active', 'agy', '/workspace/demo', 'peer', 'hibernated', 2, 100, 100, 'cp-legacy', 0),
                    ('sess-v26-snap', 'agy', '/workspace/demo', 'peer', 'idle', 2, 101, 101, NULL, 0);
                INSERT INTO context_checkpoints (
                    id, session_id, channel_id, parent_cp_id, brief, projected_seed,
                    frame_refs_json, pins_json, digest_rev, total_approx_tokens, trigger, created_at_ms
                ) VALUES
                    (
                        'cp-legacy', 'sess-v26-active', NULL, NULL, 'Legacy manual brief',
                        '[context-checkpoint cp-legacy]\nBrief: Legacy manual brief',
                        '[]', '{}', NULL, 42, 'manual', 100
                    ),
                    (
                        'cp-snap-old', 'sess-v26-snap', NULL, NULL, 'Older snapshot',
                        '[context-checkpoint cp-snap-old]\nBrief: Older snapshot',
                        '[]', '{}', NULL, 10, 'manual', 110
                    ),
                    (
                        'cp-snap-latest', 'sess-v26-snap', NULL, NULL, 'Latest rotate=false snapshot',
                        '[context-checkpoint cp-snap-latest]\nBrief: Latest rotate=false snapshot',
                        '[]', '{}', NULL, 77, 'manual', 120
                    );
                PRAGMA user_version = 26;",
            )
            .unwrap();
        }

        // Opening upgrades v26 -> v27, reads legacy NULL telemetry_json gracefully, and
        // load_sessions_snapshot hydrates BOTH legacy active checkpoints AND rotate=false snapshots!
        {
            let (store, notice) = StateStore::open(&cfg).expect("v26 -> v27 migration");
            assert!(notice.is_none(), "unexpected notice: {notice:?}");
            let cp = store
                .get_context_checkpoint("cp-legacy")
                .unwrap()
                .expect("legacy checkpoint preserved");
            assert_eq!(cp.brief_source, CheckpointBriefSource::Manual);
            assert_eq!(cp.burst_folded_count, 0);
            assert!(!cp.digest_inlined);

            let snap = store.load_sessions_snapshot().unwrap();
            let active_sess = snap
                .sessions
                .iter()
                .find(|s| s.row.summary.id == "sess-v26-active")
                .expect("legacy active session hydrated");
            let active_stats = active_sess
                .row
                .summary
                .last_checkpoint_stats
                .as_ref()
                .expect("legacy v26 active checkpoint stats hydrated");
            assert_eq!(active_stats.checkpoint_id, "cp-legacy");
            assert_eq!(active_stats.seed_tokens, 42);
            assert_eq!(active_stats.brief_source, CheckpointBriefSource::Manual);

            let snap_sess = snap
                .sessions
                .iter()
                .find(|s| s.row.summary.id == "sess-v26-snap")
                .expect("rotate=false snapshot session hydrated");
            assert_eq!(snap_sess.row.summary.active_checkpoint_id, None);
            let snap_stats =
                snap_sess.row.summary.last_checkpoint_stats.as_ref().expect(
                    "rotate=false snapshot-only session must hydrate latest checkpoint stats",
                );
            assert_eq!(snap_stats.checkpoint_id, "cp-snap-latest");
            assert_eq!(snap_stats.seed_tokens, 77);
            assert_eq!(snap_stats.brief_source, CheckpointBriefSource::Manual);
            store.shutdown();
        }

        // Rewind user_version to 26 while telemetry_json already exists -> idempotent reopen.
        {
            let db = Connection::open(&path).unwrap();
            assert_eq!(
                db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                    .unwrap(),
                CURRENT_SCHEMA_VERSION
            );
            db.pragma_update(None, "user_version", 26u32).unwrap();
        }
        let (store, notice) = StateStore::open(&cfg).expect("idempotent v26 -> v27 reopen");
        assert!(notice.is_none(), "unexpected notice: {notice:?}");
        assert!(store.get_context_checkpoint("cp-legacy").unwrap().is_some());
        store.shutdown();
    }

    #[test]
    fn migrates_v29_to_v30_split_local_db_and_rebuilds_fts_when_local_db_missing() {
        use crate::store::{CompactionCeilingRow, CompactionCeilingSource, StateStore, StoreOp};
        use cant_protocol::daemon::{ChannelMessage, RestartReason};

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");
        let local_path = dir.path().join("local.db");

        // Build a genuine v29 cant.db with rows in all 6 host-local/derived tables + messages.
        {
            let mut conn = Connection::open(&db_path).unwrap();
            configure_connection(&conn, true).unwrap();
            run_migrations_with_dir(&mut conn, 0, None).unwrap();
            // Seed a v29-shaped database directly by rewinding and recreating the 6 tables in main.
            conn.execute_batch(
                "DETACH DATABASE local;
                 CREATE TABLE main.pool_slots (
                     slot_id TEXT PRIMARY KEY NOT NULL,
                     repo_key TEXT NOT NULL,
                     slot_no INTEGER NOT NULL CHECK(slot_no > 0),
                     version INTEGER NOT NULL CHECK(version > 0),
                     record_json TEXT NOT NULL,
                     UNIQUE(repo_key, slot_no)
                 );
                 CREATE TABLE main.pool_bindings (
                     session_id TEXT PRIMARY KEY NOT NULL,
                     slot_id TEXT NOT NULL REFERENCES pool_slots(slot_id),
                     generation INTEGER NOT NULL CHECK(generation > 0)
                 );
                 CREATE TABLE main.repl_restarts (
                     id INTEGER PRIMARY KEY,
                     reason TEXT NOT NULL,
                     session_id TEXT NOT NULL,
                     cwd TEXT NOT NULL,
                     evaluations INTEGER NOT NULL,
                     source_bytes INTEGER NOT NULL,
                     timestamp_ms INTEGER NOT NULL
                 );
                 CREATE INDEX main.idx_repl_restarts_session ON repl_restarts(session_id, reason);
                 CREATE TABLE main.repl_restart_totals (
                     reason TEXT PRIMARY KEY,
                     count INTEGER NOT NULL,
                     last_ms INTEGER NOT NULL
                 );
                 CREATE VIRTUAL TABLE main.search_fts USING fts5(from_handle, body, tokenize='unicode61');
                 CREATE TABLE main.context_compaction_ceilings (
                     driver TEXT NOT NULL,
                     driver_version TEXT NOT NULL,
                     model TEXT NOT NULL,
                     context_window INTEGER NOT NULL CHECK (context_window > 0),
                     ceiling_tokens INTEGER NOT NULL CHECK (ceiling_tokens > 0 AND ceiling_tokens <= context_window),
                     source TEXT NOT NULL CHECK (source IN ('wire', 'config', 'observed')),
                     observed_at_ms INTEGER NOT NULL,
                     PRIMARY KEY (driver, driver_version, model, context_window)
                 );
                 INSERT INTO main.channels(id, kind, name, created_at, updated_at)
                     VALUES ('ch-1', 'room', 'demo', 100, 100);
                 INSERT INTO main.channel_messages(channel_id, seq, from_id, from_handle, body, timestamp_ms)
                     VALUES ('ch-1', 1, 'p1', 'alice', 'searchable nebula token', 200);
                 INSERT INTO main.pool_slots VALUES ('slot-1', 'repo-a', 1, 2, '{\"path\":\"/workspace/demo\"}');
                 INSERT INTO main.pool_bindings VALUES ('sess-1', 'slot-1', 2);
                 INSERT INTO main.repl_restarts(id, reason, session_id, cwd, evaluations, source_bytes, timestamp_ms)
                     VALUES (1, 'budget_evaluations', 'sess-1', '/workspace/demo', 42, 1024, 300);
                 INSERT INTO main.repl_restart_totals VALUES ('budget_evaluations', 3, 300);
                 INSERT INTO main.context_compaction_ceilings
                     VALUES ('codex', '1.0', 'gpt-5', 200000, 150000, 'observed', 400);
                 PRAGMA user_version = 29;",
            )
            .unwrap();
        }
        assert!(!local_path.exists());

        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let (store, notice) = StateStore::open(&cfg).expect("open migrates v29 -> v30");
        assert!(notice.is_none(), "unexpected notice: {notice:?}");
        assert!(local_path.exists(), "local.db must be created");

        // Verify all 6 tables migrated losslessly and FTS search works.
        let hits = store.search_messages("nebula", 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].from_handle, "alice");
        assert_eq!(store.restart_totals(None).unwrap().budget_evaluations, 3);
        let ceilings = store.load_compaction_ceilings().unwrap();
        assert_eq!(ceilings.len(), 1);
        assert_eq!(ceilings[0].ceiling_tokens, 150000);
        store.shutdown();

        // Verify cant.db no longer holds any of the 6 local tables.
        {
            let main_db = Connection::open(&db_path).unwrap();
            let leftover: i64 = main_db
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE name IN ('pool_slots', 'pool_bindings', 'repl_restarts',
                                    'repl_restart_totals', 'search_fts', 'context_compaction_ceilings')",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(leftover, 0, "local tables must be dropped from cant.db");
            let fk_errors: usize = main_db
                .prepare("PRAGMA foreign_key_check")
                .unwrap()
                .query_map([], |_| Ok(()))
                .unwrap()
                .count();
            assert_eq!(fk_errors, 0);
        }

        // Simulate moving cant.db to a fresh host by deleting local.db* entirely.
        remove_local_db_files(&local_path);
        assert!(!local_path.exists());

        let (store2, notice2) = StateStore::open(&cfg).expect("reopen without local.db");
        assert!(notice2.is_none(), "unexpected notice: {notice2:?}");
        assert!(local_path.exists(), "local.db must be recreated");
        let hits2 = store2.search_messages("nebula", 10).unwrap();
        assert_eq!(
            hits2.len(),
            1,
            "local.search_fts must auto-rebuild from cant.db"
        );

        // New durable + local writes continue cleanly.
        store2
            .commit(StoreOp::InsertMessage {
                channel_id: "ch-1".into(),
                message: ChannelMessage {
                    seq: 2,
                    channel_id: "ch-1".into(),
                    from: "p2".into(),
                    from_handle: "bob".into(),
                    body: "quasar signal".into(),
                    timestamp_ms: 501,
                    origin: None,
                    history: None,
                    reply_position: None,
                },
            })
            .unwrap();
        assert_eq!(store2.search_messages("quasar", 10).unwrap().len(), 1);
        store2.record_restart(crate::store::RestartEvent {
            reason: RestartReason::RuntimeFailure,
            session_id: "sess-1".into(),
            cwd: "/workspace/demo".into(),
            evaluations: 1,
            source_bytes: 10,
            timestamp_ms: 502,
        });
        store2
            .upsert_compaction_ceiling(CompactionCeilingRow {
                driver: "pi".into(),
                driver_version: "1.0".into(),
                model: "m".into(),
                context_window: 100_000,
                ceiling_tokens: 80_000,
                source: CompactionCeilingSource::Observed,
                observed_at_ms: 503,
            })
            .unwrap();
        store2.flush();
        assert_eq!(store2.restart_totals(None).unwrap().runtime_failure, 1);
        assert_eq!(store2.load_compaction_ceilings().unwrap().len(), 1);
        store2.shutdown();
    }

    #[test]
    fn migrates_v30_to_v31_session_events_losslessly_and_writes_new_turns_once() {
        use crate::sessions::TurnAudience;
        use crate::store::{StateStore, StoreOp};
        use cant_protocol::daemon::SessionTurn;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("cant.db");

        // Build a v30 database with legacy session_turns, session_activities, context_frames,
        // and a context_checkpoint citing an existing f-... frame ID.
        {
            let mut conn = Connection::open(&db_path).unwrap();
            configure_connection(&conn, true).unwrap();
            for (ver, sql) in [
                (1u32, MIGRATION_V1),
                (2, MIGRATION_V2),
                (3, MIGRATION_V3),
                (4, MIGRATION_V4),
                (5, MIGRATION_V5),
                (6, MIGRATION_V6),
                (7, MIGRATION_V7),
                (8, MIGRATION_V8),
                (9, MIGRATION_V9),
                (10, MIGRATION_V10),
                (11, MIGRATION_V11),
                (12, MIGRATION_V12),
                (13, MIGRATION_V13),
                (14, MIGRATION_V14),
                (15, MIGRATION_V15),
                (16, MIGRATION_V16),
                (17, MIGRATION_V17),
                (18, MIGRATION_V18),
                (19, MIGRATION_V19),
                (20, MIGRATION_V20),
                (21, MIGRATION_V21),
                (22, MIGRATION_V22),
                (23, MIGRATION_V23),
                (24, MIGRATION_V24),
            ] {
                conn.execute_batch(sql).unwrap();
                conn.pragma_update(None, "user_version", ver).unwrap();
            }
            migrate_v25_repl_checkpoints(&mut conn, Some(dir.path())).unwrap();
            migrate_v26_turn_metrics(&mut conn).unwrap();
            migrate_v27_checkpoint_telemetry(&mut conn).unwrap();
            migrate_v28_session_guest(&mut conn).unwrap();
            conn.execute_batch(MIGRATION_V29).unwrap();
            conn.pragma_update(None, "user_version", 29u32).unwrap();
            attach_and_init_local(&mut conn, Some(dir.path())).unwrap();
            migrate_v30_split_local_db(&mut conn).unwrap();
            ensure_activity_display(&mut conn).unwrap();

            conn.execute_batch(
                "INSERT INTO channels(id, kind, name, created_at, updated_at)
                     VALUES ('ch-1', 'room', 'demo', 100, 100);
                 INSERT INTO sessions(id, channel_id, driver, cwd, role, status, next_turn_seq, created_at, updated_at)
                     VALUES ('sess-1', 'ch-1', 'pi', '/workspace/demo', 'steward', 'hibernated', 2, 100, 200);
                 INSERT INTO session_turns(session_id, seq, role, text, timestamp_ms, room_reply, direct)
                     VALUES ('sess-1', 1, 'user', 'legacy user turn', 101, 1, 0),
                            ('sess-1', 2, 'assistant', 'legacy assistant turn', 102, 0, 0);
                 INSERT INTO session_activities(session_id, turn_seq, call_id, kind, summary, code_preview, output_preview, is_error, timestamp_ms, language)
                     VALUES ('sess-1', 1, 'c1', 'repl eval', 'eval ok', '(+ 1 2)', '3', 0, 101, 'janet');
                 INSERT INTO context_frames(id, session_id, channel_id, seq, kind, summary, body, byte_len, approx_tokens, pinned, refs_json, created_at_ms)
                     VALUES ('f-0123456789ab', 'sess-1', 'ch-1', 1, 'user', 'legacy user turn', 'legacy user turn', 16, 4, 1, '{\"turnSeq\":1}', 101);
                 INSERT INTO context_checkpoints(id, session_id, channel_id, brief, projected_seed, frame_refs_json, pins_json, total_approx_tokens, trigger, created_at_ms)
                     VALUES ('cp-1', 'sess-1', 'ch-1', 'brief', 'seed', '[{\"id\":\"f-0123456789ab\",\"kind\":\"user\",\"mode\":\"full\"}]', '{}', 4, 'manual', 105);",
            )
            .unwrap();
        }

        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            inline_threshold_bytes: 1024,
            ..Default::default()
        };
        let (store, notice) = StateStore::open(&cfg).expect("open migrates v30 -> v31");
        assert!(notice.is_none(), "unexpected notice: {notice:?}");

        // Existing turns, activities, and exact f-... context frames survive migration.
        let snap = store.load_sessions_snapshot().unwrap();
        assert_eq!(snap.sessions.len(), 1);
        assert_eq!(snap.sessions[0].turns.len(), 2);
        assert_eq!(snap.sessions[0].turns[0].text, "legacy user turn");
        assert_eq!(snap.sessions[0].activities.len(), 1);
        assert_eq!(snap.sessions[0].activities[0].output.as_deref(), Some("3"));
        let frame = store
            .get_context_frame("f-0123456789ab")
            .unwrap()
            .expect("legacy f-... frame preserved");
        assert!(frame.meta.pinned);
        assert_eq!(frame.body, "legacy user turn");
        assert!(store.get_context_checkpoint("cp-1").unwrap().is_some());

        // Inserting a new large turn writes ONE canonical session_events row (both turn + in_context frame).
        let big_turn = format!(
            "token cant_lease_demo_secret_1234567890 {}",
            "x".repeat(2048)
        );
        store
            .commit(StoreOp::InsertTurn {
                session_id: "sess-1".into(),
                next_turn_seq: 3,
                turn: SessionTurn {
                    seq: 3,
                    role: "user".into(),
                    text: big_turn.clone(),
                    timestamp_ms: 200,
                    metrics: None,
                },
                audience: TurnAudience::Room,
            })
            .unwrap();

        let frames = store
            .list_context_frames("sess-1", None, None, None, 20)
            .unwrap();
        assert_eq!(frames.len(), 2, "legacy frame + new unified turn frame");
        assert_eq!(frames[1].seq, 2);
        let new_frame = store.get_context_frame(&frames[1].id).unwrap().unwrap();
        assert!(
            !new_frame.body.contains("cant_lease_demo_secret_1234567890")
                && new_frame.body.contains("[redacted]"),
            "context frame view must redact lease credentials: {}",
            new_frame.body
        );
        // SessionTurn history remains lossless while sharing the single canonical event row.
        let snap2 = store.load_sessions_snapshot().unwrap();
        assert_eq!(snap2.sessions[0].turns.len(), 3);
        assert_eq!(snap2.sessions[0].turns[2].text, big_turn);
        store.shutdown();

        // Confirm old tables are gone and only 1 row exists for turn 3.
        let db = Connection::open(&db_path).unwrap();
        let old_tables: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE name IN ('session_turns', 'session_activities', 'context_frames')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(old_tables, 0);
        let turn3_rows: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM session_events WHERE session_id = 'sess-1' AND turn_seq = 3",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(turn3_rows, 1, "turn 3 must be stored in exactly one row");
    }

    #[test]
    fn corrupt_local_db_and_fts_shadow_never_quarantine_healthy_cant_db() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(notice.is_none());
        store.shutdown();
        {
            let db = Connection::open(dir.path().join("cant.db")).unwrap();
            db.execute_batch(
                "INSERT INTO channels(id, kind, name, created_at, updated_at)
                     VALUES ('ch-local-guard', 'room', 'guard', 1, 1);
                 INSERT INTO channel_messages(channel_id, seq, from_id, from_handle, body, timestamp_ms)
                     VALUES ('ch-local-guard', 1, 'tester', 'tester', 'durable cantdb payload survives localdb corruption', 2);",
            )
            .unwrap();
        }

        let local_path = dir.path().join("local.db");
        assert!(local_path.exists());

        // Case 1: corrupt local.db header bytes directly.
        fs::write(&local_path, b"not a valid sqlite database at all").unwrap();
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(
            notice.is_none(),
            "corrupt local.db must never quarantine healthy cant.db: {notice:?}"
        );
        let hits = store.search_messages("survives", 10).unwrap();
        assert_eq!(hits.len(), 1);
        store.shutdown();

        // Case 2: corrupt FTS5 shadow table in local.db (passes quick_check, fails during FTS seed).
        {
            let ldb = Connection::open(&local_path).unwrap();
            ldb.execute(
                "INSERT OR REPLACE INTO local_meta(key, value) VALUES ('fts_seeded', '0')",
                [],
            )
            .unwrap();
            ldb.execute("DELETE FROM search_fts_config", []).unwrap();
            ldb.execute(
                "INSERT INTO search_fts_data(id, block) VALUES (999999, X'deadbeef')",
                [],
            )
            .unwrap();
        }
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(
            notice.is_none(),
            "corrupt local.search_fts shadow table must never quarantine healthy cant.db: {notice:?}"
        );
        let hits = store.search_messages("survives", 10).unwrap();
        assert_eq!(hits.len(), 1);
        store.shutdown();

        // Confirm zero cant.db.corrupt.* files were ever created.
        let corrupt_files: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".corrupt."))
            .collect();
        assert!(
            corrupt_files.is_empty(),
            "unexpected quarantine files: {corrupt_files:?}"
        );
    }
}
