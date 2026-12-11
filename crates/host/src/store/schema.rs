//! SQLite schema, pragmas, migrations, and corrupt-DB quarantine for `cantd`.

use rusqlite::Connection;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub const CURRENT_SCHEMA_VERSION: u32 = 2;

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

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn configure_connection(conn: &Connection, on_disk: bool) -> Result<(), String> {
    if on_disk {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")
            .map_err(|e| format!("pragma auto_vacuum: {e}"))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| format!("pragma journal_mode: {e}"))?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(|e| format!("pragma synchronous: {e}"))?;
    }
    conn.pragma_update(None, "foreign_keys", "ON")
        .map_err(|e| format!("pragma foreign_keys: {e}"))?;
    conn.pragma_update(None, "busy_timeout", 5000i64)
        .map_err(|e| format!("pragma busy_timeout: {e}"))?;
    Ok(())
}

fn run_migrations(conn: &mut Connection) -> Result<(), String> {
    let version: u32 = conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .map_err(|e| format!("read user_version: {e}"))?;
    if version > CURRENT_SCHEMA_VERSION {
        return Err(format!(
            "cant.db schema version {version} is newer than supported v{CURRENT_SCHEMA_VERSION}"
        ));
    }
    if version < 1 {
        let tx = conn
            .transaction()
            .map_err(|e| format!("begin v1 migration: {e}"))?;
        tx.execute_batch(MIGRATION_V1)
            .map_err(|e| format!("apply v1 migration: {e}"))?;
        tx.pragma_update(None, "user_version", 1u32)
            .map_err(|e| format!("set user_version: {e}"))?;
        tx.commit()
            .map_err(|e| format!("commit v1 migration: {e}"))?;
    }
    if version < 2 {
        let tx = conn
            .transaction()
            .map_err(|e| format!("begin v2 migration: {e}"))?;
        tx.execute_batch(MIGRATION_V2)
            .map_err(|e| format!("apply v2 migration: {e}"))?;
        tx.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
            .map_err(|e| format!("set user_version: {e}"))?;
        tx.commit()
            .map_err(|e| format!("commit v2 migration: {e}"))?;
    }
    Ok(())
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
}

pub fn open_in_memory() -> Result<Connection, String> {
    let mut conn = Connection::open_in_memory().map_err(|e| format!("open in-memory db: {e}"))?;
    configure_connection(&conn, false)?;
    run_migrations(&mut conn)?;
    Ok(conn)
}

pub fn open_or_recover_disk(path: &Path) -> Result<(Connection, Option<String>), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("create data dir {}: {e}", parent.display()))?;
    }
    let try_open = || -> Result<Connection, String> {
        let mut conn =
            Connection::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
        configure_connection(&conn, true)?;
        let check: String = conn
            .pragma_query_value(None, "quick_check", |r| r.get(0))
            .map_err(|e| format!("quick_check: {e}"))?;
        if check != "ok" {
            return Err(format!("sqlite quick_check failed: {check}"));
        }
        run_migrations(&mut conn)?;
        Ok(conn)
    };

    match try_open() {
        Ok(conn) => Ok((conn, None)),
        Err(first_err) if path.exists() => {
            quarantine_corrupt_db(path);
            let conn = try_open().map_err(|e| {
                format!("recovered db open failed ({e}) after initial error: {first_err}")
            })?;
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
