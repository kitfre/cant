//! Bounded retention, TTL expiration, budget eviction, orphan sweeping, and SQLite maintenance.

use super::blobs::{dir_size_bytes, BlobStore};
use super::janet::{self, sidecar, EvictionCandidate, Registry, SWITCH_PROTECTED};
use crate::config::PersistenceConfig;
pub use cant_protocol::daemon::{
    DriverSessionStorageStats, ReplCheckpointEntry, ReplCheckpointStats,
    StorageGcReport as GcReport, StorageStatusSummary as StorageStats,
};
use rusqlite::{params, Connection};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::time::UNIX_EPOCH;

const MS_PER_HOUR: u64 = 60 * 60 * 1000;
const MS_PER_DAY: u64 = 24 * MS_PER_HOUR;
/// Safety window (1h) before sweeping unreferenced files on disk so concurrent
/// startup or off-actor checkpoint writes are never raced.
const ORPHAN_FILE_GRACE_MS: u64 = MS_PER_HOUR;
/// Maximum freelist pages reclaimed per periodic background GC tick (8192 * 4 KiB = 32 MiB).
pub(super) const PERIODIC_VACUUM_MAX_PAGES: u64 = 8192;
/// Max bytes retained in `session_activities.output_preview` for pruned stopped sessions.
const STOPPED_PREVIEW_MAX_BYTES: usize = 1024;

fn db_files_size(db_path: Option<&Path>) -> u64 {
    let Some(path) = db_path else {
        return 0;
    };
    let base_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("cant.db");
    let mut total = 0u64;
    for suffix in ["", "-wal", "-shm"] {
        let p = if suffix.is_empty() {
            path.to_path_buf()
        } else {
            path.with_file_name(format!("{base_name}{suffix}"))
        };
        if let Ok(meta) = fs::metadata(&p) {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

fn db_freelist_metrics(conn: &Connection, db_path: Option<&Path>) -> (u64, u64) {
    if db_path.is_none() {
        return (0, 0);
    }
    let page_size: u64 = conn
        .pragma_query_value(None, "page_size", |r| r.get::<_, i64>(0))
        .unwrap_or(0)
        .max(0) as u64;
    let freelist_count: u64 = conn
        .pragma_query_value(None, "freelist_count", |r| r.get::<_, i64>(0))
        .unwrap_or(0)
        .max(0) as u64;
    (page_size, freelist_count)
}

fn file_mtime_ms(meta: &fs::Metadata) -> Option<u64> {
    meta.modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis() as u64)
}

struct PiSessionInfo {
    id: String,
    status: String,
    explicit_file: Option<String>,
}

/// Non-following symlink guard on `<driver_sessions_dir>` and `<driver_sessions_dir>/pi`.
fn verified_pi_dir(driver_sessions_dir: Option<&Path>) -> Option<std::path::PathBuf> {
    let dir = driver_sessions_dir?;
    if !fs::symlink_metadata(dir).ok()?.is_dir() {
        return None;
    }
    let pi_dir = dir.join("pi");
    if !fs::symlink_metadata(&pi_dir).ok()?.is_dir() {
        return None;
    }
    Some(pi_dir)
}

fn load_all_sessions_for_pi(conn: &Connection) -> Vec<PiSessionInfo> {
    let mut out = Vec::new();
    let Ok(mut stmt) = conn.prepare(
        "SELECT id, status, json_extract(driver_handle_json, '$.piSessionFile') FROM sessions",
    ) else {
        return out;
    };
    let Ok(rows) = stmt.query_map([], |r| {
        Ok(PiSessionInfo {
            id: r.get::<_, String>(0)?,
            status: r.get::<_, String>(1)?,
            explicit_file: r.get::<_, Option<String>>(2)?,
        })
    }) else {
        return out;
    };
    out.extend(rows.flatten());
    out
}

/// Resolve the owning session for a `.jsonl` file across ALL rows in `sessions`:
/// 1) Explicit `driver_handle_json.piSessionFile` match,
/// 2) Exact `<sid>.jsonl` stem match,
/// 3) Longest `<sid>-` prefix match (preventing session `foo` from claiming `foo-bar.jsonl`).
fn resolve_pi_file_owner<'a>(
    name: &str,
    path: &Path,
    sessions: &'a [PiSessionInfo],
) -> Option<&'a PiSessionInfo> {
    let stem = name.strip_suffix(".jsonl")?;
    if let Some(exact_handle) = sessions.iter().find(|s| {
        s.explicit_file.as_deref().is_some_and(|p| {
            let hp = Path::new(p);
            hp == path || hp.file_name().and_then(|f| f.to_str()) == Some(name)
        })
    }) {
        return Some(exact_handle);
    }
    if let Some(exact_stem) = sessions.iter().find(|s| s.id == stem) {
        return Some(exact_stem);
    }
    sessions
        .iter()
        .filter(|s| {
            stem.len() > s.id.len()
                && stem.starts_with(s.id.as_str())
                && stem.as_bytes()[s.id.len()] == b'-'
        })
        .max_by_key(|s| s.id.len())
}

fn compute_repl_checkpoint_stats(
    conn: &Connection,
    cfg: &PersistenceConfig,
    janet: Option<&Registry>,
) -> Result<ReplCheckpointStats, String> {
    let mut stats = ReplCheckpointStats {
        max_bytes: cfg.repl_snapshots_max_bytes(),
        ..Default::default()
    };
    let mut stmt = conn
        .prepare(&format!(
            "SELECT rc.language, rc.sid, rc.cwd, rc.owner, rc.home, rc.raw_bytes,
                    rc.compressed_bytes, rc.last_used_at_ms, s.status,
                    COALESCE(ch_home.pinned, 0) OR {SWITCH_PROTECTED},
                    COALESCE(ch_sess.pinned, 0),
                    EXISTS(
                        SELECT 1 FROM pool_slots ps
                        WHERE rc.slot IS NOT NULL
                          AND rc.lease IS NOT NULL
                          AND ps.slot_id = rc.slot
                          AND ps.version = rc.lease
                          AND json_extract(ps.record_json, '$.state.kind') = 'leased'
                    )
             FROM repl_checkpoints rc
             LEFT JOIN sessions s ON s.id = rc.owner
             LEFT JOIN channels ch_home ON ch_home.id = rc.home
             LEFT JOIN channels ch_sess ON ch_sess.id = s.channel_id
             WHERE rc.phase = 'clean'",
        ))
        .map_err(|e| format!("prepare repl checkpoint stats: {e}"))?;
    struct CkptStatRow {
        language: String,
        sid: String,
        cwd: String,
        owner: Option<String>,
        home: Option<String>,
        raw_bytes: u64,
        compressed_bytes: u64,
        last_used_at_ms: u64,
        status: Option<String>,
        home_pinned: i64,
        sess_pinned: i64,
        active_lease: i64,
    }
    let rows = stmt
        .query_map([], |r| {
            Ok(CkptStatRow {
                language: r.get(0)?,
                sid: r.get(1)?,
                cwd: r.get(2)?,
                owner: r.get(3)?,
                home: r.get(4)?,
                raw_bytes: r.get::<_, i64>(5)?.max(0) as u64,
                compressed_bytes: r.get::<_, i64>(6)?.max(0) as u64,
                last_used_at_ms: r.get::<_, i64>(7)?.max(0) as u64,
                status: r.get(8)?,
                home_pinned: r.get(9)?,
                sess_pinned: r.get(10)?,
                active_lease: r.get(11)?,
            })
        })
        .map_err(|e| format!("query repl checkpoint stats: {e}"))?;

    let mut entries: Vec<ReplCheckpointEntry> = Vec::new();
    for row in rows.flatten() {
        let live_scope = janet.is_some_and(|r| {
            r.has_live_scope_for(&row.language, &row.sid, &row.cwd, row.home.as_deref())
        });
        let tier = if row.home_pinned != 0
            || row.sess_pinned != 0
            || row.active_lease != 0
            || live_scope
            || matches!(
                row.status.as_deref(),
                Some("starting" | "running" | "idle" | "waiting_permission" | "interrupted")
            ) {
            stats.active_count += 1;
            "active"
        } else if row.owner.is_some() && row.status.as_deref() == Some("hibernated") {
            stats.hibernated_count += 1;
            "hibernated"
        } else if row.owner.is_some() {
            stats.stopped_count += 1;
            "stopped"
        } else {
            stats.standalone_count += 1;
            "standalone"
        };
        stats.raw_bytes = stats.raw_bytes.saturating_add(row.raw_bytes);
        stats.compressed_bytes = stats.compressed_bytes.saturating_add(row.compressed_bytes);
        entries.push(ReplCheckpointEntry {
            language: janet::logical_language(&row.language).into(),
            sid: row.sid,
            tier: tier.into(),
            raw_bytes: row.raw_bytes,
            compressed_bytes: row.compressed_bytes,
            last_used_at_ms: row.last_used_at_ms,
        });
    }
    entries.sort_by(|a, b| {
        b.compressed_bytes
            .cmp(&a.compressed_bytes)
            .then_with(|| b.raw_bytes.cmp(&a.raw_bytes))
            .then_with(|| b.last_used_at_ms.cmp(&a.last_used_at_ms))
            .then_with(|| a.sid.cmp(&b.sid))
    });
    entries.truncate(5);
    stats.top_largest = entries;
    Ok(stats)
}

fn compute_driver_session_stats(
    conn: &Connection,
    driver_sessions_dir: Option<&Path>,
) -> DriverSessionStorageStats {
    let mut stats = DriverSessionStorageStats::default();
    let Some(pi_dir) = verified_pi_dir(driver_sessions_dir) else {
        return stats;
    };
    let Ok(entries) = fs::read_dir(&pi_dir) else {
        return stats;
    };
    let sessions = load_all_sessions_for_pi(conn);
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.ends_with(".jsonl") {
            continue;
        }
        let sz = meta.len();
        match resolve_pi_file_owner(name, &path, &sessions) {
            Some(owner) if matches!(owner.status.as_str(), "stopped" | "error") => {
                stats.stopped_files += 1;
                stats.stopped_bytes = stats.stopped_bytes.saturating_add(sz);
            }
            Some(_) => {
                stats.active_files += 1;
                stats.active_bytes = stats.active_bytes.saturating_add(sz);
            }
            None => {
                stats.orphan_files += 1;
                stats.orphan_bytes = stats.orphan_bytes.saturating_add(sz);
            }
        }
    }
    stats
}

fn compute_stats_base(
    conn: &Connection,
    db_path: Option<&Path>,
    blobs_dir: Option<&Path>,
    checkpoints_dir: Option<&Path>,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    janet: Option<&Registry>,
) -> Result<StorageStats, String> {
    let db_bytes = db_files_size(db_path);
    let (page_size, freelist_count) = db_freelist_metrics(conn, db_path);
    let db_freelist_bytes = freelist_count.saturating_mul(page_size);
    let db_live_bytes = db_bytes.saturating_sub(db_freelist_bytes);
    let blobs_bytes = blobs_dir.map(dir_size_bytes).unwrap_or(0);
    let checkpoints_bytes = checkpoints_dir.map(dir_size_bytes).unwrap_or(0);
    let driver_sessions_bytes = driver_sessions_dir.map(dir_size_bytes).unwrap_or(0);
    let total_bytes = db_bytes
        .saturating_add(blobs_bytes)
        .saturating_add(checkpoints_bytes)
        .saturating_add(driver_sessions_bytes);

    let q = |sql: &str| -> Result<u64, String> {
        conn.query_row(sql, [], |r| r.get::<_, i64>(0))
            .map(|n| n.max(0) as u64)
            .map_err(|e| format!("stats query `{sql}`: {e}"))
    };

    Ok(StorageStats {
        enabled: db_path.is_some(),
        data_dir: db_path
            .and_then(|p| p.parent())
            .map(|p| p.to_string_lossy().into_owned()),
        db_bytes,
        db_live_bytes,
        db_freelist_bytes,
        blobs_bytes,
        checkpoints_bytes,
        driver_sessions_bytes,
        total_bytes,
        max_total_bytes: cfg.max_total_bytes(),
        channel_count: q("SELECT COUNT(*) FROM channels")?,
        open_channel_count: q("SELECT COUNT(*) FROM channels WHERE closed = 0")?,
        closed_channel_count: q("SELECT COUNT(*) FROM channels WHERE closed = 1")?,
        pinned_channel_count: q("SELECT COUNT(*) FROM channels WHERE pinned = 1")?,
        message_count: q("SELECT COUNT(*) FROM channel_messages")?,
        session_count: q("SELECT COUNT(*) FROM sessions")?,
        blob_count: q("SELECT COUNT(*) FROM blobs")?,
        repl_checkpoints: compute_repl_checkpoint_stats(conn, cfg, janet)?,
        driver_sessions: compute_driver_session_stats(conn, driver_sessions_dir),
        reclaimable_bytes: 0,
        repl_restarts: super::restarts::totals(conn, None)
            .map_err(|e| format!("restart totals: {e}"))?,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn compute_stats(
    conn: &Connection,
    db_path: Option<&Path>,
    blobs: &BlobStore,
    checkpoints_dir: Option<&Path>,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    janet: Option<&Registry>,
    now_ms: u64,
) -> Result<StorageStats, String> {
    let mut stats = compute_stats_base(
        conn,
        db_path,
        blobs.blobs_dir(),
        checkpoints_dir,
        driver_sessions_dir,
        cfg,
        janet,
    )?;
    if let Ok(dry) = run_gc_inner(
        conn,
        db_path,
        blobs,
        checkpoints_dir,
        driver_sessions_dir,
        cfg,
        janet,
        GcOptions {
            now_ms,
            dry_run: true,
            include_ephemeral: true,
            full_vacuum: true,
        },
    ) {
        stats.reclaimable_bytes = dry.freed_bytes;
    }
    Ok(stats)
}

fn collect_referenced_hashes(conn: &Connection) -> Result<HashSet<String>, String> {
    let mut out = HashSet::new();
    let queries = [
        "SELECT body_blob_hash FROM channel_messages WHERE body_blob_hash IS NOT NULL",
        "SELECT value_blob_hash FROM room_env_bindings WHERE value_blob_hash IS NOT NULL",
        "SELECT text_blob_hash FROM session_turns WHERE text_blob_hash IS NOT NULL",
        "SELECT output_blob_hash FROM session_activities WHERE output_blob_hash IS NOT NULL",
        "SELECT body_blob_hash FROM context_frames WHERE body_blob_hash IS NOT NULL",
    ];
    for sql in queries {
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| format!("prepare {sql}: {e}"))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| format!("query {sql}: {e}"))?;
        for row in rows.flatten() {
            out.insert(row);
        }
    }
    Ok(out)
}

/// Count reference counts per blob hash so dry-run can accurately predict which
/// blobs become unreferenced after removing a specific set of references.
fn collect_blob_ref_counts(conn: &Connection) -> Result<HashMap<String, usize>, String> {
    let mut counts: HashMap<String, usize> = HashMap::new();
    let queries = [
        "SELECT body_blob_hash FROM channel_messages WHERE body_blob_hash IS NOT NULL",
        "SELECT value_blob_hash FROM room_env_bindings WHERE value_blob_hash IS NOT NULL",
        "SELECT text_blob_hash FROM session_turns WHERE text_blob_hash IS NOT NULL",
        "SELECT output_blob_hash FROM session_activities WHERE output_blob_hash IS NOT NULL",
        "SELECT body_blob_hash FROM context_frames WHERE body_blob_hash IS NOT NULL",
    ];
    for sql in queries {
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| format!("prepare {sql}: {e}"))?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| format!("query {sql}: {e}"))?;
        for row in rows.flatten() {
            *counts.entry(row).or_insert(0) += 1;
        }
    }
    Ok(counts)
}

/// Resolve the exact Pi `.jsonl` files owned by `target_sids` across ALL known sessions
/// (so session `foo` can never match active/pinned session `foo-bar.jsonl`). Does NOT unlink.
fn resolve_pi_files_for_sids(
    conn: &Connection,
    driver_sessions_dir: Option<&Path>,
    target_sids: &HashSet<String>,
) -> Vec<(std::path::PathBuf, u64)> {
    if target_sids.is_empty() {
        return Vec::new();
    }
    let Some(pi_dir) = verified_pi_dir(driver_sessions_dir) else {
        return Vec::new();
    };
    let Ok(entries) = fs::read_dir(&pi_dir) else {
        return Vec::new();
    };
    let all_sessions = load_all_sessions_for_pi(conn);
    let mut matched = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.ends_with(".jsonl") {
            continue;
        }
        if let Some(owner) = resolve_pi_file_owner(name, &path, &all_sessions) {
            if target_sids.contains(&owner.id) {
                matched.push((path, meta.len()));
            }
        }
    }
    matched
}

fn resolve_pi_files_for_channel(
    conn: &Connection,
    driver_sessions_dir: Option<&Path>,
    channel_id: &str,
) -> Vec<(std::path::PathBuf, u64)> {
    let Ok(mut stmt) = conn.prepare("SELECT id FROM sessions WHERE channel_id = ?1") else {
        return Vec::new();
    };
    let Ok(rows) = stmt.query_map(params![channel_id], |r| r.get::<_, String>(0)) else {
        return Vec::new();
    };
    let sids: HashSet<String> = rows.flatten().collect();
    resolve_pi_files_for_sids(conn, driver_sessions_dir, &sids)
}

fn unlink_pi_files(files: &[(std::path::PathBuf, u64)], dry_run: bool) -> (usize, u64) {
    let mut count = 0usize;
    let mut freed = 0u64;
    for (path, sz) in files {
        if dry_run
            || (fs::symlink_metadata(path).is_ok_and(|m| m.is_file())
                && fs::remove_file(path).is_ok())
        {
            count += 1;
            freed = freed.saturating_add(*sz);
        }
    }
    (count, freed)
}

fn estimate_channel_blob_bytes(conn: &Connection, channel_id: &str) -> u64 {
    conn.query_row(
        "SELECT COALESCE(SUM(b.compressed_bytes), 0)
         FROM blobs b
         WHERE b.hash IN (
             SELECT body_blob_hash FROM channel_messages WHERE channel_id = ?1 AND body_blob_hash IS NOT NULL
             UNION
             SELECT value_blob_hash FROM room_env_bindings WHERE channel_id = ?1 AND value_blob_hash IS NOT NULL
             UNION
             SELECT t.text_blob_hash FROM session_turns t JOIN sessions s ON s.id = t.session_id
              WHERE s.channel_id = ?1 AND t.text_blob_hash IS NOT NULL
             UNION
             SELECT a.output_blob_hash FROM session_activities a JOIN sessions s ON s.id = a.session_id
              WHERE s.channel_id = ?1 AND a.output_blob_hash IS NOT NULL
             UNION
             SELECT f.body_blob_hash FROM context_frames f JOIN sessions s ON s.id = f.session_id
              WHERE s.channel_id = ?1 AND f.body_blob_hash IS NOT NULL
         )",
        params![channel_id],
        |r| r.get::<_, i64>(0),
    )
    .unwrap_or(0)
    .max(0) as u64
}

fn checkpoint_sidecar_size(checkpoints_dir: Option<&Path>, blob_id: &str, fallback: u64) -> u64 {
    let Some(dir) = checkpoints_dir else {
        return fallback;
    };
    let Some(path) = sidecar::blob_path(dir, blob_id) else {
        return fallback;
    };
    fs::symlink_metadata(&path)
        .ok()
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .unwrap_or(fallback)
}

fn collect_channel_checkpoint_blobs(
    conn: &Connection,
    channel_id: &str,
) -> Result<Vec<(String, u64)>, String> {
    let mut stmt = conn
        .prepare(
            "SELECT blob_id, compressed_bytes FROM repl_checkpoints
             WHERE blob_id IS NOT NULL
               AND (home = ?1 OR owner IN (SELECT id FROM sessions WHERE channel_id = ?1))",
        )
        .map_err(|e| format!("query channel checkpoints: {e}"))?;
    let rows = stmt
        .query_map(params![channel_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?.max(0) as u64))
        })
        .map_err(|e| format!("map channel checkpoints: {e}"))?;
    Ok(rows.flatten().collect())
}

pub(super) fn delete_channel_and_fts(
    conn: &Connection,
    channel_id: &str,
) -> Result<Vec<String>, String> {
    // Revoke before the session and channel rows (and their FK cascades) disappear.
    super::janet::revoke_admissions(
        conn,
        "home = ?1 OR owner IN (SELECT id FROM sessions WHERE channel_id = ?1)",
        params![channel_id],
    )?;
    let blobs: Vec<String> = collect_channel_checkpoint_blobs(conn, channel_id)?
        .into_iter()
        .map(|(b, _)| b)
        .collect();
    conn.execute(
        "DELETE FROM search_fts WHERE rowid IN (SELECT rowid FROM channel_messages WHERE channel_id = ?1)",
        params![channel_id],
    )
    .map_err(|e| format!("delete channel search entries: {e}"))?;
    conn.execute(
        "DELETE FROM sessions WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete channel sessions: {e}"))?;
    conn.execute("DELETE FROM channels WHERE id = ?1", params![channel_id])
        .map_err(|e| format!("delete channel: {e}"))?;
    Ok(blobs)
}

// Recovery keys are aggregates, so a child FK cannot express this cascade.
// Rewrite only affected lists, retaining other owners' interrupted children.
pub(super) fn prune_recovery_child(
    conn: &Connection,
    sid: &str,
    room: Option<&str>,
) -> Result<(), String> {
    conn.execute(
        "UPDATE coordination SET payload=json_set(payload, '$.Recovered.children',
            (SELECT json_group_array(json(value)) FROM json_each(payload, '$.Recovered.children')
             WHERE json_extract(value,'$.id') != ?1 AND json_extract(value,'$.parent') != ?1))
         WHERE cause LIKE 'recovery:%' AND (?2 IS NULL OR channel_id=?2)
         AND EXISTS (SELECT 1 FROM json_each(payload, '$.Recovered.children')
            WHERE json_extract(value,'$.id')=?1 OR json_extract(value,'$.parent')=?1)",
        params![sid, room],
    )
    .map_err(|e| format!("prune recovery: {e}"))?;
    conn.execute(
        "DELETE FROM coordination WHERE cause LIKE 'recovery:%'
         AND json_array_length(payload,'$.Recovered.children')=0",
        [],
    )
    .map_err(|e| e.to_string())?;
    Ok(())
}

pub(super) fn reset_session_tx(
    conn: &Connection,
    session_id: &str,
    status: &str,
    updated_at: u64,
) -> Result<Vec<String>, String> {
    let revoked_blobs = super::revoke_workspaces(conn, "owner = ?1", params![session_id])?;
    prune_recovery_child(conn, session_id, None)?;
    conn.execute(
        "DELETE FROM coordination WHERE recipient = ?1 OR child_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("reset coordination: {e}"))?;
    conn.execute(
        "DELETE FROM room_env_watches WHERE watcher_session_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("reset watches: {e}"))?;
    conn.execute(
        "DELETE FROM session_turns WHERE session_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("delete session turns: {e}"))?;
    conn.execute(
        "DELETE FROM session_activities WHERE session_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("delete session activities: {e}"))?;
    conn.execute(
        "DELETE FROM conversation_imports WHERE session_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("delete session import record: {e}"))?;
    conn.execute(
        "DELETE FROM context_frames WHERE session_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("delete session context frames: {e}"))?;
    conn.execute(
        "DELETE FROM context_checkpoints WHERE session_id = ?1",
        params![session_id],
    )
    .map_err(|e| format!("delete session context checkpoints: {e}"))?;
    conn.execute(
        "UPDATE sessions SET
            status = ?2,
            driver_handle_json = NULL,
            context_usage_json = NULL,
            active_checkpoint_id = NULL,
            checkpoint_seed_pending = 0,
            pending_rotation_cp_id = NULL,
            in_flight_turn_seq = NULL,
            interrupted_turn_seq = NULL,
            recovery_attempted_seq = NULL,
            resume_mode = NULL,
            last_error = NULL,
            next_turn_seq = 0,
            updated_at = ?3
         WHERE id = ?1",
        params![session_id, status, updated_at as i64],
    )
    .map_err(|e| format!("reset session row: {e}"))?;
    Ok(revoked_blobs)
}

pub(super) fn reset_channel_tx(
    conn: &Connection,
    channel: &super::ChannelRow,
    retained: Option<&super::RoomBindingRevision>,
    pruned_session_ids: &[String],
    reset_session_ids: &[String],
    reset_status: &str,
) -> Result<Vec<String>, String> {
    let channel_id = &channel.id;
    // Retaining a Board binding never retains guest state, including cold aliases.
    let mut revoked_blobs = super::revoke_workspaces(conn, "home = ?1", params![channel_id])?;
    conn.execute(
        "DELETE FROM search_fts WHERE rowid IN (SELECT rowid FROM channel_messages WHERE channel_id = ?1)",
        params![channel_id],
    )
    .map_err(|e| format!("delete channel search entries: {e}"))?;
    conn.execute(
        "DELETE FROM channel_messages WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete channel messages: {e}"))?;
    // IS NOT also matches every non-null key on a full reset (NULL parameter).
    super::revoke_all(
        conn,
        "room_env_bindings WHERE channel_id = ?1 AND key IS NOT ?2",
        params![channel_id, retained.map(|pin| pin.key.as_str())],
    )?;
    if let Some(pin) = retained {
        let rows = conn
            .execute(
                "UPDATE room_env_bindings SET rev = ?1
                 WHERE channel_id = ?2 AND key = ?3 AND rev = ?4",
                params![channel.env_rev, channel_id, pin.key, pin.revision],
            )
            .map_err(|e| format!("retain room env binding: {e}"))?;
        super::require_one(rows, "retain room env binding")?;
    }
    conn.execute(
        "DELETE FROM room_env_changes WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete room env changes: {e}"))?;
    conn.execute(
        "DELETE FROM coordination WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("reset coordination: {e}"))?;
    conn.execute(
        "DELETE FROM room_env_watches WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete room env watches: {e}"))?;
    conn.execute(
        "DELETE FROM room_documents WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete room documents: {e}"))?;
    conn.execute(
        "DELETE FROM conversation_imports WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete channel imports: {e}"))?;
    for sid in pruned_session_ids {
        revoked_blobs.extend(super::revoke_workspaces(conn, "owner = ?1", params![sid])?);
        conn.execute("DELETE FROM sessions WHERE id = ?1", params![sid])
            .map_err(|e| format!("delete pruned session {sid}: {e}"))?;
    }
    for sid in reset_session_ids {
        revoked_blobs.extend(reset_session_tx(
            conn,
            sid,
            reset_status,
            channel.updated_at,
        )?);
    }
    Ok(revoked_blobs)
}

fn sweep_unreferenced_blobs_with_dropped(
    conn: &Connection,
    blobs: &BlobStore,
    dropped_refs: &HashMap<String, usize>,
    dry_run: bool,
) -> Result<(usize, u64), String> {
    let live: HashSet<String> = if dry_run && !dropped_refs.is_empty() {
        let mut counts = collect_blob_ref_counts(conn)?;
        for (hash, drop_n) in dropped_refs {
            if let Some(c) = counts.get_mut(hash) {
                *c = c.saturating_sub(*drop_n);
            }
        }
        counts
            .into_iter()
            .filter_map(|(h, c)| (c > 0).then_some(h))
            .collect()
    } else {
        collect_referenced_hashes(conn)?
    };
    let mut stmt = conn
        .prepare("SELECT hash, compressed_bytes FROM blobs")
        .map_err(|e| format!("prepare blobs sweep: {e}"))?;
    let rows: Vec<(String, u64)> = stmt
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?.max(0) as u64))
        })
        .map_err(|e| format!("query blobs sweep: {e}"))?
        .flatten()
        .collect();
    drop(stmt);

    let mut removed = 0usize;
    let mut freed = 0u64;
    for (hash, comp_bytes) in rows {
        if !live.contains(&hash) {
            removed += 1;
            if dry_run {
                freed = freed.saturating_add(comp_bytes);
            } else {
                let actual = blobs.delete_blob(&hash);
                freed = freed.saturating_add(actual.max(comp_bytes));
                let _ = conn.execute("DELETE FROM blobs WHERE hash = ?1", params![hash]);
            }
        }
    }
    let (orphan_files, orphan_bytes) = blobs.sweep_orphans(&live, dry_run);
    Ok((removed + orphan_files, freed.saturating_add(orphan_bytes)))
}

fn sweep_orphan_pi_files(
    conn: &Connection,
    driver_sessions_dir: Option<&Path>,
    now_ms: u64,
    dry_run: bool,
) -> (usize, u64) {
    let Some(pi_dir) = verified_pi_dir(driver_sessions_dir) else {
        return (0, 0);
    };
    let Ok(entries) = fs::read_dir(&pi_dir) else {
        return (0, 0);
    };
    let sessions = load_all_sessions_for_pi(conn);
    let mut removed = 0usize;
    let mut freed = 0u64;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        // Never follow symlinks; only remove regular files.
        if !meta.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !name.ends_with(".jsonl") {
            continue;
        }
        if resolve_pi_file_owner(name, &path, &sessions).is_some() {
            continue;
        }
        let Some(mtime_ms) = file_mtime_ms(&meta) else {
            continue;
        };
        if mtime_ms.saturating_add(ORPHAN_FILE_GRACE_MS) > now_ms {
            continue;
        }
        let sz = meta.len();
        if dry_run || fs::remove_file(&path).is_ok() {
            removed += 1;
            freed = freed.saturating_add(sz);
        }
    }
    (removed, freed)
}

fn sweep_orphan_checkpoint_files(
    conn: &Connection,
    checkpoints_dir: Option<&Path>,
    already_counted_blobs: &HashSet<String>,
    now_ms: u64,
    dry_run: bool,
) -> (usize, u64) {
    let Some(dir) = checkpoints_dir else {
        return (0, 0);
    };
    let Ok(dir_meta) = fs::symlink_metadata(dir) else {
        return (0, 0);
    };
    if !dir_meta.is_dir() {
        return (0, 0);
    }

    let mut referenced: HashSet<String> = HashSet::new();
    if let Ok(mut stmt) =
        conn.prepare("SELECT blob_id FROM repl_checkpoints WHERE blob_id IS NOT NULL")
    {
        if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
            referenced.extend(rows.flatten());
        }
    }

    let mut removed = 0usize;
    let mut freed = 0u64;
    let mut visit_file = |path: &Path| {
        let Ok(meta) = fs::symlink_metadata(path) else {
            return;
        };
        if !meta.is_file() {
            return;
        }
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            return;
        };
        let is_orphan = if let Some(blob_id) = fname.strip_suffix(".ckpt.zst") {
            !referenced.contains(blob_id) && !already_counted_blobs.contains(blob_id)
        } else {
            fname.contains(".ckpt.zst.tmp.") || fname.ends_with(".tmp")
        };
        if !is_orphan {
            return;
        }
        let Some(mtime_ms) = file_mtime_ms(&meta) else {
            return;
        };
        if mtime_ms.saturating_add(ORPHAN_FILE_GRACE_MS) > now_ms {
            return;
        }
        let sz = meta.len();
        if dry_run || fs::remove_file(path).is_ok() {
            removed += 1;
            freed = freed.saturating_add(sz);
        }
    };

    let Ok(entries) = fs::read_dir(dir) else {
        return (0, 0);
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_dir() {
            if let Ok(sub) = fs::read_dir(&path) {
                for child in sub.flatten() {
                    visit_file(&child.path());
                }
            }
        } else if meta.is_file() {
            visit_file(&path);
        }
    }
    (removed, freed)
}

fn truncate_preview_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    const SUFFIX: &str = "\n… [pruned]";
    let keep = max_bytes.saturating_sub(SUFFIX.len());
    let mut end = keep.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{SUFFIX}", &s[..end])
}

// Unlike an explicit delete, GC runs outside an enclosing transaction.
fn evict_channel(conn: &Connection, id: &str) -> Result<Vec<String>, String> {
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    let blobs = delete_channel_and_fts(&tx, id)?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(blobs)
}

#[derive(Debug, Clone, Copy)]
pub struct GcOptions {
    pub now_ms: u64,
    pub dry_run: bool,
    pub include_ephemeral: bool,
    pub full_vacuum: bool,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn run_gc_with_options(
    conn: &mut Connection,
    db_path: Option<&Path>,
    blobs: &BlobStore,
    checkpoints_dir: Option<&Path>,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    janet: Option<&Registry>,
    opts: GcOptions,
) -> Result<GcReport, String> {
    run_gc_inner(
        conn,
        db_path,
        blobs,
        checkpoints_dir,
        driver_sessions_dir,
        cfg,
        janet,
        opts,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_gc_inner(
    conn: &Connection,
    db_path: Option<&Path>,
    blobs: &BlobStore,
    checkpoints_dir: Option<&Path>,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    janet: Option<&Registry>,
    opts: GcOptions,
) -> Result<GcReport, String> {
    let GcOptions {
        now_ms,
        dry_run,
        include_ephemeral,
        full_vacuum,
    } = opts;
    let mut report = GcReport {
        dry_run,
        ..Default::default()
    };
    let mut dry_dropped_blob_refs: HashMap<String, usize> = HashMap::new();
    let mut dry_counted_ckpt_blobs: HashSet<String> = HashSet::new();
    let mut dry_counted_act_ids: HashSet<i64> = HashSet::new();

    // 1) Expire cold tool/REPL & turn output blobs older than `blob_ttl_days` (skip pinned rooms).
    if cfg.blob_ttl_days > 0 {
        let cutoff =
            now_ms.saturating_sub((cfg.blob_ttl_days as u64).saturating_mul(MS_PER_DAY)) as i64;
        let expired_act: Vec<(i64, String)> = {
            let mut stmt = conn
                .prepare(
                    "SELECT a.id, a.output_blob_hash FROM session_activities a
                     JOIN sessions s ON s.id = a.session_id
                     LEFT JOIN channels c ON c.id = s.channel_id
                     WHERE a.output_blob_hash IS NOT NULL
                       AND a.timestamp_ms < ?1
                       AND COALESCE(c.pinned, 0) = 0",
                )
                .map_err(|e| format!("prepare expired act blobs: {e}"))?;
            let out = stmt
                .query_map(params![cutoff], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|e| format!("query expired act blobs: {e}"))?
                .flatten()
                .collect();
            out
        };
        let expired_turns: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT t.text_blob_hash FROM session_turns t
                     JOIN sessions s ON s.id = t.session_id
                     LEFT JOIN channels c ON c.id = s.channel_id
                     WHERE t.text_blob_hash IS NOT NULL
                       AND t.seq IS NOT s.interrupted_turn_seq AND t.seq IS NOT s.in_flight_turn_seq
                       AND t.timestamp_ms < ?1
                       AND COALESCE(c.pinned, 0) = 0",
                )
                .map_err(|e| format!("prepare expired turn blobs: {e}"))?;
            let out = stmt
                .query_map(params![cutoff], |r| r.get::<_, String>(0))
                .map_err(|e| format!("query expired turn blobs: {e}"))?
                .flatten()
                .collect();
            out
        };
        report.expired_blobs = expired_act.len() + expired_turns.len();
        if dry_run {
            for (act_id, h) in expired_act {
                dry_counted_act_ids.insert(act_id);
                *dry_dropped_blob_refs.entry(h).or_insert(0) += 1;
            }
            for h in expired_turns {
                *dry_dropped_blob_refs.entry(h).or_insert(0) += 1;
            }
        } else if report.expired_blobs > 0 {
            let _ = conn.execute(
                "UPDATE session_activities SET output_blob_hash = NULL
                 WHERE id IN (
                     SELECT a.id FROM session_activities a
                     JOIN sessions s ON s.id = a.session_id
                     LEFT JOIN channels c ON c.id = s.channel_id
                     WHERE a.output_blob_hash IS NOT NULL
                       AND a.timestamp_ms < ?1
                       AND COALESCE(c.pinned, 0) = 0
                 )",
                params![cutoff],
            );
            let _ = conn.execute(
                "UPDATE session_turns SET text_blob_hash = NULL
                 WHERE rowid IN (
                     SELECT t.rowid FROM session_turns t
                     JOIN sessions s ON s.id = t.session_id
                     LEFT JOIN channels c ON c.id = s.channel_id
                     WHERE t.text_blob_hash IS NOT NULL
                       AND t.seq IS NOT s.interrupted_turn_seq AND t.seq IS NOT s.in_flight_turn_seq
                       AND t.timestamp_ms < ?1
                       AND COALESCE(c.pinned, 0) = 0
                 )",
                params![cutoff],
            );
        }
    }

    let mut dry_evicted_channels: HashSet<String> = HashSet::new();

    // 2) Expire unpinned closed rooms older than `closed_room_ttl_days` (0 = keep forever).
    if cfg.closed_room_ttl_days > 0 {
        let cutoff = now_ms
            .saturating_sub((cfg.closed_room_ttl_days as u64).saturating_mul(MS_PER_DAY))
            as i64;
        let expired_rooms: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT id FROM channels
                     WHERE closed = 1 AND pinned = 0 AND updated_at < ?1
                     ORDER BY updated_at ASC",
                )
                .map_err(|e| format!("prepare closed rooms gc: {e}"))?;
            let out = stmt
                .query_map(params![cutoff], |r| r.get::<_, String>(0))
                .map_err(|e| format!("query closed rooms gc: {e}"))?
                .flatten()
                .collect();
            out
        };
        report.expired_closed_rooms = expired_rooms.len();
        for cid in expired_rooms {
            let pi_files = resolve_pi_files_for_channel(conn, driver_sessions_dir, &cid);
            let ckpts = collect_channel_checkpoint_blobs(conn, &cid)?;
            let mut ckpt_bytes = 0u64;
            for (bid, comp) in &ckpts {
                report.pruned_checkpoints += 1;
                ckpt_bytes =
                    ckpt_bytes.saturating_add(checkpoint_sidecar_size(checkpoints_dir, bid, *comp));
                dry_counted_ckpt_blobs.insert(bid.clone());
            }
            if dry_run {
                dry_evicted_channels.insert(cid.clone());
                let (_, pi_freed) = unlink_pi_files(&pi_files, true);
                report.freed_bytes = report
                    .freed_bytes
                    .saturating_add(pi_freed)
                    .saturating_add(ckpt_bytes);
            } else {
                let removed_blobs = evict_channel(conn, &cid)?;
                let (_, pi_freed) = unlink_pi_files(&pi_files, false);
                sidecar::delete_sidecars(checkpoints_dir, &removed_blobs);
                report.freed_bytes = report
                    .freed_bytes
                    .saturating_add(pi_freed)
                    .saturating_add(ckpt_bytes);
            }
        }
    }

    // 2b) Expire unpinned ephemeral rooms older than `ephemeral_room_ttl_hours` (0 = never auto-expire),
    // skipping rooms with active, in-flight, or interrupted sessions.
    if include_ephemeral && cfg.ephemeral_room_ttl_hours > 0 {
        let cutoff = now_ms
            .saturating_sub(u64::from(cfg.ephemeral_room_ttl_hours).saturating_mul(MS_PER_HOUR))
            as i64;
        let expired_ephemeral: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT c.id FROM channels c
                     WHERE c.ephemeral = 1
                       AND c.pinned = 0
                       AND c.updated_at < ?1
                       AND NOT EXISTS (
                           SELECT 1 FROM sessions s
                           WHERE s.channel_id = c.id
                             AND (
                                 s.status IN ('starting', 'running', 'waiting_permission', 'interrupted')
                                 OR s.in_flight_turn_seq IS NOT NULL
                                 OR s.interrupted_turn_seq IS NOT NULL
                             )
                       )
                     ORDER BY c.updated_at ASC, c.id ASC",
                )
                .map_err(|e| format!("prepare ephemeral rooms gc: {e}"))?;
            let out = stmt
                .query_map(params![cutoff], |r| r.get::<_, String>(0))
                .map_err(|e| format!("query ephemeral rooms gc: {e}"))?
                .flatten()
                .collect();
            out
        };
        report.expired_ephemeral_rooms = expired_ephemeral.len();
        for cid in expired_ephemeral {
            let pi_files = resolve_pi_files_for_channel(conn, driver_sessions_dir, &cid);
            let ckpts = collect_channel_checkpoint_blobs(conn, &cid)?;
            let mut ckpt_bytes = 0u64;
            for (bid, comp) in &ckpts {
                report.pruned_checkpoints += 1;
                ckpt_bytes =
                    ckpt_bytes.saturating_add(checkpoint_sidecar_size(checkpoints_dir, bid, *comp));
                dry_counted_ckpt_blobs.insert(bid.clone());
            }
            if dry_run {
                dry_evicted_channels.insert(cid.clone());
                let (_, pi_freed) = unlink_pi_files(&pi_files, true);
                report.freed_bytes = report
                    .freed_bytes
                    .saturating_add(pi_freed)
                    .saturating_add(ckpt_bytes);
            } else {
                let removed_blobs = evict_channel(conn, &cid)?;
                let (_, pi_freed) = unlink_pi_files(&pi_files, false);
                sidecar::delete_sidecars(checkpoints_dir, &removed_blobs);
                report.freed_bytes = report
                    .freed_bytes
                    .saturating_add(pi_freed)
                    .saturating_add(ckpt_bytes);
            }
        }
    }

    // 2c) Tier 2: Prune heavy artifacts of stopped sessions in open, unpinned channels
    // older than `stopped_session_ttl_days` (0 = disabled), while preserving session rows,
    // chat messages, and turns.
    if cfg.stopped_session_ttl_days > 0 {
        let cutoff = now_ms
            .saturating_sub(u64::from(cfg.stopped_session_ttl_days).saturating_mul(MS_PER_DAY))
            as i64;
        let stopped_sids: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT s.id FROM sessions s
                     LEFT JOIN channels c ON c.id = s.channel_id
                     WHERE s.status = 'stopped'
                       AND s.in_flight_turn_seq IS NULL
                       AND s.interrupted_turn_seq IS NULL
                       AND s.updated_at < ?1
                       AND COALESCE(c.closed, 0) = 0
                       AND COALESCE(c.pinned, 0) = 0
                     ORDER BY s.updated_at ASC, s.id ASC",
                )
                .map_err(|e| format!("prepare stopped sessions gc: {e}"))?;
            let out = stmt
                .query_map(params![cutoff], |r| r.get::<_, String>(0))
                .map_err(|e| format!("query stopped sessions gc: {e}"))?
                .flatten()
                .collect();
            out
        };
        for sid in stopped_sids {
            let mut pruned_any = false;

            // (a) Clean, unpinned, non-leased, non-live REPL checkpoints owned by this stopped session.
            struct StoppedCkptRow {
                rowid: i64,
                language: String,
                sid: String,
                cwd: String,
                home: Option<String>,
                blob_id: Option<String>,
                compressed_bytes: u64,
            }
            let ckpts: Vec<StoppedCkptRow> = {
                let mut stmt = conn
                    .prepare(&format!(
                        "SELECT rc.rowid, rc.language, rc.sid, rc.cwd, rc.home, rc.blob_id, rc.compressed_bytes
                         FROM repl_checkpoints rc
                         LEFT JOIN channels ch_home ON ch_home.id = rc.home
                         WHERE rc.owner = ?1
                           AND rc.phase = 'clean' AND NOT {SWITCH_PROTECTED}
                           AND COALESCE(ch_home.pinned, 0) = 0
                           AND NOT EXISTS(
                               SELECT 1 FROM pool_slots ps
                               WHERE rc.slot IS NOT NULL
                                 AND rc.lease IS NOT NULL
                                 AND ps.slot_id = rc.slot
                                 AND ps.version = rc.lease
                                 AND json_extract(ps.record_json, '$.state.kind') = 'leased'
                           )",
                    ))
                    .map_err(|e| format!("prepare stopped session ckpts: {e}"))?;
                let out = stmt
                    .query_map(params![sid], |r| {
                        Ok(StoppedCkptRow {
                            rowid: r.get(0)?,
                            language: r.get(1)?,
                            sid: r.get(2)?,
                            cwd: r.get(3)?,
                            home: r.get(4)?,
                            blob_id: r.get(5)?,
                            compressed_bytes: r.get::<_, i64>(6)?.max(0) as u64,
                        })
                    })
                    .map_err(|e| format!("query stopped session ckpts: {e}"))?
                    .flatten()
                    .collect();
                out
            };
            for row in ckpts {
                if janet.is_some_and(|r| {
                    r.has_live_scope_for(&row.language, &row.sid, &row.cwd, row.home.as_deref())
                }) {
                    continue;
                }
                pruned_any = true;
                report.pruned_checkpoints += 1;
                if let Some(ref bid) = row.blob_id {
                    let sz = checkpoint_sidecar_size(checkpoints_dir, bid, row.compressed_bytes);
                    report.freed_bytes = report.freed_bytes.saturating_add(sz);
                    dry_counted_ckpt_blobs.insert(bid.clone());
                }
                if !dry_run {
                    let deleted = conn
                        .execute(
                            "DELETE FROM repl_checkpoints WHERE rowid = ?1 AND phase = 'clean'",
                            params![row.rowid],
                        )
                        .map_err(|e| format!("delete stopped session checkpoint: {e}"))?;
                    if deleted == 1 {
                        if let (Some(dir), Some(bid)) = (checkpoints_dir, row.blob_id) {
                            let _ = sidecar::delete_sidecar(dir, &bid);
                        }
                    }
                }
            }

            // (b) Pi JSONL driver-session files strictly owned by this stopped session.
            let target: HashSet<String> = std::iter::once(sid.clone()).collect();
            let pi_files = resolve_pi_files_for_sids(conn, driver_sessions_dir, &target);
            let (pi_count, pi_freed) = unlink_pi_files(&pi_files, dry_run);
            if pi_count > 0 {
                pruned_any = true;
                report.freed_bytes = report.freed_bytes.saturating_add(pi_freed);
            }

            // (c) Activity output_blob_hash references for this stopped session.
            let act_blobs: Vec<(i64, String)> = {
                let mut stmt = conn
                    .prepare(
                        "SELECT id, output_blob_hash FROM session_activities
                         WHERE session_id = ?1 AND output_blob_hash IS NOT NULL",
                    )
                    .map_err(|e| format!("prepare stopped act blobs: {e}"))?;
                let out = stmt
                    .query_map(params![sid], |r| {
                        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                    })
                    .map_err(|e| format!("query stopped act blobs: {e}"))?
                    .flatten()
                    .collect();
                out
            };
            let new_act_blobs: Vec<(i64, String)> = act_blobs
                .into_iter()
                .filter(|(id, _)| !dry_counted_act_ids.contains(id))
                .collect();
            if !new_act_blobs.is_empty() {
                pruned_any = true;
                if dry_run {
                    for (id, h) in new_act_blobs {
                        dry_counted_act_ids.insert(id);
                        *dry_dropped_blob_refs.entry(h).or_insert(0) += 1;
                    }
                } else {
                    let _ = conn.execute(
                        "UPDATE session_activities SET output_blob_hash = NULL
                         WHERE session_id = ?1 AND output_blob_hash IS NOT NULL",
                        params![sid],
                    );
                }
            }

            // (d) Truncate oversized `session_activities.output_preview` > 1 KiB.
            let long_previews: Vec<(i64, String)> = {
                let mut stmt = conn
                    .prepare(
                        "SELECT id, output_preview FROM session_activities
                         WHERE session_id = ?1 AND octet_length(output_preview) > ?2",
                    )
                    .map_err(|e| format!("prepare stopped act previews: {e}"))?;
                let out = stmt
                    .query_map(params![sid, STOPPED_PREVIEW_MAX_BYTES as i64], |r| {
                        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                    })
                    .map_err(|e| format!("query stopped act previews: {e}"))?
                    .flatten()
                    .collect();
                out
            };
            if !long_previews.is_empty() {
                pruned_any = true;
                if !dry_run {
                    for (act_id, preview) in long_previews {
                        let short = truncate_preview_utf8(&preview, STOPPED_PREVIEW_MAX_BYTES);
                        let _ = conn.execute(
                            "UPDATE session_activities SET output_preview = ?1 WHERE id = ?2",
                            params![short, act_id],
                        );
                    }
                }
            }

            if pruned_any {
                report.pruned_stopped_sessions += 1;
            }
        }
    }

    // 2d) Expire Tier-1 hibernated checkpoints & Tier-3 unowned/standalone checkpoints by TTL.
    if cfg.hibernated_checkpoint_ttl_days > 0 {
        let lazy_seal = if janet.and_then(|r| r.seal()).is_none() {
            db_path
                .and_then(Path::parent)
                .and_then(janet::Seal::try_open_existing)
        } else {
            None
        };
        if let Some(seal) = janet.and_then(|r| r.seal()).or(lazy_seal.as_ref()) {
            let cutoff = now_ms.saturating_sub(
                u64::from(cfg.hibernated_checkpoint_ttl_days).saturating_mul(MS_PER_DAY),
            ) as i64;
            let expired_hibernated: Vec<EvictionCandidate> = {
                let mut stmt = conn
                    .prepare(&format!(
                        "SELECT rc.rowid, rc.language, rc.sid, rc.cwd, rc.owner, rc.home, rc.slot, rc.lease,
                                rc.epoch, rc.revision, rc.blob_id, rc.compressed_bytes
                         FROM repl_checkpoints rc
                         JOIN sessions s ON s.id = rc.owner
                         LEFT JOIN channels ch_home ON ch_home.id = rc.home
                         LEFT JOIN channels ch_sess ON ch_sess.id = s.channel_id
                         WHERE rc.phase = 'clean' AND NOT {SWITCH_PROTECTED}
                           AND s.status = 'hibernated'
                           AND COALESCE(ch_home.pinned, 0) = 0
                           AND COALESCE(ch_sess.pinned, 0) = 0
                           AND NOT EXISTS(
                               SELECT 1 FROM pool_slots ps
                               WHERE rc.slot IS NOT NULL
                                 AND rc.lease IS NOT NULL
                                 AND ps.slot_id = rc.slot
                                 AND ps.version = rc.lease
                                 AND json_extract(ps.record_json, '$.state.kind') = 'leased'
                           )
                           AND rc.last_used_at_ms < ?1
                         ORDER BY rc.last_used_at_ms ASC, rc.rowid ASC",
                    ))
                    .map_err(|e| format!("prepare hibernated ckpt gc: {e}"))?;
                let out = stmt
                    .query_map(params![cutoff], |r| {
                        Ok(EvictionCandidate {
                            rowid: r.get(0)?,
                            language: r.get(1)?,
                            sid: r.get(2)?,
                            cwd: r.get(3)?,
                            owner: r.get(4)?,
                            home: r.get(5)?,
                            slot: r.get(6)?,
                            lease: r
                                .get::<_, Option<i64>>(7)?
                                .and_then(|v| u64::try_from(v).ok()),
                            epoch: r
                                .get::<_, Option<Vec<u8>>>(8)?
                                .unwrap_or_else(|| vec![0u8; 16]),
                            revision: r
                                .get::<_, Option<i64>>(9)?
                                .and_then(|v| u64::try_from(v).ok())
                                .unwrap_or(0),
                            blob_id: r.get(10)?,
                            compressed_bytes: r.get::<_, i64>(11)?.max(0) as u64,
                            tier: 1,
                        })
                    })
                    .map_err(|e| format!("query hibernated ckpt gc: {e}"))?
                    .flatten()
                    .collect();
                out
            };
            let reason = format!(
                "checkpoint pruned after {}d TTL",
                cfg.hibernated_checkpoint_ttl_days
            );
            for cand in expired_hibernated {
                if janet.is_some_and(|r| {
                    r.has_live_scope_for(&cand.language, &cand.sid, &cand.cwd, cand.home.as_deref())
                }) {
                    continue;
                }
                report.pruned_checkpoints += 1;
                if let Some(ref bid) = cand.blob_id {
                    let sz = checkpoint_sidecar_size(checkpoints_dir, bid, cand.compressed_bytes);
                    report.freed_bytes = report.freed_bytes.saturating_add(sz);
                    dry_counted_ckpt_blobs.insert(bid.clone());
                }
                if !dry_run {
                    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
                    let old_blob = janet::mark_hibernated_evicted(&tx, seal, &cand, &reason)?;
                    tx.commit().map_err(|e| e.to_string())?;
                    if let (Some(dir), Some(bid)) = (checkpoints_dir, old_blob) {
                        let _ = sidecar::delete_sidecar(dir, &bid);
                    }
                }
            }
        }
    }

    if cfg.standalone_checkpoint_ttl_days > 0 {
        let cutoff = now_ms.saturating_sub(
            u64::from(cfg.standalone_checkpoint_ttl_days).saturating_mul(MS_PER_DAY),
        ) as i64;
        struct ExpiredStandaloneRow {
            rowid: i64,
            language: String,
            sid: String,
            cwd: String,
            home: Option<String>,
            blob_id: Option<String>,
            compressed_bytes: u64,
        }
        let expired_standalone: Vec<ExpiredStandaloneRow> = {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT rc.rowid, rc.language, rc.sid, rc.cwd, rc.home, rc.blob_id, rc.compressed_bytes
                     FROM repl_checkpoints rc
                     LEFT JOIN channels ch_home ON ch_home.id = rc.home
                     WHERE rc.owner IS NULL
                       AND rc.phase = 'clean' AND NOT {SWITCH_PROTECTED}
                       AND COALESCE(ch_home.pinned, 0) = 0
                       AND NOT EXISTS(
                           SELECT 1 FROM pool_slots ps
                           WHERE rc.slot IS NOT NULL
                             AND rc.lease IS NOT NULL
                             AND ps.slot_id = rc.slot
                             AND ps.version = rc.lease
                             AND json_extract(ps.record_json, '$.state.kind') = 'leased'
                       )
                       AND rc.last_used_at_ms < ?1
                     ORDER BY rc.last_used_at_ms ASC, rc.rowid ASC",
                ))
                .map_err(|e| format!("prepare standalone ckpt gc: {e}"))?;
            let out = stmt
                .query_map(params![cutoff], |r| {
                    Ok(ExpiredStandaloneRow {
                        rowid: r.get::<_, i64>(0)?,
                        language: r.get::<_, String>(1)?,
                        sid: r.get::<_, String>(2)?,
                        cwd: r.get::<_, String>(3)?,
                        home: r.get::<_, Option<String>>(4)?,
                        blob_id: r.get::<_, Option<String>>(5)?,
                        compressed_bytes: r.get::<_, i64>(6)?.max(0) as u64,
                    })
                })
                .map_err(|e| format!("query standalone ckpt gc: {e}"))?
                .flatten()
                .collect();
            out
        };
        for row in expired_standalone {
            let ExpiredStandaloneRow {
                rowid,
                language,
                sid,
                cwd,
                home,
                blob_id,
                compressed_bytes: comp,
            } = row;
            if janet.is_some_and(|r| r.has_live_scope_for(&language, &sid, &cwd, home.as_deref())) {
                continue;
            }
            report.pruned_checkpoints += 1;
            if let Some(ref bid) = blob_id {
                let sz = checkpoint_sidecar_size(checkpoints_dir, bid, comp);
                report.freed_bytes = report.freed_bytes.saturating_add(sz);
                dry_counted_ckpt_blobs.insert(bid.clone());
            }
            if !dry_run {
                let deleted = conn
                    .execute(
                        "DELETE FROM repl_checkpoints WHERE rowid = ?1 AND phase = 'clean'",
                        params![rowid],
                    )
                    .map_err(|e| format!("delete expired standalone checkpoint: {e}"))?;
                if deleted == 1 {
                    if let (Some(dir), Some(bid)) = (checkpoints_dir, blob_id) {
                        let _ = sidecar::delete_sidecar(dir, &bid);
                    }
                }
            }
        }
    }

    // 3) Sweep unreferenced & orphan blobs.
    let (orphans, orphan_freed) =
        sweep_unreferenced_blobs_with_dropped(conn, blobs, &dry_dropped_blob_refs, dry_run)?;
    report.orphan_files_removed = orphans;
    report.freed_bytes = report.freed_bytes.saturating_add(orphan_freed);

    // 3b) Sweep orphaned `driver-sessions/pi/*.jsonl` files (not in `sessions` and mtime > 1h).
    let (orphan_pi, orphan_pi_freed) =
        sweep_orphan_pi_files(conn, driver_sessions_dir, now_ms, dry_run);
    report.orphan_driver_session_files = orphan_pi;
    report.freed_bytes = report.freed_bytes.saturating_add(orphan_pi_freed);

    // 3c) Sweep orphaned `<data_dir>/checkpoints/` files (not in `repl_checkpoints` and mtime > 1h).
    let (orphan_ckpts, orphan_ckpts_freed) = sweep_orphan_checkpoint_files(
        conn,
        checkpoints_dir,
        &dry_counted_ckpt_blobs,
        now_ms,
        dry_run,
    );
    report.orphan_checkpoint_files = orphan_ckpts;
    report.freed_bytes = report.freed_bytes.saturating_add(orphan_ckpts_freed);

    // 4) Enforce `max_total_mb` hard disk budget (evict unpinned cold blobs first, then oldest closed unpinned rooms).
    let max_bytes = cfg.max_total_bytes();
    if max_bytes > 0 {
        let stats = compute_stats_base(
            conn,
            db_path,
            blobs.blobs_dir(),
            checkpoints_dir,
            driver_sessions_dir,
            cfg,
            janet,
        )?;
        let projected_total = if dry_run {
            stats.total_bytes.saturating_sub(report.freed_bytes)
        } else {
            stats.total_bytes
        };
        if projected_total > max_bytes {
            let mut excess = projected_total - max_bytes;
            // 4a) Oldest unpinned activity blobs (closed rooms first, then open rooms).
            let candidates: Vec<(i64, String, u64)> = {
                let mut stmt = conn
                    .prepare(
                        "SELECT a.id, a.output_blob_hash, COALESCE(b.compressed_bytes, 0)
                         FROM session_activities a
                         JOIN sessions s ON s.id = a.session_id
                         LEFT JOIN channels c ON c.id = s.channel_id
                         LEFT JOIN blobs b ON b.hash = a.output_blob_hash
                         WHERE a.output_blob_hash IS NOT NULL
                           AND COALESCE(c.pinned, 0) = 0
                         ORDER BY COALESCE(c.closed, 0) DESC, a.timestamp_ms ASC",
                    )
                    .map_err(|e| format!("prepare budget act gc: {e}"))?;
                let out = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, i64>(2)?.max(0) as u64,
                        ))
                    })
                    .map_err(|e| format!("query budget act gc: {e}"))?
                    .flatten()
                    .collect();
                out
            };
            for (act_id, _hash, comp_bytes) in candidates {
                if excess == 0 {
                    break;
                }
                if dry_run && dry_counted_act_ids.contains(&act_id) {
                    continue;
                }
                report.budget_evicted_blobs += 1;
                if dry_run {
                    dry_counted_act_ids.insert(act_id);
                    report.freed_bytes = report.freed_bytes.saturating_add(comp_bytes);
                } else {
                    let _ = conn.execute(
                        "UPDATE session_activities SET output_blob_hash = NULL WHERE id = ?1",
                        params![act_id],
                    );
                }
                excess = excess.saturating_sub(comp_bytes.max(1));
            }
            if !dry_run && report.budget_evicted_blobs > 0 {
                let (_n, freed) =
                    sweep_unreferenced_blobs_with_dropped(conn, blobs, &HashMap::new(), false)?;
                report.freed_bytes = report.freed_bytes.saturating_add(freed);
            }

            // 4b) If still over budget, evict oldest unpinned closed rooms (never open or pinned).
            let still_excess = if dry_run {
                excess
            } else {
                let cur = compute_stats_base(
                    conn,
                    db_path,
                    blobs.blobs_dir(),
                    checkpoints_dir,
                    driver_sessions_dir,
                    cfg,
                    janet,
                )?;
                cur.total_bytes.saturating_sub(max_bytes)
            };
            if still_excess > 0 {
                let mut remaining_excess = still_excess;
                let closed_rooms: Vec<String> = {
                    let mut stmt = conn
                        .prepare(
                            "SELECT id FROM channels
                             WHERE closed = 1 AND pinned = 0
                             ORDER BY updated_at ASC",
                        )
                        .map_err(|e| format!("prepare budget room gc: {e}"))?;
                    let out = stmt
                        .query_map([], |r| r.get::<_, String>(0))
                        .map_err(|e| format!("query budget room gc: {e}"))?
                        .flatten()
                        .collect();
                    out
                };
                for cid in closed_rooms {
                    if dry_run {
                        if remaining_excess == 0 {
                            break;
                        }
                        if dry_evicted_channels.contains(&cid) {
                            continue;
                        }
                    } else {
                        let cur = compute_stats_base(
                            conn,
                            db_path,
                            blobs.blobs_dir(),
                            checkpoints_dir,
                            driver_sessions_dir,
                            cfg,
                            janet,
                        )?;
                        if cur.total_bytes <= max_bytes {
                            break;
                        }
                    }
                    report.budget_evicted_rooms += 1;
                    // Resolve Pi files and checkpoints BEFORE deleting channel rows;
                    // unlink only AFTER `evict_channel` commits!
                    let pi_files = resolve_pi_files_for_channel(conn, driver_sessions_dir, &cid);
                    let ckpts = collect_channel_checkpoint_blobs(conn, &cid)?;
                    let mut ckpt_bytes = 0u64;
                    for (bid, comp) in &ckpts {
                        report.pruned_checkpoints += 1;
                        ckpt_bytes = ckpt_bytes.saturating_add(checkpoint_sidecar_size(
                            checkpoints_dir,
                            bid,
                            *comp,
                        ));
                        dry_counted_ckpt_blobs.insert(bid.clone());
                    }
                    if dry_run {
                        dry_evicted_channels.insert(cid.clone());
                        let (_, pi_freed) = unlink_pi_files(&pi_files, true);
                        let ch_blobs = estimate_channel_blob_bytes(conn, &cid);
                        let room_freed =
                            pi_freed.saturating_add(ckpt_bytes).saturating_add(ch_blobs);
                        report.freed_bytes = report.freed_bytes.saturating_add(room_freed);
                        remaining_excess = remaining_excess.saturating_sub(room_freed.max(1));
                    } else {
                        let removed_blobs = evict_channel(conn, &cid)?;
                        let (_, pi_freed) = unlink_pi_files(&pi_files, false);
                        sidecar::delete_sidecars(checkpoints_dir, &removed_blobs);
                        report.freed_bytes = report
                            .freed_bytes
                            .saturating_add(pi_freed)
                            .saturating_add(ckpt_bytes);
                        let (_n, freed) = sweep_unreferenced_blobs_with_dropped(
                            conn,
                            blobs,
                            &HashMap::new(),
                            false,
                        )?;
                        report.freed_bytes = report.freed_bytes.saturating_add(freed);
                    }
                }
            }
        }
    }

    // 5) SQLite hygiene: proportional incremental vacuum (up to 32 MiB/tick) in background GC,
    // or full incremental vacuum (0 = all freelist pages) when invoked explicitly via CLI.
    {
        let reclaimed = finish_vacuum(conn, db_path, full_vacuum, dry_run);
        report.freelist_reclaimed_bytes = reclaimed;
        report.freed_bytes = report.freed_bytes.saturating_add(reclaimed);
    }

    Ok(report)
}

pub(super) fn run_incremental_vacuum(conn: &Connection, max_pages: Option<u64>) {
    let sql = match max_pages {
        Some(0) => return,
        Some(n) => format!("PRAGMA incremental_vacuum({n})"),
        None => "PRAGMA incremental_vacuum(0)".to_string(),
    };
    if let Ok(mut stmt) = conn.prepare(&sql) {
        if let Ok(mut rows) = stmt.query([]) {
            while let Ok(Some(_)) = rows.next() {}
        }
    }
}

fn finish_vacuum(
    conn: &Connection,
    db_path: Option<&Path>,
    full_vacuum: bool,
    dry_run: bool,
) -> u64 {
    if db_path.is_none() {
        return 0;
    }
    let (page_size, freelist_before) = db_freelist_metrics(conn, db_path);
    if dry_run {
        let pages = if full_vacuum {
            freelist_before
        } else {
            freelist_before.min(PERIODIC_VACUUM_MAX_PAGES)
        };
        return pages.saturating_mul(page_size);
    }
    if freelist_before > 0 {
        if full_vacuum {
            run_incremental_vacuum(conn, None);
        } else {
            run_incremental_vacuum(conn, Some(freelist_before.min(PERIODIC_VACUUM_MAX_PAGES)));
        }
    }
    let _ = conn.execute_batch(
        "PRAGMA wal_checkpoint(TRUNCATE);
         PRAGMA optimize;",
    );
    let (_, freelist_after) = db_freelist_metrics(conn, db_path);
    freelist_before
        .saturating_sub(freelist_after)
        .saturating_mul(page_size)
}
