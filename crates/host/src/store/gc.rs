//! Bounded retention, TTL expiration, budget eviction, and SQLite maintenance.

use super::blobs::{dir_size_bytes, BlobStore};
use crate::config::PersistenceConfig;
pub use cant_protocol::daemon::{
    StorageGcReport as GcReport, StorageStatusSummary as StorageStats,
};
use rusqlite::{params, Connection};
use std::collections::HashSet;
use std::fs;
use std::path::Path;

const MS_PER_HOUR: u64 = 60 * 60 * 1000;
const MS_PER_DAY: u64 = 24 * MS_PER_HOUR;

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

pub fn compute_stats(
    conn: &Connection,
    db_path: Option<&Path>,
    blobs_dir: Option<&Path>,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
) -> Result<StorageStats, String> {
    let db_bytes = db_files_size(db_path);
    let blobs_bytes = blobs_dir.map(dir_size_bytes).unwrap_or(0);
    let driver_sessions_bytes = driver_sessions_dir.map(dir_size_bytes).unwrap_or(0);
    let total_bytes = db_bytes
        .saturating_add(blobs_bytes)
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
        blobs_bytes,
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
        repl_restarts: super::restarts::totals(conn, None)
            .map_err(|e| format!("restart totals: {e}"))?,
    })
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

fn remove_pi_session_files_for_channel(
    conn: &Connection,
    driver_sessions_dir: Option<&Path>,
    channel_id: &str,
    dry_run: bool,
) -> u64 {
    let Some(dir) = driver_sessions_dir else {
        return 0;
    };
    let pi_dir = dir.join("pi");
    let Ok(mut stmt) = conn.prepare("SELECT id FROM sessions WHERE channel_id = ?1") else {
        return 0;
    };
    let Ok(rows) = stmt.query_map(params![channel_id], |r| r.get::<_, String>(0)) else {
        return 0;
    };
    let mut freed = 0u64;
    let Ok(entries) = fs::read_dir(&pi_dir) else {
        return 0;
    };
    let sids: Vec<String> = rows.flatten().collect();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let matches = sids.iter().any(|sid| {
            name == format!("{sid}.jsonl")
                || (name.starts_with(&format!("{sid}-")) && name.ends_with(".jsonl"))
        });
        if matches {
            if let Ok(meta) = fs::metadata(&path) {
                let sz = meta.len();
                if dry_run || fs::remove_file(&path).is_ok() {
                    freed = freed.saturating_add(sz);
                }
            }
        }
    }
    freed
}

pub(super) fn delete_channel_and_fts(conn: &Connection, channel_id: &str) -> Result<(), String> {
    conn.execute(
        "DELETE FROM search_fts WHERE rowid IN (SELECT rowid FROM channel_messages WHERE channel_id = ?1)",
        params![channel_id],
    ).map_err(|e| format!("delete channel search entries: {e}"))?;
    conn.execute(
        "DELETE FROM sessions WHERE channel_id = ?1",
        params![channel_id],
    )
    .map_err(|e| format!("delete channel sessions: {e}"))?;
    conn.execute("DELETE FROM channels WHERE id = ?1", params![channel_id])
        .map_err(|e| format!("delete channel: {e}"))?;
    Ok(())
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
) -> Result<(), String> {
    super::revoke_all(
        conn,
        "janet_checkpoints WHERE owner = ?1",
        params![session_id],
    )?;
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
    Ok(())
}

pub(super) fn reset_channel_tx(
    conn: &Connection,
    channel: &super::ChannelRow,
    retained: Option<&super::RoomBindingRevision>,
    pruned_session_ids: &[String],
    reset_session_ids: &[String],
    reset_status: &str,
) -> Result<(), String> {
    let channel_id = &channel.id;
    // Retaining a Board binding never retains guest state, including cold aliases.
    super::revoke_all(
        conn,
        "janet_checkpoints WHERE home = ?1",
        params![channel_id],
    )?;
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
        conn.execute("DELETE FROM sessions WHERE id = ?1", params![sid])
            .map_err(|e| format!("delete pruned session {sid}: {e}"))?;
    }
    for sid in reset_session_ids {
        reset_session_tx(conn, sid, reset_status, channel.updated_at)?;
    }
    Ok(())
}

fn sweep_unreferenced_blobs(
    conn: &Connection,
    blobs: &BlobStore,
    dry_run: bool,
) -> Result<(usize, u64), String> {
    let live = collect_referenced_hashes(conn)?;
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

// Unlike an explicit delete, GC runs outside an enclosing transaction.
fn evict_channel(conn: &Connection, id: &str) -> Result<(), String> {
    let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
    delete_channel_and_fts(&tx, id)?;
    tx.commit().map_err(|e| e.to_string())
}

#[derive(Debug, Clone, Copy)]
pub struct GcOptions {
    pub now_ms: u64,
    pub dry_run: bool,
    pub include_ephemeral: bool,
}

pub fn run_gc(
    conn: &mut Connection,
    db_path: Option<&Path>,
    blobs: &BlobStore,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    now_ms: u64,
    dry_run: bool,
) -> Result<GcReport, String> {
    run_gc_with_options(
        conn,
        db_path,
        blobs,
        driver_sessions_dir,
        cfg,
        GcOptions {
            now_ms,
            dry_run,
            include_ephemeral: true,
        },
    )
}

pub fn run_gc_with_options(
    conn: &mut Connection,
    db_path: Option<&Path>,
    blobs: &BlobStore,
    driver_sessions_dir: Option<&Path>,
    cfg: &PersistenceConfig,
    opts: GcOptions,
) -> Result<GcReport, String> {
    let GcOptions {
        now_ms,
        dry_run,
        include_ephemeral,
    } = opts;
    let mut report = GcReport {
        dry_run,
        ..Default::default()
    };

    // 1) Expire cold tool/REPL & turn output blobs older than `blob_ttl_days` (skip pinned rooms).
    if cfg.blob_ttl_days > 0 {
        let cutoff =
            now_ms.saturating_sub((cfg.blob_ttl_days as u64).saturating_mul(MS_PER_DAY)) as i64;
        let expired_act: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM session_activities a
                 JOIN sessions s ON s.id = a.session_id
                 LEFT JOIN channels c ON c.id = s.channel_id
                 WHERE a.output_blob_hash IS NOT NULL
                   AND a.timestamp_ms < ?1
                   AND COALESCE(c.pinned, 0) = 0",
                params![cutoff],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            .max(0) as usize;
        let expired_turns: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM session_turns t
                 JOIN sessions s ON s.id = t.session_id
                 LEFT JOIN channels c ON c.id = s.channel_id
                 WHERE t.text_blob_hash IS NOT NULL
                   AND t.seq IS NOT s.interrupted_turn_seq AND t.seq IS NOT s.in_flight_turn_seq
                   AND t.timestamp_ms < ?1
                   AND COALESCE(c.pinned, 0) = 0",
                params![cutoff],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            .max(0) as usize;
        report.expired_blobs = expired_act + expired_turns;
        if !dry_run && report.expired_blobs > 0 {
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
            let pi_freed =
                remove_pi_session_files_for_channel(conn, driver_sessions_dir, &cid, dry_run);
            report.freed_bytes = report.freed_bytes.saturating_add(pi_freed);
            if !dry_run {
                evict_channel(conn, &cid)?;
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
            let pi_freed =
                remove_pi_session_files_for_channel(conn, driver_sessions_dir, &cid, dry_run);
            report.freed_bytes = report.freed_bytes.saturating_add(pi_freed);
            if !dry_run {
                evict_channel(conn, &cid)?;
            }
        }
    }

    // 3) Sweep unreferenced & orphan blobs.
    let (orphans, orphan_freed) = sweep_unreferenced_blobs(conn, blobs, dry_run)?;
    report.orphan_files_removed = orphans;
    report.freed_bytes = report.freed_bytes.saturating_add(orphan_freed);

    // 4) Enforce `max_total_mb` hard disk budget (evict unpinned cold blobs first, then oldest closed unpinned rooms).
    let max_bytes = cfg.max_total_bytes();
    if max_bytes > 0 {
        let mut stats = compute_stats(conn, db_path, blobs.blobs_dir(), driver_sessions_dir, cfg)?;
        if stats.total_bytes > max_bytes {
            let mut excess = stats.total_bytes - max_bytes;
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
                report.budget_evicted_blobs += 1;
                if !dry_run {
                    let _ = conn.execute(
                        "UPDATE session_activities SET output_blob_hash = NULL WHERE id = ?1",
                        params![act_id],
                    );
                }
                excess = excess.saturating_sub(comp_bytes.max(1));
            }
            if !dry_run && report.budget_evicted_blobs > 0 {
                let (_n, freed) = sweep_unreferenced_blobs(conn, blobs, false)?;
                report.freed_bytes = report.freed_bytes.saturating_add(freed);
            }

            // 4b) If still over budget, evict oldest unpinned closed rooms (never open or pinned).
            stats = compute_stats(conn, db_path, blobs.blobs_dir(), driver_sessions_dir, cfg)?;
            if stats.total_bytes > max_bytes {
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
                    let cur =
                        compute_stats(conn, db_path, blobs.blobs_dir(), driver_sessions_dir, cfg)?;
                    if cur.total_bytes <= max_bytes {
                        break;
                    }
                    report.budget_evicted_rooms += 1;
                    let pi_freed = remove_pi_session_files_for_channel(
                        conn,
                        driver_sessions_dir,
                        &cid,
                        dry_run,
                    );
                    report.freed_bytes = report.freed_bytes.saturating_add(pi_freed);
                    if !dry_run {
                        evict_channel(conn, &cid)?;
                        let (_n, freed) = sweep_unreferenced_blobs(conn, blobs, false)?;
                        report.freed_bytes = report.freed_bytes.saturating_add(freed);
                    }
                }
            }
        }
    }

    // 5) SQLite hygiene (non-blocking bounded reclamation).
    if !dry_run && db_path.is_some() {
        let _ = conn.execute_batch(
            "PRAGMA wal_checkpoint(TRUNCATE);
             PRAGMA incremental_vacuum(256);
             PRAGMA optimize;",
        );
    }

    Ok(report)
}
