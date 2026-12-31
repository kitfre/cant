//! Authenticated sidecar zstd checkpoints per REPL workspace. Only a committed
//! Clean row with a verified sidecar file is restorable; neither cancellation nor
//! a failed save resurrects old bytes.
mod check;
mod identity;
pub(crate) mod modules;
pub(super) mod sidecar;
#[cfg(test)]
mod tests;

use super::{BlobStore, PersistenceConfig, StateStore, StoreCmd, StoreOp};
use crate::config::GuestId;
use crate::now_ms;
#[cfg(test)]
use cant_protocol::runner::checkpoint::MAX_BODY;
use cant_protocol::runner::{
    checkpoint::{Frontier, Offer, MAX_BODY_HARD},
    RunnerUsage,
};
pub(in crate::store) use identity::{revoke_admissions, Seal};
pub(crate) use identity::{Partition, Registry, Scope, ScopeGuard};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::sync::oneshot;

pub(crate) const MAX_RESERVATIONS: usize = 512 * 1024;
const MAX_HEADER: usize = 1024;
const MAX_BLOB_ID: usize = 64;
const MAX_EVICTED_REASON: usize = 512;
pub(crate) const UPGRADE_REASON: &str =
    "Cant upgraded; started a fresh REPL workspace — earlier bindings cleared";
#[cfg(test)]
pub(super) const JANET_LANGUAGE: &str = "janet";

/// Active grace window (5 min) protecting recently used unowned/standalone
/// checkpoints from immediate commit-time LRU eviction.
pub(super) const ACTIVE_UNOWNED_GRACE_MS: u64 = 5 * 60 * 1000;

type Result<T> = std::result::Result<T, Fault>;
#[derive(Debug, thiserror::Error)]
pub(crate) enum Fault {
    #[error("Checkpoints require a private persistent store and host key")]
    Private,
    #[error("Checkpoint store unavailable")]
    Store,
    #[error("Workspace scope or revision changed")]
    Stale,
    #[error("Invalid or incompatible checkpoint")]
    Invalid,
}
impl From<rusqlite::Error> for Fault {
    fn from(_: rusqlite::Error) -> Self {
        Self::Store
    }
}
impl From<std::io::Error> for Fault {
    fn from(_: std::io::Error) -> Self {
        Self::Private
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Reason {
    #[error("Previous execution did not commit a checkpoint")]
    InFlight,
    #[error("Last workspace state was not durable")]
    Unavailable,
    #[error("Invalid or incompatible checkpoint")]
    Invalid,
}

pub(crate) struct ResumeMeta {
    pub(crate) generation: u64,
    pub(crate) usage: Option<RunnerUsage>,
    pub(crate) reservations: Vec<u8>,
}

/// Format/ABI compatibility key persisted inside authenticated checkpoint
/// headers. Intentionally excludes raw host/runner executable digests so
/// forward-compatible rebuilds preserve live checkpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Abi {
    pub(crate) version: u32,
    pub(crate) stamp: [u8; 32],
}

impl From<Offer> for Abi {
    fn from(offer: Offer) -> Self {
        Self {
            version: offer.version,
            stamp: offer.stamp,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    abi: Abi,
    frontier: Frontier,
    generation: u64,
    usage: Option<RunnerUsage>,
}

pub(crate) struct Verified(Frontier, ResumeMeta, Vec<u8>, Offer, String);
impl Verified {
    pub(crate) fn offer(&self) -> Offer {
        self.3
    }
    pub(crate) fn into_parts(self) -> (Frontier, ResumeMeta, Vec<u8>, String) {
        (self.0, self.1, self.2, self.4)
    }
}

pub(super) enum VerifyResult {
    Compatible(Verified),
    Incompatible { meta: ResumeMeta, blob_id: String },
}

pub(crate) enum Load {
    Empty(Cursor),
    Evicted {
        cursor: Cursor,
        reason: String,
    },
    /// Clean, HMAC-authenticated checkpoint whose runner ABI differs from the
    /// live runner. Callers must still verify `MountId` before auto-resetting.
    Upgraded {
        cursor: Cursor,
        meta: ResumeMeta,
        blob_id: String,
    },
    Clean(Cursor, Verified),
    Lost(Reason),
}
pub(crate) enum Save {
    Image {
        offer: Offer,
        frontier: Frontier,
        meta: ResumeMeta,
        body: Vec<u8>,
    },
    Unavailable,
}
pub(crate) enum Outcome {
    Clean(Cursor),
    LiveOnly {
        cursor: Cursor,
        quota: Option<(u64, u64)>,
    },
}

#[derive(Clone)]
pub(crate) struct Cursor {
    guard: ScopeGuard,
    abi: Abi,
    epoch: [u8; 16],
    revision: u64,
    phase: &'static str,
    attempt: u64,
    tag: [u8; 32],
}

pub(crate) struct Flight(Cursor);

impl Cursor {
    /// Transfer only an idle cursor to a freshly authorized launch of the same workspace.
    pub(crate) fn resume_rotation(&mut self, next: &ScopeGuard) -> Result<()> {
        if !next.is_managed()
            || next.is_revoked()
            || !self.guard.parked()
            || self.guard.scope() != next.scope()
            || self.guard.language() != next.language()
        {
            return Err(Fault::Stale);
        }
        self.guard = next.clone();
        Ok(())
    }
}

fn effective_checkpoint_cap(cfg: &PersistenceConfig) -> u64 {
    match (cfg.repl_snapshots_max_bytes(), cfg.max_total_bytes()) {
        (0, 0) => u64::MAX,
        (0, total) => total,
        (snap, 0) => snap,
        (snap, total) => snap.min(total),
    }
}

// Validate both reads and CAS in the same transaction as the actual access.
// typeof and octet_length on bare columns use SQLite record metadata, even for
// TEXT containing embedded NULs. SQLite 3.43+ (workspace uses bundled SQLite).
fn shape(tx: &Transaction<'_>, language: &str, s: &Scope) -> Result<Option<bool>> {
    let max_comp = sidecar::max_compressed_bytes(MAX_BODY_HARD) as i64;
    Ok(tx
        .query_row(
            "SELECT CASE
                WHEN typeof(language)!='text' OR language!=?1
                  OR typeof(owner) NOT IN ('text','null') OR typeof(home) NOT IN ('text','null')
                  OR typeof(slot) NOT IN ('text','null') OR typeof(lease) NOT IN ('integer','null')
                  OR typeof(phase)!='text' OR typeof(revision)!='integer' OR typeof(attempt)!='integer'
                  OR typeof(epoch)!='blob' OR typeof(tag)!='blob' OR typeof(header)!='blob'
                  OR typeof(reservations)!='blob'
                  OR typeof(blob_id) NOT IN ('text','null')
                  OR typeof(raw_bytes)!='integer' OR typeof(compressed_bytes)!='integer'
                  OR typeof(created_at_ms)!='integer' OR typeof(last_used_at_ms)!='integer'
                  OR typeof(evicted_reason) NOT IN ('text','null') THEN 0
                WHEN octet_length(owner)>512 OR octet_length(home)>512 OR octet_length(slot)>512
                  OR octet_length(phase)>11 OR octet_length(epoch)!=16 OR octet_length(tag)!=32
                  OR octet_length(header)>?4 OR octet_length(reservations)>?5
                  OR octet_length(blob_id)>?6
                  OR raw_bytes<0 OR raw_bytes>?7 OR compressed_bytes<0 OR compressed_bytes>?10
                  OR octet_length(evicted_reason)>?8 THEN 0
                ELSE 1 END
             FROM repl_checkpoints
             WHERE language=?1 AND sid=?2 AND cwd=?3 AND home IS ?9",
            params![
                language,
                s.sid,
                s.cwd,
                MAX_HEADER,
                MAX_RESERVATIONS,
                MAX_BLOB_ID,
                MAX_BODY_HARD as i64,
                MAX_EVICTED_REASON,
                s.partition.channel(),
                max_comp
            ],
            |r| r.get(0),
        )
        .optional()?)
}

#[derive(Serialize)]
struct AuthV4Fields<'a> {
    language: &'a str,
    scope: &'a Scope,
    epoch: [u8; 16],
    revision: u64,
    phase: &'a str,
    attempt: u64,
    blob_id: Option<&'a str>,
    raw_bytes: u64,
    compressed_bytes: u64,
}

#[derive(Serialize)]
struct EvictedAuthFields<'a> {
    language: &'a str,
    sid: &'a str,
    cwd: &'a str,
    owner: Option<&'a str>,
    home: Option<&'a str>,
    slot: Option<&'a str>,
    lease: Option<u64>,
    epoch: &'a [u8],
    revision: u64,
    phase: &'a str,
    reason: &'a str,
}

pub(super) struct EvictionCandidate {
    pub(super) rowid: i64,
    pub(super) language: String,
    pub(super) sid: String,
    pub(super) cwd: String,
    pub(super) owner: Option<String>,
    pub(super) home: Option<String>,
    pub(super) slot: Option<String>,
    pub(super) lease: Option<u64>,
    pub(super) epoch: Vec<u8>,
    pub(super) revision: u64,
    pub(super) blob_id: Option<String>,
    pub(super) compressed_bytes: u64,
    pub(super) tier: u8,
}

/// Mark a Tier-1 hibernated checkpoint as `phase = 'evicted'` with an authenticated
/// tombstone so resuming starts cleanly with a one-line explanation.
/// Resets `attempt = 0` so the preserved `'evicted'` row can transition via CAS on
/// the first `begin()` after resume.
pub(super) fn mark_hibernated_evicted(
    tx: &Transaction<'_>,
    seal: &Seal,
    cand: &EvictionCandidate,
    reason: &str,
) -> std::result::Result<Option<String>, String> {
    let next_revision = cand.revision.saturating_add(1).max(1);
    let tag: Vec<u8> = seal
        .authenticate_evicted(
            EvictedAuthFields {
                language: &cand.language,
                sid: &cand.sid,
                cwd: &cand.cwd,
                owner: cand.owner.as_deref(),
                home: cand.home.as_deref(),
                slot: cand.slot.as_deref(),
                lease: cand.lease,
                epoch: &cand.epoch,
                revision: next_revision,
                phase: "evicted",
                reason,
            },
            None,
        )
        .map_err(|e| e.to_string())?
        .to_vec();
    let changed = tx
        .execute(
            "UPDATE repl_checkpoints
             SET revision = ?1,
                 phase = 'evicted',
                 attempt = 0,
                 header = x'',
                 reservations = x'',
                 tag = ?2,
                 blob_id = NULL,
                 raw_bytes = 0,
                 compressed_bytes = 0,
                 evicted_reason = ?3
             WHERE rowid = ?4 AND phase = 'clean'",
            params![next_revision as i64, tag, reason, cand.rowid],
        )
        .map_err(|e| format!("mark checkpoint evicted: {e}"))?;
    if changed == 1 {
        Ok(cand.blob_id.clone())
    } else {
        Ok(None)
    }
}

fn collect_evictable_candidates(
    tx: &Transaction<'_>,
    reg: &Registry,
    now: u64,
) -> Result<Vec<EvictionCandidate>> {
    let grace_cutoff = now.saturating_sub(ACTIVE_UNOWNED_GRACE_MS) as i64;
    let mut stmt = tx.prepare(
        "SELECT rc.rowid, rc.language, rc.sid, rc.cwd, rc.owner, rc.home, rc.slot, rc.lease,
                rc.epoch, rc.revision, rc.blob_id, rc.compressed_bytes, rc.last_used_at_ms,
                s.status,
                COALESCE(ch_home.pinned, 0),
                COALESCE(ch_sess.pinned, 0),
                EXISTS(
                    SELECT 1 FROM local.pool_slots ps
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
         WHERE rc.phase = 'clean'
         ORDER BY rc.last_used_at_ms ASC, rc.rowid ASC",
    )?;
    struct CandidateRow {
        rowid: i64,
        language: String,
        sid: String,
        cwd: String,
        owner: Option<String>,
        home: Option<String>,
        slot: Option<String>,
        lease: Option<i64>,
        epoch: Option<Vec<u8>>,
        revision: Option<i64>,
        blob_id: Option<String>,
        compressed_bytes: i64,
        last_used_at_ms: i64,
        session_status: Option<String>,
        home_pinned: i64,
        sess_pinned: i64,
        active_lease: i64,
    }
    let rows = stmt.query_map([], |r| {
        Ok(CandidateRow {
            rowid: r.get(0)?,
            language: r.get(1)?,
            sid: r.get(2)?,
            cwd: r.get(3)?,
            owner: r.get(4)?,
            home: r.get(5)?,
            slot: r.get(6)?,
            lease: r.get(7)?,
            epoch: r.get(8)?,
            revision: r.get(9)?,
            blob_id: r.get(10)?,
            compressed_bytes: r.get(11)?,
            last_used_at_ms: r.get(12)?,
            session_status: r.get(13)?,
            home_pinned: r.get(14)?,
            sess_pinned: r.get(15)?,
            active_lease: r.get(16)?,
        })
    })?;

    let mut tier3 = Vec::new();
    let mut tier2 = Vec::new();
    let mut tier1 = Vec::new();

    for row in rows {
        let row = row?;

        // Tier 0: pinned channels, active workspace pool leases, and live-attached
        // scopes (including a resuming hibernated workspace) are NEVER auto-evicted.
        if row.home_pinned != 0
            || row.sess_pinned != 0
            || row.active_lease != 0
            || reg.has_live_scope_for(&row.language, &row.sid, &row.cwd, row.home.as_deref())
        {
            continue;
        }

        let tier = match (&row.owner, row.session_status.as_deref()) {
            // Tier 0: active / live sessions are NEVER auto-evicted.
            (
                Some(_),
                Some("starting" | "running" | "idle" | "waiting_permission" | "interrupted"),
            ) => continue,
            // Tier 1: hibernated sessions (evicted last, marked phase='evicted').
            (Some(_), Some("hibernated")) => 1,
            // Tier 2: stopped or errored sessions (evicted second).
            (Some(_), Some("stopped" | "error")) | (Some(_), _) => 2,
            // Unowned/standalone: Tier 0 within grace window; otherwise Tier 3 (evicted first).
            (None, _) => {
                if row.last_used_at_ms > grace_cutoff {
                    continue;
                }
                3
            }
        };

        let cand = EvictionCandidate {
            rowid: row.rowid,
            language: row.language,
            sid: row.sid,
            cwd: row.cwd,
            owner: row.owner,
            home: row.home,
            slot: row.slot,
            lease: row.lease.and_then(|v| u64::try_from(v).ok()),
            epoch: row.epoch.unwrap_or_else(|| vec![0u8; 16]),
            revision: row
                .revision
                .and_then(|v| u64::try_from(v).ok())
                .unwrap_or(0),
            blob_id: row.blob_id,
            compressed_bytes: row.compressed_bytes.max(0) as u64,
            tier,
        };
        match tier {
            3 => tier3.push(cand),
            2 => tier2.push(cand),
            _ => tier1.push(cand),
        }
    }

    // Strict eviction order: Tier 3 -> Tier 2 -> Tier 1 (each already LRU by last_used_at_ms ASC).
    tier3.extend(tier2);
    tier3.extend(tier1);
    Ok(tier3)
}

impl Cursor {
    fn auth_v4(
        &self,
        seal: &Seal,
        blob_id: Option<&str>,
        raw_bytes: u64,
        compressed_bytes: u64,
        parts: [&[u8]; 3],
        tag: Option<&[u8]>,
    ) -> Result<[u8; 32]> {
        seal.authenticate(
            AuthV4Fields {
                language: self.guard.language(),
                scope: self.guard.scope(),
                epoch: self.epoch,
                revision: self.revision,
                phase: self.phase,
                attempt: self.attempt,
                blob_id,
                raw_bytes,
                compressed_bytes,
            },
            parts,
            tag,
        )
    }

    // Only a first begin can insert. Every transition after that, including
    // finish, must still own the previous incarnation, revision, phase, attempt and tag.
    fn advance_empty(
        mut self,
        tx: &Transaction<'_>,
        seal: &Seal,
        phase: &'static str,
    ) -> Result<(Self, Option<String>)> {
        let (revision, previous, tag, attempt) =
            (self.revision, self.phase, self.tag, self.attempt);
        if phase == "flight" {
            self.attempt = attempt.checked_add(1).ok_or(Fault::Invalid)?;
        }
        self.revision = self.revision.checked_add(1).ok_or(Fault::Invalid)?;
        self.phase = phase;
        self.tag = self.auth_v4(seal, None, 0, 0, [&[]; 3], None)?;
        let s = self.guard.scope();
        let lang = self.guard.language();
        let ts = now_ms() as i64;
        let old_blob: Option<String> = if revision == 0 {
            let count = tx.execute(
                "INSERT INTO repl_checkpoints (
                    language, sid, cwd, owner, home, slot, lease,
                    epoch, revision, phase, attempt, header, reservations, tag,
                    blob_id, raw_bytes, compressed_bytes, created_at_ms, last_used_at_ms, evicted_reason
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, 'flight', ?9, x'', x'', ?10, NULL, 0, 0, ?11, ?11, NULL)
                ON CONFLICT DO NOTHING",
                params![
                    lang,
                    s.sid,
                    s.cwd,
                    s.owner,
                    s.partition.channel(),
                    s.slot(),
                    s.version(),
                    self.epoch,
                    self.attempt,
                    self.tag,
                    ts
                ],
            )?;
            if count != 1 {
                return Err(Fault::Stale);
            }
            None
        } else {
            if !matches!(shape(tx, lang, s)?, Some(true)) {
                return Err(Fault::Stale);
            }
            let prev_blob: Option<String> = tx
                .query_row(
                    "SELECT blob_id FROM repl_checkpoints
                     WHERE language=?1 AND sid=?2 AND cwd=?3 AND home IS ?4",
                    params![lang, s.sid, s.cwd, s.partition.channel()],
                    |r| r.get(0),
                )
                .optional()?
                .flatten();
            let count = tx.execute(
                "UPDATE repl_checkpoints
                 SET revision=?1, phase=?2, attempt=?3, header=x'', reservations=x'', tag=?4,
                     blob_id=NULL, raw_bytes=0, compressed_bytes=0, last_used_at_ms=?5, evicted_reason=NULL
                 WHERE language=?6 AND sid=?7 AND cwd=?8 AND epoch=?9 AND revision=?10 AND phase=?11 AND tag=?12
                   AND owner IS ?13 AND home IS ?14 AND slot IS ?15 AND lease IS ?16 AND attempt=?17",
                params![
                    self.revision,
                    phase,
                    self.attempt,
                    self.tag,
                    ts,
                    lang,
                    s.sid,
                    s.cwd,
                    self.epoch,
                    revision,
                    previous,
                    tag,
                    s.owner,
                    s.partition.channel(),
                    s.slot(),
                    s.version(),
                    attempt
                ],
            )?;
            if count != 1 {
                return Err(Fault::Stale);
            }
            prev_blob
        };
        Ok((self, old_blob))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_clean(
        mut self,
        tx: &Transaction<'_>,
        header: &[u8],
        reservations: &[u8],
        new_tag: [u8; 32],
        blob_id: &str,
        raw_bytes: u64,
        compressed_bytes: u64,
    ) -> Result<Self> {
        let (revision, previous, tag, attempt) =
            (self.revision, self.phase, self.tag, self.attempt);
        if revision == 0 {
            return Err(Fault::Stale);
        }
        self.revision = self.revision.checked_add(1).ok_or(Fault::Invalid)?;
        self.phase = "clean";
        self.tag = new_tag;
        let s = self.guard.scope();
        let lang = self.guard.language();
        if !matches!(shape(tx, lang, s)?, Some(true)) {
            return Err(Fault::Stale);
        }
        let ts = now_ms() as i64;
        let count = tx.execute(
            "UPDATE repl_checkpoints
             SET revision=?1, phase='clean', attempt=?2, header=?3, reservations=?4, tag=?5,
                 blob_id=?6, raw_bytes=?7, compressed_bytes=?8, last_used_at_ms=?9, evicted_reason=NULL
             WHERE language=?10 AND sid=?11 AND cwd=?12 AND epoch=?13 AND revision=?14 AND phase=?15 AND tag=?16
               AND owner IS ?17 AND home IS ?18 AND slot IS ?19 AND lease IS ?20 AND attempt=?21",
            params![
                self.revision,
                self.attempt,
                header,
                reservations,
                self.tag,
                blob_id,
                raw_bytes as i64,
                compressed_bytes as i64,
                ts,
                lang,
                s.sid,
                s.cwd,
                self.epoch,
                revision,
                previous,
                tag,
                s.owner,
                s.partition.channel(),
                s.slot(),
                s.version(),
                attempt
            ],
        )?;
        if count != 1 {
            return Err(Fault::Stale);
        }
        Ok(self)
    }
}

fn valid(frontier: Frontier, attempt: u64) -> bool {
    attempt > 0 && frontier.attempt == attempt && frontier.serial <= i32::MAX as u32
}

// The disk representation has no live scope guard or selected runner. Decode
// it identically for a guarded load and for the offline snapshot check.
#[derive(Clone, PartialEq, Serialize)]
struct StoredCursor {
    epoch: [u8; 16],
    revision: u64,
    attempt: u64,
    tag: [u8; 32],
}

#[derive(Clone, PartialEq, Serialize)]
struct CleanMeta {
    created_at_ms: i64,
    last_used_at_ms: i64,
    stored: StoredCursor,
    header: Vec<u8>,
    reservations: Vec<u8>,
    blob_id: String,
    raw_bytes: u64,
    compressed_bytes: u64,
}

enum LoadMeta {
    Empty,
    Lost(Reason),
    Evicted(StoredCursor, String),
    Clean(CleanMeta),
}

fn read_meta(tx: &Transaction<'_>, seal: &Seal, lang: &str, s: &Scope) -> Result<LoadMeta> {
    match shape(tx, lang, s)? {
        None => return Ok(LoadMeta::Empty),
        Some(false) => return Ok(LoadMeta::Lost(Reason::Invalid)),
        Some(true) => (),
    }
    let mut stmt = tx.prepare(
        "SELECT owner IS ?3 AND slot IS ?5 AND lease IS ?6,
                phase, epoch, revision, attempt, header, reservations, tag,
                blob_id, raw_bytes, compressed_bytes, evicted_reason, created_at_ms, last_used_at_ms
         FROM repl_checkpoints
         WHERE language=?7 AND sid=?1 AND cwd=?2 AND home IS ?4",
    )?;
    let mut rows = stmt.query(params![
        s.sid,
        s.cwd,
        s.owner,
        s.partition.channel(),
        s.slot(),
        s.version(),
        lang
    ])?;
    let row = rows.next()?.ok_or(Fault::Stale)?;
    let meta = decode_meta(row, seal, lang, s).unwrap_or(LoadMeta::Lost(Reason::Invalid));
    if rows.next()?.is_some() {
        return Err(Fault::Invalid);
    }
    Ok(meta)
}

// Called after shape() has bounded the variable-length columns in this transaction.
fn decode_meta(row: &rusqlite::Row<'_>, seal: &Seal, lang: &str, s: &Scope) -> Result<LoadMeta> {
    if !row.get::<_, bool>(0)? {
        return Err(Fault::Invalid);
    }
    let phase = row.get_ref(1)?.as_str().map_err(|_| Fault::Invalid)?;
    match phase {
        "flight" => return Ok(LoadMeta::Lost(Reason::InFlight)),
        "unavailable" => return Ok(LoadMeta::Lost(Reason::Unavailable)),
        "evicted" | "clean" => (),
        _ => return Err(Fault::Invalid),
    }
    let stored = StoredCursor {
        epoch: row.get(2)?,
        revision: row.get(3)?,
        attempt: row.get(4)?,
        tag: row.get(7)?,
    };
    if stored.revision == 0 {
        return Err(Fault::Invalid);
    }
    if phase == "evicted" {
        if stored.attempt != 0 {
            return Err(Fault::Invalid);
        }
        let reason: String = row
            .get::<_, Option<String>>(11)?
            .unwrap_or_else(|| "checkpoint pruned".into());
        seal.authenticate_evicted(
            EvictedAuthFields {
                language: lang,
                sid: &s.sid,
                cwd: &s.cwd,
                owner: s.owner.as_deref(),
                home: s.partition.channel(),
                slot: s.slot(),
                lease: s.version(),
                epoch: &stored.epoch,
                revision: stored.revision,
                phase: "evicted",
                reason: &reason,
            },
            Some(&stored.tag),
        )?;
        return Ok(LoadMeta::Evicted(stored, reason));
    }
    let blob_id: String = row.get(8)?;
    let raw_bytes = row.get(9)?;
    let compressed_bytes = row.get(10)?;
    if stored.attempt == 0
        || !matches!(row.get_ref(11)?, rusqlite::types::ValueRef::Null)
        || !sidecar::valid_blob_id(&blob_id)
        || raw_bytes == 0
        || compressed_bytes == 0
    {
        return Err(Fault::Invalid);
    }
    Ok(LoadMeta::Clean(CleanMeta {
        created_at_ms: row.get(12)?,
        last_used_at_ms: row.get(13)?,
        stored,
        header: row.get(5)?,
        reservations: row.get(6)?,
        blob_id,
        raw_bytes,
        compressed_bytes,
    }))
}

impl CleanMeta {
    pub(super) fn verify(
        self,
        objects: &dyn super::object_store::ObjectStore,
        seal: &Seal,
        lang: &str,
        scope: &Scope,
        offers: &[Offer],
    ) -> Result<VerifyResult> {
        let Self {
            stored,
            header,
            reservations,
            blob_id,
            raw_bytes,
            compressed_bytes,
            ..
        } = self;
        if sidecar::is_legacy_v2_blob_id(&blob_id) {
            return Err(Fault::Invalid);
        }
        let body = sidecar::read_sidecar_bounded_from(
            objects,
            &blob_id,
            raw_bytes,
            Some(compressed_bytes),
            MAX_BODY_HARD,
        )?;
        let StoredCursor {
            epoch,
            revision,
            attempt,
            tag,
        } = stored;
        let parts: [&[u8]; 3] = [&header, &reservations, &body];
        // Step 1 (Authenticity): verify host HMAC over metadata, header (including
        // stored ABI), reservations, and body before checking ABI compatibility.
        seal.authenticate(
            AuthV4Fields {
                language: lang,
                scope,
                epoch,
                revision,
                phase: "clean",
                attempt,
                blob_id: Some(&blob_id),
                raw_bytes,
                compressed_bytes,
            },
            parts,
            Some(&tag),
        )?;
        let Header {
            abi,
            frontier,
            generation,
            usage,
        } = serde_json::from_slice(&header).map_err(|_| Fault::Invalid)?;
        if !valid(frontier, attempt) || generation == 0 {
            return Err(Fault::Invalid);
        }
        let meta = ResumeMeta {
            generation,
            usage,
            reservations,
        };
        // Step 2 (Compatibility): compare authenticated ABI against candidate offers.
        if let Some(offer) = offers.iter().copied().find(|&o| Abi::from(o) == abi) {
            Ok(VerifyResult::Compatible(Verified(
                frontier, meta, body, offer, blob_id,
            )))
        } else {
            Ok(VerifyResult::Incompatible { meta, blob_id })
        }
    }
}

type Action = dyn FnOnce(&mut Connection, &Registry, &PersistenceConfig, &BlobStore) + Send;
pub(super) struct Command(Box<Action>);
impl Command {
    pub(super) fn execute(
        self,
        db: &mut Connection,
        registry: &Registry,
        cfg: &PersistenceConfig,
        blobs: &BlobStore,
    ) {
        (self.0)(db, registry, cfg, blobs)
    }
}

impl StateStore {
    /// Metadata only: suitable before stopping an existing daemon. Does not
    /// acquire its lock, open SQLite, or read or create a key.
    pub fn preflight_janet(
        cfg: &PersistenceConfig,
        socket: &Path,
        active_dir: Option<&Path>,
    ) -> std::result::Result<(), String> {
        Self::preflight_checkpoints(GuestId::Janet, cfg, socket, active_dir)
    }

    /// Language-neutral metadata preflight for durable REPL checkpoints.
    pub fn preflight_checkpoints(
        guest: GuestId,
        cfg: &PersistenceConfig,
        socket: &Path,
        active_dir: Option<&Path>,
    ) -> std::result::Result<(), String> {
        let guest = guest.name();
        if !cfg.enabled {
            return Err(format!("{guest} requires persistent storage"));
        }
        identity::validate_env_seal_key()?;
        if std::env::var_os("CANT_DATA_DIR")
            .is_some_and(|raw| raw.to_str().is_none() || !Path::new(&raw).is_absolute())
        {
            return Err(format!("{guest} requires an absolute UTF-8 CANT_DATA_DIR"));
        }
        let configured = cfg.resolved_data_dir();
        let dir = active_dir
            .or(configured.as_deref())
            .filter(|dir| dir.is_absolute() && dir.to_str().is_some())
            .ok_or_else(|| format!("{guest} requires an absolute UTF-8 data directory"))?;
        identity::check_files(dir, false).map_err(|_| {
            format!("{guest} requires an existing private 0700 data directory with owned, single-link store files and a private key if present")
        })?;
        let socket = crate::daemon::absolute_socket_path(socket)?;
        let lock = crate::daemon::socket_lock_path(&socket);
        identity::check_socket(dir, &socket, &lock)
            .map_err(|_| format!("Unsafe {guest} socket or lock path near persistent storage"))
    }

    fn janet_command(
        &self,
        action: impl FnOnce(&mut Connection, &Registry, &PersistenceConfig, &BlobStore) + Send + 'static,
    ) -> Result<()> {
        self.tx
            .send(StoreCmd::Janet(Command(Box::new(action))))
            .map_err(|_| Fault::Store)
    }

    // Synchronous startup only. FULL applies to this opted-in connection, including
    // reset/delete transactions, and is preserved by the pool's durability wrapper.
    // Sidecar zstd compression, streaming MAC, and fsync run off the SQLite actor.
    #[cfg(test)]
    pub(crate) fn enable_janet(&self) -> Result<()> {
        self.enable_checkpoints()
    }

    pub(crate) fn enable_checkpoints(&self) -> Result<()> {
        let dir = self.data_dir.clone().ok_or(Fault::Private)?;
        let (tx, rx) = std::sync::mpsc::channel();
        self.janet_command(move |db, reg, _, _| {
            let result = (|| {
                let seal = Seal::open(&dir, db)?;
                db.pragma_update(None, "synchronous", "FULL")?;
                let _ = db.pragma_update(Some("local"), "synchronous", "FULL");
                reg.seal.set(seal).map_err(|_| Fault::Private)
            })();
            let _ = tx.send(result);
        })?;
        rx.recv().map_err(|_| Fault::Store)?
    }

    #[cfg(test)]
    pub(crate) fn janet_guard(
        &self,
        scope: Scope,
        revoked: tokio_util::sync::CancellationToken,
        alias: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<ScopeGuard> {
        self.checkpoint_guard(JANET_LANGUAGE, scope, revoked, alias)
    }

    pub(crate) fn checkpoint_guard(
        &self,
        language: &str,
        scope: Scope,
        revoked: tokio_util::sync::CancellationToken,
        alias: Option<tokio_util::sync::CancellationToken>,
    ) -> Result<ScopeGuard> {
        self.janet.capture(language, scope, revoked, alias)
    }

    async fn checkpoint<T: Send + 'static>(
        &self,
        guard: &ScopeGuard,
        op: impl FnOnce(&Transaction<'_>, &Registry, &Seal, &PersistenceConfig) -> Result<T>
            + Send
            + 'static,
    ) -> Result<T> {
        let guard = guard.clone();
        let (reply, rx) = oneshot::channel();
        self.janet_command(move |db, reg, cfg, _| {
            let result = guard.transaction(db, |tx| {
                let seal = reg.seal.get().ok_or(Fault::Private)?;
                op(tx, reg, seal, cfg)
            });
            let _ = reply.send(result);
        })?;
        rx.await.map_err(|_| Fault::Store)?
    }

    pub(crate) async fn load(&self, guard: &ScopeGuard, offer: Offer) -> Result<Load> {
        let captured = guard.clone();
        let meta = self
            .checkpoint(guard, move |tx, _, seal, _| {
                let s = captured.scope();
                let lang = captured.language();
                let meta = read_meta(tx, seal, lang, s)?;
                if matches!(meta, LoadMeta::Clean(_)) {
                    // Only a live load refreshes LRU, never an offline check.
                    let _ = tx.execute(
                        "UPDATE repl_checkpoints SET last_used_at_ms=?1
                         WHERE language=?2 AND sid=?3 AND cwd=?4 AND home IS ?5 AND phase='clean'",
                        params![now_ms() as i64, lang, s.sid, s.cwd, s.partition.channel()],
                    );
                }
                Ok(meta)
            })
            .await?;

        let cursor = |phase, stored: &StoredCursor| Cursor {
            guard: guard.clone(),
            abi: Abi::from(offer),
            epoch: stored.epoch,
            revision: stored.revision,
            phase,
            attempt: stored.attempt,
            tag: stored.tag,
        };
        let clean = match meta {
            LoadMeta::Empty => {
                return Ok(Load::Empty(cursor(
                    "empty",
                    &StoredCursor {
                        epoch: *uuid::Uuid::new_v4().as_bytes(),
                        revision: 0,
                        attempt: 0,
                        tag: [0; 32],
                    },
                )))
            }
            LoadMeta::Lost(reason) => return Ok(Load::Lost(reason)),
            // Preserve the tombstone until begin() transitions it via CAS.
            LoadMeta::Evicted(stored, reason) => {
                return Ok(Load::Evicted {
                    cursor: cursor("evicted", &stored),
                    reason,
                })
            }
            LoadMeta::Clean(clean) => clean,
        };
        let Some(objects) = self.objects() else {
            return Ok(Load::Lost(Reason::Invalid));
        };
        let registry = std::sync::Arc::clone(&self.janet);
        let cursor = cursor("clean", &clean.stored);
        tokio::task::spawn_blocking(move || {
            let guard = &cursor.guard;
            if guard.is_revoked() {
                return Err(Fault::Stale);
            }
            let seal = registry.seal().ok_or(Fault::Private)?;
            let outcome = match clean.verify(
                objects.as_ref(),
                seal,
                guard.language(),
                guard.scope(),
                &[offer],
            ) {
                Ok(outcome) => outcome,
                Err(_) => return Ok(Load::Lost(Reason::Invalid)),
            };
            if guard.is_revoked() {
                return Err(Fault::Stale);
            }
            match outcome {
                VerifyResult::Compatible(verified) => Ok(Load::Clean(cursor, verified)),
                VerifyResult::Incompatible { meta, blob_id } => Ok(Load::Upgraded {
                    cursor,
                    meta,
                    blob_id,
                }),
            }
        })
        .await
        .map_err(|_| Fault::Store)?
    }

    /// Atomically transition a clean, HMAC-authenticated checkpoint that failed
    /// forward-compatibility (ABI or builtin catalog upgrade, with matching
    /// `MountId`) into an authenticated `phase = 'evicted'` tombstone (`attempt = 0`),
    /// deleting the obsolete sidecar blob so the workspace starts fresh cleanly.
    pub(crate) async fn transition_upgraded(
        &self,
        guard: &ScopeGuard,
        mut cursor: Cursor,
        blob_id: String,
        reason: &str,
    ) -> Result<Cursor> {
        if !guard.same_epoch(&cursor.guard)
            || cursor.phase != "clean"
            || reason.len() > MAX_EVICTED_REASON
        {
            return Err(Fault::Stale);
        }
        let reason_owned = reason.to_owned();
        let expected_rev = cursor.revision;
        let expected_attempt = cursor.attempt;
        let expected_tag = cursor.tag;
        let next_revision = expected_rev.checked_add(1).ok_or(Fault::Invalid)?;
        let next = self
            .checkpoint(guard, move |tx, _, seal, _| {
                let s = cursor.guard.scope();
                let lang = cursor.guard.language();
                if !matches!(shape(tx, lang, s)?, Some(true)) {
                    return Err(Fault::Stale);
                }
                let tag = seal.authenticate_evicted(
                    EvictedAuthFields {
                        language: lang,
                        sid: &s.sid,
                        cwd: &s.cwd,
                        owner: s.owner.as_deref(),
                        home: s.partition.channel(),
                        slot: s.slot(),
                        lease: s.version(),
                        epoch: &cursor.epoch,
                        revision: next_revision,
                        phase: "evicted",
                        reason: &reason_owned,
                    },
                    None,
                )?;
                let count = tx.execute(
                    "UPDATE repl_checkpoints
                     SET revision=?1, phase='evicted', attempt=0, header=x'', reservations=x'',
                         tag=?2, blob_id=NULL, raw_bytes=0, compressed_bytes=0,
                         last_used_at_ms=?3, evicted_reason=?4
                     WHERE language=?5 AND sid=?6 AND cwd=?7 AND epoch=?8 AND revision=?9
                       AND phase='clean' AND tag=?10 AND owner IS ?11 AND home IS ?12
                       AND slot IS ?13 AND lease IS ?14 AND attempt=?15",
                    params![
                        next_revision,
                        tag,
                        now_ms() as i64,
                        reason_owned,
                        lang,
                        s.sid,
                        s.cwd,
                        cursor.epoch,
                        expected_rev,
                        expected_tag,
                        s.owner,
                        s.partition.channel(),
                        s.slot(),
                        s.version(),
                        expected_attempt
                    ],
                )?;
                if count != 1 {
                    return Err(Fault::Stale);
                }
                cursor.revision = next_revision;
                cursor.phase = "evicted";
                cursor.attempt = 0;
                cursor.tag = tag;
                Ok(cursor)
            })
            .await?;
        if let Some(objects) = self.objects() {
            let _ = sidecar::delete_sidecar_from(objects.as_ref(), &blob_id);
        }
        Ok(next)
    }

    pub(crate) async fn begin(
        &self,
        guard: &ScopeGuard,
        cursor: &Cursor,
        attempt: u64,
    ) -> Result<Flight> {
        if !guard.same_epoch(&cursor.guard) || cursor.attempt.checked_add(1) != Some(attempt) {
            return Err(Fault::Stale);
        }
        let next = cursor.clone();
        let (flight_cursor, old_blob) = self
            .checkpoint(guard, move |tx, _, seal, _| {
                next.advance_empty(tx, seal, "flight")
            })
            .await?;
        if let (Some(objects), Some(blob_id)) = (self.objects(), old_blob) {
            let _ = sidecar::delete_sidecar_from(objects.as_ref(), &blob_id);
        }
        Ok(Flight(flight_cursor))
    }

    pub(crate) async fn finish(
        &self,
        guard: &ScopeGuard,
        Flight(cursor): Flight,
        save: Save,
    ) -> Result<Outcome> {
        if !guard.same_epoch(&cursor.guard) {
            return Err(Fault::Stale);
        }
        let Save::Image {
            offer,
            frontier,
            meta,
            body,
        } = save
        else {
            let (next, old_blob) = self
                .checkpoint(guard, move |tx, _, seal, _| {
                    cursor.advance_empty(tx, seal, "unavailable")
                })
                .await?;
            if let (Some(objects), Some(blob_id)) = (self.objects(), old_blob) {
                let _ = sidecar::delete_sidecar_from(objects.as_ref(), &blob_id);
            }
            return Ok(Outcome::LiveOnly {
                cursor: next,
                quota: None,
            });
        };

        if Abi::from(offer) != cursor.abi
            || !valid(frontier, cursor.attempt)
            || meta.generation == 0
            || !(1..=MAX_BODY_HARD).contains(&body.len())
        {
            return Err(Fault::Invalid);
        }

        // If reservations exceed the per-row cap, transition cleanly to LiveOnly without writing a sidecar.
        if meta.reservations.len() > MAX_RESERVATIONS {
            let raw_plus_res = (body.len() + meta.reservations.len()) as u64;
            let (next, cap, old_blob) = self
                .checkpoint(guard, move |tx, _, seal, cfg| {
                    let cap = effective_checkpoint_cap(cfg);
                    let (next, old_blob) = cursor.advance_empty(tx, seal, "unavailable")?;
                    Ok((next, cap, old_blob))
                })
                .await?;
            if let (Some(objects), Some(blob_id)) = (self.objects(), old_blob) {
                let _ = sidecar::delete_sidecar_from(objects.as_ref(), &blob_id);
            }
            return Ok(Outcome::LiveOnly {
                cursor: next,
                quota: Some((raw_plus_res, cap)),
            });
        }

        let header = serde_json::to_vec(&Header {
            abi: cursor.abi,
            frontier,
            generation: meta.generation,
            usage: meta.usage,
        })
        .map_err(|_| Fault::Invalid)?;
        if header.len() > MAX_HEADER {
            return Err(Fault::Invalid);
        }

        let next_revision = cursor.revision.checked_add(1).ok_or(Fault::Invalid)?;
        let raw_bytes = body.len() as u64;
        let blob_id = sidecar::fresh_blob_id();
        let objects = self.objects().ok_or(Fault::Private)?;
        let registry = std::sync::Arc::clone(&self.janet);
        let guard_bg = guard.clone();
        let cursor_bg = cursor.clone();
        let header_bg = header.clone();
        let reservations_bg = meta.reservations.clone();
        let blob_id_bg = blob_id.clone();
        let objects_bg = std::sync::Arc::clone(&objects);

        // Off-actor: zstd compression + fsync + atomic rename FIRST so exact compressed_bytes
        // is authenticated into the streaming v4 HMAC.
        let (new_tag, compressed_bytes) = tokio::task::spawn_blocking(move || {
            if guard_bg.is_revoked() {
                return Err(Fault::Stale);
            }
            let seal = registry.seal().ok_or(Fault::Private)?;
            let compressed = sidecar::write_sidecar_to(objects_bg.as_ref(), &blob_id_bg, &body)?;
            let tag_res = seal.authenticate(
                AuthV4Fields {
                    language: cursor_bg.guard.language(),
                    scope: cursor_bg.guard.scope(),
                    epoch: cursor_bg.epoch,
                    revision: next_revision,
                    phase: "clean",
                    attempt: cursor_bg.attempt,
                    blob_id: Some(&blob_id_bg),
                    raw_bytes,
                    compressed_bytes: compressed,
                },
                [&header_bg, &reservations_bg, &body],
                None,
            );
            drop(body);
            let tag = match tag_res {
                Ok(t) => t,
                Err(e) => {
                    let _ = sidecar::delete_sidecar_from(objects_bg.as_ref(), &blob_id_bg);
                    return Err(e);
                }
            };
            if guard_bg.is_revoked() {
                let _ = sidecar::delete_sidecar_from(objects_bg.as_ref(), &blob_id_bg);
                return Err(Fault::Stale);
            }
            Ok((tag, compressed))
        })
        .await
        .map_err(|_| Fault::Store)??;

        // Fast metadata-only transaction on the SQLite actor with commit-time 4-tier LRU eviction.
        let blob_id_tx = blob_id.clone();
        let commit_res = self
            .checkpoint(guard, move |tx, reg, seal, cfg| {
                let cap = effective_checkpoint_cap(cfg);
                let max_comp = sidecar::max_compressed_bytes(MAX_BODY_HARD) as i64;
                // Any malformed row closes the budget immediately without casting `cap` to i64
                // or risking SQLite integer sum overflow.
                let has_malformed: bool = tx.query_row(
                    "SELECT EXISTS(
                         SELECT 1 FROM repl_checkpoints
                         WHERE typeof(reservations)!='blob' OR octet_length(reservations)>?1
                            OR typeof(compressed_bytes)!='integer' OR compressed_bytes<0 OR compressed_bytes>?2
                            OR typeof(raw_bytes)!='integer' OR raw_bytes<0 OR raw_bytes>?3
                            OR (phase='clean' AND (typeof(blob_id)!='text' OR octet_length(blob_id)>?4))
                     )",
                    params![MAX_RESERVATIONS, max_comp, MAX_BODY_HARD as i64, MAX_BLOB_ID],
                    |r| r.get(0),
                )?;
                if has_malformed {
                    let mut evicted_blobs = Vec::new();
                    let (next, prev_blob) = cursor.advance_empty(tx, seal, "unavailable")?;
                    if let Some(b) = prev_blob {
                        evicted_blobs.push(b);
                    }
                    return Ok((
                        Outcome::LiveOnly {
                            cursor: next,
                            quota: Some((compressed_bytes, cap)),
                        },
                        evicted_blobs,
                        true,
                    ));
                }

                let used: u64 = {
                    let mut stmt = tx.prepare(
                        "SELECT compressed_bytes FROM repl_checkpoints WHERE phase='clean'",
                    )?;
                    let rows = stmt.query_map([], |r| r.get::<_, i64>(0))?;
                    let mut sum = 0u64;
                    for row in rows {
                        sum = sum.saturating_add(row?.max(0) as u64);
                    }
                    sum
                };

                let mut evicted_blobs: Vec<String> = Vec::new();
                let mut effective_used = used;

                if compressed_bytes > cap.saturating_sub(effective_used) {
                    let needed = effective_used
                        .saturating_add(compressed_bytes)
                        .saturating_sub(cap);
                    let candidates = collect_evictable_candidates(tx, reg, now_ms())?;
                    let total_evictable: u64 = candidates
                        .iter()
                        .map(|c| c.compressed_bytes)
                        .fold(0u64, u64::saturating_add);
                    if total_evictable >= needed {
                        let mut freed = 0u64;
                        for cand in candidates {
                            if freed >= needed {
                                break;
                            }
                            if cand.tier == 1 {
                                if let Some(b) = mark_hibernated_evicted(
                                    tx,
                                    seal,
                                    &cand,
                                    "checkpoint pruned after disk cap",
                                )
                                .map_err(|_| Fault::Store)?
                                {
                                    evicted_blobs.push(b);
                                }
                            } else {
                                let deleted = tx.execute(
                                    "DELETE FROM repl_checkpoints WHERE rowid = ?1 AND phase = 'clean'",
                                    params![cand.rowid],
                                )?;
                                if deleted == 1 {
                                    if let Some(b) = cand.blob_id {
                                        evicted_blobs.push(b);
                                    }
                                }
                            }
                            freed = freed.saturating_add(cand.compressed_bytes);
                        }
                        effective_used = effective_used.saturating_sub(freed);
                    }
                }

                if compressed_bytes <= cap.saturating_sub(effective_used) {
                    let next = cursor.commit_clean(
                        tx,
                        &header,
                        &meta.reservations,
                        new_tag,
                        &blob_id_tx,
                        raw_bytes,
                        compressed_bytes,
                    )?;
                    Ok((Outcome::Clean(next), evicted_blobs, false))
                } else {
                    let attempted = effective_used.saturating_add(compressed_bytes);
                    let (next, prev_blob) = cursor.advance_empty(tx, seal, "unavailable")?;
                    if let Some(b) = prev_blob {
                        evicted_blobs.push(b);
                    }
                    Ok((
                        Outcome::LiveOnly {
                            cursor: next,
                            quota: Some((attempted, cap)),
                        },
                        evicted_blobs,
                        true,
                    ))
                }
            })
            .await;

        match commit_res {
            Ok((outcome, evicted_blobs, discard_new)) => {
                if discard_new {
                    let _ = sidecar::delete_sidecar_from(objects.as_ref(), &blob_id);
                }
                sidecar::delete_sidecars_from(Some(objects.as_ref()), &evicted_blobs);
                Ok(outcome)
            }
            Err(err) => {
                let _ = sidecar::delete_sidecar_from(objects.as_ref(), &blob_id);
                Err(err)
            }
        }
    }

    pub(crate) async fn forget(&self, guard: &ScopeGuard) -> Result<()> {
        let guard = guard.clone();
        let (reply, rx) = oneshot::channel();
        let objects = self.objects();
        self.janet_command(move |db, _, _, _| {
            let result = guard.transaction(db, |tx| {
                let s = guard.scope();
                super::delete_checkpoints(
                    tx,
                    "language=?1 AND sid=?2 AND cwd=?3 AND home IS ?4",
                    params![guard.language(), s.sid, s.cwd, s.partition.channel()],
                )
                .map_err(|_| Fault::Store)
            });
            let res = match result {
                Ok(blobs) => {
                    sidecar::delete_sidecars_from(objects.as_deref(), &blobs);
                    // All queued users share this epoch. Never retire a later reattachment.
                    guard.retire();
                    Ok(())
                }
                Err(e) => Err(e),
            };
            let _ = reply.send(res);
        })?;
        rx.await.map_err(|_| Fault::Store)?
    }

    pub(crate) fn send_janet_frame(
        &self,
        guard: &ScopeGuard,
        frame: Box<super::context::NewContextFrame>,
    ) {
        if !guard.is_managed() {
            return;
        }
        let guard = guard.clone();
        let _ = self.janet_command(move |db, _, cfg, blobs| {
            let _ = guard.transaction(db, |tx| {
                super::apply_op(
                    tx,
                    blobs,
                    &StoreOp::AppendContextFrame(frame),
                    cfg.max_context_frames_per_session,
                )
                .map_err(|_| Fault::Store)
            });
        });
    }
}

#[test]
fn janet_preflight_is_metadata_only_and_rejects_unsafe_paths() {
    if crate::daemon::launch_tests::run_isolated(
        "store::checkpoints::janet_preflight_is_metadata_only_and_rejects_unsafe_paths",
    ) {
        return;
    }
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().canonicalize().unwrap().join("private");
    let mut cfg = PersistenceConfig {
        data_dir: Some(dir.clone()),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let check = |cfg: &PersistenceConfig| StateStore::preflight_janet(cfg, &dir.join("rpc"), None);
    assert!(check(&cfg).is_err());
    assert!(!dir.exists());
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(check(&cfg).is_err());
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    cfg.enabled = false;
    assert!(check(&cfg).is_err());
    cfg.enabled = true;
    check(&cfg).unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    let alias = temp.path().join("alias");
    symlink(&dir, &alias).unwrap();
    assert!(identity::check_files(&alias, false).is_err());
    let bind = |socket: &Path| StateStore::preflight_janet(&cfg, socket, None);
    for name in identity::STORE_FILES {
        assert!(bind(&dir.join(name)).is_err());
        assert!(bind(&alias.join(name).join("rpc")).is_err());
    }
    let lock = dir.join("rpc.lock");
    symlink(dir.join("janet.key"), &lock).unwrap();
    assert!(bind(&dir.join("rpc")).is_err());
    assert!(bind(&dir.join("new/../rpc")).is_err());
    fs::remove_file(lock).unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    let outside = temp.path().join("other");
    fs::write(&outside, [0; 32]).unwrap();
    for name in identity::STORE_FILES {
        let file = dir.join(name);
        symlink(&outside, &file).unwrap();
        assert!(check(&cfg).is_err());
        fs::remove_file(&file).unwrap();
        fs::hard_link(&outside, &file).unwrap();
        assert!(check(&cfg).is_err());
        fs::remove_file(&file).unwrap();
    }
    let key = dir.join("janet.key");
    fs::write(&key, [0; 31]).unwrap();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(check(&cfg).is_err());
    fs::write(&key, [0; 32]).unwrap();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(check(&cfg).is_err());
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    check(&cfg).unwrap();
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
}
