//! Append-only durable context frame log, lazy observation-masked slicing, and immutable checkpoints.

use super::blobs::{middle_truncate_utf8, BlobStore};
use super::record_blob_meta;
use crate::pool::runtime::redact;
use cant_protocol::daemon::{CheckpointBriefSource, CheckpointTelemetry};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::ops::Range;

/// Safe upper bound per durable frame body (256 KiB after secret redaction).
pub const MAX_FRAME_BODY_BYTES: usize = 256 * 1024;
/// Hard ceiling on rendered `seedText` bytes (512 KiB, well under the 2 MiB runner frame limit).
pub const MAX_SEED_BYTES: usize = 512 * 1024;
/// Hard ceiling on JSON-encoded `seedText` bytes (1.5 MiB) so escaped control chars never breach the 2 MiB runner frame limit.
pub const MAX_SEED_JSON_BYTES: usize = 1_536 * 1024;
/// Maximum preview length for checkpoint briefs in `(ctx/checkpoints)` list rows (full brief via `ctx/inspect`).
pub const MAX_CHECKPOINT_LIST_BRIEF_BYTES: usize = 256;
/// Maximum preview length for one-line frame summaries.
const MAX_SUMMARY_CHARS: usize = 160;
/// Maximum checkpoints retained per session (active & pending rotation targets are always kept).
const MAX_CHECKPOINTS_PER_SESSION: usize = 100;
/// Minimum contiguous run of unpinned non-error `ReplEval` stubs required to fold into one burst line.
const REPL_BURST_MIN_LEN: usize = 3;
/// Maximum byte length of an inlined `room/digest` snapshot line in checkpoint headers.
const MAX_INLINE_DIGEST_BYTES: usize = 600;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameKind {
    User,
    Assistant,
    ReplEval,
    Receipt,
    Digest,
    Fold,
}

impl FrameKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::ReplEval => "repl_eval",
            Self::Receipt => "receipt",
            Self::Digest => "digest",
            Self::Fold => "fold",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "user" => Some(Self::User),
            "assistant" => Some(Self::Assistant),
            "repl_eval" | "repl-eval" | "repl" => Some(Self::ReplEval),
            "receipt" => Some(Self::Receipt),
            "digest" => Some(Self::Digest),
            "fold" => Some(Self::Fold),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointTrigger {
    Manual,
    AutoThreshold,
    ReplRecycle,
}

impl CheckpointTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::AutoThreshold => "auto_threshold",
            Self::ReplRecycle => "repl_recycle",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "manual" => Some(Self::Manual),
            "auto_threshold" => Some(Self::AutoThreshold),
            "repl_recycle" => Some(Self::ReplRecycle),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameMode {
    Full,
    Stub,
    Fold,
}

/// Cheap frame metadata row returned by `(ctx/log)` (never hydrates raw body).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextFrameMeta {
    pub id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    pub seq: u64,
    pub kind: FrameKind,
    pub summary: String,
    pub byte_len: usize,
    pub approx_tokens: usize,
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refs: Option<Value>,
    pub created_at_ms: u64,
}

/// Full lossless durable frame returned by `(ctx/frame id)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextFrame {
    #[serde(flatten)]
    pub meta: ContextFrameMeta,
    pub body: String,
}

#[derive(Debug, Clone)]
pub struct NewContextFrame {
    pub session_id: String,
    pub channel_id: Option<String>,
    pub kind: FrameKind,
    pub summary: Option<String>,
    pub body: String,
    pub pinned: bool,
    pub refs: Option<Value>,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckpointFrameRef {
    pub id: String,
    pub mode: FrameMode,
    pub approx_tokens: usize,
    pub kind: FrameKind,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub pinned: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextCheckpointMeta {
    pub id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_cp_id: Option<String>,
    pub brief: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest_rev: Option<u64>,
    pub total_approx_tokens: usize,
    pub full_count: usize,
    pub stub_count: usize,
    pub folded_count: usize,
    #[serde(default)]
    pub burst_folded_count: usize,
    pub pins_count: usize,
    #[serde(default)]
    pub brief_source: CheckpointBriefSource,
    #[serde(default)]
    pub digest_inlined: bool,
    pub trigger: CheckpointTrigger,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextCheckpoint {
    pub id: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_cp_id: Option<String>,
    pub brief: String,
    pub projected_seed: String,
    pub frame_refs: Vec<CheckpointFrameRef>,
    pub pins: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest_rev: Option<u64>,
    pub total_approx_tokens: usize,
    #[serde(default)]
    pub burst_folded_count: usize,
    #[serde(default)]
    pub brief_source: CheckpointBriefSource,
    #[serde(default)]
    pub digest_inlined: bool,
    pub trigger: CheckpointTrigger,
    pub created_at_ms: u64,
}

impl ContextCheckpoint {
    pub fn counts(&self) -> (usize, usize, usize) {
        let mut full = 0;
        let mut stub = 0;
        let mut folded = 0;
        for r in &self.frame_refs {
            match r.mode {
                FrameMode::Full => full += 1,
                FrameMode::Stub => stub += 1,
                FrameMode::Fold => folded += 1,
            }
        }
        (full, stub, folded)
    }

    pub fn pins_count(&self) -> usize {
        self.pins.as_object().map_or(0, Map::len)
    }

    pub fn telemetry(&self) -> CheckpointTelemetry {
        let (full_count, stub_count, folded_count) = self.counts();
        CheckpointTelemetry {
            checkpoint_id: self.id.clone(),
            trigger: self.trigger.as_str().to_owned(),
            seed_tokens: self.total_approx_tokens as u64,
            full_count: full_count.min(u32::MAX as usize) as u32,
            stub_count: stub_count.min(u32::MAX as usize) as u32,
            folded_count: folded_count.min(u32::MAX as usize) as u32,
            burst_folded_count: self.burst_folded_count.min(u32::MAX as usize) as u32,
            pins_count: self.pins_count().min(u32::MAX as usize) as u32,
            brief_source: self.brief_source,
            digest_inlined: self.digest_inlined,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedCheckpointTelemetry {
    #[serde(default)]
    brief_source: CheckpointBriefSource,
    #[serde(default)]
    burst_folded_count: usize,
    #[serde(default)]
    digest_inlined: bool,
}

fn parse_persisted_telemetry(
    raw: Option<&str>,
    brief: &str,
    trigger: CheckpointTrigger,
    projected_seed: Option<&str>,
) -> PersistedCheckpointTelemetry {
    if let Some(json_str) = raw.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(parsed) = serde_json::from_str::<PersistedCheckpointTelemetry>(json_str) {
            return parsed;
        }
    }
    let brief_source = if brief.trim().is_empty() {
        CheckpointBriefSource::Empty
    } else if trigger == CheckpointTrigger::Manual {
        CheckpointBriefSource::Manual
    } else {
        CheckpointBriefSource::Carried
    };
    let digest_inlined = projected_seed.is_some_and(|s| s.contains("\nRoom digest: "));
    PersistedCheckpointTelemetry {
        brief_source,
        burst_folded_count: 0,
        digest_inlined,
    }
}

#[derive(Debug, Clone)]
pub struct SliceOptions {
    pub recent_full_frames: usize,
    pub max_seed_tokens: usize,
    pub header_label: String,
    pub brief: Option<String>,
    /// Optional carried-forward `(checkpoint_id, brief)` from a prior checkpoint.
    pub prior_brief: Option<(String, String)>,
    pub pins: Option<Map<String, Value>>,
    pub digest_rev: Option<u64>,
    /// Optional compact, redacted `room/digest` snapshot to inline in the header when budget permits.
    pub digest_snapshot: Option<String>,
    /// When `since_cp_id` is set, carry forward earlier `pinned = 1` frames as well.
    pub carry_pinned: bool,
    /// Optional turn sequence to exclude (used by non-native ContextReplay to omit the live claimed turn).
    pub exclude_turn_seq: Option<u64>,
}

impl Default for SliceOptions {
    fn default() -> Self {
        Self {
            recent_full_frames: 8,
            max_seed_tokens: 12_000,
            header_label: "slice".into(),
            brief: None,
            prior_brief: None,
            pins: None,
            digest_rev: None,
            digest_snapshot: None,
            carry_pinned: false,
            exclude_turn_seq: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SliceProjection {
    pub frames: Vec<CheckpointFrameRef>,
    pub seed_text: String,
    pub total_approx_tokens: usize,
    pub full_count: usize,
    pub stub_count: usize,
    pub folded_count: usize,
    #[serde(default)]
    pub burst_folded_count: usize,
    #[serde(default)]
    pub digest_inlined: bool,
}

#[derive(Debug, Clone)]
pub struct CreateCheckpointRequest {
    pub session_id: String,
    pub channel_id: Option<String>,
    pub parent_cp_id: Option<String>,
    pub since_cp_id: Option<String>,
    pub brief: String,
    pub pins: Map<String, Value>,
    pub digest_rev: Option<u64>,
    pub digest_snapshot: Option<String>,
    pub brief_source: Option<CheckpointBriefSource>,
    pub recent_full_frames: usize,
    pub max_seed_tokens: usize,
    pub trigger: CheckpointTrigger,
    pub created_at_ms: u64,
}

pub fn approx_tokens(byte_len: usize) -> usize {
    byte_len.saturating_add(3) / 4
}

/// Recursively redact credentials from all object keys and JSON string values.
pub fn redact_json_value(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String(redact(s.clone())),
        Value::Array(items) => Value::Array(items.iter().map(redact_json_value).collect()),
        Value::Object(map) => Value::Object(redact_pins(map)),
        other => other.clone(),
    }
}

/// Recursively redact credentials from a workspace pin map (both keys and nested string values).
pub fn redact_pins(pins: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::with_capacity(pins.len());
    for (k, v) in pins {
        out.insert(redact(k.clone()), redact_json_value(v));
    }
    out
}

pub fn make_summary(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_ws = false;
    let mut chars = 0usize;
    for ch in raw.trim().chars() {
        if ch.is_whitespace() {
            if !prev_ws && !out.is_empty() {
                if chars >= MAX_SUMMARY_CHARS {
                    out.push('…');
                    break;
                }
                out.push(' ');
                chars += 1;
                prev_ws = true;
            }
        } else {
            if chars >= MAX_SUMMARY_CHARS {
                out.push('…');
                break;
            }
            out.push(ch);
            chars += 1;
            prev_ws = false;
        }
    }
    out
}

fn format_tokens_short(tokens: usize) -> String {
    if tokens >= 1000 {
        format!("{:.1}k tok", tokens as f64 / 1000.0)
    } else {
        format!("{tokens} tok")
    }
}

/// Apply credential redaction and a single effective byte cap (`min(MAX_FRAME_BODY_BYTES, max_blob_bytes)`)
/// so stored bytes, metadata `byte_len`, `approx_tokens`, and paging always agree.
fn sanitize_body(raw: &str, max_blob_bytes: usize) -> String {
    let redacted = redact(raw.to_owned());
    let effective_cap = MAX_FRAME_BODY_BYTES.min(max_blob_bytes.max(1));
    if redacted.len() > effective_cap {
        middle_truncate_utf8(&redacted, effective_cap)
    } else {
        redacted
    }
}

fn short_id(prefix: &str, parts: &[&[u8]], salt: u64) -> String {
    let mut hasher = blake3::Hasher::new();
    for p in parts {
        hasher.update(p);
        hasher.update(&[0xff]);
    }
    if salt > 0 {
        hasher.update(&salt.to_le_bytes());
    }
    let hex = hasher.finalize().to_hex();
    format!("{prefix}-{}", &hex[..12])
}

pub(super) fn next_frame_seq(conn: &Connection, session_id: &str) -> Result<i64, String> {
    conn.query_row(
        "SELECT COALESCE(MAX(frame_seq), 0) + 1 FROM session_events WHERE session_id = ?1 AND frame_seq IS NOT NULL",
        params![session_id],
        |r| r.get(0),
    )
    .map_err(|e| format!("next frame seq: {e}"))
}

pub(super) fn allocate_frame_id(
    conn: &Connection,
    session_id: &str,
    next_seq: i64,
    kind: &str,
    created_at_ms: u64,
    body: &str,
) -> Result<String, String> {
    let seq_bytes = next_seq.to_le_bytes();
    let ts_bytes = created_at_ms.to_le_bytes();
    let mut id = short_id(
        "f",
        &[
            session_id.as_bytes(),
            &seq_bytes,
            kind.as_bytes(),
            &ts_bytes,
            body.as_bytes(),
        ],
        0,
    );
    let mut salt = 1u64;
    while conn
        .query_row(
            "SELECT 1 FROM session_events WHERE frame_id = ?1",
            params![id],
            |_| Ok(()),
        )
        .optional()
        .map_err(|e| format!("check frame id collision: {e}"))?
        .is_some()
    {
        id = short_id(
            "f",
            &[
                session_id.as_bytes(),
                &seq_bytes,
                kind.as_bytes(),
                &ts_bytes,
            ],
            salt,
        );
        salt = salt.saturating_add(1);
    }
    Ok(id)
}

pub(super) fn make_redacted_summary(text: &str) -> String {
    make_summary(&redact(text.to_owned()))
}

pub(super) fn estimate_tokens(byte_len: usize) -> usize {
    approx_tokens(byte_len)
}

/// Append one immutable context frame and run bounded per-session retention GC.
/// Pinned frames, frames referenced by any checkpoint, and transitive source frames
/// of surviving `fold` frames are never evicted.
pub(super) fn append_frame(
    conn: &Connection,
    blobs: &BlobStore,
    req: &NewContextFrame,
    max_unpinned_frames: usize,
) -> Result<ContextFrameMeta, String> {
    let body = sanitize_body(&req.body, blobs.max_blob_bytes());
    let payload = blobs.put_lossless_text(&body)?;
    if let Some(ref hash) = payload.blob_hash {
        record_blob_meta(conn, hash, payload.raw_bytes, payload.compressed_bytes);
    }
    let byte_len = payload.raw_bytes;
    let tokens = approx_tokens(byte_len);
    let summary = req
        .summary
        .as_deref()
        .map(|s| make_summary(&redact(s.to_owned())))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| make_summary(&body));
    let refs_redacted = req.refs.as_ref().map(redact_json_value);
    let refs_json = refs_redacted
        .as_ref()
        .map(|v| serde_json::to_string(v).map_err(|e| format!("serialize frame refs: {e}")))
        .transpose()?;

    let next_seq = next_frame_seq(conn, &req.session_id)?;
    let id = allocate_frame_id(
        conn,
        &req.session_id,
        next_seq,
        req.kind.as_str(),
        req.created_at_ms,
        &body,
    )?;

    conn.execute(
        "INSERT INTO session_events (
            session_id, channel_id, event_kind, in_context,
            frame_id, frame_seq, frame_kind,
            summary, body, body_blob_hash, byte_len, approx_tokens,
            pinned, refs_json, created_at_ms
         ) VALUES (?1, ?2, 'context_frame', 1, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            req.session_id,
            req.channel_id,
            id,
            next_seq,
            req.kind.as_str(),
            summary,
            payload.inline_text,
            payload.blob_hash,
            byte_len as i64,
            tokens as i64,
            if req.pinned { 1i64 } else { 0i64 },
            refs_json,
            req.created_at_ms as i64,
        ],
    )
    .map_err(|e| format!("insert context frame: {e}"))?;

    if max_unpinned_frames > 0 {
        prune_session_frames(conn, &req.session_id, max_unpinned_frames)?;
    }

    Ok(ContextFrameMeta {
        id,
        session_id: req.session_id.clone(),
        channel_id: req.channel_id.clone(),
        seq: next_seq.max(0) as u64,
        kind: req.kind,
        summary,
        byte_len,
        approx_tokens: tokens,
        pinned: req.pinned,
        refs: refs_redacted,
        created_at_ms: req.created_at_ms,
    })
}

/// Bounded per-session retention GC.
/// Protects:
/// 1. All pinned frames (`pinned = 1`)
/// 2. The newest `max_unpinned_frames` unpinned frames
/// 3. All frames cited in any checkpoint's `frame_refs_json`
/// 4. Transitively, all `foldedIds` cited by any surviving `fold` frame
pub(super) fn prune_session_frames(
    conn: &Connection,
    session_id: &str,
    max_unpinned_frames: usize,
) -> Result<usize, String> {
    const PROTECTED_CTE: &str = "WITH RECURSIVE protected(id) AS (
                 SELECT frame_id FROM session_events
                 WHERE session_id = ?1 AND in_context = 1 AND pinned = 1
                 UNION
                 SELECT frame_id FROM (
                     SELECT frame_id FROM session_events
                     WHERE session_id = ?1 AND in_context = 1 AND pinned = 0
                     ORDER BY frame_seq DESC
                     LIMIT ?2
                 )
                 UNION
                 SELECT json_extract(je.value, '$.id')
                 FROM context_checkpoints cp, json_each(cp.frame_refs_json) je
                 WHERE cp.session_id = ?1
                 UNION
                 SELECT je.value
                 FROM protected p
                 JOIN session_events f ON f.frame_id = p.id AND f.session_id = ?1 AND f.in_context = 1 AND f.frame_kind = 'fold'
                 JOIN json_each(f.refs_json, '$.foldedIds') je
                 WHERE f.refs_json IS NOT NULL
             )";
    let deleted = conn
        .execute(
            &format!(
                "{PROTECTED_CTE}
                 DELETE FROM session_events
                 WHERE session_id = ?1
                   AND event_kind = 'context_frame'
                   AND in_context = 1
                   AND frame_id NOT IN (SELECT id FROM protected)"
            ),
            params![session_id, max_unpinned_frames as i64],
        )
        .map_err(|e| format!("prune context frames: {e}"))?;
    let demoted = conn
        .execute(
            &format!(
                "{PROTECTED_CTE}
                 UPDATE session_events
                 SET in_context = 0, frame_id = NULL, frame_seq = NULL, frame_kind = NULL, pinned = 0
                 WHERE session_id = ?1
                   AND event_kind = 'turn'
                   AND in_context = 1
                   AND frame_id NOT IN (SELECT id FROM protected)"
            ),
            params![session_id, max_unpinned_frames as i64],
        )
        .map_err(|e| format!("demote pruned turn context frames: {e}"))?;
    Ok(deleted + demoted)
}

fn since_cutoff_seq(conn: &Connection, session_id: &str, since_cp_id: &str) -> Result<u64, String> {
    let row: Option<(String, i64)> = conn
        .query_row(
            "SELECT frame_refs_json, created_at_ms FROM context_checkpoints
             WHERE id = ?1 AND session_id = ?2",
            params![since_cp_id, session_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|e| format!("lookup checkpoint {since_cp_id}: {e}"))?;
    let Some((refs_json, created_at_ms)) = row else {
        return Err(format!(
            "Unknown or inaccessible checkpoint '{since_cp_id}'."
        ));
    };
    let max_ref_seq: Option<i64> = conn
        .query_row(
            "SELECT MAX(f.frame_seq)
             FROM session_events f
             WHERE f.session_id = ?1
               AND f.in_context = 1
               AND f.frame_id IN (
                   SELECT json_extract(je.value, '$.id')
                   FROM json_each(?2) je
               )",
            params![session_id, refs_json],
            |r| r.get(0),
        )
        .map_err(|e| format!("resolve checkpoint frame seq: {e}"))?;
    if let Some(seq) = max_ref_seq {
        return Ok(seq.max(0) as u64);
    }
    let fallback: Option<i64> = conn
        .query_row(
            "SELECT MAX(frame_seq) FROM session_events WHERE session_id = ?1 AND in_context = 1 AND created_at_ms <= ?2",
            params![session_id, created_at_ms],
            |r| r.get(0),
        )
        .map_err(|e| format!("resolve checkpoint timestamp cutoff: {e}"))?;
    Ok(fallback.unwrap_or(0).max(0) as u64)
}

fn row_to_meta(r: &rusqlite::Row<'_>) -> rusqlite::Result<ContextFrameMeta> {
    let kind_str: String = r.get(4)?;
    let kind = FrameKind::parse(&kind_str).unwrap_or(FrameKind::Assistant);
    let refs_raw: Option<String> = r.get(9)?;
    let refs = refs_raw.and_then(|s| serde_json::from_str::<Value>(&s).ok());
    Ok(ContextFrameMeta {
        id: r.get(0)?,
        session_id: r.get(1)?,
        channel_id: r.get(2)?,
        seq: r.get::<_, i64>(3)?.max(0) as u64,
        kind,
        summary: r.get(5)?,
        byte_len: r.get::<_, i64>(6)?.max(0) as usize,
        approx_tokens: r.get::<_, i64>(7)?.max(0) as usize,
        pinned: r.get::<_, i64>(8)? != 0,
        refs,
        created_at_ms: r.get::<_, i64>(10)?.max(0) as u64,
    })
}

pub(super) fn list_frames(
    conn: &Connection,
    session_id: &str,
    since_cp_id: Option<&str>,
    kind: Option<FrameKind>,
    pinned: Option<bool>,
    limit: usize,
) -> Result<Vec<ContextFrameMeta>, String> {
    let cutoff = match since_cp_id {
        Some(cp) => since_cutoff_seq(conn, session_id, cp)?,
        None => 0,
    };
    let limit = limit.clamp(1, 500) as i64;
    let kind_str = kind.map(FrameKind::as_str);
    let pinned_int = pinned.map(|p| if p { 1i64 } else { 0i64 });

    let mut stmt = conn
        .prepare(
            "SELECT frame_id, session_id, channel_id, frame_seq, frame_kind, summary, byte_len, approx_tokens, pinned, refs_json, created_at_ms
             FROM (
                 SELECT frame_id, session_id, channel_id, frame_seq, frame_kind, summary, byte_len, approx_tokens, pinned, refs_json, created_at_ms
                 FROM session_events
                 WHERE session_id = ?1
                   AND in_context = 1
                   AND frame_seq > ?2
                   AND (?3 IS NULL OR frame_kind = ?3)
                   AND (?4 IS NULL OR pinned = ?4)
                 ORDER BY frame_seq DESC
                 LIMIT ?5
             )
             ORDER BY frame_seq ASC",
        )
        .map_err(|e| format!("prepare list context frames: {e}"))?;

    let rows = stmt
        .query_map(
            params![session_id, cutoff as i64, kind_str, pinned_int, limit],
            row_to_meta,
        )
        .map_err(|e| format!("query list context frames: {e}"))?;

    let mut out = Vec::new();
    for r in rows {
        out.push(r.map_err(|e| format!("read context frame row: {e}"))?);
    }
    Ok(out)
}

fn hydrate_body(
    blobs: &BlobStore,
    inline: String,
    blob_hash: Option<String>,
    byte_len: usize,
) -> String {
    redact(blobs.get_text(&inline, blob_hash.as_deref(), byte_len))
}

pub(super) fn get_frame(
    conn: &Connection,
    blobs: &BlobStore,
    id: &str,
) -> Result<Option<ContextFrame>, String> {
    let row = conn
        .query_row(
            "SELECT frame_id, session_id, channel_id, frame_seq, frame_kind, summary, byte_len, approx_tokens, pinned, refs_json, created_at_ms, COALESCE(body, ''), body_blob_hash
             FROM session_events
             WHERE frame_id = ?1 AND in_context = 1",
            params![id],
            |r| {
                let meta = row_to_meta(r)?;
                let body: String = r.get(11)?;
                let blob_hash: Option<String> = r.get(12)?;
                Ok((meta, body, blob_hash))
            },
        )
        .optional()
        .map_err(|e| format!("get context frame {id}: {e}"))?;

    Ok(row.map(|(meta, inline, blob_hash)| {
        let body = hydrate_body(blobs, inline, blob_hash, meta.byte_len);
        ContextFrame { meta, body }
    }))
}

pub(super) fn set_pinned(
    conn: &Connection,
    session_id: &str,
    id: &str,
    pinned: bool,
) -> Result<bool, String> {
    let changed = conn
        .execute(
            "UPDATE session_events SET pinned = ?3 WHERE frame_id = ?1 AND session_id = ?2 AND in_context = 1",
            params![id, session_id, if pinned { 1i64 } else { 0i64 }],
        )
        .map_err(|e| format!("update context frame pinned: {e}"))?;
    Ok(changed > 0)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn fold_frames(
    conn: &Connection,
    blobs: &BlobStore,
    session_id: &str,
    channel_id: Option<String>,
    ids: &[String],
    as_text: &str,
    created_at_ms: u64,
    max_unpinned_frames: usize,
) -> Result<ContextFrameMeta, String> {
    if ids.is_empty() {
        return Err("ctx/fold requires at least one frame ID.".into());
    }
    let mut unique_ids = Vec::with_capacity(ids.len());
    let mut seen = HashSet::new();
    for id in ids {
        let trimmed = id.trim();
        if trimmed.is_empty() {
            return Err("ctx/fold frame IDs must be non-empty.".into());
        }
        if seen.insert(trimmed.to_owned()) {
            unique_ids.push(trimmed.to_owned());
        }
    }
    for id in &unique_ids {
        let owned: Option<i64> = conn
            .query_row(
                "SELECT 1 FROM session_events WHERE frame_id = ?1 AND session_id = ?2 AND in_context = 1",
                params![id, session_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| format!("verify fold source frame {id}: {e}"))?;
        if owned.is_none() {
            return Err(format!("Unknown or inaccessible context frame '{id}'."));
        }
    }
    let summary = make_summary(&redact(as_text.to_owned()));
    if summary.is_empty() {
        return Err("A context fold requires a non-empty summary.".into());
    }
    append_frame(
        conn,
        blobs,
        &NewContextFrame {
            session_id: session_id.to_owned(),
            channel_id,
            kind: FrameKind::Fold,
            summary: Some(summary),
            body: as_text.to_owned(),
            pinned: false,
            refs: Some(json!({ "foldedIds": unique_ids })),
            created_at_ms,
        },
        max_unpinned_frames,
    )
}

/// Load only cheap `ContextFrameMeta` rows for slicing (no body or blob decompression).
fn load_frame_metas_for_slice(
    conn: &Connection,
    session_id: &str,
    since_cp_id: Option<&str>,
    carry_pinned: bool,
    exclude_turn_seq: Option<u64>,
    kinds: Option<&[FrameKind]>,
    explicit_ids: Option<&[String]>,
) -> Result<Vec<ContextFrameMeta>, String> {
    if let Some(ids) = explicit_ids {
        let mut out = Vec::with_capacity(ids.len());
        let mut seen = HashSet::new();
        for id in ids {
            let trimmed = id.trim();
            if !seen.insert(trimmed.to_owned()) {
                continue;
            }
            let meta = conn
                .query_row(
                    "SELECT frame_id, session_id, channel_id, frame_seq, frame_kind, summary, byte_len, approx_tokens, pinned, refs_json, created_at_ms
                     FROM session_events
                     WHERE frame_id = ?1 AND session_id = ?2 AND in_context = 1",
                    params![trimmed, session_id],
                    row_to_meta,
                )
                .optional()
                .map_err(|e| format!("get context frame meta {trimmed}: {e}"))?
                .ok_or_else(|| format!("Unknown or inaccessible context frame '{trimmed}'."))?;
            out.push(meta);
        }
        out.sort_by_key(|f| f.seq);
        return Ok(out);
    }

    let cutoff = match since_cp_id {
        Some(cp) => since_cutoff_seq(conn, session_id, cp)?,
        None => 0,
    };

    let sql = if carry_pinned && cutoff > 0 {
        "SELECT frame_id, session_id, channel_id, frame_seq, frame_kind, summary, byte_len, approx_tokens, pinned, refs_json, created_at_ms
         FROM session_events
         WHERE session_id = ?1 AND in_context = 1 AND (frame_seq > ?2 OR pinned = 1)
         ORDER BY frame_seq ASC"
    } else {
        "SELECT frame_id, session_id, channel_id, frame_seq, frame_kind, summary, byte_len, approx_tokens, pinned, refs_json, created_at_ms
         FROM session_events
         WHERE session_id = ?1 AND in_context = 1 AND frame_seq > ?2
         ORDER BY frame_seq ASC"
    };

    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| format!("prepare slice frame metas: {e}"))?;

    let kind_filter: Option<HashSet<FrameKind>> = kinds.map(|k| k.iter().copied().collect());
    let rows = stmt
        .query_map(params![session_id, cutoff as i64], row_to_meta)
        .map_err(|e| format!("query slice frame metas: {e}"))?;

    let mut out = Vec::new();
    for r in rows {
        let meta = r.map_err(|e| format!("read slice frame meta row: {e}"))?;
        if let Some(excl) = exclude_turn_seq {
            if meta
                .refs
                .as_ref()
                .and_then(|v| v.get("turnSeq"))
                .and_then(Value::as_u64)
                == Some(excl)
            {
                continue;
            }
        }
        if let Some(ref filter) = kind_filter {
            if !filter.contains(&meta.kind) && !meta.pinned {
                continue;
            }
        }
        out.push(meta);
    }
    Ok(out)
}

fn hydrate_selected_bodies(
    conn: &Connection,
    blobs: &BlobStore,
    session_id: &str,
    ids: &[&str],
) -> Result<HashMap<String, String>, String> {
    let mut out = HashMap::with_capacity(ids.len());
    if ids.is_empty() {
        return Ok(out);
    }
    let mut stmt = conn
        .prepare(
            "SELECT COALESCE(body, ''), body_blob_hash, byte_len
             FROM session_events
             WHERE frame_id = ?1 AND session_id = ?2 AND in_context = 1",
        )
        .map_err(|e| format!("prepare hydrate frame body: {e}"))?;
    for id in ids {
        if let Some((inline, blob_hash, byte_len)) = stmt
            .query_row(params![id, session_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i64>(2)?.max(0) as usize,
                ))
            })
            .optional()
            .map_err(|e| format!("hydrate frame body {id}: {e}"))?
        {
            out.insert(
                (*id).to_owned(),
                hydrate_body(blobs, inline, blob_hash, byte_len),
            );
        }
    }
    Ok(out)
}

fn repl_submission_or_seq(meta: &ContextFrameMeta) -> u64 {
    meta.refs
        .as_ref()
        .and_then(|v| v.get("submissionId"))
        .and_then(Value::as_u64)
        .unwrap_or(meta.seq)
}

fn repl_status_tag(meta: &ContextFrameMeta) -> Option<&'static str> {
    let refs = meta.refs.as_ref()?;
    if refs.get("isError").and_then(Value::as_bool) == Some(true) {
        return Some("err");
    }
    match refs.get("status")?.as_str()?.trim() {
        status if status.eq_ignore_ascii_case("error") => Some("err"),
        status if status.eq_ignore_ascii_case("lost") => Some("lost"),
        _ => None,
    }
}

fn is_burst_foldable_repl(meta: &ContextFrameMeta) -> bool {
    meta.kind == FrameKind::ReplEval && !meta.pinned && repl_status_tag(meta).is_none()
}

/// Strip legacy `[#46 ok] ` / `[#46 error] ` / `[#46 lost] ` / `[ok] ` prefixes from stored
/// `ReplEval` summaries so `render_stub_line` never duplicates the submission/status tag.
fn clean_repl_summary(summary: &str) -> &str {
    let trimmed = summary.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some(close) = rest.find(']') {
            let tag = rest[..close].trim();
            let looks_like_legacy_tag = tag
                .split_whitespace()
                .last()
                .is_some_and(|w| matches!(w, "ok" | "error" | "lost"))
                && tag
                    .split_whitespace()
                    .all(|w| matches!(w, "ok" | "error" | "lost") || w.starts_with('#'));
            if looks_like_legacy_tag {
                let after = rest[close + 1..].trim_start();
                if !after.is_empty() {
                    return after;
                }
            }
        }
    }
    trimmed
}

fn render_stub_line(meta: &ContextFrameMeta) -> String {
    let tok = format_tokens_short(meta.approx_tokens);
    let (label, summary) = match meta.kind {
        FrameKind::ReplEval => {
            let sub = repl_submission_or_seq(meta);
            let label = match repl_status_tag(meta) {
                Some(tag) => format!("repl #{sub} {tag}"),
                None => format!("repl #{sub}"),
            };
            (label, clean_repl_summary(&meta.summary))
        }
        other => (
            format!("{} #{}", other.as_str(), meta.seq),
            meta.summary.as_str(),
        ),
    };
    format!("[{label} · {tok} · {summary} -> read frame {}]", meta.id)
}

fn render_repl_burst_line(run: &[ContextFrameMeta]) -> String {
    debug_assert!(!run.is_empty());
    let first = &run[0];
    let last = &run[run.len() - 1];
    let first_sub = repl_submission_or_seq(first);
    let last_sub = repl_submission_or_seq(last);
    let sub_range = if first_sub == last_sub {
        format!("#{first_sub}")
    } else {
        format!("#{first_sub}..#{last_sub}")
    };
    let total_tok: usize = run.iter().map(|m| m.approx_tokens).sum();
    let tok = format_tokens_short(total_tok);
    let last_summary = clean_repl_summary(&last.summary);
    format!(
        "[repl {sub_range} ({} ok · {tok}) · last: {last_summary} -> frames {}..{}]",
        run.len(),
        first.id,
        last.id
    )
}

fn render_full_header(meta: &ContextFrameMeta) -> String {
    let pin_tag = if meta.pinned { " · pinned" } else { "" };
    match meta.kind {
        FrameKind::Fold => {
            let folded = meta
                .refs
                .as_ref()
                .and_then(|v| v.get("foldedIds"))
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default();
            if folded.is_empty() {
                format!("[fold #{} · {}{pin_tag}]", meta.seq, meta.id)
            } else {
                format!(
                    "[fold #{} · {} · replaces {folded}{pin_tag}]",
                    meta.seq, meta.id
                )
            }
        }
        other => format!("[{} #{} · {}{pin_tag}]", other.as_str(), meta.seq, meta.id),
    }
}

fn render_full_block(meta: &ContextFrameMeta, body: &str, max_body_bytes: Option<usize>) -> String {
    let header = render_full_header(meta);
    let rendered_body = match max_body_bytes {
        Some(cap) if body.len() > cap => {
            let suffix = format!("… [truncated; read frame {}]", meta.id);
            if cap <= suffix.len() {
                suffix
            } else {
                let mut end = cap - suffix.len();
                while end > 0 && !body.is_char_boundary(end) {
                    end -= 1;
                }
                format!("{}{suffix}", &body[..end])
            }
        }
        _ => body.to_owned(),
    };
    format!("{header}\n{rendered_body}")
}

fn sanitize_inline_digest(raw: &str) -> Option<String> {
    let redacted = redact(raw.trim().to_owned());
    let mut out = String::with_capacity(redacted.len().min(MAX_INLINE_DIGEST_BYTES));
    let mut prev_ws = false;
    for ch in redacted.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_ws && !out.is_empty() {
                out.push(' ');
                prev_ws = true;
            }
        } else {
            out.push(ch);
            prev_ws = false;
        }
    }
    while out.ends_with(' ') {
        out.pop();
    }
    if out.is_empty() {
        return None;
    }
    if out.len() > MAX_INLINE_DIGEST_BYTES {
        let mut end = MAX_INLINE_DIGEST_BYTES.saturating_sub('…'.len_utf8());
        while end > 0 && !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        while out.ends_with(' ') {
            out.pop();
        }
        out.push('…');
    }
    Some(out)
}

fn build_header_text(
    opts: &SliceOptions,
    effective_max_bytes: usize,
    allow_digest_inline: bool,
) -> Result<(String, bool), String> {
    let redacted_pins = opts.pins.as_ref().map(redact_pins);
    let sanitized_digest = allow_digest_inline
        .then_some(opts.digest_snapshot.as_deref())
        .flatten()
        .and_then(sanitize_inline_digest);
    let build = |include_pins_json: bool, include_digest_snapshot: bool| -> String {
        let mut lines = vec![format!("[context-checkpoint {}]", opts.header_label)];
        if let Some(ref brief) = opts.brief {
            let trimmed = redact(brief.trim().to_owned());
            if !trimmed.is_empty() {
                lines.push(format!("Brief: {trimmed}"));
            }
        }
        if let Some((ref prior_id, ref prior_brief)) = opts.prior_brief {
            let trimmed = redact(prior_brief.trim().to_owned());
            if !trimmed.is_empty() {
                lines.push(format!("Prior checkpoint ({prior_id}): {trimmed}"));
            }
        }
        if let Some(rev) = opts.digest_rev {
            lines.push(format!("Room digest rev: r{rev}"));
        }
        if include_digest_snapshot {
            if let Some(ref digest_line) = sanitized_digest {
                lines.push(format!("Room digest: {digest_line}"));
            }
        }
        if let Some(ref pins) = redacted_pins {
            if !pins.is_empty() {
                let mut keys: Vec<&str> = pins.keys().map(String::as_str).collect();
                keys.sort_unstable();
                lines.push(format!(
                    "Workspace pins ({}): {}",
                    keys.len(),
                    keys.join(", ")
                ));
                if include_pins_json {
                    if let Ok(serialized) = serde_json::to_string(pins) {
                        if serialized.len() <= 2048 {
                            lines.push(format!("Workspace pins data: {serialized}"));
                        }
                    }
                }
            }
        }
        lines.push(
            "Read stubbed or folded frames by ID. Browse the context log for frame IDs.".into(),
        );
        lines.join("\n")
    };

    if sanitized_digest.is_some() {
        let with_digest = build(true, true);
        if with_digest.len() <= effective_max_bytes {
            return Ok((with_digest, true));
        }
    }
    let full_header = build(true, false);
    if full_header.len() <= effective_max_bytes {
        return Ok((full_header, false));
    }
    let compact_header = build(false, false);
    if compact_header.len() <= effective_max_bytes {
        return Ok((compact_header, false));
    }
    Err(format!(
        "Context budget too small: maxTokens={} ({effective_max_bytes} bytes) cannot fit checkpoint header ({} bytes); increase maxTokens or shorten brief/pins.",
        opts.max_seed_tokens,
        compact_header.len()
    ))
}

fn omission_banner(omitted_count: usize) -> String {
    format!("[... {omitted_count} earlier frames omitted for token budget; browse the context log]")
}

/// Exact byte length of the rendered seed given per-frame part byte lengths (without burst collapsing).
fn total_seed_bytes(header_len: usize, omitted_count: usize, part_lens: &[Option<usize>]) -> usize {
    let mut count = 0usize;
    let mut sum = 0usize;
    if omitted_count > 0 {
        count += 1;
        sum += omission_banner(omitted_count).len();
    }
    for len in part_lens.iter().flatten() {
        count += 1;
        sum += *len;
    }
    if count == 0 {
        header_len
    } else {
        // header + "\n\n[frames]\n" (11 bytes) + parts + "\n\n" * (count - 1)
        header_len + 11 + sum + (count - 1) * 2
    }
}

enum SeedGroup {
    Single(usize),
    Burst(Range<usize>),
}

/// Visit every frame in order, including omitted and folded frames for their refs.
fn seed_groups<'a>(
    metas: &'a [ContextFrameMeta],
    modes: &'a [FrameMode],
    omitted: &'a HashSet<usize>,
) -> impl Iterator<Item = SeedGroup> + 'a {
    let mut frames = metas
        .iter()
        .enumerate()
        .map(|(i, meta)| {
            let eligible = modes[i] == FrameMode::Stub
                && !omitted.contains(&i)
                && is_burst_foldable_repl(meta);
            (i, eligible)
        })
        .peekable();
    let mut singles = 0..0;
    std::iter::from_fn(move || {
        if let Some(i) = singles.next() {
            return Some(SeedGroup::Single(i));
        }
        let (start, eligible) = frames.next()?;
        if !eligible {
            return Some(SeedGroup::Single(start));
        }
        let mut end = start + 1;
        while frames.next_if(|&(_, eligible)| eligible).is_some() {
            end += 1;
        }
        if end - start >= REPL_BURST_MIN_LEN {
            Some(SeedGroup::Burst(start..end))
        } else {
            singles = start + 1..end;
            Some(SeedGroup::Single(start))
        }
    })
}

/// Exact byte length of the rendered seed accounting for contiguous unpinned ok `ReplEval` bursts.
fn total_seed_bytes_with_bursts(
    header_len: usize,
    metas: &[ContextFrameMeta],
    modes: &[FrameMode],
    omitted: &HashSet<usize>,
    part_lens: &[Option<usize>],
) -> usize {
    let mut count = 0usize;
    let mut sum = 0usize;
    if !omitted.is_empty() {
        count += 1;
        sum += omission_banner(omitted.len()).len();
    }
    for group in seed_groups(metas, modes, omitted) {
        let len = match group {
            SeedGroup::Single(i) => part_lens[i],
            SeedGroup::Burst(run) => Some(render_repl_burst_line(&metas[run]).len()),
        };
        if let Some(len) = len {
            count += 1;
            sum += len;
        }
    }
    if count == 0 {
        header_len
    } else {
        header_len + 11 + sum + (count - 1) * 2
    }
}

/// Lazy, hard-bounded observation-masking projection.
///
/// 1. Budgets using cheap metadata (`ContextFrameMeta`) first without hydrating bodies.
/// 2. Hydrates ONLY the bodies of surviving `Full` frames.
/// 3. Strictly enforces `approx_tokens(seed_text.len()) <= opts.max_seed_tokens` AND
///    `seed_text.len() <= MAX_SEED_BYTES` (accounting for headers, markers, and separators).
/// 4. Returns a clear budget error if mandatory headers or pinned frames exceed the hard ceiling.
pub(super) fn slice_frames_lazy(
    conn: &Connection,
    blobs: &BlobStore,
    session_id: &str,
    since_cp_id: Option<&str>,
    kinds: Option<&[FrameKind]>,
    explicit_ids: Option<&[String]>,
    opts: &SliceOptions,
) -> Result<SliceProjection, String> {
    let metas = load_frame_metas_for_slice(
        conn,
        session_id,
        since_cp_id,
        opts.carry_pinned,
        opts.exclude_turn_seq,
        kinds,
        explicit_ids,
    )?;
    project_with_loader(&metas, opts, |full_ids| {
        hydrate_selected_bodies(conn, blobs, session_id, full_ids)
    })
}

fn project_with_loader(
    metas: &[ContextFrameMeta],
    opts: &SliceOptions,
    load_bodies: impl FnOnce(&[&str]) -> Result<HashMap<String, String>, String>,
) -> Result<SliceProjection, String> {
    if opts.max_seed_tokens == 0 {
        return Err("Context budget maxTokens must be positive.".into());
    }
    // Since approx_tokens(b) = (b + 3) / 4, b <= max_seed_tokens * 4 guarantees approx_tokens(b) <= max_seed_tokens.
    let effective_max_bytes = opts.max_seed_tokens.saturating_mul(4).min(MAX_SEED_BYTES);
    let (mut header_text, mut digest_inlined) = build_header_text(opts, effective_max_bytes, true)?;
    let mut header_len = header_text.len();

    let mut folded_sources: HashSet<String> = HashSet::new();
    for m in metas {
        if m.kind == FrameKind::Fold {
            if let Some(arr) = m
                .refs
                .as_ref()
                .and_then(|v| v.get("foldedIds"))
                .and_then(Value::as_array)
            {
                for id in arr.iter().filter_map(Value::as_str) {
                    folded_sources.insert(id.to_owned());
                }
            }
        }
    }

    let non_folded_indices: Vec<usize> = metas
        .iter()
        .enumerate()
        .filter(|(_, m)| m.pinned || !folded_sources.contains(&m.id))
        .map(|(i, _)| i)
        .collect();
    let recent_set: HashSet<usize> = non_folded_indices
        .iter()
        .rev()
        .take(opts.recent_full_frames)
        .copied()
        .collect();
    let protected_user_indices: HashSet<usize> = metas
        .iter()
        .enumerate()
        .filter(|(_, m)| m.kind == FrameKind::User)
        .rev()
        .take(2)
        .map(|(i, _)| i)
        .collect();

    let mut modes: Vec<FrameMode> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| {
            if !m.pinned && folded_sources.contains(&m.id) {
                FrameMode::Fold
            } else if m.pinned
                || matches!(
                    m.kind,
                    FrameKind::User | FrameKind::Receipt | FrameKind::Digest | FrameKind::Fold
                )
                || recent_set.contains(&i)
            {
                FrameMode::Full
            } else {
                FrameMode::Stub
            }
        })
        .collect();

    let stub_texts: Vec<String> = metas.iter().map(render_stub_line).collect();
    let full_header_lens: Vec<usize> = metas
        .iter()
        .map(|m| render_full_header(m).len() + 1) // header + '\n'
        .collect();

    // Mandatory protected frames: pinned frames (Full) + non-folded recent user intent / receipt /
    // digest / fold (kept at least as retrievable Stubs or smaller Full blocks, never silently erased).
    let mandatory_protected: Vec<bool> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| {
            m.pinned
                || (modes[i] != FrameMode::Fold
                    && (protected_user_indices.contains(&i)
                        || matches!(
                            m.kind,
                            FrameKind::Receipt | FrameKind::Digest | FrameKind::Fold
                        )))
        })
        .collect();

    // Pre-hydration mandatory lower-bound check: reject impossible pinned or mandatory budgets
    // using metadata alone BEFORE calling `load_bodies` (zero wasted SQLite/blob hydrations!).
    // If the inlined `room/digest` snapshot pushes pinned/mandatory frames over budget, drop the
    // inlined digest text cleanly before failing so tight budgets never regress.
    let pinned_min_lens: Vec<Option<usize>> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| m.pinned.then_some(full_header_lens[i] + m.byte_len))
        .collect();
    let mandatory_min_lens: Vec<Option<usize>> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| {
            if m.pinned {
                Some(full_header_lens[i] + m.byte_len)
            } else if modes[i] == FrameMode::Fold {
                None
            } else if mandatory_protected[i] {
                Some((full_header_lens[i] + m.byte_len).min(stub_texts[i].len()))
            } else {
                None
            }
        })
        .collect();

    let mut pinned_min_bytes = total_seed_bytes(header_len, 0, &pinned_min_lens);
    let mut mandatory_min_bytes = total_seed_bytes(header_len, 0, &mandatory_min_lens);
    if digest_inlined
        && (pinned_min_bytes > effective_max_bytes || mandatory_min_bytes > effective_max_bytes)
    {
        if let Ok((fallback_header, _)) = build_header_text(opts, effective_max_bytes, false) {
            header_text = fallback_header;
            header_len = header_text.len();
            digest_inlined = false;
            pinned_min_bytes = total_seed_bytes(header_len, 0, &pinned_min_lens);
            mandatory_min_bytes = total_seed_bytes(header_len, 0, &mandatory_min_lens);
        }
    }

    if pinned_min_bytes > effective_max_bytes {
        return Err(format!(
            "Context budget exceeded: pinned frames and mandatory header require ~{} tokens ({pinned_min_bytes} bytes), exceeding hard limit of {} tokens ({effective_max_bytes} bytes); unpin frames or increase maxTokens.",
            approx_tokens(pinned_min_bytes),
            approx_tokens(effective_max_bytes),
        ));
    }
    if mandatory_min_bytes > effective_max_bytes {
        return Err(format!(
            "Context budget exceeded: mandatory header and protected frames require at least ~{} tokens ({mandatory_min_bytes} bytes), exceeding hard limit of {} tokens ({effective_max_bytes} bytes); fold/unpin frames or increase maxTokens.",
            approx_tokens(mandatory_min_bytes),
            approx_tokens(effective_max_bytes),
        ));
    }

    // Compute metadata-only part byte lengths BEFORE hydrating any bodies.
    let mut omitted: HashSet<usize> = HashSet::new();
    let mut part_lens: Vec<Option<usize>> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| match modes[i] {
            FrameMode::Full => Some(full_header_lens[i] + m.byte_len),
            FrameMode::Stub => Some(stub_texts[i].len()),
            FrameMode::Fold => None,
        })
        .collect();

    let mut total_bytes =
        total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);

    // Pass 1 (metadata-only): Demote oldest non-pinned Full ReplEval / Assistant frames to Stub
    // (skipping demotions that would grow the rendered seed).
    if total_bytes > effective_max_bytes {
        for i in 0..metas.len() {
            if total_bytes <= effective_max_bytes {
                break;
            }
            if modes[i] == FrameMode::Full
                && !metas[i].pinned
                && matches!(metas[i].kind, FrameKind::ReplEval | FrameKind::Assistant)
            {
                let prev_len = part_lens[i];
                modes[i] = FrameMode::Stub;
                part_lens[i] = Some(stub_texts[i].len());
                let candidate =
                    total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);
                if candidate < total_bytes {
                    total_bytes = candidate;
                } else {
                    modes[i] = FrameMode::Full;
                    part_lens[i] = prev_len;
                }
            }
        }
    }

    // Pass 2 (metadata-only): Demote oldest non-pinned non-protected User/Receipt/Digest/Fold frames to Stub
    // (skipping demotions that would grow the rendered frame).
    if total_bytes > effective_max_bytes {
        for i in 0..metas.len() {
            if total_bytes <= effective_max_bytes {
                break;
            }
            if modes[i] == FrameMode::Full
                && !metas[i].pinned
                && !protected_user_indices.contains(&i)
                && stub_texts[i].len() < part_lens[i].unwrap_or(usize::MAX)
            {
                modes[i] = FrameMode::Stub;
                part_lens[i] = Some(stub_texts[i].len());
                total_bytes =
                    total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);
            }
        }
    }

    // Pass 3 (metadata-only): Omit ONLY non-mandatory non-pinned Stub lines (never omit protected users,
    // receipts, digests, or folds).
    if total_bytes > effective_max_bytes {
        for i in 0..metas.len() {
            if total_bytes <= effective_max_bytes {
                break;
            }
            if modes[i] == FrameMode::Stub && !mandatory_protected[i] && !omitted.contains(&i) {
                omitted.insert(i);
                part_lens[i] = None;
                total_bytes =
                    total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);
            }
        }
    }

    // Hydrate ONLY the surviving Full frames!
    let full_ids: Vec<&str> = metas
        .iter()
        .enumerate()
        .filter(|(i, _)| modes[*i] == FrameMode::Full)
        .map(|(_, m)| m.id.as_str())
        .collect();
    let bodies = load_bodies(&full_ids)?;

    let mut rendered_full: HashMap<usize, String> = HashMap::with_capacity(full_ids.len());
    for (i, m) in metas.iter().enumerate() {
        if modes[i] == FrameMode::Full {
            let body = bodies
                .get(&m.id)
                .map(String::as_str)
                .unwrap_or(m.summary.as_str());
            let block = render_full_block(m, body, None);
            part_lens[i] = Some(block.len());
            rendered_full.insert(i, block);
        }
    }
    total_bytes = total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);

    // Pass 4 (exact bytes): If non-pinned Full frames (e.g. large protected user turns) still push over
    // budget, shrink to bounded retrievable excerpts or demote to retrievable Stubs with a frame ID.
    if total_bytes > effective_max_bytes {
        for i in 0..metas.len() {
            if total_bytes <= effective_max_bytes {
                break;
            }
            if modes[i] == FrameMode::Full && !metas[i].pinned {
                let excess = total_bytes - effective_max_bytes;
                let cur_len = part_lens[i].unwrap_or(0);
                let header_overhead = full_header_lens[i];
                let stub_len = stub_texts[i].len();
                let target_block_len = cur_len.saturating_sub(excess);
                if target_block_len <= stub_len || target_block_len <= header_overhead + 64 {
                    let prev_len = part_lens[i];
                    modes[i] = FrameMode::Stub;
                    part_lens[i] = Some(stub_len);
                    let candidate = total_seed_bytes_with_bursts(
                        header_len, metas, &modes, &omitted, &part_lens,
                    );
                    if candidate < total_bytes {
                        rendered_full.remove(&i);
                        total_bytes = candidate;
                    } else {
                        modes[i] = FrameMode::Full;
                        part_lens[i] = prev_len;
                    }
                } else {
                    let target_body_cap = target_block_len - header_overhead;
                    let body = bodies
                        .get(&metas[i].id)
                        .map(String::as_str)
                        .unwrap_or(metas[i].summary.as_str());
                    let shortened = render_full_block(&metas[i], body, Some(target_body_cap));
                    if shortened.len() < cur_len {
                        part_lens[i] = Some(shortened.len());
                        rendered_full.insert(i, shortened);
                        total_bytes = total_seed_bytes_with_bursts(
                            header_len, metas, &modes, &omitted, &part_lens,
                        );
                    }
                }
            }
        }
    }

    // Pass 5 (exact bytes): Omit ONLY non-mandatory newly demoted stubs; mandatory protected frames
    // (pinned, recent user turns, receipts, digests, folds) are NEVER silently dropped to an omission banner.
    if total_bytes > effective_max_bytes {
        for i in 0..metas.len() {
            if total_bytes <= effective_max_bytes {
                break;
            }
            if modes[i] == FrameMode::Stub && !mandatory_protected[i] && !omitted.contains(&i) {
                omitted.insert(i);
                part_lens[i] = None;
                total_bytes =
                    total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);
            }
        }
    }

    // Final safety valve: if an inlined `room/digest` snapshot still leaves mandatory frames over
    // budget after exact body hydration, drop the inlined digest text cleanly before failing.
    if total_bytes > effective_max_bytes && digest_inlined {
        if let Ok((fallback_header, _)) = build_header_text(opts, effective_max_bytes, false) {
            header_text = fallback_header;
            header_len = header_text.len();
            digest_inlined = false;
            total_bytes =
                total_seed_bytes_with_bursts(header_len, metas, &modes, &omitted, &part_lens);
        }
    }

    // Hard budget check: if mandatory header + pinned/protected frames STILL exceed the hard cap, fail loudly!
    if total_bytes > effective_max_bytes {
        return Err(format!(
            "Context budget exceeded: mandatory header and pinned/protected frames require ~{} tokens ({total_bytes} bytes), exceeding hard limit of {} tokens ({effective_max_bytes} bytes); unpin/fold frames or increase maxTokens.",
            approx_tokens(total_bytes),
            approx_tokens(effective_max_bytes),
        ));
    }

    let mut body_parts: Vec<String> = Vec::new();
    if !omitted.is_empty() {
        body_parts.push(omission_banner(omitted.len()));
    }
    let mut frame_refs = Vec::with_capacity(metas.len());
    let mut full_count = 0usize;
    let mut stub_count = 0usize;
    let mut folded_count = 0usize;
    let mut burst_folded_count = 0usize;

    for group in seed_groups(metas, &modes, &omitted) {
        let (indices, part) = match group {
            SeedGroup::Burst(run) => {
                burst_folded_count += run.len();
                stub_count += run.len();
                let line = render_repl_burst_line(&metas[run.clone()]);
                (run, Some(line))
            }
            SeedGroup::Single(i) => {
                let part = match modes[i] {
                    FrameMode::Full => {
                        full_count += 1;
                        rendered_full.remove(&i)
                    }
                    FrameMode::Stub => {
                        stub_count += 1;
                        (!omitted.contains(&i)).then(|| stub_texts[i].clone())
                    }
                    FrameMode::Fold => {
                        folded_count += 1;
                        None
                    }
                };
                (i..i + 1, part)
            }
        };
        let tokens = part.as_ref().map_or(0, |text| approx_tokens(text.len()));
        body_parts.extend(part);
        for (offset, i) in indices.enumerate() {
            let m = &metas[i];
            frame_refs.push(CheckpointFrameRef {
                id: m.id.clone(),
                mode: modes[i],
                approx_tokens: if offset == 0 { tokens } else { 0 },
                kind: m.kind,
                summary: m.summary.clone(),
                pinned: m.pinned,
            });
        }
    }

    let seed_text = if body_parts.is_empty() {
        header_text
    } else {
        format!("{header_text}\n\n[frames]\n{}", body_parts.join("\n\n"))
    };
    let encoded_seed_bytes = serde_json::to_string(&seed_text)
        .map(|s| s.len())
        .unwrap_or(usize::MAX);
    if encoded_seed_bytes > MAX_SEED_JSON_BYTES {
        return Err(format!(
            "Context seed exceeds runner JSON payload limit after escaping ({encoded_seed_bytes} bytes > {MAX_SEED_JSON_BYTES} bytes); reduce maxTokens or fold noisy frames."
        ));
    }
    let total_approx_tokens = approx_tokens(seed_text.len());
    debug_assert_eq!(seed_text.len(), total_bytes);
    debug_assert!(seed_text.len() <= effective_max_bytes);
    debug_assert!(total_approx_tokens <= opts.max_seed_tokens);

    Ok(SliceProjection {
        frames: frame_refs,
        seed_text,
        total_approx_tokens,
        full_count,
        stub_count,
        folded_count,
        burst_folded_count,
        digest_inlined,
    })
}

pub(super) fn create_checkpoint(
    conn: &Connection,
    blobs: &BlobStore,
    req: &CreateCheckpointRequest,
) -> Result<ContextCheckpoint, String> {
    let redacted_brief = redact(req.brief.trim().to_owned());
    let redacted_pins = redact_pins(&req.pins);
    let ts_bytes = req.created_at_ms.to_le_bytes();
    let mut id = short_id(
        "cp",
        &[
            req.session_id.as_bytes(),
            &ts_bytes,
            req.trigger.as_str().as_bytes(),
            redacted_brief.as_bytes(),
        ],
        0,
    );
    let mut salt = 1u64;
    while conn
        .query_row(
            "SELECT 1 FROM context_checkpoints WHERE id = ?1",
            params![id],
            |_| Ok(()),
        )
        .optional()
        .map_err(|e| format!("check checkpoint id collision: {e}"))?
        .is_some()
    {
        id = short_id(
            "cp",
            &[
                req.session_id.as_bytes(),
                &ts_bytes,
                req.trigger.as_str().as_bytes(),
            ],
            salt,
        );
        salt = salt.saturating_add(1);
    }

    // Walk same-owner checkpoint lineage to find the last meaningful brief so
    // `manual -> auto -> auto` preserves the user's mission brief across rotations.
    let prior_meaningful_brief: Option<(String, String)> = {
        let mut cursor = req.parent_cp_id.clone();
        let mut found = None;
        for _ in 0..16 {
            let Some(pid) = cursor else { break };
            let row: Option<(String, Option<String>)> = conn
                .query_row(
                    "SELECT brief, parent_cp_id FROM context_checkpoints WHERE id = ?1 AND session_id = ?2",
                    params![pid, req.session_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .ok()
                .flatten();
            let Some((b, next_parent)) = row else { break };
            let trimmed = b.trim();
            if !trimmed.is_empty() && trimmed != "Automatic context checkpoint at threshold" {
                found = Some((pid, trimmed.to_owned()));
                break;
            }
            cursor = next_parent;
        }
        found
    };

    // Determine effective brief, carried prior brief, and accurate `brief_source`.
    let (stored_brief, prior_brief, brief_source) =
        if req.brief_source == Some(CheckpointBriefSource::AutoBrief) && !redacted_brief.is_empty()
        {
            (redacted_brief, None, CheckpointBriefSource::AutoBrief)
        } else if req.trigger == CheckpointTrigger::AutoThreshold && redacted_brief.is_empty() {
            if let Some((_, carried)) = prior_meaningful_brief {
                (carried, None, CheckpointBriefSource::Carried)
            } else {
                (String::new(), None, CheckpointBriefSource::Empty)
            }
        } else if !redacted_brief.is_empty() {
            let pb = prior_meaningful_brief.filter(|(_, b)| b != &redacted_brief);
            let source = req.brief_source.unwrap_or(CheckpointBriefSource::Manual);
            (redacted_brief, pb, source)
        } else if prior_meaningful_brief.is_some() {
            (
                String::new(),
                prior_meaningful_brief,
                CheckpointBriefSource::Carried,
            )
        } else {
            (String::new(), None, CheckpointBriefSource::Empty)
        };

    let projection = slice_frames_lazy(
        conn,
        blobs,
        &req.session_id,
        req.since_cp_id.as_deref(),
        None,
        None,
        &SliceOptions {
            recent_full_frames: req.recent_full_frames,
            max_seed_tokens: req.max_seed_tokens,
            header_label: id.clone(),
            brief: (!stored_brief.is_empty()).then_some(stored_brief.clone()),
            prior_brief,
            pins: Some(redacted_pins.clone()),
            digest_rev: req.digest_rev,
            digest_snapshot: req.digest_snapshot.clone(),
            carry_pinned: true,
            exclude_turn_seq: None,
        },
    )?;

    let frame_refs_json = serde_json::to_string(&projection.frames)
        .map_err(|e| format!("serialize checkpoint frame_refs: {e}"))?;
    let pins_value = Value::Object(redacted_pins);
    let pins_json = serde_json::to_string(&pins_value)
        .map_err(|e| format!("serialize checkpoint pins: {e}"))?;
    let telemetry_json = serde_json::to_string(&PersistedCheckpointTelemetry {
        brief_source,
        burst_folded_count: projection.burst_folded_count,
        digest_inlined: projection.digest_inlined,
    })
    .map_err(|e| format!("serialize checkpoint telemetry: {e}"))?;

    conn.execute(
        "INSERT INTO context_checkpoints (
            id, session_id, channel_id, parent_cp_id, brief, projected_seed,
            frame_refs_json, pins_json, digest_rev, total_approx_tokens, trigger, created_at_ms,
            telemetry_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            id,
            req.session_id,
            req.channel_id,
            req.parent_cp_id,
            stored_brief,
            projection.seed_text,
            frame_refs_json,
            pins_json,
            req.digest_rev.map(|r| r as i64),
            projection.total_approx_tokens as i64,
            req.trigger.as_str(),
            req.created_at_ms as i64,
            telemetry_json,
        ],
    )
    .map_err(|e| format!("insert context checkpoint: {e}"))?;

    // Keep checkpoints bounded per session while ALWAYS preserving active and pending rotation targets.
    let _ = conn.execute(
        "DELETE FROM context_checkpoints
         WHERE session_id = ?1
           AND id NOT IN (
               SELECT id FROM context_checkpoints
               WHERE session_id = ?1
               ORDER BY created_at_ms DESC, rowid DESC
               LIMIT ?2
           )
           AND id NOT IN (
               SELECT active_checkpoint_id FROM sessions
               WHERE active_checkpoint_id IS NOT NULL
           )
           AND id NOT IN (
               SELECT pending_rotation_cp_id FROM sessions
               WHERE pending_rotation_cp_id IS NOT NULL
           )",
        params![req.session_id, MAX_CHECKPOINTS_PER_SESSION as i64],
    );

    Ok(ContextCheckpoint {
        id,
        session_id: req.session_id.clone(),
        channel_id: req.channel_id.clone(),
        parent_cp_id: req.parent_cp_id.clone(),
        brief: stored_brief,
        projected_seed: projection.seed_text,
        frame_refs: projection.frames,
        pins: pins_value,
        digest_rev: req.digest_rev,
        total_approx_tokens: projection.total_approx_tokens,
        burst_folded_count: projection.burst_folded_count,
        brief_source,
        digest_inlined: projection.digest_inlined,
        trigger: req.trigger,
        created_at_ms: req.created_at_ms,
    })
}

/// Clone an owned checkpoint and all of its cited frames (plus transitive fold source frames)
/// into a brand-new child session's own ownership inside one SQLite transaction.
///
/// The child receives self-contained `context_frames` and a child-owned `context_checkpoints`
/// row with all frame IDs and `foldedIds` references remapped to its own IDs.
/// Parent reset, removal, or GC can never break the child, and the child never gains access
/// to any un-cited parent frames.
pub(super) fn clone_checkpoint_for_branch(
    conn: &mut Connection,
    blobs: &BlobStore,
    src_cp_id: &str,
    src_session_id: &str,
    dst_session_id: &str,
    dst_channel_id: Option<String>,
    created_at_ms: u64,
) -> Result<ContextCheckpoint, String> {
    let tx = conn
        .transaction()
        .map_err(|e| format!("begin branch snapshot tx: {e}"))?;

    let src_cp = get_checkpoint(&tx, src_cp_id)?
        .filter(|cp| cp.session_id == src_session_id)
        .ok_or_else(|| format!("Unknown or inaccessible checkpoint '{src_cp_id}'."))?;

    // Collect all cited frame IDs plus transitive fold source IDs belonging to src_session_id.
    let mut to_visit: Vec<String> = src_cp.frame_refs.iter().map(|r| r.id.clone()).collect();
    let mut seen: HashSet<String> = HashSet::new();
    type BranchSourceRow = (
        String,
        i64,
        String,
        String,
        String,
        Option<String>,
        i64,
        i64,
        i64,
        Option<String>,
        i64,
        String,
    );
    let mut src_rows: Vec<BranchSourceRow> = Vec::new();

    while let Some(fid) = to_visit.pop() {
        if !seen.insert(fid.clone()) {
            continue;
        }
        let row = tx
            .query_row(
                "SELECT frame_id, frame_seq, frame_kind, summary, COALESCE(body, ''), body_blob_hash, byte_len, approx_tokens, pinned, refs_json, created_at_ms, event_kind
                 FROM session_events
                 WHERE frame_id = ?1 AND session_id = ?2 AND in_context = 1",
                params![fid, src_session_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, Option<String>>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, i64>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, Option<String>>(9)?,
                        r.get::<_, i64>(10)?,
                        r.get::<_, String>(11)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| format!("read branch source frame {fid}: {e}"))?;
        if let Some(row) = row {
            if row.2 == "fold" {
                if let Some(ref refs_raw) = row.9 {
                    if let Ok(v) = serde_json::from_str::<Value>(refs_raw) {
                        if let Some(arr) = v.get("foldedIds").and_then(Value::as_array) {
                            for src_id in arr.iter().filter_map(Value::as_str) {
                                if !seen.contains(src_id) {
                                    to_visit.push(src_id.to_owned());
                                }
                            }
                        }
                    }
                }
            }
            src_rows.push(row);
        }
    }
    src_rows.sort_by_key(|r| r.1);

    // Pre-allocate deterministic unique child frame IDs so fold refs & seed can be remapped cleanly.
    let mut id_map: HashMap<String, String> = HashMap::with_capacity(src_rows.len());
    let ts_bytes = created_at_ms.to_le_bytes();
    for (idx, row) in src_rows.iter().enumerate() {
        let new_seq = (idx as i64) + 1;
        let seq_bytes = new_seq.to_le_bytes();
        let mut new_id = short_id(
            "f",
            &[
                dst_session_id.as_bytes(),
                &seq_bytes,
                row.0.as_bytes(),
                &ts_bytes,
            ],
            0,
        );
        let mut salt = 1u64;
        while tx
            .query_row(
                "SELECT 1 FROM session_events WHERE frame_id = ?1",
                params![new_id],
                |_| Ok(()),
            )
            .optional()
            .map_err(|e| format!("check branch frame id collision: {e}"))?
            .is_some()
        {
            new_id = short_id(
                "f",
                &[dst_session_id.as_bytes(), &seq_bytes, row.0.as_bytes()],
                salt,
            );
            salt = salt.saturating_add(1);
        }
        id_map.insert(row.0.clone(), new_id);
    }

    for (idx, row) in src_rows.iter().enumerate() {
        let new_seq = (idx as i64) + 1;
        let new_id = &id_map[&row.0];
        let remapped_refs = row.9.as_ref().map(|raw| {
            let Ok(mut val) = serde_json::from_str::<Value>(raw) else {
                return raw.clone();
            };
            if let Some(obj) = val.as_object_mut() {
                // Move inherited parent turnSeq to sourceTurnSeq so cloned frames never
                // collide with the child session's own local turn counter starting at 1.
                if let Some(turn_seq) = obj.remove("turnSeq") {
                    obj.insert("sourceTurnSeq".into(), turn_seq);
                }
                if let Some(arr) = obj.get_mut("foldedIds").and_then(Value::as_array_mut) {
                    for item in arr.iter_mut() {
                        if let Some(old_id) = item.as_str() {
                            if let Some(mapped) = id_map.get(old_id) {
                                *item = Value::String(mapped.clone());
                            }
                        }
                    }
                }
            }
            serde_json::to_string(&val).unwrap_or_else(|_| raw.clone())
        });
        let (body_text, body_blob_hash, byte_len, approx_tok, summary_text) = if row.11 == "turn" {
            let raw = blobs.get_text(&row.4, row.5.as_deref(), row.6.max(0) as usize);
            let sanitized = sanitize_body(&raw, blobs.max_blob_bytes());
            let payload = blobs.put_lossless_text(&sanitized)?;
            if let Some(ref hash) = payload.blob_hash {
                record_blob_meta(&tx, hash, payload.raw_bytes, payload.compressed_bytes);
            }
            let red_summary = make_summary(&redact(row.3.clone()));
            (
                payload.inline_text,
                payload.blob_hash,
                payload.raw_bytes as i64,
                approx_tokens(payload.raw_bytes) as i64,
                red_summary,
            )
        } else {
            (row.4.clone(), row.5.clone(), row.6, row.7, row.3.clone())
        };
        tx.execute(
            "INSERT INTO session_events (
                session_id, channel_id, event_kind, in_context,
                frame_id, frame_seq, frame_kind,
                summary, body, body_blob_hash, byte_len, approx_tokens,
                pinned, refs_json, created_at_ms
             ) VALUES (?1, ?2, 'context_frame', 1, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                dst_session_id,
                dst_channel_id,
                new_id,
                new_seq,
                row.2,
                summary_text,
                body_text,
                body_blob_hash,
                byte_len,
                approx_tok,
                row.8,
                remapped_refs,
                row.10,
            ],
        )
        .map_err(|e| format!("insert cloned branch frame: {e}"))?;
    }

    // Allocate new child-owned checkpoint ID.
    let mut new_cp_id = short_id(
        "cp",
        &[dst_session_id.as_bytes(), src_cp_id.as_bytes(), &ts_bytes],
        0,
    );
    let mut salt = 1u64;
    while tx
        .query_row(
            "SELECT 1 FROM context_checkpoints WHERE id = ?1",
            params![new_cp_id],
            |_| Ok(()),
        )
        .optional()
        .map_err(|e| format!("check branch cp id collision: {e}"))?
        .is_some()
    {
        new_cp_id = short_id(
            "cp",
            &[dst_session_id.as_bytes(), src_cp_id.as_bytes()],
            salt,
        );
        salt = salt.saturating_add(1);
    }

    let remapped_frame_refs: Vec<CheckpointFrameRef> = src_cp
        .frame_refs
        .iter()
        .filter_map(|r| {
            let mapped = id_map.get(&r.id)?;
            Some(CheckpointFrameRef {
                id: mapped.clone(),
                mode: r.mode,
                approx_tokens: r.approx_tokens,
                kind: r.kind,
                summary: r.summary.clone(),
                pinned: r.pinned,
            })
        })
        .collect();

    let mut remapped_seed = src_cp.projected_seed.replace(
        &format!("[context-checkpoint {}]", src_cp.id),
        &format!("[context-checkpoint {new_cp_id}]"),
    );
    for (old_id, new_id) in &id_map {
        remapped_seed = remapped_seed.replace(old_id, new_id);
    }

    let redacted_pins = src_cp
        .pins
        .as_object()
        .map(redact_pins)
        .map(Value::Object)
        .unwrap_or_else(|| Value::Object(Map::new()));
    let frame_refs_json = serde_json::to_string(&remapped_frame_refs)
        .map_err(|e| format!("serialize branch frame_refs: {e}"))?;
    let pins_json =
        serde_json::to_string(&redacted_pins).map_err(|e| format!("serialize branch pins: {e}"))?;
    let total_approx_tokens = approx_tokens(remapped_seed.len());
    let telemetry_json = serde_json::to_string(&PersistedCheckpointTelemetry {
        brief_source: src_cp.brief_source,
        burst_folded_count: src_cp.burst_folded_count,
        digest_inlined: src_cp.digest_inlined,
    })
    .map_err(|e| format!("serialize branch telemetry: {e}"))?;

    tx.execute(
        "INSERT INTO context_checkpoints (
            id, session_id, channel_id, parent_cp_id, brief, projected_seed,
            frame_refs_json, pins_json, digest_rev, total_approx_tokens, trigger, created_at_ms,
            telemetry_json
         ) VALUES (?1, ?2, ?3, NULL, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            new_cp_id,
            dst_session_id,
            dst_channel_id,
            src_cp.brief,
            remapped_seed,
            frame_refs_json,
            pins_json,
            src_cp.digest_rev.map(|r| r as i64),
            total_approx_tokens as i64,
            CheckpointTrigger::Manual.as_str(),
            created_at_ms as i64,
            telemetry_json,
        ],
    )
    .map_err(|e| format!("insert branch checkpoint: {e}"))?;

    tx.commit()
        .map_err(|e| format!("commit branch snapshot tx: {e}"))?;

    Ok(ContextCheckpoint {
        id: new_cp_id,
        session_id: dst_session_id.to_owned(),
        channel_id: dst_channel_id,
        parent_cp_id: None,
        brief: src_cp.brief,
        projected_seed: remapped_seed,
        frame_refs: remapped_frame_refs,
        pins: redacted_pins,
        digest_rev: src_cp.digest_rev,
        total_approx_tokens,
        burst_folded_count: src_cp.burst_folded_count,
        brief_source: src_cp.brief_source,
        digest_inlined: src_cp.digest_inlined,
        trigger: CheckpointTrigger::Manual,
        created_at_ms,
    })
}

pub(super) fn list_checkpoints(
    conn: &Connection,
    session_id: &str,
    limit: usize,
) -> Result<Vec<ContextCheckpointMeta>, String> {
    let limit = limit.clamp(1, MAX_CHECKPOINTS_PER_SESSION) as i64;
    let mut stmt = conn
        .prepare(
            "SELECT id, session_id, channel_id, parent_cp_id, brief, frame_refs_json, pins_json,
                    digest_rev, total_approx_tokens, trigger, created_at_ms, telemetry_json
             FROM context_checkpoints
             WHERE session_id = ?1
             ORDER BY created_at_ms DESC, rowid DESC
             LIMIT ?2",
        )
        .map_err(|e| format!("prepare list context checkpoints: {e}"))?;

    let rows = stmt
        .query_map(params![session_id, limit], |r| {
            let refs_raw: String = r.get(5)?;
            let pins_raw: String = r.get(6)?;
            let trigger_raw: String = r.get(9)?;
            let trigger =
                CheckpointTrigger::parse(&trigger_raw).unwrap_or(CheckpointTrigger::Manual);
            let frame_refs: Vec<CheckpointFrameRef> =
                serde_json::from_str(&refs_raw).unwrap_or_default();
            let mut full_count = 0;
            let mut stub_count = 0;
            let mut folded_count = 0;
            for f in &frame_refs {
                match f.mode {
                    FrameMode::Full => full_count += 1,
                    FrameMode::Stub => stub_count += 1,
                    FrameMode::Fold => folded_count += 1,
                }
            }
            let pins_count = serde_json::from_str::<Value>(&pins_raw)
                .ok()
                .and_then(|v| v.as_object().map(Map::len))
                .unwrap_or(0);
            let raw_brief: String = r.get(4)?;
            let telemetry_raw: Option<String> = r.get(11)?;
            let telemetry =
                parse_persisted_telemetry(telemetry_raw.as_deref(), &raw_brief, trigger, None);
            let brief = if raw_brief.len() > MAX_CHECKPOINT_LIST_BRIEF_BYTES {
                let mut end = MAX_CHECKPOINT_LIST_BRIEF_BYTES.saturating_sub(3);
                while end > 0 && !raw_brief.is_char_boundary(end) {
                    end -= 1;
                }
                format!("{}…", &raw_brief[..end])
            } else {
                raw_brief
            };
            Ok(ContextCheckpointMeta {
                id: r.get(0)?,
                session_id: r.get(1)?,
                channel_id: r.get(2)?,
                parent_cp_id: r.get(3)?,
                brief,
                digest_rev: r.get::<_, Option<i64>>(7)?.map(|v| v.max(0) as u64),
                total_approx_tokens: r.get::<_, i64>(8)?.max(0) as usize,
                full_count,
                stub_count,
                folded_count,
                burst_folded_count: telemetry.burst_folded_count,
                pins_count,
                brief_source: telemetry.brief_source,
                digest_inlined: telemetry.digest_inlined,
                trigger,
                created_at_ms: r.get::<_, i64>(10)?.max(0) as u64,
            })
        })
        .map_err(|e| format!("query list context checkpoints: {e}"))?;

    let mut out = Vec::new();
    for r in rows {
        out.push(r.map_err(|e| format!("read context checkpoint row: {e}"))?);
    }
    Ok(out)
}

fn row_to_checkpoint(r: &rusqlite::Row<'_>) -> rusqlite::Result<ContextCheckpoint> {
    let refs_raw: String = r.get(6)?;
    let pins_raw: String = r.get(7)?;
    let trigger_raw: String = r.get(10)?;
    let trigger = CheckpointTrigger::parse(&trigger_raw).unwrap_or(CheckpointTrigger::Manual);
    let brief: String = r.get(4)?;
    let projected_seed: String = r.get(5)?;
    let telemetry_raw: Option<String> = r.get(12)?;
    let telemetry = parse_persisted_telemetry(
        telemetry_raw.as_deref(),
        &brief,
        trigger,
        Some(&projected_seed),
    );
    Ok(ContextCheckpoint {
        id: r.get(0)?,
        session_id: r.get(1)?,
        channel_id: r.get(2)?,
        parent_cp_id: r.get(3)?,
        brief,
        projected_seed,
        frame_refs: serde_json::from_str(&refs_raw).unwrap_or_default(),
        pins: serde_json::from_str(&pins_raw).unwrap_or(Value::Object(Map::new())),
        digest_rev: r.get::<_, Option<i64>>(8)?.map(|v| v.max(0) as u64),
        total_approx_tokens: r.get::<_, i64>(9)?.max(0) as usize,
        burst_folded_count: telemetry.burst_folded_count,
        brief_source: telemetry.brief_source,
        digest_inlined: telemetry.digest_inlined,
        trigger,
        created_at_ms: r.get::<_, i64>(11)?.max(0) as u64,
    })
}

pub(super) fn get_checkpoint(
    conn: &Connection,
    id: &str,
) -> Result<Option<ContextCheckpoint>, String> {
    let row = conn
        .query_row(
            "SELECT id, session_id, channel_id, parent_cp_id, brief, projected_seed,
                    frame_refs_json, pins_json, digest_rev, total_approx_tokens, trigger,
                    created_at_ms, telemetry_json
             FROM context_checkpoints
             WHERE id = ?1",
            params![id],
            row_to_checkpoint,
        )
        .optional()
        .map_err(|e| format!("get context checkpoint {id}: {e}"))?;
    Ok(row)
}

pub(super) fn latest_checkpoint(
    conn: &Connection,
    session_id: &str,
) -> Result<Option<ContextCheckpoint>, String> {
    let row = conn
        .query_row(
            "SELECT id, session_id, channel_id, parent_cp_id, brief, projected_seed,
                    frame_refs_json, pins_json, digest_rev, total_approx_tokens, trigger,
                    created_at_ms, telemetry_json
             FROM context_checkpoints
             WHERE session_id = ?1
             ORDER BY created_at_ms DESC, rowid DESC
             LIMIT 1",
            params![session_id],
            row_to_checkpoint,
        )
        .optional()
        .map_err(|e| format!("latest context checkpoint for {session_id}: {e}"))?;
    Ok(row)
}

pub(super) enum Command {
    AppendFrame {
        req: Box<NewContextFrame>,
        reply: std::sync::mpsc::Sender<Result<ContextFrameMeta, String>>,
    },
    ListFrames {
        session_id: String,
        since_cp_id: Option<String>,
        kind: Option<FrameKind>,
        pinned: Option<bool>,
        limit: usize,
        reply: std::sync::mpsc::Sender<Result<Vec<ContextFrameMeta>, String>>,
    },
    GetFrame {
        id: String,
        reply: std::sync::mpsc::Sender<Result<Option<ContextFrame>, String>>,
    },
    SetPinned {
        session_id: String,
        id: String,
        pinned: bool,
        reply: std::sync::mpsc::Sender<Result<bool, String>>,
    },
    FoldFrames {
        session_id: String,
        channel_id: Option<String>,
        ids: Vec<String>,
        as_text: String,
        created_at_ms: u64,
        reply: std::sync::mpsc::Sender<Result<ContextFrameMeta, String>>,
    },
    Slice {
        session_id: String,
        since_cp_id: Option<String>,
        kinds: Option<Vec<FrameKind>>,
        explicit_ids: Option<Vec<String>>,
        opts: Box<SliceOptions>,
        reply: std::sync::mpsc::Sender<Result<SliceProjection, String>>,
    },
    CreateCheckpoint {
        req: Box<CreateCheckpointRequest>,
        reply: std::sync::mpsc::Sender<Result<ContextCheckpoint, String>>,
    },
    CloneCheckpointForBranch {
        src_cp_id: String,
        src_session_id: String,
        dst_session_id: String,
        dst_channel_id: Option<String>,
        created_at_ms: u64,
        reply: std::sync::mpsc::Sender<Result<ContextCheckpoint, String>>,
    },
    ListCheckpoints {
        session_id: String,
        limit: usize,
        reply: std::sync::mpsc::Sender<Result<Vec<ContextCheckpointMeta>, String>>,
    },
    GetCheckpoint {
        id: String,
        reply: std::sync::mpsc::Sender<Result<Option<ContextCheckpoint>, String>>,
    },
    ConsumePendingSeed {
        session_id: String,
        expected_cp_id: String,
        reply: std::sync::mpsc::Sender<Result<String, String>>,
    },
}

pub(super) fn consume_pending_checkpoint_seed(
    conn: &mut Connection,
    session_id: &str,
    expected_cp_id: &str,
) -> Result<String, String> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| format!("begin consume checkpoint seed tx: {e}"))?;
    let seed: Option<String> = tx
        .query_row(
            "SELECT projected_seed FROM context_checkpoints WHERE id = ?1 AND session_id = ?2",
            params![expected_cp_id, session_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| format!("read owned checkpoint seed {expected_cp_id}: {e}"))?;
    let Some(seed) = seed.filter(|s| !s.is_empty()) else {
        return Err(format!(
            "Owned checkpoint seed '{expected_cp_id}' is missing for session '{session_id}'."
        ));
    };
    let n = tx
        .execute(
            "UPDATE sessions
             SET checkpoint_seed_pending = 0
             WHERE id = ?1
               AND active_checkpoint_id = ?2
               AND checkpoint_seed_pending = 1",
            params![session_id, expected_cp_id],
        )
        .map_err(|e| format!("consume pending checkpoint seed {session_id}: {e}"))?;
    if n != 1 {
        return Err(format!(
            "Pending checkpoint seed '{expected_cp_id}' was not armed for session '{session_id}'."
        ));
    }
    tx.commit()
        .map_err(|e| format!("commit consume checkpoint seed tx: {e}"))?;
    Ok(seed)
}

impl Command {
    pub(super) fn execute(
        self,
        conn: &mut Connection,
        blobs: &BlobStore,
        max_unpinned_frames: usize,
    ) {
        match self {
            Self::AppendFrame { req, reply } => {
                let _ = reply.send(append_frame(conn, blobs, &req, max_unpinned_frames));
            }
            Self::ListFrames {
                session_id,
                since_cp_id,
                kind,
                pinned,
                limit,
                reply,
            } => {
                let _ = reply.send(list_frames(
                    conn,
                    &session_id,
                    since_cp_id.as_deref(),
                    kind,
                    pinned,
                    limit,
                ));
            }
            Self::GetFrame { id, reply } => {
                let _ = reply.send(get_frame(conn, blobs, &id));
            }
            Self::SetPinned {
                session_id,
                id,
                pinned,
                reply,
            } => {
                let _ = reply.send(set_pinned(conn, &session_id, &id, pinned));
            }
            Self::FoldFrames {
                session_id,
                channel_id,
                ids,
                as_text,
                created_at_ms,
                reply,
            } => {
                let _ = reply.send(fold_frames(
                    conn,
                    blobs,
                    &session_id,
                    channel_id,
                    &ids,
                    &as_text,
                    created_at_ms,
                    max_unpinned_frames,
                ));
            }
            Self::Slice {
                session_id,
                since_cp_id,
                kinds,
                explicit_ids,
                opts,
                reply,
            } => {
                let res = slice_frames_lazy(
                    conn,
                    blobs,
                    &session_id,
                    since_cp_id.as_deref(),
                    kinds.as_deref(),
                    explicit_ids.as_deref(),
                    &opts,
                );
                let _ = reply.send(res);
            }
            Self::CreateCheckpoint { req, reply } => {
                let _ = reply.send(create_checkpoint(conn, blobs, &req));
            }
            Self::CloneCheckpointForBranch {
                src_cp_id,
                src_session_id,
                dst_session_id,
                dst_channel_id,
                created_at_ms,
                reply,
            } => {
                let _ = reply.send(clone_checkpoint_for_branch(
                    conn,
                    blobs,
                    &src_cp_id,
                    &src_session_id,
                    &dst_session_id,
                    dst_channel_id,
                    created_at_ms,
                ));
            }
            Self::ListCheckpoints {
                session_id,
                limit,
                reply,
            } => {
                let _ = reply.send(list_checkpoints(conn, &session_id, limit));
            }
            Self::GetCheckpoint { id, reply } => {
                let _ = reply.send(get_checkpoint(conn, &id));
            }
            Self::ConsumePendingSeed {
                session_id,
                expected_cp_id,
                reply,
            } => {
                let _ = reply.send(consume_pending_checkpoint_seed(
                    conn,
                    &session_id,
                    &expected_cp_id,
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::schema::open_in_memory;

    fn mem_blobs() -> BlobStore {
        BlobStore::new(None, 16 * 1024, 2 * 1024 * 1024)
    }

    fn test_conn() -> Connection {
        open_in_memory().unwrap()
    }

    #[test]
    fn append_pin_fold_slice_and_retention_preserve_pinned_and_cited_frames() {
        let conn = open_in_memory().unwrap();
        let blobs = mem_blobs();

        let mut ids = Vec::new();
        for i in 1..=12u64 {
            let kind = if i % 3 == 1 {
                FrameKind::User
            } else if i % 3 == 2 {
                FrameKind::ReplEval
            } else {
                FrameKind::Assistant
            };
            let meta = append_frame(
                &conn,
                &blobs,
                &NewContextFrame {
                    session_id: "sess_demo".into(),
                    channel_id: Some("ch-1".into()),
                    kind,
                    summary: None,
                    body: format!("Frame body #{i} with payload {}", "x".repeat(400)),
                    pinned: i == 1,
                    refs: (kind == FrameKind::ReplEval).then(|| json!({ "submissionId": i })),
                    created_at_ms: 1000 + i,
                },
                5,
            )
            .unwrap();
            ids.push(meta.id);
        }

        assert!(get_frame(&conn, &blobs, &ids[0]).unwrap().is_some());
        assert!(get_frame(&conn, &blobs, &ids[1]).unwrap().is_none());
        for id in &ids[7..] {
            assert!(get_frame(&conn, &blobs, id).unwrap().is_some());
        }

        let fold = fold_frames(
            &conn,
            &blobs,
            "sess_demo",
            Some("ch-1".into()),
            &[ids[7].clone(), ids[8].clone()],
            "Summary of exploration frames 8-9",
            2000,
            20,
        )
        .unwrap();
        assert_eq!(fold.kind, FrameKind::Fold);
        assert!(get_frame(&conn, &blobs, &ids[7]).unwrap().is_some());
        assert!(get_frame(&conn, &blobs, &ids[8]).unwrap().is_some());

        let mut pins = Map::new();
        pins.insert("goal".into(), json!("ship track c"));
        let cp = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_demo".into(),
                channel_id: Some("ch-1".into()),
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Midpoint checkpoint".into(),
                pins,
                digest_rev: Some(42),
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 2,
                max_seed_tokens: 12_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 2100,
            },
        )
        .unwrap();
        assert!(cp.id.starts_with("cp-"));
        assert!(cp.projected_seed.contains("Midpoint checkpoint"));
        assert!(cp.projected_seed.contains("context log"));
        assert!(!cp.projected_seed.contains("(ctx/"));
        assert!(cp.projected_seed.contains("Room digest rev: r42"));
        assert!(cp.projected_seed.contains("Workspace pins (1): goal"));
        let (_, _, folded_count) = cp.counts();
        assert_eq!(folded_count, 2);

        for i in 13..=22u64 {
            append_frame(
                &conn,
                &blobs,
                &NewContextFrame {
                    session_id: "sess_demo".into(),
                    channel_id: Some("ch-1".into()),
                    kind: FrameKind::ReplEval,
                    summary: None,
                    body: format!("Later frame #{i}"),
                    pinned: false,
                    refs: None,
                    created_at_ms: 3000 + i,
                },
                3,
            )
            .unwrap();
        }
        assert!(get_frame(&conn, &blobs, &ids[0]).unwrap().is_some());
        assert!(get_frame(&conn, &blobs, &ids[7]).unwrap().is_some());
    }

    #[test]
    fn fold_sources_are_protected_as_transitive_retention_roots_at_retention_one() {
        let conn = open_in_memory().unwrap();
        let blobs = mem_blobs();
        let orig = append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_fold_gc".into(),
                channel_id: None,
                kind: FrameKind::ReplEval,
                summary: None,
                body: "Lossless original payload".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            },
            1,
        )
        .unwrap();
        let fold1 = fold_frames(
            &conn,
            &blobs,
            "sess_fold_gc",
            None,
            std::slice::from_ref(&orig.id),
            "First fold summary",
            101,
            1,
        )
        .unwrap();
        assert!(
            get_frame(&conn, &blobs, &orig.id).unwrap().is_some(),
            "folded source frame MUST remain fetchable at retention=1"
        );
        let fold2 = fold_frames(
            &conn,
            &blobs,
            "sess_fold_gc",
            None,
            std::slice::from_ref(&fold1.id),
            "Nested fold summary",
            102,
            1,
        )
        .unwrap();
        assert!(get_frame(&conn, &blobs, &fold2.id).unwrap().is_some());
        assert!(get_frame(&conn, &blobs, &fold1.id).unwrap().is_some());
        assert!(get_frame(&conn, &blobs, &orig.id).unwrap().is_some());
    }

    #[test]
    fn observation_masking_enforces_hard_max_tokens_and_rejects_impossible_pinned_budget() {
        let conn = open_in_memory().unwrap();
        let blobs = mem_blobs();
        let mut pinned_id = String::new();
        for i in 1..=10u64 {
            let meta = append_frame(
                &conn,
                &blobs,
                &NewContextFrame {
                    session_id: "sess_mask".into(),
                    channel_id: None,
                    kind: if i == 2 {
                        FrameKind::User
                    } else {
                        FrameKind::ReplEval
                    },
                    summary: Some(format!("step {i}")),
                    body: format!("Step {i} details: {}", "payload ".repeat(120)),
                    pinned: i == 1,
                    refs: Some(json!({ "submissionId": i })),
                    created_at_ms: 100 + i,
                },
                50,
            )
            .unwrap();
            if i == 1 {
                pinned_id = meta.id;
            }
        }

        let proj = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_mask",
            None,
            None,
            None,
            &SliceOptions {
                recent_full_frames: 2,
                max_seed_tokens: 1_200,
                header_label: "test".into(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(proj.frames[0].id, pinned_id);
        assert_eq!(proj.frames[0].mode, FrameMode::Full);
        assert!(proj.stub_count >= 5);
        assert!(proj.burst_folded_count >= 5);
        assert!(proj.seed_text.contains("-> frames f-"));
        assert!(!proj.seed_text.contains("(ctx/"));
        let tight = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_mask",
            None,
            None,
            None,
            &SliceOptions {
                max_seed_tokens: 320,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(tight.seed_text.contains("omitted for token budget"));
        assert!(!tight.seed_text.contains("(ctx/"));
        assert!(tight.total_approx_tokens <= 320);
        assert!(
            proj.total_approx_tokens <= 1_200,
            "hard max_tokens violated: {}",
            proj.total_approx_tokens
        );

        let tiny_err = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_mask",
            None,
            None,
            None,
            &SliceOptions {
                max_seed_tokens: 1,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(tiny_err.contains("budget"), "unexpected err: {tiny_err}");

        let pinned_err = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_mask",
            None,
            None,
            None,
            &SliceOptions {
                max_seed_tokens: 120,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(
            pinned_err.contains("pinned frames") || pinned_err.contains("budget"),
            "unexpected pinned overflow err: {pinned_err}"
        );
    }

    #[test]
    fn workspace_pins_are_recursively_redacted_in_pins_json_and_projected_seed() {
        let conn = open_in_memory().unwrap();
        let blobs = mem_blobs();
        let mut pins = Map::new();
        pins.insert(
            "cant_handle_secretkey99".into(),
            json!({
                "lease": "cant_lease_secretval123456",
                "nested": ["ok", "bearer cant_handle_nested999"]
            }),
        );
        let cp = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_pins".into(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Pin redaction test".into(),
                pins,
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 1000,
            },
        )
        .unwrap();
        let persisted_pins = serde_json::to_string(&cp.pins).unwrap();
        for secret in [
            "cant_handle_secretkey99",
            "cant_lease_secretval123456",
            "cant_handle_nested999",
        ] {
            assert!(
                !persisted_pins.contains(secret),
                "leaked in pins_json: {secret}"
            );
            assert!(
                !cp.projected_seed.contains(secret),
                "leaked in seed: {secret}"
            );
        }
        assert!(persisted_pins.contains("[redacted]"));
    }

    #[test]
    fn secrets_are_redacted_and_effective_max_blob_bytes_cap_matches_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let blobs = BlobStore::new(Some(dir.path().join("blobs")), 4096, 8192);
        let conn = open_in_memory().unwrap();
        let huge = format!(
            "CANT_LEASE=cant_lease_secret12345678901234567890 {}",
            "A".repeat(40_000)
        );
        let meta = append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_sec".into(),
                channel_id: None,
                kind: FrameKind::ReplEval,
                summary: None,
                body: huge,
                pinned: false,
                refs: None,
                created_at_ms: 500,
            },
            50,
        )
        .unwrap();
        assert!(meta.byte_len <= 8192);
        let full = get_frame(&conn, &blobs, &meta.id).unwrap().unwrap();
        assert_eq!(
            full.body.len(),
            meta.byte_len,
            "metadata byte_len must match stored body"
        );
        assert!(!full.body.contains("cant_lease_secret12345678901234567890"));
        assert!(full.body.contains("[redacted]"));
        let hash: Option<String> = conn
            .query_row(
                "SELECT body_blob_hash FROM session_events WHERE frame_id = ?1",
                params![meta.id],
                |r| r.get(0),
            )
            .unwrap();
        assert!(hash.is_some());
    }

    #[test]
    fn pending_rotation_target_survives_105_non_rotating_checkpoints() {
        let conn = open_in_memory().unwrap();
        let blobs = mem_blobs();
        conn.execute(
            "INSERT INTO sessions(id, driver, cwd, role, status, next_turn_seq, created_at, updated_at)
             VALUES ('sess_prune', 'agy', '/workspace/demo', 'peer', 'running', 1, 100, 100)",
            [],
        )
        .unwrap();
        let target = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_prune".into(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Deferred target".into(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 1000,
            },
        )
        .unwrap();
        conn.execute(
            "UPDATE sessions SET pending_rotation_cp_id = ?2 WHERE id = ?1",
            params!["sess_prune", target.id],
        )
        .unwrap();

        for i in 1..=105u64 {
            create_checkpoint(
                &conn,
                &blobs,
                &CreateCheckpointRequest {
                    session_id: "sess_prune".into(),
                    channel_id: None,
                    parent_cp_id: None,
                    since_cp_id: None,
                    brief: format!("Non-rotating #{i}"),
                    pins: Map::new(),
                    digest_rev: None,
                    digest_snapshot: None,
                    brief_source: None,
                    recent_full_frames: 4,
                    max_seed_tokens: 4_000,
                    trigger: CheckpointTrigger::Manual,
                    created_at_ms: 2000 + i,
                },
            )
            .unwrap();
        }
        assert!(
            get_checkpoint(&conn, &target.id).unwrap().is_some(),
            "pending rotation target MUST NOT be pruned by 105 later checkpoints"
        );
    }

    #[test]
    fn branch_snapshot_survives_parent_deletion_with_remapped_owned_frames() {
        let mut conn = open_in_memory().unwrap();
        let blobs = mem_blobs();
        conn.execute(
            "INSERT INTO sessions(id, driver, cwd, role, status, next_turn_seq, created_at, updated_at)
             VALUES ('sess_parent', 'agy', '/workspace/demo', 'peer', 'idle', 1, 100, 100)",
            [],
        )
        .unwrap();
        let f1 = append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_parent".into(),
                channel_id: None,
                kind: FrameKind::ReplEval,
                summary: Some("orig".into()),
                body: "Original parent frame body".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            },
            50,
        )
        .unwrap();
        let fold = fold_frames(
            &conn,
            &blobs,
            "sess_parent",
            None,
            std::slice::from_ref(&f1.id),
            "Folded parent exploration",
            101,
            50,
        )
        .unwrap();
        let cp = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_parent".into(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Parent handoff".into(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 102,
            },
        )
        .unwrap();

        let child_cp = clone_checkpoint_for_branch(
            &mut conn,
            &blobs,
            &cp.id,
            "sess_parent",
            "sess_child",
            None,
            200,
        )
        .unwrap();
        assert_eq!(child_cp.session_id, "sess_child");
        assert_ne!(child_cp.id, cp.id);
        assert!(!child_cp.projected_seed.contains(&f1.id));
        assert!(!child_cp.projected_seed.contains(&fold.id));
        assert_eq!(child_cp.projected_seed.len(), cp.projected_seed.len());
        for frame in &child_cp.frame_refs {
            assert!(child_cp.projected_seed.contains(&frame.id));
        }

        conn.execute("DELETE FROM sessions WHERE id = 'sess_parent'", [])
            .unwrap();
        assert!(get_checkpoint(&conn, &cp.id).unwrap().is_none());
        assert!(get_frame(&conn, &blobs, &f1.id).unwrap().is_none());

        let reloaded = get_checkpoint(&conn, &child_cp.id).unwrap().unwrap();
        assert_eq!(reloaded.frame_refs.len(), 2);
        for r in &reloaded.frame_refs {
            let f = get_frame(&conn, &blobs, &r.id).unwrap().unwrap();
            assert_eq!(f.meta.session_id, "sess_child");
        }
    }

    #[test]
    fn branch_clone_redacts_turn_credentials_and_detaches_unredacted_blob() {
        let tmp = tempfile::tempdir().unwrap();
        let blobs = BlobStore::new(Some(tmp.path().join("blobs")), 64, 1024 * 1024);
        let mut conn = open_in_memory().unwrap();
        conn.execute(
            "INSERT INTO sessions(id, driver, cwd, role, status, next_turn_seq, created_at, updated_at)
             VALUES ('sess_parent', 'agy', '/workspace/demo', 'peer', 'idle', 1, 100, 100),
                    ('sess_child', 'agy', '/workspace/demo', 'peer', 'idle', 1, 100, 100)",
            [],
        )
        .unwrap();

        let inline_secret = "inline lease cant_lease_secretA1";
        let blob_secret = format!(
            "prefix {} token cant_handle_secretB2 suffix",
            "x".repeat(5000)
        );
        let blob_payload = blobs.put_lossless_text(&blob_secret).unwrap();
        let parent_blob_hash = blob_payload
            .blob_hash
            .clone()
            .expect("large turn should spill to blob");
        record_blob_meta(
            &conn,
            &parent_blob_hash,
            blob_payload.raw_bytes,
            blob_payload.compressed_bytes,
        );

        // Insert unified turn rows (event_kind = 'turn', in_context = 1) holding raw credentials.
        conn.execute(
            "INSERT INTO session_events (
                session_id, event_kind, in_context, turn_seq, role,
                frame_id, frame_seq, frame_kind, summary, body, body_blob_hash,
                byte_len, approx_tokens, pinned, refs_json, created_at_ms
             ) VALUES
                ('sess_parent', 'turn', 1, 1, 'user', 'f-turn-inline', 1, 'user',
                 'inline lease cant_lease_secretA1', ?1, NULL, ?2, 10, 0, '{\"turnSeq\":1}', 100),
                ('sess_parent', 'turn', 1, 2, 'assistant', 'f-turn-blob', 2, 'assistant',
                 'blob summary', ?3, ?4, ?5, 60, 0, '{\"turnSeq\":2}', 101)",
            params![
                inline_secret,
                inline_secret.len() as i64,
                blob_payload.inline_text,
                parent_blob_hash,
                blob_payload.raw_bytes as i64,
            ],
        )
        .unwrap();

        let cp = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_parent".into(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Branch with turn secrets".into(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 102,
            },
        )
        .unwrap();

        let child_cp = clone_checkpoint_for_branch(
            &mut conn,
            &blobs,
            &cp.id,
            "sess_parent",
            "sess_child",
            None,
            200,
        )
        .unwrap();
        assert_eq!(child_cp.frame_refs.len(), 2);

        // Inspect child rows directly in SQLite and on-disk blobs to verify zero secret at rest.
        let mut stmt = conn
            .prepare(
                "SELECT summary, body, body_blob_hash, byte_len
                 FROM session_events
                 WHERE session_id = 'sess_child'
                 ORDER BY frame_seq ASC",
            )
            .unwrap();
        let rows: Vec<(String, String, Option<String>, i64)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows.len(), 2);

        // Row 1: inline turn redacted in both body and summary.
        assert!(!rows[0].0.contains("cant_lease_secretA1"));
        assert!(!rows[0].1.contains("cant_lease_secretA1"));
        assert!(rows[0].1.contains("[redacted]"));

        // Row 2: spilled turn must reference a NEW redacted blob, never the parent's raw blob.
        let child_hash = rows[1]
            .2
            .as_deref()
            .expect("redacted large body should spill to its own blob");
        assert_ne!(child_hash, parent_blob_hash);
        assert!(!rows[1].1.contains("cant_handle_secretB2"));
        let child_text = blobs.get_text(&rows[1].1, Some(child_hash), rows[1].3 as usize);
        assert!(!child_text.contains("cant_handle_secretB2"));
        assert!(child_text.contains("[redacted]"));

        // Parent's raw blob remains lossless.
        let parent_text = blobs.get_text(
            &blob_payload.inline_text,
            Some(&parent_blob_hash),
            blob_payload.raw_bytes,
        );
        assert_eq!(parent_text, blob_secret);
    }

    #[test]
    fn impossible_pinned_budget_rejects_with_zero_body_hydrations() {
        let metas: Vec<ContextFrameMeta> = (1..=50)
            .map(|i| ContextFrameMeta {
                id: format!("f-pin-{i:04}"),
                session_id: "sess_pins".into(),
                channel_id: None,
                seq: i,
                kind: FrameKind::User,
                summary: format!("pin {i}"),
                byte_len: 64 * 1024,
                approx_tokens: 16 * 1024,
                pinned: true,
                refs: None,
                created_at_ms: 100 + i,
            })
            .collect();

        let mut load_calls = 0usize;
        let err = project_with_loader(
            &metas,
            &SliceOptions {
                max_seed_tokens: 1_000,
                ..Default::default()
            },
            |_ids| {
                load_calls += 1;
                Ok(HashMap::new())
            },
        )
        .expect_err("impossible pinned budget must fail before hydrating bodies");
        assert_eq!(
            load_calls, 0,
            "impossible pinned budget MUST perform zero body hydrations"
        );
        assert!(err.contains("budget exceeded"), "unexpected error: {err}");
    }

    #[test]
    fn mandatory_protected_user_frame_keeps_retrievable_stub_or_fails_budget() {
        let conn = test_conn();
        let blobs = mem_blobs();
        let big_user = append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_prot".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: Some("Refactor parser".into()),
                body: format!(
                    "Refactor parser error recovery cleanly\n{}",
                    "u".repeat(6000)
                ),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            },
            50,
        )
        .unwrap();

        // Tight budget (~95 tokens) keeps a bounded retrievable excerpt with a frame ID.
        let proj = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_prot",
            None,
            None,
            None,
            &SliceOptions {
                recent_full_frames: 2,
                max_seed_tokens: 95,
                header_label: "tight".into(),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            proj.seed_text
                .contains(&format!("truncated; read frame {}", big_user.id)),
            "protected user intent must retain a retrievable frame handle: {}",
            proj.seed_text
        );
        assert!(
            !proj.seed_text.contains("omitted for token budget"),
            "sole protected user frame must never collapse to a bare omission banner: {}",
            proj.seed_text
        );

        // Exact budget that fits header + retrievable stub (too small for truncated full excerpt):
        // MUST demote to retrievable stub rather than omitting.
        let stub_line = render_stub_line(&big_user);
        let hdr_len = build_header_text(
            &SliceOptions {
                header_label: "tight".into(),
                ..Default::default()
            },
            10_000,
            true,
        )
        .unwrap()
        .0
        .len();
        let exact_stub_tokens = approx_tokens(hdr_len + 11 + stub_line.len());
        let stub_proj = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_prot",
            None,
            None,
            None,
            &SliceOptions {
                recent_full_frames: 2,
                max_seed_tokens: exact_stub_tokens,
                header_label: "tight".into(),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            stub_proj
                .seed_text
                .contains(&format!("-> read frame {}", big_user.id)),
            "tight protected user frame must fall back to retrievable stub: {}",
            stub_proj.seed_text
        );
        assert!(!stub_proj.seed_text.contains("omitted for token budget"));
        assert_eq!(stub_proj.total_approx_tokens, exact_stub_tokens);

        // Impossibly tiny budget smaller than header + mandatory user stub: MUST fail loudly!
        let err = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_prot",
            None,
            None,
            None,
            &SliceOptions {
                recent_full_frames: 2,
                max_seed_tokens: exact_stub_tokens.saturating_sub(1),
                header_label: "tight".into(),
                ..Default::default()
            },
        )
        .expect_err("budget too small for mandatory user frame must fail instead of dropping it");
        assert!(err.contains("budget exceeded"), "unexpected error: {err}");
    }

    #[test]
    fn json_escaped_control_bytes_exceeding_runner_budget_rejected() {
        let conn = test_conn();
        let blobs = mem_blobs();
        for i in 0..2 {
            append_frame(
                &conn,
                &blobs,
                &NewContextFrame {
                    session_id: "sess_esc".into(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: Some(format!("ctrl-{i}")),
                    body: "\u{0000}".repeat(200 * 1024),
                    pinned: false,
                    refs: None,
                    created_at_ms: 100 + i,
                },
                50,
            )
            .unwrap();
        }
        let err = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_esc",
            None,
            None,
            None,
            &SliceOptions {
                recent_full_frames: 4,
                max_seed_tokens: 120_000,
                header_label: "esc".into(),
                ..Default::default()
            },
        )
        .expect_err("400 KiB of NUL bytes (>2.4 MiB JSON-escaped) must be rejected");
        assert!(
            err.contains("runner JSON payload limit"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn manual_to_auto_to_auto_preserves_meaningful_brief() {
        let conn = test_conn();
        let blobs = mem_blobs();
        append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_chain".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "step 1".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            },
            50,
        )
        .unwrap();
        let manual = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_chain".into(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Ship parser v2 without breaking wire compat".into(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 101,
            },
        )
        .unwrap();

        append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_chain".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "step 2".into(),
                pinned: false,
                refs: None,
                created_at_ms: 102,
            },
            50,
        )
        .unwrap();
        let auto1 = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_chain".into(),
                channel_id: None,
                parent_cp_id: Some(manual.id.clone()),
                since_cp_id: Some(manual.id.clone()),
                brief: String::new(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::AutoThreshold,
                created_at_ms: 103,
            },
        )
        .unwrap();
        assert_eq!(auto1.trigger, CheckpointTrigger::AutoThreshold);
        assert_eq!(auto1.brief, "Ship parser v2 without breaking wire compat");
        assert!(auto1
            .projected_seed
            .contains("Ship parser v2 without breaking wire compat"));

        append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_chain".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "step 3".into(),
                pinned: false,
                refs: None,
                created_at_ms: 104,
            },
            50,
        )
        .unwrap();
        let auto2 = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_chain".into(),
                channel_id: None,
                parent_cp_id: Some(auto1.id.clone()),
                since_cp_id: Some(auto1.id.clone()),
                brief: String::new(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::AutoThreshold,
                created_at_ms: 105,
            },
        )
        .unwrap();
        assert_eq!(auto2.trigger, CheckpointTrigger::AutoThreshold);
        assert_eq!(auto2.brief, "Ship parser v2 without breaking wire compat");
        assert!(auto2
            .projected_seed
            .contains("Ship parser v2 without breaking wire compat"));
    }

    #[test]
    fn consume_pending_checkpoint_seed_is_atomic_and_rejects_mismatch() {
        let mut conn = test_conn();
        let blobs = mem_blobs();
        conn.execute(
            "INSERT INTO sessions(id, driver, cwd, role, status, next_turn_seq, created_at, updated_at, active_checkpoint_id, checkpoint_seed_pending)
             VALUES ('sess_seed', 'agy', '/workspace/demo', 'peer', 'hibernated', 1, 100, 100, NULL, 0)",
            [],
        )
        .unwrap();
        let cp = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_seed".into(),
                channel_id: None,
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Atomic seed brief".into(),
                pins: Map::new(),
                digest_rev: None,
                digest_snapshot: None,
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 101,
            },
        )
        .unwrap();
        conn.execute(
            "UPDATE sessions SET active_checkpoint_id = ?1, checkpoint_seed_pending = 1 WHERE id = 'sess_seed'",
            params![&cp.id],
        )
        .unwrap();

        // Wrong expected_cp_id fails without disarming pending flag.
        assert!(consume_pending_checkpoint_seed(&mut conn, "sess_seed", "cp-wrong").is_err());
        let armed: i64 = conn
            .query_row(
                "SELECT checkpoint_seed_pending FROM sessions WHERE id = 'sess_seed'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(armed, 1);

        // Matching consume returns exact seed and disarms flag atomically.
        let seed = consume_pending_checkpoint_seed(&mut conn, "sess_seed", &cp.id).unwrap();
        assert!(seed.contains("Atomic seed brief"));
        let disarmed: i64 = conn
            .query_row(
                "SELECT checkpoint_seed_pending FROM sessions WHERE id = 'sess_seed'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(disarmed, 0);

        // Second consume fails cleanly.
        assert!(consume_pending_checkpoint_seed(&mut conn, "sess_seed", &cp.id).is_err());
    }

    #[test]
    fn tiny_user_frame_fits_tight_budget_without_growing_to_stub() {
        let conn = test_conn();
        let blobs = mem_blobs();
        let tiny = append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_tiny".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "hi".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            },
            50,
        )
        .unwrap();

        // A 42-token budget must still fit the smaller Full frame without growing to a Stub.
        let proj = slice_frames_lazy(
            &conn,
            &blobs,
            "sess_tiny",
            None,
            None,
            None,
            &SliceOptions {
                recent_full_frames: 2,
                max_seed_tokens: 42,
                header_label: "tiny".into(),
                ..Default::default()
            },
        )
        .expect("sole tiny user frame 'hi' must fit a 42-token budget");
        assert_eq!(proj.full_count, 1);
        assert_eq!(proj.stub_count, 0);
        assert!(proj.seed_text.contains(&tiny.id));
        assert!(proj.seed_text.contains("\nhi"));
        assert!(proj.total_approx_tokens <= 42);
    }

    #[test]
    fn burst_folding_collapses_ok_repl_runs_and_preserves_errors_pins_and_short_runs() {
        let conn = test_conn();
        let blobs = mem_blobs();
        let mut ids = Vec::new();
        // Sequence:
        // 1..=2: ok ReplEval (short run of 2 -> NOT folded)
        // 3: error ReplEval (isError: true -> NEVER folded, rendered with `err`)
        // 4..=6: ok ReplEval (run of 3 -> folded into 1 burst)
        // 7: pinned ok ReplEval (NEVER folded, stays Full)
        // 8..=10: ok ReplEval (run of 3 -> folded into 1 burst)
        // 11: lost ReplEval (status: "lost" -> NEVER folded, rendered with `lost`)
        // 12: recent Assistant (Full)
        let specs: Vec<(FrameKind, bool, &str, Option<Value>)> = vec![
            (
                FrameKind::ReplEval,
                false,
                "[#1 ok] legacy prefix stripped",
                Some(json!({"submissionId": 1, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "second short ok",
                Some(json!({"submissionId": 2, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "failing eval must stay visible",
                Some(json!({"submissionId": 3, "status": "error", "isError": true})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "burst A step 1",
                Some(json!({"submissionId": 4, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "burst A step 2",
                Some(json!({"submissionId": 5, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "burst A final step ✓",
                Some(json!({"submissionId": 6, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                true,
                "pinned mid-burst",
                Some(json!({"submissionId": 7, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "burst B step 1",
                Some(json!({"submissionId": 8, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "burst B step 2",
                Some(json!({"submissionId": 9, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "burst B final step",
                Some(json!({"submissionId": 10, "status": "ok", "isError": false})),
            ),
            (
                FrameKind::ReplEval,
                false,
                "lost runner frame",
                Some(json!({"submissionId": 11, "status": "lost", "isError": false})),
            ),
            (FrameKind::Assistant, false, "recent summary", None),
        ];
        for (idx, (kind, pinned, summary, refs)) in specs.into_iter().enumerate() {
            let m = append_frame(
                &conn,
                &blobs,
                &NewContextFrame {
                    session_id: "sess_burst".into(),
                    channel_id: None,
                    kind,
                    summary: Some(summary.into()),
                    body: format!("Body for step {}", idx + 1),
                    pinned,
                    refs,
                    created_at_ms: 100 + idx as u64,
                },
                50,
            )
            .unwrap();
            ids.push(m.id);
        }

        let project = |max_seed_tokens| {
            slice_frames_lazy(
                &conn,
                &blobs,
                "sess_burst",
                None,
                None,
                None,
                &SliceOptions {
                    recent_full_frames: 1,
                    max_seed_tokens,
                    header_label: "burst".into(),
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let proj = project(4_000);

        // All 12 frames remain lossless in frame_refs and retrievable via get_frame.
        assert_eq!(proj.frames.len(), 12);
        assert_eq!(proj.full_count, 2); // pinned #7 + recent assistant #12
        assert_eq!(proj.stub_count, 10);
        assert_eq!(proj.burst_folded_count, 6); // runs #4..#6 (3) + #8..#10 (3)
        for id in &ids {
            assert!(get_frame(&conn, &blobs, id).unwrap().is_some());
        }

        // Short run #1..#2 stays unfolded; legacy `[#1 ok] ` prefix is not duplicated.
        let first_stub = format!(
            "[repl #1 · 4 tok · legacy prefix stripped -> read frame {}]",
            ids[0]
        );
        assert!(proj.seed_text.contains(&first_stub));
        assert!(!proj.seed_text.contains("[#1 ok]"));
        assert!(proj.seed_text.contains(&format!(
            "[repl #2 · 4 tok · second short ok -> read frame {}]",
            ids[1]
        )));

        // Error frame #3 and lost frame #11 NEVER fold and keep visible tags.
        assert!(proj.seed_text.contains(&format!(
            "[repl #3 err · 4 tok · failing eval must stay visible -> read frame {}]",
            ids[2]
        )));
        assert!(proj.seed_text.contains(&format!(
            "[repl #11 lost · 4 tok · lost runner frame -> read frame {}]",
            ids[10]
        )));

        // Pinned frame #7 breaks the burst and stays Full.
        assert!(proj.seed_text.contains("Body for step 7"));

        // Contiguous ok runs #4..#6 and #8..#10 fold into compact burst lines.
        let burst = format!(
            "[repl #4..#6 (3 ok · 12 tok) · last: burst A final step ✓ -> frames {}..{}]",
            ids[3], ids[5]
        );
        assert!(proj.seed_text.contains(&burst));
        assert_eq!(proj.frames[3].approx_tokens, approx_tokens(burst.len()));
        assert_eq!(proj.frames[4].approx_tokens, 0);
        assert_eq!(proj.frames[5].approx_tokens, 0);
        assert!(
            proj.seed_text.contains(&format!(
                "[repl #8..#10 (3 ok · 12 tok) · last: burst B final step -> frames {}..{}]",
                ids[7], ids[9]
            )),
            "seed:\n{}",
            proj.seed_text
        );
        // Omit through #5: #6 must reappear as a single stub at the UTF-8 byte limit.
        let (header, _) = proj.seed_text.split_once(&first_stub).unwrap();
        let (_, tail) = proj.seed_text.split_once(&burst).unwrap();
        let stub = format!(
            "[repl #6 · 4 tok · burst A final step ✓ -> read frame {}]",
            ids[5]
        );
        let expected = format!("{header}{}\n\n{stub}{tail}", omission_banner(5));
        let tight = project(approx_tokens(expected.len()));
        assert_eq!(tight.seed_text, expected);
        assert_eq!(tight.burst_folded_count, 3);
        assert!(tight.frames[..5]
            .iter()
            .all(|frame| frame.approx_tokens == 0));
        assert_eq!(tight.frames[5].approx_tokens, approx_tokens(stub.len()));
        assert_eq!(tight.frames[6..], proj.frames[6..]);
    }

    #[test]
    fn inline_room_digest_drops_gracefully_under_tight_max_tokens_before_pins_or_error() {
        let conn = test_conn();
        let blobs = mem_blobs();
        let user = append_frame(
            &conn,
            &blobs,
            &NewContextFrame {
                session_id: "sess_digest_tight".into(),
                channel_id: Some("ch-1".into()),
                kind: FrameKind::User,
                summary: Some("Keep it tight".into()),
                body: "ok".into(),
                pinned: true,
                refs: None,
                created_at_ms: 100,
            },
            50,
        )
        .unwrap();

        let mut pins = Map::new();
        pins.insert("goal".into(), json!("ship-n36"));
        let long_digest = format!(
            "direction: {} | decisions: keep client agnostic",
            "context ".repeat(50)
        );

        // Generous budget inlines room/digest and persists digest_inlined = true.
        let roomy = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_digest_tight".into(),
                channel_id: Some("ch-1".into()),
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Manual brief".into(),
                pins: pins.clone(),
                digest_rev: Some(42),
                digest_snapshot: Some(long_digest.clone()),
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: 4_000,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 200,
            },
        )
        .unwrap();
        assert!(roomy.digest_inlined);
        assert_eq!(roomy.brief_source, CheckpointBriefSource::Manual);
        assert!(roomy.projected_seed.contains("Room digest rev: r42"));
        assert!(roomy.projected_seed.contains("Room digest: direction:"));
        let reloaded = get_checkpoint(&conn, &roomy.id).unwrap().unwrap();
        assert!(reloaded.digest_inlined);
        assert_eq!(reloaded.brief_source, CheckpointBriefSource::Manual);
        let listed = list_checkpoints(&conn, "sess_digest_tight", 10).unwrap();
        assert!(listed[0].digest_inlined);
        assert_eq!(listed[0].brief_source, CheckpointBriefSource::Manual);

        // Tight budget that fits header + pins + pinned user frame WITHOUT the ~430-byte digest
        // MUST drop the inlined digest text cleanly rather than dropping pins or failing!
        let base_hdr = build_header_text(
            &SliceOptions {
                header_label: "cp-123456789012".into(),
                brief: Some("Manual brief".into()),
                pins: Some(pins.clone()),
                digest_rev: Some(42),
                digest_snapshot: Some(long_digest.clone()),
                ..Default::default()
            },
            10_000,
            false,
        )
        .unwrap()
        .0;
        let pinned_block = render_full_block(&user, "ok", None);
        let tight_tokens = approx_tokens(base_hdr.len() + 11 + pinned_block.len() + 16);

        let tight = create_checkpoint(
            &conn,
            &blobs,
            &CreateCheckpointRequest {
                session_id: "sess_digest_tight".into(),
                channel_id: Some("ch-1".into()),
                parent_cp_id: None,
                since_cp_id: None,
                brief: "Manual brief".into(),
                pins,
                digest_rev: Some(42),
                digest_snapshot: Some(long_digest),
                brief_source: None,
                recent_full_frames: 4,
                max_seed_tokens: tight_tokens,
                trigger: CheckpointTrigger::Manual,
                created_at_ms: 201,
            },
        )
        .expect("tight budget must gracefully drop inline digest before failing");
        assert!(!tight.digest_inlined);
        assert!(tight.projected_seed.contains("Room digest rev: r42"));
        assert!(!tight.projected_seed.contains("Room digest: direction:"));
        assert!(tight.projected_seed.contains("Workspace pins data:"));
        assert!(tight.projected_seed.contains(&user.id));
        assert!(tight.total_approx_tokens <= tight_tokens);
    }
}
