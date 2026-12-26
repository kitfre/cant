//! Revisioned shared room environment (`room/*`) with structural diffs and read-set tracking.

use crate::sessions::CleanupAuthority;
use cant_protocol::daemon::{
    RoomBinding, RoomBindingKind, RoomBindingRevision, RoomChangeOp, RoomEnvChange, RoomEnvSnapshot,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;

const MAX_CHANGELOG_LEN: usize = 128;
const MAX_KEY_SEGMENT_LEN: usize = 64;
const MAX_DELTA_LINES: usize = 12;
pub(crate) const MAX_ROOM_DIGEST_SNAPSHOT_BYTES: usize = 600;

fn sanitize_digest_fragment(raw: &str) -> String {
    let redacted = crate::pool::runtime::redact(raw.to_owned());
    let mut out = String::with_capacity(redacted.len());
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
    out
}

fn truncate_utf8_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    if max_bytes == 0 {
        return String::new();
    }
    const ELLIPSIS: &str = "…";
    if max_bytes <= ELLIPSIS.len() {
        let mut end = max_bytes;
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        return text[..end].to_owned();
    }
    let mut end = max_bytes - ELLIPSIS.len();
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ELLIPSIS}", text[..end].trim_end())
}

fn digest_value_items(value: &Value, max_items: usize) -> Vec<String> {
    match value {
        Value::String(s) => {
            let cleaned = sanitize_digest_fragment(s);
            if cleaned.is_empty() {
                Vec::new()
            } else {
                vec![cleaned]
            }
        }
        Value::Array(items) => items
            .iter()
            .filter_map(|item| match item {
                Value::String(s) => Some(sanitize_digest_fragment(s)),
                Value::Null => None,
                other => Some(sanitize_digest_fragment(&other.to_string())),
            })
            .filter(|s| !s.is_empty())
            .take(max_items)
            .collect(),
        Value::Null => Vec::new(),
        other => {
            let cleaned = sanitize_digest_fragment(&other.to_string());
            if cleaned.is_empty() {
                Vec::new()
            } else {
                vec![cleaned]
            }
        }
    }
}

/// Format a generic `room/digest` value into a compact, redacted, single-line summary
/// bounded to at most `max_bytes` UTF-8 bytes.
pub(crate) fn format_room_digest_snapshot(value: &Value, max_bytes: usize) -> Option<String> {
    if max_bytes == 0 {
        return None;
    }
    let raw = match value {
        Value::Object(map) => {
            let mut segments: Vec<String> = Vec::new();
            let mut matched_known = false;
            if let Some(dir) = map.get("direction") {
                let items = digest_value_items(dir, 1);
                if let Some(first) = items.first() {
                    matched_known = true;
                    segments.push(format!("direction: {}", truncate_utf8_bytes(first, 240)));
                }
            }
            if let Some(decisions) = map.get("decisions") {
                let items = digest_value_items(decisions, 3);
                if !items.is_empty() {
                    matched_known = true;
                    let joined = items
                        .iter()
                        .map(|s| truncate_utf8_bytes(s, 140))
                        .collect::<Vec<_>>()
                        .join("; ");
                    segments.push(format!("decisions: {joined}"));
                }
            }
            let open_q = map
                .get("openQuestions")
                .or_else(|| map.get("open_questions"));
            if let Some(oq) = open_q {
                let items = digest_value_items(oq, 3);
                if !items.is_empty() {
                    matched_known = true;
                    let joined = items
                        .iter()
                        .map(|s| truncate_utf8_bytes(s, 120))
                        .collect::<Vec<_>>()
                        .join("; ");
                    segments.push(format!("openQuestions: {joined}"));
                }
            }
            if let Some(verify) = map.get("verify") {
                let items = digest_value_items(verify, 1);
                if let Some(first) = items.first() {
                    matched_known = true;
                    segments.push(format!("verify: {}", truncate_utf8_bytes(first, 140)));
                }
            }
            if !matched_known {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                for k in keys.into_iter().take(4) {
                    if let Some(v) = map.get(k) {
                        let items = digest_value_items(v, 2);
                        if !items.is_empty() {
                            let joined = items
                                .iter()
                                .map(|s| truncate_utf8_bytes(s, 120))
                                .collect::<Vec<_>>()
                                .join("; ");
                            segments.push(format!("{}: {joined}", sanitize_digest_fragment(k)));
                        }
                    }
                }
            }
            segments.join(" | ")
        }
        Value::String(s) => sanitize_digest_fragment(s),
        Value::Null => String::new(),
        other => sanitize_digest_fragment(&other.to_string()),
    };
    let sanitized = sanitize_digest_fragment(&raw);
    if sanitized.is_empty() {
        None
    } else {
        Some(truncate_utf8_bytes(&sanitized, max_bytes))
    }
}

/// Outcome of reading a valid room binding key, separating absent keys from
/// invalid keys or channel/authorization errors.
#[derive(Debug, Clone)]
pub enum RoomGetOutcome {
    Found(RoomBinding),
    Missing(String),
}

enum KeyLookup {
    Found(String),
    NotFound(String),
}

/// Validated `namespace/name` key for a room environment binding.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RoomBindingKey {
    namespace: String,
    name: String,
    full: String,
}

impl RoomBindingKey {
    pub fn as_str(&self) -> &str {
        &self.full
    }

    pub fn parse_qualified(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        let Some((ns, name)) = trimmed.split_once('/') else {
            return Err(format!(
                "Expected qualified room binding key 'namespace/name', got '{trimmed}'."
            ));
        };
        if name.contains('/') {
            return Err(format!(
                "Room binding key '{trimmed}' must contain at most one '/'."
            ));
        }
        validate_segment(ns, "namespace")?;
        validate_segment(name, "binding name")?;
        Ok(Self {
            namespace: ns.to_string(),
            name: name.to_string(),
            full: format!("{ns}/{name}"),
        })
    }

    /// Resolve a write target key according to ownership rules:
    /// - `room/<name>` or bare `<name>` with `shared == true` -> `room/<name>`
    /// - bare `<name>` with `shared == false` -> `<owner_handle>/<name>`
    /// - `<ns>/<name>` -> allowed only when `ns == owner_handle` or `ns == "room"`
    pub fn for_write(raw: &str, owner_handle: &str, shared: bool) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Room binding name cannot be empty.".into());
        }
        let owner_ns = sanitize_namespace(owner_handle);
        if trimmed.contains('/') {
            let parsed = Self::parse_qualified(trimmed)?;
            if parsed.namespace != owner_ns && parsed.namespace != "room" {
                return Err(format!(
                    "Cannot write to '{}' as '{}'; write to '{}/{}' or shared 'room/{}'.",
                    parsed.full, owner_ns, owner_ns, parsed.name, parsed.name
                ));
            }
            return Ok(parsed);
        }
        validate_segment(trimmed, "binding name")?;
        let ns = if shared { "room" } else { owner_ns.as_str() };
        Ok(Self {
            namespace: ns.to_string(),
            name: trimmed.to_string(),
            full: format!("{ns}/{trimmed}"),
        })
    }
}

fn validate_segment(seg: &str, label: &str) -> Result<(), String> {
    if seg.is_empty() {
        return Err(format!("Room {label} cannot be empty."));
    }
    if seg.len() > MAX_KEY_SEGMENT_LEN {
        return Err(format!(
            "Room {label} '{seg}' exceeds {MAX_KEY_SEGMENT_LEN} characters."
        ));
    }
    if !seg
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '?' | '!' | '*' | '.'))
    {
        return Err(format!(
            "Room {label} '{seg}' contains invalid characters; use ASCII letters, digits, or - _ ? ! * ."
        ));
    }
    Ok(())
}

fn sanitize_namespace(handle: &str) -> String {
    let cleaned: String = handle
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-');
    if trimmed.is_empty() {
        "peer".into()
    } else if trimmed.len() > MAX_KEY_SEGMENT_LEN {
        trimmed[..MAX_KEY_SEGMENT_LEN].to_string()
    } else {
        trimmed.to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadCursor {
    read_rev: u64,
    warned_rev: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomBindingManifest {
    pub key: String,
    pub kind: &'static str,
    pub owner_handle: String,
    pub shape: String,
    pub doc: Option<String>,
    pub rev: u64,
    pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum WatchPattern {
    Any,
    Namespace(String),
    Exact(String),
}

impl WatchPattern {
    pub fn parse(raw: &str, caller_handle: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Watch key pattern cannot be empty.".into());
        }
        if trimmed == "*" {
            return Ok(Self::Any);
        }
        if let Some(ns) = trimmed.strip_suffix("/*") {
            validate_segment(ns, "namespace")?;
            return Ok(Self::Namespace(ns.to_string()));
        }
        if trimmed.contains('/') {
            let parsed = RoomBindingKey::parse_qualified(trimmed)?;
            return Ok(Self::Exact(parsed.as_str().to_string()));
        }
        validate_segment(trimmed, "binding name")?;
        // Bare name in watch defaults to shared `room/<name>` unless explicitly qualified;
        // if caller wants their own namespace they can write `<handle>/<name>`.
        let _ = caller_handle;
        Ok(Self::Exact(format!("room/{trimmed}")))
    }

    pub fn as_str(&self) -> String {
        match self {
            Self::Any => "*".into(),
            Self::Namespace(ns) => format!("{ns}/*"),
            Self::Exact(k) => k.clone(),
        }
    }

    pub fn matches(&self, key: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Namespace(ns) => key
                .split_once('/')
                .is_some_and(|(kns, _)| kns == ns.as_str()),
            Self::Exact(exact) => key == exact,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RoomWatchFilter {
    AnyChange,
    Equals { value: Value },
    FieldEquals { field: String, value: Value },
    OneOf { values: Vec<Value> },
    FieldOneOf { field: String, values: Vec<Value> },
}

impl RoomWatchFilter {
    pub fn matches(&self, binding: Option<&RoomBinding>) -> bool {
        match self {
            Self::AnyChange => true,
            Self::Equals { value } => matches!(
                binding.map(|b| &b.kind),
                Some(RoomBindingKind::Value { value: cur }) if cur == value
            ),
            Self::FieldEquals { field, value } => matches!(
                binding.map(|b| &b.kind),
                Some(RoomBindingKind::Value { value: Value::Object(map) }) if map.get(field) == Some(value)
            ),
            Self::OneOf { values } => matches!(
                binding.map(|b| &b.kind),
                Some(RoomBindingKind::Value { value: cur }) if values.iter().any(|v| v == cur)
            ),
            Self::FieldOneOf { field, values } => matches!(
                binding.map(|b| &b.kind),
                Some(RoomBindingKind::Value { value: Value::Object(map) })
                    if map.get(field).is_some_and(|cur| values.iter().any(|v| v == cur))
            ),
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::AnyChange => "any".into(),
            Self::Equals { value } => format!("== {}", preview_scalar(value)),
            Self::FieldEquals { field, value } => {
                format!(".{field} == {}", preview_scalar(value))
            }
            Self::OneOf { values } => {
                let items: Vec<String> = values.iter().map(preview_scalar).collect();
                format!("in [{}]", items.join(", "))
            }
            Self::FieldOneOf { field, values } => {
                let items: Vec<String> = values.iter().map(preview_scalar).collect();
                format!(".{field} in [{}]", items.join(", "))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomWatch {
    pub id: String,
    pub watcher_session_id: String,
    pub watcher_handle: String,
    pub pattern: WatchPattern,
    pub filter: RoomWatchFilter,
    pub once: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomWatchHit {
    pub once: bool,
    pub watch_id: String,
    pub watcher_session_id: String,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub enum CasExpectation {
    Any,
    Absent,
    Rev(u64),
}

/// Only a failed precondition is known to precede the write. In particular,
/// a storage error must never be treated as a revision conflict.
#[derive(Debug)]
pub(super) enum SetError {
    Conflict(String),
    Other(String),
}

impl From<String> for SetError {
    fn from(message: String) -> Self {
        Self::Other(message)
    }
}

impl From<SetError> for String {
    fn from(error: SetError) -> Self {
        match error {
            SetError::Conflict(message) | SetError::Other(message) => message,
        }
    }
}

impl CasExpectation {
    /// Optional `:based-on` uses zero as the sentinel for a new binding.
    pub(super) fn from_based_on(based_on: Option<u64>) -> Self {
        match based_on {
            None => Self::Any,
            Some(0) => Self::Absent,
            Some(rev) => Self::Rev(rev),
        }
    }

    fn check(self, key: &str, current: Option<u64>) -> Result<(), SetError> {
        let expected = match self {
            Self::Any => return Ok(()),
            Self::Absent => None,
            Self::Rev(0) => {
                return Err(SetError::Other(
                    "expected_rev must be positive or null for absence.".into(),
                ))
            }
            Self::Rev(rev) => Some(rev),
        };
        if expected == current {
            return Ok(());
        }
        let describe = |rev: Option<u64>| rev.map_or_else(|| "absent".into(), |r| format!("r{r}"));
        Err(SetError::Conflict(format!(
            "Conflict writing '{key}': expected {}, current is {}. Re-read before overwriting.",
            describe(expected),
            describe(current)
        )))
    }
}

#[derive(Debug, Clone)]
pub struct RoomSetOpts {
    pub name: String,
    pub kind: RoomBindingKind,
    pub doc: Option<String>,
    pub shared: bool,
    pub expectation: CasExpectation,
}

/// Revisioned shared room environment owned by a single `ChannelRecord`.
#[derive(Debug, Default, Clone)]
pub struct RoomEnv {
    rev: u64,
    // Computations can retain an immutable input across writes without copying it under lock.
    bindings: BTreeMap<String, Arc<RoomBinding>>,
    changelog: VecDeque<RoomEnvChange>,
    seen_rev: HashMap<String, u64>,
    read_sets: HashMap<String, HashMap<String, ReadCursor>>,
    watches: Vec<RoomWatch>,
    next_watch_seq: u64,
}

fn check_function_language(language: &str, active: &str) -> Result<(), String> {
    if language != active {
        return Err(format!(
            "This room function requires {language}; the active REPL is {active}. Switch guests or publish a new {active} function."
        ));
    }
    Ok(())
}

fn computation_key(key: &str) -> bool {
    key.strip_prefix("room/").is_some_and(|name| {
        (1..=MAX_KEY_SEGMENT_LEN).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    })
}

impl super::CommsHub {
    pub(crate) fn room_revision(&self, room: &str) -> Option<u64> {
        Some(self.inner.lock().unwrap().channels.get(room)?.env.rev())
    }

    #[cfg(test)]
    pub(crate) fn room_digest_rev(&self, room: &str) -> Option<u64> {
        self.room_digest_info(room).0
    }

    /// Snapshot both the room's digest revision and an optional compact, redacted,
    /// <= 600-byte summary of the `room/digest` binding (if present) under one lock.
    pub(crate) fn room_digest_info(&self, room: &str) -> (Option<u64>, Option<String>) {
        let inner = self.inner.lock().unwrap();
        let Some(ch) = inner.channels.get(room) else {
            return (None, None);
        };
        if let Some(binding) = ch.env.bindings.get("room/digest") {
            let snapshot = match &binding.kind {
                RoomBindingKind::Value { value } => {
                    format_room_digest_snapshot(value, MAX_ROOM_DIGEST_SNAPSHOT_BYTES)
                }
                RoomBindingKind::Fn { .. } => None,
            };
            (Some(binding.rev), snapshot)
        } else {
            let rev = ch.env.rev();
            ((rev > 0).then_some(rev), None)
        }
    }

    /// One snapshot under the room access lock. No aliases, namespace fallback,
    /// read cursors, or copies of unrelated room state.
    pub(crate) fn room_computation(
        &self,
        viewer: &str,
        channel_id: &str,
        pin: &RoomBindingRevision,
        data: Option<&str>,
        active: &str,
    ) -> Result<(String, Option<Arc<RoomBinding>>), String> {
        const REVISIONS: std::ops::RangeInclusive<u64> = 1..=9_007_199_254_740_991;
        if !computation_key(&pin.key) || !REVISIONS.contains(&pin.revision) {
            return Err("Invalid shared function reference.".into());
        }
        if data.is_some_and(|key| !computation_key(key) || key == pin.key) {
            return Err("Invalid shared data reference.".into());
        }
        let inner = self.inner.lock().unwrap();
        let room = inner
            .channels
            .get(channel_id)
            .filter(|ch| {
                ch.kind == super::ChannelKind::Room
                    && !ch.closed
                    && ch.archived_at.is_none()
                    && ch.can_access(Some(viewer))
            })
            .ok_or("Unknown or inaccessible room.")?;
        let bindings = &room.env.bindings;
        let source = match bindings.get(&pin.key).map(Arc::as_ref) {
            Some(RoomBinding {
                rev,
                kind:
                    RoomBindingKind::Fn {
                        language, source, ..
                    },
                ..
            }) if *rev == pin.revision
                && source.len() <= cant_protocol::runner::MAX_SOURCE_BYTES =>
            {
                check_function_language(language, active)?;
                source
            }
            _ => return Err("Shared function unavailable or revision changed.".into()),
        };
        let input = data
            .map(|key| {
                bindings
                    .get(key)
                    .filter(|b| {
                        matches!(b.kind, RoomBindingKind::Value { .. })
                            && REVISIONS.contains(&b.rev)
                    })
                    .cloned()
                    .ok_or("Shared data unavailable.")
            })
            .transpose()?;
        Ok((source.clone(), input))
    }
}

impl RoomEnv {
    pub(super) fn child_status(&self, child: &str, handle: &str) -> Option<&RoomBinding> {
        let key = RoomBindingKey::for_write("status", handle, false).ok()?;
        let binding = self.bindings.get(key.as_str())?;
        (binding.owner_session_id == child).then_some(binding)
    }

    pub fn from_persisted(
        rev: u64,
        next_watch_seq: u64,
        bindings: Vec<RoomBinding>,
        changelog: Vec<RoomEnvChange>,
        watches: Vec<RoomWatch>,
    ) -> Self {
        let mut bmap = BTreeMap::new();
        for b in bindings {
            bmap.insert(b.key.clone(), Arc::new(b));
        }
        let mut log: VecDeque<RoomEnvChange> = changelog.into();
        while log.len() > MAX_CHANGELOG_LEN {
            log.pop_front();
        }
        Self {
            rev,
            bindings: bmap,
            changelog: log,
            seen_rev: HashMap::new(),
            read_sets: HashMap::new(),
            watches,
            next_watch_seq,
        }
    }

    pub fn rev(&self) -> u64 {
        self.rev
    }

    pub(crate) fn read_rev(&self, sid: &str, key: &str) -> Option<u64> {
        self.read_sets.get(sid)?.get(key).map(|c| c.read_rev)
    }

    pub(crate) fn has_binding(&self, key: &str) -> bool {
        self.bindings.contains_key(key)
    }

    pub fn next_watch_seq(&self) -> u64 {
        self.next_watch_seq
    }

    /// Stage a fresh environment and pin the retained row for the reset transaction.
    /// Retention is not a write: no changelog entry, watch evaluation or replay.
    pub(super) fn after_reset(
        &self,
        keep_key: Option<&str>,
    ) -> Result<(Self, Option<RoomBindingRevision>), String> {
        let mut next = Self {
            rev: self.rev.checked_add(1).ok_or("Room revision exhausted.")?,
            next_watch_seq: self.next_watch_seq,
            ..Self::default()
        };
        let Some(raw) = keep_key else {
            return Ok((next, None));
        };
        let key = RoomBindingKey::parse_qualified(raw)?;
        if key.namespace != "room" || key.as_str() != raw || key.name.contains('*') {
            return Err("Expected an exact shared room/<name> key to retain.".into());
        }
        let Some(binding) = self.bindings.get(raw) else {
            return Ok((next, None));
        };
        if !matches!(binding.kind, RoomBindingKind::Value { .. }) {
            return Err("Only shared data values can be retained on reset.".into());
        }
        let pin = RoomBindingRevision {
            key: binding.key.clone(),
            revision: binding.rev,
        };
        let mut kept = binding.as_ref().clone();
        kept.rev = next.rev;
        next.bindings.insert(kept.key.clone(), Arc::new(kept));
        Ok((next, Some(pin)))
    }

    pub fn set(
        &mut self,
        writer_sid: &str,
        writer_handle: &str,
        opts: RoomSetOpts,
        now_ms: u64,
    ) -> Result<(RoomBinding, RoomEnvChange), String> {
        self.try_set(writer_sid, writer_handle, opts, now_ms)
            .map_err(Into::into)
    }

    pub(super) fn try_set(
        &mut self,
        writer_sid: &str,
        writer_handle: &str,
        opts: RoomSetOpts,
        now_ms: u64,
    ) -> Result<(RoomBinding, RoomEnvChange), SetError> {
        let RoomSetOpts {
            name: raw_name,
            kind,
            doc,
            shared,
            expectation,
        } = opts;
        let key = RoomBindingKey::for_write(&raw_name, writer_handle, shared)?;
        let existing = self.bindings.get(key.as_str());
        expectation.check(key.as_str(), existing.map(|b| b.rev))?;

        let shape = describe_shape(&kind);
        let (op, diff) = match existing {
            None => (RoomChangeOp::Added, None),
            Some(prev) => (RoomChangeOp::Updated, Some(compute_diff(&prev.kind, &kind))),
        };

        self.rev += 1;
        let rev = self.rev;
        let clean_doc = doc.map(|d| d.trim().to_string()).filter(|d| !d.is_empty());

        let binding = RoomBinding {
            key: key.as_str().to_string(),
            kind,
            owner_handle: writer_handle.to_string(),
            owner_session_id: writer_sid.to_string(),
            doc: clean_doc.clone(),
            shape: shape.clone(),
            rev,
            updated_ms: now_ms,
        };
        let change = RoomEnvChange {
            rev,
            key: key.as_str().to_string(),
            op,
            by_handle: writer_handle.to_string(),
            by_session_id: writer_sid.to_string(),
            shape,
            diff,
            doc: clean_doc,
            timestamp_ms: now_ms,
        };

        self.bindings
            .insert(key.as_str().to_string(), Arc::new(binding.clone()));
        self.push_change(change.clone());

        // Writer knows its own latest write; refresh its read cursor if it had read this key.
        if let Some(reads) = self.read_sets.get_mut(writer_sid) {
            if let Some(cursor) = reads.get_mut(key.as_str()) {
                cursor.read_rev = rev;
                cursor.warned_rev = rev;
            }
        }

        Ok((binding, change))
    }

    pub fn evaluate_watches(
        &mut self,
        change: &RoomEnvChange,
        new_binding: Option<&RoomBinding>,
        eligible: impl Fn(&str) -> bool,
    ) -> Vec<RoomWatchHit> {
        let mut hits = Vec::new();
        let mut remove_ids = Vec::new();
        for w in &self.watches {
            if w.watcher_session_id == change.by_session_id || !eligible(&w.watcher_session_id) {
                continue;
            }
            if !w.pattern.matches(&change.key) {
                continue;
            }
            if !w.filter.matches(new_binding) {
                continue;
            }
            hits.push(RoomWatchHit {
                once: w.once,
                watch_id: w.id.clone(),
                watcher_session_id: w.watcher_session_id.clone(),
                note: w.note.clone(),
            });
            if w.once {
                remove_ids.push(w.id.clone());
            }
        }
        if !remove_ids.is_empty() {
            self.watches.retain(|w| !remove_ids.contains(&w.id));
        }
        hits
    }

    pub fn add_watch(
        &mut self,
        watcher_sid: &str,
        watcher_handle: &str,
        raw_pattern: &str,
        filter: RoomWatchFilter,
        once: bool,
        note: Option<String>,
    ) -> Result<RoomWatch, String> {
        let pattern = WatchPattern::parse(raw_pattern, watcher_handle)?;
        self.next_watch_seq += 1;
        let watch = RoomWatch {
            id: format!("w-{}", self.next_watch_seq),
            watcher_session_id: watcher_sid.to_string(),
            watcher_handle: watcher_handle.to_string(),
            pattern,
            filter,
            once,
            note: note.map(|n| n.trim().to_string()).filter(|n| !n.is_empty()),
        };
        self.watches.push(watch.clone());
        Ok(watch)
    }

    pub fn remove_watch(&mut self, caller_sid: &str, watch_id: &str) -> Result<usize, String> {
        let trimmed = watch_id.trim();
        let before = self.watches.len();
        if trimmed == "*" {
            self.watches.retain(|w| w.watcher_session_id != caller_sid);
            return Ok(before - self.watches.len());
        }
        let existed = self.watches.iter().any(|w| w.id == trimmed);
        if !existed {
            return Err(format!("Unknown room watch '{trimmed}'."));
        }
        let owned = self
            .watches
            .iter()
            .any(|w| w.id == trimmed && w.watcher_session_id == caller_sid);
        if !owned {
            return Err(format!(
                "Room watch '{trimmed}' belongs to another session."
            ));
        }
        self.watches.retain(|w| w.id != trimmed);
        Ok(before - self.watches.len())
    }

    pub(super) fn retain_member_watches(&mut self, members: &std::collections::BTreeSet<String>) {
        self.watches
            .retain(|w| members.contains(&w.watcher_session_id));
    }

    pub fn list_watches(&self) -> Vec<RoomWatch> {
        self.watches.clone()
    }

    pub fn get(
        &mut self,
        viewer_sid: &str,
        viewer_handle: &str,
        raw_key: &str,
        active: &str,
    ) -> Result<RoomGetOutcome, String> {
        let resolved_key = match self.lookup_key(viewer_handle, raw_key)? {
            KeyLookup::Found(key) => key,
            KeyLookup::NotFound(msg) => return Ok(RoomGetOutcome::Missing(msg)),
        };
        let binding = self
            .bindings
            .get(&resolved_key)
            .ok_or_else(|| format!("Unknown room binding '{resolved_key}'."))?;
        // Metadata is executable input to room/use and room/import. A rejected
        // read must neither create a cursor nor replace an earlier valid one.
        if let RoomBindingKind::Fn { language, .. } = &binding.kind {
            check_function_language(language, active)?;
        }

        self.read_sets
            .entry(viewer_sid.to_string())
            .or_default()
            .insert(
                binding.key.clone(),
                ReadCursor {
                    read_rev: binding.rev,
                    warned_rev: binding.rev,
                },
            );
        Ok(RoomGetOutcome::Found(binding.as_ref().clone()))
    }

    pub(super) fn delete(
        &mut self,
        caller_sid: &str,
        caller_handle: &str,
        raw_key: &str,
        scope: CleanupAuthority,
        owner_active: impl FnOnce(&str) -> bool,
        now_ms: u64,
    ) -> Result<RoomEnvChange, String> {
        let key = self.resolve_existing_key(caller_handle, raw_key)?;
        let owner = &self.bindings[&key].owner_session_id;
        // Handles can be reassigned. Only the writing session owns a personal binding.
        let allowed = key.starts_with("room/")
            || (!owner.is_empty() && owner == caller_sid)
            || match scope {
                CleanupAuthority::Member => false,
                CleanupAuthority::Steward => !owner_active(owner),
                CleanupAuthority::Operator => true,
            };
        if !allowed {
            return Err(format!(
                "Cannot delete '{key}' as '{caller_handle}'; binding belongs to another session."
            ));
        }
        let removed = self.bindings.remove(&key).expect("resolved binding");
        Ok(self.record_removal(&removed, caller_sid, caller_handle, now_ms))
    }

    pub(super) fn retire(&mut self, sid: &str, now_ms: u64) -> Vec<RoomEnvChange> {
        let removed: Vec<_> = self
            .bindings
            .extract_if(.., |key, b| {
                !key.starts_with("room/") && b.owner_session_id == sid
            })
            .collect();
        removed
            .into_iter()
            .map(|(_, b)| self.record_removal(&b, sid, &b.owner_handle, now_ms))
            .collect()
    }

    fn record_removal(
        &mut self,
        removed: &RoomBinding,
        caller_sid: &str,
        caller_handle: &str,
        now_ms: u64,
    ) -> RoomEnvChange {
        self.rev += 1;
        let rev = self.rev;
        let change = RoomEnvChange {
            rev,
            key: removed.key.clone(),
            op: RoomChangeOp::Removed,
            by_handle: caller_handle.to_string(),
            by_session_id: caller_sid.to_string(),
            shape: removed.shape.clone(),
            diff: None,
            doc: None,
            timestamp_ms: now_ms,
        };
        self.push_change(change.clone());

        if let Some(reads) = self.read_sets.get_mut(caller_sid) {
            reads.remove(&removed.key);
        }

        change
    }

    pub fn list(&self, owner_filter: Option<&str>) -> Vec<RoomBindingManifest> {
        let owner_norm = owner_filter
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        self.manifest(|b| {
            owner_norm.as_ref().is_none_or(|f| {
                b.owner_handle.eq_ignore_ascii_case(f)
                    || b.key
                        .split_once('/')
                        .is_some_and(|(ns, _)| ns.eq_ignore_ascii_case(f))
            })
        })
    }

    pub(super) fn manifest(
        &self,
        mut include: impl FnMut(&RoomBinding) -> bool,
    ) -> Vec<RoomBindingManifest> {
        self.bindings
            .values()
            .filter(|b| include(b))
            .map(|b| RoomBindingManifest {
                key: b.key.clone(),
                kind: match b.kind {
                    RoomBindingKind::Value { .. } => "value",
                    RoomBindingKind::Fn { .. } => "fn",
                },
                owner_handle: b.owner_handle.clone(),
                shape: b.shape.clone(),
                doc: b.doc.clone(),
                rev: b.rev,
                updated_ms: b.updated_ms,
            })
            .collect()
    }

    pub fn history(&self, limit: usize) -> Vec<RoomEnvChange> {
        let cap = limit.clamp(1, MAX_CHANGELOG_LEN);
        let skip = self.changelog.len().saturating_sub(cap);
        self.changelog.iter().skip(skip).cloned().collect()
    }

    pub fn snapshot(&self, channel_id: &str, channel_name: Option<String>) -> RoomEnvSnapshot {
        RoomEnvSnapshot {
            channel_id: channel_id.to_string(),
            channel_name,
            rev: self.rev,
            bindings: self.bindings.values().map(|b| b.as_ref().clone()).collect(),
            recent_changes: self.history(16),
        }
    }

    /// Consume any unseen room-env changes and stale-read warnings for `viewer_sid`.
    /// Returns `None` when nothing relevant changed since the viewer's last delta.
    pub fn take_delta(&mut self, viewer_sid: &str, channel_label: &str) -> Option<String> {
        if self.rev == 0 {
            return None;
        }
        let prev_seen = self.seen_rev.get(viewer_sid).copied().unwrap_or(0);
        let current_rev = self.rev;

        // 1) Stale-read detection for keys this session previously read.
        let mut stale_lines = Vec::new();
        if let Some(reads) = self.read_sets.get_mut(viewer_sid) {
            let mut removed_keys = Vec::new();
            let mut keys: Vec<String> = reads.keys().cloned().collect();
            keys.sort();
            for key in keys {
                let cursor = reads.get_mut(&key).unwrap();
                match self.bindings.get(&key) {
                    Some(binding) => {
                        if binding.rev > cursor.warned_rev && binding.owner_session_id != viewer_sid
                        {
                            stale_lines.push(format!(
                                "  ! stale-read: {} (r{} → r{} by {})",
                                key, cursor.read_rev, binding.rev, binding.owner_handle
                            ));
                            cursor.warned_rev = binding.rev;
                        }
                    }
                    None => {
                        // Find who removed it if still in changelog.
                        let remover = self
                            .changelog
                            .iter()
                            .rev()
                            .find(|c| c.key == key && c.op == RoomChangeOp::Removed);
                        if remover.is_none_or(|c| c.by_session_id != viewer_sid) {
                            let by = remover
                                .map(|c| format!(" by {}", c.by_handle))
                                .unwrap_or_default();
                            stale_lines.push(format!(
                                "  ! stale-read: {} was removed (was r{}{})",
                                key, cursor.read_rev, by
                            ));
                        }
                        removed_keys.push(key);
                    }
                }
            }
            for k in removed_keys {
                reads.remove(&k);
            }
        }

        if prev_seen >= current_rev && stale_lines.is_empty() {
            return None;
        }

        // 2) Unseen changes authored by other peers.
        let oldest_logged_rev = self
            .changelog
            .front()
            .map(|c| c.rev)
            .unwrap_or(current_rev + 1);
        let truncated = prev_seen > 0 && prev_seen + 1 < oldest_logged_rev;

        // Deduplicate by key keeping the latest unseen change per key to stay concise.
        let mut latest_by_key: BTreeMap<&str, &RoomEnvChange> = BTreeMap::new();
        for change in &self.changelog {
            if change.rev > prev_seen && change.by_session_id != viewer_sid {
                latest_by_key.insert(change.key.as_str(), change);
            }
        }

        self.seen_rev.insert(viewer_sid.to_string(), current_rev);

        if latest_by_key.is_empty() && stale_lines.is_empty() && !truncated {
            return None;
        }

        let mut lines = Vec::new();
        lines.push(format!(
            "[room-env {channel_label} r{prev_seen} → r{current_rev}]"
        ));

        if truncated {
            lines.push(format!(
                "  (changelog wrapped; {} live bindings — list room bindings for the full manifest)",
                self.bindings.len()
            ));
        }

        let mut changes: Vec<&RoomEnvChange> = latest_by_key.into_values().collect();
        changes.sort_by_key(|c| c.rev);
        let overflow = changes.len().saturating_sub(MAX_DELTA_LINES);
        for change in changes.into_iter().take(MAX_DELTA_LINES) {
            let sym = match change.op {
                RoomChangeOp::Added => "+",
                RoomChangeOp::Updated => "~",
                RoomChangeOp::Removed => "-",
            };
            let detail = match (&change.diff, change.op) {
                (Some(d), RoomChangeOp::Updated) => d.clone(),
                (_, RoomChangeOp::Removed) => format!("removed ({})", change.shape),
                _ => change.shape.clone(),
            };
            let doc_part = change
                .doc
                .as_deref()
                .map(|d| format!(" \"{}\"", truncate_str(d, 48)))
                .unwrap_or_default();
            lines.push(format!(
                "  {sym} {:<24} {}{}  (by {})",
                change.key, detail, doc_part, change.by_handle
            ));
        }
        if overflow > 0 {
            lines.push(format!(
                "  … +{overflow} more changes (list room bindings for the full manifest)"
            ));
        }
        lines.extend(stale_lines);

        Some(lines.join("\n"))
    }

    fn lookup_key(&self, caller_handle: &str, raw_key: &str) -> Result<KeyLookup, String> {
        let trimmed = raw_key.trim();
        if trimmed.is_empty() {
            return Err("Room binding key cannot be empty.".into());
        }
        if trimmed.contains('/') {
            let parsed = RoomBindingKey::parse_qualified(trimmed)?;
            if self.bindings.contains_key(parsed.as_str()) {
                return Ok(KeyLookup::Found(parsed.as_str().to_string()));
            }
            return Ok(KeyLookup::NotFound(format!(
                "Unknown room binding '{}'.",
                parsed.as_str()
            )));
        }
        validate_segment(trimmed, "binding name")?;
        let own = format!("{}/{trimmed}", sanitize_namespace(caller_handle));
        if self.bindings.contains_key(&own) {
            return Ok(KeyLookup::Found(own));
        }
        let shared = format!("room/{trimmed}");
        if self.bindings.contains_key(&shared) {
            return Ok(KeyLookup::Found(shared));
        }
        let suffix = format!("/{trimmed}");
        let matches: Vec<&str> = self
            .bindings
            .keys()
            .filter(|k| k.ends_with(&suffix))
            .map(String::as_str)
            .collect();
        if !matches.is_empty() {
            return Ok(KeyLookup::NotFound(format!(
                "Unknown binding '{trimmed}' in your namespace or 'room/'. Did you mean: {}?",
                matches.join(", ")
            )));
        }
        Ok(KeyLookup::NotFound(format!(
            "Unknown room binding '{trimmed}'."
        )))
    }

    fn resolve_existing_key(&self, caller_handle: &str, raw_key: &str) -> Result<String, String> {
        match self.lookup_key(caller_handle, raw_key)? {
            KeyLookup::Found(key) => Ok(key),
            KeyLookup::NotFound(msg) => Err(msg),
        }
    }

    fn push_change(&mut self, change: RoomEnvChange) {
        self.changelog.push_back(change);
        while self.changelog.len() > MAX_CHANGELOG_LEN {
            self.changelog.pop_front();
        }
    }
}

pub fn describe_shape(kind: &RoomBindingKind) -> String {
    match kind {
        RoomBindingKind::Value { value } => describe_json_shape(value),
        RoomBindingKind::Fn {
            language, params, ..
        } => {
            if params.is_empty() {
                format!("{language} fn/0")
            } else {
                format!("{language} fn({})", truncate_str(&params.join(" "), 32))
            }
        }
    }
}

fn describe_json_shape(val: &Value) -> String {
    match val {
        Value::Null => "null".into(),
        Value::Bool(true) => "bool(#t)".into(),
        Value::Bool(false) => "bool(#f)".into(),
        Value::Number(n) => format!("num({n})"),
        Value::String(s) => {
            if s.len() <= 24 && !s.contains('\n') {
                format!("\"{s}\"")
            } else {
                format!("str({})", s.len())
            }
        }
        Value::Array(items) => format!("list[{}]", items.len()),
        Value::Object(map) => {
            if map.is_empty() {
                "hash{}".into()
            } else {
                let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
                keys.sort_unstable();
                let preview = if keys.len() <= 4 {
                    keys.join(", ")
                } else {
                    format!("{}, +{}", keys[..4].join(", "), keys.len() - 4)
                };
                format!("hash{{{preview}}}")
            }
        }
    }
}

pub fn compute_diff(old: &RoomBindingKind, new: &RoomBindingKind) -> String {
    match (old, new) {
        (RoomBindingKind::Value { value: a }, RoomBindingKind::Value { value: b }) => {
            diff_json(a, b)
        }
        (
            RoomBindingKind::Fn {
                language: l1,
                source: s1,
                params: p1,
            },
            RoomBindingKind::Fn {
                language: l2,
                source: s2,
                params: p2,
            },
        ) => {
            if l1 != l2 {
                format!("fn {l1} → {l2}")
            } else if s1 == s2 && p1 == p2 {
                "fn [unchanged]".into()
            } else if p1 != p2 {
                format!("fn({}) → fn({})", p1.join(" "), p2.join(" "))
            } else {
                "fn [updated]".into()
            }
        }
        _ => format!("{} → {}", describe_shape(old), describe_shape(new)),
    }
}

fn diff_json(old: &Value, new: &Value) -> String {
    if old == new {
        return format!("{} [unchanged]", describe_json_shape(new));
    }
    match (old, new) {
        (Value::Array(a), Value::Array(b)) => diff_array(a, b),
        (Value::Object(a), Value::Object(b)) => diff_object(a, b),
        _ => format!("{} → {}", preview_scalar(old), preview_scalar(new)),
    }
}

fn diff_array(old: &[Value], new: &[Value]) -> String {
    let base = format!("list[{}→{}]", old.len(), new.len());
    let added: Vec<String> = new
        .iter()
        .filter(|item| !old.contains(item))
        .take(2)
        .map(preview_item)
        .collect();
    let removed: Vec<String> = old
        .iter()
        .filter(|item| !new.contains(item))
        .take(2)
        .map(preview_item)
        .collect();
    let added_count = new.iter().filter(|item| !old.contains(item)).count();
    let removed_count = old.iter().filter(|item| !new.contains(item)).count();

    let mut parts = Vec::new();
    if added_count > 0 {
        if added_count <= 2 {
            parts.push(format!("+{}", added.join(", +")));
        } else {
            parts.push(format!("+{added_count}: {}, …", added.join(", ")));
        }
    }
    if removed_count > 0 {
        if removed_count <= 2 {
            parts.push(format!("-{}", removed.join(", -")));
        } else {
            parts.push(format!("-{removed_count}: {}, …", removed.join(", ")));
        }
    }
    if parts.is_empty() {
        format!("{base} (reordered)")
    } else {
        format!("{base} ({})", parts.join("; "))
    }
}

const DIFF_PRIORITY_KEYS: &[&str] = &[
    "status",
    "choice",
    "decision",
    "decisions",
    "goal",
    "summary",
    "commit",
    "lanes",
    "shipped",
    "files",
];

const MAX_DIFF_OBJECT_FIELDS: usize = 6;

fn diff_object_key_rank(key: &str) -> (usize, &str) {
    let rank = DIFF_PRIORITY_KEYS
        .iter()
        .position(|&candidate| candidate == key)
        .unwrap_or(DIFF_PRIORITY_KEYS.len());
    (rank, key)
}

fn diff_object(old: &Map<String, Value>, new: &Map<String, Value>) -> String {
    let mut keys: Vec<&str> = old.keys().chain(new.keys()).map(String::as_str).collect();
    keys.sort_unstable_by_key(|k| diff_object_key_rank(k));
    keys.dedup();

    let mut changes = Vec::new();
    for k in keys {
        match (old.get(k), new.get(k)) {
            (Some(Value::Array(a)), Some(Value::Array(b))) if a != b => {
                changes.push(format!("{k}: {}", diff_array(a, b)));
            }
            (Some(a), Some(b)) if a != b => {
                changes.push(format!("{k}: {}→{}", preview_scalar(a), preview_scalar(b)));
            }
            (None, Some(b)) => {
                changes.push(format!("+{k}: {}", preview_scalar(b)));
            }
            (Some(_), None) => {
                changes.push(format!("-{k}"));
            }
            _ => {}
        }
    }
    if changes.is_empty() {
        return "hash [unchanged]".into();
    }
    let shown = if changes.len() <= MAX_DIFF_OBJECT_FIELDS {
        changes.join(", ")
    } else {
        format!(
            "{}, +{} more",
            changes[..MAX_DIFF_OBJECT_FIELDS].join(", "),
            changes.len() - MAX_DIFF_OBJECT_FIELDS
        )
    };
    format!("{{ {shown} }}")
}

fn preview_item(v: &Value) -> String {
    if let Value::Object(map) = v {
        for field in ["name", "id", "key", "path", "title", "peer"] {
            if let Some(Value::String(s)) = map.get(field) {
                return format!("\"{}\"", truncate_str(s, 20));
            }
        }
    }
    preview_scalar(v)
}

fn preview_scalar(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(true) => "#t".into(),
        Value::Bool(false) => "#f".into(),
        Value::Number(n) => n.to_string(),
        Value::String(s) => format!("\"{}\"", truncate_str(s, 20)),
        Value::Array(a) => format!("list[{}]", a.len()),
        Value::Object(m) => format!("hash[{}]", m.len()),
    }
}

fn truncate_str(s: &str, max: usize) -> String {
    let single_line = s.replace('\n', " ");
    let mut chars = single_line.chars();
    let prefix: String = chars.by_ref().take(max).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn room_computation_is_an_exact_read_only_snapshot_of_one_accessible_room() {
        let dir = tempfile::tempdir().unwrap();
        let hub = crate::comms::CommsHub::new();
        let room = hub
            .open_private_room("owner", "editor", dir.path(), None, Default::default())
            .unwrap();
        let id = &room.id;
        let source = "(lambda (state) state)";
        let publish = |room: &str, name: &str, kind, shared| {
            let binding = hub
                .room_env_set(
                    "owner",
                    Some(room),
                    RoomSetOpts {
                        name: name.into(),
                        kind,
                        doc: None,
                        shared,
                        expectation: CasExpectation::Any,
                    },
                )
                .unwrap()
                .1;
            RoomBindingRevision {
                key: binding.key,
                revision: binding.rev,
            }
        };
        let function = RoomBindingKind::Fn {
            language: "janet".into(),
            source: source.into(),
            params: vec![],
        };
        let pin = publish(id, "run_1", function.clone(), true);
        let invalid = publish(id, "run!", function.clone(), true);
        let other_fn = publish(id, "other", function, true);
        let value = RoomBindingKind::Value {
            value: json!([null, 7]),
        };
        let private = publish(id, "private", value.clone(), false);
        let other = hub
            .open_private_room(
                "owner",
                "editor",
                dir.path(),
                Some("#other"),
                Default::default(),
            )
            .unwrap();
        publish(&other.id, "elsewhere", value.clone(), true);
        publish(id, "bad!", value.clone(), true);
        let first = publish(id, "rows", value.clone(), true);
        let lookup = |who| hub.room_computation(who, id, &pin, Some("room/rows"), "janet");
        for data in [None, Some("room/rows")] {
            let denied = hub
                .room_computation("owner", id, &pin, data, "monty")
                .unwrap_err();
            assert!(denied.contains("requires janet"));
            assert!(!denied.contains(source));
        }
        let (code, snapshot) = lookup("owner").unwrap();
        let snapshot = snapshot.unwrap();
        // Only the selected binding revision must be representable in Janet.
        hub.inner
            .lock()
            .unwrap()
            .channels
            .get_mut(id)
            .unwrap()
            .env
            .rev = 9_007_199_254_740_990;
        let next = publish(
            id,
            "rows",
            RoomBindingKind::Value { value: Value::Null },
            true,
        );
        publish(id, "overflow", value.clone(), true);
        assert_eq!(code, source);
        assert_eq!(snapshot.rev, first.revision);
        assert_eq!(snapshot.kind, value);
        assert_eq!(lookup("owner").unwrap().1.unwrap().rev, next.revision);
        assert!(hub
            .room_computation("owner", id, &pin, None, "janet")
            .unwrap()
            .1
            .is_none());
        for key in [
            "rows",
            " room/rows",
            "room/rows ",
            "room/bad!",
            "room/elsewhere",
            "room/overflow",
            &pin.key,
            &other_fn.key,
            &private.key,
        ] {
            assert!(
                hub.room_computation("owner", id, &pin, Some(key), "janet")
                    .is_err(),
                "{key}"
            );
        }
        assert!(hub
            .room_computation("owner", id, &invalid, None, "janet")
            .is_err());
        assert!(hub.inner.lock().unwrap().channels[id]
            .env
            .read_sets
            .is_empty());
        assert!(lookup("outsider").is_err());
        hub.archive_channel(Some("owner"), id, true).unwrap();
        assert!(lookup("owner").is_err());
        hub.archive_channel(Some("owner"), id, false).unwrap();
        hub.close_channel("owner", id, None).unwrap();
        assert!(lookup("owner").is_err());
    }

    #[test]
    fn namespace_ownership_and_read_fallback() {
        let mut env = RoomEnv::default();
        let (b1, _) = env
            .set(
                "s-dev",
                "dev",
                RoomSetOpts {
                    name: "sites".into(),
                    kind: RoomBindingKind::Value {
                        value: json!(["a.rs", "b.rs"]),
                    },
                    doc: Some("candidate files".into()),
                    shared: false,
                    expectation: CasExpectation::Any,
                },
                100,
            )
            .unwrap();
        assert_eq!(b1.key, "dev/sites");

        // Shared write via #:shared #t
        let (b2, _) = env
            .set(
                "s-human",
                "alice",
                RoomSetOpts {
                    name: "scope".into(),
                    kind: RoomBindingKind::Value {
                        value: json!(["a.rs"]),
                    },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
                200,
            )
            .unwrap();
        assert_eq!(b2.key, "room/scope");

        // Another peer cannot write into dev's personal namespace
        let err = env
            .set(
                "s-cli",
                "cli",
                RoomSetOpts {
                    name: "dev/sites".into(),
                    kind: RoomBindingKind::Value { value: json!([]) },
                    doc: None,
                    shared: false,
                    expectation: CasExpectation::Any,
                },
                300,
            )
            .unwrap_err();
        assert!(err.contains("Cannot write to 'dev/sites'"));

        // Bare read falls back to room/scope
        let RoomGetOutcome::Found(got) = env.get("s-cli", "cli", "scope", "janet").unwrap() else {
            panic!("expected room/scope to be found");
        };
        assert_eq!(got.key, "room/scope");

        // Bare read for someone else's personal binding gives helpful hint
        let RoomGetOutcome::Missing(hint) = env.get("s-cli", "cli", "sites", "janet").unwrap()
        else {
            panic!("expected missing outcome with hint");
        };
        assert!(hint.contains("dev/sites"));
    }

    #[test]
    fn based_on_compares_the_binding_revision_not_the_room_revision() {
        let mut env = RoomEnv::default();
        let write = |name: &str, remaining: u32, based_on| RoomSetOpts {
            name: name.into(),
            kind: RoomBindingKind::Value {
                value: json!(remaining),
            },
            doc: None,
            shared: true,
            expectation: CasExpectation::from_based_on(based_on),
        };
        let (first, _) = env
            .set("s-1", "dev", write("scope", 3, Some(0)), 100)
            .unwrap();
        let (other, _) = env.set("s-2", "cli", write("notes", 1, None), 200).unwrap();

        // An intervening write to another binding does not invalidate the guard.
        let (updated, _) = env
            .set("s-2", "cli", write("scope", 0, Some(first.rev)), 300)
            .unwrap();
        assert_eq!(updated.rev, other.rev + 1);

        let before = env.snapshot("ch-1", None);
        for stale in [0, first.rev] {
            assert!(env
                .set("s-1", "dev", write("scope", 2, Some(stale)), 400)
                .is_err());
            assert_eq!(
                env.snapshot("ch-1", None),
                before,
                "a conflict must not publish a change"
            );
        }
    }

    #[test]
    fn object_diff_reports_each_changed_field() {
        let value = |remaining, ready| RoomBindingKind::Value {
            value: json!({"remaining": remaining, "ready": ready}),
        };
        let diff = compute_diff(&value(3, false), &value(0, true));
        assert!(diff.contains("remaining: 3→0"), "diff was: {diff}");
        assert!(diff.contains("ready: #f→#t"), "diff was: {diff}");
    }

    #[test]
    fn object_diff_prioritizes_semantic_keys_and_caps_at_six() {
        let before = RoomBindingKind::Value {
            value: json!({
                "alpha": 1,
                "auditFindings": "none",
                "beta": 1,
                "choice": "draft",
                "decisions": ["keep cache"],
                "delta": 1,
                "epsilon": 1,
                "status": "proposal"
            }),
        };
        let after = RoomBindingKind::Value {
            value: json!({
                "alpha": 2,
                "auditFindings": "two items",
                "beta": 2,
                "choice": "option-a",
                "decisions": ["keep cache", "ship option-a"],
                "delta": 2,
                "epsilon": 2,
                "status": "done"
            }),
        };
        let diff = compute_diff(&before, &after);
        let status_pos = diff
            .find("status: \"proposal\"→\"done\"")
            .unwrap_or_else(|| panic!("expected status transition in diff: {diff}"));
        let choice_pos = diff
            .find("choice: \"draft\"→\"option-a\"")
            .unwrap_or_else(|| panic!("expected choice transition in diff: {diff}"));
        let decisions_pos = diff
            .find("decisions: list[1→2]")
            .unwrap_or_else(|| panic!("expected decisions delta in diff: {diff}"));
        let audit_pos = diff
            .find("auditFindings:")
            .unwrap_or_else(|| panic!("expected auditFindings in top 6 fields: {diff}"));
        assert!(status_pos < choice_pos, "diff was: {diff}");
        assert!(choice_pos < decisions_pos, "diff was: {diff}");
        assert!(decisions_pos < audit_pos, "diff was: {diff}");
        assert!(
            diff.ends_with(", +2 more }"),
            "expected 6 shown fields + 2 overflow, diff was: {diff}"
        );
    }

    #[test]
    fn object_diff_emits_item_deltas_for_array_field_transitions() {
        let before = RoomBindingKind::Value {
            value: json!({
                "decisions": ["Use temp dirs", "Keep flat RPC"],
                "lanes": [{"peer": "worker-a", "status": "starting"}]
            }),
        };
        let after = RoomBindingKind::Value {
            value: json!({
                "decisions": ["Use temp dirs", "Ship typed parser"],
                "lanes": [
                    {"peer": "worker-a", "status": "done"},
                    {"peer": "worker-b", "status": "starting"}
                ]
            }),
        };
        let diff = compute_diff(&before, &after);
        assert!(
            diff.contains("decisions: list[2→2] (+\"Ship typed parser\"; -\"Keep flat RPC\")"),
            "diff was: {diff}"
        );
        assert!(
            diff.contains("lanes: list[1→2] (+\"worker-a\", +\"worker-b\"; -\"worker-a\")"),
            "diff was: {diff}"
        );
    }

    #[test]
    fn guest_boundary_wrapped_and_overflow_deltas_are_language_neutral() {
        let mut env = RoomEnv::default();
        for n in 0..=MAX_CHANGELOG_LEN + 1 {
            env.set(
                "writer",
                "writer",
                RoomSetOpts {
                    name: format!("item{n}"),
                    kind: RoomBindingKind::Value { value: json!(n) },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
                100,
            )
            .unwrap();
            if n == 0 {
                env.take_delta("reader", "#demo").unwrap();
            }
        }
        let delta = env.take_delta("reader", "#demo").unwrap();
        assert!(delta.contains("changelog wrapped") && delta.contains("more changes"));
        assert!(!delta.contains("(room/list)") && !delta.contains("room.list()"));
    }

    #[test]
    fn delta_envelopes_and_stale_read_warnings() {
        let mut env = RoomEnv::default();
        env.set(
            "s-alice",
            "alice",
            RoomSetOpts {
                name: "room/scope".into(),
                kind: RoomBindingKind::Value {
                    value: json!(["a.rs", "b.rs"]),
                },
                doc: Some("initial scope".into()),
                shared: true,
                expectation: CasExpectation::Any,
            },
            100,
        )
        .unwrap();

        // Writer doesn't see its own write as a surprise delta
        assert!(env.take_delta("s-alice", "#workbench").is_none());

        // Peer sees the initial addition
        let d1 = env.take_delta("s-cli", "#workbench").unwrap();
        assert!(d1.contains("[room-env #workbench r0 → r1]"));
        assert!(d1.contains("+ room/scope"));
        assert!(d1.contains("list[2]"));

        // Second call with no changes is silent
        assert!(env.take_delta("s-cli", "#workbench").is_none());

        // Peer reads room/scope@r1
        env.get("s-cli", "cli", "room/scope", "janet").unwrap();

        // Human updates room/scope to r2
        env.set(
            "s-alice",
            "alice",
            RoomSetOpts {
                name: "room/scope".into(),
                kind: RoomBindingKind::Value {
                    value: json!(["a.rs", "b.rs", "c.rs"]),
                },
                doc: None,
                shared: true,
                expectation: CasExpectation::Any,
            },
            200,
        )
        .unwrap();

        // Peer receives both the structural diff and a targeted stale-read notice
        let d2 = env.take_delta("s-cli", "#workbench").unwrap();
        assert!(d2.contains("[room-env #workbench r1 → r2]"));
        assert!(d2.contains("list[2→3]"));
        assert!(d2.contains("+\"c.rs\""));
        assert!(d2.contains("! stale-read: room/scope (r1 → r2 by alice)"));

        // Does not repeat the same stale warning if nothing changed again
        assert!(env.take_delta("s-cli", "#workbench").is_none());

        // Re-reading clears staleness; subsequent update warns with new base rev
        env.get("s-cli", "cli", "room/scope", "janet").unwrap();
        env.delete(
            "s-alice",
            "alice",
            "room/scope",
            CleanupAuthority::Member,
            |_| unreachable!(),
            300,
        )
        .unwrap();
        let d3 = env.take_delta("s-cli", "#workbench").unwrap();
        assert!(d3.contains("! stale-read: room/scope was removed (was r2 by alice)"));
    }

    #[test]
    fn reactive_watches_filter_by_field_and_respect_once() {
        let mut env = RoomEnv::default();
        let w = env
            .add_watch(
                "s-reviewer",
                "reviewer",
                "room/verify",
                RoomWatchFilter::FieldEquals {
                    field: "remaining".into(),
                    value: json!(0),
                },
                true,
                Some("wake reviewer when zero errors remain".into()),
            )
            .unwrap();
        assert_eq!(w.id, "w-1");

        // Remaining = 2 -> should NOT fire
        let (b1, c1) = env
            .set(
                "s-daemon",
                "daemon",
                RoomSetOpts {
                    name: "room/verify".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"remaining": 2}),
                    },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
                100,
            )
            .unwrap();
        assert!(env.evaluate_watches(&c1, Some(&b1), |_| true).is_empty());

        // Remaining = 0 -> fires and auto-removes because once = true
        let (b2, c2) = env
            .set(
                "s-daemon",
                "daemon",
                RoomSetOpts {
                    name: "room/verify".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"remaining": 0}),
                    },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
                200,
            )
            .unwrap();
        let hits = env.evaluate_watches(&c2, Some(&b2), |_| true);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].watcher_session_id, "s-reviewer");
        assert!(env.list_watches().is_empty());
    }

    #[test]
    fn reactive_watches_filter_one_of_and_field_one_of() {
        let mut env = RoomEnv::default();
        let w = env
            .add_watch(
                "s-steward",
                "steward",
                "cant/status",
                RoomWatchFilter::FieldOneOf {
                    field: "status".into(),
                    values: vec![
                        json!("done"),
                        json!("blocked"),
                        json!("proposal"),
                        json!("question"),
                    ],
                },
                true,
                Some("review handoff".into()),
            )
            .unwrap();
        assert_eq!(
            w.filter.describe(),
            ".status in [\"done\", \"blocked\", \"proposal\", \"question\"]"
        );

        let (b1, c1) = env
            .set(
                "s-cant",
                "cant",
                RoomSetOpts {
                    name: "status".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"status": "active", "summary": "working"}),
                    },
                    doc: None,
                    shared: false,
                    expectation: CasExpectation::Any,
                },
                100,
            )
            .unwrap();
        assert!(env.evaluate_watches(&c1, Some(&b1), |_| true).is_empty());

        let (b2, c2) = env
            .set(
                "s-cant",
                "cant",
                RoomSetOpts {
                    name: "status".into(),
                    kind: RoomBindingKind::Value {
                        value: json!({"status": "proposal", "summary": "cleaner API"}),
                    },
                    doc: None,
                    shared: false,
                    expectation: CasExpectation::Any,
                },
                200,
            )
            .unwrap();
        let hits = env.evaluate_watches(&c2, Some(&b2), |_| true);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].watcher_session_id, "s-steward");
        assert!(env.list_watches().is_empty());

        let scalar_watch = env
            .add_watch(
                "s-steward",
                "steward",
                "room/phase",
                RoomWatchFilter::OneOf {
                    values: vec![json!("M4"), json!("M5")],
                },
                false,
                None,
            )
            .unwrap();
        assert_eq!(scalar_watch.filter.describe(), "in [\"M4\", \"M5\"]");

        let (b3, c3) = env
            .set(
                "s-cant",
                "cant",
                RoomSetOpts {
                    name: "phase".into(),
                    kind: RoomBindingKind::Value { value: json!("M3") },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
                300,
            )
            .unwrap();
        assert!(env.evaluate_watches(&c3, Some(&b3), |_| true).is_empty());

        let (b4, c4) = env
            .set(
                "s-cant",
                "cant",
                RoomSetOpts {
                    name: "phase".into(),
                    kind: RoomBindingKind::Value { value: json!("M4") },
                    doc: None,
                    shared: true,
                    expectation: CasExpectation::Any,
                },
                400,
            )
            .unwrap();
        assert_eq!(env.evaluate_watches(&c4, Some(&b4), |_| true).len(), 1);
    }

    #[test]
    fn format_room_digest_snapshot_caps_redacts_and_handles_generic_objects() {
        let structured = json!({
            "direction": "Track 1 checkpoints\nwith newline",
            "decisions": ["Keep client-agnostic", "Fold bursts >= 3", "Never fold errors", "Fourth trimmed"],
            "openQuestions": ["Any edge case?"],
            "verify": "just ci"
        });
        let snap = format_room_digest_snapshot(&structured, MAX_ROOM_DIGEST_SNAPSHOT_BYTES)
            .expect("structured digest");
        assert!(snap.len() <= MAX_ROOM_DIGEST_SNAPSHOT_BYTES);
        assert!(!snap.contains('\n'));
        assert!(snap.contains("direction: Track 1 checkpoints with newline"));
        assert!(
            snap.contains("decisions: Keep client-agnostic; Fold bursts >= 3; Never fold errors")
        );
        assert!(!snap.contains("Fourth trimmed"));
        assert!(snap.contains("openQuestions: Any edge case?"));

        let oversized = json!({
            "direction": "word ".repeat(300)
        });
        let capped = format_room_digest_snapshot(&oversized, MAX_ROOM_DIGEST_SNAPSHOT_BYTES)
            .expect("capped digest");
        assert!(capped.len() <= MAX_ROOM_DIGEST_SNAPSHOT_BYTES);

        let generic = json!({
            "status": "green",
            "owner": "peer-a"
        });
        let generic_snap = format_room_digest_snapshot(&generic, MAX_ROOM_DIGEST_SNAPSHOT_BYTES)
            .expect("generic digest");
        assert!(generic_snap.contains("owner: peer-a"));
        assert!(generic_snap.contains("status: green"));
    }
}
