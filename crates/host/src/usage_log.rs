//! Best-effort monthly JSONL token/cost and REPL efficacy logging for managed sessions
//! (`<data_dir>/session-usage/YYYY-MM.jsonl`, `<data_dir>/session-eval-summary/YYYY-MM.jsonl`)
//! and sub-LM calls (`<data_dir>/llm-usage/YYYY-MM.jsonl`), using `0700` dirs, `0600` files,
//! and `O_NOFOLLOW` symlink protection.

use cant_protocol::daemon::AgentRole;
use serde_json::{json, Value};
use std::path::Path;

/// Per-turn billed token and cost counters (never cumulative context window).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct TurnTokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub thinking_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub total_tokens: u64,
    pub cost_usd: Option<f64>,
}

impl TurnTokenUsage {
    pub fn has_activity(&self) -> bool {
        let has_tokens = self.input_tokens > 0
            || self.output_tokens > 0
            || self.thinking_tokens > 0
            || self.cache_read_tokens > 0
            || self.cache_write_tokens > 0
            || self.total_tokens > 0;
        let has_cost = self.cost_usd.is_some_and(|c| c.is_finite() && c > 0.0);
        has_tokens || has_cost
    }

    pub fn saturating_add_assign(&mut self, other: Self) {
        self.input_tokens = self.input_tokens.saturating_add(other.input_tokens);
        self.output_tokens = self.output_tokens.saturating_add(other.output_tokens);
        self.thinking_tokens = self.thinking_tokens.saturating_add(other.thinking_tokens);
        self.cache_read_tokens = self
            .cache_read_tokens
            .saturating_add(other.cache_read_tokens);
        self.cache_write_tokens = self
            .cache_write_tokens
            .saturating_add(other.cache_write_tokens);
        self.total_tokens = self.total_tokens.saturating_add(other.total_tokens);
        if let Some(c) = other.cost_usd.filter(|c| c.is_finite() && *c >= 0.0) {
            self.cost_usd = Some(self.cost_usd.unwrap_or(0.0) + c);
        }
    }

    /// Compute a per-turn delta from monotonic cumulative thread totals (e.g. Codex
    /// `tokenUsage.total`). If the new cumulative total is smaller than `prev` (for
    /// instance after a thread reset/restart), treat `current` as a fresh turn total.
    pub fn delta_from_cumulative(prev: Option<Self>, current: Self) -> Self {
        let Some(p) = prev else {
            return current;
        };
        if current.total_tokens < p.total_tokens
            || current.input_tokens < p.input_tokens
            || current.output_tokens < p.output_tokens
        {
            return current;
        }
        let cost_usd = match (current.cost_usd, p.cost_usd) {
            (Some(c), Some(pc)) if c.is_finite() && pc.is_finite() && c >= pc => Some(c - pc),
            (Some(c), None) if c.is_finite() && c >= 0.0 => Some(c),
            _ => None,
        };
        Self {
            input_tokens: current.input_tokens.saturating_sub(p.input_tokens),
            output_tokens: current.output_tokens.saturating_sub(p.output_tokens),
            thinking_tokens: current.thinking_tokens.saturating_sub(p.thinking_tokens),
            cache_read_tokens: current
                .cache_read_tokens
                .saturating_sub(p.cache_read_tokens),
            cache_write_tokens: current
                .cache_write_tokens
                .saturating_sub(p.cache_write_tokens),
            total_tokens: current.total_tokens.saturating_sub(p.total_tokens),
            cost_usd,
        }
    }
}

/// Optional session/room attribution attached to `llm-usage/` rows when a sub-LM
/// call originates from a managed Cant session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageAttribution {
    pub session_id: Option<String>,
    pub language: Option<String>,
    pub channel_id: Option<String>,
    pub channel_name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RotationReason {
    Usage,
    Compacted,
    Manual,
}

/// One completed managed-session turn record for `<data_dir>/session-usage/YYYY-MM.jsonl`.
#[derive(Debug, Clone)]
pub struct SessionUsageRecord<'a> {
    pub session_id: &'a str,
    pub turn_seq: u64,
    pub role: AgentRole,
    pub driver: &'a str,
    pub model: &'a str,
    pub language: &'a str,
    pub channel_id: Option<&'a str>,
    pub channel_name: Option<&'a str>,
    pub usage: TurnTokenUsage,
    pub handle_turn: Option<u64>,
    pub rotated: Option<RotationReason>,
    pub context_tokens: Option<u64>,
    pub context_percent: Option<f64>,
    pub tool_calls: Option<u32>,
    pub tool_errors: Option<u32>,
    pub turn_ms: Option<u64>,
    pub tool_ms: Option<u64>,
}

/// Privacy-safe per-session REPL evaluation efficacy summary appended to
/// `<data_dir>/session-eval-summary/YYYY-MM.jsonl` before session removal deletes
/// `session_events`.
#[derive(Debug, Clone)]
pub struct SessionEvalSummaryRecord<'a> {
    pub session_id: &'a str,
    pub handle: Option<&'a str>,
    pub channel_id: Option<&'a str>,
    pub driver: &'a str,
    pub model: Option<&'a str>,
    pub role: AgentRole,
    pub language: Option<&'a str>,
    pub evals: u64,
    pub ok: u64,
    pub errors: u64,
    pub retry_evals: u64,
    pub max_error_streak: u64,
}

/// Civil UTC `(year, month)` from Unix epoch seconds (Howard Hinnant's algorithm).
pub fn utc_year_month(unix_secs: u64) -> (i64, u32) {
    let z = (unix_secs / 86_400) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = y + i64::from(m <= 2);
    (year, m)
}

/// Best-effort append of one JSON object line to `<dir>/YYYY-MM.jsonl` (`0700` dir,
/// `0600` file, `O_NOFOLLOW` to refuse symlinks).
pub fn append_monthly_jsonl(dir: &Path, unix_secs: u64, row: &Value) {
    let Ok(mut line) = serde_json::to_string(row) else {
        return;
    };
    line.push('\n');

    if let Ok(meta) = std::fs::symlink_metadata(dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return;
        }
    } else if std::fs::create_dir_all(dir).is_err() {
        return;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    let (year, month) = utc_year_month(unix_secs);
    let path = dir.join(format!("{year:04}-{month:02}.jsonl"));
    let mut opts = std::fs::OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    if let Ok(mut file) = opts.open(&path) {
        use std::io::Write;
        let _ = file.write_all(line.as_bytes());
    }
}

/// Best-effort append of one managed-session turn usage row to
/// `<data_dir>/session-usage/YYYY-MM.jsonl`.
pub fn record_session_usage(data_dir: Option<&Path>, rec: SessionUsageRecord<'_>) {
    drop(pending_session_usage(data_dir, rec));
}

/// Capture attribution before failover or removal. Every exit appends exactly once,
/// even if the finalization future is dropped before the rotation decision.
pub(crate) struct PendingSessionUsage {
    dir: std::path::PathBuf,
    ts: u64,
    row: Value,
}

impl PendingSessionUsage {
    pub(crate) fn rotated(&mut self, reason: RotationReason) {
        self.row["rotated"] = json!(reason);
    }
}

impl Drop for PendingSessionUsage {
    fn drop(&mut self) {
        append_monthly_jsonl(&self.dir, self.ts, &self.row);
    }
}

pub(crate) fn pending_session_usage(
    data_dir: Option<&Path>,
    rec: SessionUsageRecord<'_>,
) -> Option<PendingSessionUsage> {
    let base = data_dir?;
    if !rec.usage.has_activity() {
        return None;
    }
    let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return None;
    };
    let ts = now.as_secs();
    let role_str = match rec.role {
        AgentRole::Steward => "steward",
        AgentRole::Peer => "peer",
    };
    let u = rec.usage;
    let mut row = json!({
        "timestamp": ts,
        "session_id": rec.session_id,
        "turn_seq": rec.turn_seq,
        "handle_turn": rec.handle_turn,
        "rotated": rec.rotated,
        "context_tokens": rec.context_tokens,
        "context_percent": rec.context_percent,
        "tool_calls": rec.tool_calls,
        "tool_errors": rec.tool_errors,
        "turn_ms": rec.turn_ms,
        "tool_ms": rec.tool_ms,

        "role": role_str,
        "driver": rec.driver,
        "model": rec.model,
        "language": rec.language,
        "usage": {
            "input_tokens": u.input_tokens,
            "output_tokens": u.output_tokens,
            "thinking_tokens": u.thinking_tokens,
            "cache_read_tokens": u.cache_read_tokens,
            "cache_write_tokens": u.cache_write_tokens,
            "total_tokens": u.total_tokens,
        }
    });
    if let Some(obj) = row.as_object_mut() {
        if let Some(cid) = rec.channel_id.filter(|s| !s.is_empty()) {
            obj.insert("channel_id".into(), json!(cid));
        }
        if let Some(cname) = rec.channel_name.filter(|s| !s.is_empty()) {
            obj.insert("channel_name".into(), json!(cname));
        }
        if let Some(total) = u.cost_usd.filter(|c| c.is_finite() && *c >= 0.0) {
            obj.insert("cost".into(), json!({ "total": total }));
        }
    }
    row.as_object_mut()
        .unwrap()
        .retain(|_, value| !value.is_null());
    Some(PendingSessionUsage {
        dir: base.join("session-usage"),
        ts,
        row,
    })
}

/// Best-effort append of one privacy-safe REPL evaluation efficacy summary row to
/// `<data_dir>/session-eval-summary/YYYY-MM.jsonl`. Emits nothing when `evals == 0`.
pub fn record_session_eval_summary(data_dir: Option<&Path>, rec: SessionEvalSummaryRecord<'_>) {
    let Some(base) = data_dir else {
        return;
    };
    if rec.evals == 0 {
        return;
    }
    let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
        return;
    };
    let ts_ms = now.as_millis() as u64;
    let ts_secs = now.as_secs();
    let role_str = match rec.role {
        AgentRole::Steward => "steward",
        AgentRole::Peer => "peer",
    };
    let mut row = json!({
        "timestamp": ts_ms,
        "session_id": rec.session_id,
        "driver": rec.driver,
        "role": role_str,
        "evals": rec.evals,
        "ok": rec.ok,
        "errors": rec.errors,
        "retry_evals": rec.retry_evals,
        "max_error_streak": rec.max_error_streak,
    });
    if let Some(obj) = row.as_object_mut() {
        if let Some(handle) = rec.handle.map(str::trim).filter(|s| !s.is_empty()) {
            obj.insert("handle".into(), json!(handle));
        }
        if let Some(cid) = rec.channel_id.map(str::trim).filter(|s| !s.is_empty()) {
            obj.insert("channel_id".into(), json!(cid));
        }
        if let Some(model) = rec.model.map(str::trim).filter(|s| !s.is_empty()) {
            obj.insert("model".into(), json!(model));
        }
        if let Some(lang) = rec.language.map(str::trim).filter(|s| !s.is_empty()) {
            obj.insert("language".into(), json!(lang));
        }
    }
    append_monthly_jsonl(&base.join("session-eval-summary"), ts_secs, &row);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_from_cumulative_handles_monotonic_and_thread_reset() {
        let t1 = TurnTokenUsage {
            input_tokens: 1000,
            output_tokens: 200,
            thinking_tokens: 50,
            cache_read_tokens: 400,
            cache_write_tokens: 0,
            total_tokens: 1200,
            cost_usd: Some(0.01),
        };
        let t2 = TurnTokenUsage {
            input_tokens: 2500,
            output_tokens: 500,
            thinking_tokens: 120,
            cache_read_tokens: 1500,
            cache_write_tokens: 0,
            total_tokens: 3000,
            cost_usd: Some(0.025),
        };
        assert_eq!(TurnTokenUsage::delta_from_cumulative(None, t1), t1);
        let d2 = TurnTokenUsage::delta_from_cumulative(Some(t1), t2);
        assert_eq!(d2.input_tokens, 1500);
        assert_eq!(d2.output_tokens, 300);
        assert_eq!(d2.thinking_tokens, 70);
        assert_eq!(d2.cache_read_tokens, 1100);
        assert_eq!(d2.total_tokens, 1800);
        assert!((d2.cost_usd.unwrap() - 0.015).abs() < 1e-9);

        // Thread reset (smaller cumulative total) yields fresh turn total directly.
        let reset = TurnTokenUsage {
            input_tokens: 300,
            output_tokens: 40,
            thinking_tokens: 0,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            total_tokens: 340,
            cost_usd: None,
        };
        assert_eq!(
            TurnTokenUsage::delta_from_cumulative(Some(t2), reset),
            reset
        );
    }

    #[test]
    fn session_usage_jsonl_writes_schema_omits_unbound_and_refuses_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        record_session_usage(
            Some(dir.path()),
            SessionUsageRecord {
                handle_turn: None,
                rotated: None,
                context_tokens: None,
                context_percent: None,
                tool_calls: None,
                tool_errors: None,
                turn_ms: None,
                tool_ms: None,
                session_id: "sess_demo1",
                turn_seq: 3,
                role: AgentRole::Peer,
                driver: "pi",
                model: "gpt-demo",
                language: "psychoscript",
                channel_id: Some("ch-34"),
                channel_name: Some("kea"),
                usage: TurnTokenUsage {
                    input_tokens: 1200,
                    output_tokens: 340,
                    thinking_tokens: 20,
                    cache_read_tokens: 800,
                    cache_write_tokens: 100,
                    total_tokens: 2460,
                    cost_usd: Some(0.0042),
                },
            },
        );
        // Unbound session without cost omits channel_id, channel_name, and cost.
        record_session_usage(
            Some(dir.path()),
            SessionUsageRecord {
                handle_turn: None,
                rotated: None,
                context_tokens: None,
                context_percent: None,
                tool_calls: None,
                tool_errors: None,
                turn_ms: None,
                tool_ms: None,
                session_id: "sess_demo2",
                turn_seq: 1,
                role: AgentRole::Steward,
                driver: "codex",
                model: "codex-demo",
                language: "janet",
                channel_id: None,
                channel_name: None,
                usage: TurnTokenUsage {
                    input_tokens: 500,
                    output_tokens: 100,
                    thinking_tokens: 0,
                    cache_read_tokens: 200,
                    cache_write_tokens: 0,
                    total_tokens: 600,
                    cost_usd: None,
                },
            },
        );
        // Zero-activity turn writes nothing.
        record_session_usage(
            Some(dir.path()),
            SessionUsageRecord {
                handle_turn: None,
                rotated: None,
                context_tokens: None,
                context_percent: None,
                tool_calls: None,
                tool_errors: None,
                turn_ms: None,
                tool_ms: None,
                session_id: "sess_zero",
                turn_seq: 1,
                role: AgentRole::Peer,
                driver: "agy",
                model: "m",
                language: "janet",
                channel_id: None,
                channel_name: None,
                usage: TurnTokenUsage::default(),
            },
        );

        let usage_dir = dir.path().join("session-usage");
        let files: Vec<_> = std::fs::read_dir(&usage_dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(files.len(), 1);
        let text = std::fs::read_to_string(&files[0]).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);

        assert!(lines[0]["timestamp"].as_u64().unwrap() > 0);
        assert_eq!(lines[0]["session_id"], "sess_demo1");
        assert_eq!(lines[0]["turn_seq"], 3);
        assert_eq!(lines[0]["role"], "peer");
        assert_eq!(lines[0]["driver"], "pi");
        assert_eq!(lines[0]["model"], "gpt-demo");
        assert_eq!(lines[0]["language"], "psychoscript");
        assert_eq!(lines[0]["channel_id"], "ch-34");
        assert_eq!(lines[0]["channel_name"], "kea");
        assert_eq!(lines[0]["usage"]["total_tokens"], 2460);
        assert_eq!(lines[0]["usage"]["cache_write_tokens"], 100);
        assert_eq!(lines[0]["cost"]["total"], 0.0042);

        assert_eq!(lines[1]["session_id"], "sess_demo2");
        assert_eq!(lines[1]["role"], "steward");
        assert!(lines[1].get("channel_id").is_none());
        assert!(lines[1].get("channel_name").is_none());
        assert!(lines[1].get("cost").is_none());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&files[0]).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            let target = dir.path().join("outside.txt");
            std::fs::write(&target, "keep").unwrap();
            std::fs::remove_file(&files[0]).unwrap();
            std::os::unix::fs::symlink(&target, &files[0]).unwrap();
            record_session_usage(
                Some(dir.path()),
                SessionUsageRecord {
                    handle_turn: None,
                    rotated: None,
                    context_tokens: None,
                    context_percent: None,
                    tool_calls: None,
                    tool_errors: None,
                    turn_ms: None,
                    tool_ms: None,
                    session_id: "sess_sym",
                    turn_seq: 1,
                    role: AgentRole::Peer,
                    driver: "pi",
                    model: "m",
                    language: "janet",
                    channel_id: None,
                    channel_name: None,
                    usage: TurnTokenUsage {
                        total_tokens: 10,
                        ..Default::default()
                    },
                },
            );
            assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep");

            // Symlinked directory itself is also refused without following it.
            let outside_dir = tempfile::tempdir().unwrap();
            let sym_base = tempfile::tempdir().unwrap();
            std::os::unix::fs::symlink(outside_dir.path(), sym_base.path().join("session-usage"))
                .unwrap();
            record_session_usage(
                Some(sym_base.path()),
                SessionUsageRecord {
                    handle_turn: None,
                    rotated: None,
                    context_tokens: None,
                    context_percent: None,
                    tool_calls: None,
                    tool_errors: None,
                    turn_ms: None,
                    tool_ms: None,
                    session_id: "sess_sym_dir",
                    turn_seq: 1,
                    role: AgentRole::Peer,
                    driver: "pi",
                    model: "m",
                    language: "janet",
                    channel_id: None,
                    channel_name: None,
                    usage: TurnTokenUsage {
                        total_tokens: 10,
                        ..Default::default()
                    },
                },
            );
            assert_eq!(std::fs::read_dir(outside_dir.path()).unwrap().count(), 0);
        }
    }

    #[test]
    fn session_eval_summary_jsonl_writes_schema_skips_zero_and_refuses_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        record_session_eval_summary(
            Some(dir.path()),
            SessionEvalSummaryRecord {
                session_id: "sess_eval1",
                handle: Some("worker-alpha"),
                channel_id: Some("ch-34"),
                driver: "pi",
                model: Some("gpt-demo"),
                role: AgentRole::Peer,
                language: Some("python"),
                evals: 7,
                ok: 4,
                errors: 3,
                retry_evals: 3,
                max_error_streak: 2,
            },
        );
        record_session_eval_summary(
            Some(dir.path()),
            SessionEvalSummaryRecord {
                session_id: "sess_eval2",
                handle: None,
                channel_id: None,
                driver: "codex",
                model: None,
                role: AgentRole::Steward,
                language: None,
                evals: 2,
                ok: 2,
                errors: 0,
                retry_evals: 0,
                max_error_streak: 0,
            },
        );
        // Zero evals must not write a row.
        record_session_eval_summary(
            Some(dir.path()),
            SessionEvalSummaryRecord {
                session_id: "sess_zero",
                handle: Some("idle-peer"),
                channel_id: Some("ch-34"),
                driver: "agy",
                model: Some("m"),
                role: AgentRole::Peer,
                language: Some("janet"),
                evals: 0,
                ok: 0,
                errors: 0,
                retry_evals: 0,
                max_error_streak: 0,
            },
        );

        assert!(!dir.path().join("session-usage").exists());
        let summary_dir = dir.path().join("session-eval-summary");
        let files: Vec<_> = std::fs::read_dir(&summary_dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(files.len(), 1);
        let text = std::fs::read_to_string(&files[0]).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);

        assert!(lines[0]["timestamp"].as_u64().unwrap() > 1_000_000_000_000);
        assert_eq!(lines[0]["session_id"], "sess_eval1");
        assert_eq!(lines[0]["handle"], "worker-alpha");
        assert_eq!(lines[0]["channel_id"], "ch-34");
        assert_eq!(lines[0]["driver"], "pi");
        assert_eq!(lines[0]["model"], "gpt-demo");
        assert_eq!(lines[0]["role"], "peer");
        assert_eq!(lines[0]["language"], "python");
        assert_eq!(lines[0]["evals"], 7);
        assert_eq!(lines[0]["ok"], 4);
        assert_eq!(lines[0]["errors"], 3);
        assert_eq!(lines[0]["retry_evals"], 3);
        assert_eq!(lines[0]["max_error_streak"], 2);

        assert_eq!(lines[1]["session_id"], "sess_eval2");
        assert_eq!(lines[1]["role"], "steward");
        assert!(lines[1].get("handle").is_none());
        assert!(lines[1].get("channel_id").is_none());
        assert!(lines[1].get("model").is_none());
        assert!(lines[1].get("language").is_none());
        assert_eq!(lines[1]["evals"], 2);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&files[0]).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            let target = dir.path().join("outside-eval.txt");
            std::fs::write(&target, "keep").unwrap();
            std::fs::remove_file(&files[0]).unwrap();
            std::os::unix::fs::symlink(&target, &files[0]).unwrap();
            record_session_eval_summary(
                Some(dir.path()),
                SessionEvalSummaryRecord {
                    session_id: "sess_sym",
                    handle: None,
                    channel_id: None,
                    driver: "pi",
                    model: None,
                    role: AgentRole::Peer,
                    language: Some("janet"),
                    evals: 1,
                    ok: 1,
                    errors: 0,
                    retry_evals: 0,
                    max_error_streak: 0,
                },
            );
            assert_eq!(std::fs::read_to_string(&target).unwrap(), "keep");

            let outside_dir = tempfile::tempdir().unwrap();
            let sym_base = tempfile::tempdir().unwrap();
            std::os::unix::fs::symlink(
                outside_dir.path(),
                sym_base.path().join("session-eval-summary"),
            )
            .unwrap();
            record_session_eval_summary(
                Some(sym_base.path()),
                SessionEvalSummaryRecord {
                    session_id: "sess_sym_dir",
                    handle: None,
                    channel_id: None,
                    driver: "pi",
                    model: None,
                    role: AgentRole::Peer,
                    language: Some("janet"),
                    evals: 1,
                    ok: 1,
                    errors: 0,
                    retry_evals: 0,
                    max_error_streak: 0,
                },
            );
            assert_eq!(std::fs::read_dir(outside_dir.path()).unwrap().count(), 0);
        }
    }
}
