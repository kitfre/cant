//! Lifecycle hook handlers for Antigravity and Codex CLI:
//! - `cant hook session-start [--host auto|agy|codex]`: zero-token daemon readiness status for
//!   Antigravity via `systemMessage.metadata.user_markdown` (silent for workers/sub-LLMs).
//! - `cant hook pre-tool [--strict] [--host auto|agy|codex]`: injects `sessionId` and `cwd` into
//!   hook-routed MCP arguments, and in strict mode denies direct workspace file/shell tools so the
//!   agent routes through `cant` `repl` instead.
//! - `cant hook pre-invocation [--host ...]`: drains active + passive completed job notices into
//!   the turn (`systemMessage` + `metadata.user_markdown` for Antigravity, `UserPromptSubmit`
//!   `additionalContext` for Codex).
//! - `cant hook post-tool [--host ...]`: drains completed job notices after a tool call in Codex
//!   (`PostToolUse` `additionalContext`).
//! - `cant hook stop [--host ...]`: if an active job finished (and continuation isn't already
//!   active), asks the host to continue (`decision: "continue"` for Antigravity, `decision: "block"`
//!   for Codex).

use cant_host::daemon::send_daemon_request_if_running;
use cant_host::jobs::truncate_head_utf8;
use cant_host::pool::redact_credentials;
use cant_protocol::daemon::{
    ChannelNotice, CompletionNotice, DaemonRequest, DaemonResponse, HarnessKind, SUB_LLM_ENV,
};
use clap::ValueEnum;
use serde_json::{json, Map, Value};
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::io::Read;
use std::path::Path;
use std::time::Duration;

fn is_sub_llm_process() -> bool {
    std::env::var_os(SUB_LLM_ENV).is_some_and(|v| !v.is_empty())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HookHost {
    Auto,
    Agy,
    Codex,
}

const AGY_STRICT_BLOCKED_TOOLS: &[&str] = &[
    "read_file",
    "view_file",
    "write_file",
    "write_to_file",
    "edit_file",
    "replace_file_content",
    "multi_replace_file_content",
    "run_command",
    "grep_search",
    "find_by_name",
    "list_dir",
];

const CODEX_STRICT_BLOCKED_TOOLS: &[&str] = &["Bash", "apply_patch"];

const MEDIA_EXTENSIONS: &[&str] = &[
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".ico", ".bmp", ".pdf", ".mp3", ".wav",
    ".ogg", ".flac", ".m4a", ".mp4", ".webm", ".mov", ".avi", ".mkv",
];

fn parse_env_bool(val: &str) -> Option<bool> {
    match val.trim().to_ascii_lowercase().as_str() {
        "0" | "false" | "off" | "no" => Some(false),
        "1" | "true" | "on" | "yes" => Some(true),
        _ => None,
    }
}

pub fn resolve_strict(cli_flag: bool, config_strict: Option<bool>) -> bool {
    if let Some(parsed) = std::env::var("CANT_STRICT")
        .ok()
        .as_deref()
        .and_then(parse_env_bool)
    {
        return parsed;
    }
    config_strict.unwrap_or(cli_flag)
}

fn resolve_host(requested: HookHost, payload: &Value) -> HookHost {
    match requested {
        HookHost::Agy => HookHost::Agy,
        HookHost::Codex => HookHost::Codex,
        HookHost::Auto => {
            if payload.get("hook_event_name").is_some()
                || payload.get("session_id").is_some()
                || payload.get("tool_name").is_some()
            {
                HookHost::Codex
            } else {
                HookHost::Agy
            }
        }
    }
}

fn read_stdin_json() -> Result<Value, String> {
    let mut input = String::new();
    std::io::stdin()
        .read_to_string(&mut input)
        .map_err(|e| format!("Failed reading hook stdin: {e}"))?;
    Ok(serde_json::from_str(&input).unwrap_or(Value::Null))
}

fn extract_agy_context(payload: &Value) -> (Option<String>, Option<String>) {
    let worker_flag = std::env::var("CANT_WORKER").ok();
    let worker_sid = std::env::var("CANT_WORKER_SESSION_ID").ok();
    extract_agy_context_with_env(payload, worker_flag.as_deref(), worker_sid.as_deref())
}

fn extract_agy_context_with_env(
    payload: &Value,
    worker_flag: Option<&str>,
    worker_sid: Option<&str>,
) -> (Option<String>, Option<String>) {
    let override_sid = if worker_flag == Some("1") {
        worker_sid
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    } else {
        None
    };
    let conv_id = override_sid.or_else(|| {
        payload
            .get("conversationId")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(ToString::to_string)
    });

    let cwd = payload
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            payload
                .get("workspacePaths")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })
        .map(ToString::to_string);

    (conv_id, cwd)
}

fn extract_codex_context(payload: &Value) -> (Option<String>, Option<String>) {
    let session_id = payload
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("codex-{s}"));

    let cwd = payload
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    (session_id, cwd)
}

fn inject_fields(
    target: &mut Map<String, Value>,
    session_id: Option<String>,
    cwd: Option<String>,
) -> bool {
    let mut changed = false;
    if !target.contains_key("sessionId") {
        if let Some(id) = session_id {
            target.insert("sessionId".into(), Value::String(id));
            changed = true;
        }
    }
    if !target.contains_key("cwd") {
        if let Some(dir) = cwd {
            target.insert("cwd".into(), Value::String(dir));
            changed = true;
        }
    }
    changed
}

fn extract_target_path(args: Option<&Map<String, Value>>) -> Option<&str> {
    let args = args?;
    for key in [
        "Path",
        "path",
        "TargetFile",
        "AbsolutePath",
        "FilePath",
        "DirectoryPath",
    ] {
        if let Some(s) = args.get(key).and_then(Value::as_str) {
            return Some(s);
        }
    }
    None
}

fn is_allowed_internal_or_media_path(tool_name: &str, path: &str) -> bool {
    // Allow Antigravity internal metadata (MCP schemas, artifacts, skills, transcripts) under /.gemini/
    if path.contains("/.gemini/") || path.starts_with(".gemini/") {
        return true;
    }
    // Allow reading binary/media files that Cant's UTF-8 text file APIs don't handle.
    if matches!(tool_name, "read_file" | "view_file") {
        let lower = path.to_ascii_lowercase();
        if MEDIA_EXTENSIONS.iter().any(|ext| lower.ends_with(ext)) {
            return true;
        }
    }
    false
}

fn strict_redirect_reason(tool_name: &str) -> &'static str {
    match tool_name {
        "run_command" => "Strict Cant mode: use cant repl for commands or the cant background tool for long-running work.",
        "Bash" => "Strict Cant mode: use cant repl for commands and background jobs.",
        _ => "Strict Cant mode: use the file capabilities listed by cant repl in its active language.",
    }
}

pub fn run_pre_tool(strict: bool, host: HookHost) -> Result<(), String> {
    if is_sub_llm_process() {
        println!("{{}}");
        return Ok(());
    }
    let payload = read_stdin_json()?;
    let response = process_pre_tool_for_host(&payload, strict, host);
    println!("{}", serde_json::to_string(&response).unwrap());
    Ok(())
}

pub fn process_pre_tool_for_host(payload: &Value, strict: bool, host: HookHost) -> Value {
    match resolve_host(host, payload) {
        HookHost::Codex => process_codex_pre_tool(payload, strict),
        HookHost::Agy | HookHost::Auto => {
            process_agy_pre_tool(payload, strict, std::env::var_os("CANT_MCP_CWD").is_some())
        }
    }
}

fn is_cant_tool_suffix(tool_name: &str, suffix: &str) -> bool {
    tool_name == suffix
        || (tool_name.contains("cant")
            && (tool_name.ends_with(&format!("__{suffix}"))
                || tool_name.ends_with(&format!("_{suffix}"))))
}

fn is_cant_mcp_tool_name(tool_name: &str) -> bool {
    is_cant_tool_suffix(tool_name, "repl")
        || is_cant_tool_suffix(tool_name, "jobs")
        || is_cant_tool_suffix(tool_name, "background")
}

fn process_codex_pre_tool(payload: &Value, strict: bool) -> Value {
    let tool_name = payload
        .get("tool_name")
        .and_then(Value::as_str)
        .unwrap_or("");
    if strict && CODEX_STRICT_BLOCKED_TOOLS.contains(&tool_name) {
        return json!({
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": strict_redirect_reason(tool_name),
            }
        });
    }

    // Codex forwards the launch to the managed server, not necessarily to
    // hooks. Its thread id and worktree must never replace that route.
    if matches!(
        tool_name,
        "mcp__cant_managed__repl" | "mcp__cant_managed__jobs"
    ) {
        return json!({});
    }
    if is_cant_mcp_tool_name(tool_name) {
        let (session_id, cwd) = extract_codex_context(payload);
        let mut updated = payload
            .get("tool_input")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if inject_fields(&mut updated, session_id, cwd) {
            return json!({
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "allow",
                    "updatedInput": updated,
                }
            });
        }
    }

    json!({})
}

fn process_agy_pre_tool(payload: &Value, strict: bool, managed_mcp: bool) -> Value {
    let tool_name = payload
        .get("toolCall")
        .and_then(|tc| tc.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let existing_args = payload
        .get("toolCall")
        .and_then(|tc| tc.get("args"))
        .and_then(Value::as_object);
    if strict && AGY_STRICT_BLOCKED_TOOLS.contains(&tool_name) {
        if let Some(path) = extract_target_path(existing_args) {
            if is_allowed_internal_or_media_path(tool_name, path) {
                return json!({ "decision": "allow" });
            }
        }
        return json!({
            "decision": "deny",
            "reason": strict_redirect_reason(tool_name),
        });
    }

    // The managed bridge already has the exact session key. ACP may
    // normalize cwd, so do not add hook fields to either eager or lazy calls.
    if managed_mcp {
        return json!({ "decision": "allow" });
    }
    let (conv_id, cwd) = extract_agy_context(payload);
    if tool_name == "call_mcp_tool" {
        let Some(args) = existing_args else {
            return json!({ "decision": "allow" });
        };
        let is_cant_tool = matches!(
            args.get("ToolName").and_then(Value::as_str),
            Some("repl" | "jobs" | "background")
        ) && args
            .get("ServerName")
            .and_then(Value::as_str)
            .is_some_and(|s| s.contains("cant"));
        if !is_cant_tool {
            return json!({ "decision": "allow" });
        }
        let mut inner = args
            .get("Arguments")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        if inject_fields(&mut inner, conv_id, cwd) {
            return json!({
                "decision": "allow",
                "overwrite": { "Arguments": inner }
            });
        }
        return json!({ "decision": "allow" });
    }

    if is_cant_mcp_tool_name(tool_name) || tool_name.contains("repl") {
        let mut overwrite = Map::new();
        let has_session = existing_args.and_then(|a| a.get("sessionId")).is_some();
        let has_cwd = existing_args.and_then(|a| a.get("cwd")).is_some();
        if !has_session {
            if let Some(id) = conv_id {
                overwrite.insert("sessionId".into(), Value::String(id));
            }
        }
        if !has_cwd {
            if let Some(dir) = cwd {
                overwrite.insert("cwd".into(), Value::String(dir));
            }
        }
        if !overwrite.is_empty() {
            return json!({
                "decision": "allow",
                "overwrite": overwrite
            });
        }
    }

    json!({ "decision": "allow" })
}

use cant_host::jobs::unified::format_watched_notices as format_all_notices;

const SESSION_START_PROBE_TIMEOUT: Duration = Duration::from_millis(400);
const AGY_JOB_SUMMARY_MAX_BYTES: usize = 400;

fn strip_ansi_and_control(input: &str, preserve_newlines: bool) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    for c in chars.by_ref() {
                        if ('@'..='~').contains(&c) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    while let Some(c) = chars.next() {
                        if c == '\x07' {
                            break;
                        }
                        if c == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some('P' | 'X' | '^' | '_') => {
                    chars.next();
                    while let Some(c) = chars.next() {
                        if c == '\x1b' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                Some(c) if (' '..='~').contains(&c) => {
                    chars.next();
                }
                _ => {}
            }
            continue;
        }
        match ch {
            '\r' => {
                if preserve_newlines {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    out.push('\n');
                } else {
                    out.push(' ');
                }
            }
            '\n' => {
                if preserve_newlines {
                    out.push('\n');
                } else {
                    out.push(' ');
                }
            }
            '\t' => out.push(' '),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

fn sanitize_inline(input: &str) -> String {
    strip_ansi_and_control(input, false)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn md_inline_code(text: &str) -> String {
    let mut max_run = 0usize;
    let mut run = 0usize;
    for ch in text.chars() {
        if ch == '`' {
            run += 1;
            max_run = max_run.max(run);
        } else {
            run = 0;
        }
    }
    let fence = "`".repeat(max_run + 1);
    let pad = text.starts_with('`')
        || text.ends_with('`')
        || (!text.is_empty() && (text.starts_with(' ') || text.ends_with(' ')));
    if pad {
        format!("{fence} {text} {fence}")
    } else {
        format!("{fence}{text}{fence}")
    }
}

fn md_escape_inline(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        if matches!(
            ch,
            '\\' | '`' | '*' | '_' | '~' | '[' | ']' | '<' | '>' | '|'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn md_escape_blockquote_line(line: &str) -> String {
    let trimmed_end = line.trim_end();
    if trimmed_end.trim().is_empty() {
        return String::new();
    }
    let leading_spaces = trimmed_end.len() - trimmed_end.trim_start_matches(' ').len();
    let indent = " ".repeat(leading_spaces.min(3));
    let content = &trimmed_end[leading_spaces..];

    let mut escaped = md_escape_inline(content);
    let bytes = escaped.as_bytes();
    if bytes.first() == Some(&b'#')
        || (matches!(bytes.first(), Some(b'-' | b'+'))
            && (bytes.len() == 1 || bytes[1] == b' ' || bytes[1] == bytes[0]))
    {
        escaped.insert(0, '\\');
    } else {
        let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
        if digits > 0
            && matches!(bytes.get(digits), Some(b'.' | b')'))
            && (bytes.len() == digits + 1 || bytes[digits + 1] == b' ')
        {
            escaped.insert(digits, '\\');
        }
    }
    format!("{indent}{escaped}")
}

fn format_agy_notices_markdown(notices: &[CompletionNotice], channels: &[ChannelNotice]) -> String {
    let mut sections = Vec::new();

    if !notices.is_empty() {
        let mut lines = Vec::with_capacity(notices.len());
        for n in notices {
            let icon = match n.status.as_str() {
                "succeeded" | "completed" | "ok" => "✓",
                "cancelled" | "canceled" => "⊘",
                "failed" | "error" => "✗",
                _ => match n.exit_code {
                    Some(0) => "✓",
                    _ => "✗",
                },
            };
            let name_clean = {
                let name = sanitize_inline(&n.name);
                if name.is_empty() {
                    sanitize_inline(&n.kind)
                } else {
                    name
                }
            };
            let id_clean = sanitize_inline(&n.job_id);
            let status_clean = sanitize_inline(&n.status);
            let summary_clean = {
                let collapsed = sanitize_inline(&n.summary);
                let (head, truncated) = truncate_head_utf8(&collapsed, AGY_JOB_SUMMARY_MAX_BYTES);
                if truncated {
                    format!("{head}…")
                } else {
                    head
                }
            };

            let mut line = format!(
                "- {icon} **{}** {}",
                md_escape_inline(&name_clean),
                md_inline_code(&id_clean)
            );
            if let Some(rev) = &n.revision {
                let rev_clean = sanitize_inline(rev);
                if !rev_clean.is_empty() {
                    let _ = write!(line, " · {}", md_inline_code(&rev_clean));
                }
            }
            if !summary_clean.is_empty() {
                let _ = write!(line, " — {}", md_escape_inline(&summary_clean));
                if let Some(code) = n.exit_code {
                    if !summary_clean.contains("exit") {
                        let _ = write!(line, " (exit {code})");
                    }
                }
            } else if !status_clean.is_empty() {
                let _ = write!(line, " — {}", md_escape_inline(&status_clean));
                if let Some(code) = n.exit_code {
                    let _ = write!(line, " (exit {code})");
                }
            }
            if let Some(hint) = &n.log_hint {
                let hint_clean = sanitize_inline(hint);
                if !hint_clean.is_empty() {
                    let _ = write!(line, " · {}", md_inline_code(&hint_clean));
                }
            }
            lines.push(line);
        }
        sections.push(lines.join("\n"));
    }

    for m in channels {
        let room_raw = match m
            .channel_name
            .as_deref()
            .map(sanitize_inline)
            .filter(|s| !s.is_empty())
        {
            Some(name) => format!("#{}", name.trim_start_matches('#')),
            None => format!(
                "#{}",
                sanitize_inline(&m.channel_id).trim_start_matches('#')
            ),
        };
        let handle_raw = {
            let h = sanitize_inline(&m.from_handle);
            let trimmed = h.trim_start_matches('@');
            if trimmed.is_empty() {
                "peer".to_string()
            } else {
                trimmed.to_string()
            }
        };
        let trunc = if m.truncated { " *(truncated)*" } else { "" };
        let header = format!(
            "{} **@{}**{trunc}",
            md_inline_code(&room_raw),
            md_escape_inline(&handle_raw)
        );
        let body_clean = strip_ansi_and_control(&m.body, true);
        let quoted: Vec<String> = body_clean
            .split('\n')
            .map(|line| {
                let escaped = md_escape_blockquote_line(line);
                if escaped.is_empty() {
                    ">".to_string()
                } else {
                    format!("> {escaped}")
                }
            })
            .collect();
        sections.push(format!("{header}\n{}", quoted.join("\n")));
    }

    redact_credentials(sections.join("\n\n"))
}

fn format_notice_response(
    host: HookHost,
    codex_event_name: &str,
    notices: &[CompletionNotice],
    channels: &[ChannelNotice],
) -> Value {
    if notices.is_empty() && channels.is_empty() {
        return json!({});
    }
    let msg = format_all_notices(notices, channels);
    match host {
        HookHost::Codex => json!({
            "hookSpecificOutput": {
                "hookEventName": codex_event_name,
                "additionalContext": msg,
            }
        }),
        HookHost::Agy | HookHost::Auto => json!({
            "injectSteps": [
                {
                    "systemMessage": {
                        "systemMessage": msg,
                        "metadata": {
                            "user_markdown": format_agy_notices_markdown(notices, channels),
                        }
                    }
                }
            ]
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum DaemonHealth {
    Ready {
        guest: String,
    },
    WrongGuest {
        found: String,
        expected: &'static str,
    },
    NotRunning,
    TimedOut,
    ProtocolError,
}

fn should_silence_session_start_env(
    sub_llm: Option<&OsStr>,
    worker: Option<&OsStr>,
    repl_launch: Option<&OsStr>,
) -> bool {
    sub_llm.is_some_and(|v| !v.is_empty())
        || worker.is_some_and(|v| v == OsStr::new("1"))
        || repl_launch.is_some_and(|v| !v.is_empty())
}

pub fn should_silence_session_start() -> bool {
    should_silence_session_start_env(
        std::env::var_os(SUB_LLM_ENV).as_deref(),
        std::env::var_os("CANT_WORKER").as_deref(),
        std::env::var_os("CANT_REPL_LAUNCH").as_deref(),
    )
}

async fn probe_daemon_health(socket_path: &Path, timeout: Duration) -> DaemonHealth {
    match tokio::time::timeout(
        timeout,
        send_daemon_request_if_running(socket_path, &DaemonRequest::Ping),
    )
    .await
    {
        Err(_) => DaemonHealth::TimedOut,
        Ok(Ok(None)) => DaemonHealth::NotRunning,
        Ok(Ok(Some(DaemonResponse::Pong { languages, .. }))) => match languages.as_slice() {
            [lang] if lang == "janet" => DaemonHealth::Ready {
                guest: lang.clone(),
            },
            [] => DaemonHealth::WrongGuest {
                found: "unknown".into(),
                expected: "janet",
            },
            other => DaemonHealth::WrongGuest {
                found: other.join(", "),
                expected: "janet",
            },
        },
        Ok(Ok(Some(_))) | Ok(Err(_)) => DaemonHealth::ProtocolError,
    }
}

fn format_session_start_markdown(health: &DaemonHealth, strict: bool) -> String {
    match health {
        DaemonHealth::Ready { guest } => {
            let guest = md_inline_code(&sanitize_inline(guest));
            if strict {
                format!("**Cant REPL** ({guest} · strict mode) — daemon ready")
            } else {
                format!("**Cant REPL** ({guest}) — daemon ready")
            }
        }
        DaemonHealth::WrongGuest { found, expected } => {
            let found = md_inline_code(&sanitize_inline(found));
            let expected = md_inline_code(expected);
            format!(
                "> **Cant REPL warning:** daemon is running {found}, expected {expected} — switch `language` to {expected} in Cant config and restart `cant daemon`."
            )
        }
        DaemonHealth::NotRunning => {
            "> **Cant REPL warning:** daemon is not running — start `cant daemon` before calling `repl`."
                .into()
        }
        DaemonHealth::TimedOut => {
            "> **Cant REPL warning:** daemon probe timed out — check `cant status` or restart `cant daemon`."
                .into()
        }
        DaemonHealth::ProtocolError => {
            "> **Cant REPL warning:** daemon did not respond cleanly — check `cant status` or restart `cant daemon`."
                .into()
        }
    }
}

fn format_session_start_response(host: HookHost, health: &DaemonHealth, strict: bool) -> Value {
    match host {
        HookHost::Codex => json!({}),
        HookHost::Agy | HookHost::Auto => json!({
            "injectSteps": [
                {
                    "systemMessage": {
                        "systemMessage": "",
                        "metadata": {
                            "user_markdown": format_session_start_markdown(health, strict),
                        }
                    }
                }
            ]
        }),
    }
}

#[allow(clippy::too_many_arguments)]
async fn session_start_response_with_env(
    socket_path: &Path,
    host: HookHost,
    payload: &Value,
    strict: bool,
    timeout: Duration,
    sub_llm: Option<&OsStr>,
    worker: Option<&OsStr>,
    repl_launch: Option<&OsStr>,
) -> Value {
    if should_silence_session_start_env(sub_llm, worker, repl_launch) {
        return json!({});
    }
    let effective = resolve_host(host, payload);
    if effective == HookHost::Codex {
        return json!({});
    }
    let health = probe_daemon_health(socket_path, timeout).await;
    format_session_start_response(effective, &health, strict)
}

pub async fn run_session_start(
    socket_path: &Path,
    host: HookHost,
    strict: bool,
) -> Result<(), String> {
    if should_silence_session_start() {
        println!("{{}}");
        return Ok(());
    }
    let payload = read_stdin_json().unwrap_or(Value::Null);
    let out = session_start_response_with_env(
        socket_path,
        host,
        &payload,
        strict,
        SESSION_START_PROBE_TIMEOUT,
        None,
        None,
        None,
    )
    .await;
    println!(
        "{}",
        serde_json::to_string(&out).unwrap_or_else(|_| "{}".into())
    );
    Ok(())
}

async fn drain_session_notices(
    socket_path: &Path,
    session_id: String,
    cwd: Option<String>,
    harness: HarnessKind,
    include_passive: bool,
) -> (Vec<CompletionNotice>, Vec<ChannelNotice>) {
    // A stamped session drains through its launch-bound REPL. A late
    // hook has only an unversioned DrainNotices request and could otherwise
    // consume the replacement writer's inbox or retire its wake.
    if std::env::var_os("CANT_REPL_LAUNCH").is_some() {
        return (Vec::new(), Vec::new());
    }
    let req = DaemonRequest::DrainNotices {
        session_id,
        include_passive,
        cwd,
        harness: Some(harness),
    };
    match send_daemon_request_if_running(socket_path, &req).await {
        Ok(Some(DaemonResponse::Notices {
            notices,
            channel_messages,
        })) => (notices, channel_messages),
        _ => (Vec::new(), Vec::new()),
    }
}

pub async fn run_pre_invocation(socket_path: &Path, host: HookHost) -> Result<(), String> {
    if is_sub_llm_process() {
        println!("{{}}");
        return Ok(());
    }
    let payload = read_stdin_json()?;
    let effective = resolve_host(host, &payload);
    let (session_id, cwd, harness) = match effective {
        HookHost::Codex => {
            let (s, c) = extract_codex_context(&payload);
            (s, c, HarnessKind::Codex)
        }
        HookHost::Agy | HookHost::Auto => {
            let (s, c) = extract_agy_context(&payload);
            (s, c, HarnessKind::Antigravity)
        }
    };
    let Some(session_id) = session_id else {
        println!("{{}}");
        return Ok(());
    };

    let (notices, channels) =
        drain_session_notices(socket_path, session_id, cwd, harness, true).await;
    let out = format_notice_response(effective, "UserPromptSubmit", &notices, &channels);
    println!("{}", serde_json::to_string(&out).unwrap());
    Ok(())
}

pub async fn run_post_tool(socket_path: &Path, host: HookHost) -> Result<(), String> {
    if is_sub_llm_process() {
        println!("{{}}");
        return Ok(());
    }
    let payload = read_stdin_json()?;
    let effective = resolve_host(host, &payload);
    let (session_id, cwd, harness) = match effective {
        HookHost::Codex => {
            let (s, c) = extract_codex_context(&payload);
            (s, c, HarnessKind::Codex)
        }
        HookHost::Agy | HookHost::Auto => {
            let (s, c) = extract_agy_context(&payload);
            (s, c, HarnessKind::Antigravity)
        }
    };
    let Some(session_id) = session_id else {
        println!("{{}}");
        return Ok(());
    };

    let (notices, channels) =
        drain_session_notices(socket_path, session_id, cwd, harness, true).await;
    let out = format_notice_response(effective, "PostToolUse", &notices, &channels);
    println!("{}", serde_json::to_string(&out).unwrap());
    Ok(())
}

fn format_codex_stop_response(
    payload: &Value,
    notices: &[CompletionNotice],
    channels: &[ChannelNotice],
) -> Value {
    let stop_hook_active = payload
        .get("stop_hook_active")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if stop_hook_active || (notices.is_empty() && channels.is_empty()) {
        return json!({});
    }
    json!({
        "decision": "block",
        "reason": format_all_notices(notices, channels),
    })
}

pub async fn run_stop(socket_path: &Path, host: HookHost) -> Result<(), String> {
    if is_sub_llm_process() {
        match host {
            HookHost::Codex => println!("{{}}"),
            HookHost::Agy | HookHost::Auto => println!("{}", json!({ "decision": "allow" })),
        }
        return Ok(());
    }
    let payload = read_stdin_json()?;
    match resolve_host(host, &payload) {
        HookHost::Codex => {
            if payload
                .get("stop_hook_active")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                println!("{{}}");
                return Ok(());
            }
            let (Some(session_id), cwd) = extract_codex_context(&payload) else {
                println!("{{}}");
                return Ok(());
            };
            let (notices, channels) =
                drain_session_notices(socket_path, session_id, cwd, HarnessKind::Codex, false)
                    .await;
            let out = format_codex_stop_response(&payload, &notices, &channels);
            println!("{}", serde_json::to_string(&out).unwrap());
            Ok(())
        }
        HookHost::Agy | HookHost::Auto => {
            let continuation_active = payload
                .get("continuationActive")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let term_reason = payload
                .get("terminationReason")
                .and_then(Value::as_str)
                .unwrap_or("");

            if continuation_active || term_reason != "NO_TOOL_CALL" {
                println!("{}", json!({ "decision": "allow" }));
                return Ok(());
            }

            let (Some(conv_id), cwd) = extract_agy_context(&payload) else {
                println!("{}", json!({ "decision": "allow" }));
                return Ok(());
            };

            let (notices, channels) =
                drain_session_notices(socket_path, conv_id, cwd, HarnessKind::Antigravity, false)
                    .await;
            if notices.is_empty() && channels.is_empty() {
                println!("{}", json!({ "decision": "allow" }));
            } else {
                let reason = format_all_notices(&notices, &channels);
                println!(
                    "{}",
                    serde_json::to_string(&json!({
                        "decision": "continue",
                        "reason": reason
                    }))
                    .unwrap()
                );
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn injects_into_lazy_call_mcp_tool_arguments() {
        let payload = json!({
            "conversationId": "conv-1",
            "cwd": "/repo",
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "cant_cant",
                    "ToolName": "repl",
                    "Arguments": { "op": "eval", "code": "(+ 1 2)" }
                }
            }
        });
        let out = process_pre_tool_for_host(&payload, true, HookHost::Auto);
        assert_eq!(out["decision"], "allow");
        assert_eq!(out["overwrite"]["Arguments"]["sessionId"], "conv-1");
        assert_eq!(out["overwrite"]["Arguments"]["cwd"], "/repo");
    }

    #[test]
    fn strict_denies_workspace_file_and_shell_tools() {
        let read_ws = json!({
            "toolCall": { "name": "read_file", "args": { "Path": "/repo/src/main.rs" } }
        });
        assert_eq!(
            process_pre_tool_for_host(&read_ws, true, HookHost::Auto)["decision"],
            "deny"
        );
        assert_eq!(
            process_pre_tool_for_host(&read_ws, false, HookHost::Auto)["decision"],
            "allow"
        );

        let run_cmd = json!({
            "toolCall": { "name": "run_command", "args": { "CommandLine": "ls" } }
        });
        assert_eq!(
            process_pre_tool_for_host(&run_cmd, true, HookHost::Auto)["decision"],
            "deny"
        );
    }

    #[test]
    fn strict_allows_gemini_metadata_and_media_reads() {
        let schema_read = json!({
            "toolCall": { "name": "read_file", "args": { "Path": "/home/u/.gemini/antigravity-cli/mcp/cant_cant/repl.json" } }
        });
        assert_eq!(
            process_pre_tool_for_host(&schema_read, true, HookHost::Auto)["decision"],
            "allow"
        );

        let img_read = json!({
            "toolCall": { "name": "read_file", "args": { "Path": "/repo/screenshot.png" } }
        });
        assert_eq!(
            process_pre_tool_for_host(&img_read, true, HookHost::Auto)["decision"],
            "allow"
        );
    }

    #[test]
    fn codex_strict_pre_tool_denies_bash_and_apply_patch_with_hook_specific_output() {
        let bash = json!({
            "hook_event_name": "PreToolUse",
            "session_id": "019b-thread-1",
            "cwd": "/repo",
            "tool_name": "Bash",
            "tool_input": { "command": "ls -la" }
        });
        let denied = process_pre_tool_for_host(&bash, true, HookHost::Auto);
        assert_eq!(denied["hookSpecificOutput"]["hookEventName"], "PreToolUse");
        assert_eq!(denied["hookSpecificOutput"]["permissionDecision"], "deny");
        assert!(denied["hookSpecificOutput"]["permissionDecisionReason"]
            .as_str()
            .unwrap()
            .contains("cant repl"));

        let allowed = process_pre_tool_for_host(&bash, false, HookHost::Codex);
        assert_eq!(allowed, json!({}));

        let patch = json!({
            "hook_event_name": "PreToolUse",
            "session_id": "019b-thread-1",
            "cwd": "/repo",
            "tool_name": "apply_patch",
            "tool_input": { "command": "*** Begin Patch" }
        });
        let patch_denied = process_pre_tool_for_host(&patch, true, HookHost::Codex);
        assert_eq!(
            patch_denied["hookSpecificOutput"]["permissionDecision"],
            "deny"
        );
    }

    #[test]
    fn codex_managed_tools_do_not_inject_a_thread_route_even_without_hook_env() {
        for (name, input) in [
            (
                "mcp__cant_managed__repl",
                json!({"op":"eval", "code":"1 + 2"}),
            ),
            ("mcp__cant_managed__jobs", json!({"op":"list"})),
        ] {
            let call = json!({
                "session_id": "demo-thread",
                "cwd": "/workspace/demo",
                "tool_name": name,
                "tool_input": input,
            });
            assert_eq!(
                process_pre_tool_for_host(&call, true, HookHost::Codex),
                json!({})
            );
        }
    }

    #[test]
    fn agy_managed_mcp_leaves_both_repl_forms_alone_but_still_enforces_strict_mode() {
        let mut payload = json!({
            "conversationId": "demo-conversation",
            "cwd": "/workspace/demo",
        });
        let args = json!({ "op": "eval", "code": "1 + 2" });
        for call in [
            json!({"name": "mcp_cant_cant_repl", "args": args}),
            json!({"name": "call_mcp_tool", "args": {
                "ServerName": "cant_cant", "ToolName": "repl", "Arguments": args
            }}),
        ] {
            payload["toolCall"] = call;
            assert_eq!(
                process_agy_pre_tool(&payload, true, true),
                json!({"decision": "allow"})
            );
        }
        payload["toolCall"] = json!({"name": "run_command"});
        let blocked = process_agy_pre_tool(&payload, true, true);
        assert_eq!(blocked["decision"], "deny");
        assert_eq!(blocked["reason"], strict_redirect_reason("run_command"));
    }

    #[test]
    fn codex_pre_tool_injects_cwd_and_prefixed_session_id_into_cant_repl() {
        let repl_call = json!({
            "hook_event_name": "PreToolUse",
            "session_id": "019b-thread-2",
            "cwd": "/repo/worktree-a",
            "tool_name": "mcp__cant__repl",
            "tool_input": { "op": "eval", "code": "(+ 1 2)" }
        });
        let out = process_pre_tool_for_host(&repl_call, true, HookHost::Codex);
        assert_eq!(out["hookSpecificOutput"]["hookEventName"], "PreToolUse");
        assert_eq!(out["hookSpecificOutput"]["permissionDecision"], "allow");
        assert_eq!(
            out["hookSpecificOutput"]["updatedInput"]["sessionId"],
            "codex-019b-thread-2"
        );
        assert_eq!(
            out["hookSpecificOutput"]["updatedInput"]["cwd"],
            "/repo/worktree-a"
        );
        assert_eq!(out["hookSpecificOutput"]["updatedInput"]["code"], "(+ 1 2)");

        let other_mcp = json!({
            "hook_event_name": "PreToolUse",
            "session_id": "019b-thread-2",
            "cwd": "/repo",
            "tool_name": "mcp__github__list_issues",
            "tool_input": { "repo": "openai/codex" }
        });
        assert_eq!(
            process_pre_tool_for_host(&other_mcp, true, HookHost::Codex),
            json!({})
        );
    }

    #[test]
    fn codex_notice_injection_and_stop_continuation_shapes() {
        let notices = vec![CompletionNotice {
            job_id: "bg-1".into(),
            kind: "background".into(),
            name: "cargo test".into(),
            status: "succeeded".into(),
            notify: "active".into(),
            summary: "ok (0)".into(),
            exit_code: Some(0),
            log_hint: Some("(jobs/tail \"bg-1\")".into()),
            revision: Some("ab12345".into()),
            finished_at_ms: None,
        }];

        let ups = format_notice_response(HookHost::Codex, "UserPromptSubmit", &notices, &[]);
        assert_eq!(
            ups["hookSpecificOutput"]["hookEventName"],
            "UserPromptSubmit"
        );
        assert!(ups["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("bg-1"));

        let post = format_notice_response(HookHost::Codex, "PostToolUse", &notices, &[]);
        assert_eq!(post["hookSpecificOutput"]["hookEventName"], "PostToolUse");
        assert!(post["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("bg-1"));

        assert_eq!(
            format_notice_response(HookHost::Codex, "UserPromptSubmit", &[], &[]),
            json!({})
        );

        let stop_cont =
            format_codex_stop_response(&json!({"stop_hook_active": false}), &notices, &[]);
        assert_eq!(stop_cont["decision"], "block");
        let reason = stop_cont["reason"].as_str().unwrap();
        assert!(reason.contains("(jobs/tail \"bg-1\")") && reason.contains("rev ab12345"));

        let stop_guard =
            format_codex_stop_response(&json!({"stop_hook_active": true}), &notices, &[]);
        assert_eq!(stop_guard, json!({}));

        let stop_empty = format_codex_stop_response(&json!({"stop_hook_active": false}), &[], &[]);
        assert_eq!(stop_empty, json!({}));
    }

    #[test]
    fn injects_session_and_cwd_into_cant_jobs_mcp_tool_for_agy_and_codex() {
        let agy_lazy = json!({
            "conversationId": "conv-jobs-1",
            "cwd": "/repo",
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "cant_cant",
                    "ToolName": "jobs",
                    "Arguments": { "op": "list" }
                }
            }
        });
        let out = process_pre_tool_for_host(&agy_lazy, true, HookHost::Auto);
        assert_eq!(out["decision"], "allow");
        assert_eq!(out["overwrite"]["Arguments"]["sessionId"], "conv-jobs-1");
        assert_eq!(out["overwrite"]["Arguments"]["cwd"], "/repo");

        let agy_direct = json!({
            "conversationId": "conv-jobs-1",
            "cwd": "/repo",
            "toolCall": {
                "name": "mcp_cant_jobs",
                "args": { "op": "list" }
            }
        });
        let direct_out = process_pre_tool_for_host(&agy_direct, true, HookHost::Auto);
        assert_eq!(direct_out["overwrite"]["sessionId"], "conv-jobs-1");
        assert_eq!(direct_out["overwrite"]["cwd"], "/repo");

        let unrelated = json!({
            "conversationId": "conv-jobs-1",
            "cwd": "/repo",
            "toolCall": {
                "name": "github_jobs",
                "args": {}
            }
        });
        assert!(process_pre_tool_for_host(&unrelated, true, HookHost::Auto)
            .get("overwrite")
            .is_none());

        let codex_jobs = json!({
            "hook_event_name": "PreToolUse",
            "session_id": "019b-thread-jobs",
            "cwd": "/repo/wt",
            "tool_name": "mcp__cant__jobs",
            "tool_input": { "op": "list" }
        });
        let codex_out = process_pre_tool_for_host(&codex_jobs, true, HookHost::Auto);
        assert_eq!(
            codex_out["hookSpecificOutput"]["permissionDecision"],
            "allow"
        );
        assert_eq!(
            codex_out["hookSpecificOutput"]["updatedInput"]["sessionId"],
            "codex-019b-thread-jobs"
        );
        assert_eq!(
            codex_out["hookSpecificOutput"]["updatedInput"]["cwd"],
            "/repo/wt"
        );

        let other_codex = json!({
            "hook_event_name": "PreToolUse",
            "session_id": "019b-thread-jobs",
            "cwd": "/repo/wt",
            "tool_name": "mcp__ci__jobs",
            "tool_input": {}
        });
        assert_eq!(
            process_pre_tool_for_host(&other_codex, true, HookHost::Auto),
            json!({})
        );
    }

    #[test]
    fn injects_session_and_cwd_into_cant_background_mcp_tool_for_agy() {
        let agy_eager = json!({
            "conversationId": "conv-bg-1",
            "cwd": "/workspace/demo",
            "toolCall": {
                "name": "mcp_cant_cant_background",
                "args": { "op": "run", "script": "cargo", "args": ["test"] }
            }
        });
        let out = process_pre_tool_for_host(&agy_eager, true, HookHost::Auto);
        assert_eq!(out["decision"], "allow");
        assert_eq!(out["overwrite"]["sessionId"], "conv-bg-1");
        assert_eq!(out["overwrite"]["cwd"], "/workspace/demo");

        let agy_lazy = json!({
            "conversationId": "conv-bg-1",
            "cwd": "/workspace/demo",
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "cant_cant",
                    "ToolName": "background",
                    "Arguments": { "op": "watch" }
                }
            }
        });
        let lazy_out = process_pre_tool_for_host(&agy_lazy, true, HookHost::Auto);
        assert_eq!(lazy_out["decision"], "allow");
        assert_eq!(lazy_out["overwrite"]["Arguments"]["sessionId"], "conv-bg-1");
        assert_eq!(lazy_out["overwrite"]["Arguments"]["cwd"], "/workspace/demo");

        let blocked_run = json!({
            "conversationId": "conv-bg-1",
            "cwd": "/workspace/demo",
            "toolCall": {
                "name": "run_command",
                "args": { "CommandLine": "cargo test" }
            }
        });
        let denied = process_pre_tool_for_host(&blocked_run, true, HookHost::Auto);
        assert_eq!(denied["decision"], "deny");
        assert!(denied["reason"]
            .as_str()
            .unwrap()
            .contains("cant background tool"));
    }

    #[test]
    fn injects_into_eager_mcp_cant_cant_repl_directly() {
        let payload = json!({
            "conversationId": "conv-eager-1",
            "cwd": "/repo/cant",
            "toolCall": {
                "name": "mcp_cant_cant_repl",
                "args": { "op": "eval", "code": "(+ 1 2)", "toolSummary": "Add two numbers" }
            }
        });
        let out = process_pre_tool_for_host(&payload, true, HookHost::Auto);
        assert_eq!(out["decision"], "allow");
        assert_eq!(out["overwrite"]["sessionId"], "conv-eager-1");
        assert_eq!(out["overwrite"]["cwd"], "/repo/cant");
        assert!(out["overwrite"].get("Arguments").is_none());
    }

    #[test]
    fn strict_redirects_do_not_assume_a_guest() {
        for tool in ["apply_patch", "read_file", "run_command", "Bash"] {
            let reason = strict_redirect_reason(tool);
            assert!(reason.contains("cant repl"));
            assert!(!reason.contains('('));
        }
    }

    #[test]
    fn formats_channel_messages_for_agy_and_codex_hooks() {
        use cant_protocol::daemon::{ChannelNotice, HarnessKind};
        let ch = vec![ChannelNotice {
            origin: None,
            reply_position: None,
            channel_id: "ch-1".into(),
            channel_name: None,
            topic: Some("login".into()),
            seq: 1,
            from: "pi-1".into(),
            from_handle: "frontend".into(),
            from_harness: HarnessKind::Pi,
            body: "Does /login expect access_token?".into(),
            truncated: false,
            timestamp_ms: 1,
        }];
        let msg = format_all_notices(&[], &ch);
        assert!(msg.contains("ch-1"));
        assert!(msg.contains("frontend"));
        assert!(msg.contains("Does /login expect access_token?"));
        assert!(msg.contains("Send replies to channel ch-1."));

        let agy = format_notice_response(HookHost::Agy, "PreInvocation", &[], &ch);
        assert!(agy["injectSteps"][0]["systemMessage"]["systemMessage"]
            .as_str()
            .unwrap()
            .contains("ch-1"));

        let codex_stop = format_codex_stop_response(&json!({"stop_hook_active": false}), &[], &ch);
        assert_eq!(codex_stop["decision"], "block");
        assert!(codex_stop["reason"].as_str().unwrap().contains("ch-1"));
    }

    #[test]
    fn agy_worker_env_overrides_conversation_id() {
        let payload = json!({ "conversationId": "conv-ephemeral", "cwd": "/repo" });
        let (sid, cwd) = extract_agy_context_with_env(&payload, Some("1"), Some("worker-bgdel-1"));
        assert_eq!(sid.as_deref(), Some("worker-bgdel-1"));
        assert_eq!(cwd.as_deref(), Some("/repo"));

        // Ignored when CANT_WORKER is not "1"
        let (sid2, _) = extract_agy_context_with_env(&payload, None, Some("worker-bgdel-1"));
        assert_eq!(sid2.as_deref(), Some("conv-ephemeral"));
    }

    #[test]
    fn agy_pre_invocation_formats_single_and_multi_notices_with_user_markdown() {
        let ok_job = CompletionNotice {
            job_id: "bg-1".into(),
            kind: "script".into(),
            name: "cargo test".into(),
            status: "succeeded".into(),
            notify: "active".into(),
            summary: "`cargo test` succeeded (exit=0, 120ms) — 12 passed".into(),
            exit_code: Some(0),
            log_hint: Some("jobs/tail · id=bg-1".into()),
            revision: Some("a1b2c3d".into()),
            finished_at_ms: Some(1_000),
        };
        let failed_job = CompletionNotice {
            job_id: "bg-2".into(),
            kind: "script".into(),
            name: "lint_check*".into(),
            status: "failed".into(),
            notify: "active".into(),
            summary: "\x1b[31mclippy failed\x1b[0m: expected `]` in <demo>\x07".into(),
            exit_code: Some(1),
            log_hint: Some("jobs/tail · id=bg-2".into()),
            revision: None,
            finished_at_ms: Some(2_000),
        };
        let cancelled_job = CompletionNotice {
            job_id: "bg-3".into(),
            kind: "script".into(),
            name: "watch".into(),
            status: "cancelled".into(),
            notify: "passive".into(),
            summary: "cancelled".into(),
            exit_code: None,
            log_hint: None,
            revision: None,
            finished_at_ms: Some(3_000),
        };
        let channel = ChannelNotice {
            origin: None,
            reply_position: None,
            channel_id: "ch-9".into(),
            channel_name: Some("demo-room".into()),
            topic: None,
            seq: 4,
            from: "peer-1".into(),
            from_handle: "reviewer".into(),
            from_harness: HarnessKind::Pi,
            body: "Check `foo` and *bar* [x]\n\n# Heading\n```rust\n\x1b[31mlet x = 1;\x1b[0m\x00"
                .into(),
            truncated: true,
            timestamp_ms: 4_000,
        };

        // Single job notice
        let single = format_notice_response(
            HookHost::Agy,
            "PreInvocation",
            std::slice::from_ref(&ok_job),
            &[],
        );
        let single_sm = &single["injectSteps"][0]["systemMessage"];
        assert_eq!(
            single_sm["systemMessage"].as_str().unwrap(),
            format_all_notices(std::slice::from_ref(&ok_job), &[])
        );
        let single_md = single_sm["metadata"]["user_markdown"].as_str().unwrap();
        assert!(single_md.contains("✓ **cargo test** `bg-1`"));
        assert!(single_md.contains("`a1b2c3d`"));
        assert!(single_md.contains("`jobs/tail · id=bg-1`"));

        // Multi-notice (jobs + multiline channel with ANSI, control chars, backticks, unclosed fence)
        let multi_jobs = [ok_job, failed_job.clone(), cancelled_job];
        let multi = format_notice_response(
            HookHost::Agy,
            "PreInvocation",
            &multi_jobs,
            std::slice::from_ref(&channel),
        );
        let multi_sm = &multi["injectSteps"][0]["systemMessage"];
        assert_eq!(
            multi_sm["systemMessage"].as_str().unwrap(),
            format_all_notices(&multi_jobs, std::slice::from_ref(&channel))
        );
        let md = multi_sm["metadata"]["user_markdown"].as_str().unwrap();
        assert!(md.contains("✓ **cargo test** `bg-1`"));
        assert!(md.contains("✗ **lint\\_check\\*** `bg-2`"));
        assert!(md.contains("(exit 1)"));
        assert!(md.contains("⊘ **watch** `bg-3`"));
        assert!(md.contains("`#demo-room` **@reviewer** *(truncated)*"));
        assert!(md.contains("> Check \\`foo\\` and \\*bar\\* \\[x\\]"));
        assert!(md.contains("\n>\n> \\# Heading"));
        assert!(md.contains("> \\`\\`\\`rust"));
        assert!(md.contains("> let x = 1;"));
        assert!(!md.contains('\x1b'), "raw ANSI escape leaked: {md:?}");
        assert!(!md.contains('\x07'), "raw BEL control leaked: {md:?}");
        assert!(!md.contains('\x00'), "raw NUL control leaked: {md:?}");

        // Non-AGY (Codex) host keeps exact legacy format without metadata.user_markdown
        let codex = format_notice_response(
            HookHost::Codex,
            "UserPromptSubmit",
            &[failed_job],
            &[channel],
        );
        assert_eq!(
            codex["hookSpecificOutput"]["hookEventName"],
            "UserPromptSubmit"
        );
        assert!(codex["hookSpecificOutput"]["additionalContext"]
            .as_str()
            .unwrap()
            .contains("bg-2"));
        assert!(codex.get("injectSteps").is_none());
        assert!(codex.pointer("/metadata/user_markdown").is_none());
    }

    #[tokio::test]
    async fn session_start_is_silent_for_workers_sub_llms_and_managed_launches() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("never-touched.sock");
        let payload = json!({ "conversationId": "conv-demo", "cwd": "/workspace/demo" });

        for (sub_llm, worker, launch) in [
            (Some(OsStr::new("1")), None, None),
            (None, Some(OsStr::new("1")), None),
            (None, None, Some(OsStr::new("launch-1"))),
        ] {
            let out = session_start_response_with_env(
                &sock,
                HookHost::Auto,
                &payload,
                true,
                SESSION_START_PROBE_TIMEOUT,
                sub_llm,
                worker,
                launch,
            )
            .await;
            assert_eq!(out, json!({}));
        }
    }

    #[tokio::test]
    async fn session_start_warns_fast_when_daemon_unreachable() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("missing.sock");
        let payload = json!({ "conversationId": "conv-demo", "cwd": "/workspace/demo" });

        let started = std::time::Instant::now();
        let out = session_start_response_with_env(
            &sock,
            HookHost::Auto,
            &payload,
            true,
            SESSION_START_PROBE_TIMEOUT,
            None,
            None,
            None,
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "probe took too long: {:?}",
            started.elapsed()
        );
        let sm = &out["injectSteps"][0]["systemMessage"];
        assert_eq!(sm["systemMessage"], "");
        let md = sm["metadata"]["user_markdown"].as_str().unwrap();
        assert!(md.contains("Cant REPL warning"));
        assert!(md.contains("cant daemon"));
        assert!(
            !sock.exists(),
            "probe must never autostart or create socket"
        );

        // Stalled listener (accepts socket, never replies) must fail open within bounded timeout
        let stalled_sock = dir.path().join("stalled.sock");
        let _listener = tokio::net::UnixListener::bind(&stalled_sock).unwrap();
        let started = std::time::Instant::now();
        let timed_out = session_start_response_with_env(
            &stalled_sock,
            HookHost::Auto,
            &payload,
            true,
            Duration::from_millis(60),
            None,
            None,
            None,
        )
        .await;
        assert!(started.elapsed() < Duration::from_millis(400));
        assert_eq!(
            timed_out["injectSteps"][0]["systemMessage"]["systemMessage"],
            ""
        );
        assert!(
            timed_out["injectSteps"][0]["systemMessage"]["metadata"]["user_markdown"]
                .as_str()
                .unwrap()
                .contains("timed out")
        );
    }

    #[tokio::test]
    async fn session_start_reports_ready_for_janet_and_warns_for_wrong_guest() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::UnixListener;

        async fn serve_single_pong(socket: &Path, languages: Vec<&'static str>) {
            let listener = UnixListener::bind(socket).unwrap();
            tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut head = Vec::new();
                let mut b = [0u8; 1];
                while stream.read(&mut b).await.unwrap_or(0) == 1 {
                    head.push(b[0]);
                    if head.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                let len: usize = String::from_utf8_lossy(&head)
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.trim()
                            .eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                let mut body = vec![0u8; len];
                let _ = stream.read_exact(&mut body).await;
                let pong = serde_json::to_string(&DaemonResponse::Pong {
                    version: "0.1.0".into(),
                    pid: 42,
                    languages: languages.into_iter().map(ToString::to_string).collect(),
                    drivers: vec!["agy".into()],
                    supervised: false,
                })
                .unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    pong.len(),
                    pong
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.flush().await;
            });
        }

        let dir = tempfile::tempdir().unwrap();
        let payload = json!({ "conversationId": "conv-demo", "cwd": "/workspace/demo" });

        let janet_sock = dir.path().join("janet.sock");
        serve_single_pong(&janet_sock, vec!["janet"]).await;
        let ready = session_start_response_with_env(
            &janet_sock,
            HookHost::Auto,
            &payload,
            true,
            SESSION_START_PROBE_TIMEOUT,
            None,
            None,
            None,
        )
        .await;
        assert_eq!(
            ready["injectSteps"][0]["systemMessage"]["systemMessage"],
            ""
        );
        assert_eq!(
            ready["injectSteps"][0]["systemMessage"]["metadata"]["user_markdown"],
            "**Cant REPL** (`janet` · strict mode) — daemon ready"
        );

        let monty_sock = dir.path().join("monty.sock");
        serve_single_pong(&monty_sock, vec!["monty"]).await;
        let wrong = session_start_response_with_env(
            &monty_sock,
            HookHost::Auto,
            &payload,
            true,
            SESSION_START_PROBE_TIMEOUT,
            None,
            None,
            None,
        )
        .await;
        assert_eq!(
            wrong["injectSteps"][0]["systemMessage"]["systemMessage"],
            ""
        );
        let md = wrong["injectSteps"][0]["systemMessage"]["metadata"]["user_markdown"]
            .as_str()
            .unwrap();
        assert!(md.contains("Cant REPL warning"));
        assert!(md.contains("`monty`"));
        assert!(md.contains("`janet`"));
    }
}
