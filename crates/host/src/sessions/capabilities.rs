//! Steel capabilities for `sessions/*`.

use super::StartSessionOpts;
use crate::capability::{
    ArgumentMode, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use async_trait::async_trait;
use serde_json::{json, Map, Value};
use std::sync::Arc;

fn steel_hints(positional: &[&str], aliases: &[(&str, &str)]) -> Map<String, Value> {
    let mut steel = Map::new();
    if !positional.is_empty() {
        steel.insert("positional".into(), json!(positional));
    }
    if !aliases.is_empty() {
        let mut kw = Map::new();
        for (schema_key, alias) in aliases {
            kw.insert((*schema_key).into(), json!(alias));
        }
        steel.insert("keywords".into(), Value::Object(kw));
    }
    let mut m = Map::new();
    if !steel.is_empty() {
        m.insert("steel".into(), Value::Object(steel));
    }
    m
}

fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn req_str<'a>(args: &'a Value, key: &str, tool: &str) -> Result<&'a str, CapabilityError> {
    opt_str(args, key).ok_or_else(|| {
        CapabilityError::invalid_args(tool, format!("Missing required string argument '{key}'."))
    })
}

struct SessionsStart {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsStart {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let driver = req_str(&args, "driver", "sessions/start")?.to_string();
        let cwd = req_str(&args, "cwd", "sessions/start")?.to_string();
        let opts = StartSessionOpts {
            driver,
            cwd,
            model: opt_str(&args, "model").map(ToString::to_string),
            channel: opt_str(&args, "channel").map(ToString::to_string),
            handle: opt_str(&args, "handle").map(ToString::to_string),
            parent_session_id: (!ctx.session_id.trim().is_empty()).then(|| ctx.session_id.clone()),
        };
        let summary = ctx
            .sessions
            .start_session(opts)
            .await
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        serde_json::to_value(summary)
            .map_err(|e| CapabilityError::exec("SessionError", e.to_string()))
    }
}

struct SessionsList {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsList {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, _args: Value) -> Result<Value, CapabilityError> {
        let (sessions, pending_permissions) = ctx.sessions.list_sessions();
        Ok(json!({
            "sessions": sessions,
            "pendingPermissions": pending_permissions,
        }))
    }
}

struct SessionsRename {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsRename {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let handle = req_str(&args, "handle", "sessions/rename")?;
        let explicit_id = opt_str(&args, "sessionId");
        let target_id = explicit_id.unwrap_or(&ctx.session_id);
        match ctx.sessions.rename_session(target_id, handle) {
            Ok(summary) => serde_json::to_value(summary)
                .map_err(|e| CapabilityError::exec("SessionError", e.to_string())),
            Err(_) if explicit_id.is_none() => {
                // Fall back to peer announce when called by a non-interactive session.
                let peer = ctx
                    .comms
                    .announce(&ctx.session_id, &ctx.cwd, Some(handle), None, None)
                    .map_err(|e| CapabilityError::exec("SessionError", e))?;
                serde_json::to_value(peer)
                    .map_err(|e| CapabilityError::exec("SessionError", e.to_string()))
            }
            Err(e) => Err(CapabilityError::exec("SessionError", e)),
        }
    }
}

struct SessionsStop {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsStop {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let session_id = req_str(&args, "sessionId", "sessions/stop")?;
        ctx.sessions
            .stop_session(session_id)
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        Ok(json!({ "stopped": true, "sessionId": session_id }))
    }
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(SessionsStart {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_start".into(),
            api_path: vec!["sessions".into(), "start".into()],
            description: "Start a durable interactive agent protocol session (e.g. driver 'agy'), optionally bound to a channel.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["driver", "cwd"],
                "properties": {
                    "driver": { "type": "string", "description": "Interactive protocol driver (e.g. 'agy')." },
                    "cwd": { "type": "string", "description": "Working directory for the session." },
                    "model": { "type": "string", "description": "Optional model override." },
                    "channel": { "type": "string", "description": "Optional channel ID or #room name to bind this session to." },
                    "handle": { "type": "string", "description": "Optional peer handle when bound to a channel." }
                }
            }),
            result_schema: json!({ "type": "object" }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["driver", "cwd"], &[]),
        },
    }));

    catalog.register(Arc::new(SessionsList {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_list".into(),
            api_path: vec!["sessions".into(), "list".into()],
            description: "List interactive protocol sessions and any pending permission requests."
                .into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
            result_schema: json!({ "type": "object" }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&[], &[]),
        },
    }));

    catalog.register(Arc::new(SessionsRename {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_rename".into(),
            api_path: vec!["sessions".into(), "rename".into()],
            description: "Rename an interactive session's peer handle (defaults to the caller's own session so agents can name themselves).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["handle"],
                "properties": {
                    "handle": { "type": "string", "description": "New peer handle (with or without leading '@')." },
                    "sessionId": { "type": "string", "description": "Optional session ID to rename; defaults to caller's own session." }
                }
            }),
            result_schema: json!({ "type": "object" }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["handle"], &[("sessionId", "session-id")]),
        },
    }));

    catalog.register(Arc::new(SessionsStop {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_stop".into(),
            api_path: vec!["sessions".into(), "stop".into()],
            description: "Stop a running interactive protocol session.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["sessionId"],
                "properties": {
                    "sessionId": { "type": "string", "description": "Session ID to stop." }
                }
            }),
            result_schema: json!({ "type": "object" }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["sessionId"], &[("sessionId", "session-id")]),
        },
    }));
}
