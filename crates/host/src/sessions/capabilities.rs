//! Steel capabilities for `sessions/*` and Steward controls.

use super::{RemovalCaller, SessionAdmission, StartSessionOpts};
use crate::capability::{
    opt_str, req_str, ArgumentMode, CallContext, Capability, CapabilityCatalog, CapabilityError,
    CapabilityMeta,
};
use async_trait::async_trait;
use cant_protocol::daemon::AgentRole;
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

fn authorize(ctx: &CallContext, id: &str) -> Result<(), CapabilityError> {
    ctx.sessions
        .authorize_session(&ctx.session_id, id)
        .map_err(|e| CapabilityError::exec("SessionError", e))
}

struct SessionsStart {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsStart {
    fn delivery_rollback(
        &self,
        ctx: &CallContext,
        result: &Value,
    ) -> Option<crate::capability::DeliveryRollback> {
        let sid = result["id"].as_str()?.to_owned();
        if !ctx.sessions.pool().is_bound(&sid) {
            return None;
        }
        let sessions = ctx.sessions.clone();
        Some(Box::new(move || {
            let _ = sessions.stop_session(&sid);
        }))
    }
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let driver = req_str(&args, "driver", "sessions/start")?.to_string();
        let cwd = req_str(&args, "cwd", "sessions/start")?.to_string();
        let role = match opt_str(&args, "role") {
            Some(r) if r.eq_ignore_ascii_case("steward") => AgentRole::Steward,
            _ => AgentRole::Peer,
        };
        let opts = StartSessionOpts {
            workbench_skills: None,
            driver,
            cwd,
            model: opt_str(&args, "model").map(ToString::to_string),
            channel: opt_str(&args, "channel").map(ToString::to_string),
            handle: opt_str(&args, "handle").map(ToString::to_string),
            parent_session_id: (!ctx.session_id.trim().is_empty()).then(|| ctx.session_id.clone()),
            system_prompt: opt_str(&args, "systemPrompt").map(ToString::to_string),
            role,
        };
        let summary = if let Some(workspace) = args.get("workspace") {
            if crate::capability::is_path_disabled(
                &["workspaces".into(), "acquire".into()],
                &ctx.disabled_namespaces,
            ) {
                return Err(CapabilityError::exec(
                    "WorkspaceError",
                    "Workspace acquisition disabled",
                ));
            }
            let options = serde_json::from_value(workspace.clone()).map_err(|_| {
                CapabilityError::invalid_args("sessions/start", "Invalid workspace options")
            })?;
            ctx.sessions
                .start_pooled(opts, options, SessionAdmission::Agent)
                .await
        } else {
            ctx.sessions
                .start_with_admission(opts, SessionAdmission::Agent)
        }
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
        let (sessions, pending_permissions) = ctx.sessions.visible_sessions(Some(&ctx.session_id));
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
        if explicit_id.is_some() {
            authorize(ctx, target_id)?;
        }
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

struct SessionsPrompt {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsPrompt {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let session_id = req_str(&args, "sessionId", "sessions/prompt")?;
        authorize(ctx, session_id)?;
        let prompt = req_str(&args, "prompt", "sessions/prompt")?.to_string();
        ctx.sessions
            .prompt_from_session(&ctx.session_id, session_id, prompt)
            .await
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        Ok(json!({ "queued": true, "sessionId": session_id }))
    }
}

struct SessionsResume {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsResume {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let session_id = req_str(&args, "sessionId", "sessions/resume")?;
        let retry = match args.get("retry") {
            None | Some(Value::Null) => false,
            Some(Value::Bool(v)) => *v,
            Some(_) => {
                return Err(CapabilityError::invalid_args(
                    "sessions/resume",
                    "'retry' must be a boolean",
                ))
            }
        };
        let summary = ctx
            .sessions
            .resume_child_session(&ctx.session_id, session_id, retry)
            .await
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        serde_json::to_value(summary)
            .map_err(|e| CapabilityError::exec("SessionError", e.to_string()))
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
        authorize(ctx, session_id)?;
        let caller_pool_sid = ctx.sessions.resolve_live_codex_session(&ctx.session_id);
        let is_self_stop =
            ctx.session_id == session_id || caller_pool_sid.as_deref() == Some(session_id);
        if is_self_stop {
            // Avoid self-deadlock: the caller's own REPL eval holds both its
            // workspace lock and pooled writer token until this call returns.
            ctx.sessions
                .stop_session(session_id)
                .map_err(|e| CapabilityError::exec("SessionError", e))?;
        } else {
            ctx.sessions
                .stop_session_settled(session_id)
                .await
                .map_err(|e| CapabilityError::exec("SessionError", e))?;
        }
        Ok(json!({ "stopped": true, "sessionId": session_id }))
    }
}

struct SessionsSetModel {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsSetModel {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let session_id = req_str(&args, "sessionId", "sessions/set-model")?;
        authorize(ctx, session_id)?;
        let model = req_str(&args, "model", "sessions/set-model")?;
        let driver = opt_str(&args, "driver");
        let (session, mode) = ctx
            .sessions
            .set_runtime(session_id, driver, model)
            .await
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        Ok(json!({
            "session": session,
            "mode": mode,
        }))
    }
}

struct SessionsRemove {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SessionsRemove {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let session_id = req_str(&args, "sessionId", "sessions/remove")?;
        ctx.sessions
            .remove_session_as(RemovalCaller::Capability(&ctx.session_id), session_id)
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        Ok(json!({ "removed": true, "sessionId": session_id }))
    }
}

struct SkillsList {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SkillsList {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, _args: Value) -> Result<Value, CapabilityError> {
        let skills = ctx
            .sessions
            .session_enabled_skills(&ctx.session_id, &ctx.cwd)
            .map_err(|e| CapabilityError::exec("SkillError", e))?;
        Ok(Value::Array(
            skills
                .into_iter()
                .map(|skill| {
                    json!({
                        "name": skill.name,
                        "description": skill.description,
                        "origin": skill.origin.label(),
                        "digest": skill.digest,
                    })
                })
                .collect(),
        ))
    }
}

struct SkillsRead {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for SkillsRead {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let name = req_str(&args, "name", "skills/read")?;
        let skill = ctx
            .sessions
            .read_session_skill(&ctx.session_id, &ctx.cwd, name)
            .map_err(|e| CapabilityError::exec("SkillError", e))?;
        Ok(json!({
            "name": skill.name,
            "description": skill.description,
            "origin": skill.origin.label(),
            "digest": skill.digest,
            "path": skill.path,
            "markdown": skill.markdown,
        }))
    }
}

struct DaemonRestart(CapabilityMeta);

#[async_trait]
impl Capability for DaemonRestart {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "camelCase", deny_unknown_fields)]
        struct Args {
            reason: Option<String>,
            drain_timeout: Option<u64>,
        }
        let args: Args = serde_json::from_value(args)
            .map_err(|e| CapabilityError::invalid_args("daemon/restart", e.to_string()))?;
        let (already_scheduled, active_turns) = ctx
            .sessions
            .request_restart(&ctx.session_id, args.reason.as_deref(), args.drain_timeout)
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        Ok(json!({"alreadyScheduled":already_scheduled,"activeTurns":active_turns}))
    }
}

struct ClientSignal(CapabilityMeta);

#[async_trait]
impl Capability for ClientSignal {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            target: String,
            kind: String,
            reason: Option<String>,
        }
        let args: Args = serde_json::from_value(args)
            .map_err(|e| CapabilityError::invalid_args("client/signal", e.to_string()))?;
        ctx.sessions
            .client_signal(
                &ctx.session_id,
                &args.target,
                &args.kind,
                args.reason.as_deref(),
            )
            .map_err(|e| CapabilityError::exec("SessionError", e))?;
        Ok(json!({"target":args.target,"kind":args.kind}))
    }
}

fn session_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "driver", "cwd", "role", "status"],
        "properties": {
            "id": { "type": "string" },
            "driver": { "type": "string" },
            "cwd": { "type": "string" },
            "model": { "type": "string" },
            "availableModels": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["id", "label"],
                    "properties": {
                        "id": { "type": "string" },
                        "label": { "type": "string" },
                        "description": { "type": "string" }
                    }
                }
            },
            "channelId": { "type": "string" },
            "handle": { "type": "string" },
            "parentSessionId": { "type": "string" },
            "role": { "type": "string", "enum": ["peer", "steward"] },
            "status": { "type": "string", "enum": ["starting", "idle", "running", "waiting_permission", "hibernated", "interrupted", "stopped", "error"] },
            "lastError": { "type": "string" },
            "resumeMode": { "type": "string", "enum": ["native", "context_replay"] },
            "interruptedTurnSeq": { "type": "integer" },
            "lastTurnMetrics": {
                "type": "object",
                "required": ["turnSeq", "toolCalls", "toolExecMs", "turnTotalMs"],
                "properties": {
                    "turnSeq": { "type": "integer" },
                    "initMs": { "type": "integer" },
                    "ttftMs": { "type": "integer" },
                    "firstTextMs": { "type": "integer" },
                    "toolCalls": { "type": "integer" },
                    "toolExecMs": { "type": "integer" },
                    "turnTotalMs": { "type": "integer" }
                }
            },
            "contextUsage": {
                "type": "object",
                "required": ["usedTokens", "contextWindow", "source", "updatedAtMs"],
                "properties": {
                    "usedTokens": { "type": "integer" },
                    "contextWindow": { "type": "integer" },
                    "source": { "type": "string", "enum": ["exact", "estimated"] },
                    "updatedAtMs": { "type": "integer" },
                    "turnSeq": { "type": "integer" },
                    "model": { "type": "string" }
                }
            }
        }
    })
}

fn permission_request_schema() -> Value {
    json!({
        "type": "object",
        "required": ["requestId", "sessionId", "title", "options"],
        "properties": {
            "requestId": { "type": "string" },
            "requestedAtMs": { "type": "integer" },
            "sessionId": { "type": "string" },
            "handle": { "type": "string" },
            "title": { "type": "string" },
            "detail": { "type": "string" },
            "options": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["optionId", "label"],
                    "properties": {
                        "optionId": { "type": "string" },
                        "label": { "type": "string" },
                        "kind": { "type": "string" }
                    }
                }
            }
        }
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(DaemonRestart(CapabilityMeta {
        tool_name: "__cant_daemon_restart".into(),
        api_path: vec!["daemon".into(), "restart".into()],
        description: "Steward only. Schedule a daemon restart after this turn; drain admitted work for up to 30 seconds by default (clamped to 1–120). Returns alreadyScheduled and activeTurns immediately.".into(),
        params_schema: json!({"type":"object", "additionalProperties":false, "properties":{
            "reason":{"type":"string"}, "drainTimeout":{"type":"integer", "minimum":0}
        }}),
        result_schema: json!({
            "type": "object",
            "required": ["alreadyScheduled", "activeTurns"],
            "properties": {
                "alreadyScheduled": { "type": "boolean" },
                "activeTurns": { "type": "integer" }
            }
        }),
        argument_mode: ArgumentMode::Single,
        language_hints: steel_hints(&[], &[]),
    })));
    catalog.register(Arc::new(ClientSignal(CapabilityMeta {
        tool_name: "__cant_client_signal".into(),
        api_path: vec!["client".into(), "signal".into()],
        description: "Steward only. Broadcast a best-effort signal to connected clients. Target and kind are lowercase slugs (1–32 characters); clients decide whether to act.".into(),
        params_schema: json!({"type":"object", "additionalProperties":false, "required":["target","kind"], "properties":{
            "target":{"type":"string"}, "kind":{"type":"string"}, "reason":{"type":"string"}
        }}),
        result_schema: json!({
            "type": "object",
            "required": ["target", "kind"],
            "properties": {
                "target": { "type": "string" },
                "kind": { "type": "string" }
            }
        }),
        argument_mode: ArgumentMode::Single,
        language_hints: steel_hints(&["target", "kind"], &[]),
    })));

    catalog.register(Arc::new(SessionsStart {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_start".into(),
            api_path: vec!["sessions".into(), "start".into()],
            description: "Start a durable interactive agent protocol session (driver 'agy', 'pi', or 'codex'), optionally bound to a channel.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["driver", "cwd"],
                "properties": {
                    "driver": { "type": "string", "description": "Interactive protocol driver ('agy', 'pi', or 'codex')." },
                    "workspace":{"type":"object","properties":{"baseRef":{"type":"string"},"task":{"type":"string"}},"additionalProperties":false},
                    "cwd": { "type": "string", "description": "Working directory for the session." },
                    "model": { "type": "string", "description": "Optional model override." },
                    "channel": { "type": "string", "description": "Optional channel ID or #room name to bind this session to (omit for headless worker)." },
                    "handle": { "type": "string", "description": "Optional peer handle." },
                    "systemPrompt": { "type": "string", "description": "Optional persona or task instructions prepended to the session." },
                    "role": { "type": "string", "description": "Optional role ('peer' or 'steward')." }
                }
            }),
            result_schema: session_summary_schema(),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["driver", "cwd"], &[("systemPrompt", "system-prompt")]),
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
            result_schema: json!({
                "type": "object",
                "required": ["sessions", "pendingPermissions"],
                "properties": {
                    "sessions": { "type": "array", "items": session_summary_schema() },
                    "pendingPermissions": { "type": "array", "items": permission_request_schema() }
                }
            }),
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
            result_schema: json!({
                "oneOf": [session_summary_schema(), crate::comms::capabilities::peer_summary_schema()]
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["handle"], &[("sessionId", "session-id")]),
        },
    }));

    catalog.register(Arc::new(SessionsPrompt {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_prompt".into(),
            api_path: vec!["sessions".into(), "prompt".into()],
            description: "Send a prompt to an interactive session (e.g. steering a headless child worker).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["sessionId", "prompt"],
                "properties": {
                    "sessionId": { "type": "string", "description": "Target session ID." },
                    "prompt": { "type": "string", "description": "Prompt text to queue on the target session." }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["queued", "sessionId"],
                "properties": {
                    "queued": { "type": "boolean" },
                    "sessionId": { "type": "string" }
                }
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["sessionId", "prompt"], &[("sessionId", "session-id")]),
        },
    }));

    catalog.register(Arc::new(SessionsResume {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_resume".into(),
            api_path: vec!["sessions".into(), "resume".into()],
            description: "Resume a detached or interrupted child session owned by the caller (optionally retrying its interrupted turn).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["sessionId"],
                "properties": {
                    "sessionId": { "type": "string", "description": "Child session ID to resume." },
                    "retry": { "type": "boolean", "description": "Retry the interrupted turn instead of resuming idle (default false)." }
                }
            }),
            result_schema: session_summary_schema(),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["sessionId"], &[("sessionId", "session-id")]),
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
            result_schema: json!({
                "type": "object",
                "required": ["stopped", "sessionId"],
                "properties": {
                    "stopped": { "type": "boolean" },
                    "sessionId": { "type": "string" }
                }
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["sessionId"], &[("sessionId", "session-id")]),
        },
    }));

    catalog.register(Arc::new(SessionsSetModel {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_set_model".into(),
            api_path: vec!["sessions".into(), "setModel".into()],
            description: "Switch an interactive session's model (in-place on live agy, resumed on live pi/codex, or deferred on wake when detached).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["sessionId", "model"],
                "properties": {
                    "sessionId": { "type": "string", "description": "Session ID whose model/harness to switch." },
                    "driver": { "type": "string", "description": "Optional target harness driver (agy, pi, codex) for cross-harness handoff." },
                    "model": { "type": "string", "description": "Target model identifier." }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["session", "mode"],
                "properties": {
                    "session": session_summary_schema(),
                    "mode": { "type": "string", "enum": ["in_place", "resumed", "deferred_on_wake", "handoff"] }
                }
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["sessionId", "model"], &[("sessionId", "session-id")]),
        },
    }));

    catalog.register(Arc::new(SessionsRemove {
        meta: CapabilityMeta {
            tool_name: "__cant_sessions_remove".into(),
            api_path: vec!["sessions".into(), "remove".into()],
            description: "Permanently remove a session, stopping it if live. Requires self, parent, the bound room's current steward, or a local operator."
                .into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["sessionId"],
                "properties": {
                    "sessionId": { "type": "string", "description": "Session ID to remove." }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["removed", "sessionId"],
                "properties": {
                    "removed": { "type": "boolean" },
                    "sessionId": { "type": "string" }
                }
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["sessionId"], &[("sessionId", "session-id")]),
        },
    }));

    catalog.register(Arc::new(SkillsList {
        meta: CapabilityMeta {
            tool_name: "__cant_skills_list".into(),
            api_path: vec!["skills".into(), "list".into()],
            description: "List effective enabled skills authorized for the current session (name, description, origin, digest).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
            result_schema: json!({
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["name", "origin", "digest"],
                    "properties": {
                        "name": { "type": "string" },
                        "description": { "type": ["string", "null"] },
                        "origin": { "type": "string" },
                        "digest": { "type": "string" }
                    }
                }
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: Map::new(),
        },
    }));

    catalog.register(Arc::new(SkillsRead {
        meta: CapabilityMeta {
            tool_name: "__cant_skills_read".into(),
            api_path: vec!["skills".into(), "read".into()],
            description: "Read the validated SKILL.md markdown body for an effective enabled skill authorized for the current session.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["name"],
                "properties": {
                    "name": { "type": "string", "description": "Skill name from (skills/list)." }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["name", "origin", "digest", "markdown"],
                "properties": {
                    "name": { "type": "string" },
                    "description": { "type": ["string", "null"] },
                    "origin": { "type": "string" },
                    "digest": { "type": "string" },
                    "path": { "type": ["string", "null"] },
                    "markdown": { "type": "string" }
                }
            }),
            argument_mode: ArgumentMode::Single,
            language_hints: steel_hints(&["name"], &[]),
        },
    }));
}
