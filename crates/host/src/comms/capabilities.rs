//! REPL capabilities for `peers/*` and `channels/*`.

use super::{
    workspaces::Target, OpenChannelOpts, OpenMode, DEFAULT_WAIT_TIMEOUT_SECS, MAX_WAIT_TIMEOUT_SECS,
};
use crate::capability::{
    opt_str, req_str, Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError,
    CapabilityMeta,
};
use async_trait::async_trait;
use cant_protocol::daemon::{ChannelVisibility, ChannelWorkspace, ChannelWorkspaceInput};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

fn opt_str_list(
    args: &Value,
    key: &str,
    tool: &str,
) -> Result<Option<Vec<String>>, CapabilityError> {
    let Some(val) = args.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    let arr = val.as_array().ok_or_else(|| {
        CapabilityError::invalid_args(tool, format!("'{key}' must be an array of strings."))
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or_else(|| {
            CapabilityError::invalid_args(tool, format!("'{key}' entries must be strings."))
        })?;
        out.push(s.to_string());
    }
    Ok(Some(out))
}

struct PeersList {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for PeersList {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let query = opt_str(&args, "query");
        let tag = opt_str(&args, "tag");
        let include_stale = args.get("all").and_then(Value::as_bool).unwrap_or(false);
        let peers = ctx
            .comms
            .visible_peers(Some(&ctx.session_id), query, tag, include_stale);
        serde_json::to_value(peers).map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct PeersMe {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for PeersMe {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, _args: Value) -> Result<Value, CapabilityError> {
        let me = ctx.comms.peer_me(&ctx.session_id, &ctx.cwd);
        serde_json::to_value(me).map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct PeersAnnounce {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for PeersAnnounce {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let name = opt_str(&args, "name");
        let topic = args.get("topic").and_then(Value::as_str);
        let tags = opt_str_list(&args, "tags", "peers/announce")?;
        let updated = ctx
            .comms
            .announce(&ctx.session_id, &ctx.cwd, name, topic, tags)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(updated)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

fn workspaces(val: &Value, tool: &str) -> Result<Vec<ChannelWorkspaceInput>, CapabilityError> {
    let arr = val.as_array().ok_or_else(|| {
        CapabilityError::invalid_args(
            tool,
            "Expected a list of workspace paths or {path, label?} objects.",
        )
    })?;
    arr.iter()
        .map(|item| match item {
            Value::String(path) => Ok(ChannelWorkspaceInput {
                path: path.clone(),
                label: None,
            }),
            Value::Object(_) => serde_json::from_value(item.clone())
                .map_err(|e| CapabilityError::invalid_args(tool, e.to_string())),
            _ => Err(CapabilityError::invalid_args(
                tool,
                "Expected a path or {path, label?} object.",
            )),
        })
        .collect()
}

struct ChannelsOpen {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsOpen {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let mode = match args.get("join") {
            None | Some(Value::Bool(true)) => OpenMode::Join,
            Some(Value::Bool(false)) => {
                if opt_str(&args, "name").is_none()
                    || ["to", "members", "message"]
                        .iter()
                        .any(|key| args.get(key).is_some())
                {
                    return Err(CapabilityError::invalid_args(
                        "channels/open",
                        "Setting `join` to false requires a new named room without `to`, `members` or `message`.",
                    ));
                }
                OpenMode::CreateOnly
            }
            Some(_) => {
                return Err(CapabilityError::invalid_args(
                    "channels/open",
                    "'join' must be a boolean.",
                ))
            }
        };
        let invalid =
            |e: serde_json::Error| CapabilityError::invalid_args("channels/open", e.to_string());
        let visibility = args
            .get("visibility")
            .map(|v| serde_json::from_value::<ChannelVisibility>(v.clone()))
            .transpose()
            .map_err(invalid)?
            .unwrap_or_default();
        let opts = OpenChannelOpts {
            group: args
                .get("group")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
                .map_err(invalid)?,
            to: opt_str(&args, "to").map(ToString::to_string),
            name: opt_str(&args, "name").map(ToString::to_string),
            members: opt_str_list(&args, "members", "channels/open")?.unwrap_or_default(),
            topic: opt_str(&args, "topic").map(ToString::to_string),
            workspaces: args
                .get("workspaces")
                .map(|v| workspaces(v, "channels/open"))
                .transpose()?
                .unwrap_or_default()
                .into_iter()
                .map(|ws| ChannelWorkspace {
                    path: ws.path,
                    label: ws.label,
                    added_by: None,
                })
                .collect(),
            prompts: None,
            message: args
                .get("message")
                .and_then(Value::as_str)
                .map(ToString::to_string),
            ephemeral: args
                .get("ephemeral")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
                .map_err(invalid)?
                .unwrap_or(false),
        };
        if visibility == ChannelVisibility::Private {
            if mode != OpenMode::Join
                || ["to", "members", "message"]
                    .iter()
                    .any(|key| args.get(key).is_some())
            {
                return Err(CapabilityError::invalid_args(
                    "channels/open",
                    "A private room must join its creator without `to`, `members` or `message`.",
                ));
            }
            let owner = ctx.comms.peer_me(&ctx.session_id, &ctx.cwd);
            let channel = ctx
                .comms
                .create_private_room(
                    &ctx.session_id,
                    &owner.handle,
                    &ctx.cwd,
                    super::PrivateRoomOpts {
                        name: opts.name,
                        group: opts.group,
                        workspaces: Some(opts.workspaces),
                        topic: opts.topic,
                        ephemeral: opts.ephemeral,
                        ..Default::default()
                    },
                )
                .map_err(|e| CapabilityError::exec("CommsError", e))?;
            return Ok(json!({"channel": channel}));
        }
        let posting = opts.message.is_some();
        let open = |recipients: crate::sessions::Recipients<'_>| {
            ctx.comms.open_channel_with_mode(
                &ctx.session_id,
                &ctx.cwd,
                opts,
                mode,
                None,
                recipients,
            )
        };
        let res = if posting {
            ctx.sessions.publish(open)
        } else {
            open(Default::default())
        }
        .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(res).map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsUpdate {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsUpdate {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let mut update: super::ChannelUpdate = serde_json::from_value(args)
            .map_err(|e| CapabilityError::invalid_args("channels/update", e.to_string()))?;
        if matches!(&update.group, Some(Some(name)) if name.is_empty()) {
            update.group = Some(None);
        }
        let updated = ctx
            .sessions
            .update_channel(Some(ctx.session_id.clone()), update)
            .await
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(updated)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsAddWorkspace {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsAddWorkspace {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let channel = req_str(&args, "channel", "channels/add-workspace")?;
        let path = req_str(&args, "path", "channels/add-workspace")?;
        let label = opt_str(&args, "label").map(ToString::to_string);
        let updated = ctx
            .sessions
            .add_workspace(Some(&ctx.session_id), channel, path, label)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(updated)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsRemoveWorkspace {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsRemoveWorkspace {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let channel = req_str(&args, "channel", "channels/remove-workspace")?;
        let path = req_str(&args, "path", "channels/remove-workspace")?;
        let updated = ctx
            .sessions
            .remove_workspace(Some(&ctx.session_id), channel, path)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(updated)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsSetWorkspaces {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsSetWorkspaces {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let tool = "channels/set-workspaces";
        let channel = req_str(&args, "channel", tool)?;
        let mounts = workspaces(&args["workspaces"], tool)?;
        let expected = args
            .get("expectedRev")
            .map(|v| {
                v.as_u64().ok_or_else(|| {
                    CapabilityError::invalid_args(tool, "Expected a nonnegative revision.")
                })
            })
            .transpose()?;
        let target = if channel.starts_with('#') {
            Target::Reference(channel)
        } else {
            Target::Id(channel)
        };
        let updated = ctx
            .sessions
            .replace_workspaces(Some(&ctx.session_id), target, mounts, expected)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        Ok(json!(updated))
    }
}

struct ChannelsArchive {
    meta: CapabilityMeta,
    archived: bool,
}
#[async_trait]
impl Capability for ChannelsArchive {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let channel = req_str(&args, "channel", &self.meta.tool_name)?;
        let updated = ctx
            .sessions
            .archive_channel(Some(&ctx.session_id), channel, self.archived)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        Ok(json!(updated))
    }
}

struct ChannelsList {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsList {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let all = args.get("all").and_then(Value::as_bool).unwrap_or(false);
        let channels = ctx.comms.list_channels(Some(&ctx.session_id), all);
        serde_json::to_value(channels)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsJoin {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsJoin {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let ch = req_str(&args, "channel", "channels/join")?;
        let summary = ctx
            .comms
            .join_channel(&ctx.session_id, &ctx.cwd, ch)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(summary)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsLeave {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsLeave {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let ch = req_str(&args, "channel", "channels/leave")?;
        let _gate = ctx
            .sessions
            .admit()
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        let summary = ctx
            .comms
            .leave_channel(&ctx.session_id, ch)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(summary)
            .map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsSend {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsSend {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let ch = req_str(&args, "channel", "channels/send")?;
        let body = req_str(&args, "body", "channels/send")?;
        let res = ctx
            .sessions
            .publish(|recipients| {
                ctx.comms.send_to_channel(
                    &ctx.session_id,
                    &ctx.cwd,
                    ch,
                    body.to_string(),
                    super::PostMode::Peer,
                    recipients,
                )
            })
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(res).map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsRead {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsRead {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let ch = req_str(&args, "channel", "channels/read")?;
        let unread = args.get("unread").and_then(Value::as_bool).unwrap_or(true);
        let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(50) as usize;
        let (channel, messages) = ctx
            .comms
            .read_channel(Some(&ctx.session_id), ch, unread, limit)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        Ok(json!({ "channel": channel, "messages": messages }))
    }
}

struct ChannelsWait {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsWait {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let ch = opt_str(&args, "channel");
        let secs = args
            .get("timeout")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_WAIT_TIMEOUT_SECS)
            .clamp(1, MAX_WAIT_TIMEOUT_SECS);
        let res = ctx
            .comms
            .wait_for_messages(&ctx.session_id, &ctx.cwd, ch, Duration::from_secs(secs))
            .await
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(res).map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

struct ChannelsClose {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for ChannelsClose {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let ch = req_str(&args, "channel", "channels/close")?;
        let summary = opt_str(&args, "summary").map(ToString::to_string);
        let closed = ctx
            .comms
            .close_channel(&ctx.session_id, ch, summary)
            .map_err(|e| CapabilityError::exec("CommsError", e))?;
        serde_json::to_value(closed).map_err(|e| CapabilityError::exec("CommsError", e.to_string()))
    }
}

pub(crate) fn peer_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "handle", "cwd", "harness", "reachability", "lastSeenMs", "stale"],
        "properties": {
            "id": { "type": "string" },
            "handle": { "type": "string" },
            "cwd": { "type": "string" },
            "harness": { "type": "string", "enum": ["pi", "antigravity", "codex", "cli", "worker", "unknown"] },
            "topic": { "type": "string" },
            "tags": { "type": "array", "items": { "type": "string" } },
            "parent": { "type": "string" },
            "reachability": { "type": "string", "enum": ["push", "listening", "active", "idle"] },
            "lastSeenMs": { "type": "integer" },
            "stale": { "type": "boolean" }
        }
    })
}

fn channel_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "kind", "visibility", "lastActivityMs", "closed", "members", "memberIds", "messageCount", "unread", "workspacesRev", "hub", "pinned"],
        "properties": {
            "id": { "type": "string" },
            "kind": { "type": "string", "enum": ["direct", "room"] },
            "visibility": { "type": "string", "enum": ["public", "private"] },
            "lastActivityMs": { "type": "integer" },
            "name": { "type": "string" },
            "topic": { "type": "string" },
            "closed": { "type": "boolean" },
            "summary": { "type": "string" },
            "members": { "type": "array", "items": { "type": "string" } },
            "memberIds": { "type": "array", "items": { "type": "string" } },
            "messageCount": { "type": "integer" },
            "unread": { "type": "integer" },
            "workspaces": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["path"],
                    "properties": {
                        "path": { "type": "string" },
                        "label": { "type": "string" },
                        "addedBy": { "type": "string" }
                    }
                }
            },
            "workspacesRev": { "type": "integer" },
            "replRouteEpoch": { "type": "string" },
            "group": { "type": "string" },
            "hub": { "type": "boolean" },
            "prompts": {
                "type": "object",
                "properties": {
                    "common": { "type": "string" },
                    "steward": { "type": "string" },
                    "peer": { "type": "string" }
                }
            },
            "pinned": { "type": "boolean" },
            "archivedAt": { "type": "integer" },
            "ephemeral": { "type": "boolean" },
            "expiresAtMs": { "type": "integer" }
        }
    })
}

fn channel_message_schema() -> Value {
    json!({
        "type": "object",
        "required": ["seq", "channelId", "from", "fromHandle", "body", "timestampMs"],
        "properties": {
            "seq": { "type": "integer" },
            "channelId": { "type": "string" },
            "from": { "type": "string" },
            "fromHandle": { "type": "string" },
            "body": { "type": "string" },
            "timestampMs": { "type": "integer" },
            "origin": {
                "type": "object",
                "required": ["channelId", "isHub"],
                "properties": {
                    "channelId": { "type": "string" },
                    "channelName": { "type": "string" },
                    "isHub": { "type": "boolean" }
                }
            },
            "history": {
                "type": "object",
                "required": ["importId", "role", "timestampKnown"],
                "properties": {
                    "importId": { "type": "string" },
                    "role": { "type": "string", "enum": ["user", "assistant"] },
                    "timestampKnown": { "type": "boolean" }
                }
            },
            "replyPosition": {
                "type": "object",
                "required": ["afterSeq", "ordinal"],
                "properties": {
                    "afterSeq": { "type": "integer" },
                    "ordinal": { "type": "integer" }
                }
            }
        }
    })
}

fn delivery_report_schema() -> Value {
    json!({
        "type": "object",
        "required": ["peer", "handle", "transport", "delivery", "status"],
        "properties": {
            "peer": { "type": "string" },
            "handle": { "type": "string" },
            "transport": { "type": "string", "enum": ["push", "listening", "active", "idle"] },
            "delivery": { "type": "object" },
            "status": { "type": "string", "enum": ["pushed", "woken", "queued", "persisted", "enqueued", "notAddressed", "deferred", "failed"] }
        }
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(PeersList {
        meta: CapabilityMeta {
            tool_name: "__cant_peers_list".into(),
            api_path: vec!["peers".into(), "list".into()],
            description: "List active local agent peers connected to the Cant daemon (handles, cwds, topics, harnesses, reachability).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "query": { "type": "string", "description": "Optional case-insensitive filter across handle, cwd, topic, and tags." },
                    "tag": { "type": "string", "description": "Optional exact tag filter." },
                    "all": { "type": "boolean", "description": "Include stale idle peers (default: false)." }
                }
            }),
            result_schema: json!({ "type": "array", "items": peer_summary_schema() }),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(PeersMe {
        meta: CapabilityMeta {
            tool_name: "__cant_peers_me".into(),
            api_path: vec!["peers".into(), "me".into()],
            description: "Return this session's own peer identity, handle, and reachability."
                .into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {}
            }),
            result_schema: peer_summary_schema(),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(PeersAnnounce {
        meta: CapabilityMeta {
            tool_name: "__cant_peers_announce".into(),
            api_path: vec!["peers".into(), "announce".into()],
            description: "Advertise or update this session's peer handle, current topic, and tags for other agents to discover.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "name": { "type": "string", "description": "Short handle (e.g. 'auth-backend'), unique within each room you belong to." },
                    "topic": { "type": "string", "description": "Short summary of what this agent is working on." },
                    "tags": { "type": "array", "items": { "type": "string" } }
                }
            }),
            result_schema: peer_summary_schema(),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(ChannelsOpen {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_open".into(),
            api_path: vec!["channels".into(), "open".into()],
            description: "Open a direct channel using `to` or named room using `name` with other local agents, optionally sending an initial message. Note: the first active room in a group is auto-elected its hub; to nest a subchannel under an existing room, update the parent room into the group via channels/update first and verify hub is true.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "to": { "type": "string", "description": "Target peer handle, handle@room (e.g. 'steward@#ops'), or session ID for a direct channel." },
                    "name": { "type": "string", "description": "Named room slug (e.g. 'api-contract' or '#api-contract'). Idempotent by default." },
                    "join": { "type": "boolean", "description": "Join as the caller (default true). False creates a new named public room without joining; no to, members or message." },
                    "members": { "type": "array", "items": { "type": "string" }, "description": "Additional peer handles, handle@room refs, or session IDs to invite." },
                    "topic": { "type": "string", "description": "Channel topic/purpose." },
                    "group": { "type": "string", "description": "Initial group for a new room (1–48 characters)." },
                    "visibility": { "type": "string", "enum": ["public", "private"], "description": "Private creates a new room with just you; no join=false, to, members or message." },
                    "workspaces": { "type": "array", "description": "Initial absolute directory paths (strings or {path, label?} objects) for a new room." },
                    "message": { "type": "string", "description": "Optional initial message to send immediately." },
                    "ephemeral": { "type": "boolean", "description": "Create an auto-pruning ephemeral room (default: false)." }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channel"],
                "properties": {
                    "channel": channel_summary_schema(),
                    "message": channel_message_schema(),
                    "deliveries": { "type": "array", "items": delivery_report_schema() }
                }
            }),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(ChannelsUpdate {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_update".into(),
            api_path: vec!["channels".into(), "update".into()],
            description: "Update one or more settings of an open room as its steward, its group's active hub steward (for public non-hub subchannels, excluding visibility/hub/group changes), or a local operator. Set `group` to null or an empty string to clear it. Making a room public exposes its history and Room Env.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel"],
                "properties": {
                    "channel": { "type": "string" },
                    "name": { "type": "string" },
                    "topic": { "type": "string", "description": "Empty string clears the topic." },
                    "group": { "type": ["string", "null"], "description": "Room group (1–48 characters). Empty string or null ungroups." },
                    "visibility": { "type": "string", "enum": ["public", "private"] },
                    "pinned": { "type": "boolean" },
                    "hub": { "type": "boolean", "description": "Promote this active grouped room or transfer hub status to the oldest other active room." },
                    "ephemeral": { "type": "boolean", "description": "Set to false to promote an ephemeral room into a persistent room in-place (persistent rooms cannot be marked ephemeral)." }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel"]),
        },
    }));

    catalog.register(Arc::new(ChannelsList {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_list".into(),
            api_path: vec!["channels".into(), "list".into()],
            description: "List open rooms and channels you belong to (set `all` to true to include closed channels).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "all": { "type": "boolean", "description": "Include closed channels and all direct channels (default: false)." }
                }
            }),
            result_schema: json!({ "type": "array", "items": channel_summary_schema() }),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(ChannelsJoin {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_join".into(),
            api_path: vec!["channels".into(), "join".into()],
            description: "Join an existing open channel by ID or #room name.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel"],
                "properties": {
                    "channel": { "type": "string" }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel"]),
        },
    }));

    catalog.register(Arc::new(ChannelsLeave {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_leave".into(),
            api_path: vec!["channels".into(), "leave".into()],
            description: "Leave a channel by ID or #room name.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel"],
                "properties": {
                    "channel": { "type": "string" }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel"]),
        },
    }));

    catalog.register(Arc::new(ChannelsSend {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_send".into(),
            api_path: vec!["channels".into(), "send".into()],
            description: "Send by channel ID or #room name. For public coordination, target the room; for private messages, use a direct thread. Live public-room stewards can post without joining between top-level persistent public rooms (ungrouped or group hubs) or from a public hub to active public siblings in its own group. These posts show the source room. Reports per-recipient transport (pushed, woken, queued) or managed turn status (persisted, deferred, notAddressed, failed).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel", "body"],
                "properties": {
                    "channel": { "type": "string" },
                    "body": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "message", "deliveries"],
                "properties": {
                    "channelId": { "type": "string" },
                    "message": channel_message_schema(),
                    "deliveries": { "type": "array", "items": delivery_report_schema() }
                }
            }),
            arguments: Arguments::positional(&["channel", "body"]),
        },
    }));

    catalog.register(Arc::new(ChannelsRead {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_read".into(),
            api_path: vec!["channels".into(), "read".into()],
            description: "Read unread messages (`unread` defaults to true) or recent history from a channel, advancing your read cursor.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel"],
                "properties": {
                    "channel": { "type": "string" },
                    "unread": { "type": "boolean", "description": "Only return unread messages since your cursor (default: true)." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500 }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channel", "messages"],
                "properties": {
                    "channel": channel_summary_schema(),
                    "messages": { "type": "array", "items": channel_message_schema() }
                }
            }),
            arguments: Arguments::positional(&["channel"]),
        },
    }));

    catalog.register(Arc::new(ChannelsWait {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_wait".into(),
            api_path: vec!["channels".into(), "wait".into()],
            description: "Wait up to `timeout` seconds (default 30, max 100) for new messages on a specific channel or any joined channel.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "channel": { "type": "string", "description": "Optional channel ID or #room name; omit to wait on any joined channel." },
                    "timeout": { "type": "integer", "minimum": 1, "maximum": 100 }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["timedOut", "messages"],
                "properties": {
                    "timedOut": { "type": "boolean" },
                    "messages": { "type": "array", "items": channel_message_schema() }
                }
            }),
            arguments: Arguments::positional(&["channel"]),
        },
    }));

    for (name, archived) in [("archive", true), ("restore", false)] {
        catalog.register(Arc::new(ChannelsArchive {
            archived,
            meta: CapabilityMeta {
                tool_name: format!("__cant_channels_{name}"),
                api_path: vec!["channels".into(), name.into()],
                description: format!("{name} an open room as a member or local operator."),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["channel"],
                    "properties": { "channel": { "type": "string" } }
                }),
                result_schema: channel_summary_schema(),
                arguments: Arguments::positional(&["channel"]),
            },
        }));
    }
    catalog.register(Arc::new(ChannelsSetWorkspaces {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_set_workspaces".into(),
            api_path: vec!["channels".into(), "setWorkspaces".into()],
            description: "Atomically replace ordered mounts by room ID or #name with a list of absolute directory paths or {path, label?} objects. Pass an empty list to detach all; guard against stale edits with `expectedRev` set to the latest workspacesRev.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel", "workspaces"],
                "properties": {
                    "channel": { "type": "string" },
                    "workspaces": { "type": "array" },
                    "expectedRev": { "type": "integer", "minimum": 0 }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel", "workspaces"]),
        },
    }));

    catalog.register(Arc::new(ChannelsAddWorkspace {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_add_workspace".into(),
            api_path: vec!["channels".into(), "addWorkspace".into()],
            description: "Mount an existing absolute directory in an open room (deduplicated by canonical path).".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel", "path"],
                "properties": {
                    "channel": { "type": "string" },
                    "path": { "type": "string" },
                    "label": { "type": "string" }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel", "path"]),
        },
    }));

    catalog.register(Arc::new(ChannelsRemoveWorkspace {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_remove_workspace".into(),
            api_path: vec!["channels".into(), "removeWorkspace".into()],
            description:
                "Remove a mounted directory from an open room after reconciling its pooled slots."
                    .into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel", "path"],
                "properties": {
                    "channel": { "type": "string" },
                    "path": { "type": "string" }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel", "path"]),
        },
    }));

    catalog.register(Arc::new(ChannelsClose {
        meta: CapabilityMeta {
            tool_name: "__cant_channels_close".into(),
            api_path: vec!["channels".into(), "close".into()],
            description: "Close a channel with an optional summary once coordination is complete."
                .into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["channel"],
                "properties": {
                    "channel": { "type": "string" },
                    "summary": { "type": "string" }
                }
            }),
            result_schema: channel_summary_schema(),
            arguments: Arguments::positional(&["channel"]),
        },
    }));
}
