//! Guest capabilities for shared room environments (`room/*`).

use super::env::{CasExpectation, RoomGetOutcome, RoomSetOpts, RoomWatchFilter};
use super::{CommsHub, EnvChannel};
use crate::capability::{
    opt_str, req_str, Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError,
    CapabilityMeta,
};
use crate::sessions::DocumentCaller;
use async_trait::async_trait;
use cant_protocol::daemon::{DocumentReply, DocumentRequest, RoomBindingKind, RoomChangeOp};
use serde_json::{json, Value};
use std::sync::Arc;

fn resolve_channel(ctx: &CallContext, args: &Value) -> Option<String> {
    opt_str(args, "channel")
        .map(ToString::to_string)
        .or_else(|| {
            ctx.env
                .get("CANT_ROOM_CHANNEL")
                .map(String::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
        })
        .or_else(|| ctx.sessions.room_channel_for_session(&ctx.session_id))
}

fn opt_u64(args: &Value, key: &str, tool: &str) -> Result<Option<u64>, CapabilityError> {
    let Some(val) = args.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(None);
    }
    val.as_u64().map(Some).ok_or_else(|| {
        CapabilityError::invalid_args(tool, format!("'{key}' must be a non-negative integer."))
    })
}

fn opt_str_list(args: &Value, key: &str, tool: &str) -> Result<Vec<String>, CapabilityError> {
    let Some(val) = args.get(key) else {
        return Ok(Vec::new());
    };
    if val.is_null() {
        return Ok(Vec::new());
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
    Ok(out)
}

fn op_label(op: RoomChangeOp) -> &'static str {
    match op {
        RoomChangeOp::Added => "added",
        RoomChangeOp::Updated => "updated",
        RoomChangeOp::Removed => "removed",
    }
}

fn publish(
    ctx: &CallContext,
    args: &Value,
    tool: &str,
    name: &str,
    kind: RoomBindingKind,
) -> Result<Value, CapabilityError> {
    let opts = RoomSetOpts {
        name: name.into(),
        kind,
        doc: opt_str(args, "doc").map(str::to_string),
        shared: args.get("shared").and_then(Value::as_bool).unwrap_or(false),
        expectation: CasExpectation::from_based_on(opt_u64(args, "basedOn", tool)?),
    };
    let (channel_id, binding, change) = ctx
        .comms
        .try_room_env_set(&ctx.session_id, resolve_channel(ctx, args).as_deref(), opts)
        .map_err(|error| match error {
            super::env::SetError::Conflict(message) if ctx.workspace.language.id == "janet" => {
                CapabilityError::exec("RoomRevisionConflict", message)
            }
            other => CapabilityError::exec("RoomEnvError", other),
        })?;
    Ok(json!({
        "channelId": channel_id,
        "key": binding.key,
        "rev": binding.rev,
        "shape": binding.shape,
        "op": op_label(change.op),
        "diff": change.diff,
    }))
}

fn req_binding_name<'a>(args: &'a Value, tool: &str) -> Result<&'a str, CapabilityError> {
    req_str(args, "name", tool).map_err(|_| {
        let hint = if args.get("key").is_some() {
            " (room/set / room/put takes 'name', whereas room/get takes 'key')"
        } else {
            " (hint: room/set / room/put takes 'name', whereas room/get takes 'key')"
        };
        CapabilityError::invalid_args(tool, format!("missing non-empty 'name'{hint}"))
    })
}

struct RoomSet {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomSet {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let name = req_binding_name(&args, "room/set")?;
        let value = args.get("value").cloned().ok_or_else(|| {
            CapabilityError::invalid_args("room/set", "Missing required argument 'value'.")
        })?;
        publish(
            ctx,
            &args,
            "room/set",
            name,
            RoomBindingKind::Value { value },
        )
    }
}

struct RoomSetFn {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomSetFn {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let name = req_binding_name(&args, "room/set-fn")?;
        let source = req_str(&args, "source", "room/set-fn")?.to_string();
        let params = opt_str_list(&args, "params", "room/set-fn")?;
        publish(
            ctx,
            &args,
            "room/set-fn",
            name,
            RoomBindingKind::Fn {
                language: ctx.workspace.language.id.into(),
                source,
                params,
            },
        )
    }
}

struct RoomGet {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomGet {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let key = req_str(&args, "key", "room/get").map_err(|err| {
            if args.get("name").is_some() {
                CapabilityError::invalid_args(
                    "room/get",
                    "missing non-empty 'key' (room/get takes 'key', whereas room/set / room/put takes 'name')",
                )
            } else {
                err
            }
        })?;
        let meta_only = args.get("meta").and_then(Value::as_bool).unwrap_or(false);
        let default_value = args.as_object().and_then(|m| m.get("default")).cloned();
        let resolved;
        let channel = match args.get("publicOnly") {
            Some(Value::Bool(true)) => {
                EnvChannel::PublicOnly(args.get("channel").and_then(Value::as_str))
            }
            None | Some(Value::Bool(false)) => {
                resolved = resolve_channel(ctx, &args);
                EnvChannel::Resolve(resolved.as_deref())
            }
            _ => {
                return Err(CapabilityError::invalid_args(
                    "room/get",
                    "'publicOnly' must be a boolean.",
                ))
            }
        };

        let (_channel_id, outcome) = ctx
            .comms
            .read_room_env(&ctx.session_id, channel, key, ctx.workspace.language.id)
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        let binding = match outcome {
            RoomGetOutcome::Found(binding) => binding,
            RoomGetOutcome::Missing(msg) => {
                if let Some(default) = default_value {
                    return Ok(default);
                }
                return Err(CapabilityError::exec("RoomEnvError", msg));
            }
        };

        if meta_only {
            return serde_json::to_value(&binding)
                .map_err(|e| CapabilityError::exec("RoomEnvError", e.to_string()));
        }

        match binding.kind {
            RoomBindingKind::Value { value } => Ok(value),
            RoomBindingKind::Fn {
                language,
                source,
                params,
            } => Ok(json!({
                "language": language,
                "kind": "fn",
                "key": binding.key,
                "rev": binding.rev,
                "source": source,
                "params": params,
                "doc": binding.doc,
            })),
        }
    }
}

struct RoomList {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomList {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let owner = opt_str(&args, "owner");
        let channel = resolve_channel(ctx, &args);

        let (channel_id, rev, items) = ctx
            .comms
            .room_env_list(&ctx.session_id, channel.as_deref(), owner)
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        let bindings: Vec<Value> = items
            .into_iter()
            .map(|b| {
                json!({
                    "key": b.key,
                    "kind": b.kind,
                    "ownerHandle": b.owner_handle,
                    "shape": b.shape,
                    "doc": b.doc,
                    "rev": b.rev,
                    "updatedMs": b.updated_ms,
                })
            })
            .collect();

        Ok(json!({
            "channelId": channel_id,
            "rev": rev,
            "bindings": bindings,
        }))
    }
}

enum RoomDocument {
    List(CapabilityMeta),
    Get(CapabilityMeta),
}

#[async_trait]
impl Capability for RoomDocument {
    fn meta(&self) -> &CapabilityMeta {
        match self {
            Self::List(meta) | Self::Get(meta) => meta,
        }
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let request = match self {
            Self::List(_) => DocumentRequest::List,
            Self::Get(_) => {
                let id = args.get("id").and_then(Value::as_str).ok_or_else(|| {
                    CapabilityError::invalid_args("room/document", "Expected a document ID string.")
                })?;
                let revision = opt_u64(&args, "revision", "room/document")?;
                if revision == Some(0) {
                    return Err(CapabilityError::invalid_args(
                        "room/document",
                        "Revisions start at 1.",
                    ));
                }
                DocumentRequest::Get {
                    id: id.into(),
                    revision,
                }
            }
        };
        let channel = resolve_channel(ctx, &args);
        let error = |message: String| CapabilityError::exec("RoomDocumentError", message);
        let channel_id = CommsHub::resolve_env_channel_locked(
            &ctx.comms.inner.lock().unwrap(),
            &ctx.session_id,
            channel.as_deref(),
        )
        .map_err(error)?;
        let caller = DocumentCaller::Member(ctx.session_id.clone());
        match ctx
            .sessions
            .room_document(caller, channel_id, request)
            .await
            .map_err(error)?
        {
            DocumentReply::List { entries } => {
                serde_json::to_value(entries).map_err(|e| error(e.to_string()))
            }
            DocumentReply::Document { value, .. } => Ok(value),
            _ => Err(error("Unexpected room document reply.".into())),
        }
    }
}

struct RoomDel {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomDel {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let key = req_str(&args, "key", "room/del")?;
        let channel = resolve_channel(ctx, &args);

        let (channel_id, change) = ctx
            .sessions
            .room_env_del(&ctx.session_id, channel.as_deref(), key)
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        Ok(json!({
            "channelId": channel_id,
            "key": change.key,
            "rev": change.rev,
            "op": op_label(change.op),
        }))
    }
}

struct RoomHistory {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomHistory {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let limit = args
            .get("limit")
            .and_then(Value::as_u64)
            .map(|n| n as usize)
            .unwrap_or(16);
        let channel = resolve_channel(ctx, &args);

        let (channel_id, rev, changes) = ctx
            .comms
            .room_env_history(&ctx.session_id, channel.as_deref(), limit)
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        Ok(json!({
            "channelId": channel_id,
            "rev": rev,
            "changes": changes,
        }))
    }
}

struct RoomWatch {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomWatch {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let pattern = req_str(&args, "key", "room/watch")?;
        let when_field = opt_str(&args, "whenField").map(str::to_string);
        let equals = args.get("equals").cloned();
        let one_of = match args.get("in") {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) if !items.is_empty() => Some(items.clone()),
            Some(Value::Array(_)) => {
                return Err(CapabilityError::invalid_args(
                    "room/watch",
                    "'in' must be a non-empty list of values.",
                ));
            }
            Some(_) => {
                return Err(CapabilityError::invalid_args(
                    "room/watch",
                    "'in' must be a list of values.",
                ));
            }
        };
        let filter = match (when_field, equals, one_of) {
            (_, Some(_), Some(_)) => {
                return Err(CapabilityError::invalid_args(
                    "room/watch",
                    "Specify either 'equals' or 'in', not both.",
                ));
            }
            (Some(field), Some(value), None) => RoomWatchFilter::FieldEquals { field, value },
            (Some(field), None, Some(values)) => RoomWatchFilter::FieldOneOf { field, values },
            (Some(_), None, None) => {
                return Err(CapabilityError::invalid_args(
                    "room/watch",
                    "'whenField' requires 'equals' or 'in' to specify the target value(s).",
                ));
            }
            (None, Some(value), None) => RoomWatchFilter::Equals { value },
            (None, None, Some(values)) => RoomWatchFilter::OneOf { values },
            (None, None, None) => RoomWatchFilter::AnyChange,
        };
        let once = args.get("once").and_then(Value::as_bool).unwrap_or(false);
        let note = opt_str(&args, "note").map(str::to_string);
        let channel = resolve_channel(ctx, &args);

        let (channel_id, watch) = ctx
            .comms
            .room_env_watch(
                &ctx.session_id,
                channel.as_deref(),
                pattern,
                filter,
                once,
                note,
            )
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        Ok(json!({
            "channelId": channel_id,
            "watchId": watch.id,
            "pattern": watch.pattern.as_str(),
            "filter": watch.filter.describe(),
            "once": watch.once,
            "note": watch.note,
        }))
    }
}

struct RoomUnwatch {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomUnwatch {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let watch_id = req_str(&args, "id", "room/unwatch")?;
        let channel = resolve_channel(ctx, &args);

        let (channel_id, removed) = ctx
            .comms
            .room_env_unwatch(&ctx.session_id, channel.as_deref(), watch_id)
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        Ok(json!({
            "channelId": channel_id,
            "removed": removed,
        }))
    }
}

struct RoomWatches {
    meta: CapabilityMeta,
}
#[async_trait]
impl Capability for RoomWatches {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let channel = resolve_channel(ctx, &args);

        let (channel_id, watches) = ctx
            .comms
            .room_env_watches(&ctx.session_id, channel.as_deref())
            .map_err(|e| CapabilityError::exec("RoomEnvError", e))?;

        let items: Vec<Value> = watches
            .into_iter()
            .map(|w| {
                json!({
                    "watchId": w.id,
                    "watcher": w.watcher_handle,
                    "pattern": w.pattern.as_str(),
                    "filter": w.filter.describe(),
                    "once": w.once,
                    "note": w.note,
                })
            })
            .collect();

        Ok(json!({
            "channelId": channel_id,
            "watches": items,
        }))
    }
}

fn room_mutation_schema() -> Value {
    json!({
        "type": "object",
        "required": ["channelId", "key", "rev", "shape", "op", "diff"],
        "properties": {
            "channelId": { "type": "string" },
            "key": { "type": "string" },
            "rev": { "type": "integer" },
            "shape": { "type": "string" },
            "op": { "type": "string", "enum": ["added", "updated", "removed"] },
            "diff": { "type": ["string", "null"] }
        }
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    catalog.register(Arc::new(RoomSet {
        meta: CapabilityMeta {
            tool_name: "__cant_room_set".into(),
            api_path: vec!["room".into(), "set".into()],
            description: "Publish a JSON value to the room environment using `name` (note: room/get takes `key`). Defaults to <handle>/<name>; set `shared` to true or use 'room/<name>' for shared bindings and `basedOn` for optimistic concurrency.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["name", "value"],
                "properties": {
                    "name": { "type": "string", "description": "Binding name (bare or qualified 'namespace/name'; room/set / room/put takes 'name', whereas room/get takes 'key')." },
                    "value": { "description": "JSON-serializable value to store." },
                    "doc": { "type": "string", "description": "Optional short 1-line description." },
                    "shared": { "type": "boolean", "description": "Publish into the shared 'room/' namespace." },
                    "basedOn": { "type": "integer", "minimum": 0, "description": "Expected current binding revision (0 for new) to guard against stale overwrites." },
                    "channel": { "type": "string", "description": "Optional channel ID or #room name; defaults to your active room." }
                }
            }),
            result_schema: room_mutation_schema(),
            arguments: Arguments::positional(&["name", "value"]),
        },
    }));

    catalog.register(Arc::new(RoomSetFn {
        meta: CapabilityMeta {
            tool_name: "__cant_room_set_fn".into(),
            api_path: vec!["room".into(), "setFn".into()],
            description: "Publish self-contained function source for the active guest. Only that guest can read or run it.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["name", "source"],
                "properties": {
                    "name": { "type": "string" },
                    "source": { "type": "string", "description": "Self-contained lambda expression in the active REPL language." },
                    "params": { "type": "array", "items": { "type": "string" }, "description": "Parameter names for compact manifest display." },
                    "doc": { "type": "string" },
                    "shared": { "type": "boolean" },
                    "basedOn": { "type": "integer", "minimum": 0 },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: room_mutation_schema(),
            arguments: Arguments::positional(&["name", "source"]),
        },
    }));

    catalog.register(Arc::new(RoomGet {
        meta: CapabilityMeta {
            tool_name: "__cant_room_get".into(),
            api_path: vec!["room".into(), "get".into()],
            description: "Read a binding from the room environment and record it in your read-set for stale-read tracking.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["key"],
                "properties": {
                    "key": { "type": "string", "description": "Qualified 'ns/name' or bare 'name' (checks your namespace, then 'room/')." },
                    "default": { "description": "Optional fallback value returned when the binding does not exist (instead of erroring)." },
                    "meta": { "type": "boolean", "description": "Return full binding metadata envelope instead of raw value." },
                    "publicOnly": { "type": "boolean", "description": "Require the exact channel ID of an open, unarchived public room. A default cannot bypass this check." },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({}),
            arguments: Arguments::positional(&["key"]),
        },
    }));

    catalog.register(Arc::new(RoomList {
        meta: CapabilityMeta {
            tool_name: "__cant_room_list".into(),
            api_path: vec!["room".into(), "list".into()],
            description: "List compact manifests (keys, kinds, shapes, revs, docs) of live room environment bindings.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "owner": { "type": "string", "description": "Optional owner handle or namespace filter (e.g. 'room' or 'scout')." },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "rev", "bindings"],
                "properties": {
                    "channelId": { "type": "string" },
                    "rev": { "type": "integer" },
                    "bindings": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["key", "kind", "ownerHandle", "shape", "doc", "rev", "updatedMs"],
                            "properties": {
                                "key": { "type": "string" },
                                "kind": { "type": "string", "enum": ["value", "fn"] },
                                "ownerHandle": { "type": "string" },
                                "shape": { "type": "string" },
                                "doc": { "type": ["string", "null"] },
                                "rev": { "type": "integer" },
                                "updatedMs": { "type": "integer" }
                            }
                        }
                    }
                }
            }),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(RoomDocument::List(CapabilityMeta {
        tool_name: "__cant_room_documents".into(),
        api_path: vec!["room".into(), "documents".into()],
        description: "List the latest metadata for documents explicitly published to a room you belong to. No document contents.".into(),
        params_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "properties": { "channel": { "type": "string" } }
        }),
        result_schema: json!({
            "type": "array",
            "items": {
                "type": "object",
                "required": ["id", "title", "revision", "author", "restored_from"],
                "properties": {
                    "id": { "type": "string" },
                    "title": { "type": "string" },
                    "revision": { "type": "integer" },
                    "author": { "type": ["string", "null"] },
                    "restored_from": { "type": ["integer", "null"] }
                }
            }
        }),
        arguments: Arguments::Inferred,
    })));

    catalog.register(Arc::new(RoomDocument::Get(CapabilityMeta {
        tool_name: "__cant_room_document".into(),
        api_path: vec!["room".into(), "document".into()],
        description: "Read the original value of a published document in a room you belong to. Defaults to the latest revision.".into(),
        params_schema: json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["id"],
            "properties": {
                "id": { "type": "string" },
                "revision": { "type": "integer", "minimum": 1 },
                "channel": { "type": "string" }
            }
        }),
        result_schema: json!({}),
        arguments: Arguments::positional(&["id"]),
    })));

    catalog.register(Arc::new(RoomDel {
        meta: CapabilityMeta {
            tool_name: "__cant_room_del".into(),
            api_path: vec!["room".into(), "del".into()],
            description: "Remove your binding or a shared room/* binding. Room stewards can also remove stopped or missing peers' bindings; human peers can remove any binding.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["key"],
                "properties": {
                    "key": { "type": "string" },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "key", "rev", "op"],
                "properties": {
                    "channelId": { "type": "string" },
                    "key": { "type": "string" },
                    "rev": { "type": "integer" },
                    "op": { "type": "string", "enum": ["added", "updated", "removed"] }
                }
            }),
            arguments: Arguments::positional(&["key"]),
        },
    }));

    catalog.register(Arc::new(RoomHistory {
        meta: CapabilityMeta {
            tool_name: "__cant_room_history".into(),
            api_path: vec!["room".into(), "history".into()],
            description: "Inspect recent structural diffs in the room environment changelog."
                .into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "limit": { "type": "integer", "minimum": 1, "maximum": 128 },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "rev", "changes"],
                "properties": {
                    "channelId": { "type": "string" },
                    "rev": { "type": "integer" },
                    "changes": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["rev", "key", "op", "byHandle", "bySessionId", "shape", "timestampMs"],
                            "properties": {
                                "rev": { "type": "integer" },
                                "key": { "type": "string" },
                                "op": { "type": "string", "enum": ["added", "updated", "removed"] },
                                "byHandle": { "type": "string" },
                                "bySessionId": { "type": "string" },
                                "shape": { "type": "string" },
                                "diff": { "type": "string" },
                                "doc": { "type": "string" },
                                "timestampMs": { "type": "integer" }
                            }
                        }
                    }
                }
            }),
            arguments: Arguments::Inferred,
        },
    }));

    catalog.register(Arc::new(RoomWatch {
        meta: CapabilityMeta {
            tool_name: "__cant_room_watch".into(),
            api_path: vec!["room".into(), "watch".into()],
            description: "Register an opt-in reactive watch on a room binding (exact 'ns/name', 'ns/*', or '*') to wake this session when it changes or matches `equals` / `in` / `whenField`. Managed sessions keep the first once-only match; repeating matches waiting for a turn coalesce to the newest change plus a count.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["key"],
                "properties": {
                    "key": { "type": "string", "description": "Binding key, 'ns/*', or '*'." },
                    "whenField": { "type": "string", "description": "Optional object field name to match against `equals` or `in`." },
                    "equals": { "description": "Optional value that the binding (or `whenField`) must equal to trigger." },
                    "in": { "type": "array", "description": "Optional non-empty list of values; triggers when the binding (or `whenField`) matches any element." },
                    "once": { "type": "boolean", "description": "Auto-remove watch after it triggers once." },
                    "note": { "type": "string", "description": "Optional context included when this watch wakes you." },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "watchId", "pattern", "filter", "once", "note"],
                "properties": {
                    "channelId": { "type": "string" },
                    "watchId": { "type": "string" },
                    "pattern": { "type": "string" },
                    "filter": { "type": "string" },
                    "once": { "type": "boolean" },
                    "note": { "type": ["string", "null"] }
                }
            }),
            arguments: Arguments::positional(&["key"]),
        },
    }));

    catalog.register(Arc::new(RoomUnwatch {
        meta: CapabilityMeta {
            tool_name: "__cant_room_unwatch".into(),
            api_path: vec!["room".into(), "unwatch".into()],
            description: "Remove a previously registered room watch by ID (or '*' to clear all your watches in the room), including pending matches not yet claimed.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "removed"],
                "properties": {
                    "channelId": { "type": "string" },
                    "removed": { "type": "integer" }
                }
            }),
            arguments: Arguments::positional(&["id"]),
        },
    }));

    catalog.register(Arc::new(RoomWatches {
        meta: CapabilityMeta {
            tool_name: "__cant_room_watches".into(),
            api_path: vec!["room".into(), "watches".into()],
            description: "List active reactive watches in the room environment.".into(),
            params_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "channel": { "type": "string" }
                }
            }),
            result_schema: json!({
                "type": "object",
                "required": ["channelId", "watches"],
                "properties": {
                    "channelId": { "type": "string" },
                    "watches": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["watchId", "watcher", "pattern", "filter", "once", "note"],
                            "properties": {
                                "watchId": { "type": "string" },
                                "watcher": { "type": "string" },
                                "pattern": { "type": "string" },
                                "filter": { "type": "string" },
                                "once": { "type": "boolean" },
                                "note": { "type": ["string", "null"] }
                            }
                        }
                    }
                }
            }),
            arguments: Arguments::Inferred,
        },
    }));
}
