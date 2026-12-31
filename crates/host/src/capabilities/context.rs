//! REPL `ctx/*` capabilities for append-only durable frames, observation-masked slicing,
//! immutable checkpoints, deferred rotation, and checkpoint-seeded branching.

use crate::capability::{
    Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use crate::comms::SessionAdmission;
use crate::sessions::StartSessionOpts;
use crate::store::context::{
    CheckpointFrameRef, CheckpointTrigger, ContextCheckpoint, ContextFrame,
    CreateCheckpointRequest, FrameKind, SliceOptions,
};
use crate::store::StateStore;
use async_trait::async_trait;
use cant_protocol::daemon::AgentRole;
use serde_json::{json, Value};
use std::sync::Arc;

/// Default and hard cap per `(ctx/frame id)` body chunk so responses stay safely inside
/// the runner protocol payload budget; callers can page via `:offset` / `:limit`.
const MAX_FRAME_FETCH_BYTES: usize = 64 * 1024;
/// Strict ceiling on final JSON-encoded capability reply bytes (1920 KiB, leaving 128 KiB
/// headroom under the 2 MiB runner wire frame limit for the JSON-RPC envelope).
const MAX_CAPABILITY_JSON_BYTES: usize = 1_920 * 1024;

fn enforce_runner_json_budget(cap: &str, value: &Value) -> Result<(), CapabilityError> {
    let encoded = serde_json::to_vec(value)
        .map_err(|e| CapabilityError::exec("ContextError", e.to_string()))?;
    if encoded.len() > MAX_CAPABILITY_JSON_BYTES {
        return Err(CapabilityError::exec(
            "ResponseTooLarge",
            format!(
                "{cap} encoded JSON reply ({} bytes) exceeds the {MAX_CAPABILITY_JSON_BYTES}-byte runner payload limit; reduce the result or token limit, or page using `offset`.",
                encoded.len()
            ),
        ));
    }
    Ok(())
}

fn caller_session_id(ctx: &CallContext) -> String {
    ctx.sessions
        .resolve_live_codex_session(&ctx.session_id)
        .unwrap_or_else(|| ctx.session_id.clone())
}

fn require_store(ctx: &CallContext) -> Result<Arc<StateStore>, CapabilityError> {
    ctx.sessions
        .store()
        .cloned()
        .ok_or_else(|| CapabilityError::exec("ContextError", "Durable context store unavailable."))
}

async fn run_store<T: Send + 'static>(
    store: Arc<StateStore>,
    f: impl FnOnce(Arc<StateStore>) -> Result<T, String> + Send + 'static,
) -> Result<T, CapabilityError> {
    tokio::task::spawn_blocking(move || f(store))
        .await
        .map_err(|e| {
            CapabilityError::exec("ContextError", format!("context store task failed: {e}"))
        })?
        .map_err(|e| CapabilityError::exec("ContextError", e))
}

fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn req_str<'a>(args: &'a Value, key: &str, cap: &str) -> Result<&'a str, CapabilityError> {
    opt_str(args, key)
        .ok_or_else(|| CapabilityError::invalid_args(cap, format!("missing non-empty '{key}'")))
}

fn opt_usize(args: &Value, key: &str, cap: &str) -> Result<Option<usize>, CapabilityError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .map(Some)
            .ok_or_else(|| {
                CapabilityError::invalid_args(
                    cap,
                    format!("'{key}' must be a non-negative integer"),
                )
            }),
    }
}

fn opt_bool(args: &Value, key: &str, cap: &str) -> Result<Option<bool>, CapabilityError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_bool().map(Some).ok_or_else(|| {
            CapabilityError::invalid_args(cap, format!("'{key}' must be a boolean"))
        }),
    }
}

fn parse_string_list(
    args: &Value,
    key: &str,
    cap: &str,
) -> Result<Option<Vec<String>>, CapabilityError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        CapabilityError::invalid_args(
                            cap,
                            format!("'{key}' items must be non-empty strings"),
                        )
                    })?;
                out.push(s.to_owned());
            }
            Ok(Some(out))
        }
        Some(_) => Err(CapabilityError::invalid_args(
            cap,
            format!("'{key}' must be a list of strings"),
        )),
    }
}

fn can_read_frame(caller_sid: &str, frame: &ContextFrame) -> bool {
    frame.meta.session_id == caller_sid
}

fn can_read_checkpoint(caller_sid: &str, cp: &ContextCheckpoint) -> bool {
    cp.session_id == caller_sid
}

fn slice_utf8_window(
    body: &str,
    offset: usize,
    limit: usize,
) -> Result<(&str, usize, usize, bool), CapabilityError> {
    let total = body.len();
    if offset >= total {
        return Ok(("", total, total, false));
    }
    let mut start = offset;
    while start < total && !body.is_char_boundary(start) {
        start += 1;
    }
    if start >= total {
        return Ok(("", total, total, false));
    }
    if let Some(ch) = body[start..].chars().next() {
        if limit < ch.len_utf8() {
            return Err(CapabilityError::invalid_args(
                "ctx/frame",
                format!(
                    "'limit' ({limit}) is smaller than the {}-byte UTF-8 character at byte offset {start}",
                    ch.len_utf8()
                ),
            ));
        }
    }
    let mut end = start.saturating_add(limit).min(total);
    while end > start && !body.is_char_boundary(end) {
        end -= 1;
    }
    Ok((&body[start..end], start, end, end < total))
}

#[derive(Clone, Copy)]
enum CtxOp {
    Log,
    Frame,
    Pin,
    Unpin,
    Fold,
    Slice,
    Checkpoint,
    Checkpoints,
    Inspect,
    Branch,
}

struct CtxCapability {
    op: CtxOp,
    meta: CapabilityMeta,
}

#[async_trait]
impl Capability for CtxCapability {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }

    fn delivery_rollback(
        &self,
        ctx: &CallContext,
        result: &Value,
    ) -> Option<crate::capability::DeliveryRollback> {
        if !matches!(self.op, CtxOp::Branch) {
            return None;
        }
        let sid = result["sessionId"].as_str()?.to_owned();
        if !ctx.sessions.pool().is_bound(&sid) {
            return None;
        }
        let sessions = ctx.sessions.clone();
        Some(Box::new(move || {
            let _ = sessions.remove_session(&sid);
        }))
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        match self.op {
            CtxOp::Log => handle_log(ctx, args).await,
            CtxOp::Frame => handle_frame(ctx, args).await,
            CtxOp::Pin => handle_set_pin(ctx, args, true).await,
            CtxOp::Unpin => handle_set_pin(ctx, args, false).await,
            CtxOp::Fold => handle_fold(ctx, args).await,
            CtxOp::Slice => handle_slice(ctx, args).await,
            CtxOp::Checkpoint => handle_checkpoint(ctx, args).await,
            CtxOp::Checkpoints => handle_checkpoints(ctx, args).await,
            CtxOp::Inspect => handle_inspect(ctx, args).await,
            CtxOp::Branch => handle_branch(ctx, args).await,
        }
    }
}

async fn handle_log(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let since = opt_str(&args, "since").map(ToOwned::to_owned);
    let kind = match opt_str(&args, "kind") {
        Some(raw) => Some(FrameKind::parse(raw).ok_or_else(|| {
            CapabilityError::invalid_args(
                "ctx/log",
                format!(
                    "invalid kind '{raw}'; expected user, assistant, repl_eval, receipt, digest, or fold"
                ),
            )
        })?),
        None => None,
    };
    let pinned = opt_bool(&args, "pinned", "ctx/log")?;
    let limit = opt_usize(&args, "limit", "ctx/log")?
        .unwrap_or(50)
        .clamp(1, 500);

    let frames = run_store(store, move |st| {
        st.list_context_frames(&caller_sid, since, kind, pinned, limit)
    })
    .await?;

    let rows: Vec<Value> = frames
        .into_iter()
        .map(|f| {
            json!({
                "id": f.id,
                "kind": f.kind,
                "seq": f.seq,
                "approxTokens": f.approx_tokens,
                "byteLen": f.byte_len,
                "pinned": f.pinned,
                "summary": f.summary,
                "createdAtMs": f.created_at_ms,
            })
        })
        .collect();
    let out = Value::Array(rows);
    enforce_runner_json_budget("ctx/log", &out)?;
    Ok(out)
}

async fn handle_frame(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let id = req_str(&args, "id", "ctx/frame")?.to_owned();
    let offset = opt_usize(&args, "offset", "ctx/frame")?.unwrap_or(0);
    let limit = opt_usize(&args, "limit", "ctx/frame")?
        .unwrap_or(MAX_FRAME_FETCH_BYTES)
        .clamp(1, MAX_FRAME_FETCH_BYTES);

    let id_q = id.clone();
    let frame = run_store(Arc::clone(&store), move |st| st.get_context_frame(&id_q))
        .await?
        .ok_or_else(|| {
            CapabilityError::exec(
                "NotFound",
                format!("Unknown or inaccessible context frame '{id}'."),
            )
        })?;

    if !can_read_frame(&caller_sid, &frame) {
        return Err(CapabilityError::exec(
            "NotFound",
            format!("Unknown or inaccessible context frame '{id}'."),
        ));
    }

    let (chunk, actual_offset, next_offset, truncated) =
        slice_utf8_window(&frame.body, offset, limit)?;
    let out = json!({
        "id": frame.meta.id,
        "kind": frame.meta.kind,
        "seq": frame.meta.seq,
        "summary": frame.meta.summary,
        "body": chunk,
        "approxTokens": frame.meta.approx_tokens,
        "byteLen": frame.meta.byte_len,
        "pinned": frame.meta.pinned,
        "refs": frame.meta.refs,
        "createdAtMs": frame.meta.created_at_ms,
        "offset": actual_offset,
        "nextOffset": next_offset,
        "truncated": truncated,
    });
    enforce_runner_json_budget("ctx/frame", &out)?;
    Ok(out)
}

async fn handle_set_pin(
    ctx: &CallContext,
    args: Value,
    pinned: bool,
) -> Result<Value, CapabilityError> {
    let cap = if pinned { "ctx/pin" } else { "ctx/unpin" };
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let id = req_str(&args, "id", cap)?.to_owned();
    let id_q = id.clone();
    let updated = run_store(store, move |st| {
        st.set_context_frame_pinned(&caller_sid, &id_q, pinned)
    })
    .await?;
    if !updated {
        return Err(CapabilityError::exec(
            "NotFound",
            format!("Unknown or inaccessible context frame '{id}'."),
        ));
    }
    Ok(json!({
        "id": id,
        "pinned": pinned,
    }))
}

async fn handle_fold(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let ids = parse_string_list(&args, "ids", "ctx/fold")?
        .filter(|v| !v.is_empty())
        .ok_or_else(|| CapabilityError::invalid_args("ctx/fold", "missing non-empty 'ids' list"))?;
    let as_text = req_str(&args, "as", "ctx/fold")?.to_owned();
    let channel_id = ctx.sessions.room_channel_for_session(&caller_sid);

    let meta = tokio::task::spawn_blocking(move || {
        store.fold_context_frames(&caller_sid, channel_id, ids, as_text, crate::now_ms())
    })
    .await
    .map_err(|e| CapabilityError::exec("ContextError", format!("context store task failed: {e}")))?
    .map_err(|e| {
        if e.starts_with("Unknown or inaccessible") {
            CapabilityError::exec("NotFound", e)
        } else {
            CapabilityError::exec("ContextError", e)
        }
    })?;

    let folded_ids = meta
        .refs
        .as_ref()
        .and_then(|v| v.get("foldedIds"))
        .cloned()
        .unwrap_or_else(|| json!([]));
    Ok(json!({
        "id": meta.id,
        "kind": meta.kind,
        "seq": meta.seq,
        "foldedIds": folded_ids,
        "approxTokens": meta.approx_tokens,
        "summary": meta.summary,
        "createdAtMs": meta.created_at_ms,
    }))
}

async fn handle_slice(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let cfg = ctx.sessions.context_config_policy().context;
    let since = opt_str(&args, "since").map(ToOwned::to_owned);
    let kinds = match parse_string_list(&args, "kinds", "ctx/slice")? {
        Some(list) => {
            let mut parsed = Vec::with_capacity(list.len());
            for raw in list {
                let k = FrameKind::parse(&raw).ok_or_else(|| {
                    CapabilityError::invalid_args(
                        "ctx/slice",
                        format!("invalid frame kind '{raw}'"),
                    )
                })?;
                parsed.push(k);
            }
            Some(parsed)
        }
        None => None,
    };
    let explicit_ids = parse_string_list(&args, "frames", "ctx/slice")?;
    let recent_full_frames =
        opt_usize(&args, "recent", "ctx/slice")?.unwrap_or(cfg.recent_full_frames);
    let max_seed_tokens = match opt_usize(&args, "maxTokens", "ctx/slice")? {
        Some(0) => {
            return Err(CapabilityError::invalid_args(
                "ctx/slice",
                "'maxTokens' must be at least 1",
            ))
        }
        Some(n) => n,
        None => cfg.max_seed_tokens,
    };
    let offset = opt_usize(&args, "offset", "ctx/slice")?.unwrap_or(0);
    let limit = opt_usize(&args, "limit", "ctx/slice")?
        .unwrap_or(200)
        .clamp(1, 500);
    let (digest_rev, digest_snapshot) = ctx
        .sessions
        .room_channel_for_session(&caller_sid)
        .map(|ch| ctx.comms.room_digest_info(&ch))
        .unwrap_or((None, None));

    let opts = SliceOptions {
        recent_full_frames,
        max_seed_tokens,
        header_label: "slice".into(),
        brief: None,
        prior_brief: None,
        pins: Some(ctx.pins.snapshot()),
        digest_rev,
        digest_snapshot,
        carry_pinned: since.is_none(),
        exclude_turn_seq: None,
    };

    let proj = run_store(store, move |st| {
        st.slice_context_frames(&caller_sid, since, kinds, explicit_ids, opts)
    })
    .await?;

    let total_frames = proj.frames.len();
    let start = offset.min(total_frames);
    let end = start.saturating_add(limit).min(total_frames);
    let out = json!({
        "frames": &proj.frames[start..end],
        "seedText": proj.seed_text,
        "totalApproxTokens": proj.total_approx_tokens,
        "fullCount": proj.full_count,
        "stubCount": proj.stub_count,
        "foldedCount": proj.folded_count,
        "burstFoldedCount": proj.burst_folded_count,
        "digestInlined": proj.digest_inlined,
        "totalFrames": total_frames,
        "offset": start,
        "truncated": end < total_frames,
    });
    enforce_runner_json_budget("ctx/slice", &out)?;
    Ok(out)
}

async fn handle_checkpoint(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let cfg = ctx.sessions.context_config_policy().context;
    let brief = opt_str(&args, "brief").unwrap_or("").to_owned();
    let since_cp_id = opt_str(&args, "since").map(ToOwned::to_owned);
    let recent_full_frames =
        opt_usize(&args, "recent", "ctx/checkpoint")?.unwrap_or(cfg.recent_full_frames);
    let max_seed_tokens = match opt_usize(&args, "maxTokens", "ctx/checkpoint")? {
        Some(0) => {
            return Err(CapabilityError::invalid_args(
                "ctx/checkpoint",
                "'maxTokens' must be at least 1",
            ))
        }
        Some(n) => n,
        None => cfg.max_seed_tokens,
    };
    let rotate = opt_bool(&args, "rotate", "ctx/checkpoint")?.unwrap_or(true);
    if rotate && ctx.sessions.is_strict_import(&caller_sid) {
        return Err(CapabilityError::exec(
            "ContextError",
            "Cannot rotate an imported native session; set `rotate` to false to snapshot without rotating.",
        ));
    }
    let channel_id = ctx.sessions.room_channel_for_session(&caller_sid);
    let parent_cp_id = ctx.sessions.active_checkpoint_for_session(&caller_sid);
    let pins = ctx.pins.snapshot();
    let (digest_rev, digest_snapshot) = channel_id
        .as_deref()
        .map(|ch| ctx.comms.room_digest_info(ch))
        .unwrap_or((None, None));

    let req = CreateCheckpointRequest {
        session_id: caller_sid.clone(),
        channel_id,
        parent_cp_id,
        since_cp_id,
        brief,
        pins,
        digest_rev,
        digest_snapshot,
        brief_source: None,
        recent_full_frames,
        max_seed_tokens,
        trigger: CheckpointTrigger::Manual,
        created_at_ms: crate::now_ms(),
    };
    let cp = run_store(store, move |st| st.create_context_checkpoint(req)).await?;
    let telemetry = cp.telemetry();

    let rotation_scheduled = if rotate {
        ctx.sessions
            .schedule_rotation(&caller_sid, cp.id.clone())
            .map_err(|e| CapabilityError::exec("ContextError", e))?
    } else {
        false
    };
    ctx.sessions
        .record_checkpoint_telemetry(&caller_sid, telemetry, !rotation_scheduled);

    let (full_count, stub_count, folded_count) = cp.counts();
    Ok(json!({
        "id": cp.id,
        "sessionId": cp.session_id,
        "totalApproxTokens": cp.total_approx_tokens,
        "fullCount": full_count,
        "stubCount": stub_count,
        "foldedCount": folded_count,
        "burstFoldedCount": cp.burst_folded_count,
        "pinsCount": cp.pins_count(),
        "digestRev": cp.digest_rev,
        "digestInlined": cp.digest_inlined,
        "briefSource": cp.brief_source,
        "rotationScheduled": rotation_scheduled,
        "trigger": cp.trigger,
    }))
}

async fn handle_checkpoints(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let limit = opt_usize(&args, "limit", "ctx/checkpoints")?
        .unwrap_or(20)
        .clamp(1, 100);
    let list = run_store(store, move |st| {
        st.list_context_checkpoints(&caller_sid, limit)
    })
    .await?;
    let out = serde_json::to_value(list)
        .map_err(|e| CapabilityError::exec("ContextError", e.to_string()))?;
    enforce_runner_json_budget("ctx/checkpoints", &out)?;
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InspectOrder {
    PinnedFirst,
    Recent,
    Chronological,
}

impl InspectOrder {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "pinned_first" => Some(Self::PinnedFirst),
            "recent" => Some(Self::Recent),
            "chronological" => Some(Self::Chronological),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::PinnedFirst => "pinned_first",
            Self::Recent => "recent",
            Self::Chronological => "chronological",
        }
    }
}

fn parse_inspect_order(args: &Value) -> Result<InspectOrder, CapabilityError> {
    match args.get("order") {
        None => Ok(InspectOrder::PinnedFirst),
        Some(Value::String(raw)) => InspectOrder::parse(raw).ok_or_else(|| {
            CapabilityError::invalid_args(
                "ctx/inspect",
                format!(
                    "invalid 'order' '{raw}': expected 'pinned_first', 'recent', or 'chronological'"
                ),
            )
        }),
        Some(_) => Err(CapabilityError::invalid_args(
            "ctx/inspect",
            "'order' must be 'pinned_first', 'recent', or 'chronological'",
        )),
    }
}

async fn handle_inspect(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let id = req_str(&args, "id", "ctx/inspect")?.to_owned();
    let offset = opt_usize(&args, "offset", "ctx/inspect")?.unwrap_or(0);
    let limit = opt_usize(&args, "limit", "ctx/inspect")?
        .unwrap_or(200)
        .clamp(1, 500);
    let order = parse_inspect_order(&args)?;
    let id_q = id.clone();
    let cp = run_store(store, move |st| st.get_context_checkpoint(&id_q))
        .await?
        .ok_or_else(|| {
            CapabilityError::exec(
                "NotFound",
                format!("Unknown or inaccessible checkpoint '{id}'."),
            )
        })?;
    if !can_read_checkpoint(&caller_sid, &cp) {
        return Err(CapabilityError::exec(
            "NotFound",
            format!("Unknown or inaccessible checkpoint '{id}'."),
        ));
    }
    let (full_count, stub_count, folded_count) = cp.counts();
    let pinned_count = cp.frame_refs.iter().filter(|f| f.pinned).count();
    let total_frames = cp.frame_refs.len();
    let ordered: Vec<&CheckpointFrameRef> = match order {
        InspectOrder::PinnedFirst => cp
            .frame_refs
            .iter()
            .rev()
            .filter(|f| f.pinned)
            .chain(cp.frame_refs.iter().rev().filter(|f| !f.pinned))
            .collect(),
        InspectOrder::Recent => cp.frame_refs.iter().rev().collect(),
        InspectOrder::Chronological => cp.frame_refs.iter().collect(),
    };
    let start = offset.min(total_frames);
    let end = start.saturating_add(limit).min(total_frames);
    let paged_frames = &ordered[start..end];
    let out = json!({
        "id": cp.id,
        "sessionId": cp.session_id,
        "channelId": cp.channel_id,
        "parentCpId": cp.parent_cp_id,
        "brief": cp.brief,
        "trigger": cp.trigger,
        "digestRev": cp.digest_rev,
        "totalApproxTokens": cp.total_approx_tokens,
        "pinsCount": cp.pins_count(),
        "pinnedCount": pinned_count,
        "fullCount": full_count,
        "stubCount": stub_count,
        "foldedCount": folded_count,
        "burstFoldedCount": cp.burst_folded_count,
        "briefSource": cp.brief_source,
        "digestInlined": cp.digest_inlined,
        "totalFrames": total_frames,
        "order": order.as_str(),
        "offset": start,
        "truncated": end < total_frames,
        "createdAtMs": cp.created_at_ms,
        "frames": paged_frames,
    });
    enforce_runner_json_budget("ctx/inspect", &out)?;
    Ok(out)
}

async fn handle_branch(ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
    if crate::capability::is_path_disabled(
        &["sessions".into(), "start".into()],
        &ctx.disabled_namespaces,
    ) {
        return Err(CapabilityError::Disabled("sessions/start".into()));
    }
    let opening_prompt = opt_str(&args, "prompt").map(ToOwned::to_owned);
    if opening_prompt.is_some()
        && crate::capability::is_path_disabled(
            &["sessions".into(), "prompt".into()],
            &ctx.disabled_namespaces,
        )
    {
        return Err(CapabilityError::Disabled("sessions/prompt".into()));
    }

    let store = require_store(ctx)?;
    let caller_sid = caller_session_id(ctx);
    let cp_id = req_str(&args, "id", "ctx/branch")?.to_owned();
    let cp_q = cp_id.clone();
    let cp = run_store(store, move |st| st.get_context_checkpoint(&cp_q))
        .await?
        .ok_or_else(|| {
            CapabilityError::exec(
                "NotFound",
                format!("Unknown or inaccessible checkpoint '{cp_id}'."),
            )
        })?;
    if !can_read_checkpoint(&caller_sid, &cp) {
        return Err(CapabilityError::exec(
            "NotFound",
            format!("Unknown or inaccessible checkpoint '{cp_id}'."),
        ));
    }

    let driver = opt_str(&args, "driver")
        .map(ToOwned::to_owned)
        .or_else(|| ctx.sessions.session_driver(&caller_sid))
        .unwrap_or_else(|| ctx.worker_driver.clone());
    let cwd = opt_str(&args, "cwd")
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| ctx.cwd.to_string_lossy().into_owned());
    let role = match opt_str(&args, "role") {
        Some(r) if r.eq_ignore_ascii_case("steward") => AgentRole::Steward,
        _ => AgentRole::Peer,
    };
    let channel = opt_str(&args, "channel")
        .map(ToOwned::to_owned)
        .or_else(|| ctx.sessions.room_channel_for_session(&caller_sid));
    let opts = StartSessionOpts {
        workbench_skills: None,
        driver,
        cwd,
        model: opt_str(&args, "model").map(ToOwned::to_owned),
        channel,
        handle: opt_str(&args, "handle").map(ToOwned::to_owned),
        parent_session_id: (!caller_sid.trim().is_empty()).then_some(caller_sid.clone()),
        system_prompt: opt_str(&args, "systemPrompt").map(ToOwned::to_owned),
        role,
        guest: None,
    };

    let summary = if let Some(workspace) = args.get("workspace").filter(|v| !v.is_null()) {
        if crate::capability::is_path_disabled(
            &["workspaces".into(), "acquire".into()],
            &ctx.disabled_namespaces,
        ) {
            return Err(CapabilityError::Disabled("workspaces/acquire".into()));
        }
        let options: cant_protocol::pool::WorkspaceOptions =
            serde_json::from_value(workspace.clone()).map_err(|_| {
                CapabilityError::invalid_args("ctx/branch", "Invalid workspace options")
            })?;
        ctx.sessions
            .start_pooled_with_checkpoint(
                opts,
                options,
                SessionAdmission::Agent,
                cp.id.clone(),
                caller_sid.clone(),
            )
            .await
    } else {
        ctx.sessions.start_with_checkpoint(
            opts,
            SessionAdmission::Agent,
            cp.id.clone(),
            caller_sid.clone(),
        )
    }
    .map_err(|e| CapabilityError::exec("SessionError", e))?;

    let prompted = if let Some(prompt) = opening_prompt {
        if let Err(e) = ctx.sessions.prompt(&summary.id, prompt).await {
            let _ = ctx.sessions.remove_session(&summary.id);
            return Err(CapabilityError::exec("SessionError", e));
        }
        true
    } else {
        false
    };

    let child_cp_id = summary.active_checkpoint_id.clone().unwrap_or(cp.id);
    Ok(json!({
        "sessionId": summary.id,
        "checkpointId": child_cp_id,
        "driver": summary.driver,
        "cwd": summary.cwd,
        "handle": summary.handle,
        "channelId": summary.channel_id,
        "model": summary.model,
        "status": summary.status,
        "prompted": prompted,
    }))
}

fn frame_ref_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "mode", "kind", "approxTokens", "summary", "pinned"],
        "properties": {
            "id": { "type": "string" },
            "mode": { "type": "string" },
            "kind": { "type": "string" },
            "approxTokens": { "type": "integer" },
            "summary": { "type": "string" },
            "pinned": { "type": "boolean" }
        }
    })
}

pub fn register(catalog: &CapabilityCatalog) {
    let entries: Vec<(CtxOp, CapabilityMeta)> = vec![
        (
            CtxOp::Log,
            CapabilityMeta {
                tool_name: "ctx/log".into(),
                api_path: vec!["ctx".into(), "log".into()],
                description: "List durable context frame metadata (id, kind, seq, approxTokens, byteLen, pinned, summary) without loading raw bodies.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "since": { "type": "string", "description": "Only frames after this checkpoint ID." },
                        "kind": { "type": "string", "description": "Filter by kind: user, assistant, repl_eval, receipt, digest, or fold." },
                        "limit": { "type": "integer", "description": "Max frames to return (default 50, max 500)." },
                        "pinned": { "type": "boolean", "description": "Filter by pinned flag." }
                    }
                }),
                result_schema: json!({
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["id", "kind", "seq", "approxTokens", "byteLen", "pinned", "summary", "createdAtMs"],
                        "properties": {
                            "id": { "type": "string" },
                            "kind": { "type": "string" },
                            "seq": { "type": "integer" },
                            "approxTokens": { "type": "integer" },
                            "byteLen": { "type": "integer" },
                            "pinned": { "type": "boolean" },
                            "summary": { "type": "string" },
                            "createdAtMs": { "type": "integer" }
                        }
                    }
                }),
                arguments: Arguments::Inferred,
            },
        ),
        (
            CtxOp::Frame,
            CapabilityMeta {
                tool_name: "ctx/frame".into(),
                api_path: vec!["ctx".into(), "frame".into()],
                description: "Fetch the lossless full body of a durable context frame by ID, with optional byte paging.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string", "description": "Context frame ID (f-...)." },
                        "offset": { "type": "integer", "description": "Byte offset into body (default 0)." },
                        "limit": { "type": "integer", "description": "Max bytes to return (default & cap 65536)." }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["id", "kind", "seq", "summary", "body", "approxTokens", "byteLen", "pinned", "createdAtMs", "offset", "nextOffset", "truncated"],
                    "properties": {
                        "id": { "type": "string" },
                        "kind": { "type": "string" },
                        "seq": { "type": "integer" },
                        "summary": { "type": "string" },
                        "body": { "type": "string" },
                        "approxTokens": { "type": "integer" },
                        "byteLen": { "type": "integer" },
                        "pinned": { "type": "boolean" },
                        "refs": { "type": ["object", "null"], "additionalProperties": true },
                        "createdAtMs": { "type": "integer" },
                        "offset": { "type": "integer" },
                        "nextOffset": { "type": "integer" },
                        "truncated": { "type": "boolean" }
                    }
                }),
                arguments: Arguments::positional(&["id"]),
            },
        ),
        (
            CtxOp::Pin,
            CapabilityMeta {
                tool_name: "ctx/pin".into(),
                api_path: vec!["ctx".into(), "pin".into()],
                description: "Pin an owned context frame so observation masking and retention GC never collapse or evict it.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string", "description": "Owned context frame ID (f-...)." }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["id", "pinned"],
                    "properties": {
                        "id": { "type": "string" },
                        "pinned": { "type": "boolean" }
                    }
                }),
                arguments: Arguments::positional(&["id"]),
            },
        ),
        (
            CtxOp::Unpin,
            CapabilityMeta {
                tool_name: "ctx/unpin".into(),
                api_path: vec!["ctx".into(), "unpin".into()],
                description: "Unpin an owned context frame.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string", "description": "Owned context frame ID (f-...)." }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["id", "pinned"],
                    "properties": {
                        "id": { "type": "string" },
                        "pinned": { "type": "boolean" }
                    }
                }),
                arguments: Arguments::positional(&["id"]),
            },
        ),
        (
            CtxOp::Fold,
            CapabilityMeta {
                tool_name: "ctx/fold".into(),
                api_path: vec!["ctx".into(), "fold".into()],
                description: "Append a lossless fold frame summarizing owned source frame IDs; you can still read the original frames by ID.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["ids", "as"],
                    "properties": {
                        "ids": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Owned frame IDs to fold."
                        },
                        "as": { "type": "string", "description": "Summary replacement text for the fold frame." }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["id", "kind", "seq", "foldedIds", "approxTokens", "summary", "createdAtMs"],
                    "properties": {
                        "id": { "type": "string" },
                        "kind": { "type": "string" },
                        "seq": { "type": "integer" },
                        "foldedIds": { "type": "array", "items": { "type": "string" } },
                        "approxTokens": { "type": "integer" },
                        "summary": { "type": "string" },
                        "createdAtMs": { "type": "integer" }
                    }
                }),
                arguments: Arguments::positional(&["ids"]),
            },
        ),
        (
            CtxOp::Slice,
            CapabilityMeta {
                tool_name: "ctx/slice".into(),
                api_path: vec!["ctx".into(), "slice".into()],
                description: "Compute an observation-masked projection over durable frames (full/stub/fold breakdown and seedText).".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "since": { "type": "string", "description": "Only frames after this checkpoint ID." },
                        "kinds": { "type": "array", "items": { "type": "string" }, "description": "Optional list of frame kinds to include." },
                        "frames": { "type": "array", "items": { "type": "string" }, "description": "Optional explicit list of owned frame IDs." },
                        "recent": { "type": "integer", "description": "Recent non-pinned frames kept full." },
                        "maxTokens": { "type": "integer", "description": "Token cap on projected seedText." },
                        "offset": { "type": "integer", "description": "Frame ref index offset for paging (default 0)." },
                        "limit": { "type": "integer", "description": "Max frame refs to return (default 200, max 500)." }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["frames", "seedText", "totalApproxTokens", "fullCount", "stubCount", "foldedCount", "totalFrames", "offset", "truncated"],
                    "properties": {
                        "frames": { "type": "array", "items": frame_ref_schema() },
                        "seedText": { "type": "string" },
                        "totalApproxTokens": { "type": "integer" },
                        "fullCount": { "type": "integer" },
                        "stubCount": { "type": "integer" },
                        "foldedCount": { "type": "integer" },
                        "burstFoldedCount": { "type": "integer" },
                        "digestInlined": { "type": "boolean" },
                        "totalFrames": { "type": "integer" },
                        "offset": { "type": "integer" },
                        "truncated": { "type": "boolean" }
                    }
                }),
                arguments: Arguments::Inferred,
            },
        ),
        (
            CtxOp::Checkpoint,
            CapabilityMeta {
                tool_name: "ctx/checkpoint".into(),
                api_path: vec!["ctx".into(), "checkpoint".into()],
                description: "Create an immutable context checkpoint capturing frames, workspace pins, and room digest rev, optionally scheduling deferred idle-boundary rotation.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "brief": { "type": "string", "description": "Short handoff brief for the checkpoint." },
                        "since": { "type": "string", "description": "Only frames after this checkpoint ID." },
                        "recent": { "type": "integer", "description": "Recent non-pinned frames kept full." },
                        "maxTokens": { "type": "integer", "description": "Token cap on projected seedText." },
                        "rotate": { "type": "boolean", "description": "Schedule deferred idle-boundary rotation (default true)." }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["id", "sessionId", "totalApproxTokens", "fullCount", "stubCount", "foldedCount", "pinsCount", "rotationScheduled", "trigger"],
                    "properties": {
                        "id": { "type": "string" },
                        "sessionId": { "type": "string" },
                        "totalApproxTokens": { "type": "integer" },
                        "fullCount": { "type": "integer" },
                        "stubCount": { "type": "integer" },
                        "foldedCount": { "type": "integer" },
                        "burstFoldedCount": { "type": "integer" },
                        "pinsCount": { "type": "integer" },
                        "digestRev": { "type": ["integer", "null"] },
                        "digestInlined": { "type": "boolean" },
                        "briefSource": { "type": "string", "enum": ["manual", "auto_brief", "carried", "empty"] },
                        "rotationScheduled": { "type": "boolean" },
                        "trigger": { "type": "string" }
                    }
                }),
                arguments: Arguments::Inferred,
            },
        ),
        (
            CtxOp::Checkpoints,
            CapabilityMeta {
                tool_name: "ctx/checkpoints".into(),
                api_path: vec!["ctx".into(), "checkpoints".into()],
                description: "List recent immutable context checkpoints for this session.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "limit": { "type": "integer", "description": "Max checkpoints to return (default 20, max 100)." }
                    }
                }),
                result_schema: json!({
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["id", "sessionId", "brief", "totalApproxTokens", "fullCount", "stubCount", "foldedCount", "pinsCount", "trigger", "createdAtMs"],
                        "properties": {
                            "id": { "type": "string" },
                            "sessionId": { "type": "string" },
                            "channelId": { "type": ["string", "null"] },
                            "parentCpId": { "type": ["string", "null"] },
                            "brief": { "type": "string" },
                            "digestRev": { "type": ["integer", "null"] },
                            "totalApproxTokens": { "type": "integer" },
                            "fullCount": { "type": "integer" },
                            "stubCount": { "type": "integer" },
                            "foldedCount": { "type": "integer" },
                            "burstFoldedCount": { "type": "integer" },
                            "pinsCount": { "type": "integer" },
                            "briefSource": { "type": "string", "enum": ["manual", "auto_brief", "carried", "empty"] },
                            "digestInlined": { "type": "boolean" },
                            "trigger": { "type": "string" },
                            "createdAtMs": { "type": "integer" }
                        }
                    }
                }),
                arguments: Arguments::Inferred,
            },
        ),
        (
            CtxOp::Inspect,
            CapabilityMeta {
                tool_name: "ctx/inspect".into(),
                api_path: vec!["ctx".into(), "inspect".into()],
                description: "Inspect a checkpoint's structured frame breakdown (modes, tokens, pins, digestRev, trigger).".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string", "description": "Checkpoint ID (cp-...)." },
                        "offset": { "type": "integer", "description": "Frame index offset for paging (default 0)." },
                        "limit": { "type": "integer", "description": "Max frame references to return (default 200, max 500)." },
                        "order": {
                            "type": "string",
                            "enum": ["pinned_first", "recent", "chronological"],
                            "description": "Frame ordering: 'pinned_first' (default: pinned newest-first, then remaining newest-first), 'recent' (all newest-first), or 'chronological' (oldest-first)."
                        }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["id", "sessionId", "brief", "trigger", "totalApproxTokens", "pinsCount", "pinnedCount", "fullCount", "stubCount", "foldedCount", "totalFrames", "order", "offset", "truncated", "createdAtMs", "frames"],
                    "properties": {
                        "id": { "type": "string" },
                        "sessionId": { "type": "string" },
                        "channelId": { "type": ["string", "null"] },
                        "parentCpId": { "type": ["string", "null"] },
                        "brief": { "type": "string" },
                        "trigger": { "type": "string" },
                        "digestRev": { "type": ["integer", "null"] },
                        "totalApproxTokens": { "type": "integer" },
                        "pinsCount": { "type": "integer" },
                        "pinnedCount": { "type": "integer" },
                        "fullCount": { "type": "integer" },
                        "stubCount": { "type": "integer" },
                        "foldedCount": { "type": "integer" },
                        "burstFoldedCount": { "type": "integer" },
                        "briefSource": { "type": "string", "enum": ["manual", "auto_brief", "carried", "empty"] },
                        "digestInlined": { "type": "boolean" },
                        "totalFrames": { "type": "integer" },
                        "order": { "type": "string", "enum": ["pinned_first", "recent", "chronological"] },
                        "offset": { "type": "integer" },
                        "truncated": { "type": "boolean" },
                        "createdAtMs": { "type": "integer" },
                        "frames": { "type": "array", "items": frame_ref_schema() }
                    }
                }),
                arguments: Arguments::positional(&["id"]),
            },
        ),
        (
            CtxOp::Branch,
            CapabilityMeta {
                tool_name: "ctx/branch".into(),
                api_path: vec!["ctx".into(), "branch".into()],
                description: "Start a new peer session seeded with an owned snapshot of your context checkpoint.".into(),
                params_schema: json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["id"],
                    "properties": {
                        "id": { "type": "string", "description": "Checkpoint ID (cp-...) to seed the new session." },
                        "handle": { "type": "string", "description": "Optional handle for the new peer." },
                        "driver": { "type": "string", "description": "Driver: agy, pi, or codex (defaults to current session/worker driver)." },
                        "model": { "type": "string", "description": "Optional model override." },
                        "cwd": { "type": "string", "description": "Working directory (defaults to current cwd)." },
                        "channel": { "type": "string", "description": "Optional room channel ID (defaults to current room)." },
                        "role": { "type": "string", "description": "Role: peer or steward (default peer)." },
                        "systemPrompt": { "type": "string", "description": "Optional additional system prompt." },
                        "prompt": { "type": "string", "description": "Optional opening prompt to enqueue immediately." },
                        "workspace": {
                            "type": "object",
                            "additionalProperties": false,
                            "description": "Optional pooled workspace options ({baseRef?, task?}); repo is derived from cwd.",
                            "properties": {
                                "baseRef": { "type": "string", "description": "Optional base revision or branch." },
                                "task": { "type": "string", "description": "Optional short task label for the workspace lease." }
                            }
                        }
                    }
                }),
                result_schema: json!({
                    "type": "object",
                    "required": ["sessionId", "checkpointId", "driver", "cwd", "status", "prompted"],
                    "properties": {
                        "sessionId": { "type": "string" },
                        "checkpointId": { "type": "string" },
                        "driver": { "type": "string" },
                        "cwd": { "type": "string" },
                        "handle": { "type": ["string", "null"] },
                        "channelId": { "type": ["string", "null"] },
                        "model": { "type": ["string", "null"] },
                        "status": { "type": "string" },
                        "prompted": { "type": "boolean" }
                    }
                }),
                arguments: Arguments::positional(&["id"]),
            },
        ),
    ];

    for (op, meta) in entries {
        catalog.register(Arc::new(CtxCapability { op, meta }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability::{CapabilityCatalog, FileCoverageLedger};
    use crate::comms::{CommsHub, PrivateRoomOpts};
    use crate::jobs::JobManager;
    use crate::repl::WorkspaceMeta;
    use crate::sessions::driver::InteractiveLaunchConfig;
    use crate::sessions::SessionManager;
    use crate::store::context::{FrameKind, NewContextFrame};
    use crate::store::StateStore;
    use cant_protocol::daemon::RoomBindingKind;
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    struct TestEnv {
        _dir: tempfile::TempDir,
        cwd: PathBuf,
        store: Arc<StateStore>,
        comms: Arc<CommsHub>,
        sessions: Arc<SessionManager>,
        catalog: Arc<CapabilityCatalog>,
        jobs: Arc<JobManager>,
    }

    impl TestEnv {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let cwd = dir.path().to_path_buf();
            let store = Arc::new(StateStore::in_memory());
            let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
            let sessions = Arc::new(SessionManager::with_store(
                Arc::clone(&comms),
                InteractiveLaunchConfig::default(),
                Arc::clone(&store),
            ));
            let catalog = Arc::new(CapabilityCatalog::new());
            register(&catalog);
            let jobs = Arc::new(JobManager::new(Arc::new(
                crate::jobs::driver::WorkerDriverRegistry::new(),
            )));
            Self {
                _dir: dir,
                cwd,
                store,
                comms,
                sessions,
                catalog,
                jobs,
            }
        }

        fn call_ctx(
            &self,
            session_id: &str,
            pins: Arc<crate::capabilities::workspace::Pins>,
        ) -> CallContext {
            CallContext {
                cwd: self.cwd.clone(),
                session_id: session_id.to_owned(),
                worker_driver: "agy".into(),
                disabled_namespaces: vec![],
                env: BTreeMap::new(),
                file_coverage: Arc::new(FileCoverageLedger::default()),
                outputs: Default::default(),
                pins,
                origin: crate::capability::CallOrigin::Execution(
                    crate::capability::ExecutionContext {
                        workspace: Arc::new(WorkspaceMeta::default()),
                        bindings: crate::language::StubLang::empty_plan(),
                    },
                ),
                catalog: Arc::clone(&self.catalog),
                extra_capabilities: vec![],
                jobs: Arc::clone(&self.jobs),
                comms: Arc::clone(&self.comms),
                sessions: Arc::clone(&self.sessions),
            }
        }

        async fn invoke(
            &self,
            ctx: &CallContext,
            name: &str,
            args: Value,
        ) -> Result<Value, CapabilityError> {
            let cap = self
                .catalog
                .get_by_api_path(&["ctx".into(), name.into()])
                .unwrap_or_else(|| panic!("missing ctx/{name}"));
            cap.call(ctx, args).await
        }
    }

    #[tokio::test]
    async fn ctx_capabilities_roundtrip_pin_fold_slice_checkpoint_inspect_and_paging() {
        let env = TestEnv::new();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        let ctx = env.call_ctx("sess_alpha", Arc::clone(&pins));

        // Seed frames for sess_alpha (including one with a secret to verify redaction).
        let f1 = env
            .store
            .append_context_frame(NewContextFrame {
                session_id: "sess_alpha".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "Build Track C context store cleanly".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();
        let f2 = env
            .store
            .append_context_frame(NewContextFrame {
                session_id: "sess_alpha".into(),
                channel_id: None,
                kind: FrameKind::ReplEval,
                summary: Some("[#1 ok] probe".into()),
                body: format!(
                    "CANT_TOKEN=cant_lease_topsecret1234567890123 {}",
                    "line ".repeat(60)
                ),
                pinned: false,
                refs: Some(json!({ "submissionId": 1 })),
                created_at_ms: 101,
            })
            .unwrap();
        let f3 = env
            .store
            .append_context_frame(NewContextFrame {
                session_id: "sess_alpha".into(),
                channel_id: None,
                kind: FrameKind::Assistant,
                summary: None,
                body: "Implemented schema v20 and tested".into(),
                pinned: false,
                refs: None,
                created_at_ms: 102,
            })
            .unwrap();

        // ctx/log returns cheap metadata only (never raw body).
        let log = env.invoke(&ctx, "log", json!({})).await.unwrap();
        let rows = log.as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows[0].get("body").is_none());
        assert_eq!(rows[0]["id"], f1.id);

        // ctx/frame returns redacted body and supports byte paging.
        let fetched = env
            .invoke(
                &ctx,
                "frame",
                json!({ "id": f2.id, "offset": 0, "limit": 40 }),
            )
            .await
            .unwrap();
        assert_eq!(fetched["truncated"], true);
        let full_fetched = env
            .invoke(&ctx, "frame", json!({ "id": f2.id }))
            .await
            .unwrap();
        assert!(!full_fetched["body"]
            .as_str()
            .unwrap()
            .contains("cant_lease_topsecret1234567890123"));

        // ctx/pin and ctx/unpin toggle pinned flag.
        let pinned = env
            .invoke(&ctx, "pin", json!({ "id": f1.id }))
            .await
            .unwrap();
        assert_eq!(pinned["pinned"], true);
        let only_pinned = env
            .invoke(&ctx, "log", json!({ "pinned": true }))
            .await
            .unwrap();
        assert_eq!(only_pinned.as_array().unwrap().len(), 1);

        // ctx/fold creates Fold frame while keeping originals 100% readable.
        let folded = env
            .invoke(
                &ctx,
                "fold",
                json!({ "ids": [f2.id, f3.id], "as": "Probed workspace and built schema v20" }),
            )
            .await
            .unwrap();
        assert_eq!(folded["kind"], "fold");
        assert!(env
            .invoke(&ctx, "frame", json!({ "id": f2.id }))
            .await
            .is_ok());

        // ctx/slice returns deterministic projection.
        let slice = env
            .invoke(&ctx, "slice", json!({ "recent": 2, "maxTokens": 4000 }))
            .await
            .unwrap();
        assert_eq!(slice["foldedCount"], 2);
        assert!(slice["seedText"]
            .as_str()
            .unwrap()
            .contains("Probed workspace and built schema v20"));

        // ctx/checkpoint creates immutable checkpoint, ctx/checkpoints lists it, ctx/inspect breaks it down.
        let cp = env
            .invoke(
                &ctx,
                "checkpoint",
                json!({ "brief": "Ready for verification", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_id = cp["id"].as_str().unwrap().to_owned();
        assert_eq!(cp["rotationScheduled"], false);
        assert_eq!(cp["trigger"], "manual");

        let cps = env.invoke(&ctx, "checkpoints", json!({})).await.unwrap();
        assert_eq!(cps.as_array().unwrap().len(), 1);
        assert_eq!(cps[0]["id"], cp_id);

        let inspected = env
            .invoke(&ctx, "inspect", json!({ "id": cp_id }))
            .await
            .unwrap();
        assert_eq!(inspected["brief"], "Ready for verification");
        assert_eq!(inspected["foldedCount"], 2);
        assert!(inspected["frames"].as_array().unwrap().len() >= 4);

        // Unpin works.
        let unpinned = env
            .invoke(&ctx, "unpin", json!({ "id": f1.id }))
            .await
            .unwrap();
        assert_eq!(unpinned["pinned"], false);
    }

    #[tokio::test]
    async fn ctx_enforces_strict_cross_session_and_private_room_authorization() {
        let env = TestEnv::new();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());

        // Create a private room owned by sess_owner (sess_intruder has NO access).
        let priv_room = env
            .comms
            .create_private_room(
                "sess_owner",
                "owner",
                &env.cwd,
                PrivateRoomOpts {
                    name: Some("#secret".into()),
                    topic: None,
                    group: None,
                    workspaces: None,
                    prompts: Default::default(),
                    ephemeral: false,
                },
            )
            .unwrap();
        let _ = env.comms.room_env_set(
            "sess_owner",
            Some(&priv_room.id),
            crate::comms::env::RoomSetOpts {
                name: "digest".into(),
                kind: RoomBindingKind::Value {
                    value: json!({"goal": "private"}),
                },
                doc: None,
                shared: true,
                expectation: crate::comms::env::CasExpectation::Any,
            },
        );

        let f_unbound = env
            .store
            .append_context_frame(NewContextFrame {
                session_id: "sess_private_b".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "Top secret unbound session note".into(),
                pinned: false,
                refs: None,
                created_at_ms: 200,
            })
            .unwrap();
        let f_priv_room = env
            .store
            .append_context_frame(NewContextFrame {
                session_id: "sess_owner".into(),
                channel_id: Some(priv_room.id.clone()),
                kind: FrameKind::User,
                summary: None,
                body: "Top secret private room note".into(),
                pinned: false,
                refs: None,
                created_at_ms: 201,
            })
            .unwrap();

        let ctx_b = env.call_ctx("sess_private_b", Arc::clone(&pins));
        let cp_b = env
            .invoke(
                &ctx_b,
                "checkpoint",
                json!({ "brief": "B private", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_b_id = cp_b["id"].as_str().unwrap().to_owned();

        let ctx_owner = env.call_ctx("sess_owner", Arc::clone(&pins));
        let cp_owner = env
            .invoke(
                &ctx_owner,
                "checkpoint",
                json!({ "brief": "owner private", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_owner_id = cp_owner["id"].as_str().unwrap().to_owned();

        // Intruder Session A MUST be rejected on every read/write/inspect/branch against B and private room!
        let ctx_a = env.call_ctx("sess_intruder_a", Arc::clone(&pins));
        for (op, args) in [
            ("frame", json!({ "id": f_unbound.id })),
            ("frame", json!({ "id": f_priv_room.id })),
            ("pin", json!({ "id": f_unbound.id })),
            ("unpin", json!({ "id": f_unbound.id })),
            ("fold", json!({ "ids": [f_unbound.id], "as": "hijack" })),
            ("inspect", json!({ "id": cp_b_id })),
            ("inspect", json!({ "id": cp_owner_id })),
            ("branch", json!({ "id": cp_b_id })),
            ("branch", json!({ "id": cp_owner_id })),
        ] {
            let err = env
                .invoke(&ctx_a, op, args)
                .await
                .expect_err(&format!("expected cross-session {op} to fail"));
            assert_eq!(err.name(), "NotFound", "uniform error for {op}: {err:?}");
        }
    }

    #[tokio::test]
    async fn ctx_branch_spawns_checkpoint_seeded_peer_and_authorizes_cited_frames() {
        use crate::sessions::agy_acp::AgyLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let prompt_log = dir.path().join("branch_prompts.log");
        let mock_agy = dir.path().join("mock_agy_branch.sh");
        std::fs::write(
            &mock_agy,
            format!(
                r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{{"jsonrpc":"2.0","id":1,"result":{{"protocolVersion":1,"agentCapabilities":{{"loadSession":false}}}}}}'
      ;;
    *'"method":"session/new"'*)
      echo '{{"jsonrpc":"2.0","id":2,"result":{{"sessionId":"acp-branch-1","configOptions":[]}}}}'
      ;;
    *'"method":"session/prompt"'*)
      printf '%s\n' "$line" >> {prompt_log:?}
      id=$(printf '%s\n' "$line" | sed -n 's/.*"id":[ ]*\([0-9][0-9]*\).*/\1/p')
      echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-branch-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"branched reply"}}}}}}}}'
      echo "{{\"jsonrpc\":\"2.0\",\"id\":$id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
      ;;
  esac
done
"#,
                prompt_log = prompt_log
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&mock_agy, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let sessions = Arc::new(SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig {
                agy: AgyLaunchConfig {
                    program: mock_agy.to_string_lossy().into_owned().into(),
                    prefix_args: vec![],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        let catalog = Arc::new(CapabilityCatalog::new());
        register(&catalog);
        let jobs = Arc::new(JobManager::new(Arc::new(
            crate::jobs::driver::WorkerDriverRegistry::new(),
        )));
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        let make_ctx = |sid: &str| CallContext {
            cwd: dir.path().to_path_buf(),
            session_id: sid.to_owned(),
            worker_driver: "agy".into(),
            disabled_namespaces: vec![],
            env: BTreeMap::new(),
            file_coverage: Arc::new(FileCoverageLedger::default()),
            outputs: Default::default(),
            pins: Arc::clone(&pins),
            origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
                workspace: Arc::new(WorkspaceMeta::default()),
                bindings: crate::language::StubLang::empty_plan(),
            }),
            catalog: Arc::clone(&catalog),
            extra_capabilities: vec![],
            jobs: Arc::clone(&jobs),
            comms: Arc::clone(&comms),
            sessions: Arc::clone(&sessions),
        };

        // Parent creates a frame + checkpoint.
        let parent_frame = store
            .append_context_frame(NewContextFrame {
                session_id: "sess_parent".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "Parent context frame to carry into branch".into(),
                pinned: true,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();
        let parent_ctx = make_ctx("sess_parent");
        let cp_cap = catalog
            .get_by_api_path(&["ctx".into(), "checkpoint".into()])
            .unwrap();
        let cp = cp_cap
            .call(
                &parent_ctx,
                json!({ "brief": "Branch seed brief", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_id = cp["id"].as_str().unwrap().to_owned();

        // Branch a new peer seeded with cp_id and an opening prompt.
        let mut events = sessions.subscribe_events();
        let branch_cap = catalog
            .get_by_api_path(&["ctx".into(), "branch".into()])
            .unwrap();
        let branched = branch_cap
            .call(
                &parent_ctx,
                json!({
                    "id": cp_id,
                    "handle": "branch-child",
                    "driver": "agy",
                    "cwd": dir.path().to_string_lossy(),
                    "prompt": "Continue from branch seed"
                }),
            )
            .await
            .unwrap();
        let child_id = branched["sessionId"].as_str().unwrap().to_owned();
        let child_cp_id = branched["checkpointId"].as_str().unwrap().to_owned();
        assert_ne!(
            child_cp_id, cp_id,
            "branch must clone checkpoint into child ownership"
        );
        assert_eq!(branched["prompted"], true);

        // Wait for child's opening prompt to complete.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut saw_running = false;
        while tokio::time::Instant::now() < deadline {
            if let Ok(Ok((sid, cant_protocol::daemon::DaemonEvent::SessionUpdated { session }))) =
                tokio::time::timeout(std::time::Duration::from_millis(500), events.recv()).await
            {
                if sid == child_id {
                    if session.status == cant_protocol::daemon::SessionStatus::Running {
                        saw_running = true;
                    } else if saw_running
                        && session.status == cant_protocol::daemon::SessionStatus::Idle
                    {
                        break;
                    }
                }
            }
        }
        assert!(
            saw_running,
            "branched child should have executed opening prompt"
        );

        let prompts = std::fs::read_to_string(&prompt_log).unwrap();
        assert!(prompts.contains(&format!("[context-checkpoint {child_cp_id}]")));
        assert!(prompts.contains("Branch seed brief"));
        assert!(prompts.contains("Continue from branch seed"));

        // Branched child is strictly owner-isolated from parent's raw IDs,
        // and owns its own cloned checkpoint + cloned cited frames!
        let child_ctx = make_ctx(&child_id);
        let frame_cap = catalog
            .get_by_api_path(&["ctx".into(), "frame".into()])
            .unwrap();
        let inspect_cap = catalog
            .get_by_api_path(&["ctx".into(), "inspect".into()])
            .unwrap();

        let denied_parent_frame = frame_cap
            .call(&child_ctx, json!({ "id": parent_frame.id }))
            .await
            .expect_err("child must not access parent's original frame ID");
        assert_eq!(denied_parent_frame.name(), "NotFound");

        let denied_parent_cp = inspect_cap
            .call(&child_ctx, json!({ "id": cp_id }))
            .await
            .expect_err("child must not access parent's original checkpoint ID");
        assert_eq!(denied_parent_cp.name(), "NotFound");

        let inspected = inspect_cap
            .call(&child_ctx, json!({ "id": child_cp_id }))
            .await
            .unwrap();
        assert_eq!(inspected["sessionId"], child_id);
        assert_eq!(inspected["brief"], "Branch seed brief");
        let cloned_frame_id = inspected["frames"][0]["id"].as_str().unwrap().to_owned();
        assert_ne!(cloned_frame_id, parent_frame.id);

        let fetched = frame_cap
            .call(&child_ctx, json!({ "id": cloned_frame_id }))
            .await
            .unwrap();
        assert!(fetched["body"]
            .as_str()
            .unwrap()
            .contains("Parent context frame to carry into branch"));

        sessions.shutdown_all();
    }

    #[tokio::test]
    async fn ctx_same_public_room_peers_are_strictly_owner_isolated() {
        use crate::sessions::agy_acp::AgyLaunchConfig;

        let dir = tempfile::tempdir().unwrap();
        let mock_agy = dir.path().join("mock_agy_same_room.sh");
        std::fs::write(
            &mock_agy,
            r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":false}}}'
      ;;
    *'"method":"session/new"'*)
      echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-peer","configOptions":[]}}'
      ;;
  esac
done
"#,
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&mock_agy, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let sessions = Arc::new(SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig {
                agy: AgyLaunchConfig {
                    program: mock_agy.to_string_lossy().into_owned().into(),
                    prefix_args: vec![],
                },
                ..Default::default()
            },
            Arc::clone(&store),
        ));
        let catalog = Arc::new(CapabilityCatalog::new());
        register(&catalog);
        let jobs = Arc::new(JobManager::new(Arc::new(
            crate::jobs::driver::WorkerDriverRegistry::new(),
        )));
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());

        let opened = comms
            .open_channel(
                "cli",
                dir.path(),
                crate::comms::OpenChannelOpts {
                    name: Some("public-shared".into()),
                    ..Default::default()
                },
            )
            .unwrap();
        let room_id = opened.channel.id;

        // Spawn TWO real managed SessionManager sessions bound to the SAME public room!
        let peer_a = sessions
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                channel: Some(room_id.clone()),
                handle: Some("peer-a".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        let peer_b = sessions
            .start_session(StartSessionOpts {
                driver: "agy".into(),
                cwd: dir.path().to_string_lossy().into_owned(),
                channel: Some(room_id.clone()),
                handle: Some("peer-b".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            sessions.room_channel_for_session(&peer_a.id).as_deref(),
            Some(room_id.as_str()),
            "peer A must be bound to the shared public room"
        );
        assert_eq!(
            sessions.room_channel_for_session(&peer_b.id).as_deref(),
            Some(room_id.as_str()),
            "peer B must be bound to the exact same shared public room"
        );
        assert!(comms.can_access_channel(Some(&peer_b.id), &room_id));

        let make_ctx = |sid: &str| CallContext {
            cwd: dir.path().to_path_buf(),
            session_id: sid.to_owned(),
            worker_driver: "agy".into(),
            disabled_namespaces: vec![],
            env: BTreeMap::new(),
            file_coverage: Arc::new(FileCoverageLedger::default()),
            outputs: Default::default(),
            pins: Arc::clone(&pins),
            origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
                workspace: Arc::new(WorkspaceMeta::default()),
                bindings: crate::language::StubLang::empty_plan(),
            }),
            catalog: Arc::clone(&catalog),
            extra_capabilities: vec![],
            jobs: Arc::clone(&jobs),
            comms: Arc::clone(&comms),
            sessions: Arc::clone(&sessions),
        };

        // Peer A records both a direct-thread frame and a REPL eval frame tagged with the shared room.
        let f_direct = store
            .append_context_frame(NewContextFrame {
                session_id: peer_a.id.clone(),
                channel_id: Some(room_id.clone()),
                kind: FrameKind::User,
                summary: None,
                body: "Peer A private direct thread prompt".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();
        let f_repl = store
            .append_context_frame(NewContextFrame {
                session_id: peer_a.id.clone(),
                channel_id: Some(room_id.clone()),
                kind: FrameKind::ReplEval,
                summary: None,
                body: "Peer A private REPL output".into(),
                pinned: false,
                refs: None,
                created_at_ms: 101,
            })
            .unwrap();

        let ctx_a = make_ctx(&peer_a.id);
        let cp_cap = catalog
            .get_by_api_path(&["ctx".into(), "checkpoint".into()])
            .unwrap();
        let cp_a = cp_cap
            .call(
                &ctx_a,
                json!({ "brief": "Peer A checkpoint", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_a_id = cp_a["id"].as_str().unwrap().to_owned();

        // Managed Peer B in the SAME public room MUST be denied ALL access to Peer A's frames and checkpoint!
        let ctx_b = make_ctx(&peer_b.id);
        let log_b = catalog
            .get_by_api_path(&["ctx".into(), "log".into()])
            .unwrap()
            .call(&ctx_b, json!({}))
            .await
            .unwrap();
        assert_eq!(log_b.as_array().unwrap().len(), 0);
        let cps_b = catalog
            .get_by_api_path(&["ctx".into(), "checkpoints".into()])
            .unwrap()
            .call(&ctx_b, json!({}))
            .await
            .unwrap();
        assert_eq!(cps_b.as_array().unwrap().len(), 0);

        for (op, args) in [
            ("frame", json!({ "id": f_direct.id })),
            ("frame", json!({ "id": f_repl.id })),
            ("pin", json!({ "id": f_direct.id })),
            ("fold", json!({ "ids": [f_direct.id], "as": "steal" })),
            ("inspect", json!({ "id": cp_a_id })),
            ("branch", json!({ "id": cp_a_id })),
        ] {
            let cap = catalog.get_by_api_path(&["ctx".into(), op.into()]).unwrap();
            let err = cap
                .call(&ctx_b, args)
                .await
                .expect_err(&format!("same-room peer B must be denied {op} on peer A"));
            assert_eq!(
                err.name(),
                "NotFound",
                "expected NotFound for {op}: {err:?}"
            );
        }

        sessions.shutdown_all();
    }

    #[tokio::test]
    async fn ctx_frame_multibyte_utf8_paging_and_ctx_inspect_paging() {
        let env = TestEnv::new();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        let ctx = env.call_ctx("sess_page", Arc::clone(&pins));

        // 4-byte UTF-8 emojis: "🦀🔥🚀" = 12 bytes total.
        let emoji_frame = env
            .store
            .append_context_frame(NewContextFrame {
                session_id: "sess_page".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "🦀🔥🚀".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();

        // Limit smaller than leading 4-byte scalar is rejected instead of stalling.
        let tiny_err = env
            .invoke(
                &ctx,
                "frame",
                json!({ "id": emoji_frame.id, "offset": 0, "limit": 2 }),
            )
            .await
            .expect_err("limit smaller than UTF-8 scalar must fail");
        assert_eq!(tiny_err.name(), "ToolArgumentError");

        // Limit = 5 returns 1 full 4-byte scalar and nextOffset = 4, making strict forward progress.
        let page1 = env
            .invoke(
                &ctx,
                "frame",
                json!({ "id": emoji_frame.id, "offset": 0, "limit": 5 }),
            )
            .await
            .unwrap();
        assert_eq!(page1["body"], "🦀");
        assert_eq!(page1["offset"], 0);
        assert_eq!(page1["nextOffset"], 4);
        assert_eq!(page1["truncated"], true);

        let page2 = env
            .invoke(
                &ctx,
                "frame",
                json!({ "id": emoji_frame.id, "offset": page1["nextOffset"], "limit": 8 }),
            )
            .await
            .unwrap();
        assert_eq!(page2["body"], "🔥🚀");
        assert_eq!(page2["offset"], 4);
        assert_eq!(page2["nextOffset"], 12);
        assert_eq!(page2["truncated"], false);

        // Add more frames and verify ctx/inspect paging.
        for i in 1..=4 {
            env.store
                .append_context_frame(NewContextFrame {
                    session_id: "sess_page".into(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: None,
                    body: format!("extra frame {i}"),
                    pinned: false,
                    refs: None,
                    created_at_ms: 100 + i,
                })
                .unwrap();
        }
        let cp = env
            .invoke(
                &ctx,
                "checkpoint",
                json!({ "brief": "Paged", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_id = cp["id"].as_str().unwrap().to_owned();

        let insp1 = env
            .invoke(
                &ctx,
                "inspect",
                json!({ "id": cp_id, "offset": 0, "limit": 2 }),
            )
            .await
            .unwrap();
        assert_eq!(insp1["totalFrames"], 5);
        assert_eq!(insp1["offset"], 0);
        assert_eq!(insp1["truncated"], true);
        assert_eq!(insp1["frames"].as_array().unwrap().len(), 2);

        let insp2 = env
            .invoke(
                &ctx,
                "inspect",
                json!({ "id": cp_id, "offset": 2, "limit": 10 }),
            )
            .await
            .unwrap();
        assert_eq!(insp2["totalFrames"], 5);
        assert_eq!(insp2["offset"], 2);
        assert_eq!(insp2["truncated"], false);
        assert_eq!(insp2["frames"].as_array().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn ctx_branch_respects_disabled_sessions_capabilities() {
        let env = TestEnv::new();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        env.store
            .append_context_frame(NewContextFrame {
                session_id: "sess_parent".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "Parent state".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();
        let ctx = env.call_ctx("sess_parent", Arc::clone(&pins));
        let cp = env
            .invoke(
                &ctx,
                "checkpoint",
                json!({ "brief": "Seed", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_id = cp["id"].as_str().unwrap().to_owned();

        // Disabled sessions/start blocks ctx/branch.
        let mut ctx_no_start = env.call_ctx("sess_parent", Arc::clone(&pins));
        ctx_no_start.disabled_namespaces = vec!["sessions.start".into()];
        let err_start = env
            .invoke(&ctx_no_start, "branch", json!({ "id": cp_id }))
            .await
            .expect_err("disabled sessions.start must block ctx/branch");
        assert_eq!(err_start.name(), "CapabilityDisabledError");

        // Disabled sessions/prompt blocks ctx/branch when prompt is provided (without spawning a child).
        let mut ctx_no_prompt = env.call_ctx("sess_parent", Arc::clone(&pins));
        ctx_no_prompt.disabled_namespaces = vec!["sessions.prompt".into()];
        let err_prompt = env
            .invoke(
                &ctx_no_prompt,
                "branch",
                json!({ "id": cp_id, "prompt": "hello" }),
            )
            .await
            .expect_err("disabled sessions.prompt must block ctx/branch with prompt");
        assert_eq!(err_prompt.name(), "CapabilityDisabledError");
        assert!(
            env.sessions.list_sessions().0.is_empty(),
            "blocked branch must not spawn a child session"
        );
    }

    #[tokio::test]
    async fn ctx_checkpoints_bounds_brief_previews_and_slice_enforces_runner_json_budget() {
        let env = TestEnv::new();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        let ctx = env.call_ctx("sess_huge_briefs", Arc::clone(&pins));

        // 20 checkpoints each with a 110 KiB brief (would exceed 2.2 MiB un-truncated).
        let big_brief = "B".repeat(110 * 1024);
        let mut last_cp_id = String::new();
        for _ in 0..20 {
            let cp = env
                .invoke(
                    &ctx,
                    "checkpoint",
                    json!({ "brief": big_brief, "maxTokens": 40000, "rotate": false }),
                )
                .await
                .unwrap();
            last_cp_id = cp["id"].as_str().unwrap().to_owned();
        }

        // ctx/checkpoints returns bounded brief previews well below the 2 MiB runner frame cap.
        let list = env
            .invoke(&ctx, "checkpoints", json!({ "limit": 20 }))
            .await
            .unwrap();
        let arr = list.as_array().unwrap();
        assert_eq!(arr.len(), 20);
        let encoded_list = serde_json::to_vec(&list).unwrap();
        assert!(
            encoded_list.len() < 64 * 1024,
            "ctx/checkpoints list must stay compact, got {} bytes",
            encoded_list.len()
        );
        assert!(
            arr[0]["brief"].as_str().unwrap().len()
                <= crate::store::context::MAX_CHECKPOINT_LIST_BRIEF_BYTES,
            "list brief preview must be truncated"
        );
        // Full brief stays readable via ctx/inspect.
        let inspected = env
            .invoke(&ctx, "inspect", json!({ "id": last_cp_id }))
            .await
            .unwrap();
        assert_eq!(inspected["brief"].as_str().unwrap().len(), 110 * 1024);

        // ctx/slice pages frames cleanly and rejects 400 KiB of JSON-escaped control bytes with a targeted error.
        let ctx_ctrl = env.call_ctx("sess_ctrl_escape", Arc::clone(&pins));
        for i in 0..2 {
            env.store
                .append_context_frame(NewContextFrame {
                    session_id: "sess_ctrl_escape".into(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: Some(format!("ctrl-{i}")),
                    body: "\u{0000}".repeat(200 * 1024),
                    pinned: false,
                    refs: None,
                    created_at_ms: 100 + i,
                })
                .unwrap();
        }
        let err = env
            .invoke(&ctx_ctrl, "slice", json!({ "maxTokens": 120000 }))
            .await
            .expect_err("400 KiB control bytes expanding to >2.4 MiB JSON must be rejected");
        assert!(
            err.to_string().contains("JSON payload limit") || err.name() == "ResponseTooLarge",
            "expected targeted runner JSON limit error, got {err:?}"
        );

        // Verify ctx/slice pagination fields.
        let ctx_page = env.call_ctx("sess_slice_page", Arc::clone(&pins));
        for i in 0..5 {
            env.store
                .append_context_frame(NewContextFrame {
                    session_id: "sess_slice_page".into(),
                    channel_id: None,
                    kind: FrameKind::ReplEval,
                    summary: Some(format!("eval-{i}")),
                    body: format!("body-{i}"),
                    pinned: false,
                    refs: None,
                    created_at_ms: 100 + i,
                })
                .unwrap();
        }
        let p = env
            .invoke(&ctx_page, "slice", json!({ "offset": 1, "limit": 2 }))
            .await
            .unwrap();
        assert_eq!(p["totalFrames"], 5);
        assert_eq!(p["offset"], 1);
        assert_eq!(p["truncated"], true);
        assert_eq!(p["frames"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn ctx_inspect_orders_pinned_first_recent_chronological_and_rejects_invalid_order() {
        let env = TestEnv::new();
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        pins.set_for_test("pin_a", json!(1));
        pins.set_for_test("pin_b", json!(2));
        let ctx = env.call_ctx("sess_inspect_order", Arc::clone(&pins));

        let mut ids = Vec::with_capacity(56);
        for seq in 1..=56u64 {
            let f = env
                .store
                .append_context_frame(NewContextFrame {
                    session_id: "sess_inspect_order".into(),
                    channel_id: None,
                    kind: FrameKind::User,
                    summary: Some(format!("frame-{seq}")),
                    body: format!("body for frame {seq}"),
                    pinned: seq == 54,
                    refs: None,
                    created_at_ms: 1_000 + seq,
                })
                .unwrap();
            ids.push(f.id);
        }

        let cp = env
            .invoke(
                &ctx,
                "checkpoint",
                json!({ "brief": "56 frames with pin at 54", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_id = cp["id"].as_str().unwrap().to_owned();

        // Default order is pinned_first: seq 54 appears first on page 1, followed by newest unpinned.
        let page1 = env
            .invoke(
                &ctx,
                "inspect",
                json!({ "id": cp_id, "offset": 0, "limit": 20 }),
            )
            .await
            .unwrap();
        assert_eq!(page1["order"], "pinned_first");
        assert_eq!(page1["pinnedCount"], 1);
        assert_eq!(page1["pinsCount"], 2);
        assert_eq!(page1["totalFrames"], 56);
        assert_eq!(page1["offset"], 0);
        assert_eq!(page1["truncated"], true);
        let frames = page1["frames"].as_array().unwrap();
        assert_eq!(frames.len(), 20);
        assert_eq!(frames[0]["id"], ids[53]); // seq 54 (pinned)
        assert_eq!(frames[0]["pinned"], true);
        assert_eq!(frames[1]["id"], ids[55]); // seq 56
        assert_eq!(frames[2]["id"], ids[54]); // seq 55
        assert_eq!(frames[3]["id"], ids[52]); // seq 53

        // Explicit "recent": all frames newest-first.
        let recent = env
            .invoke(
                &ctx,
                "inspect",
                json!({ "id": cp_id, "limit": 5, "order": "recent" }),
            )
            .await
            .unwrap();
        assert_eq!(recent["order"], "recent");
        assert_eq!(recent["pinnedCount"], 1);
        let recent_ids: Vec<&str> = recent["frames"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            recent_ids,
            vec![
                ids[55].as_str(),
                ids[54].as_str(),
                ids[53].as_str(),
                ids[52].as_str(),
                ids[51].as_str(),
            ]
        );

        // Explicit "chronological": original oldest-first order preserved.
        let chrono = env
            .invoke(
                &ctx,
                "inspect",
                json!({ "id": cp_id, "limit": 20, "order": "chronological" }),
            )
            .await
            .unwrap();
        assert_eq!(chrono["order"], "chronological");
        assert_eq!(chrono["pinnedCount"], 1);
        let chrono_frames = chrono["frames"].as_array().unwrap();
        assert_eq!(chrono_frames.len(), 20);
        assert_eq!(chrono_frames[0]["id"], ids[0]); // seq 1
        assert_eq!(chrono_frames[19]["id"], ids[19]); // seq 20

        // Multiple pinned frames sort newest-first ahead of remaining unpinned frames.
        env.invoke(&ctx, "pin", json!({ "id": ids[9] }))
            .await
            .unwrap();
        let cp2 = env
            .invoke(
                &ctx,
                "checkpoint",
                json!({ "brief": "Two pins", "rotate": false }),
            )
            .await
            .unwrap();
        let multi = env
            .invoke(
                &ctx,
                "inspect",
                json!({ "id": cp2["id"].as_str().unwrap(), "limit": 5 }),
            )
            .await
            .unwrap();
        assert_eq!(multi["pinnedCount"], 2);
        let multi_ids: Vec<&str> = multi["frames"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            multi_ids,
            vec![
                ids[53].as_str(), // seq 54 (newer pin)
                ids[9].as_str(),  // seq 10 (older pin)
                ids[55].as_str(), // seq 56 (newest unpinned)
                ids[54].as_str(), // seq 55
                ids[52].as_str(), // seq 53
            ]
        );

        // Unknown, null, whitespace-padded, or non-string #:order values fail with InvalidArgs (no silent fallback).
        for bad_order in [
            json!("oldest"),
            json!(""),
            json!(" recent "),
            json!(null),
            json!(123),
        ] {
            let err = env
                .invoke(&ctx, "inspect", json!({ "id": cp_id, "order": bad_order }))
                .await
                .expect_err("invalid #:order must be rejected");
            assert!(
                matches!(err, CapabilityError::InvalidArgs { .. }),
                "expected InvalidArgs, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn ctx_branch_workspace_schema_matches_workspace_options_and_rejects_unknown_fields() {
        let env = TestEnv::new();
        let branch = env
            .catalog
            .get_by_api_path(&["ctx".into(), "branch".into()])
            .expect("ctx/branch registered");
        let ws_schema = &branch.meta().params_schema["properties"]["workspace"];
        assert_eq!(ws_schema["type"], "object");
        assert_eq!(ws_schema["additionalProperties"], false);
        let props = ws_schema["properties"].as_object().unwrap();
        assert!(props.contains_key("baseRef"));
        assert!(props.contains_key("task"));
        assert!(!props.contains_key("repo"));
        assert!(!props.contains_key("ttlMs"));
        let desc = ws_schema["description"].as_str().unwrap();
        assert!(
            desc.contains("cwd"),
            "description should mention cwd: {desc}"
        );
        assert!(
            !desc.contains("ttlMs"),
            "description must not advertise unsupported ttlMs: {desc}"
        );

        // Unknown workspace keys (e.g. repo / ttlMs) fail with InvalidArgs.
        let pins = Arc::new(crate::capabilities::workspace::Pins::default());
        env.store
            .append_context_frame(NewContextFrame {
                session_id: "sess_branch_schema".into(),
                channel_id: None,
                kind: FrameKind::User,
                summary: None,
                body: "checkpoint seed".into(),
                pinned: false,
                refs: None,
                created_at_ms: 100,
            })
            .unwrap();
        let ctx = env.call_ctx("sess_branch_schema", Arc::clone(&pins));
        let cp = env
            .invoke(
                &ctx,
                "checkpoint",
                json!({ "brief": "Seed", "rotate": false }),
            )
            .await
            .unwrap();
        let cp_id = cp["id"].as_str().unwrap();
        let err = env
            .invoke(
                &ctx,
                "branch",
                json!({
                    "id": cp_id,
                    "workspace": { "repo": "/workspace/demo", "ttlMs": 1000 }
                }),
            )
            .await
            .expect_err("ctx/branch must reject unsupported repo/ttlMs workspace keys");
        assert!(
            matches!(err, CapabilityError::InvalidArgs { .. }),
            "expected InvalidArgs, got {err:?}"
        );
    }
}
