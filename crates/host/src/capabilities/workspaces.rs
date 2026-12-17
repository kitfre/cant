//! One dispatcher for the local workbench and the scoped Steel surface.
use crate::{
    capability::{
        ArgumentMode, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
    },
    comms::CommsHub,
    pool::{Acquire, Claimant, Fence, WriterStatus},
    sessions::{CleanupAuthority, SessionManager},
};
use cant_protocol::pool::*;
use serde_json::{json, Map, Value};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

type Result<T> = std::result::Result<T, PoolError>;

pub(crate) enum Caller {
    Admin,
    Member {
        sid: String,
        generation: u64,
        room: String,
        steward: bool,
        mounts: Vec<PathBuf>,
        handle: Option<String>,
    },
}

impl Caller {
    pub(crate) fn resolve(sessions: &SessionManager, comms: &CommsHub, sid: &str) -> Result<Self> {
        let live = sessions.live_summary(sid);
        let session = live.as_ref().map(|(s, _)| s);
        let channel = session.and_then(|s| s.channel_id.as_deref());
        let context = channel.and_then(|id| comms.skill_context(sid, id));
        let authority = CleanupAuthority::resolve(
            sid,
            session,
            Some(crate::comms::infer_harness(sid)),
            channel.filter(|_| context.is_some()),
        );
        if matches!(authority, CleanupAuthority::Operator) {
            return Ok(Self::Admin);
        }
        let (_, paths) = context.ok_or(PoolError::Unsafe)?;
        Ok(Self::Member {
            sid: sid.to_owned(),
            generation: live.as_ref().ok_or(PoolError::Unsafe)?.1,
            room: channel.ok_or(PoolError::Unsafe)?.to_owned(),
            steward: matches!(authority, CleanupAuthority::Steward),
            mounts: paths.into_iter().map(Into::into).collect(),
            handle: session.and_then(|s| s.handle.clone()),
        })
    }

    pub(crate) fn same_runtime(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Admin, Self::Admin) => true,
            (
                Self::Member {
                    sid,
                    generation,
                    room,
                    ..
                },
                Self::Member {
                    sid: b,
                    generation: g,
                    room: r,
                    ..
                },
            ) => sid == b && generation == g && room == r,
            _ => false,
        }
    }

    pub(crate) fn can_start_in(&self, id: &str) -> bool {
        match self {
            Self::Admin => true,
            Self::Member { room, .. } => room == id,
        }
    }
    fn mounted(&self, repo: &Path) -> bool {
        match self {
            Self::Admin => true,
            Self::Member { mounts, .. } => mounts.iter().any(|m| m == repo),
        }
    }
    pub(crate) fn repo<'a>(&self, snap: &'a PoolSnapshot, path: &Path) -> Result<&'a RepoSummary> {
        snap.repos
            .iter()
            .find(|r| r.repo == path && self.mounted(path))
            .ok_or(PoolError::NotFound)
    }
    fn visible(&self, slot: &SlotSummary) -> bool {
        match self {
            Self::Admin => true,
            Self::Member { room, sid, .. } => match slot.state.owner() {
                Some(LeaseOwner::Session {
                    session_id,
                    channel_id,
                    ..
                }) => session_id == sid || channel_id.as_ref() == Some(room),
                None => true,
                _ => false,
            },
        }
    }
    fn cleanup(&self, slot: &SlotSummary) -> bool {
        matches!(self, Self::Admin)
            || matches!((self,slot.state.owner()),(Self::Member{room,steward:true,..},Some(LeaseOwner::Session{channel_id:Some(id),..})) if id==room)
    }
}

pub(crate) async fn dispatch(
    sessions: &SessionManager,
    comms: &CommsHub,
    caller: Caller,
    request: PoolRequest,
) -> Result<PoolReply> {
    let runtime = sessions.pool();
    if matches!(request, PoolRequest::Acquire { .. }) {
        drop(sessions.admit().map_err(|_| PoolError::Busy)?);
    }
    let manager = runtime.manager()?;
    let snapshot = manager.snapshot();
    let find = |slot: &SlotId| {
        snapshot
            .repos
            .iter()
            .filter(|r| caller.mounted(&r.repo))
            .flat_map(|r| &r.slots)
            .find(|s| s.id == *slot && caller.visible(s))
            .ok_or(PoolError::NotFound)
    };
    let landing = matches!(request, PoolRequest::Land { .. });
    let slot = match request {
        PoolRequest::List { repo } => {
            let mut snapshot = (*snapshot).clone();
            snapshot.repos.retain_mut(|r| {
                r.slots.retain(|s| caller.visible(s));
                caller.mounted(&r.repo) && repo.as_ref().is_none_or(|p| *p == r.repo)
            });
            return Ok(PoolReply::Snapshot { snapshot });
        }
        PoolRequest::Acquire {
            repo,
            task,
            base_ref,
            client,
            run_id,
            ttl_ms,
        } => {
            let source = caller.repo(&snapshot, &repo)?;
            let claimant = match &caller {
                Caller::Admin => Claimant::External {
                    client: client.unwrap_or_else(|| "local".into()),
                    run_id: run_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
                    ttl_ms: ttl_ms.unwrap_or(300_000),
                },
                Caller::Member {
                    sid, room, handle, ..
                } => {
                    if client.is_some() || run_id.is_some() || ttl_ms.is_some() {
                        return Err(PoolError::InvalidRequest);
                    }
                    Claimant::Session {
                        session_id: sid.clone(),
                        handle: handle.clone(),
                        channel_id: Some(room.clone()),
                        bind_cwd: false,
                    }
                }
            };
            let mut grant = manager
                .acquire(Acquire {
                    repo: source.id.clone(),
                    task: task.unwrap_or_else(|| "Workspace".into()),
                    base_ref,
                    claimant,
                })
                .await?;
            if let Caller::Member { sid, .. } = &caller {
                grant = runtime.register(sid, grant, false)?;
                if !Caller::resolve(sessions, comms, sid)
                    .is_ok_and(|c| caller.same_runtime(&c) && c.mounted(&repo))
                {
                    drop(manager);
                    runtime
                        .release(sid, &grant.slot_id, &grant.lease_id)
                        .await?;
                    return Err(PoolError::Unsafe);
                }
            }
            if sessions.admit().is_err() {
                // The actor may have been doing VCS work across the cutoff.
                match &caller {
                    Caller::Member { sid, .. } => runtime.undelivered(sid, grant),
                    Caller::Admin => {
                        // Keep the original request permit through rollback: new
                        // manager permits may already be fenced by shutdown.
                        manager
                            .release(grant.slot_id, grant.lease_id, WriterStatus::Quiescent)
                            .await?;
                    }
                }
                return Err(PoolError::Busy);
            }
            return Ok(PoolReply::Granted { grant });
        }
        PoolRequest::Renew {
            slot_id,
            lease_id,
            ttl_ms,
        } => {
            if !matches!(caller, Caller::Admin) {
                return Err(PoolError::Unsafe);
            }
            manager.renew(slot_id, lease_id, ttl_ms).await?
        }
        PoolRequest::Release { slot_id, lease_id } => match &caller {
            Caller::Admin => {
                if !matches!(
                    find(&slot_id)?.state.owner(),
                    Some(LeaseOwner::External { .. })
                ) {
                    return Err(PoolError::StaleLease);
                }
                // External release is an explicit attestation: all writers exited.
                manager
                    .release(slot_id, lease_id, WriterStatus::Quiescent)
                    .await?
            }
            Caller::Member { sid, .. } => {
                drop(manager);
                runtime.release(sid, &slot_id, &lease_id).await?
            }
        },
        // Reset is handled only at the local operator socket boundary.
        PoolRequest::Reset { .. } => return Err(PoolError::Unsafe),
        PoolRequest::Refresh { slot_id } => {
            let slot = find(&slot_id)?;
            if !caller.cleanup(slot)
                && !matches!((&caller,slot.state.owner()),(Caller::Member{sid,..},Some(LeaseOwner::Session{session_id,..})) if session_id==sid)
            {
                return Err(PoolError::Unsafe);
            }
            manager.refresh_at(slot_id, slot.version).await?
        }
        PoolRequest::Discard { confirm: false, .. } => return Err(PoolError::InvalidRequest),
        PoolRequest::Land {
            slot_id,
            lease_id,
            session_id,
            expected_version: version,
        }
        | PoolRequest::Discard {
            slot_id,
            lease_id,
            session_id,
            expected_version: version,
            ..
        } => {
            let slot = find(&slot_id)?;
            let head = if landing {
                Some(slot.head_rev.clone().ok_or(PoolError::Changed)?)
            } else {
                None
            };
            match (lease_id, session_id) {
                (Some(id), None) => {
                    let lease = match &caller {
                        Caller::Admin => id,
                        Caller::Member { sid, .. } => runtime.credential(sid, &slot_id, &id)?,
                    };
                    let fence = Fence {
                        slot: slot_id,
                        lease,
                        version,
                    };
                    if let Some(head) = head {
                        manager.land(fence, head).await?
                    } else {
                        manager.discard(fence, true).await?
                    }
                }
                (None, Some(sid)) if caller.cleanup(slot) => {
                    manager.cleanup_bound(slot_id, sid, version, head).await?
                }
                _ => return Err(PoolError::InvalidRequest),
            }
        }
    };
    runtime.prune_idle_alias(&slot);
    Ok(PoolReply::Updated { slot })
}

struct WorkspaceOp(CapabilityMeta);
#[async_trait::async_trait]
impl Capability for WorkspaceOp {
    fn delivery_rollback(
        &self,
        ctx: &CallContext,
        result: &Value,
    ) -> Option<crate::capability::DeliveryRollback> {
        if self.0.api_path[1] != "acquire" {
            return None;
        }
        let grant: LeaseGrant = serde_json::from_value(result.clone()).ok()?;
        let runtime = ctx.sessions.pool().clone();
        let sid = ctx.session_id.clone();
        Some(Box::new(move || runtime.undelivered(&sid, grant)))
    }
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }
    async fn call(
        &self,
        ctx: &CallContext,
        mut args: Value,
    ) -> std::result::Result<Value, CapabilityError> {
        let error = |e: PoolError| CapabilityError::exec("WorkspaceError", e.to_string());
        let caller = Caller::resolve(&ctx.sessions, &ctx.comms, &ctx.session_id).map_err(error)?;
        args.as_object_mut()
            .ok_or_else(|| error(PoolError::InvalidRequest))?
            .insert("op".into(), json!(self.0.api_path[1]));
        let request = serde_json::from_value(args).map_err(|_| error(PoolError::InvalidRequest))?;
        let reply = dispatch(&ctx.sessions, &ctx.comms, caller, request)
            .await
            .map_err(error)?;
        Ok(match reply {
            PoolReply::Snapshot { snapshot } => json!(snapshot),
            PoolReply::Granted { grant } => json!(grant),
            PoolReply::Updated { slot } => json!(slot),
            PoolReply::Failed { code, .. } => return Err(error(code)),
        })
    }
}

pub fn register(catalog: &CapabilityCatalog) {
    for (op, desc, fields, required) in [
        ("list", "List visible pooled workspaces.", "repo", ""),
        (
            "acquire",
            "Lease a configured source repository without rebinding this session.",
            "repo task baseRef client runId ttlMs",
            "repo",
        ),
        (
            "renew",
            "Renew an external workspace lease.",
            "slotId leaseId ttlMs",
            "slotId leaseId ttlMs",
        ),
        (
            "release",
            "Release a lease after stopping all external writers.",
            "slotId leaseId",
            "slotId leaseId",
        ),
        (
            "land",
            "Land a released version using leaseId or authorized bound sessionId.",
            "slotId leaseId sessionId expectedVersion",
            "slotId expectedVersion",
        ),
        (
            "discard",
            "Discard a released version with explicit confirmation.",
            "slotId leaseId sessionId expectedVersion confirm",
            "slotId expectedVersion confirm",
        ),
        (
            "refresh",
            "Reinspect an unleased workspace without resetting it.",
            "slotId",
            "slotId",
        ),
    ] {
        let properties: Map<String, Value> = fields
            .split_whitespace()
            .map(|name| {
                let kind = match name {
                    "expectedVersion" | "ttlMs" => "integer",
                    "confirm" => "boolean",
                    _ => "string",
                };
                (name.into(), json!({"type":kind}))
            })
            .collect();
        let required: Vec<_> = required.split_whitespace().collect();
        let positional: Vec<_> = required.iter().take(1).collect();
        let keywords: Map<String, Value> = [
            ("baseRef", "base-ref"),
            ("runId", "run-id"),
            ("ttlMs", "ttl-ms"),
            ("expectedVersion", "expected-version"),
            ("sessionId", "session-id"),
            ("leaseId", "lease-id"),
        ]
        .into_iter()
        .filter(|(k, _)| properties.contains_key(*k))
        .map(|(k, v)| (k.into(), json!(v)))
        .collect();
        let result_schema = match op {
            "list" => pool_snapshot_schema(),
            "acquire" => lease_grant_schema(),
            _ => slot_summary_schema(),
        };
        let meta = CapabilityMeta {
            tool_name: format!("__cant_workspaces_{op}"),
            api_path: vec!["workspaces".into(), op.into()],
            description: desc.into(),
            params_schema: json!({"type":"object","additionalProperties":false,"properties":properties,"required":required}),
            result_schema,
            argument_mode: ArgumentMode::Single,
            language_hints: Map::from_iter([(
                "steel".into(),
                json!({"positional":positional,"keywords":keywords}),
            )]),
        };
        catalog.register(Arc::new(WorkspaceOp(meta)));
    }
}

fn slot_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "path", "version", "state", "baseRev", "headRev", "ahead", "observedAtMs", "busy", "sccache"],
        "properties": {
            "id": { "type": "string" },
            "path": { "type": "string" },
            "version": { "type": "integer" },
            "state": {
                "type": "object",
                "required": ["kind"],
                "properties": {
                    "kind": { "type": "string", "enum": ["idle", "leased", "ready_to_land", "dirty"] }
                }
            },
            "baseRev": { "type": ["string", "null"] },
            "headRev": { "type": ["string", "null"] },
            "headSubject": { "type": "string" },
            "headLabel": { "type": "string" },
            "ahead": { "type": ["integer", "null"] },
            "observedAtMs": { "type": ["integer", "null"] },
            "busy": { "type": "boolean" },
            "sccache": { "type": "string", "enum": ["active", "off", "unavailable"] }
        }
    })
}

fn pool_snapshot_schema() -> Value {
    json!({
        "type": "object",
        "required": ["epoch", "rev", "repos"],
        "properties": {
            "epoch": { "type": "string" },
            "rev": { "type": "integer" },
            "repos": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["id", "repo", "vcs", "limit", "baseRef", "sccache", "overlay", "runCmd", "slots"],
                    "properties": {
                        "id": { "type": "string" },
                        "repo": { "type": "string" },
                        "vcs": { "type": "string", "enum": ["jj", "git"] },
                        "limit": { "type": "integer" },
                        "baseRef": { "type": ["string", "null"] },
                        "sccache": { "type": ["string", "null"] },
                        "overlay": { "type": "array", "items": { "type": "string" } },
                        "runCmd": { "type": ["array", "null"], "items": { "type": "string" } },
                        "slots": { "type": "array", "items": slot_summary_schema() }
                    }
                }
            }
        }
    })
}

fn lease_grant_schema() -> Value {
    json!({
        "type": "object",
        "required": ["slotId", "path", "baseRev", "leaseId", "env", "expiresAtMs"],
        "properties": {
            "slotId": { "type": "string" },
            "path": { "type": "string" },
            "baseRev": { "type": "string" },
            "leaseId": { "type": "string" },
            "env": { "type": "object", "additionalProperties": { "type": "string" } },
            "expiresAtMs": { "type": ["integer", "null"] }
        }
    })
}
