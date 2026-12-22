//! One dispatcher for the local workbench and the scoped REPL surface.
use crate::{
    capability::{
        Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
    },
    comms::CommsHub,
    pool::{Acquire, Claimant, Fence, PoolFailure, WriterStatus},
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
) -> std::result::Result<PoolReply, PoolFailure> {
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
                        return Err(PoolError::InvalidRequest.into());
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
                    return Err(PoolError::Unsafe.into());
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
                return Err(PoolError::Busy.into());
            }
            return Ok(PoolReply::Granted { grant });
        }
        PoolRequest::Renew {
            slot_id,
            lease_id,
            ttl_ms,
        } => {
            if !matches!(caller, Caller::Admin) {
                return Err(PoolError::Unsafe.into());
            }
            manager.renew(slot_id, lease_id, ttl_ms).await?
        }
        PoolRequest::Release { slot_id, lease_id } => match &caller {
            Caller::Admin => {
                if !matches!(
                    find(&slot_id)?.state.owner(),
                    Some(LeaseOwner::External { .. })
                ) {
                    return Err(PoolError::StaleLease.into());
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
        PoolRequest::Reset {
            slot_id,
            expected_version,
            confirmed,
        } => {
            if !confirmed {
                return Err(PoolFailure::new(PoolError::InvalidRequest));
            }
            let slot = find(&slot_id)?;
            if !caller.cleanup(slot) {
                return Err(PoolFailure::new(PoolError::Unsafe));
            }
            drop(manager);
            runtime
                .reset_detailed(sessions, slot_id, expected_version, confirmed)
                .await?
        }
        PoolRequest::Refresh { slot_id } => {
            let slot = find(&slot_id)?;
            if !caller.cleanup(slot)
                && !matches!((&caller,slot.state.owner()),(Caller::Member{sid,..},Some(LeaseOwner::Session{session_id,..})) if session_id==sid)
            {
                return Err(PoolFailure::new(PoolError::Unsafe));
            }
            manager.refresh_at_detailed(slot_id, slot.version).await?
        }
        PoolRequest::Discard { confirm: false, .. } => {
            return Err(PoolFailure::new(PoolError::InvalidRequest));
        }
        PoolRequest::Land {
            slot_id,
            lease_id,
            session_id,
            expected_version: version,
            target_ref,
        } => {
            let slot = find(&slot_id)?;
            let head = slot
                .head_rev
                .clone()
                .ok_or_else(|| PoolFailure::new(PoolError::Changed))?;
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
                    manager.land_to_detailed(fence, head, target_ref).await?
                }
                (None, Some(sid)) if caller.cleanup(slot) => {
                    manager
                        .cleanup_bound_detailed(slot_id, sid, version, Some((head, target_ref)))
                        .await?
                }
                _ => return Err(PoolFailure::new(PoolError::InvalidRequest)),
            }
        }
        PoolRequest::Discard {
            slot_id,
            lease_id,
            session_id,
            expected_version: version,
            ..
        } => {
            let slot = find(&slot_id)?;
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
                    manager.discard_detailed(fence, true).await?
                }
                (None, Some(sid)) if caller.cleanup(slot) => {
                    manager
                        .cleanup_bound_detailed(slot_id, sid, version, None)
                        .await?
                }
                _ => return Err(PoolFailure::new(PoolError::InvalidRequest)),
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
        let error = |e: PoolFailure| CapabilityError::exec("WorkspaceError", e.message());
        let caller = Caller::resolve(&ctx.sessions, &ctx.comms, &ctx.session_id)
            .map_err(|e| error(PoolFailure::from(e)))?;
        args.as_object_mut()
            .ok_or_else(|| error(PoolFailure::new(PoolError::InvalidRequest)))?
            .insert("op".into(), json!(self.0.api_path[1]));
        let request = serde_json::from_value(args)
            .map_err(|_| error(PoolFailure::new(PoolError::InvalidRequest)))?;
        let reply = dispatch(&ctx.sessions, &ctx.comms, caller, request)
            .await
            .map_err(error)?;
        Ok(match reply {
            PoolReply::Snapshot { snapshot } => json!(snapshot),
            PoolReply::Granted { grant } => json!(grant),
            PoolReply::Updated { slot } => json!(slot),
            PoolReply::Failed { code, message } => {
                return Err(CapabilityError::exec(
                    "WorkspaceError",
                    if message.is_empty() {
                        code.to_string()
                    } else {
                        message
                    },
                ));
            }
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
            "Land a released version onto baseRef or an optional local targetRef using leaseId or authorized bound sessionId.",
            "slotId leaseId sessionId expectedVersion targetRef",
            "slotId expectedVersion",
        ),
        (
            "discard",
            "Discard a released version with explicit confirmation.",
            "slotId leaseId sessionId expectedVersion confirm",
            "slotId expectedVersion confirm",
        ),
        (
            "reset",
            "Reclaim a released dirty, quarantined, or ready slot as idle at current baseRef with explicit confirmation.",
            "slotId expectedVersion confirm",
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
        let positional = required.first().copied();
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
            arguments: Arguments::positional(positional.as_slice()),
        };
        catalog.register(Arc::new(WorkspaceOp(meta)));
    }
}

// Internally tagged pool variants retain snake_case fields even though the
// surrounding SlotSummary is camelCase. Nullable owner fields are never omitted.
fn slot_state_schema() -> Value {
    fn variant(kind: &str, mut properties: Value) -> Value {
        properties["kind"] = json!({"type": "string", "enum": [kind]});
        let required: Vec<_> = properties.as_object().unwrap().keys().collect();
        json!({"type": "object", "properties": properties, "required": required})
    }
    let text = json!({"type": "string"});
    let nullable = json!({"type": ["string", "null"]});
    let count = json!({"type": "integer", "minimum": 0});
    let owner = json!({"oneOf": [
        variant("session", json!({"session_id": text, "handle": nullable, "channel_id": nullable})),
        variant("external", json!({"client": text, "run_id": text, "expires_at_ms": count})),
    ]});
    json!({"oneOf": [
        variant("idle", json!({})),
        variant("leased", json!({
            "owner": owner, "task": text, "base_ref": text, "base_rev": text, "leased_at_ms": count,
        })),
        variant("ready_to_land", json!({
            "last_owner": owner, "task": text, "base_ref": text, "head_rev": text, "commit_count": count,
        })),
        variant("dirty", json!({
            "last_owner": owner, "task": text,
            "reason": {"type": "string", "enum": [
                "edits", "conflict", "drift", "writer_unverified", "missing", "incomplete", "unsafe"
            ]},
        })),
    ]})
}

fn slot_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "path", "version", "state", "baseRev", "headRev", "ahead", "observedAtMs", "busy", "sccache"],
        "properties": {
            "id": { "type": "string" },
            "path": { "type": "string" },
            "version": { "type": "integer" },
            "state": slot_state_schema(),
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

#[test]
fn slot_schemas_match_pool_replies() {
    use crate::capability::semantic::Type;
    let catalog = CapabilityCatalog::new();
    register(&catalog);
    let result = |op: &str| {
        let cap = catalog
            .get_by_api_path(&["workspaces".into(), op.into()])
            .unwrap();
        let meta = cap.meta();
        Type::result(&meta.api_path, &meta.result_key())
    };
    let owner = LeaseOwner::Session {
        session_id: "session-demo".into(),
        handle: None,
        channel_id: None,
    };
    let slots = [
        SlotState::Idle,
        SlotState::Leased {
            owner: owner.clone(),
            task: "review".into(),
            base_ref: "main".into(),
            base_rev: Revision("abc".into()),
            leased_at_ms: 10,
        },
        SlotState::ReadyToLand {
            last_owner: LeaseOwner::External {
                client: "demo".into(),
                run_id: "run-demo".into(),
                expires_at_ms: 20,
            },
            task: "review".into(),
            base_ref: "main".into(),
            head_rev: Revision("def".into()),
            commit_count: 2,
        },
        SlotState::Dirty {
            last_owner: owner,
            task: "review".into(),
            reason: DirtyReason::WriterUnverified,
        },
    ]
    .map(|state| SlotSummary {
        id: SlotId("slot-demo".into()),
        path: "/workspace/demo".into(),
        version: SlotVersion(1),
        state,
        base_rev: None,
        head_rev: None,
        head_subject: None,
        head_label: None,
        ahead: None,
        observed_at_ms: None,
        busy: false,
        sccache: SccacheStatus::Off,
    });
    for op in ["renew", "release", "refresh", "land", "discard", "reset"] {
        for slot in &slots {
            result(op).check(&json!(slot)).unwrap();
        }
    }
    let mut leased = json!(slots[1]);
    leased["state"]["owner"]
        .as_object_mut()
        .unwrap()
        .remove("handle");
    assert!(result("release").check(&leased).is_err());
    let snapshot = PoolSnapshot {
        epoch: "epoch-demo".into(),
        rev: 1,
        repos: vec![RepoSummary {
            id: RepoId("repo-demo".into()),
            repo: "/workspace/demo".into(),
            vcs: Vcs::Git,
            limit: 4,
            base_ref: None,
            sccache: None,
            overlay: vec![],
            run_cmd: None,
            slots: slots.into(),
        }],
    };
    let mut wire = json!(snapshot);
    result("list").check(&wire).unwrap();
    wire["repos"][0]["slots"][1]["state"]["kind"] = json!("idle");
    assert!(result("list").check(&wire).is_err());
}
