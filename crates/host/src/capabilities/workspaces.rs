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
    pub(crate) fn mounted(&self, repo: &Path) -> bool {
        match self {
            Self::Admin => true,
            Self::Member { mounts, .. } => {
                let canon = std::fs::canonicalize(repo).ok();
                mounts
                    .iter()
                    .any(|m| m == repo || canon.as_ref().is_some_and(|c| m == c))
            }
        }
    }
    pub(crate) fn can_manage_repo(&self, repo: &Path) -> bool {
        match self {
            Self::Admin => true,
            Self::Member { steward: true, .. } => self.mounted(repo),
            _ => false,
        }
    }
    fn can_edit_slot(&self, slot: &SlotSummary) -> bool {
        self.cleanup(slot)
            || matches!(
                (self, slot.state.owner()),
                (
                    Self::Member { sid, .. },
                    Some(LeaseOwner::Session { session_id, .. })
                ) if session_id == sid
            )
    }
    pub(crate) fn repo<'a>(&self, snap: &'a PoolSnapshot, path: &Path) -> Result<&'a RepoSummary> {
        let canon = std::fs::canonicalize(path).ok();
        snap.repos
            .iter()
            .find(|r| {
                (r.repo == path || canon.as_ref().is_some_and(|c| r.repo == *c))
                    && self.mounted(&r.repo)
            })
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

fn filter_snapshot(
    caller: &Caller,
    mut snapshot: PoolSnapshot,
    repo: Option<&Path>,
) -> PoolSnapshot {
    snapshot.repos.retain_mut(|r| {
        let keep = caller.mounted(&r.repo) && repo.is_none_or(|p| r.repo == p);
        if keep {
            r.slots.retain(|s| caller.visible(s));
        }
        keep
    });
    snapshot
        .unavailable_repos
        .retain(|u| caller.mounted(&u.repo) && repo.is_none_or(|p| u.repo == p));
    snapshot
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
    match request {
        PoolRequest::List { repo } => {
            let snapshot = runtime.snapshot_or_empty()?;
            Ok(PoolReply::Snapshot {
                snapshot: filter_snapshot(&caller, snapshot, repo.as_deref()),
            })
        }
        PoolRequest::UpsertRepo {
            repo,
            slots,
            base_ref,
            sccache,
            overlay,
            run_cmd,
        } => {
            if !caller.can_manage_repo(&repo) {
                return Err(PoolFailure::new(PoolError::Unsafe));
            }
            if (run_cmd.is_some() || overlay.is_some()) && !matches!(caller, Caller::Admin) {
                return Err(PoolFailure::new(PoolError::Unsafe));
            }
            let manager = runtime.ensure_manager().await?;
            let snapshot = manager
                .upsert_repo_detailed(repo, slots, base_ref, sccache, overlay, run_cmd)
                .await?;
            Ok(PoolReply::Snapshot {
                snapshot: filter_snapshot(&caller, snapshot, None),
            })
        }
        PoolRequest::RemoveRepo { repo, prune_disk } => {
            if !caller.can_manage_repo(&repo) {
                return Err(PoolFailure::new(PoolError::Unsafe));
            }
            if let Caller::Member { room, .. } = &caller {
                let target_canon = std::fs::canonicalize(&repo).unwrap_or_else(|_| repo.clone());
                let used_by_other_room = comms.list_channels(None, true).into_iter().any(|ch| {
                    ch.id != *room
                        && !ch.closed
                        && ch.archived_at.is_none()
                        && ch.workspaces.iter().any(|w| {
                            let wp = Path::new(&w.path);
                            wp == repo
                                || wp == target_canon
                                || std::fs::canonicalize(wp).is_ok_and(|wc| wc == target_canon)
                        })
                });
                if used_by_other_room {
                    return Err(PoolFailure::new(PoolError::Busy));
                }
            }
            let manager = runtime.manager()?;
            let snapshot = manager.remove_repo_detailed(repo, prune_disk).await?;
            Ok(PoolReply::Snapshot {
                snapshot: filter_snapshot(&caller, snapshot, None),
            })
        }
        PoolRequest::Acquire {
            repo,
            task,
            base_ref,
            client,
            run_id,
            ttl_ms,
        } => {
            let manager = runtime.ensure_manager().await?;
            let snapshot = manager.snapshot();
            let source = match caller.repo(&snapshot, &repo) {
                Ok(found) => found.clone(),
                Err(PoolError::NotFound) if caller.can_manage_repo(&repo) && repo.is_dir() => {
                    let updated = manager
                        .upsert_repo_detailed(repo.clone(), None, None, None, None, None)
                        .await?;
                    caller.repo(&updated, &repo)?.clone()
                }
                Err(e) => return Err(PoolFailure::from(e)),
            };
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
            Ok(PoolReply::Granted { grant })
        }
        other => {
            let manager = runtime.manager()?;
            let snapshot = runtime.merged_snapshot(&manager);
            let find_with_repo = |slot: &SlotId| {
                snapshot
                    .repos
                    .iter()
                    .filter(|r| caller.mounted(&r.repo))
                    .find_map(|r| {
                        r.slots
                            .iter()
                            .find(|s| s.id == *slot && caller.visible(s))
                            .map(|s| (r, s))
                    })
                    .ok_or(PoolError::NotFound)
            };
            let find = |slot: &SlotId| find_with_repo(slot).map(|(_, s)| s);
            let slot = match other {
                PoolRequest::List { .. }
                | PoolRequest::Acquire { .. }
                | PoolRequest::UpsertRepo { .. }
                | PoolRequest::RemoveRepo { .. } => unreachable!(),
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
                        match lease_id {
                            Some(id) => {
                                manager
                                    .release(slot_id, id, WriterStatus::Quiescent)
                                    .await?
                            }
                            None => {
                                manager
                                    .release_admin(slot_id, WriterStatus::Quiescent)
                                    .await?
                            }
                        }
                    }
                    Caller::Member { sid, .. } => {
                        let id = lease_id.ok_or(PoolError::InvalidRequest)?;
                        drop(manager);
                        runtime.release(sid, &slot_id, &id).await?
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
                    if let Some(node_id) = slot.node_id.clone() {
                        let hub = sessions
                            .node_hub()
                            .ok_or_else(|| PoolFailure::new(PoolError::Unsupported))?;
                        drop(manager);
                        return hub
                            .remote_slot_reset(&node_id, slot_id, expected_version, confirmed)
                            .await;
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
                    if let Some(node_id) = slot.node_id.clone() {
                        let hub = sessions
                            .node_hub()
                            .ok_or_else(|| PoolFailure::new(PoolError::Unsupported))?;
                        drop(manager);
                        return hub.remote_slot_refresh(&node_id, slot_id).await;
                    }
                    manager.refresh_at_detailed(slot_id, slot.version).await?
                }
                PoolRequest::EditSlot {
                    slot_id,
                    expected_version,
                    task,
                    base_ref,
                } => {
                    let slot = find(&slot_id)?;
                    if !caller.can_edit_slot(slot) {
                        return Err(PoolFailure::new(PoolError::Unsafe));
                    }
                    manager
                        .edit_slot_detailed(slot_id, expected_version, task, base_ref)
                        .await?
                }
                PoolRequest::RemoveSlot {
                    slot_id,
                    expected_version,
                    confirm,
                } => {
                    let slot = find(&slot_id)?;
                    if !caller.cleanup(slot) {
                        return Err(PoolFailure::new(PoolError::Unsafe));
                    }
                    let updated = manager
                        .remove_slot_detailed(slot_id, expected_version, confirm)
                        .await?;
                    return Ok(PoolReply::Snapshot {
                        snapshot: filter_snapshot(&caller, updated, None),
                    });
                }
                PoolRequest::Diff { slot_id, max_bytes } => {
                    let slot = find(&slot_id)?;
                    if let Some(node_id) = slot.node_id.clone() {
                        let slot_cloned = slot.clone();
                        let hub = sessions
                            .node_hub()
                            .ok_or_else(|| PoolFailure::new(PoolError::Unsupported))?;
                        drop(manager);
                        return hub
                            .remote_slot_diff(&node_id, &slot_cloned, max_bytes)
                            .await;
                    }
                    let diff = manager.diff_slot_detailed(slot_id, max_bytes).await?;
                    return Ok(PoolReply::Diff {
                        slot_id: diff.slot_id,
                        base_ref: diff.base_ref,
                        base_rev: diff.base_rev,
                        head_rev: diff.head_rev,
                        stat: diff.stat,
                        diff: diff.diff,
                        truncated: diff.truncated,
                    });
                }
                PoolRequest::ReadFile {
                    slot_id,
                    rel_path,
                    offset,
                    limit,
                } => {
                    let slot = find(&slot_id)?;
                    if let Some(node_id) = slot.node_id.clone() {
                        let hub = sessions
                            .node_hub()
                            .ok_or_else(|| PoolFailure::new(PoolError::Unsupported))?;
                        drop(manager);
                        return hub
                            .remote_slot_read_file(&node_id, slot_id, rel_path, offset, limit)
                            .await;
                    }
                    let file = manager
                        .read_file_detailed(slot_id, rel_path, offset, limit)
                        .await?;
                    return Ok(PoolReply::FileContent {
                        content: file.content,
                        truncated: file.truncated,
                        total_lines: file.total_lines,
                    });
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
                    let (hub_repo, slot) = find_with_repo(&slot_id)?;
                    if slot.node_id.is_some() {
                        if !caller.cleanup(slot) {
                            return Err(PoolFailure::new(PoolError::Unsafe));
                        }
                        let hub_repo_cloned = hub_repo.clone();
                        let slot_cloned = slot.clone();
                        let hub = sessions
                            .node_hub()
                            .ok_or_else(|| PoolFailure::new(PoolError::Unsupported))?;
                        drop(manager);
                        return hub
                            .remote_slot_land(&hub_repo_cloned, &slot_cloned, version, target_ref)
                            .await;
                    }
                    match (lease_id, session_id) {
                        (Some(id), None) => {
                            let head = slot
                                .head_rev
                                .clone()
                                .ok_or_else(|| PoolFailure::new(PoolError::Changed))?;
                            let lease = match &caller {
                                Caller::Admin => id,
                                Caller::Member { sid, .. } => {
                                    runtime.credential(sid, &slot_id, &id)?
                                }
                            };
                            let fence = Fence {
                                slot: slot_id,
                                lease,
                                version,
                            };
                            manager.land_to_detailed(fence, head, target_ref).await?
                        }
                        (None, Some(sid)) if caller.cleanup(slot) => {
                            let leased_to_sid = matches!(
                                &slot.state,
                                SlotState::Leased {
                                    owner: LeaseOwner::Session { session_id, .. },
                                    ..
                                } if session_id == &sid
                            );
                            if leased_to_sid {
                                if slot.version != version {
                                    return Err(PoolFailure::new(PoolError::Changed));
                                }
                                drop(manager);
                                sessions.hibernate_idle_for_land_settled(&sid).await?;
                                let manager = runtime.manager()?;
                                let fresh_snap = manager.snapshot();
                                let settled = fresh_snap
                                    .repos
                                    .iter()
                                    .flat_map(|r| &r.slots)
                                    .find(|s| s.id == slot_id)
                                    .ok_or_else(|| PoolFailure::new(PoolError::NotFound))?;
                                let (settled_ver, settled_head) = match &settled.state {
                                    SlotState::ReadyToLand { head_rev, .. } => {
                                        (settled.version, head_rev.clone())
                                    }
                                    _ => return Err(PoolFailure::new(PoolError::Changed)),
                                };
                                manager
                                    .cleanup_bound_detailed(
                                        slot_id,
                                        sid,
                                        settled_ver,
                                        Some((settled_head, target_ref)),
                                    )
                                    .await?
                            } else {
                                let head = slot
                                    .head_rev
                                    .clone()
                                    .ok_or_else(|| PoolFailure::new(PoolError::Changed))?;
                                manager
                                    .cleanup_bound_detailed(
                                        slot_id,
                                        sid,
                                        version,
                                        Some((head, target_ref)),
                                    )
                                    .await?
                            }
                        }
                        (None, None)
                            if matches!(caller, Caller::Admin)
                                && matches!(
                                    slot.state.owner(),
                                    Some(LeaseOwner::External { .. })
                                ) =>
                        {
                            let head = slot
                                .head_rev
                                .clone()
                                .ok_or_else(|| PoolFailure::new(PoolError::Changed))?;
                            manager
                                .cleanup_external_detailed(
                                    slot_id,
                                    version,
                                    Some((head, target_ref)),
                                )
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
                                Caller::Member { sid, .. } => {
                                    runtime.credential(sid, &slot_id, &id)?
                                }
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
                        (None, None)
                            if matches!(caller, Caller::Admin)
                                && matches!(
                                    slot.state.owner(),
                                    Some(LeaseOwner::External { .. })
                                ) =>
                        {
                            manager
                                .cleanup_external_detailed(slot_id, version, None)
                                .await?
                        }
                        _ => return Err(PoolFailure::new(PoolError::InvalidRequest)),
                    }
                }
            };
            runtime.prune_idle_alias(&slot);
            Ok(PoolReply::Updated { slot })
        }
    }
}

struct WorkspaceOp {
    meta: CapabilityMeta,
    wire_op: &'static str,
}

#[async_trait::async_trait]
impl Capability for WorkspaceOp {
    fn delivery_rollback(
        &self,
        ctx: &CallContext,
        result: &Value,
    ) -> Option<crate::capability::DeliveryRollback> {
        if self.wire_op != "acquire" {
            return None;
        }
        let grant: LeaseGrant = serde_json::from_value(result.clone()).ok()?;
        let runtime = ctx.sessions.pool().clone();
        let sid = ctx.session_id.clone();
        Some(Box::new(move || runtime.undelivered(&sid, grant)))
    }
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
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
            .insert("op".into(), json!(self.wire_op));
        let request = serde_json::from_value(args)
            .map_err(|_| error(PoolFailure::new(PoolError::InvalidRequest)))?;
        let reply = dispatch(&ctx.sessions, &ctx.comms, caller, request)
            .await
            .map_err(error)?;
        Ok(match reply {
            PoolReply::Snapshot { snapshot } => json!(snapshot),
            PoolReply::Granted { grant } => json!(grant),
            PoolReply::Updated { slot } => json!(slot),
            PoolReply::Diff {
                slot_id,
                base_ref,
                base_rev,
                head_rev,
                stat,
                diff,
                truncated,
            } => json!({
                "slotId": slot_id,
                "baseRef": base_ref,
                "baseRev": base_rev,
                "headRev": head_rev,
                "stat": stat,
                "diff": diff,
                "truncated": truncated,
            }),
            PoolReply::FileContent {
                content,
                truncated,
                total_lines,
            } => json!({
                "content": content,
                "truncated": truncated,
                "totalLines": total_lines,
            }),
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
    for (api_name, wire_op, desc, fields, required) in [
        ("list", "list", "List visible pooled workspaces.", "repo", ""),
        (
            "acquire",
            "acquire",
            "Lease a source repository (auto-enrolling valid mounted git/jj repos) without rebinding this session.",
            "repo task baseRef client runId ttlMs",
            "repo",
        ),
        (
            "renew",
            "renew",
            "Renew an external workspace lease.",
            "slotId leaseId ttlMs",
            "slotId leaseId ttlMs",
        ),
        (
            "release",
            "release",
            "Release a lease after stopping all external writers.",
            "slotId leaseId",
            "slotId",
        ),
        (
            "land",
            "land",
            "Land a reviewed slot onto baseRef (auto-restacking when baseRef moved, or auto-hibernating an idle bound session) or an optional local targetRef.",
            "slotId leaseId sessionId expectedVersion targetRef",
            "slotId expectedVersion",
        ),
        (
            "discard",
            "discard",
            "Discard a released version with explicit confirmation.",
            "slotId leaseId sessionId expectedVersion confirm",
            "slotId expectedVersion confirm",
        ),
        (
            "reset",
            "reset",
            "Reclaim a released dirty, quarantined, or ready slot as idle at current baseRef with explicit confirmation.",
            "slotId expectedVersion confirm",
            "slotId expectedVersion confirm",
        ),
        (
            "refresh",
            "refresh",
            "Reinspect an unleased workspace without resetting it.",
            "slotId",
            "slotId",
        ),
        (
            "upsertRepo",
            "upsert_repo",
            "Enroll or update a repository's live workspace pool configuration without restarting Cant. Overlay entries accept mode `copy` (immutable), `seed` (rebuildable copy re-seeded on reset/recycle), or `symlink`.",
            "repo slots baseRef sccache overlay runCmd",
            "repo",
        ),
        (
            "removeRepo",
            "remove_repo",
            "Unenroll a repository from the live workspace pool when all of its slots are idle.",
            "repo pruneDisk",
            "repo",
        ),
        (
            "editSlot",
            "edit_slot",
            "Edit a non-idle slot's task label and/or baseRef at its reviewed version.",
            "slotId expectedVersion task baseRef",
            "slotId expectedVersion",
        ),
        (
            "removeSlot",
            "remove_slot",
            "Permanently remove an idle slot checkout from disk and local pool state.",
            "slotId expectedVersion confirm",
            "slotId expectedVersion confirm",
        ),
        (
            "diff",
            "diff",
            "Read a bounded stat + unified diff for a workspace slot without mutating its state.",
            "slotId maxBytes",
            "slotId",
        ),
        (
            "readFile",
            "read_file",
            "Read a bounded UTF-8 line slice of a relative file strictly inside a workspace slot.",
            "slotId relPath offset limit",
            "slotId relPath",
        ),
    ] {
        let properties: Map<String, Value> = fields
            .split_whitespace()
            .map(|name| {
                let schema = match name {
                    "expectedVersion" | "ttlMs" | "slots" | "maxBytes" | "offset" | "limit" => {
                        json!({"type": "integer"})
                    }
                    "confirm" | "pruneDisk" => json!({"type": "boolean"}),
                    "overlay" => json!({
                        "type": "array",
                        "items": {
                            "type": "object",
                            "required": ["path"],
                            "properties": {
                                "path": {"type": "string"},
                                "mode": {"type": "string", "enum": ["copy", "symlink"]}
                            }
                        }
                    }),
                    "runCmd" => json!({"type": "array", "items": {"type": "string"}}),
                    _ => json!({"type": "string"}),
                };
                (name.into(), schema)
            })
            .collect();
        let required: Vec<_> = required.split_whitespace().collect();
        let positional = required.first().copied();
        let result_schema = match wire_op {
            "list" | "upsert_repo" | "remove_repo" | "remove_slot" => pool_snapshot_schema(),
            "acquire" => lease_grant_schema(),
            "diff" => slot_diff_schema(),
            "read_file" => slot_file_content_schema(),
            _ => slot_summary_schema(),
        };
        let meta = CapabilityMeta {
            tool_name: format!("__cant_workspaces_{wire_op}"),
            api_path: vec!["workspaces".into(), api_name.into()],
            description: desc.into(),
            params_schema: json!({"type":"object","additionalProperties":false,"properties":properties,"required":required}),
            result_schema,
            arguments: Arguments::positional(positional.as_slice()),
        };
        catalog.register(Arc::new(WorkspaceOp { meta, wire_op }));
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
                "edits", "conflict", "drift", "writer_unverified", "missing", "incomplete", "unsafe", "fenced"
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
            "sccache": { "type": "string", "enum": ["active", "off", "unavailable"] },
            "nodeId": { "type": "string" },
            "nodeName": { "type": "string" },
            "nodeLabels": { "type": "array", "items": { "type": "string" } },
            "nodeStatus": { "type": "string", "enum": ["online", "degraded", "offline", "revoked"] }
        }
    })
}

fn node_summary_schema() -> Value {
    json!({
        "type": "object",
        "required": ["id", "name", "status", "os", "arch", "cpuCores", "memoryGib", "allowPrivateRooms", "activeSessions", "lastSeenMs"],
        "properties": {
            "id": { "type": "string" },
            "name": { "type": "string" },
            "status": { "type": "string", "enum": ["online", "degraded", "offline", "revoked"] },
            "os": { "type": "string" },
            "arch": { "type": "string" },
            "cpuCores": { "type": "integer", "minimum": 0 },
            "memoryGib": { "type": "integer", "minimum": 0 },
            "gpu": { "type": "string" },
            "drivers": { "type": "array", "items": { "type": "string" } },
            "backends": { "type": "array", "items": { "type": "string", "enum": ["janet", "psychoscript", "monty", "lua", "native"] } },
            "toolchains": { "type": "array", "items": { "type": "string" } },
            "labels": { "type": "array", "items": { "type": "string" } },
            "allowPrivateRooms": { "type": "boolean" },
            "allowedRepos": { "type": "array", "items": { "type": "string" } },
            "activeSessions": { "type": "integer", "minimum": 0 },
            "lastSeenMs": { "type": "integer", "minimum": 0 }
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
                        "repoKey": { "type": "string" },
                        "rootCommit": { "type": "string" },
                        "repo": { "type": "string" },
                        "vcs": { "type": "string", "enum": ["jj", "git"] },
                        "limit": { "type": "integer" },
                        "baseRef": { "type": ["string", "null"] },
                        "sccache": { "type": ["string", "null"] },
                        "overlay": { "type": "array", "items": { "type": "string" } },
                        "overlayEntries": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "required": ["path", "mode"],
                                "properties": {
                                    "path": { "type": "string" },
                                    "mode": { "type": "string", "enum": ["copy", "symlink", "seed"] }
                                }
                            }
                        },
                        "runCmd": { "type": ["array", "null"], "items": { "type": "string" } },
                        "slots": { "type": "array", "items": slot_summary_schema() }
                    }
                }
            },
            "unavailableRepos": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["repo", "reason"],
                    "properties": {
                        "repo": { "type": "string" },
                        "reason": { "type": "string" }
                    }
                }
            },
            "nodes": {
                "type": "array",
                "items": node_summary_schema()
            }
        }
    })
}

fn slot_file_content_schema() -> Value {
    json!({
        "type": "object",
        "required": ["content", "truncated", "totalLines"],
        "properties": {
            "content": { "type": "string" },
            "truncated": { "type": "boolean" },
            "totalLines": { "type": "integer", "minimum": 0 }
        }
    })
}

fn slot_diff_schema() -> Value {
    json!({
        "type": "object",
        "required": ["slotId", "baseRef", "baseRev", "headRev", "stat", "diff", "truncated"],
        "properties": {
            "slotId": { "type": "string" },
            "baseRef": { "type": "string" },
            "baseRev": { "type": ["string", "null"] },
            "headRev": { "type": ["string", "null"] },
            "stat": { "type": "string" },
            "diff": { "type": "string" },
            "truncated": { "type": "boolean" }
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
        node_id: None,
        node_name: None,
        node_labels: Vec::new(),
        node_status: None,
    });
    for op in [
        "renew", "release", "refresh", "land", "discard", "reset", "editSlot",
    ] {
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
            repo_key: None,
            root_commit: None,
            repo: "/workspace/demo".into(),
            vcs: Vcs::Git,
            limit: 4,
            base_ref: None,
            sccache: None,
            overlay: vec!["local/libdemo.a".into()],
            overlay_entries: vec![crate::config::OverlayEntry {
                path: "local/libdemo.a".into(),
                mode: crate::config::OverlayMode::Seed,
            }],
            run_cmd: None,
            slots: slots.into(),
        }],
        unavailable_repos: vec![UnavailableRepo {
            repo: "/workspace/missing".into(),
            reason: "directory not found".into(),
        }],
        nodes: vec![],
    };
    let mut wire = json!(snapshot);
    for op in ["list", "upsertRepo", "removeRepo", "removeSlot"] {
        result(op).check(&wire).unwrap();
    }
    wire["repos"][0]["slots"][1]["state"]["kind"] = json!("idle");
    assert!(result("list").check(&wire).is_err());
    let diff_reply = json!({
        "slotId": "slot-demo",
        "baseRef": "trunk",
        "baseRev": "abc",
        "headRev": "def",
        "stat": "1 file changed",
        "diff": "+hi\n",
        "truncated": false
    });
    result("diff").check(&diff_reply).unwrap();
    let file_reply = json!({
        "content": "fn main() {}",
        "truncated": false,
        "totalLines": 1
    });
    result("readFile").check(&file_reply).unwrap();
}
