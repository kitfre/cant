//! Hub-side remote session tracking, event ingestion (`event_seq` dedup + usage logging),
//! control-plane context resolution, and disconnect/revocation interruption.

use super::{
    PendingPermission, SessionEntry, SessionManager, SessionRuntime, TurnAudience, TurnState,
};
use crate::capability::{CallContext, CallOrigin, CapabilityCatalog};
use crate::comms::{ManagedExit, SessionAdmission};
use crate::config::SessionGuest;
use crate::node::hub::NodeHub;
use crate::now_ms;
use crate::store::{SessionRow, StoreOp};
use crate::usage_log::{record_session_usage, SessionUsageRecord, TurnTokenUsage};
use cant_protocol::daemon::{
    AgentRole, Backend, DaemonEvent, NodeId, RemoteSessionEvent, SessionStatus, SessionSummary,
    SessionTurn, TurnMetrics,
};
use cant_protocol::pool::SlotId;
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

/// Live Hub binding for a session executing on a remote worker node.
#[derive(Debug, Clone)]
pub(crate) struct RemoteSessionBinding {
    pub node_id: NodeId,
    pub assignment_id: String,
    pub lease_epoch: u64,
    pub slot_id: Option<SlotId>,
    pub last_event_seq: u64,
    pub active_turn_seq: u64,
    pub turn_started_ms: Option<u64>,
    pub turn_tool_calls: u32,
    pub turn_tool_errors: u32,
    pub turn_usage: TurnTokenUsage,
    pub handle_turn: u64,
    pub language_id: String,
}

impl SessionManager {
    pub fn set_node_hub(&self, hub: Arc<NodeHub>) {
        let _ = self.node_hub.set(Arc::downgrade(&hub));
    }

    pub fn node_hub(&self) -> Option<Arc<NodeHub>> {
        self.node_hub.get().and_then(std::sync::Weak::upgrade)
    }

    pub(crate) fn comms(&self) -> &Arc<crate::comms::CommsHub> {
        &self.comms
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register_remote_session(
        self: &Arc<Self>,
        session_id: String,
        driver: String,
        cwd: String,
        model: Option<String>,
        channel_id: Option<String>,
        handle: Option<String>,
        parent_session_id: Option<String>,
        role: AgentRole,
        guest: Option<Backend>,
        admission: SessionAdmission,
        node_id: NodeId,
        node_name: String,
        assignment_id: String,
        lease_epoch: u64,
    ) -> Result<SessionSummary, String> {
        let cwd_path = PathBuf::from(&cwd);
        let parsed_driver = super::InteractiveDriver::parse(&driver)?;
        let default_guest = || {
            self.language
                .id
                .parse()
                .unwrap_or_else(|_| SessionGuest::from(crate::config::GuestId::Janet))
        };
        let (bound_channel, resolved_handle, bound_guest) = if let Some(ch_ref) =
            channel_id.as_deref()
        {
            let private_invite = admission == SessionAdmission::LocalAdmin
                && self.comms.channel_is_member_only(ch_ref);
            if private_invite
                && role == AgentRole::Steward
                && self.inner.lock().unwrap().bound_stewards(ch_ref) > 0
            {
                return Err(
                    "Room already has a steward. Stop or remove it before starting another.".into(),
                );
            }
            let effective_admission = if private_invite {
                SessionAdmission::LocalAdmin
            } else {
                SessionAdmission::Agent
            };
            let (id, bound_handle, bound_guest) = self
                .comms
                .bind_new_session_checked(
                    &session_id,
                    &cwd_path,
                    parsed_driver.harness_kind(),
                    handle.as_deref(),
                    ch_ref,
                    effective_admission,
                    |_, backend| {
                        Ok(backend
                            .map(SessionGuest::from)
                            .unwrap_or_else(default_guest))
                    },
                )
                .inspect_err(|_| self.comms.detach_peer(&session_id))?;
            (Some(id), Some(bound_handle), Some(bound_guest))
        } else {
            (None, handle, None)
        };

        let repl_guest = Some(
            guest
                .map(SessionGuest::from)
                .or(bound_guest)
                .unwrap_or_else(default_guest),
        );
        let language_id = match guest {
            Some(Backend::Native) => "native".to_owned(),
            Some(Backend::Janet) => "janet".to_owned(),
            Some(Backend::Lua) => "lua".to_owned(),
            Some(Backend::Monty) => "monty".to_owned(),
            Some(Backend::PsychoScript) => "psychoscript".to_owned(),
            None => self.language.id.to_owned(),
        };

        let summary = SessionSummary {
            id: session_id.clone(),
            driver: driver.clone(),
            cwd,
            model,
            available_models: Vec::new(),
            channel_id: bound_channel.clone(),
            handle: resolved_handle,
            parent_session_id,
            role,
            status: SessionStatus::Starting,
            last_error: None,
            resume_mode: None,
            interrupted_turn_seq: None,
            last_turn_metrics: None,
            context_usage: None,
            active_checkpoint_id: None,
            auto_rotate_percent: None,
            last_checkpoint_stats: None,
            node_id: Some(node_id.clone()),
            node_name: Some(node_name.clone()),
        };

        let now = now_ms();
        let entry = SessionEntry {
            guest_pinned: repl_guest.is_some(),
            guest_switch_note: None,
            repl_guest,
            imported_through: None,
            summary: summary.clone(),
            turns: Vec::new(),
            next_turn_seq: 0,
            system_prompt: None,
            driver_handle_json: None,
            resume_mode: None,
            created_at: now,
            runtime: SessionRuntime::default(),
            pending_permissions: HashMap::new(),
            pending_rotation: None,
            checkpoint_seed_pending: false,
            sample_origin: None,
            remote: Some(RemoteSessionBinding {
                node_id,
                assignment_id,
                lease_epoch,
                slot_id: None,
                last_event_seq: 0,
                active_turn_seq: 0,
                turn_started_ms: None,
                turn_tool_calls: 0,
                turn_tool_errors: 0,
                turn_usage: TurnTokenUsage::default(),
                handle_turn: 0,
                language_id,
            }),
        };

        {
            let mut inner = self.inner.lock().unwrap();
            inner.order.push(session_id.clone());
            inner.sessions.insert(session_id.clone(), entry);
        }

        if let Some(ref store) = self.store {
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                summary: summary.clone(),
                guest_pinned: repl_guest.is_some(),
                repl_guest,
                daemon_epoch_id: Some(store.daemon_epoch_id().to_owned()),
                driver_handle_json: None,
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                checkpoint_seed_pending: false,
                resume_mode: None,
                system_prompt: None,
                next_turn_seq: 0,
                created_at: now,
                updated_at: now,
            })));
        }

        self.emit(
            &session_id,
            DaemonEvent::SessionUpdated {
                session: summary.clone(),
            },
        );
        Ok(summary)
    }

    pub(crate) fn activate_remote_session(
        &self,
        session_id: &str,
        slot_id: Option<SlotId>,
    ) -> Option<SessionSummary> {
        let updated = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(session_id)?;
            entry.summary.status = SessionStatus::Idle;
            entry.summary.last_error = None;
            if let Some(ref mut remote) = entry.remote {
                remote.slot_id = slot_id;
            }
            self.visible_summary(entry)
        };
        self.emit(
            session_id,
            DaemonEvent::SessionUpdated {
                session: updated.clone(),
            },
        );
        Some(updated)
    }

    pub(crate) fn fail_remote_session_start(&self, session_id: &str) {
        let _ = self.comms.revoke_managed(session_id, ManagedExit::Remove);
        let removed = {
            let mut inner = self.inner.lock().unwrap();
            inner.order.retain(|id| id != session_id);
            inner.sessions.remove(session_id)
        };
        if removed.is_some() {
            if let Some(ref store) = self.store {
                store.send(StoreOp::DeleteSession(session_id.to_owned()));
            }
            self.emit(
                session_id,
                DaemonEvent::SessionRemoved {
                    session_id: session_id.to_owned(),
                },
            );
        }
    }

    /// Ingest a sequenced `SessionEvent` forwarded from `node_id`, enforcing exact
    /// `(node_id, assignment_id, lease_epoch)` ownership and monotonic `event_seq` deduplication.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn apply_remote_session_event(
        &self,
        assignment_id: &str,
        lease_epoch: u64,
        node_id: &NodeId,
        allow_private_rooms: bool,
        event_seq: u64,
        turn_seq: u64,
        event: RemoteSessionEvent,
    ) -> Result<bool, String> {
        let mut emit_events: Vec<(String, DaemonEvent)> = Vec::new();
        let mut channel_post: Option<(String, PathBuf, String, String)> = None;
        struct PendingUsage {
            session_id: String,
            turn_seq: u64,
            role: AgentRole,
            driver: String,
            model: String,
            language: String,
            channel_id: Option<String>,
            usage: TurnTokenUsage,
            handle_turn: u64,
            context_tokens: Option<u64>,
            context_percent: Option<f64>,
            tool_calls: u32,
            tool_errors: u32,
            turn_ms: u64,
        }
        let mut usage_record: Option<PendingUsage> = None;

        {
            let mut inner = self.inner.lock().unwrap();
            let Some((session_id, entry)) = inner.sessions.iter_mut().find_map(|(sid, e)| {
                let matches = e.remote.as_ref().is_some_and(|r| {
                    r.assignment_id == assignment_id
                        && r.lease_epoch == lease_epoch
                        && &r.node_id == node_id
                });
                matches.then(|| (sid.clone(), e))
            }) else {
                return Err("stale or unknown remote assignment".into());
            };

            let remote = entry.remote.as_mut().expect("checked remote binding");
            if event_seq <= remote.last_event_seq {
                // Monotonic dedup: ignore replayed or out-of-order events.
                return Ok(false);
            }
            remote.last_event_seq = event_seq;

            match event {
                RemoteSessionEvent::Delta { text } => {
                    if entry.summary.status == SessionStatus::Idle
                        || entry.summary.status == SessionStatus::Starting
                    {
                        entry.summary.status = SessionStatus::Running;
                        remote.turn_started_ms.get_or_insert_with(now_ms);
                    }
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionDelta {
                            reply_position: None,
                            session_id: session_id.clone(),
                            text,
                        },
                    ));
                }
                RemoteSessionEvent::Progress { status, detail } => {
                    let next_status = match status.as_str() {
                        "running" => SessionStatus::Running,
                        "idle" => SessionStatus::Idle,
                        "waiting_permission" => SessionStatus::WaitingPermission,
                        "error" => SessionStatus::Error,
                        _ => entry.summary.status,
                    };
                    entry.summary.status = next_status;
                    if let Some(d) = detail {
                        if next_status == SessionStatus::Error {
                            entry.summary.last_error = Some(d);
                        }
                    }
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionUpdated {
                            session: self.visible_summary(entry),
                        },
                    ));
                }
                RemoteSessionEvent::Activity {
                    call_id,
                    kind,
                    summary,
                    code,
                    language,
                    output,
                    is_error,
                } => {
                    remote.turn_tool_calls = remote.turn_tool_calls.saturating_add(1);
                    if is_error {
                        remote.turn_tool_errors = remote.turn_tool_errors.saturating_add(1);
                    }
                    let ts = now_ms();
                    if let Some(ref store) = self.store {
                        store.send(StoreOp::InsertActivity {
                            session_id: session_id.clone(),
                            turn_seq,
                            call_id: call_id.clone(),
                            kind: kind.clone(),
                            summary: summary.clone(),
                            code: code.clone(),
                            language: language.clone(),
                            output: output.clone(),
                            display: None,
                            is_error,
                            timestamp_ms: ts,
                        });
                    }
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionActivity {
                            session_id: session_id.clone(),
                            summary,
                            active: false,
                            call_id,
                            tool_name: Some(kind),
                            code,
                            language,
                            output,
                            display: None,
                        },
                    ));
                }
                RemoteSessionEvent::PermissionRequest { mut request } => {
                    // Stamp Hub-authoritative session_id & handle; never trust node-supplied identity.
                    request.session_id = session_id.clone();
                    request.handle = entry.summary.handle.clone();
                    request.requested_at_ms = Some(now_ms());
                    let req_id = request.request_id.clone();
                    entry.pending_permissions.insert(
                        req_id,
                        PendingPermission {
                            request: request.clone(),
                            rpc_id: Value::Null,
                        },
                    );
                    entry.summary.status = SessionStatus::WaitingPermission;
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionPermissionRequested { request },
                    ));
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionUpdated {
                            session: self.visible_summary(entry),
                        },
                    ));
                }
                RemoteSessionEvent::ObservedModel { model } => {
                    entry.summary.model = Some(model);
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionUpdated {
                            session: self.visible_summary(entry),
                        },
                    ));
                }
                RemoteSessionEvent::ContextUsage { usage } => {
                    entry.summary.context_usage = Some(usage);
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionUpdated {
                            session: self.visible_summary(entry),
                        },
                    ));
                }
                RemoteSessionEvent::TurnTokenUsage {
                    input_tokens,
                    output_tokens,
                    cache_read_tokens,
                    cache_write_tokens,
                } => {
                    remote.turn_usage.saturating_add_assign(TurnTokenUsage {
                        input_tokens,
                        output_tokens,
                        thinking_tokens: 0,
                        cache_read_tokens,
                        cache_write_tokens,
                        total_tokens: input_tokens.saturating_add(output_tokens),
                        cost_usd: None,
                    });
                }
                RemoteSessionEvent::TurnComplete { text } => {
                    let now = now_ms();
                    let effective_seq = if turn_seq > 0 {
                        turn_seq
                    } else {
                        entry.next_turn_seq.saturating_add(1)
                    };
                    // Allocate a distinct monotonic sequence number for the assistant turn so it
                    // never collides with the user prompt turn (which already took `turn_seq`).
                    let assistant_seq = entry.next_turn_seq.max(effective_seq).saturating_add(1);
                    entry.next_turn_seq = assistant_seq;
                    let turn = SessionTurn {
                        seq: assistant_seq,
                        role: "assistant".into(),
                        text: text.clone(),
                        timestamp_ms: now,
                        metrics: None,
                    };
                    entry.turns.push(turn.clone());
                    SessionEntry::trim_history(&mut entry.turns, None);
                    entry.summary.status = SessionStatus::Idle;
                    entry.runtime.turn = TurnState::Idle;

                    if let Some(ref store) = self.store {
                        store.send(StoreOp::InsertTurn {
                            session_id: session_id.clone(),
                            next_turn_seq: entry.next_turn_seq,
                            turn,
                            audience: TurnAudience::Direct,
                        });
                    }

                    if let Some(ch_id) = entry.summary.channel_id.clone() {
                        if !text.trim().is_empty() {
                            channel_post = Some((
                                session_id.clone(),
                                PathBuf::from(&entry.summary.cwd),
                                ch_id,
                                text.clone(),
                            ));
                        }
                    }

                    let turn_ms = remote
                        .turn_started_ms
                        .take()
                        .map(|s| now.saturating_sub(s))
                        .unwrap_or(0);
                    remote.handle_turn = remote.handle_turn.saturating_add(1);
                    let usage = std::mem::take(&mut remote.turn_usage);
                    let tool_calls = std::mem::take(&mut remote.turn_tool_calls);
                    let tool_errors = std::mem::take(&mut remote.turn_tool_errors);
                    let ctx_tokens = entry.summary.context_usage.as_ref().map(|c| c.used_tokens);
                    let ctx_pct = entry.summary.context_usage.as_ref().map(|c| c.percent());

                    if usage.has_activity() {
                        usage_record = Some(PendingUsage {
                            session_id: session_id.clone(),
                            turn_seq: effective_seq,
                            role: entry.summary.role,
                            driver: entry.summary.driver.clone(),
                            model: entry.summary.model.clone().unwrap_or_default(),
                            language: remote.language_id.clone(),
                            channel_id: entry.summary.channel_id.clone(),
                            usage,
                            handle_turn: remote.handle_turn,
                            context_tokens: ctx_tokens,
                            context_percent: ctx_pct,
                            tool_calls,
                            tool_errors,
                            turn_ms,
                        });
                    }

                    let metrics = TurnMetrics {
                        turn_seq: effective_seq,
                        init_ms: None,
                        ttft_ms: None,
                        first_text_ms: None,
                        tool_calls,
                        tool_exec_ms: 0,
                        turn_total_ms: turn_ms,
                    };
                    entry.summary.last_turn_metrics = Some(metrics.clone());
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionTurnCompleted {
                            session_id: session_id.clone(),
                            metrics,
                        },
                    ));
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionUpdated {
                            session: self.visible_summary(entry),
                        },
                    ));
                }
                RemoteSessionEvent::Exited { reason } => {
                    entry.summary.status = if reason.is_some() {
                        SessionStatus::Error
                    } else {
                        SessionStatus::Stopped
                    };
                    entry.summary.last_error = reason;
                    entry.runtime.turn = TurnState::Idle;
                    emit_events.push((
                        session_id.clone(),
                        DaemonEvent::SessionUpdated {
                            session: self.visible_summary(entry),
                        },
                    ));
                }
            }
        }

        if let Some((sid, cwd_path, ch_id, body)) = channel_post {
            if allow_private_rooms || !self.comms.channel_is_member_only(&ch_id) {
                let _ = self.comms.send_message(&sid, &cwd_path, &ch_id, body);
            }
        }

        if let Some(rec) = usage_record {
            let data_dir = self.store.as_ref().and_then(|s| s.data_dir());
            let channel_name = rec
                .channel_id
                .as_deref()
                .and_then(|id| self.usage_channel_name(id));
            record_session_usage(
                data_dir,
                SessionUsageRecord {
                    session_id: &rec.session_id,
                    turn_seq: rec.turn_seq,
                    role: rec.role,
                    driver: &rec.driver,
                    model: &rec.model,
                    language: &rec.language,
                    channel_id: rec.channel_id.as_deref(),
                    channel_name: channel_name.as_deref(),
                    usage: rec.usage,
                    handle_turn: Some(rec.handle_turn),
                    rotated: None,
                    context_tokens: rec.context_tokens,
                    context_percent: rec.context_percent,
                    tool_calls: Some(rec.tool_calls),
                    tool_errors: Some(rec.tool_errors),
                    turn_ms: Some(rec.turn_ms),
                    tool_ms: None,
                },
            );
        }

        for (sid, ev) in emit_events {
            self.emit(&sid, ev);
        }
        Ok(true)
    }

    /// Mark all active remote sessions bound to `node_id` as `Interrupted`.
    pub(crate) fn interrupt_remote_sessions_for_node(
        &self,
        node_id: &NodeId,
        reason: &str,
    ) -> Vec<String> {
        let mut updates = Vec::new();
        let mut ids = Vec::new();
        {
            let mut inner = self.inner.lock().unwrap();
            for (sid, entry) in &mut inner.sessions {
                let matches_node = entry.remote.as_ref().is_some_and(|r| &r.node_id == node_id);
                if matches_node
                    && !matches!(
                        entry.summary.status,
                        SessionStatus::Stopped | SessionStatus::Error
                    )
                {
                    entry.summary.status = SessionStatus::Interrupted;
                    entry.summary.last_error = Some(reason.to_owned());
                    entry.pending_permissions.clear();
                    ids.push(sid.clone());
                    updates.push((sid.clone(), self.visible_summary(entry)));
                }
            }
        }
        for (sid, summary) in updates {
            self.emit(&sid, DaemonEvent::SessionUpdated { session: summary });
        }
        ids
    }

    /// Mark a single remote session as `Interrupted` (e.g. after Hub boot grace expiry).
    /// Rehydrate a `RemoteSessionBinding` onto a SQLite-hydrated `SessionEntry` during Hub boot
    /// grace so a reconnecting node resumes events, control calls, and prompts seamlessly.
    /// Returns `Some(channel_id)` when the session was rehydrated, or `None` if absent/terminal.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn rehydrate_remote_session(
        &self,
        session_id: &str,
        node_id: NodeId,
        node_name: String,
        assignment_id: String,
        lease_epoch: u64,
        slot_id: Option<SlotId>,
        last_event_seq: u64,
    ) -> Option<Option<String>> {
        let mut inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get_mut(session_id)?;
        if matches!(
            entry.summary.status,
            SessionStatus::Stopped | SessionStatus::Error
        ) {
            return None;
        }
        let language_id = entry
            .repl_guest
            .map(|g| g.as_str().to_owned())
            .unwrap_or_else(|| self.language.id.to_owned());
        entry.summary.node_id = Some(node_id.clone());
        entry.summary.node_name = Some(node_name);
        entry.remote = Some(RemoteSessionBinding {
            node_id,
            assignment_id,
            lease_epoch,
            slot_id,
            last_event_seq,
            active_turn_seq: entry.next_turn_seq,
            turn_started_ms: None,
            turn_tool_calls: 0,
            turn_tool_errors: 0,
            turn_usage: TurnTokenUsage::default(),
            handle_turn: 0,
            language_id,
        });
        Some(entry.summary.channel_id.clone())
    }

    /// Restore a boot-grace remote session back to `Idle` when its worker node reconnects and
    /// reconciles the matching `(node_id, assignment_id, lease_epoch)`.
    pub(crate) fn resume_reconciled_remote_session(
        &self,
        session_id: &str,
        node_id: &NodeId,
        assignment_id: &str,
        lease_epoch: u64,
        allow_from_boot_grace: bool,
    ) -> Option<u64> {
        let (last_event_seq, updated) = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner.sessions.get_mut(session_id)?;
            let last_event_seq = entry.remote.as_ref().and_then(|r| {
                (&r.node_id == node_id
                    && r.assignment_id == assignment_id
                    && r.lease_epoch == lease_epoch)
                    .then_some(r.last_event_seq)
            })?;
            let updated = match entry.summary.status {
                SessionStatus::Stopped | SessionStatus::Error => return None,
                SessionStatus::Interrupted | SessionStatus::Hibernated
                    if !allow_from_boot_grace =>
                {
                    return None;
                }
                SessionStatus::Interrupted
                | SessionStatus::Hibernated
                | SessionStatus::Starting => {
                    entry.summary.status = SessionStatus::Idle;
                    entry.summary.last_error = None;
                    Some(self.visible_summary(entry))
                }
                _ => None,
            };
            (last_event_seq, updated)
        };
        if let Some(summary) = updated {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
        Some(last_event_seq)
    }

    pub(crate) fn interrupt_remote_session(&self, session_id: &str, reason: &str) {
        let updated = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            ) {
                return;
            }
            entry.summary.status = SessionStatus::Interrupted;
            entry.summary.last_error = Some(reason.to_owned());
            entry.pending_permissions.clear();
            self.visible_summary(entry)
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: updated });
    }

    /// Build a Hub-authoritative `CallContext` for a live remote session's `ControlTools` /
    /// `ControlCall` request. Never trusts node-supplied session IDs, roles, handles, or rooms.
    pub(crate) fn control_context_for_remote_session(
        self: &Arc<Self>,
        catalog: &Arc<CapabilityCatalog>,
        session_id: &str,
        disabled_namespaces: Vec<String>,
    ) -> Result<(CallContext, Option<AgentRole>, Option<String>), String> {
        let (cwd, driver, role, channel_id, repl_guest) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'"))?;
            if entry.remote.is_none() {
                return Err("Session is not a remote assignment".into());
            }
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error | SessionStatus::Interrupted
            ) {
                return Err(format!(
                    "Remote session '{session_id}' is not active ({:?})",
                    entry.summary.status
                ));
            }
            (
                entry.summary.cwd.clone(),
                entry.summary.driver.clone(),
                entry.summary.role,
                entry.summary.channel_id.clone(),
                entry.repl_guest,
            )
        };
        let language = self.managed_language(repl_guest).unwrap_or(self.language);
        let ctx = CallContext {
            cwd: cwd.into(),
            session_id: session_id.to_owned(),
            worker_driver: driver,
            disabled_namespaces,
            origin: CallOrigin::Control {
                launch: None,
                language,
            },
            catalog: Arc::clone(catalog),
            comms: Arc::clone(&self.comms),
            jobs: Arc::clone(&self.jobs),
            sessions: Arc::clone(self),
            env: Default::default(),
            file_coverage: Default::default(),
            outputs: Default::default(),
            pins: Default::default(),
            extra_capabilities: Default::default(),
        };
        Ok((ctx, Some(role), channel_id))
    }
}
