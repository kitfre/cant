//! Quota failover resolution, activity notices, pause fallback, and backup-driver handoff.

use super::*;

impl SessionManager {
    pub(super) fn resolve_quota_failover(
        &self,
        session_id: &str,
        current_driver: InteractiveDriver,
        active_observed_model: Option<&str>,
    ) -> Result<Option<(InteractiveDriver, String)>, String> {
        let cfg = self.context_config_policy();
        let Some(fallback) = cfg.validated_session_fallback() else {
            return Ok(None);
        };
        let target_driver = InteractiveDriver::from_name(&fallback.driver)?;
        let target_model = fallback.model.trim().to_string();
        let inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get(session_id) else {
            return Ok(None);
        };
        if target_driver == current_driver
            && (entry
                .summary
                .model
                .as_deref()
                .is_some_and(|m| model_matches_strict(m, &target_model))
                || active_observed_model.is_some_and(|m| model_matches_strict(m, &target_model)))
        {
            return Ok(None);
        }
        let switched = (target_driver != current_driver).then_some(target_driver);
        if entry.imported_through.is_some() && switched.is_some() {
            return Err("cannot switch native drivers for an imported conversation".into());
        }
        self.check_janet_entry(entry, switched)?;
        Ok(Some((target_driver, target_model)))
    }

    pub(super) fn emit_failover_activity(
        &self,
        session_id: &str,
        turn_seq: u64,
        from_driver: &str,
        from_model: Option<&str>,
        to_driver: &str,
        to_model: &str,
    ) {
        let summary = format!(
            "Auto-switched to backup {to_driver}/{to_model} after {from_driver} quota exhaustion"
        );
        let output = match from_model {
            Some(m) if !m.is_empty() => format!(
                "Primary {from_driver}/{m} hit provider quota; switched to backup {to_driver}/{to_model} and retried turn."
            ),
            _ => format!(
                "Primary {from_driver} hit provider quota; switched to backup {to_driver}/{to_model} and retried turn."
            ),
        };
        let call_id = format!("failover-{turn_seq}");
        if let Some(store) = &self.store {
            store.send(StoreOp::InsertActivity {
                session_id: session_id.to_owned(),
                turn_seq,
                call_id: Some(call_id.clone()),
                kind: "model_failover".into(),
                summary: summary.clone(),
                code: None,
                language: None,
                output: Some(output.clone()),
                display: None,
                is_error: false,
                timestamp_ms: now_ms(),
            });
        }
        self.emit(
            session_id,
            DaemonEvent::SessionActivity {
                session_id: session_id.to_owned(),
                summary,
                active: false,
                call_id: Some(call_id),
                tool_name: Some("model_failover".into()),
                code: None,
                language: None,
                output: Some(output),
                display: None,
            },
        );
    }

    pub(super) fn pause_with_quota_error(
        &self,
        session_id: &str,
        generation: u64,
        status: SessionStatus,
        error: String,
        handoff_stamp: Option<TurnStamp>,
        completed_metrics: Option<cant_protocol::daemon::TurnMetrics>,
    ) {
        let policy = self.context_config_policy();
        let mut guard = self.gate();
        if !self.continuing(&mut guard) {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get(session_id).filter(|e| {
            e.runtime.generation == generation
                && e.summary.status != SessionStatus::Stopped
                && e.runtime.active()
        }) else {
            return;
        };
        let redacted = redact(error);
        let handoff = handoff_stamp.and_then(|stamp| {
            self.handoff_candidate(&inner, session_id, stamp, &[], "", Some(&redacted))
        });
        let mut updated = entry.summary.clone();
        updated.status = status;
        updated.last_error = Some(redacted.clone());
        Self::enrich_summary_with(&policy, &mut updated, entry.imported_through.is_some());
        let row = self.store.as_ref().map(|store| {
            let mut row = entry.to_store_row(Some(store.daemon_epoch_id().to_owned()));
            row.summary = updated.clone();
            row
        });
        let keep_cwd_rotation = entry
            .pending_rotation
            .as_ref()
            .is_some_and(|p| p.cwd_change);
        let commit = |notice: Option<StoreOp>| {
            if let Some(store) = &self.store {
                let mut ops = vec![StoreOp::UpsertSession(Box::new(row.clone().unwrap()))];
                if !keep_cwd_rotation {
                    ops.push(StoreOp::SetPendingRotation {
                        session_id: session_id.into(),
                        checkpoint_id: None,
                    });
                }
                ops.extend(notice);
                store.commit(StoreOp::Atomic(ops))?;
            }
            Ok(())
        };
        let committed = match handoff {
            Some(candidate) => self.comms.commit_handoff(candidate, commit),
            None => commit(None),
        };
        if committed.is_err() {
            return;
        }
        let entry = inner.sessions.get_mut(session_id).unwrap();
        entry.runtime.auto_paused = true;
        if !keep_cwd_rotation {
            entry.pending_rotation = None;
        }
        entry.summary = updated;
        if let Some(metrics) = completed_metrics {
            entry.summary.last_turn_metrics = Some(metrics.clone());
            self.emit(
                session_id,
                DaemonEvent::SessionTurnCompleted {
                    session_id: session_id.into(),
                    metrics,
                },
            );
        }
        self.publish_summary(entry);
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn perform_quota_failover_handoff(
        mgr: &Arc<Self>,
        session_id: &str,
        runtime_gen: u64,
        stamp: TurnStamp,
        current_driver: InteractiveDriver,
        target_driver: InteractiveDriver,
        target_model: String,
        quota_code: &'static str,
        restore_checkpoint_seed: bool,
        retry_cmd: SessionCommand,
        proc: InteractiveBackend,
        push_guard: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) {
        let _ = proc.shutdown().await;
        drop(push_guard);
        let ctx_cfg = mgr.context_config_policy();
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) {
            return;
        }
        let switched_driver = (target_driver != current_driver).then_some(target_driver);
        let (prev_state, overflow) = {
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
            {
                return;
            }
            let Some(live) = entry.runtime.take_live() else {
                return;
            };
            let prev_state = (
                entry.summary.driver.clone(),
                entry.summary.model.clone(),
                entry.driver_handle_json.clone(),
                entry.resume_mode.clone(),
                entry.summary.resume_mode,
                entry.summary.available_models.clone(),
                entry.checkpoint_seed_pending,
            );
            entry.summary.status = SessionStatus::Hibernated;
            entry.pending_rotation = None;
            entry.change_model(switched_driver, target_model.clone());
            if restore_checkpoint_seed {
                entry.checkpoint_seed_pending = true;
            }
            Self::enrich_summary_with(
                &ctx_cfg,
                &mut entry.summary,
                entry.imported_through.is_some(),
            );
            entry.persist(mgr.store.as_deref());
            if let Some(ref store) = mgr.store {
                store.send(StoreOp::SetPendingRotation {
                    session_id: session_id.to_owned(),
                    checkpoint_id: None,
                });
            }
            (prev_state, live.overflow)
        };
        let mut all_queued = Reservations::new();
        all_queued.push_back(mgr.admitted(session_id, retry_cmd));
        while let Ok(command) = cmd_rx.try_recv() {
            all_queued.push_back(command);
        }
        for command in overflow {
            all_queued.push_back(command);
        }
        let mut pending = Vec::with_capacity(all_queued.len().min(SESSION_INBOX_CAPACITY));
        while pending.len() < SESSION_INBOX_CAPACITY {
            let Some(cmd) = all_queued.pop_front() else {
                break;
            };
            pending.push(cmd);
        }
        let origin = FailoverOrigin {
            turn_seq: stamp.seq,
            from_driver: current_driver.name(),
            from_model: prev_state.1.clone(),
            to_driver: target_driver.name(),
            to_model: target_model.clone(),
            quota_code,
            handoff_stamp: stamp,
        };
        let handoff = Handoff {
            init: ticket,
            pending,
            overflow: all_queued,
            failover_origin: Some(Box::new(origin)),
        };
        if let Err(err) = mgr.resume_locked(session_id, WakeIntent::Internal, Some(handoff)) {
            if stop.is_cancelled() {
                return;
            }
            let (
                prev_driver,
                prev_model,
                prev_handle,
                prev_rm,
                prev_summary_rm,
                prev_models,
                prev_seed_pending,
            ) = prev_state;
            let msg = redact(format!(
                "{}{quota_code}; auto-failover to {}/{} failed: {err}",
                coordination::QUOTA_PAUSE,
                target_driver.name(),
                target_model,
            ));
            let snapshot = {
                let mut inner = mgr.inner.lock().unwrap();
                let eligible = inner.sessions.get(session_id).is_some_and(|e| {
                    e.runtime.generation == runtime_gen
                        && e.runtime.live.is_none()
                        && e.summary.status != SessionStatus::Stopped
                });
                if !eligible {
                    None
                } else {
                    let handoff =
                        mgr.handoff_candidate(&inner, session_id, stamp, &[], "", Some(&msg));
                    let entry = inner.sessions.get_mut(session_id).unwrap();
                    let in_room = entry.summary.channel_id.is_some();
                    entry.summary.driver = prev_driver;
                    entry.summary.model = prev_model;
                    entry.set_driver_handle(prev_handle);
                    entry.resume_mode = prev_rm;
                    entry.summary.resume_mode = prev_summary_rm;
                    entry.summary.available_models = prev_models;
                    entry.checkpoint_seed_pending = prev_seed_pending;
                    entry.summary.status = SessionStatus::Error;
                    entry.runtime.auto_paused = true;
                    entry.pending_rotation = None;
                    entry.summary.last_error = Some(msg);
                    Self::enrich_summary_with(
                        &ctx_cfg,
                        &mut entry.summary,
                        entry.imported_through.is_some(),
                    );
                    let row = mgr
                        .store
                        .as_ref()
                        .map(|store| entry.to_store_row(Some(store.daemon_epoch_id().to_owned())));
                    let summary = entry.summary.clone();
                    let commit = |notice: Option<StoreOp>| {
                        if let Some(store) = &mgr.store {
                            let mut ops = vec![
                                StoreOp::UpsertSession(Box::new(row.clone().unwrap())),
                                StoreOp::SetPendingRotation {
                                    session_id: session_id.into(),
                                    checkpoint_id: None,
                                },
                            ];
                            ops.extend(notice);
                            store.commit(StoreOp::Atomic(ops))?;
                        }
                        Ok(())
                    };
                    let _ = match handoff {
                        Some(candidate) => mgr.comms.commit_handoff(candidate, commit),
                        None => commit(None),
                    };
                    if in_room {
                        mgr.comms.detach_peer(session_id);
                    }
                    Some(summary)
                }
            };
            mgr.comms.coordination_ready.notify_one();
            if let Some(summary) = snapshot {
                mgr.publish_snapshot(summary);
            }
        }
    }
}
