//! Live and hibernated session working-directory migration (`sessions/set-cwd`).

use super::*;

impl SessionManager {
    pub(super) fn validate_set_cwd_path(&self, raw: &str) -> Result<String, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Session working directory (cwd) cannot be empty.".into());
        }
        let path = Path::new(trimmed);
        if !path.is_absolute() {
            return Err(format!(
                "Session working directory must be an absolute path: '{trimmed}'"
            ));
        }
        let meta = std::fs::metadata(path).map_err(|e| {
            format!("Working directory '{trimmed}' does not exist or is inaccessible: {e}")
        })?;
        if !meta.is_dir() {
            return Err(format!(
                "Working directory path is not a directory: '{trimmed}'"
            ));
        }
        let canonical = std::fs::canonicalize(path)
            .map_err(|e| format!("Cannot canonicalize working directory '{trimmed}': {e}"))?;
        let canonical_str = canonical
            .to_str()
            .ok_or_else(|| format!("Working directory path must be valid UTF-8: '{trimmed}'"))?
            .to_owned();
        if canonical_str.len() > 4096 {
            return Err("Working directory path exceeds 4096 bytes.".into());
        }
        self.pool.reject_bare(&canonical)?;
        Ok(canonical_str)
    }

    pub(super) fn check_set_cwd_entry(
        &self,
        entry: &SessionEntry,
        new_cwd: &str,
    ) -> Result<(), String> {
        if entry.summary.status == SessionStatus::Stopped {
            return Err("Cannot change cwd of a stopped session.".into());
        }
        if entry.summary.status == SessionStatus::Starting {
            return Err(
                "Cannot change cwd while session is starting; wait for initialization to finish."
                    .into(),
            );
        }
        if entry.imported_through.is_some() {
            return Err(
                "Cannot change cwd of an imported native session; imported sessions require their native handle."
                    .into(),
            );
        }
        if self.pool.has_workspace_lease(&entry.summary.id) {
            return Err(
                "Cannot change cwd while session holds an active or bound pooled workspace slot."
                    .into(),
            );
        }
        let language = self.managed_language(entry.repl_guest)?;
        let mut preview = entry.summary.clone();
        preview.cwd = new_cwd.to_owned();
        self.check_janet_summary(language, &preview, None)?;
        Ok(())
    }

    pub(super) async fn materialize_cwd_checkpoint(
        &self,
        session_id: &str,
        channel_id: Option<&str>,
        parent_cp_id: Option<String>,
    ) -> Result<Option<crate::store::context::ContextCheckpoint>, String> {
        let Some(ref store) = self.store else {
            return Ok(None);
        };
        let cfg = self.context_config_policy();
        let pins = self.snapshot_pins(session_id);
        let (digest_rev, digest_snapshot) = channel_id
            .map(|ch| self.comms.room_digest_info(ch))
            .unwrap_or((None, None));
        let created_at_ms = now_ms();
        let build_req = |max_seed_tokens: usize| crate::store::context::CreateCheckpointRequest {
            session_id: session_id.to_owned(),
            channel_id: channel_id.map(ToOwned::to_owned),
            parent_cp_id: parent_cp_id.clone(),
            since_cp_id: parent_cp_id.clone(),
            brief: String::new(),
            pins: pins.clone(),
            digest_rev,
            digest_snapshot: digest_snapshot.clone(),
            brief_source: None,
            recent_full_frames: cfg.context.recent_full_frames,
            max_seed_tokens,
            trigger: crate::store::context::CheckpointTrigger::Manual,
            created_at_ms,
        };
        let store_clone = Arc::clone(store);
        let default_budget = cfg.context.max_seed_tokens;
        let max_budget = crate::store::context::MAX_SEED_BYTES / 4;
        let req = build_req(default_budget);
        let first = tokio::task::spawn_blocking(move || store_clone.create_context_checkpoint(req))
            .await
            .map_err(|e| format!("cwd checkpoint worker join error: {e}"))?;
        match first {
            Ok(cp) => Ok(Some(cp)),
            Err(err) if err.contains("Context budget exceeded") && default_budget < max_budget => {
                let store_clone = Arc::clone(store);
                let retry_req = build_req(max_budget);
                let cp = tokio::task::spawn_blocking(move || {
                    store_clone.create_context_checkpoint(retry_req)
                })
                .await
                .map_err(|e| format!("cwd checkpoint worker join error: {e}"))??;
                Ok(Some(cp))
            }
            Err(err) => Err(err),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn perform_live_set_cwd(
        mgr: &Arc<Self>,
        session_id: &str,
        runtime_gen: u64,
        new_cwd: String,
        proc: InteractiveBackend,
        push_guard: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) -> LiveSetCwdOutcome {
        let (channel_id, parent_cp_id) = {
            let inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get(session_id) else {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(format!("Unknown session '{session_id}'.")),
                }));
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_none()
            {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err("Session no longer active".into()),
                }));
            }
            if let Err(err) = mgr.check_set_cwd_entry(entry, &new_cwd) {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(err),
                }));
            }
            if entry.summary.cwd == new_cwd {
                let summary = mgr.visible_summary(entry);
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Ok((summary, CwdSwitchMode::Unchanged)),
                }));
            }
            let parent_cp = entry
                .pending_rotation
                .as_ref()
                .and_then(|p| p.checkpoint_id.clone())
                .or_else(|| entry.summary.active_checkpoint_id.clone());
            (entry.summary.channel_id.clone(), parent_cp)
        };

        // Materialize a fresh checkpoint at this exact idle boundary so any prompt
        // that raced ahead in `cmd_rx` is captured rather than dropped or rewound.
        let cp = match mgr
            .materialize_cwd_checkpoint(session_id, channel_id.as_deref(), parent_cp_id)
            .await
        {
            Ok(cp) => cp,
            Err(err) => {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(err),
                }));
            }
        };
        let cp_id = cp.as_ref().map(|c| c.id.clone());

        let (room, cp_digest_rev, peer_cwd, detached_summary, pending_cwds) = {
            let mut gate = mgr.gate();
            if !mgr.continuing(&mut gate) {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err("Daemon stopping".into()),
                }));
            }
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(format!("Unknown session '{session_id}'.")),
                }));
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_none()
            {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err("Session no longer active".into()),
                }));
            }
            if let Err(err) = mgr.check_set_cwd_entry(entry, &new_cwd) {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(err),
                }));
            }
            if entry.summary.cwd == new_cwd {
                let summary = mgr.visible_summary(entry);
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Ok((summary, CwdSwitchMode::Unchanged)),
                }));
            }
            let mut drained_cmd = Vec::new();
            while let Ok(admitted) = cmd_rx.try_recv() {
                drained_cmd.push(admitted);
            }
            if let (Some(store), Some(cp_id)) = (mgr.store.as_ref(), cp_id.as_ref()) {
                if let Err(err) = store.commit(StoreOp::SetSessionCwd {
                    session_id: session_id.to_owned(),
                    cwd: new_cwd.clone(),
                    active_checkpoint_id: cp_id.clone(),
                    deferred: false,
                    updated_at: now_ms(),
                }) {
                    if !drained_cmd.is_empty() {
                        if let Some(live) = entry.runtime.live.as_mut() {
                            for admitted in drained_cmd.into_iter().rev() {
                                live.overflow.push_front(admitted);
                            }
                            live.overflow_ready.notify_one();
                        }
                    }
                    return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                        proc,
                        push_guard,
                        result: Err(err),
                    }));
                }
            }
            let live = entry.runtime.take_live().unwrap();
            mgr.unregister_pins(session_id);
            entry.summary.cwd = new_cwd.clone();
            entry.summary.status = SessionStatus::Hibernated;
            entry.set_driver_handle(None);
            entry.summary.context_usage = None;
            entry.summary.resume_mode = None;
            entry.resume_mode = None;
            entry.sample_origin = None;
            entry.summary.last_error = None;
            entry.summary.interrupted_turn_seq = None;
            entry.runtime.turn = TurnState::Idle;
            entry.runtime.auto_paused = false;
            let mut cp_digest_rev = None;
            if let Some(ref cp) = cp {
                entry.summary.active_checkpoint_id = Some(cp.id.clone());
                cp_digest_rev = cp.digest_rev;
                entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                entry.checkpoint_seed_pending = true;
            }
            entry.pending_rotation = None;
            let mut saved = Reservations::new();
            let mut pending_cwds = Vec::new();
            for admitted in drained_cmd {
                match admitted.command {
                    SessionCommand::Rotate { .. } => {}
                    SessionCommand::SetCwd { cwd, reply } => pending_cwds.push((cwd, reply)),
                    _ => saved.push_back(admitted),
                }
            }
            for admitted in live.overflow {
                match admitted.command {
                    SessionCommand::Rotate { .. } => {}
                    SessionCommand::SetCwd { cwd, reply } => pending_cwds.push((cwd, reply)),
                    _ => saved.push_back(admitted),
                }
            }
            entry.runtime.rotating_handoff = (!saved.is_empty()).then_some(saved);
            (
                entry.summary.channel_id.clone(),
                cp_digest_rev,
                PathBuf::from(&new_cwd),
                mgr.visible_summary(entry),
                pending_cwds,
            )
        };
        mgr.comms.update_peer_cwd(session_id, &peer_cwd);
        if let Some(room_id) = room.as_deref() {
            mgr.comms
                .reconcile_watches_on_rotation(session_id, room_id, cp_digest_rev);
        }
        let _ = proc.shutdown().await;
        drop(push_guard);
        for (queued_cwd, queued_reply) in pending_cwds {
            let res = mgr.set_cwd(session_id, &queued_cwd).await;
            let _ = queued_reply.send(res);
        }
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) {
            return LiveSetCwdOutcome::Detached(Box::new(Ok((
                detached_summary,
                CwdSwitchMode::DeferredOnWake,
            ))));
        }
        let (latest_summary, saved_handoff) = {
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return LiveSetCwdOutcome::Detached(Box::new(Ok((
                    detached_summary,
                    CwdSwitchMode::DeferredOnWake,
                ))));
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_some()
            {
                return LiveSetCwdOutcome::Detached(Box::new(Ok((
                    mgr.visible_summary(entry),
                    CwdSwitchMode::DeferredOnWake,
                ))));
            }
            (
                mgr.visible_summary(entry),
                entry.runtime.rotating_handoff.take(),
            )
        };
        if let Some(overflow) = saved_handoff.filter(|q| !q.is_empty()) {
            let handoff = Handoff {
                init: ticket,
                pending: Vec::new(),
                overflow,
                failover_origin: None,
            };
            let result = match mgr.resume_locked(session_id, WakeIntent::Internal, Some(handoff)) {
                Ok(woke) => woke,
                Err(_) => {
                    mgr.publish_snapshot(latest_summary.clone());
                    latest_summary
                }
            };
            LiveSetCwdOutcome::Detached(Box::new(Ok((result, CwdSwitchMode::DeferredOnWake))))
        } else {
            mgr.publish_snapshot(latest_summary.clone());
            drop(ticket);
            drop(gate);
            mgr.comms.coordination_ready.notify_one();
            LiveSetCwdOutcome::Detached(Box::new(Ok((
                latest_summary,
                CwdSwitchMode::DeferredOnWake,
            ))))
        }
    }

    pub async fn set_cwd(
        self: &Arc<Self>,
        session_id: &str,
        cwd: &str,
    ) -> Result<(SessionSummary, CwdSwitchMode), String> {
        drop(self.admit()?);
        let raw_cwd = cwd.to_owned();
        let mgr_for_path = Arc::clone(self);
        let new_cwd =
            tokio::task::spawn_blocking(move || mgr_for_path.validate_set_cwd_path(&raw_cwd))
                .await
                .map_err(|e| format!("cwd validation join error: {e}"))??;

        enum InitialState {
            Unchanged(Box<SessionSummary>),
            LiveIdle(mpsc::Sender<Admitted>),
            ReuseCheckpoint(String),
            NeedsCheckpoint {
                channel_id: Option<String>,
                parent_cp_id: Option<String>,
            },
        }

        let initial = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            self.check_set_cwd_entry(entry, &new_cwd)?;
            if entry.summary.cwd == new_cwd {
                InitialState::Unchanged(Box::new(self.visible_summary(entry)))
            } else if entry.runtime.live.is_some()
                && matches!(entry.runtime.turn, TurnState::Idle)
                && !matches!(
                    entry.summary.status,
                    SessionStatus::Running | SessionStatus::WaitingPermission
                )
            {
                InitialState::LiveIdle(entry.runtime.commands().expect("live runtime commands"))
            } else if entry.checkpoint_seed_pending {
                if let Some(existing) = entry.summary.active_checkpoint_id.clone() {
                    // Already rotated with an unconsumed checkpoint seed (e.g. back-to-back
                    // set_cwd or post-rotation migration): reuse it rather than chaining an
                    // empty child checkpoint whose `since_cp_id` hides prior frames.
                    InitialState::ReuseCheckpoint(existing)
                } else {
                    InitialState::NeedsCheckpoint {
                        channel_id: entry.summary.channel_id.clone(),
                        parent_cp_id: None,
                    }
                }
            } else {
                let parent_cp = entry
                    .pending_rotation
                    .as_ref()
                    .and_then(|p| p.checkpoint_id.clone())
                    .or_else(|| entry.summary.active_checkpoint_id.clone());
                InitialState::NeedsCheckpoint {
                    channel_id: entry.summary.channel_id.clone(),
                    parent_cp_id: parent_cp,
                }
            }
        };

        let cp = match initial {
            InitialState::Unchanged(summary) => return Ok((*summary, CwdSwitchMode::Unchanged)),
            InitialState::LiveIdle(cmd_tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.enqueue(
                    session_id,
                    cmd_tx,
                    SessionCommand::SetCwd {
                        cwd: new_cwd,
                        reply: reply_tx,
                    },
                )
                .await?;
                return reply_rx.await.map_err(|_| {
                    format!("Session '{session_id}' exited before confirming cwd change.")
                })?;
            }
            InitialState::ReuseCheckpoint(existing_id) => self
                .store
                .as_ref()
                .and_then(|store| store.get_context_checkpoint(&existing_id).ok().flatten()),
            InitialState::NeedsCheckpoint {
                channel_id,
                parent_cp_id,
            } => {
                self.materialize_cwd_checkpoint(session_id, channel_id.as_deref(), parent_cp_id)
                    .await?
            }
        };

        enum Target {
            Unchanged(Box<SessionSummary>),
            Detached {
                summary: Box<SessionSummary>,
                room: Option<String>,
                cp_digest_rev: Option<u64>,
                reannounce: Option<(PathBuf, String, Option<String>)>,
            },
            Running {
                summary: Box<SessionSummary>,
            },
            LiveIdle(mpsc::Sender<Admitted>),
        }

        let target = {
            let _wake = self.admit()?;
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            self.check_set_cwd_entry(entry, &new_cwd)?;
            if entry.summary.cwd == new_cwd {
                Target::Unchanged(Box::new(self.visible_summary(entry)))
            } else if entry.runtime.live.is_none() {
                if let (Some(store), Some(cp)) = (self.store.as_ref(), cp.as_ref()) {
                    store.commit(StoreOp::SetSessionCwd {
                        session_id: session_id.to_owned(),
                        cwd: new_cwd.clone(),
                        active_checkpoint_id: cp.id.clone(),
                        deferred: false,
                        updated_at: now_ms(),
                    })?;
                }
                self.unregister_pins(session_id);
                let was_error = entry.summary.status == SessionStatus::Error;
                entry.summary.cwd = new_cwd.clone();
                entry.summary.status = SessionStatus::Hibernated;
                entry.set_driver_handle(None);
                entry.sample_origin = None;
                entry.summary.context_usage = None;
                entry.summary.resume_mode = None;
                entry.resume_mode = None;
                entry.summary.last_error = None;
                entry.summary.interrupted_turn_seq = None;
                entry.runtime.turn = TurnState::Idle;
                entry.runtime.auto_paused = false;
                let cp_digest_rev = cp.as_ref().and_then(|c| c.digest_rev);
                if let Some(ref cp) = cp {
                    entry.summary.active_checkpoint_id = Some(cp.id.clone());
                    entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                    entry.checkpoint_seed_pending = true;
                }
                entry.pending_rotation = None;
                let reannounce =
                    entry
                        .summary
                        .channel_id
                        .clone()
                        .filter(|_| was_error)
                        .map(|ch_id| {
                            (
                                PathBuf::from(&entry.summary.cwd),
                                ch_id,
                                entry.summary.handle.clone(),
                            )
                        });
                Target::Detached {
                    summary: Box::new(self.visible_summary(entry)),
                    room: entry.summary.channel_id.clone(),
                    cp_digest_rev,
                    reannounce,
                }
            } else if !matches!(entry.runtime.turn, TurnState::Idle)
                || matches!(
                    entry.summary.status,
                    SessionStatus::Running | SessionStatus::WaitingPermission
                )
            {
                if let (Some(store), Some(cp)) = (self.store.as_ref(), cp.as_ref()) {
                    store.commit(StoreOp::SetSessionCwd {
                        session_id: session_id.to_owned(),
                        cwd: new_cwd.clone(),
                        active_checkpoint_id: cp.id.clone(),
                        deferred: true,
                        updated_at: now_ms(),
                    })?;
                }
                entry.summary.cwd = new_cwd.clone();
                // Keep `entry.runtime.janet_launch` alive with its original launch cwd until
                // `perform_deferred_rotation` shuts down this process at the end of the turn.
                entry.driver_handle_json = None;
                let cp_id = cp.as_ref().map(|c| c.id.clone());
                if let Some(ref cp) = cp {
                    entry.summary.active_checkpoint_id = Some(cp.id.clone());
                    entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                    entry.checkpoint_seed_pending = true;
                }
                entry.pending_rotation = Some(PendingRotation {
                    checkpoint_id: cp_id,
                    cwd_change: true,
                });
                Target::Running {
                    summary: Box::new(self.visible_summary(entry)),
                }
            } else {
                let tx = entry.runtime.commands().expect("live runtime commands");
                Target::LiveIdle(tx)
            }
        };

        match target {
            Target::Unchanged(summary) => Ok((*summary, CwdSwitchMode::Unchanged)),
            Target::Detached {
                summary,
                room,
                cp_digest_rev,
                reannounce,
            } => {
                self.comms.update_peer_cwd(session_id, Path::new(&new_cwd));
                if let Some((cwd, ch_id, handle)) = reannounce {
                    match handle {
                        Some(h) => {
                            let _ = self.comms.claim_handle(
                                session_id,
                                &cwd,
                                &h,
                                HandleScope::Room(&ch_id),
                            );
                        }
                        None => {
                            self.comms.peer_me(session_id, &cwd);
                        }
                    }
                }
                if let Some(room_id) = room.as_deref() {
                    self.comms
                        .reconcile_watches_on_rotation(session_id, room_id, cp_digest_rev);
                }
                let summary = *summary;
                self.publish_snapshot(summary.clone());
                self.comms.coordination_ready.notify_one();
                Ok((summary, CwdSwitchMode::DeferredOnWake))
            }
            Target::Running { summary } => {
                self.comms.update_peer_cwd(session_id, Path::new(&new_cwd));
                let summary = *summary;
                self.publish_snapshot(summary.clone());
                Ok((summary, CwdSwitchMode::DeferredAfterTurn))
            }
            Target::LiveIdle(cmd_tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.enqueue(
                    session_id,
                    cmd_tx,
                    SessionCommand::SetCwd {
                        cwd: new_cwd,
                        reply: reply_tx,
                    },
                )
                .await?;
                reply_rx.await.map_err(|_| {
                    format!("Session '{session_id}' exited before confirming cwd change.")
                })?
            }
        }
    }
}
