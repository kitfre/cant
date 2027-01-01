//! Context checkpoint materialization, auto-brief generation, pin tracking, and deferred rotation.

use super::*;
use crate::usage_log::{PendingSessionUsage, RotationReason};

impl SessionManager {
    pub(super) fn enrich_summary_with(
        cfg: &crate::config::CantConfig,
        summary: &mut SessionSummary,
        is_strict_import: bool,
    ) {
        summary.auto_rotate_percent = if is_strict_import {
            None
        } else {
            cfg.effective_rotate_percent(&summary.driver)
        };
    }

    pub(crate) fn effective_rotate_percent(&self, driver: &str) -> Option<u8> {
        self.context_config_policy()
            .effective_rotate_percent(driver)
    }

    // Never send a cached summary. Only an exact, enriched sample from the
    // just-committed turn reaches here. Native rotation cannot be vetoed.
    pub(super) async fn rotate_on_usage(
        &self,
        sid: &str,
        policy_room: Option<&str>,
        driver: &str,
        threshold: u8,
        sample: Option<(u64, u64)>,
        stop: &CancellationToken,
    ) -> bool {
        let Some((used, window)) = sample else {
            return false;
        };
        if u128::from(used) * 100 >= u128::from(window) * u128::from(threshold) {
            return true;
        }
        let Some(room) = policy_room else {
            return false;
        };
        let Some(reply) = self.comms.with_public_home(sid, room, || {
            if stop.is_cancelled() {
                return None;
            }
            self.adapters
                .request_rotation(sid, room, driver, used, window, threshold)
        }) else {
            return false;
        };
        // No registry or room lock crosses the await. A policy response is
        // advice for this boundary, never a second queued Rotate command.
        tokio::select! {
            biased;
            _ = stop.cancelled() => false,
            rotate = reply => rotate && self.comms.with_public_home(sid, room, || Some(())).is_some(),
        }
    }

    pub(crate) fn global_auto_rotate_percent(&self) -> Option<u8> {
        self.context_config_policy().global_auto_rotate_percent()
    }

    pub(crate) fn is_strict_import(&self, session_id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .is_some_and(|e| e.imported_through.is_some())
    }

    pub(crate) fn register_pins(
        &self,
        session_id: &str,
        pins: &Arc<crate::capabilities::workspace::Pins>,
        scope: Option<&crate::store::checkpoints::ScopeGuard>,
    ) {
        // Ownerless durable pins belong only to the workspace, not a session.
        if scope.is_some_and(|s| s.scope().owner.as_deref() != Some(session_id)) {
            return;
        }
        let registration = PinRegistration {
            carried: None,
            pins: Arc::downgrade(pins),
            scope: scope.cloned(),
        };
        let mut map = self.session_pins.lock().unwrap();
        map.retain(|_, r| r.pins.strong_count() > 0 && r.current());
        // A replacement may have registered since this request was admitted.
        if registration.current() {
            map.insert(session_id.to_owned(), registration);
        }
    }

    pub(crate) fn carry_pins(
        &self,
        scope: &crate::store::checkpoints::ScopeGuard,
        pins: Arc<crate::capabilities::workspace::Pins>,
    ) {
        self.session_pins.lock().unwrap().insert(
            scope.sid().to_owned(),
            PinRegistration {
                pins: Arc::downgrade(&pins),
                carried: Some(pins),
                scope: Some(scope.clone()),
            },
        );
    }

    pub(crate) fn take_carried_pins(
        &self,
        scope: &crate::store::checkpoints::ScopeGuard,
    ) -> Option<Arc<crate::capabilities::workspace::Pins>> {
        let mut map = self.session_pins.lock().unwrap();
        let registration = map.get_mut(scope.sid())?;
        if !scope.is_managed()
            || scope.is_revoked()
            || !registration.current()
            || registration.scope.as_ref()?.scope() != scope.scope()
        {
            return None;
        }
        let pins = registration.carried.take()?;
        registration.scope = Some(scope.clone());
        Some(pins)
    }

    pub(crate) fn unregister_pins(&self, session_id: &str) {
        self.session_pins.lock().unwrap().remove(session_id);
    }

    pub(crate) fn snapshot_pins(
        &self,
        session_id: &str,
    ) -> serde_json::Map<String, serde_json::Value> {
        let mut map = self.session_pins.lock().unwrap();
        if let Some(entry) = map.get(session_id) {
            if let Some(pins) = entry.pins.upgrade() {
                let snapshot = pins.snapshot();
                // Revocation can happen even while the old workspace is alive.
                if entry.current() {
                    return snapshot;
                }
            }
            map.remove(session_id);
        }
        serde_json::Map::new()
    }

    pub(crate) fn active_checkpoint_for_session(&self, session_id: &str) -> Option<String> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .and_then(|e| e.summary.active_checkpoint_id.clone())
    }

    pub(crate) fn session_driver(&self, session_id: &str) -> Option<String> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .map(|e| e.summary.driver.clone())
    }

    pub(super) fn coordination_paused(&self, id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(id)
            .is_some_and(|e| e.runtime.auto_paused)
    }

    pub(super) fn take_pending_rotation(&self, session_id: &str) -> Option<PendingRotation> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(session_id)
            .and_then(|e| e.pending_rotation.take())
    }

    pub(super) fn take_pending_cwd_rotation(&self, session_id: &str) -> Option<PendingRotation> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(session_id)
            .and_then(|e| {
                e.pending_rotation
                    .as_ref()
                    .is_some_and(|p| p.cwd_change)
                    .then(|| e.pending_rotation.take())
                    .flatten()
            })
    }

    pub(super) fn cwd_diverged(&self, session_id: &str, launch_cwd: &Path) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .is_some_and(|e| Path::new(&e.summary.cwd) != launch_cwd)
    }

    #[cfg(test)]
    pub(super) fn materialize_auto_checkpoint(
        &self,
        session_id: &str,
        channel_id: Option<&str>,
    ) -> Result<crate::store::context::ContextCheckpoint, String> {
        let Some(ref store) = self.store else {
            return Err("No state store configured for auto-checkpoint".into());
        };
        let cfg = self.context_config_policy();
        let parent_cp_id = self.active_checkpoint_for_session(session_id);
        let pins = self.snapshot_pins(session_id);
        let (digest_rev, digest_snapshot) = channel_id
            .map(|ch| self.comms.room_digest_info(ch))
            .unwrap_or((None, None));
        store.create_context_checkpoint(crate::store::context::CreateCheckpointRequest {
            session_id: session_id.to_owned(),
            channel_id: channel_id.map(ToOwned::to_owned),
            parent_cp_id: parent_cp_id.clone(),
            since_cp_id: parent_cp_id,
            brief: String::new(),
            pins,
            digest_rev,
            digest_snapshot,
            brief_source: None,
            recent_full_frames: cfg.context.recent_full_frames,
            max_seed_tokens: cfg.context.max_seed_tokens,
            trigger: crate::store::context::CheckpointTrigger::AutoThreshold,
            created_at_ms: now_ms(),
        })
    }

    pub(super) fn auto_brief_eligible(&self, cfg: &crate::config::CantConfig) -> bool {
        #[cfg(test)]
        {
            if self.auto_brief_hook.read().unwrap().is_some() {
                return true;
            }
            if self.config_path_override.read().unwrap().is_none() {
                return false;
            }
        }
        !cfg.llm.is_empty() && cfg.validated_llm().is_ok()
    }

    pub(super) async fn generate_auto_brief_text(
        &self,
        session_id: &str,
        cfg: &crate::config::CantConfig,
        input: &str,
    ) -> Option<String> {
        #[cfg(test)]
        {
            let hook = self.auto_brief_hook.read().unwrap().clone();
            if let Some(hook) = hook {
                return match hook(input.to_owned()).await {
                    Ok(Some(text)) => crate::capabilities::llm::sanitize_auto_brief_text(&text),
                    Ok(None) | Err(_) => None,
                };
            }
            if self.config_path_override.read().unwrap().is_none() {
                return None;
            }
        }
        if cfg.llm.is_empty() {
            return None;
        }
        let Ok(llm_cfg) = cfg.validated_llm() else {
            return None;
        };
        const AUTO_BRIEF_PROMPT: &str = "Write a tight 3-5 line plain-text handoff brief (<= 550 chars, no markdown heading) for resuming this session after an automatic context checkpoint. Cover: (1) current goal/task, (2) key progress, decisions, and unresolved errors, (3) immediate next step. Preserve concrete file paths, IDs, and error details; omit filler.";
        let usage_dir = self
            .data_dir()
            .or_else(|| cfg.persistence.resolved_data_dir())
            .map(|d| d.join("llm-usage"));
        let attribution = self.usage_attribution(session_id);
        match crate::capabilities::llm::generate_auto_brief(
            llm_cfg,
            usage_dir,
            attribution,
            AUTO_BRIEF_PROMPT,
            input,
        )
        .await
        {
            Ok(Some(brief)) => Some(brief),
            Ok(None) | Err(_) => None,
        }
    }

    pub(super) fn build_auto_brief_input(
        store: &StateStore,
        session_id: &str,
        parent_cp_id: Option<&str>,
        digest_snapshot: Option<&str>,
    ) -> Option<String> {
        const MAX_INPUT_BYTES: usize = 6_000;
        const MAX_PRIOR_BRIEF_BYTES: usize = 1_200;
        fn truncate_utf8(s: &str, max_bytes: usize) -> String {
            if s.len() <= max_bytes {
                return s.to_owned();
            }
            if max_bytes == 0 {
                return String::new();
            }
            const ELLIPSIS: &str = "…";
            if max_bytes <= ELLIPSIS.len() {
                let mut end = max_bytes;
                while end > 0 && !s.is_char_boundary(end) {
                    end -= 1;
                }
                return s[..end].to_owned();
            }
            let mut end = max_bytes - ELLIPSIS.len();
            while end > 0 && !s.is_char_boundary(end) {
                end -= 1;
            }
            format!("{}{ELLIPSIS}", s[..end].trim_end())
        }

        let frames = store
            .list_context_frames(
                session_id,
                parent_cp_id.map(ToOwned::to_owned),
                None,
                None,
                40,
            )
            .ok()?;
        if frames.is_empty() {
            return None;
        }
        let mut header_lines: Vec<String> = Vec::new();
        if let Some(pid) = parent_cp_id {
            if let Ok(Some(cp)) = store.get_context_checkpoint(pid) {
                let b = crate::pool::runtime::redact(cp.brief.trim().to_owned());
                if !b.is_empty() {
                    header_lines.push(format!(
                        "Prior brief ({pid}): {}",
                        truncate_utf8(&b, MAX_PRIOR_BRIEF_BYTES)
                    ));
                }
            }
        }
        if let Some(snap) = digest_snapshot.map(str::trim).filter(|s| !s.is_empty()) {
            header_lines.push(format!(
                "Room digest: {}",
                crate::pool::runtime::redact(snap.to_owned())
            ));
        }
        header_lines.push("Recent context frames:".into());
        let header = truncate_utf8(&header_lines.join("\n"), MAX_INPUT_BYTES);
        let mut remaining = MAX_INPUT_BYTES.saturating_sub(header.len());

        // Hydrate up to 3 most-recent User/Assistant/pinned frames for richer excerpts.
        let hydrate_set: HashSet<usize> = frames
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, m)| {
                m.pinned
                    || matches!(
                        m.kind,
                        crate::store::context::FrameKind::User
                            | crate::store::context::FrameKind::Assistant
                    )
            })
            .take(3)
            .map(|(i, _)| i)
            .collect();

        // Pack newest-to-oldest within `remaining` so oldest frames are dropped first,
        // then reverse kept lines back into chronological order.
        let mut kept_rev: Vec<String> = Vec::new();
        for (idx, m) in frames.iter().enumerate().rev() {
            if remaining <= 1 {
                break;
            }
            let mut tags: Vec<&str> = Vec::new();
            if m.pinned {
                tags.push("pinned");
            }
            if m.refs
                .as_ref()
                .and_then(|r| r.get("isError"))
                .and_then(serde_json::Value::as_bool)
                == Some(true)
            {
                tags.push("error");
            } else if let Some(status) = m
                .refs
                .as_ref()
                .and_then(|r| r.get("status"))
                .and_then(serde_json::Value::as_str)
            {
                if status.eq_ignore_ascii_case("error") || status.eq_ignore_ascii_case("lost") {
                    tags.push(status);
                }
            }
            let tag_str = if tags.is_empty() {
                String::new()
            } else {
                format!(" [{}]", tags.join(","))
            };
            let detail = if hydrate_set.contains(&idx) {
                store
                    .get_context_frame(&m.id)
                    .ok()
                    .flatten()
                    .map(|f| {
                        let clean = crate::pool::runtime::redact(f.body);
                        let compact: String =
                            clean.split_whitespace().collect::<Vec<_>>().join(" ");
                        if compact.chars().count() > 300 {
                            let mut s: String = compact.chars().take(299).collect();
                            s.push('…');
                            s
                        } else {
                            compact
                        }
                    })
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| crate::pool::runtime::redact(m.summary.clone()))
            } else {
                crate::pool::runtime::redact(m.summary.clone())
            };
            let line = format!("- {} #{}{tag_str}: {detail}", m.kind.as_str(), m.seq);
            let cost = 1 + line.len();
            if cost <= remaining {
                kept_rev.push(line);
                remaining -= cost;
            } else {
                if kept_rev.is_empty() && remaining > 1 {
                    kept_rev.push(truncate_utf8(&line, remaining - 1));
                }
                break;
            }
        }
        kept_rev.reverse();

        let out = if kept_rev.is_empty() {
            header
        } else {
            format!("{header}\n{}", kept_rev.join("\n"))
        };
        debug_assert!(out.len() <= MAX_INPUT_BYTES);
        Some(out)
    }

    pub(super) fn auto_checkpoint_live_parent(
        &self,
        session_id: &str,
        runtime_gen: u64,
        stop: &CancellationToken,
    ) -> Option<Option<String>> {
        if stop.is_cancelled() {
            return None;
        }
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(session_id)?;
        if entry.runtime.generation != runtime_gen
            || entry.summary.status == SessionStatus::Stopped
            || entry.runtime.live.is_none()
            || entry.runtime.auto_paused
            || entry.pending_rotation.is_some()
        {
            return None;
        }
        Some(entry.summary.active_checkpoint_id.clone())
    }

    /// Asynchronously materialize an `auto_threshold` checkpoint without holding any session or
    /// store locks across the optional small-agent auto-brief call. Rechecks cancellation and
    /// session liveness before committing so stopped/reset sessions are never rotated.
    pub(super) async fn materialize_auto_checkpoint_async(
        &self,
        session_id: &str,
        channel_id: Option<&str>,
        runtime_gen: u64,
        stop: &CancellationToken,
    ) -> Result<Option<crate::store::context::ContextCheckpoint>, String> {
        let Some(ref store) = self.store else {
            return Err("No state store configured for auto-checkpoint".into());
        };
        let Some(parent_cp_id) = self.auto_checkpoint_live_parent(session_id, runtime_gen, stop)
        else {
            return Ok(None);
        };
        let cfg = self.context_config_policy();
        let (_, initial_digest_snapshot) = channel_id
            .map(|ch| self.comms.room_digest_info(ch))
            .unwrap_or((None, None));

        let auto_brief = if self.auto_brief_eligible(&cfg) {
            let store_clone = Arc::clone(store);
            let sid_owned = session_id.to_owned();
            let parent_owned = parent_cp_id.clone();
            let snap_owned = initial_digest_snapshot.clone();
            let brief_input = tokio::task::spawn_blocking(move || {
                Self::build_auto_brief_input(
                    &store_clone,
                    &sid_owned,
                    parent_owned.as_deref(),
                    snap_owned.as_deref(),
                )
            })
            .await
            .ok()
            .flatten();

            if let Some(input) = brief_input {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Ok(None),
                    res = self.generate_auto_brief_text(session_id, &cfg, &input) => res,
                }
            } else {
                None
            }
        } else {
            None
        };

        // Recheck cancellation and liveness after awaiting small-agent brief so a stopped,
        // deleted, reset, or manually rotated session is never checkpointed or resurrected.
        let Some(parent_cp_id) = self.auto_checkpoint_live_parent(session_id, runtime_gen, stop)
        else {
            return Ok(None);
        };
        let pins = self.snapshot_pins(session_id);
        let (digest_rev, digest_snapshot) = channel_id
            .map(|ch| self.comms.room_digest_info(ch))
            .unwrap_or((None, None));
        let brief_source = auto_brief
            .as_ref()
            .map(|_| cant_protocol::daemon::CheckpointBriefSource::AutoBrief);
        let req = crate::store::context::CreateCheckpointRequest {
            session_id: session_id.to_owned(),
            channel_id: channel_id.map(ToOwned::to_owned),
            parent_cp_id: parent_cp_id.clone(),
            since_cp_id: parent_cp_id,
            brief: auto_brief.unwrap_or_default(),
            pins,
            digest_rev,
            digest_snapshot,
            brief_source,
            recent_full_frames: cfg.context.recent_full_frames,
            max_seed_tokens: cfg.context.max_seed_tokens,
            trigger: crate::store::context::CheckpointTrigger::AutoThreshold,
            created_at_ms: now_ms(),
        };
        let store_clone = Arc::clone(store);
        let cp = tokio::task::spawn_blocking(move || store_clone.create_context_checkpoint(req))
            .await
            .map_err(|e| format!("auto-checkpoint worker join error: {e}"))??;
        Ok(Some(cp))
    }

    pub(crate) fn record_checkpoint_telemetry(
        &self,
        session_id: &str,
        telemetry: cant_protocol::daemon::CheckpointTelemetry,
        emit_update: bool,
    ) {
        let updated = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            entry.summary.last_checkpoint_stats = Some(telemetry);
            emit_update.then(|| entry.summary.clone())
        };
        if let Some(summary) = updated {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
    }

    /// Schedule a clean deferred idle-boundary rotation to `checkpoint_id`.
    /// Returns `Ok(true)` if rotation was scheduled/applied on a managed session,
    /// or `Ok(false)` if `session_id` is an unmanaged transient REPL session.
    ///
    /// Reservations (`pending_rotation_cp_id`) are checked and committed durably
    /// before reporting `Ok(true)` so rolling checkpoint pruning preserves the target.
    /// If the daemon restarts before turn completion, `reconcile_epoch` clears the
    /// transient reservation while keeping the immutable checkpoint durable.
    pub(crate) fn schedule_rotation(
        &self,
        session_id: &str,
        checkpoint_id: String,
    ) -> Result<bool, String> {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return Ok(false);
        };
        self.managed_language(entry.repl_guest)?;
        if entry.runtime.auto_paused {
            return Ok(false);
        }
        if entry.imported_through.is_some() {
            return Err(
                "Cannot rotate an imported native session; imported sessions require their native handle."
                    .into(),
            );
        }
        if matches!(
            entry.summary.status,
            SessionStatus::Stopped | SessionStatus::Error
        ) {
            return Ok(false);
        }
        // If a turn is currently running (normal case when called from agent's REPL during a turn),
        // reserve the target durably BEFORE marking pending_rotation so pruning cannot drop it.
        if !matches!(entry.runtime.turn, TurnState::Idle) {
            if let Some(ref store) = self.store {
                store.commit(StoreOp::SetPendingRotation {
                    session_id: session_id.to_owned(),
                    checkpoint_id: Some(checkpoint_id.clone()),
                })?;
            }
            entry.pending_rotation = Some(PendingRotation {
                checkpoint_id: Some(checkpoint_id),
                cwd_change: entry
                    .pending_rotation
                    .as_ref()
                    .is_some_and(|p| p.cwd_change),
            });
            return Ok(true);
        }
        // If live and idle, reserve durably first and then enqueue a Rotate command onto the inbox.
        if let Some(live) = entry.runtime.live.as_mut() {
            if let Some(ref store) = self.store {
                store.commit(StoreOp::SetPendingRotation {
                    session_id: session_id.to_owned(),
                    checkpoint_id: Some(checkpoint_id.clone()),
                })?;
            }
            let admitted = self.admitted(
                session_id,
                SessionCommand::Rotate {
                    checkpoint_id: checkpoint_id.clone(),
                },
            );
            if let Err(tokio::sync::mpsc::error::TrySendError::Full(cmd)) =
                live.cmd_tx.try_send(admitted)
            {
                live.overflow.push_back(cmd);
                live.overflow_ready.notify_one();
            }
            return Ok(true);
        }
        // If already hibernated/interrupted without a live runtime, commit durably WHILE HOLDING
        // `inner` so no concurrent `UpsertSession` (e.g. rename) can overwrite the rotated state!
        if let Some(ref store) = self.store {
            store.commit(StoreOp::RotateSession {
                cwd: entry.summary.cwd.clone(),
                switch_guest: None,
                session_id: session_id.to_owned(),
                active_checkpoint_id: checkpoint_id.clone(),
                updated_at: now_ms(),
            })?;
        }
        entry.set_driver_handle(None);
        entry.sample_origin = None;
        entry.summary.context_usage = None;
        entry.summary.resume_mode = None;
        entry.resume_mode = None;
        entry.summary.active_checkpoint_id = Some(checkpoint_id.clone());
        let mut cp_digest_rev = None;
        if let Some(ref store) = self.store {
            if let Ok(Some(cp)) = store.get_context_checkpoint(&checkpoint_id) {
                if cp.session_id == session_id {
                    cp_digest_rev = cp.digest_rev;
                    entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                }
            }
        }
        entry.checkpoint_seed_pending = true;
        entry.pending_rotation = None;
        let room = entry.summary.channel_id.clone();
        let summary = entry.summary.clone();
        drop(inner);
        if let Some(room_id) = room.as_deref() {
            self.comms
                .reconcile_watches_on_rotation(session_id, room_id, cp_digest_rev);
        }
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        Ok(true)
    }

    pub(super) async fn rotation_guest(
        &self,
        summary: &SessionSummary,
        old: SessionGuest,
        stop: &CancellationToken,
    ) -> Option<SessionGuest> {
        let driver = InteractiveDriver::parse(&summary.driver).ok()?;
        let available = self.available_backends_for_driver(driver);
        let request = |private| {
            self.adapters.request_guest_policy(
                summary.channel_id.as_deref(),
                private,
                summary.role,
                driver.name(),
                &available,
            )
        };
        let vote = match &summary.channel_id {
            Some(room) => self
                .comms
                .with_guest_policy_home(&summary.id, room, request),
            None => request(false),
        }?;
        let guest = tokio::select! {
            biased;
            _ = stop.cancelled() => return None,
            choice = vote => SessionGuest::from(choice?),
        };
        if guest == old {
            return None;
        }
        self.check_janet_summary(
            self.managed_language(Some(guest)).ok()?,
            summary,
            Some(driver),
        )
        .ok()?;
        Some(guest)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn perform_deferred_rotation(
        mgr: &Arc<Self>,
        session_id: &str,
        runtime_gen: u64,
        rotation: PendingRotation,
        reason: RotationReason,
        mut usage: Option<PendingSessionUsage>,
        proc: InteractiveBackend,
        push_guard: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) -> Result<(), Box<(InteractiveBackend, Option<PushGuard>, String)>> {
        // Only live context boundaries roll a guest, not cwd-only restarts, bounces
        // or snapshots. The generation fence below still owns the final decision.
        let PendingRotation {
            checkpoint_id: cp_id,
            cwd_change,
        } = rotation;
        let mut switch_guest = None;
        let mut workspace = None;
        if cp_id.is_some() && mgr.store.is_some() {
            let (summary, pinned, old) = {
                let inner = mgr.inner.lock().unwrap();
                let Some(entry) = inner.sessions.get(session_id) else {
                    return Ok(());
                };
                if entry.runtime.generation != runtime_gen || stop.is_cancelled() {
                    return Ok(());
                }
                let mut summary = entry.summary.clone();
                // The deferred destination is already in the summary. Only the
                // retiring launch's original directory may need a final flush.
                let old = if cwd_change {
                    entry.runtime.janet_launch.as_ref().and_then(|launch| {
                        summary.cwd = launch.cwd().to_owned();
                        entry.repl_guest
                    })
                } else {
                    entry.repl_guest
                };
                (summary, entry.guest_pinned, old)
            };
            if let Some(old) = old.filter(|_| !cwd_change && !pinned) {
                switch_guest = mgr.rotation_guest(&summary, old, stop).await;
            }
            if let (Some(workspaces), Some(SessionGuest::Repl(old))) =
                (mgr.janet_launches.get(), old)
            {
                let prepare = workspaces.prepare_rotation(&summary, old, switch_guest.is_some());
                workspace = tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Ok(()),
                    result = prepare => match result {
                        Ok(workspace) => workspace,
                        Err(err) => return Err(Box::new((proc, push_guard, err))),
                    },
                };
            }
        }
        // Atomically fence, yield to any queued manual Rotate target, commit SQLite RotateSession,
        // AND transition the in-memory entry inside one locked section BEFORE awaiting
        // `proc.shutdown()`. This prevents any concurrent `UpsertSession` (e.g. `rename_session`)
        // during delayed shutdown from persisting stale pre-rotation state, and guarantees an
        // idle-boundary manual Rotate is never discarded in favor of an auto-checkpoint.
        let pending_cwds = {
            let mut gate = mgr.gate();
            if !mgr.continuing(&mut gate) {
                return Ok(());
            }
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return Ok(());
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_none()
            {
                return Ok(());
            }
            if let Err(err) = mgr.managed_language(entry.repl_guest) {
                return Err(Box::new((proc, push_guard, err)));
            }
            if entry.imported_through.is_some() {
                return Err(Box::new((
                    proc,
                    push_guard,
                    "Cannot rotate an imported native session".into(),
                )));
            }
            let mut drained_cmd = Vec::new();
            while let Ok(admitted) = cmd_rx.try_recv() {
                drained_cmd.push(admitted);
            }
            let mut target_cp_id = cp_id.clone();
            if reason != RotationReason::Manual {
                if let Some(pending) = entry.pending_rotation.as_ref() {
                    if pending.checkpoint_id.is_some() {
                        target_cp_id = pending.checkpoint_id.clone();
                    }
                }
                for admitted in &drained_cmd {
                    if let SessionCommand::Rotate { checkpoint_id } = &admitted.command {
                        target_cp_id = Some(checkpoint_id.clone());
                    }
                }
                if let Some(live) = entry.runtime.live.as_ref() {
                    for admitted in &live.overflow {
                        if let SessionCommand::Rotate { checkpoint_id } = &admitted.command {
                            target_cp_id = Some(checkpoint_id.clone());
                        }
                    }
                }
            }
            if let (Some(store), Some(cp_id)) = (mgr.store.as_ref(), target_cp_id.as_ref()) {
                if let Err(err) = store.commit(StoreOp::RotateSession {
                    cwd: entry.summary.cwd.clone(),
                    switch_guest,
                    session_id: session_id.to_owned(),
                    active_checkpoint_id: cp_id.clone(),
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
                    return Err(Box::new((proc, push_guard, err)));
                }
            }
            // A queued manual checkpoint can win during auto-checkpoint creation.
            if let Some(row) = &mut usage {
                row.rotated(if target_cp_id != cp_id {
                    RotationReason::Manual
                } else {
                    reason
                });
            }
            // Park before cancelling the launch, and revoke before releasing either lock.
            let names = if cwd_change {
                mgr.unregister_pins(session_id);
                vec![]
            } else {
                workspace
                    .as_mut()
                    .map(|ws| ws.commit(mgr))
                    .unwrap_or_default()
            };
            let live = entry.runtime.take_live().unwrap();
            drop(workspace);
            if let Some(new) = switch_guest {
                let old = entry.repl_guest.replace(new).unwrap();
                let mut note = format!("REPL switched {} → {}", old.as_str(), new.as_str());
                if !names.is_empty() {
                    note.push_str("; cleared old bindings: ");
                    note.push_str(&names.join(", "));
                }
                entry.guest_switch_note = Some(note);
            }
            entry.summary.status = SessionStatus::Hibernated;
            entry.set_driver_handle(None);
            entry.summary.context_usage = None;
            entry.summary.resume_mode = None;
            entry.resume_mode = None;
            entry.sample_origin = None;
            let mut cp_digest_rev = None;
            if let Some(ref cp_id) = target_cp_id {
                entry.summary.active_checkpoint_id = Some(cp_id.clone());
                if let Some(ref store) = mgr.store {
                    if let Ok(Some(cp)) = store.get_context_checkpoint(cp_id) {
                        if cp.session_id == session_id {
                            cp_digest_rev = cp.digest_rev;
                            entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                        }
                    }
                }
                entry.checkpoint_seed_pending = true;
            }
            let room = entry.summary.channel_id.clone();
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
            drop(inner);
            if let Some(room_id) = room.as_deref() {
                mgr.comms
                    .reconcile_watches_on_rotation(session_id, room_id, cp_digest_rev);
            }
            pending_cwds
        };
        drop(usage);
        let _ = proc.shutdown().await;
        drop(push_guard);
        for (queued_cwd, queued_reply) in pending_cwds {
            let res = mgr.set_cwd(session_id, &queued_cwd).await;
            let _ = queued_reply.send(res);
        }
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) {
            return Ok(());
        }
        // Recheck generation and lifecycle under the gate after shutdown so a concurrent
        // reset, stop, removal, or competing wake during shutdown is NEVER overridden by
        // a stale handoff or stale Hibernated event.
        let (latest_summary, saved_handoff) = {
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return Ok(());
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_some()
            {
                return Ok(());
            }
            (entry.summary.clone(), entry.runtime.rotating_handoff.take())
        };
        if let Some(overflow) = saved_handoff.filter(|q| !q.is_empty()) {
            let handoff = Handoff {
                init: ticket,
                pending: Vec::new(),
                overflow,
                failover_origin: None,
            };
            if mgr
                .resume_locked(session_id, WakeIntent::Internal, Some(handoff))
                .is_err()
            {
                mgr.publish_snapshot(latest_summary);
            }
        } else {
            mgr.publish_snapshot(latest_summary);
            drop(ticket);
            drop(gate);
            mgr.comms.coordination_ready.notify_one();
        }
        Ok(())
    }
}
