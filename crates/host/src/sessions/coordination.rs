//! Delivery is level-triggered. Only the durable begin-turn transaction transfers
//! ownership from a pending notice to an interrupted/retryable user turn.
use super::*;
use crate::comms::coordination::{Lane, Offer};
use std::collections::BTreeMap;

enum ScanBatch {
    Recovery {
        batch: Vec<(String, Vec<InterruptedChild>)>,
        stop: CancellationToken,
    },
    Wakes {
        wakes: Vec<NoticeKey>,
        full: bool,
    },
}

#[derive(Default)]
pub(super) struct BootRecovery {
    rooms: BTreeMap<String, Vec<InterruptedChild>>,
    stop: CancellationToken,
}

#[derive(Clone, Copy)]
pub(super) struct InterruptedTurn {
    pub seq: u64,
    pub audience: TurnAudience,
}
#[derive(Clone, Copy)]
pub(super) enum RecoveryPhase {
    Starting,
    Running(u64),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum NoticeKind {
    Direct,
    RoomPost(TurnAudience, u64),
    Ordinary,
    Jobs,
    LostJobs,
    Recovery,
    RecoveryOnly,
}

impl NoticeKind {
    pub(super) fn is_job(self) -> bool {
        matches!(self, Self::Jobs | Self::LostJobs)
    }

    pub(super) fn source_seq(self) -> Option<u64> {
        match self {
            Self::RoomPost(_, seq) => Some(seq),
            _ => None,
        }
    }
    pub(super) fn audience(self) -> TurnAudience {
        match self {
            Self::Direct => TurnAudience::Direct,
            Self::RoomPost(audience, _) => audience,
            Self::Ordinary | Self::Jobs | Self::LostJobs | Self::Recovery | Self::RecoveryOnly => {
                TurnAudience::Coordination
            }
        }
    }
}

pub(super) struct NoticeClaim {
    pub prompt: String,
    pub seq: u64,
    pub kind: NoticeKind,
}

impl SessionRuntime {
    pub(super) fn recovering(&self) -> bool {
        matches!(self.turn, TurnState::RecoveryOnly { .. })
    }
    pub(super) fn ensure_available(&self) -> Result<(), String> {
        if self.recovering() {
            Err("Steward recovery busy; retry after it finishes".into())
        } else {
            Ok(())
        }
    }
}

impl SessionEntry {
    pub(super) fn restore_parked(&mut self) -> bool {
        let parked = match self.runtime.turn {
            TurnState::RecoveryOnly { parked, .. } | TurnState::RetryStarting(parked) => parked,
            _ => return false,
        };
        self.runtime.turn = TurnState::Interrupted {
            seq: parked.seq,
            audience: parked.audience,
        };
        self.summary.status = SessionStatus::Interrupted;
        self.summary.interrupted_turn_seq = Some(parked.seq);
        true
    }
}

#[derive(Clone, Copy)]
pub(super) enum WakeIntent<'a> {
    Resume,
    Retry,
    Internal,
    Coordination(&'a NoticeKey),
    Recovery(&'a NoticeKey),
}
impl<'a> WakeIntent<'a> {
    pub(super) fn key(self) -> Option<&'a NoticeKey> {
        match self {
            Self::Coordination(k) | Self::Recovery(k) => Some(k),
            _ => None,
        }
    }
    pub(super) fn automatic(self) -> bool {
        !matches!(self, Self::Resume | Self::Retry)
    }
    pub(super) fn validate(self, mgr: &SessionManager, entry: &SessionEntry) -> Result<(), String> {
        let s = &entry.summary;
        if self.automatic() && entry.runtime.auto_paused {
            return Err("Automatic coordination is paused".into());
        }
        let allowed = match self {
            Self::Resume | Self::Retry | Self::Internal => true,
            Self::Coordination(key) => {
                s.status == SessionStatus::Hibernated
                    && matches!(entry.runtime.turn, TurnState::Idle)
                    && (!key.is_jobs() || mgr.jobs.has_active_notice(&s.id))
                    && mgr.comms.authorized_notice(key, s)
            }
            Self::Recovery(key) => {
                s.role == AgentRole::Steward
                    && entry.runtime.generation == 0
                    && (s.status == SessionStatus::Hibernated
                        || (s.status == SessionStatus::Interrupted
                            && matches!(entry.runtime.turn, TurnState::Interrupted { .. })))
                    && mgr.comms.authorized_notice(key, s)
            }
        };
        if allowed {
            Ok(())
        } else {
            Err("Session no longer eligible for automatic wake".into())
        }
    }
}

impl SessionsInner {
    fn still_interrupted(&self, child: &InterruptedChild, room: &str) -> bool {
        self.sessions.get(&child.id).is_some_and(|e| {
            e.summary.role == AgentRole::Peer
                && e.summary.status == SessionStatus::Interrupted
                && e.summary.channel_id.as_deref() == Some(room)
                && e.summary.parent_session_id.as_ref() == Some(&child.parent)
                && matches!(e.runtime.turn,TurnState::Interrupted{seq,audience} if seq==child.seq && audience != TurnAudience::Direct)
        }) && self.sessions.get(&child.parent).is_some_and(|p| {
            p.summary.role == AgentRole::Steward
                && p.summary.channel_id.as_deref() == Some(room)
                && p.summary.status != SessionStatus::Stopped
        })
    }

    fn recovery_prompt(
        &self,
        key: &NoticeKey,
        label: &str,
        children: &[InterruptedChild],
        members: &std::collections::BTreeSet<String>,
        parked: bool,
        language: crate::language::Language,
    ) -> Option<String> {
        let mut count = 0;
        let mut list = Vec::new();
        let name = |id: &str| {
            self.sessions[id]
                .summary
                .handle
                .as_deref()
                .unwrap_or(id)
                .chars()
                .take(64)
                .collect::<String>()
        };
        for child in children {
            if !members.contains(&child.id)
                || !members.contains(&child.parent)
                || !self.still_interrupted(child, key.room.as_deref()?)
            {
                continue;
            }
            if count < 8 {
                list.push(format!(
                    "@{} (owner @{}, turn {})",
                    name(&child.id),
                    name(&child.parent),
                    child.seq
                ));
            }
            count += 1;
        }
        if count == 0 {
            return None;
        }
        if count > list.len() {
            list.push(format!("+{} omitted", count - list.len()));
        }
        let parked = if parked {
            " Your prior turn is parked, not retried."
        } else {
            ""
        };
        let (sessions, workspaces, prompt) = match language.prompt_syntax() {
            PromptSyntax::Steel | PromptSyntax::Janet => {
                ("sessions/list", "workspaces/list", "sessions/prompt")
            }
            PromptSyntax::Monty => ("sessions.list", "workspaces.list", "sessions.prompt"),
            PromptSyntax::Neutral => ("session status", "workspace status", "session prompt"),
        };
        Some(format!(
            "[daemon-recovered {}] Interrupted peers: {}.{parked} \
             Inspect {sessions}, relevant <peer>/status, room/digest and {workspaces}. \
             Check completed side effects and slot state first. Only send a fresh scoped \
             {prompt} to your own peer where safe and authorized; restore a missing \
             watch before delegation. Other owners' peers and pooled workspaces are review-only. \
             Do not replay, approve, land or discard by default. Surface uncertainty or a \
             promised result deliberately; no routine chat.",
            label.chars().take(80).collect::<String>(),
            list.join(", ")
        ))
    }
}

fn render_reports(notice: &Coordination) -> Option<String> {
    let Coordination::ChildEnded {
        handle,
        child_id,
        omitted,
        failed,
        excerpt,
        earlier,
        ..
    } = notice
    else {
        return None;
    };
    let mut lines = Vec::new();
    if omitted.total != 0 {
        lines.push(format!(
            "{} earlier reports omitted ({} errors); see session history {child_id}",
            omitted.total, omitted.errors
        ));
    }
    for report in earlier {
        let kind = if report.failed { "error" } else { "idle" };
        lines.push(format!(
            "[peer-turn-ended @{handle} ({kind})]: {} (turn {})",
            report.excerpt, report.turn_seq
        ));
    }
    // Legacy rows may predate suppression of empty acknowledgements.
    if *failed || !crate::comms::coordination::silent(excerpt) {
        let kind = if *failed { "error" } else { "idle" };
        lines.push(format!("[peer-turn-ended @{handle} ({kind})]: {excerpt}"));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

// Persist this marker with ReleaseTurnClaim. Do not copy arbitrary provider
// diagnostics (which may include request headers) into the session error.
pub(super) const QUOTA_PAUSE: &str =
    "Provider quota exhausted; coordination paused until resume or sessions/set-model";

/// Protocol errors may wrap a provider diagnostic in transport details. In
/// assistant output accept only an error line, never a mention in prose.
fn is_quota_exhausted(error: Option<&str>, text: &str) -> bool {
    use std::sync::LazyLock;
    const DIAGNOSTIC: &str = concat!(
        r"(?:individual quota reached|quota (?:reached|exceeded)|insufficient_quota|",
        r"(?:you (?:have )?)?exceeded your current quota|rate[ _-]limit[ _-]exceeded|",
        r"(?:\d+[- ]hour )?(?:third-party )?usage limit reached|you(?:'|’| ha)ve hit your usage limit|",
        r"too many requests|(?:http(?:/\d(?:\.\d)?)?|status(?: code)?|code|error)[\s\x22:=]+429)\b"
    );
    static PROTOCOL: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(&format!(
            r"(?i)\b{DIAGNOSTIC}|(?:^|:\s*)429\b|\(429\)\s*$|\busageLimitExceeded\b"
        ))
        .unwrap()
    });
    static WARNING: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(&format!(
            r"(?i)^(?:(?:⚠️?\s*|(?:api )?error:\s*){DIAGNOSTIC}(?:[.:!…,;].*|\s+too many requests)?|{DIAGNOSTIC}(?:\s+too many requests)?[.!…]*)$"
        ))
        .unwrap()
    });
    let line = text.trim();
    error.is_some_and(|e| PROTOCOL.is_match(e))
        || (line.len() <= 512 && !line.contains('\n') && WARNING.is_match(line))
}

#[test]
fn quota_classifier_distinguishes_provider_lines_from_discussion() {
    for line in [
        "⚠ Individual quota reached...",
        "⚠ 5-hour third-party usage limit reached. Resets later.",
        "insufficient_quota",
        "Error: rate limit exceeded",
        "quota exceeded",
        "HTTP 429 Too Many Requests",
    ] {
        assert!(is_quota_exhausted(None, line), "{line}");
        assert!(is_quota_exhausted(Some(&format!("provider: {line}")), ""));
    }
    for error in [
        "agy ACP session/prompt: Resource exhausted (429)",
        "Codex turn failed: You’ve hit your usage limit",
        "Codex turn failed: 429 Too Many Requests",
        "Codex turn failed: 429",
    ] {
        assert!(is_quota_exhausted(Some(error), ""), "{error}");
    }
    for text in [
        "HTTP 429 is our retry case",
        "HTTP 429: the retry example is documented.",
        "Quota exceeded. I added a test for this message.",
        "Documented quota exceeded and rate limit exceeded.",
        "⚠ Test HTTP 429 handling",
        "Error: tests expected insufficient_quota",
        "Here is the output:\n⚠ Individual quota reached",
        "quota exceeded checks passed",
        "HTTP 4290",
    ] {
        assert!(!is_quota_exhausted(None, text), "{text}");
    }
}

impl SessionManager {
    pub(super) fn is_recovering(&self, id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(id)
            .is_some_and(|e| e.runtime.recovering())
    }

    // Reserve in commit order under the admission gate. A live writer may
    // carry drain tickets beyond cmd_tx capacity, never a second prompt body.
    // No later input may bypass a blocked head, even on a subsequent scan.
    pub(super) fn reserve_admitted(&self, inner: &mut SessionsInner) {
        self.reserve_live(inner, &self.comms.pending_notices(), true);
    }

    fn reserve_live(&self, inner: &mut SessionsInner, pending: &[Offer], admitting: bool) {
        let mut blocked = HashSet::new();
        for Offer { key, lane, .. } in pending {
            let sid = &key.recipient;
            let Some(entry) = inner.sessions.get_mut(sid) else {
                continue;
            };
            if blocked.contains(sid)
                || !entry.runtime.active()
                || entry.runtime.recovering()
                || entry.runtime.auto_paused
                || matches!(
                    entry.summary.status,
                    SessionStatus::Interrupted | SessionStatus::Stopped | SessionStatus::Error
                )
                || !self.comms.authorized_notice(key, &entry.summary)
            {
                continue;
            }
            let live = entry.runtime.live.as_mut().unwrap();
            // A failed direct claim must be reservable again before its successor.
            if *lane == Lane::Direct {
                blocked.insert(sid.clone());
            }
            if live.queued.contains(key) {
                continue;
            }
            let permit = live
                .overflow
                .is_empty()
                .then(|| live.cmd_tx.try_reserve().ok())
                .flatten();
            if permit.is_none() && !(admitting && *lane == Lane::Input) {
                blocked.insert(sid.clone());
                continue;
            }
            live.queued.insert(key.clone());
            let command = self.admitted(sid, SessionCommand::Coordinate(key.clone()));
            if let Some(permit) = permit {
                permit.send(command);
            } else {
                live.overflow.push_back(command);
                live.overflow_ready.notify_one();
            }
            tracing::debug!(recipient = %sid, cause = %key.cause, disposition = "Enqueued", "live reservation");
        }
    }

    fn collect_scan_batch(&self) -> Option<ScanBatch> {
        const LIMIT: usize = 4;
        let mut inner = self.inner.lock().unwrap();
        // A completion, resume, or model switch may have made an idle session
        // eligible. Busy turns consume notices inline or at finalize_turn.
        let owners = self.jobs.active_notice_owners();
        for owner in &owners {
            if let Some(entry) = inner.sessions.get(owner).filter(|e| e.awaits_jobs()) {
                self.stage_jobs_wake(entry);
            }
        }
        let pending = self.comms.pending_notices();
        self.reserve_live(&mut inner, &pending, false);
        if inner.recovery.stop.is_cancelled() {
            return None;
        }
        let capacity = LIMIT.saturating_sub(
            inner
                .sessions
                .values()
                .filter(|e| e.summary.status == SessionStatus::Starting)
                .count(),
        );
        // Recovery owns the generation-zero fence. Schedule it first, but
        // only out of the same launch budget as ordinary inbox wakes.
        if !inner.recovery.rooms.is_empty() {
            if capacity == 0 {
                return None;
            }
            let stop = inner.recovery.stop.clone();
            let batch: Vec<_> = (0..capacity)
                .filter_map(|_| inner.recovery.rooms.pop_first())
                .collect();
            return Some(ScanBatch::Recovery { batch, stop });
        }
        let mut selected = HashSet::new();
        let mut wakes = Vec::new();
        for Offer { key, wake, .. } in pending {
            let sid = &key.recipient;
            let Some(entry) = inner.sessions.get(sid) else {
                continue;
            };
            if entry.runtime.live.is_some() || selected.contains(sid) {
                continue;
            }
            // A persisted marker alone never wakes a session. Only an unread,
            // live active batch can do so; validate again after pool admission.
            let wake = if key.is_jobs() {
                owners.contains(sid)
            } else {
                wake
            };
            let reason = if !wake {
                "not wake eligible"
            } else if entry.runtime.auto_paused {
                "auto paused"
            } else if entry.summary.status != SessionStatus::Hibernated
                || !matches!(entry.runtime.turn, TurnState::Idle)
            {
                "session fenced"
            } else if !self.comms.authorized_notice(&key, &entry.summary) {
                "unauthorized"
            } else if wakes.len() == capacity {
                "launch limit"
            } else {
                selected.insert(sid.clone());
                wakes.push(key);
                continue;
            };
            tracing::debug!(recipient = %sid, cause = %key.cause, reason, status = ?entry.summary.status, "rescan deferred");
        }
        let full = capacity > 0 && wakes.len() == capacity;
        Some(ScanBatch::Wakes { wakes, full })
    }

    // Each pass and the number of outstanding launches are bounded. Init and
    // detach notify the scanner when a slot opens; a failed launch is paused.
    pub(super) async fn scan_pending_async(self: &Arc<Self>) {
        let batch = {
            let Ok(_guard) = self.admit() else {
                return;
            };
            let Some(batch) = self.collect_scan_batch() else {
                return;
            };
            batch
        };
        match batch {
            ScanBatch::Recovery { batch, stop } => {
                for (room, children) in batch {
                    self.recover_room_async(&room, children, &stop).await;
                }
                // Also advance if every room was stale or failed synchronously.
                self.comms.coordination_ready.notify_one();
            }
            ScanBatch::Wakes { wakes, full } => {
                for key in wakes {
                    tracing::info!(recipient = %key.recipient, cause = %key.cause, "rescan wake");
                    self.auto_wake_async(&key, WakeIntent::Coordination(&key))
                        .await;
                }
                // Even if all launches failed synchronously, reach the next batch.
                if full {
                    self.comms.coordination_ready.notify_one();
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn scan_pending(self: &Arc<Self>) {
        let guard = match self.admit() {
            Ok(g) => g,
            Err(_) => return,
        };
        let Some(batch) = self.collect_scan_batch() else {
            return;
        };
        match batch {
            ScanBatch::Recovery { batch, stop } => {
                for (room, children) in batch {
                    if let Some(key) = self.stage_room_recovery(&guard, &room, children, &stop) {
                        self.auto_wake(&guard, &key, WakeIntent::Recovery(&key));
                    }
                }
                self.comms.coordination_ready.notify_one();
            }
            ScanBatch::Wakes { wakes, full } => {
                for key in wakes {
                    tracing::info!(recipient = %key.recipient, cause = %key.cause, "rescan wake");
                    self.auto_wake(&guard, &key, WakeIntent::Coordination(&key));
                }
                if full {
                    self.comms.coordination_ready.notify_one();
                }
            }
        }
    }

    fn handle_auto_wake_error(&self, key: &NoticeKey, intent: WakeIntent<'_>, err: String) {
        // A comms-only revocation can race either launch validation. A
        // superseded hint says nothing about the health of the driver.
        let obsolete = self
            .inner
            .lock()
            .unwrap()
            .sessions
            .get(&key.recipient)
            .is_none_or(|e| intent.validate(self, e).is_err());
        if obsolete {
            tracing::debug!(recipient = %key.recipient, cause = %key.cause, "obsolete wake; rescanning");
            self.comms.coordination_ready.notify_one();
            return;
        }
        tracing::warn!(recipient = %key.recipient, cause = %key.cause, "automatic wake failed; paused");
        self.report_coordination_error(&key.recipient, err);
    }

    #[cfg(test)]
    pub(super) fn auto_wake(
        self: &Arc<Self>,
        guard: &std::sync::MutexGuard<'_, Phase>,
        key: &NoticeKey,
        intent: WakeIntent<'_>,
    ) {
        if let Err(err) = self.wake_session_locked(guard, &key.recipient, intent) {
            self.handle_auto_wake_error(key, intent, err);
        }
    }

    async fn auto_wake_async(self: &Arc<Self>, key: &NoticeKey, intent: WakeIntent<'_>) {
        let reacquired = match self.reacquire_for_resume(&key.recipient, intent).await {
            Ok(v) => v,
            Err(err) => {
                self.handle_auto_wake_error(key, intent, err);
                return;
            }
        };
        let Ok(guard) = self.admit() else {
            if reacquired && self.live_summary(&key.recipient).is_none() {
                self.pool.close_session(&key.recipient);
            }
            return;
        };
        if let Err(err) = self.wake_session_locked(&guard, &key.recipient, intent) {
            if reacquired && self.live_summary(&key.recipient).is_none() {
                self.pool.close_session(&key.recipient);
            }
            self.handle_auto_wake_error(key, intent, err);
        }
    }

    fn report_coordination_error(&self, id: &str, err: String) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(e) = inner.sessions.get_mut(id) {
            e.runtime.auto_paused = true;
            e.summary.last_error = Some(redact(format!(
                "Coordination deferred; explicit repair or resume required: {err}"
            )));
            e.persist(self.store.as_deref());
            self.publish_summary(e);
        }
    }

    // Best effort: an obsolete ending is dropped again when dequeued.
    fn retire_idle_handoffs(&self, child: &str) {
        if let Err(err) = self.comms.retire_idle_handoffs(child) {
            tracing::warn!(child, %err, "stale handoffs not retired");
        }
    }

    pub(super) fn begin_prompt(
        &self,
        id: &str,
        generation: u64,
        prompt: &str,
        audience: TurnAudience,
    ) -> Result<Option<u64>, String> {
        let policy = self.context_config_policy();
        let mut guard = self.gate();
        if !self.continuing(&mut guard) {
            return Err("Daemon stopping".into());
        }
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(id).filter(|e| {
            e.runtime.active()
                && e.runtime.generation == generation
                && matches!(
                    e.runtime.turn,
                    TurnState::Idle | TurnState::RetryStarting(_)
                )
        }) else {
            return Ok(None);
        };
        let seq = entry.next_turn_seq + 1;
        let turn = SessionTurn {
            seq,
            role: "user".into(),
            text: redact(prompt.into()),
            timestamp_ms: now_ms(),
        };
        self.commit_claim(id, &turn, audience, None, None)?;
        entry.summary.interrupted_turn_seq = None;
        self.publish_claim(entry, turn, &policy);
        self.retire_idle_handoffs(id);
        Ok(Some(seq))
    }

    fn commit_claim(
        &self,
        id: &str,
        turn: &SessionTurn,
        audience: TurnAudience,
        parked: Option<u64>,
        delete: Option<StoreOp>,
    ) -> Result<(), String> {
        if let Some(store) = &self.store {
            let mut ops = vec![
                StoreOp::InsertTurn {
                    session_id: id.into(),
                    next_turn_seq: turn.seq,
                    turn: turn.clone(),
                    audience,
                },
                StoreOp::ClaimTurn {
                    session_id: id.into(),
                    turn_seq: turn.seq,
                    daemon_epoch_id: store.daemon_epoch_id().into(),
                    parked,
                },
            ];
            ops.extend(delete);
            store.commit(StoreOp::Atomic(ops))?;
        }
        Ok(())
    }

    // Do not leave an Idle/resettable gap between the SQLite claim and driver I/O.
    fn publish_claim(
        &self,
        entry: &mut SessionEntry,
        turn: SessionTurn,
        policy: &crate::config::CantConfig,
    ) {
        let seq = turn.seq;
        self.record_turn_context_frame(
            &entry.summary.id,
            entry.summary.channel_id.as_deref(),
            crate::store::context::FrameKind::User,
            &turn.text,
            turn.seq,
            turn.timestamp_ms,
        );
        entry.next_turn_seq = seq;
        entry.turns.push(turn);
        SessionEntry::trim_history(&mut entry.turns, entry.summary.interrupted_turn_seq);
        if let TurnState::RecoveryOnly { phase, .. } = &mut entry.runtime.turn {
            *phase = RecoveryPhase::Running(seq);
        } else {
            entry.runtime.turn = TurnState::InFlight(seq);
        }
        entry.summary.status = SessionStatus::Running;
        entry.summary.last_error = None;
        Self::enrich_summary_with(policy, &mut entry.summary, entry.imported_through.is_some());
        self.publish_summary(entry);
    }

    /// A room post is an external effect. Keep the claim until the assistant
    /// history, terminal status and any required handoff commit together.
    pub(super) fn finalize_turn(
        &self,
        id: &str,
        stamp: TurnStamp,
        end: TurnEnd,
        post: impl FnOnce(&str, Recipients<'_>) -> Vec<DeliveryReport>,
    ) -> Result<(), String> {
        let policy = self.context_config_policy();
        let mut guard = self.gate();
        if !self.continuing(&mut guard) {
            return Err("Daemon stopping".into());
        }
        let mut inner = self.inner.lock().unwrap();
        let entry = inner
            .sessions
            .get(id)
            .filter(|e| e.runtime.owns(stamp) && e.runtime.active())
            .ok_or("Turn no longer active")?;
        let (metrics, text, error) = match end {
            TurnEnd::Complete {
                metrics,
                text,
                error,
            } => (Some(metrics), text, error),
            TurnEnd::Failed(error) => (None, String::new(), Some(error)),
        };
        let quota = is_quota_exhausted(error.as_deref(), &text);
        let error = if quota {
            let code = if error.as_deref().is_some_and(|e| e.contains("429")) {
                " (429)"
            } else {
                ""
            };
            Some(format!("{QUOTA_PAUSE}{code}"))
        } else {
            error.map(redact)
        };
        let posted =
            if crate::comms::coordination::silent(&text) || stamp.audience != TurnAudience::Room {
                Vec::new()
            } else {
                post(&text, Recipients(Some(&inner)))
            };
        let handoff = self.handoff_candidate(&inner, id, stamp, &posted, &text, error.as_deref());
        let assistant = (!text.is_empty()).then(|| SessionTurn {
            seq: entry.next_turn_seq + 1,
            role: "assistant".into(),
            text: redact(text),
            timestamp_ms: now_ms(),
        });
        let status = if entry.runtime.recovering() {
            SessionStatus::Interrupted
        } else if metrics.is_some() {
            SessionStatus::Idle
        } else {
            SessionStatus::Error
        };
        let context_usage = entry.summary.context_usage.clone();
        let commit = |notice: Option<StoreOp>| {
            if let Some(store) = &self.store {
                let mut ops = vec![StoreOp::ReleaseTurnClaim {
                    session_id: id.into(),
                    turn_seq: stamp.seq,
                    epoch: store.daemon_epoch_id().into(),
                    status,
                    error: error.clone(),
                    context_usage,
                }];
                if let Some(turn) = &assistant {
                    ops.push(StoreOp::InsertTurn {
                        session_id: id.into(),
                        next_turn_seq: turn.seq,
                        turn: turn.clone(),
                        audience: stamp.audience,
                    });
                }
                if quota {
                    ops.push(StoreOp::SetPendingRotation {
                        session_id: id.into(),
                        checkpoint_id: None,
                    });
                }
                ops.extend(notice);
                store.commit(StoreOp::Atomic(ops))?;
            }
            Ok(())
        };
        match handoff {
            Some(candidate) => self.comms.commit_handoff(candidate, commit)?,
            None => commit(None)?,
        }
        let entry = inner.sessions.get_mut(id).unwrap();
        if let Some(turn) = assistant {
            self.record_turn_context_frame(
                &entry.summary.id,
                entry.summary.channel_id.as_deref(),
                crate::store::context::FrameKind::Assistant,
                &turn.text,
                turn.seq,
                turn.timestamp_ms,
            );
            entry.next_turn_seq = turn.seq;
            entry.turns.push(turn);
            SessionEntry::trim_history(&mut entry.turns, entry.summary.interrupted_turn_seq);
        }
        if let TurnState::RecoveryOnly { phase, .. } = &mut entry.runtime.turn {
            *phase = RecoveryPhase::Starting;
        } else {
            entry.runtime.turn = TurnState::Idle;
        }
        if quota {
            entry.runtime.auto_paused = true;
            entry.pending_rotation = None;
        }
        entry.summary.last_error = error;
        // Error and recovery-only writers publish their terminal state only
        // after generation-checked detach, never a transient reusable Idle.
        if let Some(metrics) = metrics {
            entry.summary.last_turn_metrics = Some(metrics.clone());
            self.emit(
                id,
                DaemonEvent::SessionTurnCompleted {
                    session_id: id.into(),
                    metrics,
                },
            );
            if !entry.runtime.recovering() {
                entry.summary.status = SessionStatus::Idle;
            }
        }
        if entry.summary.status == SessionStatus::Idle || quota {
            Self::enrich_summary_with(
                &policy,
                &mut entry.summary,
                entry.imported_through.is_some(),
            );
            self.publish_summary(entry);
        }
        // A job that settled after the turn's last eval: wake once, not never.
        if entry.awaits_jobs() && self.jobs.has_active_notice(id) {
            self.stage_jobs_wake(entry);
        }
        Ok(())
    }

    pub(super) fn begin_coordination(
        &self,
        key: &NoticeKey,
        generation: u64,
    ) -> Result<Option<NoticeClaim>, String> {
        let policy = self.context_config_policy();
        let mut guard = self.gate();
        if !self.continuing(&mut guard) {
            return Err("Daemon stopping".into());
        }
        let mut inner = self.inner.lock().unwrap();
        let id = &key.recipient;
        let Some(e) = inner.sessions.get_mut(id).filter(|e| {
            e.runtime.generation == generation
                && e.runtime.active()
                && matches!(
                    e.runtime.turn,
                    TurnState::Idle
                        | TurnState::RecoveryOnly {
                            phase: RecoveryPhase::Starting,
                            ..
                        }
                )
        }) else {
            return Ok(None);
        };
        if !e.runtime.live.as_mut().unwrap().queued.remove(key) {
            return Ok(None);
        }
        // Paused: the notice stays durable and is reserved again on resume.
        if e.runtime.auto_paused {
            return Ok(None);
        }
        let parked = e.runtime.recovering();
        let parked_seq = e.summary.interrupted_turn_seq;
        let seq = e.next_turn_seq + 1;
        let claimed = self
            .comms
            .claim_notice(key, &inner.sessions[id].summary, |ctx| {
                let crate::comms::coordination::ClaimContext {
                    notice,
                    linked,
                    label,
                    delta,
                    members,
                    message,
                    consume,
                } = ctx;
                let kind = match notice {
                    Coordination::RoomPost { audience, seq, .. } => {
                        NoticeKind::RoomPost(*audience, *seq)
                    }
                    Coordination::Direct { .. } => NoticeKind::Direct,
                    Coordination::Recovered { .. } if parked => NoticeKind::RecoveryOnly,
                    Coordination::Recovered { .. } => NoticeKind::Recovery,
                    Coordination::Jobs => NoticeKind::Jobs,
                    Coordination::LostJobs => NoticeKind::LostJobs,
                    _ => NoticeKind::Ordinary,
                };
                let commit = |prompt: Option<String>| {
                    let Some(prompt) = prompt else {
                        if let Some(store) = &self.store {
                            store.commit(consume)?;
                        }
                        return Ok(None);
                    };
                    let turn = SessionTurn {
                        seq,
                        role: "user".into(),
                        text: redact(prompt),
                        timestamp_ms: now_ms(),
                    };
                    self.commit_claim(id, &turn, kind.audience(), parked_seq, Some(consume))?;
                    Ok(Some((turn, kind)))
                };
                let prompt = match notice {
                    Coordination::Prompt { prompt, .. } => Some(prompt.clone()),
                    Coordination::RoomPost { .. } => {
                        let msg = message.expect("verified room post");
                        let delta = delta.map(|d| format!("{d}\n\n")).unwrap_or_default();
                        let header = crate::comms::coordination::room_header(msg);
                        Some(format!("{delta}{header}{}", msg.body))
                    }
                    Coordination::Direct { .. } => {
                        let msg = message.expect("verified direct message");
                        Some(crate::comms::coordination::direct_header(msg) + &msg.body)
                    }
                    Coordination::Watch {
                        watch_id,
                        change,
                        snapshot,
                        note,
                        count,
                        ..
                    } => {
                        let detail = change.diff.as_deref().unwrap_or(&change.shape);
                        let note = note
                            .as_ref()
                            .map(|n| format!("\n  note: {n}"))
                            .unwrap_or_default();
                        let hits = if *count > 1 {
                            format!(" ({count} matches)")
                        } else {
                            String::new()
                        };
                        let mut prompt = format!(
                            "[room-watch {label} r{} · {watch_id}]{hits}\n  {} {}  (by {}){note}",
                            change.rev, change.key, detail, change.by_handle
                        );
                        if let Some(status) = snapshot {
                            prompt.push_str("\n  status at trigger: ");
                            prompt.push_str(status);
                        }
                        if let Some(report) = linked.and_then(render_reports) {
                            prompt.push('\n');
                            prompt.push_str(&report);
                        }
                        Some(prompt)
                    }
                    Coordination::ChildEnded { .. } => render_reports(notice).map(|report| {
                        let delta = delta.map(|d| format!("{d}\n\n")).unwrap_or_default();
                        format!("{delta}{report}")
                    }),
                    Coordination::Recovered { children } => {
                        inner.recovery_prompt(key, label, children, members, parked, self.language)
                    }
                    Coordination::Jobs | Coordination::LostJobs => {
                        // A new live batch can share a still-unclaimed loss receipt.
                        return self.jobs.claim_active(id, |batch| {
                            let mut prompt = match batch {
                                Some(text) => text,
                                None if kind == NoticeKind::LostJobs => "[background-jobs]".into(),
                                None => return commit(None),
                            };
                            if kind == NoticeKind::LostJobs {
                                prompt.push_str("\nA prior completion batch was lost when the daemon restarted. Its logs are unavailable; verify outcomes before retrying.");
                            }
                            prompt.push_str(&format!(
                                "\nYour reply stays in session history. Escalate genuine questions or blockers \
                                 explicitly via a watched status update or a direct message using {}.",
                                self.language.prompt_syntax().channel_send()
                            ));
                            commit(Some(prompt))
                        });
                    }
                };
                commit(prompt)
            })?;
        let Some((turn, kind)) = claimed else {
            return Ok(None);
        };
        let entry = inner.sessions.get_mut(id).unwrap();
        let prompt = turn.text.clone();
        self.publish_claim(entry, turn, &policy);
        self.retire_idle_handoffs(id);
        Ok(Some(NoticeClaim { prompt, seq, kind }))
    }

    pub(crate) fn start_boot_recovery(self: &Arc<Self>, stop: CancellationToken) {
        let Ok(_guard) = self.admit() else {
            return;
        };
        let candidates = std::mem::take(&mut *self.boot_candidates.lock().unwrap());
        let mut inner = self.inner.lock().unwrap();
        inner.recovery.stop = stop;
        for child in candidates {
            if let Some(room) = inner
                .sessions
                .get(&child.id)
                .and_then(|e| e.summary.channel_id.clone())
            {
                inner.recovery.rooms.entry(room).or_default().push(child);
            }
        }
        drop(inner);
        self.start_channel_router();
        tracing::debug!("boot inbox rescan");
        self.comms.coordination_ready.notify_one();
    }

    fn stage_room_recovery(
        &self,
        guard: &std::sync::MutexGuard<'_, Phase>,
        room: &str,
        mut children: Vec<InterruptedChild>,
        stop: &CancellationToken,
    ) -> Option<NoticeKey> {
        if stop.is_cancelled() || !guard.running() {
            return None;
        }
        let inner = self.inner.lock().unwrap();
        children.retain(|c| {
            inner.still_interrupted(c, room) && inner.sessions[&c.id].runtime.generation == 0 && {
                let p = &inner.sessions[&c.parent];
                p.runtime.generation == 0
                    && !p.runtime.auto_paused
                    && matches!(
                        (p.summary.status, p.runtime.turn),
                        (SessionStatus::Hibernated, TurnState::Idle)
                            | (SessionStatus::Interrupted, TurnState::Interrupted { .. })
                    )
                    && self.comms.authorized_members(room, &[&c.id, &c.parent])
            }
        });
        children.sort_by(|a, b| a.id.cmp(&b.id));
        let parent = children
            .iter()
            .map(|c| &c.parent)
            .min_by_key(|id| (inner.sessions[*id].created_at, *id))
            .cloned()?;
        let staged = self.comms.stage_recovery(room, &parent, children, |c| {
            inner.still_interrupted(c, room)
        });
        drop(inner);
        match staged {
            Ok(Some(key)) if !stop.is_cancelled() => Some(key),
            Err(err) => {
                self.report_coordination_error(&parent, err);
                None
            }
            _ => None,
        }
    }

    async fn recover_room_async(
        self: &Arc<Self>,
        room: &str,
        children: Vec<InterruptedChild>,
        stop: &CancellationToken,
    ) {
        let key = {
            let Ok(guard) = self.admit() else {
                return;
            };
            self.stage_room_recovery(&guard, room, children, stop)
        };
        if let Some(key) = key {
            self.auto_wake_async(&key, WakeIntent::Recovery(&key)).await;
        }
    }
}
