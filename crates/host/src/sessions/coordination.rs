//! Delivery is level-triggered. Only the durable begin-turn transaction transfers
//! ownership from a pending notice to an interrupted/retryable user turn.
use super::*;
use std::collections::BTreeMap;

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
    Ordinary,
    Recovery,
    RecoveryOnly,
}

impl NoticeKind {
    pub(super) fn audience(self) -> TurnAudience {
        match self {
            Self::Direct => TurnAudience::Direct,
            Self::Ordinary | Self::Recovery | Self::RecoveryOnly => TurnAudience::Coordination,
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
    Addressed,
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
        let home = s.channel_id.as_deref();
        let allowed = match self {
            Self::Resume | Self::Retry => true,
            Self::Addressed => {
                home.is_some_and(|room| mgr.comms.authorized_members(room, &[&s.id]))
            }
            Self::Coordination(key) => {
                s.status == SessionStatus::Hibernated
                    && matches!(entry.runtime.turn, TurnState::Idle)
                    && mgr.comms.authorized_notice(key, home)
            }
            Self::Recovery(key) => {
                s.role == AgentRole::Steward
                    && entry.runtime.generation == 0
                    && (s.status == SessionStatus::Hibernated
                        || (s.status == SessionStatus::Interrupted
                            && matches!(entry.runtime.turn, TurnState::Interrupted { .. })))
                    && mgr.comms.authorized_notice(key, home)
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
                && matches!(e.runtime.turn,TurnState::Interrupted{seq,..} if seq==child.seq)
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
                || !self.still_interrupted(child, &key.room)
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
        Some(format!(
            "[daemon-recovered {}] Interrupted peers: {}.{parked} \
             Inspect sessions/list, relevant <peer>/status, room/digest and workspaces/list. \
             Check completed side effects and slot state first. Only send a fresh scoped \
             sessions/prompt to your own peer where safe and authorized; restore a missing \
             watch before delegation. Other owners' peers and pooled workspaces are review-only. \
             Do not replay, approve, land or discard by default. Surface uncertainty or a \
             promised result deliberately; no routine chat.",
            label.chars().take(80).collect::<String>(),
            list.join(", ")
        ))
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

    // Both the scanner and fresh addressed wakes promote under the admission gate.
    // Holds have no ticket or notification cursor until the bounded inbox accepts them.
    pub(super) fn promote_held(&self, sid: &str, room: &str, runtime: &mut SessionRuntime) {
        let live = runtime.live.as_ref().unwrap();
        while !runtime.held.is_empty() {
            let Ok(permit) = live.cmd_tx.try_reserve() else {
                break;
            };
            let command = runtime.held.pop_front().unwrap();
            let source = match &command {
                SessionCommand::Prompt { source_seq, .. } => *source_seq,
                _ => None,
            };
            permit.send(self.admitted(sid, command));
            if let Some(seq) = source {
                self.comms.mark_room_admitted(room, sid, seq);
            }
        }
    }

    // Called from a blocking task, never the channel broadcast reader. Reservations
    // belong to LiveSession, so a dead writer cannot strand a pending key.
    pub(super) fn scan_pending(self: &Arc<Self>) {
        {
            let Ok(_gate) = self.admit() else {
                return;
            };
            let mut inner = self.inner.lock().unwrap();
            for entry in inner.sessions.values_mut().filter(|e| {
                !e.runtime.held.is_empty() && e.runtime.active() && !e.runtime.recovering()
            }) {
                let sid = &entry.summary.id;
                let Some(room) = entry
                    .summary
                    .channel_id
                    .as_deref()
                    .filter(|ch| self.comms.authorized_members(ch, &[sid]))
                else {
                    entry.runtime.held.clear();
                    continue;
                };
                self.promote_held(sid, room, &mut entry.runtime);
            }
        }
        for (key, wake) in self.comms.ready_notices() {
            let Ok(guard) = self.admit() else {
                return;
            };
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(&key.recipient) else {
                continue;
            };
            if entry.runtime.recovering()
                || entry.runtime.auto_paused
                || !self
                    .comms
                    .authorized_notice(&key, entry.summary.channel_id.as_deref())
            {
                continue;
            }
            if entry.runtime.active() {
                let live = entry.runtime.live.as_mut().unwrap();
                if !live.queued.contains(&key) {
                    if let Ok(permit) = live.cmd_tx.try_reserve() {
                        live.queued.insert(key.clone());
                        permit.send(
                            self.admitted(&entry.summary.id, SessionCommand::Coordinate(key)),
                        );
                    }
                }
            } else if wake
                && entry.runtime.live.is_none()
                && entry.summary.status == SessionStatus::Hibernated
                && !entry.runtime.auto_paused
            {
                drop(inner);
                self.auto_wake(&guard, &key, WakeIntent::Coordination(&key));
            }
        }
    }

    fn auto_wake(
        self: &Arc<Self>,
        guard: &std::sync::MutexGuard<'_, Phase>,
        key: &NoticeKey,
        intent: WakeIntent<'_>,
    ) {
        if let Err(err) = self.wake_session_locked(guard, &key.recipient, intent) {
            self.report_coordination_error(&key.recipient, err);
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
            self.emit(
                id,
                DaemonEvent::SessionUpdated {
                    session: e.summary.clone(),
                },
            );
        }
    }

    pub(super) fn begin_prompt(
        &self,
        id: &str,
        generation: u64,
        prompt: &str,
        audience: TurnAudience,
    ) -> Result<Option<u64>, String> {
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
        self.publish_claim(entry, turn);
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
    fn publish_claim(&self, entry: &mut SessionEntry, turn: SessionTurn) {
        let seq = turn.seq;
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
        self.emit(
            &entry.summary.id,
            DaemonEvent::SessionUpdated {
                session: entry.summary.clone(),
            },
        );
    }

    /// A room post is an external effect. Keep the claim until the assistant
    /// history, terminal status and any required handoff commit together.
    pub(super) fn finalize_turn(
        &self,
        id: &str,
        stamp: TurnStamp,
        end: TurnEnd,
        post: impl FnOnce(&str) -> bool,
    ) -> Result<(), String> {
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
        let posted = !text.is_empty() && post(&text);
        let handoff = self.parent_handoff(&inner, id, stamp, posted, &text, error.as_deref());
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
        let commit = |notice: Option<StoreOp>| {
            if let Some(store) = &self.store {
                let mut ops = vec![StoreOp::ReleaseTurnClaim {
                    session_id: id.into(),
                    turn_seq: stamp.seq,
                    epoch: store.daemon_epoch_id().into(),
                    status,
                    error: error.clone(),
                }];
                if let Some(turn) = &assistant {
                    ops.push(StoreOp::InsertTurn {
                        session_id: id.into(),
                        next_turn_seq: turn.seq,
                        turn: turn.clone(),
                        audience: stamp.audience,
                    });
                }
                ops.extend(notice);
                store.commit(StoreOp::Atomic(ops))?;
            }
            Ok(())
        };
        match handoff {
            Some((room, parent, notice)) => {
                self.comms.commit_handoff(&room, &parent, notice, commit)?
            }
            None => commit(None)?,
        }
        let entry = inner.sessions.get_mut(id).unwrap();
        if let Some(turn) = assistant {
            entry.next_turn_seq = turn.seq;
            entry.turns.push(turn);
            SessionEntry::trim_history(&mut entry.turns, entry.summary.interrupted_turn_seq);
        }
        if let TurnState::RecoveryOnly { phase, .. } = &mut entry.runtime.turn {
            *phase = RecoveryPhase::Starting;
        } else {
            entry.runtime.turn = TurnState::Idle;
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
                self.emit(
                    id,
                    DaemonEvent::SessionUpdated {
                        session: entry.summary.clone(),
                    },
                );
            }
        }
        Ok(())
    }

    pub(super) fn begin_coordination(
        &self,
        key: &NoticeKey,
        generation: u64,
    ) -> Result<Option<NoticeClaim>, String> {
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
        let parked = e.runtime.recovering();
        let parked_seq = e.summary.interrupted_turn_seq;
        let seq = e.next_turn_seq + 1;
        let home = e.summary.channel_id.clone();
        let claimed = self.comms.claim_notice(key, home.as_deref(), |ctx| {
            let crate::comms::coordination::ClaimContext {
                notice,
                label,
                delta,
                members,
                message,
                consume,
            } = ctx;
            let kind = match notice {
                Coordination::Direct { .. } => NoticeKind::Direct,
                Coordination::Recovered { .. } if parked => NoticeKind::RecoveryOnly,
                Coordination::Recovered { .. } => NoticeKind::Recovery,
                _ => NoticeKind::Ordinary,
            };
            let prompt = match notice {
                Coordination::Direct { .. } => {
                    let msg = message.expect("verified direct message");
                    Some(crate::comms::coordination::direct_header(msg) + &msg.body)
                }
                Coordination::Watch {
                    watch_id,
                    change,
                    note,
                    count,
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
                    Some(format!(
                        "[room-watch {label} r{} · {watch_id}]{hits}\n  {} {}  (by {}){note}",
                        change.rev, change.key, detail, change.by_handle
                    ))
                }
                Coordination::ChildEnded {
                    handle,
                    failed,
                    excerpt,
                    ..
                } => {
                    let kind = if *failed { "error" } else { "idle" };
                    let delta = delta.map(|d| format!("{d}\n\n")).unwrap_or_default();
                    Some(format!(
                        "{delta}[peer-turn-ended @{handle} ({kind})]: {excerpt}"
                    ))
                }
                Coordination::Recovered { children } => {
                    inner.recovery_prompt(key, label, children, members, parked)
                }
            };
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
        })?;
        let Some((turn, kind)) = claimed.flatten() else {
            return Ok(None);
        };
        let entry = inner.sessions.get_mut(id).unwrap();
        let prompt = turn.text.clone();
        self.publish_claim(entry, turn);
        Ok(Some(NoticeClaim { prompt, seq, kind }))
    }

    pub(crate) fn start_boot_recovery(self: &Arc<Self>, stop: CancellationToken) {
        let candidates = std::mem::take(&mut *self.boot_candidates.lock().unwrap());
        if candidates.is_empty() {
            return;
        }
        let mgr = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut rooms = BTreeMap::<String, Vec<InterruptedChild>>::new();
            {
                let inner = mgr.inner.lock().unwrap();
                for child in candidates {
                    if let Some(room) = inner
                        .sessions
                        .get(&child.id)
                        .and_then(|e| e.summary.channel_id.clone())
                    {
                        rooms.entry(room).or_default().push(child);
                    }
                }
            }
            for (room, children) in rooms {
                if stop.is_cancelled() {
                    break;
                }
                mgr.recover_room(&room, children, &stop);
            }
        });
    }

    fn recover_room(
        self: &Arc<Self>,
        room: &str,
        mut children: Vec<InterruptedChild>,
        stop: &CancellationToken,
    ) {
        let guard = self.gate();
        if stop.is_cancelled() || !guard.running() {
            return;
        }
        let inner = self.inner.lock().unwrap();
        children.retain(|c| {
            inner.still_interrupted(c, room) && inner.sessions[&c.id].runtime.generation == 0 && {
                let p = &inner.sessions[&c.parent];
                p.runtime.generation == 0
                    && matches!(
                        (p.summary.status, p.runtime.turn),
                        (SessionStatus::Hibernated, TurnState::Idle)
                            | (SessionStatus::Interrupted, TurnState::Interrupted { .. })
                    )
                    && self.comms.authorized_members(room, &[&c.id, &c.parent])
            }
        });
        children.sort_by(|a, b| a.id.cmp(&b.id));
        let Some(parent) = children
            .iter()
            .map(|c| &c.parent)
            .min_by_key(|id| (inner.sessions[*id].created_at, *id))
            .cloned()
        else {
            return;
        };
        let staged = self.comms.stage_recovery(room, &parent, children, |c| {
            inner.still_interrupted(c, room)
        });
        drop(inner);
        match staged {
            Ok(Some(key)) if !stop.is_cancelled() => {
                self.auto_wake(&guard, &key, WakeIntent::Recovery(&key))
            }
            Err(err) => self.report_coordination_error(&parent, err),
            _ => {}
        }
    }
}
