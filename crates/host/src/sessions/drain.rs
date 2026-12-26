//! Admission and shutdown share the wake fence. Dropping an inbox (including
//! during unwind) must release its work without acquiring that fence or inner.
use super::*;
use cant_protocol::daemon::{DaemonResponse, DrainPhase, DrainSession};
use std::future::Future;
use std::{collections::BTreeMap, sync::MutexGuard, time::Duration};
use tokio::{
    sync::Notify,
    task::AbortHandle,
    time::{timeout, Instant},
};
use tokio_util::task::{task_tracker::TaskTrackerToken, TaskTracker};

#[derive(Default)]
pub(crate) enum Phase {
    #[default]
    Running,
    AfterTurn {
        ticket: u64,
        timeout: Duration,
    },
    Draining {
        deadline: Instant,
        restart: bool,
    },
    Stopping {
        restart: bool,
        flush_deadline: Option<Instant>,
    },
    Committed {
        flush_deadline: Option<Instant>,
    },
}

impl Phase {
    // Explicit operator shutdown takes precedence over a self-restart.
    fn cancel_restart(&mut self) {
        match self {
            Self::AfterTurn { .. } => *self = Self::Running,
            Self::Draining { restart, .. } | Self::Stopping { restart, .. } => *restart = false,
            _ => (),
        }
    }

    pub(super) fn running(&self) -> bool {
        matches!(self, Self::Running | Self::AfterTurn { .. })
    }
    pub(super) fn can_continue(&self) -> bool {
        match self {
            Self::Running | Self::AfterTurn { .. } => true,
            Self::Draining { deadline, .. } => Instant::now() < *deadline,
            Self::Stopping { .. } | Self::Committed { .. } => false,
        }
    }
}

#[derive(Default)]
pub(super) struct Drain {
    work: Mutex<BTreeMap<u64, Work>>,
    next: std::sync::atomic::AtomicU64,
    changed: Notify,
    acks: TaskTracker,
    supervisors: TaskTracker,
    aborts: Mutex<Vec<AbortHandle>>,
}

struct Work {
    session: String,
    phase: DrainPhase,
    seq: Option<u64>,
}

// The connection owns this slot until it writes the reply. Only the idle
// evaluation that actually requests a restart installs a ticket in it.
tokio::task_local! {
    pub(crate) static REPL_RESPONSE: Arc<std::sync::OnceLock<Ticket>>;
}

pub(crate) struct Ticket {
    drain: Arc<Drain>,
    id: u64,
}

impl Ticket {
    pub(super) fn set(&self, phase: DrainPhase, seq: Option<u64>) {
        let mut work = self.drain.work.lock().unwrap();
        let item = work.get_mut(&self.id).unwrap();
        item.phase = phase;
        item.seq = seq;
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.drain.work.lock().unwrap().remove(&self.id);
        self.drain.changed.notify_one();
    }
}

impl Drain {
    // A command is still busy between dequeue and dispatch, including while
    // the retired writer shuts down. Inbox capacity cannot detect this window.
    pub(super) fn has_work(&self, session: &str, except: Option<&Ticket>) -> bool {
        self.work.lock().unwrap().iter().any(|(&id, work)| {
            work.session == session && except.is_none_or(|ticket| ticket.id != id)
        })
    }

    pub(super) fn ticket(self: &Arc<Self>, session: &str, phase: DrainPhase) -> Ticket {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.work.lock().unwrap().insert(
            id,
            Work {
                session: session.into(),
                phase,
                seq: None,
            },
        );
        Ticket {
            drain: self.clone(),
            id,
        }
    }

    pub(super) fn owner(&self) -> TaskTrackerToken {
        self.supervisors.token()
    }

    pub(super) fn supervise(&self, task: impl Future<Output = ()> + Send + 'static) {
        let handle = self.supervisors.spawn(task).abort_handle();
        let mut aborts = self.aborts.lock().unwrap();
        aborts.retain(|h| !h.is_finished());
        aborts.push(handle);
    }
}

impl SessionManager {
    // A failed launch can unwind while holding the admission fence. Its
    // RuntimeExit drops the live writer; the lifecycle itself is still valid.
    pub(super) fn gate(&self) -> MutexGuard<'_, Phase> {
        self.wake_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn admit(&self) -> Result<MutexGuard<'_, Phase>, String> {
        let guard = self.gate();
        if !guard.running() {
            return Err("daemon draining; retry after restart".into());
        }
        Ok(guard)
    }

    pub(super) fn admitted(&self, sid: &str, command: SessionCommand) -> Admitted {
        Admitted {
            command,
            ticket: self.drain.ticket(sid, DrainPhase::Queued),
        }
    }

    pub(super) async fn enqueue(
        &self,
        session: &str,
        tx: mpsc::Sender<Admitted>,
        command: SessionCommand,
    ) -> Result<(), String> {
        let permit = tx
            .reserve()
            .await
            .map_err(|_| format!("Session '{session}' is no longer running."))?;
        let _gate = self.admit()?;
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(session).ok_or("Session removed")?;
        if !entry.runtime.active()
            || !entry
                .runtime
                .commands()
                .is_some_and(|current| current.same_channel(&tx))
        {
            return Err("Session generation changed; retry".into());
        }
        if let SessionCommand::SetModel { driver, .. } = &command {
            entry.check_switch(*driver)?;
        }
        permit.send(self.admitted(session, command));
        Ok(())
    }

    // Stage with the locked session snapshot. A live writer also gets drain
    // tickets before admission reopens; a detached writer needs only the inbox.
    pub(crate) fn publish<T>(
        self: &Arc<Self>,
        send: impl FnOnce(Recipients<'_>) -> Result<T, String>,
    ) -> Result<T, String> {
        let _gate = self.admit()?;
        let mut inner = self.inner.lock().unwrap();
        let result = send(Recipients(Some(&inner)))?;
        self.reserve_admitted(&mut inner);
        Ok(result)
    }

    fn snapshot(&self, remaining_ms: u64) -> DaemonResponse {
        let inner = self.inner.lock().unwrap();
        let work = self.drain.work.lock().unwrap();
        let mut sessions = BTreeMap::new();
        let mut queued = 0;
        for item in work.values() {
            queued += usize::from(item.phase == DrainPhase::Queued);
            // Keep aggregate counts exact even for a large backlog. Bound
            // both the snapshot allocation and the response frame.
            if sessions.len() >= 64 && !sessions.contains_key(&item.session) {
                continue;
            }
            let entry = inner.sessions.get(&item.session);
            let session = sessions
                .entry(&item.session)
                .or_insert_with(|| DrainSession {
                    session_id: item.session.clone(),
                    channel_id: entry.and_then(|e| e.summary.channel_id.clone()),
                    handle: entry
                        .and_then(|e| e.summary.handle.as_ref())
                        .filter(|h| h.len() <= 128 && h.bytes().all(is_handle_char))
                        .cloned(),
                    phase: DrainPhase::Queued,
                    turn_seq: None,
                    pending_permissions: entry.map_or(0, |e| e.pending_permissions.len()),
                    queued: 0,
                });
            if item.phase == DrainPhase::Queued {
                session.queued += 1;
            } else {
                session.phase = item.phase;
                session.turn_seq = item.seq;
            }
        }
        DaemonResponse::Draining {
            remaining_ms,
            total: work.len(),
            sessions: sessions.into_values().collect(),
            queued,
            supervised: false,
        }
    }

    pub(super) fn continuing(&self, phase: &mut Phase) -> bool {
        if !phase.can_continue() {
            self.stop_locked(phase);
            return false;
        }
        true
    }

    fn stop_locked(&self, phase: &mut Phase) {
        if matches!(phase, Phase::Stopping { .. } | Phase::Committed { .. }) {
            return;
        }
        let (restart, flush_deadline) = match *phase {
            Phase::Draining { deadline, restart } => (restart, Some(deadline)),
            _ => (false, None),
        };
        *phase = Phase::Stopping {
            restart,
            flush_deadline,
        };
        self.shutting_down.store(true, Ordering::SeqCst);
        if let DaemonResponse::Draining {
            total,
            sessions,
            queued,
            ..
        } = self.snapshot(0)
        {
            if total > 0 {
                eprintln!("[cantd] stopping with {total} unfinished requests ({queued} queued, not started): {sessions:?}");
            }
        }
        self.drain.changed.notify_one();
    }

    pub(crate) fn response_guard(&self) -> TaskTrackerToken {
        self.drain.acks.token()
    }

    pub(crate) fn active_turns(&self) -> usize {
        self.drain
            .work
            .lock()
            .unwrap()
            .values()
            .filter(|w| w.seq.is_some())
            .count()
    }

    pub(crate) fn check_restart_allowed(&self) -> Result<(), String> {
        let phase = self.gate();
        match *phase {
            Phase::Running | Phase::AfterTurn { .. } | Phase::Draining { restart: true, .. } => {
                drop(phase);
                crate::daemon::daemon_executable().map(|_| ())
            }
            _ => Err("Daemon already shutting down".into()),
        }
    }

    pub(crate) fn request_restart(
        &self,
        id: &str,
        reason: Option<&str>,
        drain_timeout_secs: Option<u64>,
    ) -> Result<(bool, usize), String> {
        let phase = self.gate();
        self.steward(id)?;
        self.schedule_restart_locked(phase, Some(id), reason, drain_timeout_secs, "Steward")
    }

    /// Schedule a graceful daemon restart on behalf of a local operator/client
    /// (does not require a live Steward session).
    pub(crate) fn request_operator_restart(
        &self,
        origin_session: Option<&str>,
        reason: Option<&str>,
        drain_timeout_secs: Option<u64>,
    ) -> Result<(bool, usize), String> {
        let phase = self.gate();
        self.schedule_restart_locked(
            phase,
            origin_session,
            reason,
            drain_timeout_secs,
            "Operator",
        )
    }

    fn schedule_restart_locked(
        &self,
        mut phase: MutexGuard<'_, Phase>,
        origin_session: Option<&str>,
        reason: Option<&str>,
        drain_timeout_secs: Option<u64>,
        actor: &str,
    ) -> Result<(bool, usize), String> {
        let work = self.drain.work.lock().unwrap();
        let active_turns = work.values().filter(|w| w.seq.is_some()).count();
        match *phase {
            Phase::AfterTurn { .. } | Phase::Draining { restart: true, .. } => {
                return Ok((true, active_turns))
            }
            Phase::Running => (),
            _ => return Err("Daemon already shutting down".into()),
        }
        // Pin this exact turn, not the session: a queued follow-up must not
        // renew the deadline. Ticket drop follows final reply persistence.
        let timeout = Duration::from_secs(drain_timeout_secs.unwrap_or(30).clamp(1, 120));
        let turn = origin_session.and_then(|id| {
            work.iter()
                .find_map(|(&ticket, w)| (w.session == id && w.seq.is_some()).then_some(ticket))
        });
        drop(work);
        crate::daemon::daemon_executable()?;
        let origin = turn.or_else(|| {
            origin_session.and_then(|id| {
                REPL_RESPONSE
                    .try_with(|slot| {
                        slot.get_or_init(|| self.drain.ticket(id, DrainPhase::Running))
                            .id
                    })
                    .ok()
            })
        });
        *phase = match origin {
            Some(ticket) => Phase::AfterTurn { ticket, timeout },
            None => Phase::Draining {
                deadline: Instant::now() + timeout,
                restart: true,
            },
        };
        drop(phase);
        self.drain.changed.notify_one();
        if let Some(reason) = control_reason(reason) {
            eprintln!("[cantd] {actor} scheduled restart: {reason}");
        }
        Ok((false, active_turns))
    }

    #[cfg(test)]
    pub(crate) fn request_shutdown(
        &self,
        drain_ms: Option<u64>,
    ) -> Result<(DaemonResponse, TaskTrackerToken), String> {
        self.request_shutdown_with_restart(drain_ms, false, false)
    }

    pub(crate) fn request_shutdown_with_restart(
        &self,
        drain_ms: Option<u64>,
        restart: bool,
        force: bool,
    ) -> Result<(DaemonResponse, TaskTrackerToken), String> {
        let mut phase = self.gate();
        if matches!(*phase, Phase::Committed { .. }) {
            return Err("Shutdown decision already committed".into());
        }
        if drain_ms.is_some_and(|ms| !(1..=3_600_000).contains(&ms)) {
            return Err("drain_ms must be in 1..=3600000".into());
        }
        if force && restart {
            // Force-restart under supervision immediately interrupts any active
            // drain and commits restart=true so the daemon exits RESTART_EXIT_CODE.
            *phase = Phase::Stopping {
                restart: true,
                flush_deadline: None,
            };
            self.shutting_down.store(true, Ordering::SeqCst);
            self.drain.changed.notify_one();
            return Ok((self.snapshot(0), self.drain.acks.token()));
        }
        if !restart {
            phase.cancel_restart();
        }
        let response = if let Some(ms) = drain_ms {
            if phase.running() {
                *phase = Phase::Draining {
                    deadline: Instant::now() + Duration::from_millis(ms),
                    restart,
                };
                self.drain.changed.notify_one();
            }
            let remaining = match *phase {
                Phase::Draining { deadline, .. } => deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis() as u64,
                _ => 0,
            };
            self.snapshot(remaining)
        } else {
            self.stop_locked(&mut phase);
            DaemonResponse::Ok
        };
        Ok((response, self.drain.acks.token()))
    }

    pub(crate) fn shutdown_signal(&self) {
        let mut phase = self.gate();
        phase.cancel_restart();
        if phase.running() {
            *phase = Phase::Draining {
                deadline: Instant::now() + Duration::from_secs(30),
                restart: false,
            };
            self.drain.changed.notify_one();
        } else {
            self.stop_locked(&mut phase);
        }
    }

    pub(crate) async fn wait_stopping(&self) -> bool {
        loop {
            let deadline = {
                let mut phase = self.gate();
                match *phase {
                    Phase::Running => None,
                    Phase::Stopping { .. } | Phase::Committed { .. } => break,
                    Phase::AfterTurn { ticket, timeout } => {
                        if !self.drain.work.lock().unwrap().contains_key(&ticket) {
                            *phase = Phase::Draining {
                                deadline: Instant::now() + timeout,
                                restart: true,
                            };
                            continue;
                        }
                        None
                    }
                    Phase::Draining { deadline, .. } => {
                        if Instant::now() >= deadline || self.drain.work.lock().unwrap().is_empty()
                        {
                            self.stop_locked(&mut phase);
                            break;
                        }
                        Some(deadline)
                    }
                }
            };
            let changed = self.drain.changed.notified();
            match deadline {
                None => changed.await,
                Some(at) => {
                    let _ = tokio::time::timeout_at(at, changed).await;
                }
            }
        }
        self.drain.acks.close();
        let _ = timeout(Duration::from_millis(250), self.drain.acks.wait()).await;
        // A shutdown accepted during the response barrier still wins. Once
        // committed, late RPCs must not acknowledge a cancellation.
        let mut phase = self.gate();
        let (restart, flush_deadline) = match *phase {
            Phase::Stopping {
                restart,
                flush_deadline,
            } => (restart, flush_deadline),
            Phase::Committed { flush_deadline } => (false, flush_deadline),
            _ => (false, None),
        };
        *phase = Phase::Committed { flush_deadline };
        restart
    }

    /// Bounded time budget available for flushing deferred REPL checkpoints during drain/shutdown.
    pub(crate) fn drain_flush_budget(&self) -> Duration {
        let phase = self.gate();
        let deadline = match *phase {
            Phase::Draining { deadline, .. } => Some(deadline),
            Phase::Stopping { flush_deadline, .. } | Phase::Committed { flush_deadline } => {
                flush_deadline
            }
            Phase::Running | Phase::AfterTurn { .. } => None,
        };
        match deadline {
            Some(deadline) => deadline
                .saturating_duration_since(Instant::now())
                .clamp(Duration::from_millis(500), Duration::from_secs(15)),
            None => Duration::from_secs(5),
        }
    }

    pub fn shutdown_all(&self) {
        self.stop_locked(&mut self.gate());
        self.comms.coordination_ready.notify_one();
        self.pool.stop_admission();
        self.drain.supervisors.close();
        let stops: Vec<_> = self
            .inner
            .lock()
            .unwrap()
            .sessions
            .values()
            .filter_map(|entry| entry.runtime.live.as_ref().map(|live| live.stop.clone()))
            .collect();
        for stop in stops {
            stop.cancel();
        }
    }

    pub(crate) async fn finish_shutdown(&self) {
        let tasks = &self.drain.supervisors;
        if timeout(Duration::from_secs(4), tasks.wait()).await.is_err() {
            for handle in self.drain.aborts.lock().unwrap().drain(..) {
                handle.abort();
            }
            if timeout(Duration::from_secs(1), tasks.wait()).await.is_err() {
                // Abort is cooperative. Keep SQLite and the socket lock until
                // every supervisor and process-group owner has really exited.
                eprintln!("[cantd] session shutdown stalled; retaining daemon lock until exit");
                tasks.wait().await;
            }
        }
        self.pool.revoke_active();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn drain_flush_budget_honors_custom_drain_timeout_after_wait_stopping_commits() {
        let make = || SessionManager::new(Arc::new(crate::comms::CommsHub::new()));

        // 10s drain -> after wait_stopping() commits, budget stays near 10s (not 5s fallback).
        let mgr_long = make();
        let (_, ack) = mgr_long.request_shutdown(Some(10_000)).unwrap();
        drop(ack);
        assert!(!mgr_long.wait_stopping().await);
        let budget_long = mgr_long.drain_flush_budget();
        assert!(
            budget_long > Duration::from_secs(8) && budget_long <= Duration::from_secs(10),
            "expected ~10s flush budget after commit, got {budget_long:?}"
        );

        // 2s drain -> after wait_stopping() commits, budget stays <= 2s (not 5s fallback).
        let mgr_short = make();
        let (_, ack) = mgr_short.request_shutdown(Some(2_000)).unwrap();
        drop(ack);
        assert!(!mgr_short.wait_stopping().await);
        let budget_short = mgr_short.drain_flush_budget();
        assert!(
            budget_short >= Duration::from_millis(500) && budget_short <= Duration::from_secs(2),
            "expected <=2s flush budget after commit, got {budget_short:?}"
        );

        // 60s drain -> clamped to 15s upper bound.
        let mgr_cap = make();
        let (_, ack) = mgr_cap.request_shutdown(Some(60_000)).unwrap();
        drop(ack);
        assert!(!mgr_cap.wait_stopping().await);
        assert_eq!(mgr_cap.drain_flush_budget(), Duration::from_secs(15));

        // Expired 1ms drain -> clamped to 500ms floor.
        let mgr_floor = make();
        let (_, ack) = mgr_floor.request_shutdown(Some(1)).unwrap();
        drop(ack);
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert!(!mgr_floor.wait_stopping().await);
        assert_eq!(mgr_floor.drain_flush_budget(), Duration::from_millis(500));
    }
}
