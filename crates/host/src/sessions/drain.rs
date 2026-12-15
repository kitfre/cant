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
    Draining(Instant),
    Stopping,
}

impl Phase {
    pub(super) fn running(&self) -> bool {
        matches!(self, Self::Running)
    }
    pub(super) fn can_continue(&self) -> bool {
        match self {
            Self::Running => true,
            Self::Draining(deadline) => Instant::now() < *deadline,
            Self::Stopping => false,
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

pub(super) struct Ticket {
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

    // An external post and its addressed turns are one admission. The later
    // ordered broadcast retires the same per-recipient push watermarks.
    pub(crate) fn publish<T>(
        self: &Arc<Self>,
        send: impl FnOnce() -> Result<T, String>,
        message: impl FnOnce(&T) -> Option<&ChannelMessage>,
    ) -> Result<T, String> {
        let gate = self.admit()?;
        let result = send()?;
        if let Some(msg) = message(&result) {
            self.route_locked(&gate, msg, None, false);
        }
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
        if matches!(phase, Phase::Stopping) {
            return;
        }
        *phase = Phase::Stopping;
        self.shutting_down.store(true, Ordering::SeqCst);
        // Messages parked behind an interrupted recovery writer were never
        // authorized turns. Do not turn them into claims to drain them.
        for entry in self.inner.lock().unwrap().sessions.values() {
            let held = entry.runtime.held.len();
            if held != 0 {
                eprintln!(
                    "[cantd] {}: abandoning {held} parked message(s); room history retained",
                    entry.summary.id
                );
            }
        }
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

    pub(crate) fn request_shutdown(
        &self,
        drain_ms: Option<u64>,
    ) -> Result<(DaemonResponse, TaskTrackerToken), String> {
        let mut phase = self.gate();
        let response = if let Some(ms) = drain_ms {
            if !(1..=3_600_000).contains(&ms) {
                return Err("drain_ms must be in 1..=3600000".into());
            }
            if phase.running() {
                *phase = Phase::Draining(Instant::now() + Duration::from_millis(ms));
                self.drain.changed.notify_one();
            }
            let remaining = match *phase {
                Phase::Draining(deadline) => deadline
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
        if phase.running() {
            *phase = Phase::Draining(Instant::now() + Duration::from_secs(30));
            self.drain.changed.notify_one();
        } else {
            self.stop_locked(&mut phase);
        }
    }

    pub(crate) async fn wait_stopping(&self) {
        loop {
            let deadline = {
                let mut phase = self.gate();
                match *phase {
                    Phase::Running => None,
                    Phase::Stopping => break,
                    Phase::Draining(deadline) => {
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
