//! Monotonically sequenced event log with bounded durable replay ring and live broadcast.
//!
//! Durable state-change events receive a sequential `u64` cursor scoped to the daemon's
//! `epoch` UUID and are retained in a bounded 4,096-entry ring. Ephemeral streaming events
//! (`session_delta`, `job_output`) omit `seq` and bypass the replay ring so high-frequency
//! token streams never evict state transitions.

use crate::repl::ReplManager;
use cant_protocol::daemon::{ChannelMessage, DaemonEvent, ResyncReason};
use cant_protocol::pool::PoolSnapshot;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const DEFAULT_RING_CAPACITY: usize = 4096;
const BROADCAST_CAPACITY: usize = 2048;

#[derive(Clone)]
pub(crate) enum EventItem {
    JobLifecycle {
        owner_sid: String,
        event: DaemonEvent,
    },
    JobOutput {
        owner_sid: String,
        event: DaemonEvent,
    },
    Session {
        session_id: String,
        event: DaemonEvent,
    },
    CommsNotice {
        target_sid: String,
        event: DaemonEvent,
    },
    ChannelUpdate((String, Option<ChannelMessage>)),
    ChannelDeleted {
        channel_id: String,
    },
    RoomEnv {
        channel_id: String,
        event: DaemonEvent,
    },
    WorkspacePool {
        snapshot: PoolSnapshot,
    },
}

impl EventItem {
    pub(crate) fn is_ephemeral(&self) -> bool {
        match self {
            Self::JobOutput { .. } => true,
            Self::Session { event, .. } => event.is_ephemeral(),
            Self::JobLifecycle { event, .. }
            | Self::CommsNotice { event, .. }
            | Self::RoomEnv { event, .. } => event.is_ephemeral(),
            Self::ChannelUpdate(_) | Self::ChannelDeleted { .. } | Self::WorkspacePool { .. } => {
                false
            }
        }
    }

    /// Authorize and project an event item for a specific subscriber filter.
    pub(crate) fn project(
        &self,
        filter: &SyncFilter,
        manager: &ReplManager,
    ) -> Option<DaemonEvent> {
        let session_filter = filter.session_id.as_deref();
        match self {
            Self::JobLifecycle { owner_sid, event } => {
                let job_owner = session_filter.map(|sid| manager.sessions().job_owner(sid));
                job_owner
                    .as_deref()
                    .is_none_or(|f| f == owner_sid)
                    .then(|| event.clone())
            }
            Self::JobOutput { owner_sid, event } => {
                if !filter.include_output {
                    return None;
                }
                let job_owner = session_filter.map(|sid| manager.sessions().job_owner(sid));
                job_owner
                    .as_deref()
                    .is_none_or(|f| f == owner_sid)
                    .then(|| event.clone())
            }
            Self::Session { session_id, event } => session_filter
                .is_none_or(|f| f == session_id)
                .then(|| event.clone()),
            Self::CommsNotice { target_sid, event } => {
                if !filter.include_channels {
                    return None;
                }
                if session_filter != Some(target_sid.as_str()) {
                    return None;
                }
                let authorized = match event {
                    DaemonEvent::ChannelMessage { notice } => manager
                        .comms()
                        .can_access_channel(Some(target_sid), &notice.channel_id),
                    DaemonEvent::RoomWatchTriggered { channel_id, .. } => manager
                        .comms()
                        .can_access_channel(Some(target_sid), channel_id),
                    _ => false,
                };
                authorized.then(|| event.clone())
            }
            Self::ChannelUpdate(update) => {
                if !filter.include_channel_updates {
                    return None;
                }
                manager
                    .comms()
                    .project_channel_update(session_filter, update.clone())
            }
            Self::ChannelDeleted { channel_id } => {
                // Only the unscoped local workbench receives deleted IDs (no channel
                // remains against which to check scoped viewers' membership).
                (filter.include_channel_updates && session_filter.is_none()).then(|| {
                    DaemonEvent::ChannelDeleted {
                        channel_id: channel_id.clone(),
                    }
                })
            }
            Self::RoomEnv { channel_id, event } => {
                if !filter.include_channel_updates {
                    return None;
                }
                manager
                    .comms()
                    .can_access_channel(session_filter, channel_id)
                    .then(|| event.clone())
            }
            Self::WorkspacePool { snapshot } => (filter.include_workspace_pool
                && session_filter.is_none())
            .then(|| DaemonEvent::WorkspacePoolUpdated {
                snapshot: snapshot.clone(),
            }),
        }
    }
}

#[derive(Clone)]
pub(crate) struct SyncFilter {
    pub session_id: Option<String>,
    pub include_channels: bool,
    pub include_channel_updates: bool,
    pub include_workspace_pool: bool,
    pub include_output: bool,
}

#[derive(Clone)]
pub(crate) struct LiveEntry {
    pub seq: Option<u64>,
    pub item: EventItem,
}

#[derive(Clone)]
pub(crate) struct SequencedItem {
    pub seq: u64,
    pub item: EventItem,
}

struct RingState {
    epoch: String,
    latest_seq: u64,
    ring: VecDeque<SequencedItem>,
    capacity: usize,
}

impl RingState {
    fn earliest_seq(&self) -> u64 {
        self.ring.front().map_or(0, |e| e.seq)
    }
}

pub(crate) struct SyncSubscription {
    pub epoch: String,
    pub synced_seq: u64,
    pub resync: Option<(ResyncReason, u64, u64)>,
    pub replay: Vec<SequencedItem>,
    pub live: broadcast::Receiver<Arc<LiveEntry>>,
}

pub struct EventLog {
    state: Mutex<RingState>,
    tx: broadcast::Sender<Arc<LiveEntry>>,
}

impl Default for EventLog {
    fn default() -> Self {
        Self::new()
    }
}

impl EventLog {
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_RING_CAPACITY)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            state: Mutex::new(RingState {
                epoch: Uuid::new_v4().to_string(),
                latest_seq: 0,
                ring: VecDeque::with_capacity(capacity.min(DEFAULT_RING_CAPACITY)),
                capacity: capacity.max(1),
            }),
            tx,
        }
    }

    /// Return `(epoch, earliest_seq, latest_seq)` for `GET /v2/health` and resync notices.
    pub fn frontier(&self) -> (String, u64, u64) {
        let guard = self.state.lock().unwrap();
        (guard.epoch.clone(), guard.earliest_seq(), guard.latest_seq)
    }

    pub(crate) fn publish(&self, item: EventItem) -> Option<u64> {
        if item.is_ephemeral() {
            let entry = Arc::new(LiveEntry { seq: None, item });
            let _ = self.tx.send(entry);
            return None;
        }
        let mut guard = self.state.lock().unwrap();
        guard.latest_seq = guard.latest_seq.saturating_add(1);
        let seq = guard.latest_seq;
        if guard.ring.len() >= guard.capacity {
            guard.ring.pop_front();
        }
        guard.ring.push_back(SequencedItem {
            seq,
            item: item.clone(),
        });
        let entry = Arc::new(LiveEntry {
            seq: Some(seq),
            item,
        });
        let _ = self.tx.send(entry);
        Some(seq)
    }

    /// Atomically subscribe to live events and compute the replay slice or resync notice.
    pub(crate) fn subscribe_since(
        &self,
        epoch: Option<&str>,
        since: Option<u64>,
    ) -> SyncSubscription {
        let guard = self.state.lock().unwrap();
        let live = self.tx.subscribe();
        let current_epoch = guard.epoch.clone();
        let earliest = guard.earliest_seq();
        let latest = guard.latest_seq;

        // Cold connect: epoch omitted/null and since omitted/0 -> live tail immediately.
        if epoch.is_none() && since.unwrap_or(0) == 0 {
            return SyncSubscription {
                epoch: current_epoch,
                synced_seq: latest,
                resync: None,
                replay: Vec::new(),
                live,
            };
        }

        // Mismatched epoch (e.g. daemon restarted).
        if let Some(client_epoch) = epoch {
            if client_epoch != current_epoch {
                return SyncSubscription {
                    epoch: current_epoch,
                    synced_seq: latest,
                    resync: Some((ResyncReason::EpochChanged, earliest, latest)),
                    replay: Vec::new(),
                    live,
                };
            }
        }

        let cursor = since.unwrap_or(0);
        if cursor > latest {
            return SyncSubscription {
                epoch: current_epoch,
                synced_seq: latest,
                resync: Some((ResyncReason::CursorAhead, earliest, latest)),
                replay: Vec::new(),
                live,
            };
        }
        if earliest > 0 && cursor.saturating_add(1) < earliest {
            return SyncSubscription {
                epoch: current_epoch,
                synced_seq: latest,
                resync: Some((ResyncReason::CursorEvicted, earliest, latest)),
                replay: Vec::new(),
                live,
            };
        }

        let replay: Vec<SequencedItem> = guard
            .ring
            .iter()
            .filter(|entry| entry.seq > cursor)
            .cloned()
            .collect();

        SyncSubscription {
            epoch: current_epoch,
            synced_seq: latest,
            resync: None,
            replay,
            live,
        }
    }

    /// Spawn background collector tasks forwarding all manager broadcasts into this `EventLog`.
    pub(crate) fn spawn_collector(
        self: &Arc<Self>,
        manager: &Arc<ReplManager>,
        stop: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        // Subscribe synchronously before spawning so no event emitted right after
        // startup or WS handshake can race collector initialization.
        let mut job_rx = manager.jobs().subscribe_split();
        let mut sessions_rx = manager.sessions().subscribe_events();
        let mut comms_rx = manager.comms().subscribe_events();
        let mut deletions_rx = manager.comms().subscribe_deletions();
        let mut channel_updates_rx = manager.comms().subscribe_channel_updates();
        let mut env_updates_rx = manager.comms().subscribe_env_updates();
        let mut pool_rx = manager.sessions().pool().subscribe().ok();
        let log = Arc::clone(self);
        let mgr = Arc::clone(manager);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    changed = async { pool_rx.as_mut().unwrap().changed().await }, if pool_rx.is_some() => {
                        if changed.is_err() {
                            pool_rx = None;
                            continue;
                        }
                        let snapshot = (**pool_rx.as_mut().unwrap().borrow_and_update()).clone();
                        log.publish(EventItem::WorkspacePool { snapshot });
                    }
                    ev = job_rx.lifecycle.recv() => match ev {
                        Ok((owner_sid, event)) => {
                            log.publish(EventItem::JobLifecycle { owner_sid, event });
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            for job in mgr.jobs().list_all_jobs(None) {
                                let owner_sid = job.session_id.clone();
                                log.publish(EventItem::JobLifecycle {
                                    owner_sid,
                                    event: DaemonEvent::JobUpdated { job },
                                });
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    ev = job_rx.output.recv() => match ev {
                        Ok((owner_sid, event)) => {
                            log.publish(EventItem::JobOutput { owner_sid, event });
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    ev = sessions_rx.recv() => match ev {
                        Ok((session_id, event)) => {
                            log.publish(EventItem::Session { session_id, event });
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            let (sessions, pending) = mgr.sessions().list_sessions();
                            for session in sessions {
                                let sid = session.id.clone();
                                log.publish(EventItem::Session {
                                    session_id: sid,
                                    event: DaemonEvent::SessionUpdated { session },
                                });
                            }
                            for request in pending {
                                let sid = request.session_id.clone();
                                log.publish(EventItem::Session {
                                    session_id: sid,
                                    event: DaemonEvent::SessionPermissionRequested { request },
                                });
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    ev = comms_rx.recv() => match ev {
                        Ok((target_sid, event)) => {
                            log.publish(EventItem::CommsNotice { target_sid, event });
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    ev = deletions_rx.recv() => match ev {
                        Ok(channel_id) => {
                            log.publish(EventItem::ChannelDeleted { channel_id });
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    ev = channel_updates_rx.recv() => match ev {
                        Ok(update) => {
                            log.publish(EventItem::ChannelUpdate(update));
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    ev = env_updates_rx.recv() => match ev {
                        Ok((channel_id, event)) => {
                            log.publish(EventItem::RoomEnv { channel_id, event });
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn deleted(id: &str) -> EventItem {
        EventItem::ChannelDeleted {
            channel_id: id.into(),
        }
    }

    fn delta(text: &str) -> EventItem {
        EventItem::Session {
            session_id: "sess_1".into(),
            event: DaemonEvent::SessionDelta {
                reply_position: None,
                session_id: "sess_1".into(),
                text: text.into(),
            },
        }
    }

    #[test]
    fn cold_connect_skips_replay_and_never_requests_resync() {
        let log = EventLog::with_capacity(8);
        assert_eq!(log.publish(deleted("ch-1")), Some(1));
        assert_eq!(log.publish(deleted("ch-2")), Some(2));
        let sub = log.subscribe_since(None, None);
        assert!(sub.resync.is_none());
        assert!(sub.replay.is_empty());
        assert_eq!(sub.synced_seq, 2);
    }

    #[test]
    fn warm_reconnect_replays_exact_missing_window_including_zero_to_one_boundary() {
        let log = EventLog::with_capacity(8);
        let (epoch, earliest, latest) = log.frontier();
        assert_eq!((earliest, latest), (0, 0));

        assert_eq!(log.publish(deleted("ch-1")), Some(1));
        assert_eq!(log.publish(deleted("ch-2")), Some(2));
        assert_eq!(log.publish(deleted("ch-3")), Some(3));

        // since=0 with earliest=1 -> since + 1 == earliest -> replays 1..=3 cleanly!
        let sub0 = log.subscribe_since(Some(&epoch), Some(0));
        assert!(sub0.resync.is_none());
        let seqs: Vec<u64> = sub0.replay.iter().map(|e| e.seq).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
        assert_eq!(sub0.synced_seq, 3);

        let sub1 = log.subscribe_since(Some(&epoch), Some(1));
        assert!(sub1.resync.is_none());
        let seqs1: Vec<u64> = sub1.replay.iter().map(|e| e.seq).collect();
        assert_eq!(seqs1, vec![2, 3]);
    }

    #[test]
    fn ephemeral_deltas_never_consume_seq_or_evict_durable_events() {
        let log = EventLog::with_capacity(4);
        let (epoch, _, _) = log.frontier();
        assert_eq!(log.publish(deleted("ch-1")), Some(1));
        for i in 0..100 {
            assert_eq!(log.publish(delta(&format!("tok-{i}"))), None);
        }
        assert_eq!(log.publish(deleted("ch-2")), Some(2));

        let (_, earliest, latest) = log.frontier();
        assert_eq!((earliest, latest), (1, 2));
        let sub = log.subscribe_since(Some(&epoch), Some(0));
        assert!(sub.resync.is_none());
        assert_eq!(sub.replay.len(), 2);
    }

    #[test]
    fn resync_required_on_eviction_epoch_change_or_cursor_ahead() {
        let log = EventLog::with_capacity(2);
        let (epoch, _, _) = log.frontier();
        for i in 1..=5 {
            assert_eq!(log.publish(deleted(&format!("ch-{i}"))), Some(i));
        }
        // Retained window is [4, 5].
        let evicted = log.subscribe_since(Some(&epoch), Some(2));
        assert_eq!(evicted.resync, Some((ResyncReason::CursorEvicted, 4, 5)));

        // Cursor 3 is exact boundary (3 + 1 == 4) -> replays [4, 5] without resync!
        let exact = log.subscribe_since(Some(&epoch), Some(3));
        assert!(exact.resync.is_none());
        assert_eq!(
            exact.replay.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![4, 5]
        );

        let wrong_epoch = log.subscribe_since(Some("other-epoch"), Some(4));
        assert_eq!(wrong_epoch.resync, Some((ResyncReason::EpochChanged, 4, 5)));

        let ahead = log.subscribe_since(Some(&epoch), Some(99));
        assert_eq!(ahead.resync, Some((ResyncReason::CursorAhead, 4, 5)));
    }
}
