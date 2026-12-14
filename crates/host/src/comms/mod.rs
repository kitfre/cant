//! Local inter-agent peer discovery and channels (`peers/*` and `channels/*`).

pub mod capabilities;
pub mod env;
pub mod env_capabilities;
pub(crate) mod import;
mod privacy;
pub(crate) use privacy::SessionAdmission;
use privacy::{install_private_room, stage_private_room, PeerView};
#[cfg(test)]
mod tests;

use crate::sessions::{skills::WorkbenchSkills, CleanupAuthority};
use crate::store::{ChannelRow, PersistedWatch, StateStore, StoreOp};
use cant_protocol::daemon::{
    ChannelKind, ChannelMessage, ChannelNotice, ChannelSummary, ChannelVisibility,
    ChannelWorkspace, DaemonEvent, HarnessKind, PeerReachability, PeerSummary, ReplyPosition,
    RoomBinding, RoomEnvChange, RoomEnvSnapshot, RoomPrompts, SessionStatus, SessionSummary,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

pub const DEFAULT_STALE_PEER_AFTER: Duration = Duration::from_secs(30 * 60);
pub const MAX_NOTICE_BODY_BYTES: usize = 4096;
pub const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 30;
pub const MAX_WAIT_TIMEOUT_SECS: u64 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DeliveryStatus {
    Pushed,
    Woken,
    Queued,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryReport {
    pub peer: String,
    pub handle: String,
    pub status: DeliveryStatus,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OpenMode {
    Join,
    /// Create a named public room for a handoff, without claiming a handle in it.
    CreateOnly,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChannelUpdate {
    pub channel: String,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub visibility: Option<ChannelVisibility>,
    pub pinned: Option<bool>,
}

#[derive(Debug, Clone, Default)]
pub struct OpenChannelOpts {
    pub to: Option<String>,
    pub name: Option<String>,
    pub members: Vec<String>,
    pub topic: Option<String>,
    pub workspaces: Vec<ChannelWorkspace>,
    pub prompts: Option<RoomPrompts>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenChannelResult {
    pub channel: ChannelSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<ChannelMessage>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deliveries: Vec<DeliveryReport>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SendResult {
    pub channel_id: String,
    pub message: ChannelMessage,
    pub deliveries: Vec<DeliveryReport>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WaitResult {
    pub timed_out: bool,
    pub messages: Vec<ChannelMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelArg {
    Auto,
    Refs(Vec<String>),
}

impl ChannelArg {
    pub fn parse(raw: Option<&serde_json::Value>) -> Result<Option<Self>, String> {
        let Some(val) = raw else {
            return Ok(None);
        };
        match val {
            serde_json::Value::Null | serde_json::Value::Bool(false) => Ok(None),
            serde_json::Value::Bool(true) => Ok(Some(Self::Auto)),
            serde_json::Value::String(s) => {
                let t = s.trim();
                if t.is_empty() {
                    Err("channel must not be an empty string.".into())
                } else {
                    Ok(Some(Self::Refs(vec![t.to_string()])))
                }
            }
            serde_json::Value::Array(arr) => {
                let mut refs = Vec::with_capacity(arr.len());
                for item in arr {
                    let s = item
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| "channel array entries must be non-empty strings.".to_string())?;
                    refs.push(s.to_string());
                }
                if refs.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(Self::Refs(refs)))
                }
            }
            _ => Err("channel must be true, a channel/room name string, or an array of channel/room strings.".into()),
        }
    }
}

pub struct WorkerPeerGuard {
    hub: Arc<CommsHub>,
    session_id: String,
}

impl Drop for WorkerPeerGuard {
    fn drop(&mut self) {
        self.hub.remove_peer(&self.session_id);
    }
}

#[derive(Debug, Clone)]
pub struct WorkerChannelPlan {
    pub channel_ids: Vec<String>,
    pub primary_channel_id: String,
    pub peer_handle: String,
    pub prompt_block: String,
}

/// Which peers an explicit handle must be unique among.
///
/// Handles are unique per open room, so `#alpha` and `#beta` can each have their own
/// `@steward`; peers outside every room share a single unattached pool.
#[derive(Debug, Clone, Copy)]
pub enum HandleScope<'a> {
    /// The peer's current open rooms, or the unattached pool when it is in none.
    Current,
    /// The peer's current open rooms plus the room it is bound to or about to join
    /// (which may not exist yet).
    Room(&'a str),
}

/// The resolved set of peers a handle claim is checked against.
enum ConflictPool {
    Rooms(BTreeSet<String>),
    Unattached,
}

impl ConflictPool {
    fn resolve(inner: &CommsInner, peer_id: &str, scope: HandleScope<'_>) -> Self {
        let mut rooms: BTreeSet<String> = open_rooms_of(inner, peer_id)
            .map(|ch| ch.id.clone())
            .collect();
        match scope {
            HandleScope::Current if rooms.is_empty() => Self::Unattached,
            HandleScope::Current => Self::Rooms(rooms),
            HandleScope::Room(room) => {
                if let Some(id) = lookup_channel_locked(inner, room)
                    .filter(|id| inner.channels[id].is_open_room())
                {
                    rooms.insert(id);
                }
                Self::Rooms(rooms)
            }
        }
    }

    /// The first pooled room holding `peer_id` (`None` for the unattached pool).
    fn room_of<'a>(&self, inner: &'a CommsInner, peer_id: &str) -> Option<&'a ChannelRecord> {
        match self {
            Self::Rooms(rooms) => rooms
                .iter()
                .filter_map(|id| inner.channels.get(id))
                .find(|ch| ch.members.contains(peer_id)),
            Self::Unattached => None,
        }
    }

    fn contains(&self, inner: &CommsInner, peer_id: &str) -> bool {
        match self {
            Self::Rooms(_) => self.room_of(inner, peer_id).is_some(),
            Self::Unattached => open_rooms_of(inner, peer_id).next().is_none(),
        }
    }
}

struct PeerRecord {
    id: String,
    handle: String,
    explicit_handle: bool,
    cwd: PathBuf,
    harness: HarnessKind,
    topic: Option<String>,
    tags: Vec<String>,
    parent: Option<String>,
    last_seen_ms: u64,
    push_count: usize,
    listen_count: usize,
    active_count: usize,
}

impl PeerRecord {
    fn reachability(&self) -> PeerReachability {
        if self.push_count > 0 {
            PeerReachability::Push
        } else if self.listen_count > 0 {
            PeerReachability::Listening
        } else if self.active_count > 0 {
            PeerReachability::Active
        } else {
            PeerReachability::Idle
        }
    }

    fn is_stale(&self, now_ms: u64, stale_after_ms: u64) -> bool {
        if self.reachability() != PeerReachability::Idle {
            return false;
        }
        now_ms.saturating_sub(self.last_seen_ms) >= stale_after_ms
    }

    fn summary(&self, now_ms: u64, stale_after_ms: u64) -> PeerSummary {
        PeerSummary {
            id: self.id.clone(),
            handle: self.handle.clone(),
            cwd: self.cwd.to_string_lossy().into_owned(),
            harness: self.harness,
            topic: self.topic.clone(),
            tags: self.tags.clone(),
            parent: self.parent.clone(),
            reachability: self.reachability(),
            last_seen_ms: self.last_seen_ms,
            stale: self.is_stale(now_ms, stale_after_ms),
        }
    }
}

struct ChannelRecord {
    id: String,
    kind: ChannelKind,
    visibility: ChannelVisibility,
    name: Option<String>,
    topic: Option<String>,
    closed: bool,
    summary: Option<String>,
    pinned: bool,
    archived_at: Option<u64>,
    created_at: u64,
    updated_at: u64,
    members: BTreeSet<String>,
    workspaces: Vec<ChannelWorkspace>,
    prompts: Option<RoomPrompts>,
    workbench_skills: WorkbenchSkills,
    read_cursors: HashMap<String, u64>,
    notified_cursors: HashMap<String, u64>,
    messages: Vec<ChannelMessage>,
    next_seq: u64,
    // Per-room and ephemeral: any persisted reply has already advanced next_seq.
    last_reply_ordinal: u64,
    env: env::RoomEnv,
}

impl ChannelRecord {
    fn to_row(&self) -> ChannelRow {
        ChannelRow {
            id: self.id.clone(),
            kind: self.kind,
            visibility: self.visibility,
            name: self.name.clone(),
            topic: self.topic.clone(),
            closed: self.closed,
            summary: self.summary.clone(),
            pinned: self.pinned,
            archived_at: self.archived_at,
            workspaces: self.workspaces.clone(),
            prompts: self.prompts.clone(),
            members: self.members.clone(),
            read_cursors: self.read_cursors.clone(),
            notified_cursors: self.notified_cursors.clone(),
            next_seq: self.next_seq,
            env_rev: self.env.rev(),
            next_watch_seq: self.env.next_watch_seq(),
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReadMode {
    Consume,
    Peek,
}

impl ChannelRecord {
    fn is_open_room(&self) -> bool {
        !self.closed && self.kind == ChannelKind::Room
    }

    /// `#name` for named rooms, otherwise the channel id.
    fn room_label(&self) -> String {
        self.name
            .as_deref()
            .map_or_else(|| self.id.clone(), |name| format!("#{name}"))
    }

    fn display_label(&self) -> String {
        match self.name.as_deref() {
            Some(name) => format!("{} (#{name})", self.id),
            None => self.id.clone(),
        }
    }

    fn can_access(&self, caller_id: Option<&str>) -> bool {
        match self.kind {
            // Unscoped daemon operations are local administration. Agent capabilities
            // always supply Some(ctx.session_id), including the empty string.
            ChannelKind::Room => {
                self.visibility == ChannelVisibility::Public
                    || caller_id.is_none_or(|id| self.members.contains(id))
            }
            ChannelKind::Direct => caller_id.is_some_and(|cid| self.members.contains(cid)),
        }
    }

    fn ensure_access(&self, caller_id: Option<&str>) -> Result<(), String> {
        if self.can_access(caller_id) {
            Ok(())
        } else if self.visibility == ChannelVisibility::Private {
            Err("Unknown or inaccessible channel.".into())
        } else {
            Err(format!(
                "Channel '{}' is a direct thread; only members can access it.",
                self.id
            ))
        }
    }

    fn summary(
        &self,
        viewer_id: Option<&str>,
        peers: &HashMap<String, PeerRecord>,
    ) -> ChannelSummary {
        let member_ids: Vec<String> = self.members.iter().cloned().collect();
        let members: Vec<String> = member_ids
            .iter()
            .map(|id| {
                peers
                    .get(id)
                    .map(|p| p.handle.clone())
                    .unwrap_or_else(|| id.clone())
            })
            .collect();
        let unread = viewer_id
            .map(|vid| {
                let cursor = self.read_cursors.get(vid).copied().unwrap_or(0);
                self.messages
                    .iter()
                    .filter(|m| m.history.is_none() && m.seq > cursor && m.from != vid)
                    .count()
            })
            .unwrap_or(0);
        ChannelSummary {
            id: self.id.clone(),
            kind: self.kind,
            visibility: self.visibility,
            name: self.name.clone(),
            topic: self.topic.clone(),
            closed: self.closed,
            summary: self.summary.clone(),
            members,
            member_ids,
            message_count: self.messages.len(),
            // Historical timestamps belong to the source, not to this room’s activity.
            last_activity_ms: self
                .messages
                .iter()
                .rev()
                .find(|m| m.history.is_none())
                .map_or(self.created_at, |m| m.timestamp_ms),
            unread,
            workspaces: self.workspaces.clone(),
            prompts: self.prompts.clone(),
            pinned: self.pinned,
            archived_at: self.archived_at,
        }
    }
}

#[derive(Default)]
struct CommsInner {
    peers: HashMap<String, PeerRecord>,
    channels: HashMap<String, ChannelRecord>,
    room_by_name: HashMap<String, String>,
    next_channel_num: u64,
}

pub struct PushGuard {
    hub: Arc<CommsHub>,
    session_id: String,
}

impl Drop for PushGuard {
    fn drop(&mut self) {
        let mut inner = self.hub.inner.lock().unwrap();
        if let Some(peer) = inner.peers.get_mut(&self.session_id) {
            peer.push_count = peer.push_count.saturating_sub(1);
            peer.last_seen_ms = now_ms();
        }
    }
}

pub struct ListenGuard {
    hub: Arc<CommsHub>,
    session_id: String,
}

impl Drop for ListenGuard {
    fn drop(&mut self) {
        let mut inner = self.hub.inner.lock().unwrap();
        if let Some(peer) = inner.peers.get_mut(&self.session_id) {
            peer.listen_count = peer.listen_count.saturating_sub(1);
            peer.last_seen_ms = now_ms();
        }
    }
}

pub struct ActiveGuard {
    hub: Arc<CommsHub>,
    session_id: String,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        let mut inner = self.hub.inner.lock().unwrap();
        if let Some(peer) = inner.peers.get_mut(&self.session_id) {
            peer.active_count = peer.active_count.saturating_sub(1);
            peer.last_seen_ms = now_ms();
        }
    }
}

pub struct CommsHub {
    inner: Mutex<CommsInner>,
    store: Option<Arc<StateStore>>,
    stale_after_ms: u64,
    event_tx: broadcast::Sender<(String, DaemonEvent)>,
    deletions_tx: broadcast::Sender<String>,
    channel_updates_tx: broadcast::Sender<(String, Option<ChannelMessage>)>,
    env_updates_tx: broadcast::Sender<(String, DaemonEvent)>,
    wait_tx: broadcast::Sender<(String, String)>,
}

impl Default for CommsHub {
    fn default() -> Self {
        Self::new()
    }
}

impl CommsHub {
    pub fn new() -> Self {
        Self::with_stale_after(DEFAULT_STALE_PEER_AFTER)
    }

    pub fn with_stale_after(stale_after: Duration) -> Self {
        Self::build(stale_after, None)
    }

    pub fn with_store(store: Arc<StateStore>) -> Self {
        Self::build(DEFAULT_STALE_PEER_AFTER, Some(store))
    }

    fn build(stale_after: Duration, store: Option<Arc<StateStore>>) -> Self {
        let mut comms_inner = CommsInner::default();
        if let Some(ref st) = store {
            match st.load_comms_snapshot() {
                Ok(snap) => {
                    comms_inner.next_channel_num = snap.next_channel_num;
                    for pc in snap.channels {
                        if let Some(num) = pc
                            .row
                            .id
                            .strip_prefix("ch-")
                            .and_then(|s| s.parse::<u64>().ok())
                        {
                            comms_inner.next_channel_num = comms_inner.next_channel_num.max(num);
                        }
                        if !pc.row.closed {
                            if let Some(ref name) = pc.row.name {
                                comms_inner
                                    .room_by_name
                                    .insert(name.clone(), pc.row.id.clone());
                            }
                        }
                        let watches: Vec<env::RoomWatch> = pc
                            .watches
                            .into_iter()
                            .filter_map(|w| {
                                let pattern = serde_json::from_str(&w.pattern_json).ok()?;
                                let filter = serde_json::from_str(&w.filter_json).ok()?;
                                Some(env::RoomWatch {
                                    id: w.watch_id,
                                    watcher_session_id: w.watcher_session_id,
                                    watcher_handle: w.watcher_handle,
                                    pattern,
                                    filter,
                                    once: w.once,
                                    note: w.note,
                                })
                            })
                            .collect();
                        let room_env = env::RoomEnv::from_persisted(
                            pc.row.env_rev,
                            pc.row.next_watch_seq,
                            pc.bindings,
                            pc.changelog,
                            watches,
                        );
                        let cid = pc.row.id.clone();
                        comms_inner.channels.insert(
                            cid,
                            ChannelRecord {
                                id: pc.row.id,
                                kind: pc.row.kind,
                                visibility: pc.row.visibility,
                                name: pc.row.name,
                                topic: pc.row.topic,
                                closed: pc.row.closed,
                                summary: pc.row.summary,
                                pinned: pc.row.pinned,
                                archived_at: pc.row.archived_at,
                                created_at: pc.row.created_at,
                                updated_at: pc.row.updated_at,
                                members: pc.row.members,
                                workspaces: pc.row.workspaces,
                                prompts: pc.row.prompts,
                                workbench_skills: WorkbenchSkills::try_from(pc.workbench_skills)
                                    .unwrap_or_default(),
                                read_cursors: pc.row.read_cursors,
                                notified_cursors: pc.row.notified_cursors,
                                messages: pc.messages,
                                next_seq: pc.row.next_seq,
                                last_reply_ordinal: 0,
                                env: room_env,
                            },
                        );
                    }
                }
                Err(e) => eprintln!("cant comms hydrate error: {e}"),
            }
        }
        let (event_tx, _) = broadcast::channel(256);
        let (channel_updates_tx, _) = broadcast::channel(256);
        let (env_updates_tx, _) = broadcast::channel(256);
        let (wait_tx, _) = broadcast::channel(256);
        Self {
            inner: Mutex::new(comms_inner),
            store,
            stale_after_ms: stale_after.as_millis().min(u64::MAX as u128) as u64,
            event_tx,
            channel_updates_tx,
            deletions_tx: broadcast::channel(64).0,
            env_updates_tx,
            wait_tx,
        }
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<(String, DaemonEvent)> {
        self.event_tx.subscribe()
    }

    pub fn subscribe_channel_updates(
        &self,
    ) -> broadcast::Receiver<(String, Option<ChannelMessage>)> {
        self.channel_updates_tx.subscribe()
    }

    pub fn subscribe_env_updates(&self) -> broadcast::Receiver<(String, DaemonEvent)> {
        self.env_updates_tx.subscribe()
    }

    pub fn can_access_channel(&self, viewer_id: Option<&str>, channel_id: &str) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .channels
            .get(channel_id)
            .is_some_and(|ch| ch.can_access(viewer_id))
    }

    pub fn channel_summary(
        &self,
        viewer_id: Option<&str>,
        channel_id: &str,
    ) -> Option<ChannelSummary> {
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(channel_id)?;
        if !ch.can_access(viewer_id) {
            return None;
        }
        Some(ch.summary(viewer_id, &inner.peers))
    }

    /// An inherited room hint for a headless worker isn't membership, even
    /// for a public channel. Only actual members receive the documents.
    pub(crate) fn skill_context(
        &self,
        session_id: &str,
        id: &str,
    ) -> Option<(WorkbenchSkills, Vec<String>)> {
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(id)?;
        if !ch.is_open_room() || !ch.members.contains(session_id) {
            return None;
        }
        Some((
            ch.workbench_skills.clone(),
            ch.workspaces.iter().map(|ws| ws.path.clone()).collect(),
        ))
    }

    /// Register after a successful local spawn. Skill bodies are not prompts or
    /// Room Env entries, and must not be broadcast with ordinary room updates.
    pub(crate) fn register_workbench_skills(
        &self,
        session_id: &str,
        channel_id: &str,
        skills: WorkbenchSkills,
    ) {
        let mut inner = self.inner.lock().unwrap();
        let Some(ch) = inner.channels.get_mut(channel_id) else {
            return;
        };
        if !ch.is_open_room() || !ch.members.contains(session_id) || ch.workbench_skills == skills {
            return;
        }
        ch.workbench_skills = skills;
        if let Some(store) = &self.store {
            store.send(StoreOp::SetWorkbenchSkills {
                channel_id: channel_id.to_owned(),
                documents: ch
                    .workbench_skills
                    .iter()
                    .map(|(_, text)| text.to_owned())
                    .collect(),
            });
        }
    }

    fn emit_channel_update(&self, channel_id: String, last_message: Option<ChannelMessage>) {
        if let Some(ref store) = self.store {
            // Queue while locked: an older membership snapshot must never overwrite a
            // subsequent invite, revocation or committed import.
            let mut inner = self.inner.lock().unwrap();
            store.send(StoreOp::SetNextChannelNum(inner.next_channel_num));
            if let Some(ch) = inner.channels.get_mut(&channel_id) {
                ch.updated_at = now_ms();
                store.send(StoreOp::UpsertChannel(ch.to_row()));
            } else {
                // A queued announcement can race a committed deletion.
                return;
            }
            if let Some(ref msg) = last_message {
                store.send(StoreOp::InsertMessage {
                    channel_id: channel_id.clone(),
                    message: msg.clone(),
                });
            }
        }
        let _ = self.channel_updates_tx.send((channel_id, last_message));
    }

    pub fn pin_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        pinned: bool,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(caller_id)?;
        ch.pinned = pinned;
        ch.updated_at = now_ms();
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        if let Some(ref store) = self.store {
            store.send(StoreOp::SetChannelPinned {
                channel_id: ch_id.clone(),
                pinned,
            });
        }
        let _ = self.channel_updates_tx.send((ch_id, None));
        Ok(out)
    }

    pub(crate) fn subscribe_deletions(&self) -> broadcast::Receiver<String> {
        self.deletions_tx.subscribe()
    }

    /// Called with the sessions lock held, in the same order as an import.
    /// Never follow aliases: a stale confirmation must not touch a replacement.
    pub(crate) fn delete_archived(
        &self,
        viewer: &str,
        id: &str,
        expected_name: &str,
        archived_at: u64,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let room = inner
            .channels
            .get(id)
            .filter(|ch| ch.is_open_room() && ch.can_access(Some(viewer)))
            .ok_or("Unknown or inaccessible channel.")?;
        if room.archived_at != Some(archived_at)
            || room.name.as_deref().unwrap_or(id) != expected_name
        {
            return Err("Channel changed; review the archive again.".into());
        }
        if let Some(store) = &self.store {
            store.delete_channel(id)?;
        }
        inner.channels.remove(id);
        inner.room_by_name.retain(|_, target| target != id);
        let _ = self.deletions_tx.send(id.to_owned());
        Ok(())
    }

    /// Advance a single session's read/notified cursors to the latest message so
    /// waking after a context reset will not replay older room chat.
    pub(crate) fn advance_session_cursor(&self, channel_id: &str, session_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        let Some(ch) = inner.channels.get_mut(channel_id) else {
            return;
        };
        let floor = ch.next_seq;
        ch.read_cursors.insert(session_id.to_owned(), floor);
        ch.notified_cursors.insert(session_id.to_owned(), floor);
        if let Some(ref store) = self.store {
            store.send(StoreOp::UpsertChannel(ch.to_row()));
        }
    }

    /// Called with the sessions lock held, in the same order as `delete_archived`.
    /// Never follow aliases; refuses archived or closed rooms.
    pub(crate) fn reset_channel(
        &self,
        viewer: &str,
        id: &str,
        pruned_session_ids: &[String],
        reset_session_ids: &[String],
        reset_status: SessionStatus,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let room = inner
            .channels
            .get(id)
            .filter(|ch| ch.is_open_room() && ch.can_access(Some(viewer)))
            .ok_or("Unknown or inaccessible channel.")?;
        if room.archived_at.is_some() {
            return Err("Restore archived channel before resetting it.".into());
        }
        let floor = room.next_seq;
        let ts = now_ms().max(room.updated_at.saturating_add(1));
        let mut next_members = room.members.clone();
        for sid in pruned_session_ids {
            next_members.remove(sid);
        }
        let mut next_read = HashMap::new();
        let mut next_notified = HashMap::new();
        for member in &next_members {
            next_read.insert(member.clone(), floor);
            next_notified.insert(member.clone(), floor);
        }
        for sid in reset_session_ids {
            next_read.insert(sid.clone(), floor);
            next_notified.insert(sid.clone(), floor);
        }
        let mut row = room.to_row();
        row.members = next_members.clone();
        row.read_cursors = next_read.clone();
        row.notified_cursors = next_notified.clone();
        row.env_rev = room.env.rev().saturating_add(1);
        row.updated_at = ts;
        if let Some(store) = &self.store {
            store.reset_channel(
                row,
                pruned_session_ids.to_vec(),
                reset_session_ids.to_vec(),
                reset_status,
            )?;
        }
        let room = inner.channels.get_mut(id).unwrap();
        room.messages.clear();
        room.last_reply_ordinal = 0;
        room.env.clear_all();
        room.members = next_members;
        room.read_cursors = next_read;
        room.notified_cursors = next_notified;
        room.updated_at = ts;
        Ok(inner.channels[id].summary(Some(viewer), &inner.peers))
    }

    pub(crate) fn emit_channel_reset(&self, channel_id: String, event: DaemonEvent) {
        let _ = self.env_updates_tx.send((channel_id, event));
    }

    pub fn archive_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        archived: bool,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(caller_id)?;
        // The archive timestamp is also the delete confirmation token. A quick
        // restore and re-archive must invalidate it even within one clock tick.
        let ts = now_ms().max(ch.updated_at.saturating_add(1));
        ch.archived_at = archived.then_some(ts);
        ch.updated_at = ts;
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        drop(inner);
        if let Some(ref store) = self.store {
            store.send(StoreOp::SetChannelArchived {
                channel_id: ch_id.clone(),
                archived_at: archived.then_some(ts),
            });
        }
        let _ = self.channel_updates_tx.send((ch_id, None));
        Ok(out)
    }

    pub fn touch_peer(&self, session_id: &str, cwd: &Path, harness: HarnessKind) -> PeerSummary {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(&mut inner, session_id, cwd, harness, now);
        inner.peers[session_id].summary(now, self.stale_after_ms)
    }

    pub fn announce(
        &self,
        session_id: &str,
        cwd: &Path,
        name: Option<&str>,
        topic: Option<&str>,
        tags: Option<Vec<String>>,
    ) -> Result<PeerSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(&mut inner, session_id, cwd, infer_harness(session_id), now);

        if let Some(raw_name) = name {
            self.set_handle_locked(&mut inner, session_id, raw_name, HandleScope::Current, now)?;
        }
        let peer = inner.peers.get_mut(session_id).unwrap();
        if let Some(t) = topic {
            let trimmed = t.trim();
            peer.topic = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
        if let Some(tag_list) = tags {
            peer.tags = tag_list
                .into_iter()
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();
        }
        peer.last_seen_ms = now;
        Ok(peer.summary(now, self.stale_after_ms))
    }

    /// Claims an explicit handle for `session_id`, unique only within `scope`.
    pub fn claim_handle(
        &self,
        session_id: &str,
        cwd: &Path,
        handle: &str,
        scope: HandleScope<'_>,
    ) -> Result<PeerSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(&mut inner, session_id, cwd, infer_harness(session_id), now);
        if let HandleScope::Room(room) = scope {
            if let Some(id) = lookup_channel_locked(&inner, room) {
                inner.channels[&id].ensure_access(Some(session_id))?;
            }
        }
        self.set_handle_locked(&mut inner, session_id, handle, scope, now)?;
        Ok(inner.peers[session_id].summary(now, self.stale_after_ms))
    }

    fn set_handle_locked(
        &self,
        inner: &mut CommsInner,
        session_id: &str,
        raw_name: &str,
        scope: HandleScope<'_>,
        now: u64,
    ) -> Result<(), String> {
        let slug = sanitize_slug(raw_name);
        if slug.is_empty() {
            return Err("Peer name must contain at least one letter or digit.".into());
        }
        let pool = ConflictPool::resolve(inner, session_id, scope);
        claim_handle_locked(inner, session_id, &slug, &pool, now, self.stale_after_ms)?;
        let peer = inner.peers.get_mut(session_id).unwrap();
        peer.handle = slug;
        peer.explicit_handle = true;
        Ok(())
    }

    /// A managed driver can detach on shutdown, reset or error. Membership,
    /// cursors and watches belong to the resumable session, not its process.
    pub(crate) fn detach_peer(&self, session_id: &str) {
        self.inner.lock().unwrap().peers.remove(session_id);
    }

    /// Closing an unmanaged REPL still cleans up public channels, not private invitations.
    pub(crate) fn close_transient_peer(&self, session_id: &str) {
        self.forget_peer(session_id, false);
    }

    pub fn remove_peer(&self, session_id: &str) {
        self.forget_peer(session_id, true);
    }

    fn forget_peer(&self, session_id: &str, revoke: bool) {
        let (affected_channels, removed_watches) = {
            let mut inner = self.inner.lock().unwrap();
            inner.peers.remove(session_id);
            let mut affected_channels = Vec::new();
            let mut removed_watches = Vec::new();
            for (ch_id, ch) in inner.channels.iter_mut() {
                if !revoke && ch.visibility == ChannelVisibility::Private {
                    continue;
                }
                let removed_member = ch.members.remove(session_id);
                let removed_read = ch.read_cursors.remove(session_id).is_some();
                let removed_notif = ch.notified_cursors.remove(session_id).is_some();
                if removed_member || removed_read || removed_notif {
                    affected_channels.push(ch_id.clone());
                }
                let watch_ids: Vec<String> = ch
                    .env
                    .list_watches()
                    .into_iter()
                    .filter(|w| w.watcher_session_id == session_id)
                    .map(|w| w.id)
                    .collect();
                if !watch_ids.is_empty() {
                    let _ = ch.env.remove_watch(session_id, "*");
                    for watch_id in watch_ids {
                        removed_watches.push((ch_id.clone(), watch_id));
                    }
                }
            }
            (affected_channels, removed_watches)
        };
        if let Some(ref store) = self.store {
            for (channel_id, watch_id) in removed_watches {
                store.send(StoreOp::DeleteRoomWatch {
                    channel_id,
                    watch_id,
                });
            }
        }
        for ch_id in affected_channels {
            self.emit_channel_update(ch_id, None);
        }
    }

    pub fn peer_me(&self, session_id: &str, cwd: &Path) -> PeerSummary {
        self.touch_peer(session_id, cwd, infer_harness(session_id))
    }

    pub fn list_peers(
        &self,
        query: Option<&str>,
        tag: Option<&str>,
        include_stale: bool,
    ) -> Vec<PeerSummary> {
        self.visible_peers(None, query, tag, include_stale)
    }

    fn visible_peers(
        &self,
        viewer: Option<&str>,
        query: Option<&str>,
        tag: Option<&str>,
        include_stale: bool,
    ) -> Vec<PeerSummary> {
        let inner = self.inner.lock().unwrap();
        let now = now_ms();
        let q = query
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());
        let tag_filter = tag
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());

        let mut peers: Vec<PeerSummary> = inner
            .peers
            .values()
            .filter_map(|p| {
                let view = inner.peer_view(viewer, &p.id);
                if view == PeerView::Hidden {
                    return None;
                }
                let mut summary = p.summary(now, self.stale_after_ms);
                if view == PeerView::RoutingOnly {
                    summary.cwd.clear();
                    summary.topic = None;
                    summary.tags.clear();
                    summary.parent = None;
                }
                Some(summary)
            })
            .filter(|p| include_stale || !p.stale)
            .filter(|p| {
                tag_filter
                    .as_ref()
                    .is_none_or(|tf| p.tags.iter().any(|t| t.to_lowercase() == *tf))
            })
            .filter(|p| {
                q.as_ref().is_none_or(|needle| {
                    p.handle.to_lowercase().contains(needle)
                        || p.id.to_lowercase().contains(needle)
                        || p.cwd.to_lowercase().contains(needle)
                        || p.topic
                            .as_deref()
                            .is_some_and(|t| t.to_lowercase().contains(needle))
                        || p.tags.iter().any(|t| t.to_lowercase().contains(needle))
                })
            })
            .collect();
        peers.sort_by(|a, b| a.handle.cmp(&b.handle).then_with(|| a.id.cmp(&b.id)));
        peers
    }

    pub fn acquire_push(self: &Arc<Self>, session_id: &str) -> PushGuard {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        let peer = ensure_peer_locked(
            &mut inner,
            session_id,
            Path::new(""),
            infer_harness(session_id),
            now,
        );
        peer.push_count += 1;
        peer.last_seen_ms = now;
        PushGuard {
            hub: Arc::clone(self),
            session_id: session_id.to_string(),
        }
    }

    pub fn acquire_listen(self: &Arc<Self>, session_id: &str) -> ListenGuard {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        let peer = ensure_peer_locked(
            &mut inner,
            session_id,
            Path::new(""),
            infer_harness(session_id),
            now,
        );
        peer.listen_count += 1;
        peer.last_seen_ms = now;
        ListenGuard {
            hub: Arc::clone(self),
            session_id: session_id.to_string(),
        }
    }

    pub fn acquire_active(self: &Arc<Self>, session_id: &str) -> ActiveGuard {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        let peer = ensure_peer_locked(
            &mut inner,
            session_id,
            Path::new(""),
            infer_harness(session_id),
            now,
        );
        peer.active_count += 1;
        peer.last_seen_ms = now;
        ActiveGuard {
            hub: Arc::clone(self),
            session_id: session_id.to_string(),
        }
    }

    pub fn open_channel(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        opts: OpenChannelOpts,
    ) -> Result<OpenChannelResult, String> {
        self.open_channel_with_mode(caller_id, caller_cwd, opts, OpenMode::Join)
    }

    fn open_channel_with_mode(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        opts: OpenChannelOpts,
        mode: OpenMode,
    ) -> Result<OpenChannelResult, String> {
        let (result, events, wakeups) = {
            let mut inner = self.inner.lock().unwrap();
            let now = now_ms();
            ensure_peer_locked(
                &mut inner,
                caller_id,
                caller_cwd,
                infer_harness(caller_id),
                now,
            );

            let mut target_peer_ids = BTreeSet::new();
            if mode == OpenMode::Join {
                target_peer_ids.insert(caller_id.to_string());
            }
            if let Some(ref to) = opts.to {
                let resolved =
                    resolve_peer_locked(&inner, caller_id, to, now, self.stale_after_ms)?;
                target_peer_ids.insert(resolved);
            }
            for member in &opts.members {
                let resolved =
                    resolve_peer_locked(&inner, caller_id, member, now, self.stale_after_ms)?;
                target_peer_ids.insert(resolved);
            }

            let caller_handle = inner.peers.get(caller_id).map(|p| p.handle.clone());
            let mut normalized_workspaces = Vec::with_capacity(opts.workspaces.len());
            for ws in opts.workspaces {
                let norm_path = normalize_workspace_path(&ws.path)?;
                let label = ws
                    .label
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let added_by = ws
                    .added_by
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| caller_handle.clone());
                normalized_workspaces.push(ChannelWorkspace {
                    path: norm_path,
                    label,
                    added_by,
                });
            }

            let channel_id = if let Some(ref raw_name) = opts.name {
                let room_name = normalize_room_name(raw_name)?;
                let open_existing = inner
                    .room_by_name
                    .get(&room_name)
                    .filter(|id| inner.channels.get(*id).is_some_and(|ch| !ch.closed))
                    .cloned();
                if let Some(existing_id) = open_existing {
                    if mode == OpenMode::CreateOnly
                        || inner.channels[&existing_id].visibility == ChannelVisibility::Private
                    {
                        return Err("Room name is unavailable.".into());
                    }
                    admit_members_locked(
                        &mut inner,
                        &existing_id,
                        &target_peer_ids,
                        now,
                        self.stale_after_ms,
                    )?;
                    let ch = inner.channels.get_mut(&existing_id).unwrap();
                    if let Some(ref topic) = opts.topic {
                        let trimmed = topic.trim();
                        if !trimmed.is_empty() && ch.topic.is_none() {
                            ch.topic = Some(trimmed.to_string());
                        }
                    }
                    existing_id
                } else {
                    check_room_admission_locked(
                        &inner,
                        &format!("#{room_name}"),
                        &BTreeSet::new(),
                        &target_peer_ids,
                        now,
                        self.stale_after_ms,
                    )?;
                    create_channel_locked(
                        &mut inner,
                        ChannelKind::Room,
                        Some(room_name),
                        opts.topic.clone(),
                        target_peer_ids,
                    )
                }
            } else if opts.to.is_none() && opts.members.is_empty() {
                let has_topic = opts.topic.as_deref().is_some_and(|t| !t.trim().is_empty());
                if normalized_workspaces.is_empty() && !has_topic {
                    return Err("channels/open requires #:name (for a room) or #:to / #:members (for a direct channel).".into());
                }
                create_channel_locked(
                    &mut inner,
                    ChannelKind::Room,
                    None,
                    opts.topic.clone(),
                    target_peer_ids,
                )
            } else {
                create_channel_locked(
                    &mut inner,
                    ChannelKind::Direct,
                    None,
                    opts.topic.clone(),
                    target_peer_ids,
                )
            };

            if !normalized_workspaces.is_empty() {
                if let Some(ch) = inner.channels.get_mut(&channel_id) {
                    for ws in normalized_workspaces {
                        upsert_workspace(&mut ch.workspaces, ws);
                    }
                }
            }

            if let Some(prompts) = opts.prompts.and_then(RoomPrompts::normalized) {
                if let Some(ch) = inner.channels.get_mut(&channel_id) {
                    if ch.prompts.is_none() {
                        ch.prompts = Some(prompts);
                    }
                }
            }

            let (message, deliveries, events, wakeups) = if let Some(body) = opts.message {
                let (msg, deliveries, events, wakeups) =
                    append_message_locked(&mut inner, caller_id, &channel_id, body, None, now)?;
                (Some(msg), deliveries, events, wakeups)
            } else {
                (None, Vec::new(), Vec::new(), Vec::new())
            };

            let summary = inner.channels[&channel_id].summary(Some(caller_id), &inner.peers);
            (
                OpenChannelResult {
                    channel: summary,
                    message,
                    deliveries,
                },
                events,
                wakeups,
            )
        };

        self.dispatch_outbound(events, wakeups);
        self.emit_channel_update(result.channel.id.clone(), result.message.clone());
        Ok(result)
    }

    pub fn list_channels(&self, caller_id: Option<&str>, include_all: bool) -> Vec<ChannelSummary> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<ChannelSummary> = inner
            .channels
            .values()
            .filter(|ch| {
                ch.can_access(caller_id)
                    && (include_all || (!ch.closed && ch.archived_at.is_none()))
            })
            .map(|ch| ch.summary(caller_id, &inner.peers))
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Older daemons stripped public memberships on driver detach. A leave has
    /// no separate durable marker, so the binding wins at boot just as on wake.
    pub(crate) fn restore_session_peer(&self, session: &SessionSummary) -> Result<(), String> {
        let Some(channel_id) = session.channel_id.as_deref() else {
            return Ok(());
        };
        if matches!(
            session.status,
            SessionStatus::Stopped | SessionStatus::Error
        ) {
            return Ok(());
        }
        if let Some(handle) = &session.handle {
            let _ = self.claim_handle(
                &session.id,
                Path::new(&session.cwd),
                handle,
                HandleScope::Room(channel_id),
            );
        }
        if !matches!(
            session.status,
            SessionStatus::Hibernated | SessionStatus::Interrupted
        ) {
            return Ok(());
        }
        let mut inner = self.inner.lock().unwrap();
        if !inner.channels.get(channel_id).is_some_and(|ch| {
            ch.is_open_room()
                && ch.visibility == ChannelVisibility::Public
                && !ch.members.contains(&session.id)
        }) {
            return Ok(());
        }
        admit_members_locked(
            &mut inner,
            channel_id,
            &BTreeSet::from([session.id.clone()]),
            now_ms(),
            self.stale_after_ms,
        )?;
        if let Some(store) = &self.store {
            store.send(StoreOp::UpsertChannel(inner.channels[channel_id].to_row()));
        }
        Ok(())
    }

    pub fn join_channel(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        channel: &str,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(
            &mut inner,
            caller_id,
            caller_cwd,
            infer_harness(caller_id),
            now,
        );
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(Some(caller_id))?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        admit_members_locked(
            &mut inner,
            &ch_id,
            &BTreeSet::from([caller_id.to_string()]),
            now,
            self.stale_after_ms,
        )?;
        let summary = inner.channels[&ch_id].summary(Some(caller_id), &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(summary)
    }

    pub fn leave_channel(&self, caller_id: &str, channel: &str) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(Some(caller_id))?;
        if ch.visibility == ChannelVisibility::Private {
            return Err("Stop or remove the managed session to leave this room.".into());
        }
        ch.members.remove(caller_id);
        let summary = inner.channels[&ch_id].summary(Some(caller_id), &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(summary)
    }

    pub fn send_to_target(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        handle_override: Option<&str>,
        target: &str,
        body: String,
    ) -> Result<SendResult, String> {
        if let Some(h) = handle_override {
            let _ = self.announce(caller_id, caller_cwd, Some(h), None, None);
        }
        let trimmed = target.trim();
        let (result, events, wakeups) = {
            let mut inner = self.inner.lock().unwrap();
            let now = now_ms();
            ensure_peer_locked(
                &mut inner,
                caller_id,
                caller_cwd,
                infer_harness(caller_id),
                now,
            );
            // Prefer existing channel/room first; never mask channel errors by falling back to peers.
            let channel_id = if let Some(ch_id) = lookup_channel_locked(&inner, trimmed) {
                ch_id
            } else if trimmed.starts_with('#') {
                return Err(format!("Unknown channel '{trimmed}'."));
            } else {
                if body.trim().is_empty() {
                    return Err("Message body cannot be empty.".into());
                }
                let resolved_peer =
                    resolve_peer_locked(&inner, caller_id, trimmed, now, self.stale_after_ms)?;
                let mut members = BTreeSet::new();
                members.insert(caller_id.to_string());
                members.insert(resolved_peer);
                create_channel_locked(&mut inner, ChannelKind::Direct, None, None, members)
            };
            let (message, deliveries, events, wakeups) =
                append_message_locked(&mut inner, caller_id, &channel_id, body, None, now)?;
            (
                SendResult {
                    channel_id,
                    message,
                    deliveries,
                },
                events,
                wakeups,
            )
        };
        self.dispatch_outbound(events, wakeups);
        self.emit_channel_update(result.channel_id.clone(), Some(result.message.clone()));
        Ok(result)
    }

    /// Snapshot the display anchor without reserving a delivery sequence or posting a message.
    pub(crate) fn start_reply(&self, caller_id: &str, channel_id: &str) -> Option<ReplyPosition> {
        let mut inner = self.inner.lock().unwrap();
        let ch = inner.channels.get_mut(channel_id)?;
        if ch.closed || !ch.can_access(Some(caller_id)) {
            return None;
        }
        ch.last_reply_ordinal = ch.last_reply_ordinal.checked_add(1)?;
        Some(ReplyPosition {
            after_seq: ch.next_seq,
            ordinal: ch.last_reply_ordinal,
        })
    }

    pub fn send_message(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        channel: &str,
        body: String,
    ) -> Result<SendResult, String> {
        self.send_message_with_position(caller_id, caller_cwd, channel, body, None)
    }

    pub(crate) fn send_message_with_position(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        channel: &str,
        body: String,
        reply_position: Option<ReplyPosition>,
    ) -> Result<SendResult, String> {
        let (result, events, wakeups) = {
            let mut inner = self.inner.lock().unwrap();
            let now = now_ms();
            ensure_peer_locked(
                &mut inner,
                caller_id,
                caller_cwd,
                infer_harness(caller_id),
                now,
            );
            let ch_id = resolve_channel_locked(&inner, channel)?;
            let (message, deliveries, events, wakeups) =
                append_message_locked(&mut inner, caller_id, &ch_id, body, reply_position, now)?;
            (
                SendResult {
                    channel_id: ch_id,
                    message,
                    deliveries,
                },
                events,
                wakeups,
            )
        };
        self.dispatch_outbound(events, wakeups);
        self.emit_channel_update(result.channel_id.clone(), Some(result.message.clone()));
        Ok(result)
    }

    pub fn read_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        unread_only: bool,
        limit: usize,
    ) -> Result<(ChannelSummary, Vec<ChannelMessage>), String> {
        self.read_channel_inner(caller_id, channel, unread_only, limit, ReadMode::Consume)
    }

    pub fn peek_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        limit: usize,
    ) -> Result<(ChannelSummary, Vec<ChannelMessage>), String> {
        self.read_channel_inner(caller_id, channel, false, limit, ReadMode::Peek)
    }

    fn read_channel_inner(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        unread_only: bool,
        limit: usize,
        mode: ReadMode,
    ) -> Result<(ChannelSummary, Vec<ChannelMessage>), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let limit = limit.clamp(1, 500);

        let messages: Vec<ChannelMessage> = {
            let ch = inner.channels.get_mut(&ch_id).unwrap();
            ch.ensure_access(caller_id)?;
            let picked: Vec<ChannelMessage> = if unread_only {
                let cursor = caller_id
                    .and_then(|cid| ch.read_cursors.get(cid).copied())
                    .unwrap_or(0);
                ch.messages
                    .iter()
                    .filter(|m| {
                        m.history.is_none()
                            && m.seq > cursor
                            && caller_id.is_none_or(|cid| m.from != cid)
                    })
                    .take(limit)
                    .cloned()
                    .collect()
            } else {
                let start = ch.messages.len().saturating_sub(limit);
                ch.messages[start..].to_vec()
            };
            if mode == ReadMode::Consume {
                if let (Some(cid), Some(last)) = (caller_id, picked.last()) {
                    let r = ch.read_cursors.entry(cid.to_string()).or_insert(0);
                    *r = (*r).max(last.seq);
                    let n = ch.notified_cursors.entry(cid.to_string()).or_insert(0);
                    *n = (*n).max(last.seq);
                }
            }
            picked
        };

        let summary = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        Ok((summary, messages))
    }

    pub async fn wait_for_messages(
        self: &Arc<Self>,
        caller_id: &str,
        caller_cwd: &Path,
        channel: Option<&str>,
        timeout: Duration,
    ) -> Result<WaitResult, String> {
        let timeout = timeout.min(Duration::from_secs(MAX_WAIT_TIMEOUT_SECS));
        let _listen_guard = self.acquire_listen(caller_id);

        // Subscribe BEFORE checking unread messages to prevent missed-wakeup races.
        let mut rx = self.wait_tx.subscribe();

        let target_ch_id = {
            let mut inner = self.inner.lock().unwrap();
            let now = now_ms();
            ensure_peer_locked(
                &mut inner,
                caller_id,
                caller_cwd,
                infer_harness(caller_id),
                now,
            );
            match channel {
                Some(ch) => {
                    let ch_id = resolve_channel_locked(&inner, ch)?;
                    inner.channels[&ch_id].ensure_access(Some(caller_id))?;
                    Some(ch_id)
                }
                None => None,
            }
        };

        if let Some(msgs) = self.collect_unread_for_wait(caller_id, target_ch_id.as_deref()) {
            return Ok(WaitResult {
                timed_out: false,
                messages: msgs,
            });
        }

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Ok((recipient_sid, ch_id))) => {
                    if recipient_sid != caller_id {
                        continue;
                    }
                    if target_ch_id
                        .as_deref()
                        .is_some_and(|want| want != ch_id.as_str())
                    {
                        continue;
                    }
                    if let Some(msgs) =
                        self.collect_unread_for_wait(caller_id, target_ch_id.as_deref())
                    {
                        return Ok(WaitResult {
                            timed_out: false,
                            messages: msgs,
                        });
                    }
                }
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                    if let Some(msgs) =
                        self.collect_unread_for_wait(caller_id, target_ch_id.as_deref())
                    {
                        return Ok(WaitResult {
                            timed_out: false,
                            messages: msgs,
                        });
                    }
                }
                Ok(Err(broadcast::error::RecvError::Closed)) | Err(_) => {
                    return Ok(WaitResult {
                        timed_out: true,
                        messages: Vec::new(),
                    });
                }
            }
        }
    }

    pub fn add_workspace(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        path: &str,
        label: Option<String>,
    ) -> Result<ChannelSummary, String> {
        let norm_path = normalize_workspace_path(path)?;
        let clean_label = label
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let added_by = caller_id.map(|cid| {
            inner
                .peers
                .get(cid)
                .map(|p| p.handle.clone())
                .unwrap_or_else(|| cid.to_string())
        });
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(caller_id)?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        upsert_workspace(
            &mut ch.workspaces,
            ChannelWorkspace {
                path: norm_path,
                label: clean_label,
                added_by,
            },
        );
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(out)
    }

    pub fn remove_workspace(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        path: &str,
    ) -> Result<ChannelSummary, String> {
        let norm_path = normalize_workspace_path(path)?;
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(caller_id)?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        ch.workspaces.retain(|w| w.path != norm_path);
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(out)
    }

    pub fn set_channel_prompts(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        prompts: Option<RoomPrompts>,
    ) -> Result<ChannelSummary, String> {
        let normalized = prompts.and_then(RoomPrompts::normalized);
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(caller_id)?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        ch.prompts = normalized;
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(out)
    }

    pub fn rename_channel_opt(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        new_name: &str,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = &inner.channels[&ch_id];
        ch.ensure_access(caller_id)?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        if ch.kind != ChannelKind::Room {
            return Err("Direct message channels cannot be renamed.".into());
        }
        let room_name = checked_room_name(&inner, &ch_id, new_name)?;
        rename_room_locked(&mut inner, &ch_id, room_name);
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(out)
    }

    pub(crate) fn update_channel(
        &self,
        caller_id: Option<&str>,
        caller: Option<&SessionSummary>,
        update: ChannelUpdate,
        bound_stewards: impl FnOnce(&str) -> usize,
    ) -> Result<ChannelSummary, String> {
        let ChannelUpdate {
            channel,
            name,
            topic,
            visibility,
            pinned,
        } = update;
        if name.is_none() && topic.is_none() && visibility.is_none() && pinned.is_none() {
            return Err("Specify at least one of name, topic, visibility or pinned.".into());
        }
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, &channel)?;
        let ch = &inner.channels[&ch_id];
        ch.ensure_access(caller_id)?;
        if !ch.is_open_room() {
            return Err(
                "Only open rooms can be updated, not direct threads or closed rooms.".into(),
            );
        }
        if let Some(id) = caller_id {
            if !matches!(
                Self::cleanup_authority(id, caller, inner.peers.get(id), Some(ch)),
                CleanupAuthority::Steward | CleanupAuthority::Operator
            ) {
                return Err("Only this room's steward or a local operator can update it.".into());
            }
        }
        let privatizing = ch.visibility == ChannelVisibility::Public
            && visibility == Some(ChannelVisibility::Private);
        if privatizing {
            if ch.members.iter().any(|id| {
                inner
                    .peers
                    .get(id)
                    .is_some_and(|peer| peer.harness == HarnessKind::Worker)
                    || infer_harness(id) == HarnessKind::Worker
            }) {
                return Err("Detach workers before making a room private.".into());
            }
            if bound_stewards(&ch_id) > 1 {
                return Err("A private room cannot have multiple stewards.".into());
            }
        }

        // Like reset, keep the hub locked through commit so the staged membership
        // stays current. The store actor never calls back into sessions or comms.
        let name = name
            .as_deref()
            .map(|raw| checked_room_name(&inner, &ch_id, raw))
            .transpose()?;
        let topic = match topic {
            Some(topic) => {
                let topic = topic.trim();
                (!topic.is_empty()).then(|| topic.to_owned())
            }
            None => ch.topic.clone(),
        };
        let visibility = visibility.unwrap_or(ch.visibility);
        let pinned = pinned.unwrap_or(ch.pinned);
        let updated_at = now_ms();
        if let Some(store) = &self.store {
            let mut row = ch.to_row();
            if let Some(name) = &name {
                row.name = Some(name.clone());
            }
            row.topic = topic.clone();
            row.visibility = visibility;
            row.pinned = pinned;
            row.updated_at = updated_at;
            store.commit(if privatizing {
                StoreOp::PrivatizeChannel(row)
            } else {
                StoreOp::UpsertChannel(row)
            })?;
        }
        if let Some(name) = name {
            rename_room_locked(&mut inner, &ch_id, name);
        }
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        if privatizing {
            ch.env.retain_member_watches(&ch.members);
        }
        ch.topic = topic;
        ch.visibility = visibility;
        ch.pinned = pinned;
        ch.updated_at = updated_at;
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        let _ = self.channel_updates_tx.send((ch_id, None));
        Ok(out)
    }

    pub fn close_channel(
        &self,
        caller_id: &str,
        channel: &str,
        summary: Option<String>,
    ) -> Result<ChannelSummary, String> {
        self.close_channel_opt(Some(caller_id), channel, summary)
    }

    pub fn close_channel_opt(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        summary: Option<String>,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&ch_id).unwrap();
        ch.ensure_access(caller_id)?;
        ch.closed = true;
        if let Some(s) = summary {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                ch.summary = Some(trimmed.to_string());
            }
        }
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers);
        drop(inner);
        self.emit_channel_update(ch_id, None);
        Ok(out)
    }

    pub fn prepare_shared_channels(
        &self,
        parent_id: &str,
        parent_cwd: &Path,
        arg: &ChannelArg,
        auto_room_name: &str,
    ) -> Result<Vec<String>, String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(
            &mut inner,
            parent_id,
            parent_cwd,
            infer_harness(parent_id),
            now,
        );

        let specs: Vec<String> = match arg {
            ChannelArg::Auto => vec![auto_room_name.to_string()],
            ChannelArg::Refs(refs) => refs.clone(),
        };
        let ids = worker_channels_locked(&mut inner, parent_id, &specs, now, self.stale_after_ms)?;
        drop(inner);
        for ch_id in &ids {
            self.emit_channel_update(ch_id.clone(), None);
        }
        Ok(ids)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn attach_worker_to_channels(
        self: &Arc<Self>,
        parent_id: &str,
        parent_cwd: &Path,
        worker_id: &str,
        worker_handle_hint: &str,
        worker_cwd: &Path,
        arg: &ChannelArg,
        pre_opened_channels: Option<&[String]>,
    ) -> Result<(WorkerPeerGuard, WorkerChannelPlan), String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(
            &mut inner,
            parent_id,
            parent_cwd,
            infer_harness(parent_id),
            now,
        );

        let base_handle = {
            let s = sanitize_slug(worker_handle_hint);
            if s.is_empty() {
                derive_base_handle(worker_id, worker_cwd)
            } else {
                s
            }
        };
        let peer_handle = disambiguate_handle(&inner.peers, &base_handle);

        // Resolve and authorize all channels before registering the worker peer so a failure
        // leaves no orphan worker peer behind.
        let channel_ids = match (pre_opened_channels, arg) {
            (Some(ids), _) => {
                worker_channels_locked(&mut inner, parent_id, ids, now, self.stale_after_ms)?
            }
            (None, ChannelArg::Refs(refs)) => {
                worker_channels_locked(&mut inner, parent_id, refs, now, self.stale_after_ms)?
            }
            (None, ChannelArg::Auto) => vec![create_channel_locked(
                &mut inner,
                ChannelKind::Direct,
                None,
                Some(format!("worker {peer_handle}")),
                BTreeSet::from([parent_id.to_owned(), worker_id.to_owned()]),
            )],
        };

        inner.peers.insert(
            worker_id.to_string(),
            PeerRecord {
                id: worker_id.to_string(),
                handle: peer_handle.clone(),
                explicit_handle: true,
                cwd: worker_cwd.to_path_buf(),
                harness: HarnessKind::Worker,
                topic: None,
                tags: Vec::new(),
                parent: Some(parent_id.to_string()),
                last_seen_ms: now,
                push_count: 0,
                listen_count: 0,
                active_count: 0,
            },
        );
        for ch_id in &channel_ids {
            if let Some(ch) = inner.channels.get_mut(ch_id) {
                ch.members.insert(worker_id.to_string());
            }
        }

        let mut lines = vec![
            "## Channels".to_string(),
            format!("You are registered as Cant peer `{peer_handle}` (`{worker_id}`)."),
            "Joined channels:".to_string(),
        ];
        for ch_id in &channel_ids {
            if let Some(ch) = inner.channels.get(ch_id) {
                let s = ch.summary(Some(worker_id), &inner.peers);
                let topic = s
                    .topic
                    .as_deref()
                    .map(|t| format!(" — topic: {t}"))
                    .unwrap_or_default();
                let name = s
                    .name
                    .as_deref()
                    .map(|n| format!(" (`#{n}`)"))
                    .unwrap_or_default();
                lines.push(format!(
                    "- `{}`{name} (members: {}){topic}",
                    s.id,
                    s.members.join(", ")
                ));
            }
        }
        let primary_channel_id = channel_ids.first().cloned().unwrap_or_default();
        lines.push(format!(
            "Use `(room/list)`, `(room/get key #:channel \"{primary_channel_id}\")`, and `(room/def name val)` to share structured state via Room Env; use `(channels/send \"{primary_channel_id}\" \"...\")` only for intentional room updates."
        ));
        if let Some(ch) = inner.channels.get(&primary_channel_id) {
            let items = ch.env.list(None);
            if !items.is_empty() {
                lines.push(format!(
                    "Active Room Env manifest (r{}, {} bindings):",
                    ch.env.rev(),
                    items.len()
                ));
                for b in items.iter().take(15) {
                    let doc_suffix = b
                        .doc
                        .as_deref()
                        .filter(|d| !d.trim().is_empty())
                        .map(|d| format!(" — {d}"))
                        .unwrap_or_default();
                    lines.push(format!(
                        "- `{}` (r{} · {}){doc_suffix}",
                        b.key, b.rev, b.shape
                    ));
                }
            }
        }

        drop(inner);
        for ch_id in &channel_ids {
            self.emit_channel_update(ch_id.clone(), None);
        }
        let guard = WorkerPeerGuard {
            hub: Arc::clone(self),
            session_id: worker_id.to_string(),
        };
        Ok((
            guard,
            WorkerChannelPlan {
                channel_ids,
                primary_channel_id,
                peer_handle,
                prompt_block: lines.join("\n"),
            },
        ))
    }

    pub fn drain_notices(&self, session_id: &str) -> Vec<ChannelNotice> {
        let mut inner = self.inner.lock().unwrap();
        let mut notices = Vec::new();
        let peer_harnesses: HashMap<String, HarnessKind> = inner
            .peers
            .iter()
            .map(|(k, v)| (k.clone(), v.harness))
            .collect();

        for ch in inner.channels.values_mut() {
            if !ch.members.contains(session_id) {
                continue;
            }
            let cursor = ch.notified_cursors.get(session_id).copied().unwrap_or(0);
            let mut max_seq = cursor;
            for msg in ch
                .messages
                .iter()
                .filter(|m| m.history.is_none() && m.seq > cursor)
            {
                if msg.from == session_id {
                    max_seq = max_seq.max(msg.seq);
                    continue;
                }
                let harness = peer_harnesses
                    .get(&msg.from)
                    .copied()
                    .unwrap_or_else(|| infer_harness(&msg.from));
                notices.push(build_notice(ch, msg, harness));
                max_seq = max_seq.max(msg.seq);
            }
            if max_seq > cursor {
                ch.notified_cursors.insert(session_id.to_string(), max_seq);
            }
        }
        notices.sort_by_key(|n| (n.timestamp_ms, n.seq));
        notices
    }

    fn collect_unread_for_wait(
        &self,
        caller_id: &str,
        target_ch_id: Option<&str>,
    ) -> Option<Vec<ChannelMessage>> {
        let mut inner = self.inner.lock().unwrap();
        let mut collected = Vec::new();
        for ch in inner.channels.values_mut() {
            if let Some(want) = target_ch_id {
                if ch.id != want || !ch.can_access(Some(caller_id)) {
                    continue;
                }
            } else if !ch.members.contains(caller_id) {
                continue;
            }
            let cursor = ch.read_cursors.get(caller_id).copied().unwrap_or(0);
            let mut max_seq = cursor;
            for msg in ch
                .messages
                .iter()
                .filter(|m| m.history.is_none() && m.seq > cursor)
            {
                if msg.from != caller_id {
                    collected.push(msg.clone());
                }
                max_seq = max_seq.max(msg.seq);
            }
            if max_seq > cursor {
                ch.read_cursors.insert(caller_id.to_string(), max_seq);
                let n = ch
                    .notified_cursors
                    .entry(caller_id.to_string())
                    .or_insert(0);
                *n = (*n).max(max_seq);
            }
        }
        if collected.is_empty() {
            None
        } else {
            collected.sort_by_key(|m| (m.timestamp_ms, m.seq));
            Some(collected)
        }
    }

    fn dispatch_outbound(
        &self,
        events: Vec<(String, DaemonEvent)>,
        wakeups: Vec<(String, String)>,
    ) {
        for item in events {
            let _ = self.event_tx.send(item);
        }
        for item in wakeups {
            let _ = self.wait_tx.send(item);
        }
    }
}

fn create_channel_locked(
    inner: &mut CommsInner,
    kind: ChannelKind,
    name: Option<String>,
    topic: Option<String>,
    members: BTreeSet<String>,
) -> String {
    let channel = stage_channel(inner, kind, ChannelVisibility::Public, name, topic, members);
    let id = channel.id.clone();
    install_channel(inner, channel);
    id
}

fn install_channel(inner: &mut CommsInner, channel: ChannelRecord) {
    inner.next_channel_num += 1;
    if let Some(ref room) = channel.name {
        inner.room_by_name.insert(room.clone(), channel.id.clone());
    }
    inner.channels.insert(channel.id.clone(), channel);
}

fn stage_channel(
    inner: &CommsInner,
    kind: ChannelKind,
    visibility: ChannelVisibility,
    name: Option<String>,
    topic: Option<String>,
    members: BTreeSet<String>,
) -> ChannelRecord {
    let ts = now_ms();
    ChannelRecord {
        id: format!("ch-{}", inner.next_channel_num + 1),
        kind,
        visibility,
        name,
        topic: topic
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty()),
        closed: false,
        summary: None,
        pinned: false,
        archived_at: None,
        created_at: ts,
        updated_at: ts,
        members,
        workspaces: Vec::new(),
        workbench_skills: WorkbenchSkills::default(),
        prompts: None,
        read_cursors: HashMap::new(),
        notified_cursors: HashMap::new(),
        messages: Vec::new(),
        next_seq: 0,
        last_reply_ordinal: 0,
        env: env::RoomEnv::default(),
    }
}

type AppendedMessage = (
    ChannelMessage,
    Vec<DeliveryReport>,
    Vec<(String, DaemonEvent)>,
    Vec<(String, String)>,
);

fn append_message_locked(
    inner: &mut CommsInner,
    caller_id: &str,
    channel_id: &str,
    body: String,
    reply_position: Option<ReplyPosition>,
    now: u64,
) -> Result<AppendedMessage, String> {
    if body.trim().is_empty() {
        return Err("Message body cannot be empty.".into());
    }
    let (from_handle, from_harness) = inner
        .peers
        .get(caller_id)
        .map(|p| (p.handle.clone(), p.harness))
        .unwrap_or_else(|| (caller_id.to_string(), infer_harness(caller_id)));

    let peer_snapshot: HashMap<String, (String, PeerReachability)> = inner
        .peers
        .iter()
        .map(|(k, p)| (k.clone(), (p.handle.clone(), p.reachability())))
        .collect();

    let ch = inner
        .channels
        .get_mut(channel_id)
        .ok_or_else(|| format!("Unknown channel '{channel_id}'."))?;
    ch.ensure_access(Some(caller_id))?;
    if ch.closed {
        return Err(format!("Channel '{}' is closed.", ch.display_label()));
    }
    ch.members.insert(caller_id.to_string());
    ch.next_seq += 1;
    let seq = ch.next_seq;
    let message = ChannelMessage {
        history: None,
        reply_position,
        seq,
        channel_id: ch.id.clone(),
        from: caller_id.to_string(),
        from_handle,
        body,
        timestamp_ms: now,
    };
    ch.messages.push(message.clone());

    let notice = build_notice(ch, &message, from_harness);
    let mut deliveries = Vec::new();
    let mut events = Vec::new();
    let mut wakeups = Vec::new();

    for member_id in &ch.members {
        if member_id == caller_id {
            continue;
        }
        let (handle, reachability) = peer_snapshot
            .get(member_id)
            .cloned()
            .unwrap_or_else(|| (member_id.clone(), PeerReachability::Idle));

        let status = match reachability {
            PeerReachability::Listening => {
                wakeups.push((member_id.clone(), ch.id.clone()));
                DeliveryStatus::Woken
            }
            PeerReachability::Push => {
                events.push((
                    member_id.clone(),
                    DaemonEvent::ChannelMessage {
                        notice: notice.clone(),
                    },
                ));
                wakeups.push((member_id.clone(), ch.id.clone()));
                let n = ch.notified_cursors.entry(member_id.clone()).or_insert(0);
                *n = (*n).max(seq);
                DeliveryStatus::Pushed
            }
            PeerReachability::Active | PeerReachability::Idle => {
                wakeups.push((member_id.clone(), ch.id.clone()));
                DeliveryStatus::Queued
            }
        };
        deliveries.push(DeliveryReport {
            peer: member_id.clone(),
            handle,
            status,
        });
    }

    Ok((message, deliveries, events, wakeups))
}

fn ensure_peer_locked<'a>(
    inner: &'a mut CommsInner,
    session_id: &str,
    cwd: &Path,
    harness: HarnessKind,
    now: u64,
) -> &'a mut PeerRecord {
    let exists = inner.peers.contains_key(session_id);
    if !exists {
        let base = derive_base_handle(session_id, cwd);
        let handle = disambiguate_handle(&inner.peers, &base);
        inner.peers.insert(
            session_id.to_string(),
            PeerRecord {
                id: session_id.to_string(),
                handle,
                explicit_handle: false,
                cwd: cwd.to_path_buf(),
                harness,
                topic: None,
                tags: Vec::new(),
                parent: None,
                last_seen_ms: now,
                push_count: 0,
                listen_count: 0,
                active_count: 0,
            },
        );
    }
    let peer = inner.peers.get_mut(session_id).unwrap();
    peer.last_seen_ms = now;
    if !cwd.as_os_str().is_empty() && peer.cwd.as_os_str().is_empty() {
        peer.cwd = cwd.to_path_buf();
        if !peer.explicit_handle {
            let base = derive_base_handle(session_id, cwd);
            let taken_by_other = inner
                .peers
                .values()
                .any(|p| p.id != session_id && p.handle.eq_ignore_ascii_case(&base));
            if !taken_by_other {
                inner.peers.get_mut(session_id).unwrap().handle = base;
            }
        }
    }
    let peer = inner.peers.get_mut(session_id).unwrap();
    if peer.harness == HarnessKind::Unknown && harness != HarnessKind::Unknown {
        peer.harness = harness;
    }
    peer
}

/// Resolves a peer by session id, `handle@room` (`steward@beta`, `steward@#beta`,
/// `steward@ch-2`), or bare handle. A bare handle shared by live peers in different rooms
/// is ambiguous and the error lists the qualified candidates.
fn resolve_peer_locked(
    inner: &CommsInner,
    caller_id: &str,
    target: &str,
    now: u64,
    stale_after_ms: u64,
) -> Result<String, String> {
    let trimmed = target.trim().trim_start_matches('@');
    let visible = |id: &str| inner.peer_view(Some(caller_id), id) != PeerView::Hidden;
    if inner.peers.contains_key(trimmed) && visible(trimmed) {
        return Ok(trimmed.to_string());
    }
    let prefer_live = |matches: Vec<&PeerRecord>| -> Vec<String> {
        let live: Vec<String> = matches
            .iter()
            .filter(|p| !p.is_stale(now, stale_after_ms))
            .map(|p| p.id.clone())
            .collect();
        if live.is_empty() {
            matches.iter().map(|p| p.id.clone()).collect()
        } else {
            live
        }
    };
    if let Some((handle, room)) = trimmed.split_once('@') {
        let ch = &inner.channels[&resolve_channel_locked(inner, room)?];
        ch.ensure_access(Some(caller_id))?;
        let matches = ch
            .members
            .iter()
            .filter_map(|id| inner.peers.get(id))
            .filter(|p| visible(&p.id) && p.handle.eq_ignore_ascii_case(handle))
            .collect();
        return prefer_live(matches)
            .into_iter()
            .next()
            .ok_or_else(|| format!("Unknown peer '{handle}' in {}.", ch.room_label()));
    }
    let matches: Vec<&PeerRecord> = inner
        .peers
        .values()
        .filter(|p| visible(&p.id) && p.handle.eq_ignore_ascii_case(trimmed))
        .collect();
    match prefer_live(matches).as_slice() {
        [only] => Ok(only.clone()),
        [] => {
            let mut handles: Vec<&str> = inner
                .peers
                .values()
                .filter(|p| visible(&p.id))
                .map(|p| p.handle.as_str())
                .collect();
            handles.sort();
            if handles.is_empty() {
                Err(format!("Unknown peer '{trimmed}' (no peers registered)."))
            } else {
                Err(format!(
                    "Unknown peer '{trimmed}'. Known peers: {}",
                    handles.join(", ")
                ))
            }
        }
        many => {
            let mut candidates: Vec<String> = many
                .iter()
                .flat_map(|id| {
                    let rooms: Vec<String> = open_rooms_of(inner, id)
                        .filter(|ch| ch.can_access(Some(caller_id)))
                        .map(|ch| format!("{trimmed}@{}", ch.room_label()))
                        .collect();
                    if rooms.is_empty() {
                        vec![id.clone()]
                    } else {
                        rooms
                    }
                })
                .collect();
            candidates.sort();
            candidates.dedup();
            Err(format!(
                "Ambiguous peer handle '{trimmed}' matches: {} (address one as handle@room or by session id).",
                candidates.join(", ")
            ))
        }
    }
}

fn open_rooms_of<'a>(
    inner: &'a CommsInner,
    peer_id: &'a str,
) -> impl Iterator<Item = &'a ChannelRecord> + 'a {
    inner
        .channels
        .values()
        .filter(move |ch| ch.is_open_room() && ch.members.contains(peer_id))
}

/// Claims `handle` for `session_id` within `pool`: rejects it while another live peer in
/// the pool holds it, and moves any stale holder in the pool aside.
fn claim_handle_locked(
    inner: &mut CommsInner,
    session_id: &str,
    handle: &str,
    pool: &ConflictPool,
    now: u64,
    stale_after_ms: u64,
) -> Result<(), String> {
    let holders: Vec<&PeerRecord> = inner
        .peers
        .values()
        .filter(|p| {
            p.id != session_id
                && p.handle.eq_ignore_ascii_case(handle)
                && pool.contains(inner, &p.id)
        })
        .collect();
    if let Some(live) = holders.iter().find(|p| !p.is_stale(now, stale_after_ms)) {
        let room = pool.room_of(inner, &live.id).map(ChannelRecord::room_label);
        return Err(handle_in_use(handle, room.as_deref()));
    }
    let stale: Vec<String> = holders.iter().map(|p| p.id.clone()).collect();
    for id in stale {
        inner.peers.get_mut(&id).unwrap().handle = format!("{handle}-stale");
    }
    Ok(())
}

fn handle_in_use(handle: &str, room: Option<&str>) -> String {
    match room {
        Some(room) => {
            format!("Peer handle '{handle}' is already in use by another active session in {room}.")
        }
        None => format!("Peer handle '{handle}' is already in use by another active session."),
    }
}

/// Rejects admitting `newcomers` into a room whose live members (or live co-admitted
/// peers) already hold one of their explicit handles. Auto-derived handles never conflict
/// here: [`admit_members_locked`] renames them instead.
fn check_room_admission_locked(
    inner: &CommsInner,
    room_label: &str,
    members: &BTreeSet<String>,
    newcomers: &BTreeSet<String>,
    now: u64,
    stale_after_ms: u64,
) -> Result<(), String> {
    let live = |id: &String| {
        inner
            .peers
            .get(id)
            .filter(|p| !p.is_stale(now, stale_after_ms))
    };
    let joining = newcomers
        .iter()
        .filter(|id| !members.contains(*id))
        .filter_map(live)
        .filter(|p| p.explicit_handle);
    for peer in joining {
        let clash = members
            .iter()
            .chain(newcomers)
            .filter(|id| **id != peer.id)
            .filter_map(live)
            .filter(|q| members.contains(&q.id) || q.explicit_handle)
            .any(|q| q.handle.eq_ignore_ascii_case(&peer.handle));
        if clash {
            return Err(handle_in_use(&peer.handle, Some(room_label)));
        }
    }
    Ok(())
}

/// Adds `newcomers` to channel `ch_id`, keeping handles unique per room: explicit handle
/// clashes are rejected before anything changes, stale holders are moved aside, and an
/// auto-derived handle that still clashes is re-disambiguated.
fn admit_members_locked(
    inner: &mut CommsInner,
    ch_id: &str,
    newcomers: &BTreeSet<String>,
    now: u64,
    stale_after_ms: u64,
) -> Result<(), String> {
    let ch = &inner.channels[ch_id];
    let is_room = ch.kind == ChannelKind::Room;
    if is_room {
        check_room_admission_locked(
            inner,
            &ch.room_label(),
            &ch.members,
            newcomers,
            now,
            stale_after_ms,
        )?;
    }
    for id in newcomers {
        if inner.channels[ch_id].members.contains(id) {
            continue;
        }
        if let Some(handle) = is_room
            .then(|| inner.peers.get(id).map(|p| p.handle.clone()))
            .flatten()
        {
            let pool = ConflictPool::Rooms(BTreeSet::from([ch_id.to_string()]));
            if claim_handle_locked(inner, id, &handle, &pool, now, stale_after_ms).is_err() {
                let fresh = disambiguate_handle(&inner.peers, &handle);
                inner.peers.get_mut(id).unwrap().handle = fresh;
            }
        }
        inner
            .channels
            .get_mut(ch_id)
            .unwrap()
            .members
            .insert(id.clone());
    }
    Ok(())
}

fn worker_channels_locked(
    inner: &mut CommsInner,
    parent_id: &str,
    specs: &[String],
    now: u64,
    stale_after_ms: u64,
) -> Result<Vec<String>, String> {
    // Check the full set before creating any public rooms. A member may not
    // delegate their own private room access, even via a pre-opened channel.
    for spec in specs {
        if let Some(id) = lookup_channel_locked(inner, spec) {
            let ch = &inner.channels[&id];
            ch.ensure_access(Some(parent_id))?;
            if ch.visibility == ChannelVisibility::Private {
                return Err("Workers cannot join private rooms.".into());
            }
        }
    }
    let mut ids = Vec::with_capacity(specs.len());
    for spec in specs {
        let id = ensure_open_channel_locked(inner, parent_id, spec, now, stale_after_ms)?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    Ok(ids)
}

fn ensure_open_channel_locked(
    inner: &mut CommsInner,
    member_id: &str,
    spec: &str,
    now: u64,
    stale_after_ms: u64,
) -> Result<String, String> {
    let trimmed = spec.trim();
    if let Some(existing_id) = lookup_channel_locked(inner, trimmed) {
        let ch = &inner.channels[&existing_id];
        if !ch.closed {
            admit_members_locked(
                inner,
                &existing_id,
                &BTreeSet::from([member_id.to_string()]),
                now,
                stale_after_ms,
            )?;
            return Ok(existing_id);
        }
        if ch.kind == ChannelKind::Direct || trimmed == existing_id {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
    }
    let room = normalize_room_name(trimmed)?;
    let mut members = BTreeSet::new();
    members.insert(member_id.to_string());
    Ok(create_channel_locked(
        inner,
        ChannelKind::Room,
        Some(room),
        None,
        members,
    ))
}

fn lookup_channel_locked(inner: &CommsInner, channel: &str) -> Option<String> {
    let trimmed = channel.trim();
    if inner.channels.contains_key(trimmed) {
        return Some(trimmed.to_string());
    }
    if let Ok(room) = normalize_room_name(trimmed) {
        if let Some(id) = inner.room_by_name.get(&room) {
            if inner.channels.contains_key(id) {
                return Some(id.clone());
            }
        }
    }
    None
}

fn resolve_channel_locked(inner: &CommsInner, channel: &str) -> Result<String, String> {
    let trimmed = channel.trim();
    lookup_channel_locked(inner, trimmed).ok_or_else(|| format!("Unknown channel '{trimmed}'."))
}

fn normalize_workspace_path(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Workspace path cannot be empty.".into());
    }
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                let can_pop = matches!(out.components().next_back(), Some(Component::Normal(_)));
                if can_pop {
                    out.pop();
                } else if !matches!(
                    out.components().next_back(),
                    Some(Component::RootDir | Component::Prefix(_))
                ) {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    let s = out.to_string_lossy().into_owned();
    if s.is_empty() {
        Ok(".".into())
    } else {
        Ok(s)
    }
}

fn upsert_workspace(workspaces: &mut Vec<ChannelWorkspace>, ws: ChannelWorkspace) {
    if let Some(existing) = workspaces.iter_mut().find(|w| w.path == ws.path) {
        if ws.label.is_some() {
            existing.label = ws.label;
        }
        if existing.added_by.is_none() && ws.added_by.is_some() {
            existing.added_by = ws.added_by;
        }
    } else {
        workspaces.push(ws);
    }
}

fn checked_room_name(inner: &CommsInner, ch_id: &str, raw: &str) -> Result<String, String> {
    let name = normalize_room_name(raw)?;
    if let Some(existing) = inner.room_by_name.get(&name) {
        if existing != ch_id && inner.channels.get(existing).is_some_and(|ch| !ch.closed) {
            return Err(format!("Room '#{name}' already exists."));
        }
    }
    Ok(name)
}

fn rename_room_locked(inner: &mut CommsInner, ch_id: &str, name: String) {
    let ch = inner.channels.get_mut(ch_id).unwrap();
    if let Some(old) = ch.name.replace(name.clone()) {
        if inner.room_by_name.get(&old).is_some_and(|id| id == ch_id) {
            inner.room_by_name.remove(&old);
        }
    }
    inner.room_by_name.insert(name, ch_id.to_owned());
}

fn normalize_room_name(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim().trim_start_matches('#');
    let slug = sanitize_slug(trimmed);
    if slug.is_empty() {
        return Err("Channel room name must contain at least one letter or digit.".into());
    }
    Ok(slug)
}

fn derive_base_handle(session_id: &str, cwd: &Path) -> String {
    if let Some(name) = cwd.file_name().and_then(|s| s.to_str()) {
        let slug = sanitize_slug(name);
        if !slug.is_empty() {
            return slug;
        }
    }
    let fallback = sanitize_slug(session_id);
    if fallback.is_empty() {
        "peer".to_string()
    } else {
        fallback.chars().take(16).collect()
    }
}

fn disambiguate_handle(peers: &HashMap<String, PeerRecord>, base: &str) -> String {
    if !peers.values().any(|p| p.handle.eq_ignore_ascii_case(base)) {
        return base.to_string();
    }
    for n in 2..=999 {
        let candidate = format!("{base}-{n}");
        if !peers
            .values()
            .any(|p| p.handle.eq_ignore_ascii_case(&candidate))
        {
            return candidate;
        }
    }
    format!("{base}-{}", now_ms() % 10_000)
}

pub(crate) fn sanitize_slug(raw: &str) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for ch in raw.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            last_dash = false;
        } else if matches!(ch, '-' | '_' | ' ' | '.' | '/') && !out.is_empty() && !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

pub fn infer_harness_with_driver(session_id: &str, worker_driver: &str) -> HarnessKind {
    let by_id = infer_harness(session_id);
    if by_id != HarnessKind::Unknown {
        return by_id;
    }
    match worker_driver.trim() {
        "agy" => HarnessKind::Antigravity,
        "codex" => HarnessKind::Codex,
        "pi" => HarnessKind::Pi,
        _ => HarnessKind::Unknown,
    }
}

pub fn infer_harness(session_id: &str) -> HarnessKind {
    if session_id.starts_with("pi-worker-") || session_id.starts_with("worker-") {
        HarnessKind::Worker
    } else if session_id.starts_with("pi-") {
        HarnessKind::Pi
    } else if session_id == "cli" || session_id.starts_with("cli-") {
        HarnessKind::Cli
    } else if session_id.starts_with("codex-") {
        HarnessKind::Codex
    } else {
        HarnessKind::Unknown
    }
}

fn build_notice(
    ch: &ChannelRecord,
    msg: &ChannelMessage,
    from_harness: HarnessKind,
) -> ChannelNotice {
    let (body, truncated) = truncate_utf8(&msg.body, MAX_NOTICE_BODY_BYTES);
    ChannelNotice {
        channel_id: ch.id.clone(),
        channel_name: ch.name.clone(),
        topic: ch.topic.clone(),
        seq: msg.seq,
        reply_position: msg.reply_position,
        from: msg.from.clone(),
        from_handle: msg.from_handle.clone(),
        from_harness,
        body,
        truncated,
        timestamp_ms: msg.timestamp_ms,
    }
}

fn truncate_utf8(text: &str, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_string(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (format!("{}…", &text[..end]), true)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl CommsHub {
    fn resolve_env_channel_locked(
        inner: &CommsInner,
        caller_id: &str,
        explicit: Option<&str>,
    ) -> Result<String, String> {
        if let Some(ch) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
            return resolve_channel_locked(inner, ch);
        }
        let mut rooms: Vec<&ChannelRecord> = inner
            .channels
            .values()
            .filter(|ch| {
                !ch.closed && ch.kind == ChannelKind::Room && ch.members.contains(caller_id)
            })
            .collect();
        rooms.sort_by(|a, b| a.id.cmp(&b.id));
        if rooms.len() == 1 {
            return Ok(rooms[0].id.clone());
        }
        if rooms.len() > 1 {
            let labels: Vec<String> = rooms.iter().map(|c| c.display_label()).collect();
            return Err(format!(
                "You belong to multiple open rooms ({}); pass #:channel to choose one.",
                labels.join(", ")
            ));
        }
        let mut directs: Vec<&ChannelRecord> = inner
            .channels
            .values()
            .filter(|ch| {
                !ch.closed && ch.kind == ChannelKind::Direct && ch.members.contains(caller_id)
            })
            .collect();
        directs.sort_by(|a, b| a.id.cmp(&b.id));
        if directs.len() == 1 {
            return Ok(directs[0].id.clone());
        }
        Err("Not a member of any open room; join a room or pass #:channel.".into())
    }

    pub fn room_env_set(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        opts: env::RoomSetOpts,
    ) -> Result<(String, RoomBinding, RoomEnvChange), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let CommsInner {
            peers, channels, ..
        } = &mut *inner;
        let handle = peers.get(caller_id).map_or(caller_id, |p| &p.handle);
        let ch = channels
            .get_mut(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        let (binding, change) = ch.env.set(caller_id, handle, opts, now_ms())?;
        self.publish_env_change(ch, &change, Some(&binding));
        Ok((ch_id, binding, change))
    }

    // Enqueue store writes and broadcasts under the mutation lock, in revision order.
    // Otherwise a delayed removal could delete a replacement owner's newer write on disk.
    fn publish_env_change(
        &self,
        ch: &mut ChannelRecord,
        change: &RoomEnvChange,
        binding: Option<&RoomBinding>,
    ) {
        let channel_id = &ch.id;
        let rev = change.rev;
        if let Some(store) = &self.store {
            store.send(match binding {
                Some(binding) => StoreOp::UpsertRoomBinding {
                    channel_id: channel_id.clone(),
                    env_rev: rev,
                    binding: binding.clone(),
                    change: change.clone(),
                },
                None => StoreOp::DeleteRoomBinding {
                    channel_id: channel_id.clone(),
                    env_rev: rev,
                    key: change.key.clone(),
                    change: change.clone(),
                },
            });
        }
        let ev = DaemonEvent::RoomEnvUpdated {
            channel_id: channel_id.clone(),
            channel_name: ch.name.clone(),
            rev,
            change: Box::new(change.clone()),
            binding: binding.cloned().map(Box::new),
        };
        let _ = self.env_updates_tx.send((channel_id.clone(), ev));
        for hit in ch.env.evaluate_watches(change, binding) {
            if hit.once {
                if let Some(store) = &self.store {
                    store.send(StoreOp::DeleteRoomWatch {
                        channel_id: channel_id.clone(),
                        watch_id: hit.watch_id.clone(),
                    });
                }
            }
            let wev = DaemonEvent::RoomWatchTriggered {
                channel_id: channel_id.clone(),
                channel_name: ch.name.clone(),
                watch_id: hit.watch_id,
                change: Box::new(change.clone()),
                note: hit.note,
            };
            let _ = self.event_tx.send((hit.watcher_session_id, wev));
        }
    }

    pub fn room_env_get(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        key: &str,
    ) -> Result<(String, RoomBinding), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let handle = inner
            .peers
            .get(caller_id)
            .map(|p| p.handle.clone())
            .unwrap_or_else(|| caller_id.to_string());
        let ch = inner
            .channels
            .get_mut(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        let binding = ch.env.get(caller_id, &handle, key)?;
        Ok((ch_id, binding))
    }

    fn env_owner_active(
        &self,
        peers: &HashMap<String, PeerRecord>,
        owner: &str,
        session: Option<&SessionSummary>,
        now: u64,
    ) -> bool {
        // Workers and external peers may be live without a managed session.
        !owner.is_empty()
            && match session {
                Some(s) => s.status != SessionStatus::Stopped,
                None => peers
                    .get(owner)
                    .is_some_and(|p| !p.is_stale(now, self.stale_after_ms)),
            }
    }

    fn cleanup_authority(
        id: &str,
        caller: Option<&SessionSummary>,
        peer: Option<&PeerRecord>,
        channel: Option<&ChannelRecord>,
    ) -> CleanupAuthority {
        let member_of = channel
            .filter(|ch| ch.members.contains(id))
            .map(|ch| ch.id.as_str());
        CleanupAuthority::resolve(id, caller, peer.map(|p| p.harness), member_of)
    }

    pub(crate) fn can_remove_session(
        &self,
        id: &str,
        caller: Option<&SessionSummary>,
        target: &SessionSummary,
    ) -> bool {
        let inner = self.inner.lock().unwrap();
        let channel = match &target.channel_id {
            Some(room) => match inner.channels.get(room) {
                Some(ch) if ch.can_access(Some(id)) => Some(ch),
                _ => return false,
            },
            None => None,
        };
        id == target.id
            || target.parent_session_id.as_deref() == Some(id)
            || matches!(
                Self::cleanup_authority(id, caller, inner.peers.get(id), channel),
                CleanupAuthority::Operator | CleanupAuthority::Steward
            )
    }

    pub(crate) fn room_env_del<'a>(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        key: &str,
        session: impl Fn(&str) -> Option<&'a SessionSummary>,
    ) -> Result<(String, RoomEnvChange), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let CommsInner {
            peers, channels, ..
        } = &mut *inner;
        let ch = channels
            .get_mut(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        let caller = peers.get(caller_id);
        let handle = caller.map_or(caller_id, |p| &p.handle);
        let now = now_ms();
        let owner_active = |id: &str| self.env_owner_active(peers, id, session(id), now);
        let scope = Self::cleanup_authority(caller_id, session(caller_id), caller, Some(ch));
        let change = ch
            .env
            .delete(caller_id, handle, key, scope, owner_active, now)?;

        self.publish_env_change(ch, &change, None);
        Ok((ch_id, change))
    }

    pub(crate) fn retire_room_bindings(&self, channel_id: &str, session_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        // Retirement also runs after a channel has been reset or deleted.
        if let Some(ch) = inner.channels.get_mut(channel_id) {
            for change in ch.env.retire(session_id, now_ms()) {
                self.publish_env_change(ch, &change, None);
            }
        }
    }

    pub(crate) fn active_room_manifest<'a>(
        &self,
        viewer: &str,
        channel_id: &str,
        session: impl Fn(&str) -> Option<&'a SessionSummary>,
    ) -> Option<(u64, Vec<env::RoomBindingManifest>, usize)> {
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(channel_id)?;
        ch.ensure_access(Some(viewer)).ok()?;
        let now = now_ms();
        let mut omitted = 0;
        let active = ch.env.manifest(|b| {
            let owner = &b.owner_session_id;
            let keep = b.key.starts_with("room/")
                || self.env_owner_active(&inner.peers, owner, session(owner), now);
            if !keep {
                omitted += 1;
            }
            keep
        });
        Some((ch.env.rev(), active, omitted))
    }

    pub fn room_env_list(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        owner: Option<&str>,
    ) -> Result<(String, u64, Vec<env::RoomBindingManifest>), String> {
        let inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let ch = inner
            .channels
            .get(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        Ok((ch_id, ch.env.rev(), ch.env.list(owner)))
    }

    pub fn room_env_history(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        limit: usize,
    ) -> Result<(String, u64, Vec<RoomEnvChange>), String> {
        let inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let ch = inner
            .channels
            .get(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        Ok((ch_id, ch.env.rev(), ch.env.history(limit)))
    }

    pub fn room_env_watch(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        pattern: &str,
        filter: env::RoomWatchFilter,
        once: bool,
        note: Option<String>,
    ) -> Result<(String, env::RoomWatch), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let handle = inner
            .peers
            .get(caller_id)
            .map(|p| p.handle.clone())
            .unwrap_or_else(|| caller_id.to_string());
        let ch = inner
            .channels
            .get_mut(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        let watch = ch
            .env
            .add_watch(caller_id, &handle, pattern, filter, once, note)?;
        let next_watch_seq = ch.env.next_watch_seq();
        if let Some(ref store) = self.store {
            if let (Ok(pattern_json), Ok(filter_json)) = (
                serde_json::to_string(&watch.pattern),
                serde_json::to_string(&watch.filter),
            ) {
                store.send(StoreOp::UpsertRoomWatch {
                    channel_id: ch_id.clone(),
                    next_watch_seq,
                    watch: PersistedWatch {
                        watch_id: watch.id.clone(),
                        watcher_session_id: watch.watcher_session_id.clone(),
                        watcher_handle: watch.watcher_handle.clone(),
                        pattern_json,
                        filter_json,
                        once: watch.once,
                        note: watch.note.clone(),
                    },
                });
            }
        }
        Ok((ch_id, watch))
    }

    pub fn room_env_unwatch(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        watch_id: &str,
    ) -> Result<(String, usize), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let ch = inner
            .channels
            .get_mut(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        let removed = ch.env.remove_watch(caller_id, watch_id)?;
        drop(inner);
        if removed > 0 {
            if let Some(ref store) = self.store {
                store.send(StoreOp::DeleteRoomWatch {
                    channel_id: ch_id.clone(),
                    watch_id: watch_id.to_string(),
                });
            }
        }
        Ok((ch_id, removed))
    }

    pub fn room_env_watches(
        &self,
        caller_id: &str,
        channel: Option<&str>,
    ) -> Result<(String, Vec<env::RoomWatch>), String> {
        let inner = self.inner.lock().unwrap();
        let ch_id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
        let ch = inner
            .channels
            .get(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        Ok((ch_id, ch.env.list_watches()))
    }

    pub fn room_env_snapshot(
        &self,
        viewer_id: Option<&str>,
        channel: &str,
    ) -> Result<RoomEnvSnapshot, String> {
        let inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let ch = inner
            .channels
            .get(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(viewer_id)?;
        Ok(ch.env.snapshot(&ch.id, ch.name.clone()))
    }

    pub fn take_env_delta_for_channel(&self, session_id: &str, channel_id: &str) -> Option<String> {
        let mut inner = self.inner.lock().unwrap();
        let ch = inner.channels.get_mut(channel_id)?;
        if ch.closed || !ch.can_access(Some(session_id)) {
            return None;
        }
        let label = ch
            .name
            .as_deref()
            .map(|n| format!("#{n}"))
            .unwrap_or_else(|| ch.id.clone());
        ch.env.take_delta(session_id, &label)
    }

    pub fn take_env_delta_for_session(&self, session_id: &str) -> Option<String> {
        let mut inner = self.inner.lock().unwrap();
        let mut ids: Vec<String> = inner
            .channels
            .values()
            .filter(|ch| !ch.closed && ch.members.contains(session_id))
            .map(|ch| ch.id.clone())
            .collect();
        ids.sort();
        let mut blocks = Vec::new();
        for ch_id in ids {
            if let Some(ch) = inner.channels.get_mut(&ch_id) {
                let label = ch
                    .name
                    .as_deref()
                    .map(|n| format!("#{n}"))
                    .unwrap_or_else(|| ch.id.clone());
                if let Some(block) = ch.env.take_delta(session_id, &label) {
                    blocks.push(block);
                }
            }
        }
        if blocks.is_empty() {
            None
        } else {
            Some(blocks.join("\n"))
        }
    }
}

pub fn register_comms_capabilities(catalog: &crate::capability::CapabilityCatalog) {
    capabilities::register(catalog);
    env_capabilities::register(catalog);
}
