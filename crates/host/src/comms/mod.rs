//! Local inter-agent peer discovery and channels (`peers/*` and `channels/*`).

mod backends;
pub mod capabilities;
pub mod coordination;
use coordination::{Coordination, NoticeKey, Pending};
pub mod env;
pub mod env_capabilities;
mod groups;
mod privacy;
mod workspaces;
use crate::now_ms;
use privacy::PeerView;
pub(crate) use privacy::{PrivateRoomOpts, SessionAdmission};
pub(crate) use workspaces::Target;
#[cfg(test)]
mod tests;

use crate::sessions::{skills::WorkbenchSkills, CleanupAuthority};
use crate::store::{ChannelRow, PersistedWatch, StateStore, StoreOp};
use cant_protocol::daemon::{
    ChannelKind, ChannelMessage, ChannelNotice, ChannelSummary, ChannelVisibility,
    ChannelWorkspace, ChannelWorkspaceInput, DaemonEvent, HarnessKind, MessageOrigin,
    PeerReachability, PeerSummary, ReplRouteEpoch, ReplyPosition, RoomBinding, RoomEnvChange,
    RoomEnvSnapshot, RoomPrompts, SessionStatus, SessionSummary,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast;

pub const DEFAULT_STALE_PEER_AFTER: Duration = Duration::from_secs(30 * 60);
pub const MAX_NOTICE_BODY_BYTES: usize = 4096;
pub const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 30;
pub const MAX_WAIT_TIMEOUT_SECS: u64 = 100;

use crate::sessions::{Recipients, TurnAudience};
pub use cant_protocol::daemon::{
    DeferReason, DeliveryOutcome, DeliveryReport, DeliveryStatus, FailReason, NotAddressedReason,
    TransportHint, TurnDisposition, UnmanagedDelivery,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenMode {
    Join,
    /// Create a named public room for a handoff, without claiming a handle in it.
    CreateOnly,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChannelUpdate {
    #[serde(
        default,
        deserialize_with = "cant_protocol::daemon::deserialize_group_patch"
    )]
    pub group: Option<Option<String>>,
    pub channel: String,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub visibility: Option<ChannelVisibility>,
    pub pinned: Option<bool>,
    pub hub: Option<bool>,
    #[serde(default)]
    pub ephemeral: Option<bool>,
}

#[derive(Debug, Clone, Default)]
pub struct OpenChannelOpts {
    pub group: Option<String>,
    pub to: Option<String>,
    pub name: Option<String>,
    pub members: Vec<String>,
    pub topic: Option<String>,
    pub workspaces: Vec<ChannelWorkspace>,
    pub prompts: Option<RoomPrompts>,
    pub message: Option<String>,
    pub ephemeral: bool,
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

pub(crate) enum ManagedExit {
    Stop,
    Remove,
}

enum RoomExit {
    Leave,
    Forget,
}

enum PeerExit {
    Transient,
    Revoke,
    Retired,
    Managed(ManagedExit),
}

#[derive(Clone, Default, PartialEq)]
struct TransportCounts {
    push: usize,
    listen: usize,
    active: usize,
}

#[derive(Clone)]
struct PeerRecord {
    id: String,
    // A reset can replace this record under the same durable session ID.
    incarnation: Arc<()>,
    handle: String,
    explicit_handle: bool,
    cwd: PathBuf,
    harness: HarnessKind,
    topic: Option<String>,
    tags: Vec<String>,
    parent: Option<String>,
    last_seen_ms: u64,
    transport: HashMap<Option<String>, TransportCounts>,
}

impl PeerRecord {
    fn reachability(&self) -> PeerReachability {
        self.reachability_in(None)
    }

    fn reachability_for_channel(&self, channel_id: &str) -> PeerReachability {
        self.reachability_in(Some(channel_id))
    }

    fn reachability_in(&self, channel: Option<&str>) -> PeerReachability {
        let mut hint = PeerReachability::Idle;
        for (scope, counts) in &self.transport {
            if scope.is_some() && channel.is_some() && scope.as_deref() != channel {
                continue;
            }
            if counts.push > 0 {
                return PeerReachability::Push;
            }
            if counts.listen > 0 {
                hint = PeerReachability::Listening;
            } else if counts.active > 0 && hint == PeerReachability::Idle {
                hint = PeerReachability::Active;
            }
        }
        hint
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
    repl_route: Option<backends::Route>,
    kind: ChannelKind,
    visibility: ChannelVisibility,
    name: Option<String>,
    topic: Option<String>,
    closed: bool,
    summary: Option<String>,
    pinned: bool,
    archived_at: Option<u64>,
    ephemeral: bool,
    created_at: u64,
    updated_at: u64,
    members: BTreeSet<String>,
    group: Option<String>,
    hub: bool,
    workspaces_rev: u64,
    workspaces: Vec<ChannelWorkspace>,
    prompts: Option<RoomPrompts>,
    workbench_skills: WorkbenchSkills,
    read_cursors: HashMap<String, u64>,
    notified_cursors: HashMap<String, u64>,
    messages: Vec<ChannelMessage>,
    next_seq: u64,
    unavailable_bodies: BTreeSet<u64>,
    // Per-room and ephemeral: any persisted reply has already advanced next_seq.
    last_reply_ordinal: u64,
    env: env::RoomEnv,
    pending: HashMap<NoticeKey, Pending>,
    claimed_watches: HashMap<(String, String), u64>,
}

impl ChannelRecord {
    fn member_only(&self) -> bool {
        self.kind == ChannelKind::Direct || self.visibility == ChannelVisibility::Private
    }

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
            ephemeral: self.ephemeral,
            group: self.group.clone(),
            hub: self.hub,
            workspaces_rev: self.workspaces_rev,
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
    Consume { unread_only: bool },
    Peek,
}

impl ChannelRecord {
    fn privatizing(&self, update: &ChannelUpdate) -> bool {
        self.visibility == ChannelVisibility::Public
            && update.visibility == Some(ChannelVisibility::Private)
    }

    fn validate_update(
        &self,
        authority: CleanupAuthority,
        peers: &HashMap<String, PeerRecord>,
        update: &ChannelUpdate,
        bound_stewards: impl FnOnce(&str) -> usize,
    ) -> Result<(), String> {
        if !self.is_open_room() {
            return Err(
                "Only open rooms can be updated, not direct threads or closed rooms.".into(),
            );
        }
        if !matches!(
            authority,
            CleanupAuthority::Steward | CleanupAuthority::Operator
        ) {
            return Err("Only this room's steward or a local operator can update it.".into());
        }
        if update.ephemeral == Some(true) {
            return Err("Persistent rooms cannot be marked ephemeral.".into());
        }
        if self.privatizing(update) {
            if self.members.iter().any(|id| {
                peers
                    .get(id)
                    .is_some_and(|peer| peer.harness == HarnessKind::Worker)
                    || infer_harness(id) == HarnessKind::Worker
            }) {
                return Err("Detach workers before making a room private.".into());
            }
            if bound_stewards(&self.id) > 1 {
                return Err("A private room cannot have multiple stewards.".into());
            }
        }

        Ok(())
    }

    fn updated_row(&self, update: ChannelUpdate) -> Result<ChannelRow, String> {
        let mut row = self.to_row();
        if let Some(name) = update.name {
            row.name = Some(name);
        }
        if let Some(topic) = update.topic {
            let topic = topic.trim();
            row.topic = (!topic.is_empty()).then(|| topic.to_owned());
        }
        if let Some(group) = update.group {
            row.group = group.as_deref().map(normalize_group).transpose()?;
        }
        row.visibility = update.visibility.unwrap_or(self.visibility);
        row.pinned = update.pinned.unwrap_or(self.pinned);
        if let Some(ephemeral) = update.ephemeral {
            row.ephemeral = ephemeral;
        }
        row.updated_at = now_ms();
        Ok(row)
    }

    fn read(
        &mut self,
        caller_id: Option<&str>,
        limit: usize,
        mode: ReadMode,
        managed: bool,
    ) -> Result<Vec<ChannelMessage>, String> {
        self.ensure_access(caller_id)?;
        let picked: Vec<ChannelMessage> = if matches!(mode, ReadMode::Consume { unread_only: true })
        {
            let cursor = caller_id
                .and_then(|cid| self.read_cursors.get(cid).copied())
                .unwrap_or(0);
            self.messages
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
            let start = self.messages.len().saturating_sub(limit);
            self.messages[start..].to_vec()
        };
        if matches!(mode, ReadMode::Consume { .. }) {
            if let (Some(cid), Some(last)) = (caller_id, picked.last()) {
                let r = self.read_cursors.entry(cid.to_string()).or_insert(0);
                *r = (*r).max(last.seq);
                if !managed {
                    let n = self.notified_cursors.entry(cid.to_string()).or_insert(0);
                    *n = (*n).max(last.seq);
                }
            }
        }
        Ok(picked)
    }

    fn ensure_open(&self, caller_id: Option<&str>) -> Result<(), String> {
        self.ensure_access(caller_id)?;
        if self.closed {
            return Err(format!("Channel '{}' is closed.", self.display_label()));
        }
        Ok(())
    }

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
        ephemeral_ttl_ms: u64,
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
            repl_route_epoch: self.repl_route.as_ref().map(|r| r.epoch.clone()),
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
            group: self.group.clone(),
            hub: self.hub,
            workspaces_rev: self.workspaces_rev,
            workspaces: self.workspaces.clone(),
            prompts: self.prompts.clone(),
            pinned: self.pinned,
            archived_at: self.archived_at,
            ephemeral: self.ephemeral,
            expires_at_ms: (self.ephemeral && !self.pinned && ephemeral_ttl_ms > 0)
                .then(|| self.updated_at.saturating_add(ephemeral_ttl_ms)),
        }
    }
}

#[derive(Default)]
struct CommsInner {
    repl_routes: backends::Routes,
    managed: HashMap<String, Option<String>>,
    headless: HashMap<NoticeKey, Pending>,
    last_order: u64,
    peers: HashMap<String, PeerRecord>,
    channels: HashMap<String, ChannelRecord>,
    room_by_name: HashMap<String, String>,
    next_channel_num: u64,
}

struct PeerGuard {
    hub: Arc<CommsHub>,
    session_id: String,
    incarnation: Arc<()>,
    channel: Option<String>,
    counter: fn(&mut TransportCounts) -> &mut usize,
}

impl Drop for PeerGuard {
    fn drop(&mut self) {
        let mut inner = self.hub.inner.lock().unwrap();
        if let Some(peer) = inner
            .peers
            .get_mut(&self.session_id)
            .filter(|peer| Arc::ptr_eq(&peer.incarnation, &self.incarnation))
        {
            let counts = peer.transport.get_mut(&self.channel).unwrap();
            *(self.counter)(counts) -= 1;
            if *counts == TransportCounts::default() {
                peer.transport.remove(&self.channel);
            }
            peer.last_seen_ms = now_ms();
        }
    }
}

pub struct PushGuard {
    _guard: PeerGuard,
}
pub struct ListenGuard {
    _guard: PeerGuard,
}
pub struct ActiveGuard {
    _guard: PeerGuard,
}

impl CommsInner {
    // Detach drops the transport, not room membership. Recovery is not a
    // new invitation, nor permission to move even a stale holder aside.
    fn check_recovery_member(&self, sid: &str, room: &str, handle: &str) -> Result<(), String> {
        if !self
            .channels
            .get(room)
            .is_some_and(|ch| ch.active_member(sid))
        {
            return Err("Recovery requires existing membership in an open room.".into());
        }
        if self.peers.get(sid).is_some_and(|p| p.handle != handle) {
            return Err("The session's room handle has changed.".into());
        }
        let pool = ConflictPool::resolve(self, sid, HandleScope::Current);
        if self.peers.values().any(|p| {
            p.id != sid && p.handle.eq_ignore_ascii_case(handle) && pool.contains(self, &p.id)
        }) {
            return Err("The saved room handle is already in use.".into());
        }
        Ok(())
    }

    fn restore_sender(
        &mut self,
        id: &str,
        previous: Option<PeerRecord>,
        displaced: Vec<(String, String)>,
    ) {
        if let Some(peer) = previous {
            self.peers.insert(id.into(), peer);
        } else {
            self.peers.remove(id);
        }
        for (sid, handle) in displaced {
            self.peers.get_mut(&sid).unwrap().handle = handle;
        }
    }

    /// The managed registry outlives transport records. Only the session
    /// manager's locked view can authorize staging work for a managed inbox.
    fn plan_delivery(
        &self,
        ch: &ChannelRecord,
        id: &str,
        message: &ChannelMessage,
        recipients: Recipients<'_>,
        durable: bool,
    ) -> (DeliveryReport, Option<Coordination>) {
        let peer = self.peers.get(id);
        let transport = peer.map_or(TransportHint::Idle, |p| p.reachability_for_channel(&ch.id));
        let session = recipients.get(id);
        let handle = peer
            .map(|p| p.handle.as_str())
            .or_else(|| session.and_then(|(s, _)| s.handle.as_deref()))
            .unwrap_or(id);
        let report = |delivery: DeliveryOutcome| DeliveryReport {
            peer: id.into(),
            handle: handle.into(),
            transport,
            delivery,
            status: delivery.status(),
        };
        if session.is_none() && !self.managed.contains_key(id) {
            let outcome = match transport {
                TransportHint::Listening => UnmanagedDelivery::Woken,
                TransportHint::Push => UnmanagedDelivery::Pushed,
                TransportHint::Active | TransportHint::Idle => UnmanagedDelivery::Queued,
            };
            return (report(DeliveryOutcome::Unmanaged(outcome)), None);
        }
        let managed = |d| report(DeliveryOutcome::Managed(d));
        let failed = |reason| (managed(TurnDisposition::Failed { reason }), None);
        match session.map(|(s, _)| s.status) {
            Some(SessionStatus::Stopped) => return failed(FailReason::Stopped),
            Some(SessionStatus::Error) => return failed(FailReason::Errored),
            _ => {}
        }
        let Some((session, hold)) = session else {
            return failed(FailReason::Unauthorized);
        };
        let notice = match ch.kind {
            ChannelKind::Room => {
                let audience = match recipients.addressed(id, message) {
                    Ok(audience) => audience,
                    Err(reason) => {
                        return (managed(TurnDisposition::NotAddressed { reason }), None)
                    }
                };
                if !ch.active_member(id) {
                    return failed(FailReason::Unauthorized);
                }
                Coordination::RoomPost {
                    room: ch.id.clone(),
                    seq: message.seq,
                    sender: message.from.clone(),
                    audience,
                }
            }
            ChannelKind::Direct => {
                if !ch.direct_member(id) || !self.active_home(id, session.channel_id.as_deref()) {
                    return failed(FailReason::Unauthorized);
                }
                Coordination::Direct {
                    source: ch.id.clone(),
                    seq: message.seq,
                    sender: message.from.clone(),
                }
            }
        };
        let disposition = match (hold, durable) {
            (None, true) => TurnDisposition::Persisted,
            (reason, persisted) => TurnDisposition::Deferred {
                reason: reason.unwrap_or(DeferReason::AwaitingAdmission),
                persisted,
            },
        };
        (managed(disposition), Some(notice))
    }
}

enum PostMode {
    /// Peer capabilities never imply membership, even for unmanaged peers.
    Peer,
    /// Ordinary client posts may join a public room, but not as a managed identity.
    Client(Option<ReplyPosition>),
    /// Visible in the transcript, but not a new prompt or a peer notification.
    Progress(ReplyPosition),
}

enum PostTarget {
    Existing(String),
    New(Box<ChannelRecord>),
}

impl PostTarget {
    fn install(self, inner: &mut CommsInner) -> String {
        match self {
            Self::Existing(id) => id,
            Self::New(channel) => {
                let id = channel.id.clone();
                install_channel(inner, *channel);
                id
            }
        }
    }
}

pub struct CommsHub {
    pub(crate) coordination_ready: Arc<tokio::sync::Notify>,
    inner: Mutex<CommsInner>,
    store: Option<Arc<StateStore>>,
    stale_after_ms: u64,
    ephemeral_ttl_ms: u64,
    event_tx: broadcast::Sender<(String, DaemonEvent)>,
    deletions_tx: broadcast::Sender<String>,
    channel_updates_tx: broadcast::Sender<(String, Option<ChannelMessage>)>,
    env_updates_tx: broadcast::Sender<(String, DaemonEvent)>,
    wait_tx: broadcast::Sender<(String, String)>,
}

/// Keep the channel stable until the store registry has captured the workspace guard.
/// Otherwise reset could finish between validation and registration, missing the new guard.
#[must_use]
pub(crate) struct ReplRouteRead<'a> {
    inner: std::sync::MutexGuard<'a, CommsInner>,
}

impl CommsHub {
    pub(crate) fn check_repl_route(
        &self,
        viewer: &str,
        channel_id: &str,
        observed: &ReplRouteEpoch,
    ) -> Result<ReplRouteRead<'_>, crate::store::checkpoints::Fault> {
        self.read_repl_channel(viewer, channel_id, |ch| {
            ch.repl_route.as_ref().is_some_and(|r| &r.epoch == observed)
        })
    }

    pub(crate) fn check_managed_repl_home(
        &self,
        viewer: &str,
        owner: &str,
        channel_id: &str,
    ) -> Result<ReplRouteRead<'_>, crate::store::checkpoints::Fault> {
        self.read_repl_channel(viewer, channel_id, |ch| ch.members.contains(owner))
    }

    fn read_repl_channel(
        &self,
        viewer: &str,
        channel_id: &str,
        matches: impl FnOnce(&ChannelRecord) -> bool,
    ) -> Result<ReplRouteRead<'_>, crate::store::checkpoints::Fault> {
        let inner = self.inner.lock().unwrap();
        if !inner.channels.get(channel_id).is_some_and(|ch| {
            !ch.closed && ch.archived_at.is_none() && ch.can_access(Some(viewer)) && matches(ch)
        }) {
            return Err(crate::store::checkpoints::Fault::Stale);
        }
        Ok(ReplRouteRead { inner })
    }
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
                    comms_inner.last_order = snap
                        .channels
                        .iter()
                        .flat_map(|ch| &ch.pending)
                        .chain(&snap.headless)
                        .map(|(_, p)| p.order)
                        .max()
                        .unwrap_or_default();
                    comms_inner.headless =
                        snap.headless.into_iter().map(Pending::restore).collect();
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
                                repl_route: None,
                                kind: pc.row.kind,
                                visibility: pc.row.visibility,
                                name: pc.row.name,
                                topic: pc.row.topic,
                                closed: pc.row.closed,
                                summary: pc.row.summary,
                                pinned: pc.row.pinned,
                                archived_at: pc.row.archived_at,
                                ephemeral: pc.row.ephemeral,
                                created_at: pc.row.created_at,
                                updated_at: pc.row.updated_at,
                                members: pc.row.members,
                                group: pc.row.group,
                                hub: pc.row.hub,
                                workspaces_rev: pc.row.workspaces_rev,
                                workspaces: pc.row.workspaces,
                                prompts: pc.row.prompts,
                                workbench_skills: WorkbenchSkills::try_from(pc.workbench_skills)
                                    .unwrap_or_default(),
                                read_cursors: pc.row.read_cursors,
                                notified_cursors: pc.row.notified_cursors,
                                messages: pc.messages,
                                unavailable_bodies: pc.unavailable_bodies,
                                next_seq: pc.row.next_seq,
                                last_reply_ordinal: 0,
                                env: room_env,
                                pending: pc.pending.into_iter().map(Pending::restore).collect(),
                                claimed_watches: HashMap::new(),
                            },
                        );
                    }
                }
                Err(e) => eprintln!("cant comms hydrate error: {e}"),
            }
        }
        let ephemeral_ttl_ms = store.as_ref().map_or_else(
            || crate::config::PersistenceConfig::default().ephemeral_room_ttl_ms(),
            |s| s.ephemeral_room_ttl_ms(),
        );
        let (event_tx, _) = broadcast::channel(256);
        let (channel_updates_tx, _) = broadcast::channel(256);
        let (env_updates_tx, _) = broadcast::channel(256);
        let (wait_tx, _) = broadcast::channel(256);
        Self {
            inner: Mutex::new(comms_inner),
            coordination_ready: Default::default(),
            store,
            stale_after_ms: stale_after.as_millis().min(u64::MAX as u128) as u64,
            ephemeral_ttl_ms,
            event_tx,
            channel_updates_tx,
            deletions_tx: broadcast::channel(64).0,
            env_updates_tx,
            wait_tx,
        }
    }

    pub(crate) fn ephemeral_ttl_ms(&self) -> u64 {
        self.ephemeral_ttl_ms
    }

    pub(crate) fn has_expired_ephemeral(&self, cutoff_ms: u64) -> bool {
        let inner = self.inner.lock().unwrap();
        inner
            .channels
            .values()
            .any(|ch| ch.ephemeral && !ch.pinned && ch.updated_at < cutoff_ms)
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<(String, DaemonEvent)> {
        self.event_tx.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn last_message_seq(&self, room: &str) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .channels
            .get(room)
            .map_or(0, |ch| ch.next_seq)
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
        Some(ch.summary(viewer_id, &inner.peers, self.ephemeral_ttl_ms))
    }

    pub(crate) fn project_channel_update(
        &self,
        viewer_id: Option<&str>,
        (id, last_message): (String, Option<ChannelMessage>),
    ) -> Option<DaemonEvent> {
        let inner = self.inner.lock().unwrap();
        let ch = inner
            .channels
            .get(&id)
            .filter(|ch| ch.can_access(viewer_id))?;
        // Coalesce to the latest summary, but never give a cleared post a fresh
        // route. Reset preserves the sequence counter; other rotations keep posts.
        if ch.repl_route.is_some() {
            if let Some(post) = &last_message {
                ch.messages
                    .binary_search_by_key(&post.seq, |m| m.seq)
                    .ok()?;
            }
        }
        Some(DaemonEvent::ChannelUpdated {
            channel: ch.summary(viewer_id, &inner.peers, self.ephemeral_ttl_ms),
            last_message,
        })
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

    /// Trusted local-admin refresh of an open room's workbench skill snapshot.
    /// Skill bodies are not prompts or Room Env entries, and must not be
    /// broadcast with ordinary room updates.
    pub(crate) fn set_workbench_skills(
        &self,
        channel_id: &str,
        skills: WorkbenchSkills,
    ) -> Result<ChannelSummary, String> {
        self.set_workbench_skills_checked(channel_id, skills, |_| Ok(()))
    }

    /// Check a reviewed room under the same lock as the skill snapshot commit.
    pub(crate) fn set_workbench_skills_checked(
        &self,
        channel_id: &str,
        skills: WorkbenchSkills,
        check: impl FnOnce(&ChannelSummary) -> Result<(), String>,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let CommsInner {
            channels, peers, ..
        } = &mut *inner;
        let ch = channels
            .get_mut(channel_id)
            .ok_or_else(|| format!("Unknown channel '{channel_id}'."))?;
        if ch.kind != ChannelKind::Room {
            return Err(format!("Channel '{}' is not a room.", ch.display_label()));
        }
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()));
        }
        if ch.archived_at.is_some() {
            return Err(format!(
                "Channel '{}' is archived; restore it before updating workbench skills.",
                ch.display_label()
            ));
        }
        let summary = ch.summary(None, peers, self.ephemeral_ttl_ms);
        check(&summary)?;
        if ch.workbench_skills != skills {
            if let Some(store) = &self.store {
                store.commit(StoreOp::SetWorkbenchSkills {
                    channel_id: channel_id.to_owned(),
                    documents: skills.iter().map(|(_, text)| text.to_owned()).collect(),
                })?;
            }
            ch.workbench_skills = skills;
        }
        Ok(summary)
    }

    // Non-message updates only. Posts commit their own row and message atomically.
    fn publish_locked(&self, inner: &mut CommsInner, id: String) {
        if let Some(store) = &self.store {
            let ch = inner.channels.get_mut(&id).expect("installed channel");
            ch.updated_at = now_ms();
            store.send(StoreOp::SetNextChannelNum(inner.next_channel_num));
            store.send(StoreOp::UpsertChannel(ch.to_row()));
        }
        let _ = self.channel_updates_tx.send((id, None));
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
        let out = inner.channels[&ch_id].summary(caller_id, &inner.peers, self.ephemeral_ttl_ms);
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

    /// Called with the sessions lock held.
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
        inner.retire_home(id);
        inner.channels.remove(id);
        inner.room_by_name.retain(|_, target| target != id);
        let _ = self.deletions_tx.send(id.to_owned());
        Ok(())
    }

    /// Called with the sessions lock held.
    /// Never follow aliases or discard non-ephemeral, archived, or closed rooms.
    pub(crate) fn delete_ephemeral(&self, viewer: &str, id: &str) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let room = inner
            .channels
            .get(id)
            .filter(|ch| ch.is_open_room() && ch.can_access(Some(viewer)))
            .ok_or("Unknown or inaccessible channel.")?;
        if !room.ephemeral {
            return Err("Only ephemeral channels can be discarded.".into());
        }
        if room.archived_at.is_some() {
            return Err("Archived channels must be deleted via archive confirmation.".into());
        }
        if let Some(store) = &self.store {
            store.delete_channel(id)?;
        }
        inner.retire_home(id);
        inner.channels.remove(id);
        inner.room_by_name.retain(|_, target| target != id);
        let _ = self.deletions_tx.send(id.to_owned());
        Ok(())
    }

    /// Called with the sessions lock held.
    /// Prunes unpinned ephemeral rooms whose `updated_at < cutoff_ms` and are not in `busy_channels`.
    pub(crate) fn prune_expired_ephemeral(
        &self,
        cutoff_ms: u64,
        busy_channels: &std::collections::HashSet<String>,
        dry_run: bool,
    ) -> Result<Vec<String>, (Vec<String>, String)> {
        let mut inner = self.inner.lock().unwrap();
        let mut expired: Vec<(u64, String)> = inner
            .channels
            .values()
            .filter(|ch| {
                ch.ephemeral
                    && !ch.pinned
                    && ch.updated_at < cutoff_ms
                    && !busy_channels.contains(&ch.id)
            })
            .map(|ch| (ch.updated_at, ch.id.clone()))
            .collect();
        expired.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let ids: Vec<String> = expired.into_iter().map(|(_, id)| id).collect();
        if dry_run || ids.is_empty() {
            return Ok(ids);
        }
        let mut deleted = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(store) = &self.store {
                if let Err(err) = store.delete_channel(&id) {
                    return Err((deleted, err));
                }
            }
            inner.retire_home(&id);
            inner.channels.remove(&id);
            inner.room_by_name.retain(|_, target| target != &id);
            let _ = self.deletions_tx.send(id.clone());
            deleted.push(id);
        }
        Ok(deleted)
    }

    /// Reset establishes a replay floor, not admission of any discarded prompts.
    pub(crate) fn advance_session_read_cursor(&self, channel_id: &str, session_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        let Some(ch) = inner.channels.get_mut(channel_id) else {
            return;
        };
        let floor = ch.next_seq;
        ch.read_cursors.insert(session_id.to_owned(), floor);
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
        keep_key: Option<&str>,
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
        let mut next_notified = room.notified_cursors.clone();
        for member in next_members.iter().chain(reset_session_ids) {
            next_read.insert(member.clone(), floor);
            if !inner.managed.contains_key(member) {
                next_notified.insert(member.clone(), floor);
            }
        }
        next_notified.retain(|id, _| next_read.contains_key(id));
        let mut row = room.to_row();
        row.members = next_members.clone();
        row.read_cursors = next_read.clone();
        row.notified_cursors = next_notified.clone();
        let (next_env, retained) = room.env.after_reset(keep_key)?;
        row.env_rev = next_env.rev();
        row.updated_at = ts;
        if let Some(store) = &self.store {
            store.reset_channel(
                row,
                retained,
                pruned_session_ids.to_vec(),
                reset_session_ids.to_vec(),
                reset_status,
            )?;
        }
        let room = inner.channels.get_mut(id).unwrap();
        room.rotate_repl_route();
        room.messages.clear();
        room.last_reply_ordinal = 0;
        room.env = next_env;
        room.pending.clear();
        room.claimed_watches.clear();
        room.members = next_members;
        room.read_cursors = next_read;
        room.notified_cursors = next_notified;
        room.updated_at = ts;
        for ch in inner.channels.values_mut() {
            for sid in reset_session_ids.iter().chain(pruned_session_ids) {
                ch.forget_notices(sid);
                let _ = ch.env.remove_watch(sid, "*");
            }
        }
        Ok(inner.channels[id].summary(Some(viewer), &inner.peers, self.ephemeral_ttl_ms))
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
        self.archive_channel_with_recipients(caller_id, channel, archived, Recipients::default())
    }

    pub(crate) fn archive_channel_with_recipients(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        archived: bool,
        recipients: Recipients<'_>,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        inner.ensure_room_editor(&ch_id, caller_id, recipients)?;
        let ch = &inner.channels[&ch_id];
        // The archive timestamp is also the delete confirmation token. A quick
        // restore and re-archive must invalidate it even within one clock tick.
        let ts = now_ms().max(ch.updated_at.saturating_add(1));
        let mut row = ch.to_row();
        row.archived_at = archived.then_some(ts);
        row.updated_at = ts;
        self.commit_room_change(&mut inner, row, None)?;
        if archived {
            let CommsInner {
                channels, managed, ..
            } = &mut *inner;
            for thread in channels.values_mut() {
                thread.pending.retain(|k, _| {
                    k.room.as_ref() != Some(&ch_id)
                        && managed.get(&k.recipient).and_then(Option::as_ref) != Some(&ch_id)
                });
                thread.claimed_watches.retain(|(_, sid), _| {
                    thread.id != ch_id && managed.get(sid).and_then(Option::as_ref) != Some(&ch_id)
                });
            }
        } else {
            self.coordination_ready.notify_one();
        }
        Ok(inner.channels[&ch_id].summary(caller_id, &inner.peers, self.ephemeral_ttl_ms))
    }

    pub fn touch_peer(&self, session_id: &str, cwd: &Path, harness: HarnessKind) -> PeerSummary {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        ensure_peer_locked(&mut inner, session_id, cwd, harness, now);
        inner.peers[session_id].summary(now, self.stale_after_ms)
    }

    pub fn update_peer_cwd(&self, session_id: &str, cwd: &Path) {
        if cwd.as_os_str().is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some(peer) = inner.peers.get_mut(session_id) {
            peer.cwd = cwd.to_path_buf();
        }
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
        self.claim_visible_handle_locked(&mut inner, session_id, handle, scope, now)?;
        Ok(inner.peers[session_id].summary(now, self.stale_after_ms))
    }

    fn claim_visible_handle_locked(
        &self,
        inner: &mut CommsInner,
        session_id: &str,
        handle: &str,
        scope: HandleScope<'_>,
        now: u64,
    ) -> Result<Vec<(String, String)>, String> {
        if let HandleScope::Room(room) = scope {
            if let Some(id) = lookup_channel_locked(inner, room) {
                inner.channels[&id].ensure_access(Some(session_id))?;
            }
        }
        self.set_handle_locked(inner, session_id, handle, scope, now)
    }

    fn set_handle_locked(
        &self,
        inner: &mut CommsInner,
        session_id: &str,
        raw_name: &str,
        scope: HandleScope<'_>,
        now: u64,
    ) -> Result<Vec<(String, String)>, String> {
        let slug = sanitize_slug(raw_name);
        if slug.is_empty() {
            return Err("Peer name must contain at least one letter or digit.".into());
        }
        let pool = ConflictPool::resolve(inner, session_id, scope);
        let displaced =
            claim_handle_locked(inner, session_id, &slug, &pool, now, self.stale_after_ms)?;
        let peer = inner.peers.get_mut(session_id).unwrap();
        peer.handle = slug;
        peer.explicit_handle = true;
        Ok(displaced)
    }

    pub(crate) fn check_recovery_member(
        &self,
        sid: &str,
        room: &str,
        handle: &str,
    ) -> Result<(), String> {
        self.inner
            .lock()
            .unwrap()
            .check_recovery_member(sid, room, handle)
    }

    /// Pin the exact transport under the same lock as the identity check.
    /// Only a newly restored peer needs detaching if spawn fails.
    pub(crate) fn restore_recovery_peer(
        self: &Arc<Self>,
        sid: &str,
        room: &str,
        handle: &str,
        cwd: &Path,
        harness: HarnessKind,
    ) -> Result<(PushGuard, bool), String> {
        let mut inner = self.inner.lock().unwrap();
        inner.check_recovery_member(sid, room, handle)?;
        let created = !inner.peers.contains_key(sid);
        let peer = if created {
            let peer = ensure_peer_locked(&mut inner, sid, cwd, harness, now_ms());
            peer.handle = handle.into();
            peer.explicit_handle = true;
            peer
        } else {
            inner.peers.get_mut(sid).unwrap()
        };
        let push = PushGuard {
            _guard: self.pin_transport(peer, Some(room), |counts| &mut counts.push),
        };
        Ok((push, created))
    }

    /// A managed driver can detach on shutdown, reset or error. Membership,
    /// cursors and watches belong to the resumable session, not its process.
    pub(crate) fn detach_peer(&self, session_id: &str) {
        self.inner.lock().unwrap().peers.remove(session_id);
    }

    /// Closing an unmanaged REPL still cleans up public channels, not private invitations.
    pub(crate) fn close_transient_peer(&self, session_id: &str) {
        self.cleanup_peer(session_id, PeerExit::Transient);
    }

    pub fn remove_peer(&self, session_id: &str) {
        self.cleanup_peer(session_id, PeerExit::Revoke);
    }

    // Reset and channel deletion already removed the session row.
    pub(crate) fn retire_managed(&self, session_id: &str) {
        self.cleanup_peer(session_id, PeerExit::Retired);
    }

    fn cleanup_peer(&self, session_id: &str, exit: PeerExit) {
        if let Err(error) = self.forget_peer(session_id, exit) {
            tracing::warn!(session_id, %error, "peer cleanup failed");
        }
    }

    pub(crate) fn revoke_managed(&self, session_id: &str, exit: ManagedExit) -> Result<(), String> {
        self.forget_peer(session_id, PeerExit::Managed(exit))
    }

    // The session transition, channel memberships and every revocation share
    // a commit point. No driver or transport is detached on a failed commit.
    fn forget_peer(&self, session_id: &str, exit: PeerExit) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let affected = |ch: &ChannelRecord| {
            !(matches!(exit, PeerExit::Transient) && ch.visibility == ChannelVisibility::Private)
        };
        let now = now_ms();
        if let Some(store) = &self.store {
            let mut ops = vec![StoreOp::RevokePeer {
                session_id: session_id.into(),
                public_only: matches!(exit, PeerExit::Transient),
            }];
            for ch in inner.channels.values().filter(|ch| affected(ch)) {
                if ch.members.contains(session_id)
                    || ch.read_cursors.contains_key(session_id)
                    || ch.notified_cursors.contains_key(session_id)
                {
                    let mut row = ch.to_row();
                    let member = row.members.remove(session_id);
                    row.read_cursors.remove(session_id);
                    row.notified_cursors.remove(session_id);
                    row.updated_at = now;
                    ops.push(if member && ch.member_only() {
                        StoreOp::ChangeChannelRoute(row)
                    } else {
                        StoreOp::UpsertChannel(row)
                    });
                }
            }
            if let PeerExit::Managed(ref action) = exit {
                ops.push(match action {
                    ManagedExit::Stop => StoreOp::StopSession(session_id.into()),
                    ManagedExit::Remove => StoreOp::DeleteSession(session_id.into()),
                });
            }
            store.commit(StoreOp::Atomic(ops))?;
        }
        inner.peers.remove(session_id);
        inner.headless.retain(|k, _| k.recipient != session_id);
        // A stopped session remains a managed identity until explicit removal.
        if matches!(
            exit,
            PeerExit::Retired | PeerExit::Managed(ManagedExit::Remove)
        ) {
            inner.managed.remove(session_id);
        }
        for ch in inner.channels.values_mut().filter(|ch| affected(ch)) {
            ch.forget_notices(session_id);
            let _ = ch.env.remove_watch(session_id, "*");
            let member = ch.members.remove(session_id);
            if member && ch.member_only() {
                ch.rotate_repl_route();
            }
            let read = ch.read_cursors.remove(session_id);
            let notified = ch.notified_cursors.remove(session_id);
            if member || read.is_some() || notified.is_some() {
                ch.updated_at = now;
                let _ = self.channel_updates_tx.send((ch.id.clone(), None));
            }
        }
        Ok(())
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

    fn acquire(
        self: &Arc<Self>,
        session_id: &str,
        channel: Option<&str>,
        counter: fn(&mut TransportCounts) -> &mut usize,
    ) -> PeerGuard {
        let mut inner = self.inner.lock().unwrap();
        let peer = ensure_peer_locked(
            &mut inner,
            session_id,
            Path::new(""),
            infer_harness(session_id),
            now_ms(),
        );
        self.pin_transport(peer, channel, counter)
    }

    fn pin_transport(
        self: &Arc<Self>,
        peer: &mut PeerRecord,
        channel: Option<&str>,
        counter: fn(&mut TransportCounts) -> &mut usize,
    ) -> PeerGuard {
        let channel = channel.map(str::to_owned);
        *counter(peer.transport.entry(channel.clone()).or_default()) += 1;
        PeerGuard {
            hub: self.clone(),
            session_id: peer.id.clone(),
            incarnation: peer.incarnation.clone(),
            counter,
            channel,
        }
    }

    pub fn acquire_push(self: &Arc<Self>, session_id: &str, channel: Option<&str>) -> PushGuard {
        PushGuard {
            _guard: self.acquire(session_id, channel, |counts| &mut counts.push),
        }
    }

    pub fn acquire_listen(
        self: &Arc<Self>,
        session_id: &str,
        channel: Option<&str>,
    ) -> ListenGuard {
        ListenGuard {
            _guard: self.acquire(session_id, channel, |counts| &mut counts.listen),
        }
    }

    pub fn acquire_active(self: &Arc<Self>, session_id: &str) -> ActiveGuard {
        ActiveGuard {
            _guard: self.acquire(session_id, None, |counts| &mut counts.active),
        }
    }

    // Sender registration and best-effort handle claims are part of the post.
    // Keep only the caller and displaced handles, never a copy of the peer map.
    fn with_sender<T>(
        &self,
        id: &str,
        cwd: &Path,
        handle: Option<(&str, HandleScope<'_>)>,
        send: impl FnOnce(&mut CommsInner, u64) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        let previous = inner.peers.get(id).cloned();
        ensure_peer_locked(&mut inner, id, cwd, infer_harness(id), now);
        let displaced = handle
            .and_then(|(name, scope)| {
                self.claim_visible_handle_locked(&mut inner, id, name, scope, now)
                    .ok()
            })
            .unwrap_or_default();
        send(&mut inner, now).inspect_err(|_| inner.restore_sender(id, previous, displaced))
    }

    pub fn open_channel(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        opts: OpenChannelOpts,
    ) -> Result<OpenChannelResult, String> {
        self.open_channel_with_mode(
            caller_id,
            caller_cwd,
            opts,
            OpenMode::Join,
            None,
            Recipients::default(),
        )
    }

    pub(crate) fn open_channel_with_mode(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        opts: OpenChannelOpts,
        mode: OpenMode,
        handle: Option<&str>,
        recipients: Recipients<'_>,
    ) -> Result<OpenChannelResult, String> {
        let room = opts.name.clone();
        let scope = room
            .as_deref()
            .map_or(HandleScope::Current, HandleScope::Room);
        self.with_sender(
            caller_id,
            caller_cwd,
            handle.map(|name| (name, scope)),
            |inner, now| self.open_locked(inner, caller_id, opts, mode, recipients, now),
        )
    }

    fn open_locked(
        &self,
        inner: &mut CommsInner,
        caller_id: &str,
        opts: OpenChannelOpts,
        mode: OpenMode,
        recipients: Recipients<'_>,
        now: u64,
    ) -> Result<OpenChannelResult, String> {
        let group = opts.group.as_deref().map(normalize_group).transpose()?;
        let mut mounts = workspaces::initial(opts.workspaces)?;
        if opts
            .message
            .as_deref()
            .is_some_and(|body| body.trim().is_empty())
        {
            return Err("Message body cannot be empty.".into());
        }
        let mut target_peer_ids = BTreeSet::new();
        if mode == OpenMode::Join {
            target_peer_ids.insert(caller_id.to_string());
        }
        for member in opts.to.iter().chain(&opts.members) {
            let resolved = if opts.name.is_none() {
                resolve_direct_locked(
                    inner,
                    caller_id,
                    member,
                    now,
                    self.stale_after_ms,
                    recipients,
                )?
            } else {
                resolve_peer_locked(inner, caller_id, member, now, self.stale_after_ms)?
            };
            target_peer_ids.insert(resolved);
        }

        for ws in &mut mounts {
            ws.added_by = Some(inner.peers[caller_id].handle.clone());
        }

        let name = opts.name.as_deref().map(normalize_room_name).transpose()?;
        let existing = name
            .as_ref()
            .and_then(|name| inner.room_by_name.get(name))
            .filter(|id| inner.channels.get(*id).is_some_and(|ch| !ch.closed))
            .cloned();
        let mut rollback = None;
        let target = if let Some(id) = existing {
            let ch = &inner.channels[&id];
            if mode == OpenMode::CreateOnly || ch.visibility == ChannelVisibility::Private {
                return Err("Room name is unavailable.".into());
            }
            if opts.ephemeral && !ch.ephemeral {
                return Err("Cannot mark an existing persistent room as ephemeral.".into());
            }
            if group.is_some() || !mounts.is_empty() {
                return Err("Room already exists. Update its settings or replace its mounted workspaces separately.".into());
            }
            // Joining can also disambiguate handles. These tentative edits are
            // private to the mutation lock and must not escape a failed post.
            if opts.message.is_some() {
                let handles = ch
                    .members
                    .union(&target_peer_ids)
                    .filter_map(|sid| {
                        inner
                            .peers
                            .get(sid)
                            .map(|p| (sid.clone(), p.handle.clone()))
                    })
                    .collect::<Vec<_>>();
                rollback = Some((
                    id.clone(),
                    ch.members.clone(),
                    ch.topic.clone(),
                    ch.prompts.clone(),
                    handles,
                ));
            }
            admit_members_locked(inner, &id, &target_peer_ids, now, self.stale_after_ms)?;
            let ch = inner.channels.get_mut(&id).unwrap();
            if ch.topic.is_none() {
                ch.topic = opts
                    .topic
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty());
            }
            if ch.prompts.is_none() {
                ch.prompts = opts.prompts.and_then(RoomPrompts::normalized);
            }
            PostTarget::Existing(id)
        } else {
            let kind = if let Some(name) = &name {
                check_room_admission_locked(
                    inner,
                    &format!("#{name}"),
                    &BTreeSet::new(),
                    &target_peer_ids,
                    now,
                    self.stale_after_ms,
                )?;
                ChannelKind::Room
            } else if opts.to.is_none() && opts.members.is_empty() {
                let has_topic = opts.topic.as_deref().is_some_and(|t| !t.trim().is_empty());
                if mounts.is_empty() && !has_topic && group.is_none() && !opts.ephemeral {
                    return Err("channels/open requires `name` (for a room) or `to` / `members` (for a direct channel).".into());
                }
                ChannelKind::Room
            } else {
                if opts.ephemeral {
                    return Err("Only rooms can be ephemeral.".into());
                }
                if group.is_some() || !mounts.is_empty() {
                    return Err("Only rooms can have groups or mounted workspaces.".into());
                }
                ChannelKind::Direct
            };
            let mut ch = stage_channel(
                inner,
                kind,
                ChannelVisibility::Public,
                name,
                opts.topic,
                target_peer_ids,
            );
            ch.ephemeral = opts.ephemeral;
            ch.set_initial_group(inner, group);
            ch.workspaces = mounts;
            let explicit_prompts = opts.prompts.and_then(RoomPrompts::normalized);
            ch.prompts = if kind == ChannelKind::Room {
                explicit_prompts.or_else(|| {
                    inner.inherited_prompts(caller_id, ch.group.as_deref(), ch.visibility)
                })
            } else {
                explicit_prompts
            };
            PostTarget::New(Box::new(ch))
        };
        let (channel_id, message, deliveries) = if let Some(body) = opts.message {
            let sent = self
                .post_locked(inner, caller_id, target, body, PostMode::Peer, recipients)
                .inspect_err(|_| {
                    if let Some((id, members, topic, prompts, handles)) = rollback {
                        let ch = inner.channels.get_mut(&id).unwrap();
                        ch.members = members;
                        ch.topic = topic;
                        ch.prompts = prompts;
                        for (sid, handle) in handles {
                            inner.peers.get_mut(&sid).unwrap().handle = handle;
                        }
                    }
                })?;
            (sent.channel_id, Some(sent.message), sent.deliveries)
        } else {
            let id = match target {
                PostTarget::New(ch) => self.commit_new_channel(inner, *ch)?,
                PostTarget::Existing(id) => {
                    self.publish_locked(inner, id.clone());
                    id
                }
            };
            (id, None, Vec::new())
        };
        Ok(OpenChannelResult {
            channel: inner.channels[&channel_id].summary(
                Some(caller_id),
                &inner.peers,
                self.ephemeral_ttl_ms,
            ),
            message,
            deliveries,
        })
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
            .map(|ch| ch.summary(caller_id, &inner.peers, self.ephemeral_ttl_ms))
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Older daemons stripped public memberships on driver detach. A leave has a
    /// separate marker since v12; the caller skips this repair for explicit departures.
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
        inner.channels[&ch_id].ensure_open(Some(caller_id))?;
        admit_members_locked(
            &mut inner,
            &ch_id,
            &BTreeSet::from([caller_id.to_string()]),
            now,
            self.stale_after_ms,
        )?;
        let summary =
            inner.channels[&ch_id].summary(Some(caller_id), &inner.peers, self.ephemeral_ttl_ms);
        self.publish_locked(&mut inner, ch_id);
        Ok(summary)
    }

    pub fn leave_channel(&self, caller_id: &str, channel: &str) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let id = resolve_channel_locked(&inner, channel)?;
        let ch = &inner.channels[&id];
        ch.ensure_access(Some(caller_id))?;
        if ch.visibility == ChannelVisibility::Private {
            return Err("Stop or remove the managed session to leave this room.".into());
        }
        self.leave_channel_locked(&mut inner, id, caller_id, RoomExit::Leave)
    }

    /// Local administration only. Never resolve room names or peer handles here.
    pub(crate) fn forget_channel_member(&self, id: &str, member_id: &str) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(id).ok_or("Unknown channel ID.")?;
        if !ch.is_open_room()
            || ch.archived_at.is_some()
            || ch.visibility != ChannelVisibility::Public
        {
            return Err("Can only forget members of open, non-archived public rooms.".into());
        }
        if !ch.members.contains(member_id) {
            return Err("No such member ID in this room.".into());
        }
        if inner.managed.contains_key(member_id) || inner.peers.contains_key(member_id) {
            return Err("Cannot forget a managed session or known peer.".into());
        }
        self.leave_channel_locked(&mut inner, id.into(), member_id, RoomExit::Forget)?;
        Ok(())
    }

    fn leave_channel_locked(
        &self,
        inner: &mut CommsInner,
        id: String,
        caller_id: &str,
        exit: RoomExit,
    ) -> Result<ChannelSummary, String> {
        let ch = &inner.channels[&id];
        let now = now_ms();
        if let Some(store) = &self.store {
            let mut row = ch.to_row();
            row.members.remove(caller_id);
            row.updated_at = now;
            let leave = StoreOp::LeaveRoom(row, caller_id.into());
            // Session hydration can fail independently of channel hydration.
            // Check the durable registry in the same transaction as the leave.
            store.commit(match exit {
                RoomExit::Leave => leave,
                RoomExit::Forget => {
                    StoreOp::Atomic(vec![StoreOp::RequireUnmanaged(caller_id.into()), leave])
                }
            })?;
        }
        // Losing a bound room also invalidates watches of other rooms. Never
        // resurrect their excerpts if the session is explicitly re-admitted.
        let home = inner.managed.get(caller_id).and_then(Option::as_ref) == Some(&id);
        for ch in inner.channels.values_mut().filter(|ch| home || ch.id == id) {
            ch.forget_notices(caller_id);
            ch.env.remove_watch(caller_id, "*")?;
        }
        let ch = inner.channels.get_mut(&id).unwrap();
        ch.members.remove(caller_id);
        if ch.member_only() {
            ch.rotate_repl_route();
        }
        ch.updated_at = now;
        let summary =
            inner.channels[&id].summary(Some(caller_id), &inner.peers, self.ephemeral_ttl_ms);
        let _ = self.channel_updates_tx.send((id, None));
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
        self.send_to_target_with(
            caller_id,
            caller_cwd,
            handle_override,
            target,
            body,
            Recipients::default(),
        )
    }

    pub(crate) fn send_to_target_with(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        handle_override: Option<&str>,
        target: &str,
        body: String,
        recipients: Recipients<'_>,
    ) -> Result<SendResult, String> {
        self.with_sender(
            caller_id,
            caller_cwd,
            handle_override.map(|name| (name, HandleScope::Current)),
            |inner, now| {
                let trimmed = target.trim();
                // Prefer existing channel/room first; never mask channel errors by falling back to peers.
                let target = if let Some(ch_id) = lookup_channel_locked(inner, trimmed) {
                    PostTarget::Existing(ch_id)
                } else if trimmed.starts_with('#') {
                    return Err(format!("Unknown channel '{trimmed}'."));
                } else {
                    if body.trim().is_empty() {
                        return Err("Message body cannot be empty.".into());
                    }
                    let resolved_peer = resolve_direct_locked(
                        inner,
                        caller_id,
                        trimmed,
                        now,
                        self.stale_after_ms,
                        recipients,
                    )?;
                    let mut members = BTreeSet::new();
                    members.insert(caller_id.to_string());
                    members.insert(resolved_peer);
                    PostTarget::New(Box::new(stage_channel(
                        inner,
                        ChannelKind::Direct,
                        ChannelVisibility::Public,
                        None,
                        None,
                        members,
                    )))
                };
                self.post_locked(
                    inner,
                    caller_id,
                    target,
                    body,
                    PostMode::Client(None),
                    recipients,
                )
            },
        )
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
        self.send_message_with_position(
            caller_id,
            caller_cwd,
            channel,
            body,
            None,
            Recipients::default(),
        )
    }

    pub(crate) fn post_progress(
        &self,
        session: &str,
        room: &str,
        body: String,
        position: ReplyPosition,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        if !inner
            .channels
            .get(room)
            .is_some_and(|ch| ch.members.contains(session))
        {
            return Err("No longer in this room".into());
        }
        self.post_locked(
            &mut inner,
            session,
            PostTarget::Existing(room.into()),
            body,
            PostMode::Progress(position),
            Recipients::default(),
        )?;
        Ok(())
    }

    pub(crate) fn send_message_with_position(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        channel: &str,
        body: String,
        reply_position: Option<ReplyPosition>,
        recipients: Recipients<'_>,
    ) -> Result<SendResult, String> {
        self.send_to_channel(
            caller_id,
            caller_cwd,
            channel,
            body,
            PostMode::Client(reply_position),
            recipients,
        )
    }

    fn send_to_channel(
        &self,
        caller_id: &str,
        caller_cwd: &Path,
        channel: &str,
        body: String,
        mode: PostMode,
        recipients: Recipients<'_>,
    ) -> Result<SendResult, String> {
        self.with_sender(caller_id, caller_cwd, None, |inner, _| {
            let ch_id = resolve_channel_locked(inner, channel)?;
            self.post_locked(
                inner,
                caller_id,
                PostTarget::Existing(ch_id),
                body,
                mode,
                recipients,
            )
        })
    }

    /// Read backwards without changing unread cursors or delivering historical messages.
    pub(crate) fn history_page(
        &self,
        owner: &str,
        handle: &str,
        request: cant_protocol::conversation::Request,
    ) -> Result<cant_protocol::conversation::Response, String> {
        use cant_protocol::conversation::{Request, Response};
        if owner.trim().is_empty() || handle.trim().is_empty() {
            return Err("Missing human identity".into());
        }
        let Request::HistoryPage {
            channel_id,
            before_seq,
            limit,
        } = request;
        let inner = self.inner.lock().unwrap();
        let ch = inner.channels.get(&channel_id).ok_or("Unknown room")?;
        ch.ensure_access(Some(owner))?;
        let end = before_seq.map_or(ch.messages.len(), |seq| {
            ch.messages.partition_point(|m| m.seq < seq)
        });
        // Count escaped JSON and separators, reserving space for envelopes and cursor.
        let mut remaining = cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES - 256;
        let mut start = end;
        for msg in ch.messages[..end].iter().rev().take(limit.clamp(1, 500)) {
            let bytes = serde_json::to_vec(msg).map_err(|e| e.to_string())?.len() + 1;
            if bytes > remaining {
                if start == end {
                    return Err("History message exceeds protocol limit".into());
                }
                break;
            }
            remaining -= bytes;
            start -= 1;
        }
        Ok(Response::HistoryPage {
            messages: ch.messages[start..end].to_vec(),
            next_before_seq: (start > 0).then(|| ch.messages[start].seq),
        })
    }

    pub fn read_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        unread_only: bool,
        limit: usize,
    ) -> Result<(ChannelSummary, Vec<ChannelMessage>), String> {
        self.read_channel_inner(caller_id, channel, limit, ReadMode::Consume { unread_only })
    }

    pub fn peek_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        limit: usize,
    ) -> Result<(ChannelSummary, Vec<ChannelMessage>), String> {
        self.read_channel_inner(caller_id, channel, limit, ReadMode::Peek)
    }

    fn read_channel_inner(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        limit: usize,
        mode: ReadMode,
    ) -> Result<(ChannelSummary, Vec<ChannelMessage>), String> {
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, channel)?;
        let limit = limit.clamp(1, 500);

        let managed = caller_id.is_some_and(|id| inner.managed.contains_key(id));
        let messages = inner
            .channels
            .get_mut(&ch_id)
            .unwrap()
            .read(caller_id, limit, mode, managed)?;
        let summary =
            inner.channels[&ch_id].summary(caller_id, &inner.peers, self.ephemeral_ttl_ms);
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

        let _listen_guard = self.acquire_listen(caller_id, target_ch_id.as_deref());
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

    pub fn set_channel_prompts(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        prompts: Option<RoomPrompts>,
    ) -> Result<ChannelSummary, String> {
        let mut inner = self.inner.lock().unwrap();
        let id = resolve_channel_locked(&inner, channel)?;
        let ch = inner.channels.get_mut(&id).unwrap();
        ch.ensure_open(caller_id)?;
        ch.prompts = prompts.and_then(RoomPrompts::normalized);
        let summary = inner.channels[&id].summary(caller_id, &inner.peers, self.ephemeral_ttl_ms);
        self.publish_locked(&mut inner, id);
        Ok(summary)
    }

    #[cfg(test)]
    pub(crate) fn update_channel(
        &self,
        caller_id: Option<&str>,
        caller: Option<&SessionSummary>,
        update: ChannelUpdate,
        bound_stewards: impl FnOnce(&str) -> usize,
    ) -> Result<ChannelSummary, String> {
        self.update_channel_with_recipients(
            caller_id,
            caller,
            update,
            Recipients::default(),
            bound_stewards,
        )
    }

    pub(crate) fn update_channel_with_recipients(
        &self,
        caller_id: Option<&str>,
        caller: Option<&SessionSummary>,
        update: ChannelUpdate,
        recipients: Recipients<'_>,
        bound_stewards: impl FnOnce(&str) -> usize,
    ) -> Result<ChannelSummary, String> {
        let mut update = update;
        if update.name.is_none()
            && update.topic.is_none()
            && update.group.is_none()
            && update.visibility.is_none()
            && update.pinned.is_none()
            && update.hub.is_none()
            && update.ephemeral.is_none()
        {
            return Err(
                "Specify at least one of name, topic, group, visibility, pinned, hub or ephemeral."
                    .into(),
            );
        }
        let mut inner = self.inner.lock().unwrap();
        let ch_id = resolve_channel_locked(&inner, &update.channel)?;
        let ch = &inner.channels[&ch_id];
        ch.ensure_access(caller_id)?;
        let direct_authority = caller_id.map_or(CleanupAuthority::Operator, |id| {
            Self::cleanup_authority(id, caller, inner.peers.get(id), Some(ch))
        });
        let delegated_hub_steward = !matches!(
            direct_authority,
            CleanupAuthority::Steward | CleanupAuthority::Operator
        ) && caller_id
            .is_some_and(|id| inner.is_group_hub_steward(id, ch, recipients));
        let authority = if delegated_hub_steward {
            if update.visibility.is_some() {
                return Err("Hub stewards cannot change a subchannel's visibility.".into());
            }
            if update.hub.is_some() {
                return Err("Hub stewards cannot change a subchannel's hub status.".into());
            }
            if let Some(ref group_patch) = update.group {
                let same_group = match group_patch.as_deref() {
                    Some(raw) => {
                        let normalized = normalize_group(raw)?;
                        ch.group.as_deref() == Some(normalized.as_str())
                    }
                    None => false,
                };
                if !same_group {
                    return Err("Hub stewards cannot move a subchannel out of its group.".into());
                }
            }
            CleanupAuthority::Steward
        } else {
            direct_authority
        };
        ch.validate_update(authority, &inner.peers, &update, bound_stewards)?;
        update.name = update
            .name
            .as_deref()
            .map(|raw| checked_room_name(&inner, &ch_id, raw))
            .transpose()?;
        let hub = update.hub;
        let row = ch.updated_row(update)?;
        let renamed = row.name != ch.name;
        self.commit_room_change(&mut inner, row, hub)?;
        if renamed {
            // Rename preserves a REPL draft, but invalidates operator confirmation.
            inner.repl_routes.invalidate_settings();
        }
        Ok(inner.channels[&ch_id].summary(caller_id, &inner.peers, self.ephemeral_ttl_ms))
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
        let id = resolve_channel_locked(&inner, channel)?;
        let ch = &inner.channels[&id];
        ch.ensure_access(caller_id)?;
        let mut row = ch.to_row();
        row.closed = true;
        row.updated_at = now_ms();
        if let Some(text) = summary.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            row.summary = Some(text.into());
        }
        self.commit_room_change(&mut inner, row, None)?;
        let ch = inner.channels.get_mut(&id).unwrap();
        ch.pending.clear();
        ch.claimed_watches.clear();
        inner.retire_home(&id);
        Ok(inner.channels[&id].summary(caller_id, &inner.peers, self.ephemeral_ttl_ms))
    }

    pub fn attach_worker_to_channels(
        self: &Arc<Self>,
        parent_id: &str,
        parent_cwd: &Path,
        worker_id: &str,
        worker_handle_hint: &str,
        worker_cwd: &Path,
        arg: &ChannelArg,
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
        let channel_ids = match arg {
            ChannelArg::Refs(refs) => {
                worker_channels_locked(&mut inner, parent_id, refs, now, self.stale_after_ms)?
            }
            ChannelArg::Auto => vec![create_channel_locked(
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
                incarnation: Arc::new(()),
                transport: HashMap::new(),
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
                let s = ch.summary(Some(worker_id), &inner.peers, self.ephemeral_ttl_ms);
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
            "Use Room Env to share structured state in {primary_channel_id}. Send messages only for intentional room updates."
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

        for ch_id in &channel_ids {
            self.publish_locked(&mut inner, ch_id.clone());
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
        if inner.managed.contains_key(session_id) {
            return Vec::new();
        }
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
        let managed = inner.managed.contains_key(caller_id);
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
                if !managed {
                    let n = ch
                        .notified_cursors
                        .entry(caller_id.to_string())
                        .or_insert(0);
                    *n = (*n).max(max_seq);
                }
            }
        }
        if collected.is_empty() {
            None
        } else {
            collected.sort_by_key(|m| (m.timestamp_ms, m.seq));
            Some(collected)
        }
    }

    fn post_locked(
        &self,
        inner: &mut CommsInner,
        caller_id: &str,
        target: PostTarget,
        body: String,
        mode: PostMode,
        recipients: Recipients<'_>,
    ) -> Result<SendResult, String> {
        if body.trim().is_empty() {
            return Err("Message body cannot be empty.".into());
        }
        let (ch, next_num) = match &target {
            PostTarget::Existing(id) => (&inner.channels[id], inner.next_channel_num),
            PostTarget::New(ch) => (ch.as_ref(), inner.next_channel_num + 1),
        };
        ch.ensure_open(Some(caller_id))?;
        // Stage metadata, never clone the transcript or mutate live inboxes
        // until the channel, message and every addressed notice have committed.
        let mut row = ch.to_row();
        let origin = inner.visit_origin(caller_id, ch, recipients);
        if !row.members.contains(caller_id) && origin.is_none() {
            if matches!(mode, PostMode::Peer)
                || inner.managed.contains_key(caller_id)
                || recipients.get(caller_id).is_some()
            {
                return Err("Join this room before sending a message.".into());
            }
            row.members.insert(caller_id.into());
        }
        row.next_seq += 1;
        row.updated_at = now_ms();
        let seq = row.next_seq;
        let sender = inner.peers.get(caller_id);
        let message = ChannelMessage {
            origin,
            history: None,
            reply_position: match mode {
                PostMode::Peer => None,
                PostMode::Client(position) => position,
                PostMode::Progress(position) => Some(position),
            },
            seq,
            channel_id: row.id.clone(),
            from: caller_id.into(),
            from_handle: sender.map_or_else(|| caller_id.into(), |p| p.handle.clone()),
            body,
            timestamp_ms: row.updated_at,
        };
        let notice = build_notice(
            ch,
            &message,
            sender.map_or_else(|| infer_harness(caller_id), |p| p.harness),
        );
        let mut deliveries = Vec::new();
        let mut pending = Vec::new();
        let durable = self.store.as_ref().is_some_and(|s| s.is_persistent());
        // Skip planning altogether for progress, including unmanaged pushes and waiters.
        if !matches!(mode, PostMode::Progress(_)) {
            for id in row.members.iter().filter(|id| *id != caller_id) {
                let (report, turn) = inner.plan_delivery(ch, id, &message, recipients, durable);
                if let Some(turn) = turn {
                    pending.push((
                        turn.key(Some(&ch.id), id),
                        Pending::new(turn, inner.last_order + 1),
                    ));
                }
                if report.delivery == DeliveryOutcome::Unmanaged(UnmanagedDelivery::Pushed) {
                    row.notified_cursors.insert(id.clone(), seq);
                }
                deliveries.push(report);
            }
        }
        if let Some(store) = &self.store {
            // Both the source body and its eventual retry prompt must fit
            // without the display-oriented truncation applied to ordinary logs.
            if !pending.is_empty()
                && message.body.len().saturating_add(match ch.kind {
                    ChannelKind::Direct => coordination::direct_header(&message).len(),
                    ChannelKind::Room => coordination::room_header(&message).len(),
                }) > store.max_blob_bytes
            {
                return Err(format!(
                    "{:?} message exceeds lossless storage limit",
                    ch.kind
                ));
            }
            let mut ops = vec![
                StoreOp::SetNextChannelNum(next_num),
                StoreOp::UpsertChannel(row.clone()),
                StoreOp::InsertMessage {
                    channel_id: row.id.clone(),
                    message: message.clone(),
                },
            ];
            ops.extend(pending.iter().map(|(key, p)| p.put(key)));
            store.commit(StoreOp::Atomic(ops))?;
        }
        let channel_id = target.install(inner);
        let ch = inner.channels.get_mut(&channel_id).unwrap();
        ch.members = row.members;
        ch.notified_cursors = row.notified_cursors;
        ch.updated_at = row.updated_at;
        ch.next_seq = seq;
        ch.messages.push(message.clone());
        if !pending.is_empty() {
            ch.pending.extend(pending);
            inner.last_order += 1;
            self.coordination_ready.notify_one();
        }
        for report in &deliveries {
            tracing::debug!(channel = %channel_id, seq, recipient = %report.peer, disposition = ?report.delivery, "post routed");
            if report.status == DeliveryStatus::Pushed {
                let _ = self.event_tx.send((
                    report.peer.clone(),
                    DaemonEvent::ChannelMessage {
                        notice: notice.clone(),
                    },
                ));
            }
            let _ = self.wait_tx.send((report.peer.clone(), channel_id.clone()));
        }
        let _ = self
            .channel_updates_tx
            .send((channel_id.clone(), Some(message.clone())));
        Ok(SendResult {
            channel_id,
            message,
            deliveries,
        })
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
        repl_route: inner.repl_routes.route(kind, None),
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
        ephemeral: false,
        created_at: ts,
        updated_at: ts,
        members,
        group: None,
        hub: false,
        workspaces_rev: 0,
        workspaces: Vec::new(),
        workbench_skills: WorkbenchSkills::default(),
        prompts: None,
        read_cursors: HashMap::new(),
        notified_cursors: HashMap::new(),
        messages: Vec::new(),
        next_seq: 0,
        unavailable_bodies: BTreeSet::new(),
        last_reply_ordinal: 0,
        env: env::RoomEnv::default(),
        pending: HashMap::new(),
        claimed_watches: HashMap::new(),
    }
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
                incarnation: Arc::new(()),
                transport: HashMap::new(),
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
// A detached driver may have no transport record. An exact durable id is
// still addressable for a DM, but never turn detached handles into aliases or
// bypass private home visibility (including after membership was revoked).
fn resolve_direct_locked(
    inner: &CommsInner,
    caller_id: &str,
    target: &str,
    now: u64,
    stale_after_ms: u64,
    recipients: Recipients<'_>,
) -> Result<String, String> {
    let id = target.trim().trim_start_matches('@');
    if !inner.peers.contains_key(id) {
        if let Some((session, _)) = recipients.get(id) {
            let visible = session.channel_id.as_ref().is_none_or(|room| {
                inner
                    .channels
                    .get(room)
                    .is_some_and(|ch| ch.can_access(Some(caller_id)))
            });
            if visible && inner.peer_view(Some(caller_id), id) != PeerView::Hidden {
                return Ok(id.to_owned());
            }
        }
    }
    resolve_peer_locked(inner, caller_id, target, now, stale_after_ms)
}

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
) -> Result<Vec<(String, String)>, String> {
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
    let stale: Vec<_> = holders
        .into_iter()
        .map(|p| (p.id.clone(), p.handle.clone()))
        .collect();
    for (id, _) in &stale {
        inner.peers.get_mut(id).unwrap().handle = format!("{handle}-stale");
    }
    Ok(stale)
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
    // delegate their own private room access.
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

fn normalize_group(raw: &str) -> Result<String, String> {
    let name = raw.trim();
    if name.is_empty()
        || name.starts_with('#')
        || raw.chars().any(char::is_control)
        || name.chars().count() > 48
    {
        return Err(
            "Group must be 1–48 characters, without control characters or a leading #.".into(),
        );
    }
    Ok(name.to_owned())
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
        origin: msg.origin.clone(),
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

enum EnvChannel<'a> {
    Resolve(Option<&'a str>),
    PublicOnly(Option<&'a str>),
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
                "You belong to multiple open rooms ({}); pass `channel` to choose one.",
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
        Err("Not a member of any open room; join a room or pass `channel`.".into())
    }

    pub fn room_env_set(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        opts: env::RoomSetOpts,
    ) -> Result<(String, RoomBinding, RoomEnvChange), String> {
        self.try_room_env_set(caller_id, channel, opts)
            .map_err(Into::into)
    }

    fn try_room_env_set(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        opts: env::RoomSetOpts,
    ) -> Result<(String, RoomBinding, RoomEnvChange), env::SetError> {
        let mut inner = self.inner.lock().unwrap();
        let (ch, binding, change) =
            self.room_env_set_locked(&mut inner, Some(caller_id), channel, opts)?;
        Ok((ch.id.clone(), binding, change))
    }

    /// Capture exactly the committed state, before another writer can advance the binding.
    pub(crate) fn room_env_set_snapshot(
        &self,
        session_id: Option<&str>,
        channel: &str,
        opts: env::RoomSetOpts,
    ) -> Result<RoomEnvSnapshot, String> {
        let mut inner = self.inner.lock().unwrap();
        let (ch, _, _) = self.room_env_set_locked(&mut inner, session_id, Some(channel), opts)?;
        Ok(ch.env.snapshot(&ch.id, ch.name.clone()))
    }

    fn room_env_set_locked<'a>(
        &self,
        inner: &'a mut CommsInner,
        session_id: Option<&str>,
        channel: Option<&str>,
        opts: env::RoomSetOpts,
    ) -> Result<(&'a ChannelRecord, RoomBinding, RoomEnvChange), env::SetError> {
        let caller_id = session_id.unwrap_or("human");
        let ch_id = Self::resolve_env_channel_locked(inner, caller_id, channel)?;
        let handle = inner.peers.get(caller_id).map_or(caller_id, |p| &p.handle);
        let ch = inner
            .channels
            .get(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        ch.ensure_access(Some(caller_id))?;
        // An unscoped daemon write is attributed to 'human', but its snapshot
        // still requires unscoped read access (never allowed for direct threads).
        if session_id.is_none() {
            ch.ensure_access(None)?;
        }
        if ch.closed {
            return Err(format!("Channel '{}' is closed.", ch.display_label()).into());
        }
        let mut env = ch.env.clone();
        let (binding, change) = env.try_set(caller_id, handle, opts, now_ms())?;
        self.publish_env_changes(
            inner,
            &ch_id,
            env,
            std::slice::from_ref(&change),
            Some(&binding),
        )?;
        Ok((&inner.channels[&ch_id], binding, change))
    }

    // Stage the entire mutation (including retirement of multiple bindings) until
    // SQLite accepts both the disarm and the durable replacement for each edge.
    fn publish_env_changes(
        &self,
        inner: &mut CommsInner,
        room: &str,
        mut env: env::RoomEnv,
        changes: &[RoomEnvChange],
        binding: Option<&RoomBinding>,
    ) -> Result<(), String> {
        let ch = &inner.channels[room];
        let eligible = |sid: &str| {
            ch.is_open_room()
                && ch.archived_at.is_none()
                && ch.can_access(Some(sid))
                && inner
                    .managed
                    .get(sid)
                    .is_none_or(|home| inner.active_home(sid, home.as_deref()))
        };
        let mut ops = Vec::new();
        let mut pending = HashMap::<NoticeKey, Pending>::new();
        let mut tails = HashMap::<String, NoticeKey>::new();
        let mut retired = Vec::<NoticeKey>::new();
        let mut last_order = inner.last_order;
        let mut events = Vec::new();
        for change in changes {
            let channel_id = ch.id.clone();
            let env_rev = change.rev;
            ops.push(match binding {
                Some(binding) => StoreOp::UpsertRoomBinding {
                    channel_id,
                    env_rev,
                    binding: binding.clone(),
                    change: change.clone(),
                },
                None => StoreOp::DeleteRoomBinding {
                    channel_id,
                    env_rev,
                    key: change.key.clone(),
                    change: change.clone(),
                },
            });
            for hit in env.evaluate_watches(change, binding, eligible) {
                if hit.once && !inner.managed.contains_key(&hit.watcher_session_id) {
                    ops.push(StoreOp::DeleteRoomWatch {
                        channel_id: ch.id.clone(),
                        watch_id: hit.watch_id.clone(),
                    });
                }
                if inner.managed.contains_key(&hit.watcher_session_id) {
                    if hit.once {
                        ops.push(StoreOp::DisarmWatch(NoticeKey {
                            room: Some(ch.id.clone()),
                            recipient: hit.watcher_session_id.clone(),
                            cause: hit.watch_id.clone(),
                        }));
                    }
                    // Later changes in a retirement batch see the staged tail,
                    // including its updated count, before consulting the inbox.
                    let recipient = &hit.watcher_session_id;
                    // The child published past any silent ending still owed to
                    // this watcher: the watch becomes the one actionable handoff.
                    let stale = ch.idle_handoffs(&change.by_session_id, Some(recipient));
                    let handoff = !stale.is_empty();
                    for key in stale {
                        if !retired.contains(&key) {
                            ops.push(ch.pending[&key].delete(&key));
                            retired.push(key);
                        }
                    }
                    let tail = tails
                        .get(recipient)
                        .map(|k| (k, &pending[k]))
                        .or_else(|| inner.pending_tail(recipient));
                    let previous = tail.and_then(|(key, p)| match &p.notice {
                        Coordination::Watch {
                            watch_id,
                            count,
                            handoff: false,
                            ..
                        } if key.room.as_deref() == Some(room) && *watch_id == hit.watch_id => {
                            Some((key.clone(), p.order, *count))
                        }
                        _ => None,
                    });
                    let notice = Coordination::Watch {
                        watch_id: hit.watch_id.clone(),
                        change: Box::new(change.clone()),
                        note: hit.note.clone(),
                        count: previous.as_ref().map_or(1, |(_, _, n)| n.saturating_add(1)),
                        snapshot: binding.and_then(coordination::status_snapshot),
                        handoff,
                    };
                    let (key, order) = match previous {
                        Some((key, order, _)) => (key, order),
                        None => {
                            last_order += 1;
                            (notice.key(Some(room), recipient), last_order)
                        }
                    };
                    tails.insert(recipient.clone(), key.clone());
                    pending.insert(key, Pending::new(notice, order));
                }
                events.push((
                    hit.watcher_session_id,
                    DaemonEvent::RoomWatchTriggered {
                        channel_id: ch.id.clone(),
                        channel_name: ch.name.clone(),
                        watch_id: hit.watch_id,
                        change: Box::new(change.clone()),
                        note: hit.note,
                    },
                ));
            }
        }
        if let Some(store) = &self.store {
            ops.extend(pending.iter().map(|(k, p)| p.put(k)));
            store.commit(StoreOp::Atomic(ops))?;
        }
        let ch = inner.channels.get_mut(room).unwrap();
        ch.env = env;
        if let Some(ts) = changes.iter().map(|c| c.timestamp_ms).max() {
            ch.updated_at = ch.updated_at.max(ts);
        }
        ch.claimed_watches
            .retain(|(key, _), _| !changes.iter().any(|c| c.key == *key));
        ch.pending.retain(|k, _| !retired.contains(k));
        if !pending.is_empty() {
            inner.last_order = last_order;
            ch.pending.extend(pending);
            self.coordination_ready.notify_one();
        }
        for change in changes {
            let ev = DaemonEvent::RoomEnvUpdated {
                channel_id: ch.id.clone(),
                channel_name: ch.name.clone(),
                rev: change.rev,
                change: Box::new(change.clone()),
                binding: binding.cloned().map(Box::new),
            };
            let _ = self.env_updates_tx.send((ch.id.clone(), ev));
        }
        for event in events {
            let _ = self.event_tx.send(event);
        }
        Ok(())
    }

    pub fn room_env_get(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        key: &str,
        active: &str,
    ) -> Result<(String, env::RoomGetOutcome), String> {
        self.read_room_env(caller_id, EnvChannel::Resolve(channel), key, active)
    }

    fn read_room_env(
        &self,
        caller_id: &str,
        channel: EnvChannel<'_>,
        key: &str,
        active: &str,
    ) -> Result<(String, env::RoomGetOutcome), String> {
        let mut inner = self.inner.lock().unwrap();
        let handle = inner
            .peers
            .get(caller_id)
            .map_or_else(|| caller_id.to_owned(), |p| p.handle.clone());
        let ch = match channel {
            EnvChannel::Resolve(channel) => {
                let id = Self::resolve_env_channel_locked(&inner, caller_id, channel)?;
                let ch = inner
                    .channels
                    .get_mut(&id)
                    .ok_or_else(|| format!("Unknown channel '{id}'."))?;
                ch.ensure_access(Some(caller_id))?;
                ch
            }
            // Validate the exact listed room and read it under the same lock.
            // Refusal is never a missing binding, even with a default.
            EnvChannel::PublicOnly(id) => id
                .and_then(|id| inner.channels.get_mut(id))
                .filter(|ch| {
                    ch.is_open_room()
                        && ch.archived_at.is_none()
                        && ch.visibility == ChannelVisibility::Public
                        && ch.can_access(Some(caller_id))
                })
                .ok_or("Expected the exact ID of an accessible, open, unarchived public room.")?,
        };
        let outcome = ch.env.get(caller_id, &handle, key, active)?;
        Ok((ch.id.clone(), outcome))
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
        let peers = &inner.peers;
        let ch = inner
            .channels
            .get(&ch_id)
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
        let mut env = ch.env.clone();
        let change = env.delete(caller_id, handle, key, scope, owner_active, now)?;

        self.publish_env_changes(&mut inner, &ch_id, env, std::slice::from_ref(&change), None)?;
        Ok((ch_id, change))
    }

    pub(crate) fn retire_room_bindings(&self, channel_id: &str, session_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        // Retirement also runs after a channel has been reset or deleted.
        if let Some(ch) = inner.channels.get(channel_id) {
            let mut env = ch.env.clone();
            let changes = env.retire(session_id, now_ms());
            if !changes.is_empty()
                && self
                    .publish_env_changes(&mut inner, channel_id, env, &changes, None)
                    .is_err()
            {
                eprintln!("cant: failed to retire room bindings");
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
        let source = &inner.channels[&ch_id];
        source.ensure_access(Some(caller_id))?;
        if !source.is_open_room() || source.archived_at.is_some() {
            tracing::debug!(channel = %ch_id, watcher = caller_id, reason = "not an active room", "watch rejected");
            return Err("Watches require an open, unarchived room".into());
        }
        if let Some(Some(home)) = inner.managed.get(caller_id) {
            if !inner
                .channels
                .get(home)
                .is_some_and(|ch| ch.active_member(caller_id))
            {
                return Err("Session home room is no longer available".into());
            }
        }
        let handle = inner
            .peers
            .get(caller_id)
            .map(|p| p.handle.clone())
            .unwrap_or_else(|| caller_id.to_string());
        let ch = inner
            .channels
            .get_mut(&ch_id)
            .ok_or_else(|| format!("Unknown channel '{ch_id}'."))?;
        let mut env = ch.env.clone();
        let watch = env.add_watch(caller_id, &handle, pattern, filter, once, note)?;
        let next_watch_seq = env.next_watch_seq();
        if let Some(ref store) = self.store {
            let pattern_json = serde_json::to_string(&watch.pattern).map_err(|e| e.to_string())?;
            let filter_json = serde_json::to_string(&watch.filter).map_err(|e| e.to_string())?;
            store.commit(StoreOp::UpsertRoomWatch {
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
            })?;
        }
        ch.env = env;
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
        let id = watch_id.trim();
        let matches = |w: &str| id == "*" || id == w;
        let mut ids = BTreeSet::new();
        let mut ops = Vec::new();
        for w in ch
            .env
            .list_watches()
            .into_iter()
            .filter(|w| w.watcher_session_id == caller_id && matches(&w.id))
        {
            ids.insert(w.id.clone());
            ops.push(StoreOp::DeleteRoomWatch {
                channel_id: ch_id.clone(),
                watch_id: w.id,
            });
        }
        let mut revoked = Vec::new();
        for (key, p) in &ch.pending {
            let Coordination::Watch { watch_id, .. } = &p.notice else {
                continue;
            };
            if key.recipient == caller_id && matches(watch_id) {
                ids.insert(watch_id.clone());
                ops.push(StoreOp::DeleteNotice(key.clone(), p.notice.revision()));
                revoked.push(key.clone());
            }
        }
        if ids.is_empty() {
            return Ok((ch_id, ch.env.remove_watch(caller_id, id)?));
        }
        if let Some(store) = &self.store {
            store.commit(StoreOp::Atomic(ops))?;
        }
        for w in &ids {
            let _ = ch.env.remove_watch(caller_id, w);
        }
        for key in revoked {
            ch.pending.remove(&key);
        }
        self.coordination_ready.notify_one();
        Ok((ch_id, ids.len()))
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

    pub(crate) fn take_janet_suffix(
        &self,
        guard: &crate::store::checkpoints::ScopeGuard,
        jobs: &crate::jobs::JobManager,
    ) -> [Option<String>; 2] {
        // Reset commits (and revokes the epoch) under this same room lock.
        // Never release it between draining an inbox and retiring its wake.
        let mut inner = self.inner.lock().unwrap();
        if guard.is_revoked() {
            return [None, None];
        }
        let env = Self::take_env_delta_locked(&mut inner, guard.sid());
        let notices = guard.scope().owner.as_deref().and_then(|owner| {
            let batch = jobs.drain_janet_inbox(owner, guard);
            if batch.is_empty() {
                return None;
            }
            if let Err(err) = self.retire_job_wake_locked(&mut inner, owner, jobs) {
                tracing::warn!(%err, "could not retire consumed job wake");
            }
            Some(batch)
        });
        drop(inner);
        [
            env,
            notices.map(|batch| crate::jobs::format_completions(&batch)),
        ]
    }

    pub fn take_env_delta_for_session(&self, session_id: &str) -> Option<String> {
        Self::take_env_delta_locked(&mut self.inner.lock().unwrap(), session_id)
    }

    fn take_env_delta_locked(inner: &mut CommsInner, session_id: &str) -> Option<String> {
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
