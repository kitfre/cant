//! Durable interactive agent protocol sessions (`sessions/*` and daemon `Session*` RPC).

pub mod agy_acp;
pub mod capabilities;
pub mod catalog;
pub mod codex_app;
mod compute;
mod documents;
pub mod driver;
mod import;
pub mod pi_rpc;
mod previews;
pub(crate) mod reply_routes;
pub mod skills;
pub(crate) mod sources;
#[cfg(all(test, unix))]
pub(crate) mod tests;

use self::agy_acp::AgyLaunchConfig;
use self::catalog::{ModelCatalogCache, ModelCheck};
pub(crate) use self::documents::DocumentCaller;
use self::driver::{
    enrich_error, is_thought_activity, DriverSessionHandle, InteractiveBackend,
    InteractiveLaunchConfig, InteractiveSpawnEnv, SessionEvent, SetModelError,
};
use crate::comms::{ChannelUpdate, CommsHub, HandleScope, PushGuard, SessionAdmission};
use crate::pool::runtime::{redact, PoolRuntime};
use crate::store::{SessionRow, StateStore, StoreOp};
use cant_protocol::daemon::{
    AgentRole, CatalogModel, ChannelNotice, ChannelSummary, DaemonEvent, HarnessKind, ModelOption,
    ModelSwitchMode, PermissionRequest, ResumeMode, SessionActivityRecord, SessionStatus,
    SessionSummary, SessionTurn, TurnMetrics,
};
use serde_json::Value;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_SESSION_TURNS: usize = 500;

#[derive(Debug, Clone, Default)]
pub struct StartSessionOpts {
    pub workbench_skills: Option<Vec<String>>,
    pub driver: String,
    pub cwd: String,
    pub model: Option<String>,
    pub channel: Option<String>,
    pub handle: Option<String>,
    pub parent_session_id: Option<String>,
    pub system_prompt: Option<String>,
    pub role: AgentRole,
}

/// Only room turns may stream or automatically post into the bound room.
/// Coordination still runs tools, asks for permission and records history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnAudience {
    Room,
    Coordination,
}

impl TurnAudience {
    fn from_sender(sessions: &SessionsInner, sender: &str) -> Self {
        if sessions.sessions.contains_key(sender) {
            Self::Coordination
        } else {
            Self::Room
        }
    }

    fn instruction(self, room: &str) -> String {
        match self {
            Self::Room => format!("[room reply · {room}] Your answer posts automatically. Do not send it twice."),
            Self::Coordination => format!(
                "[coordination · {room}] Your answer stays in session history, not chat. No routine acknowledgment. \
                 If the human needs a result, decision, material disagreement or failure, deliberately send a concise message with (channels/send \"{room}\" \"...\")."
            ),
        }
    }
}

enum RemovalCaller<'a> {
    LocalAdmin,
    Capability(&'a str),
}

pub(crate) enum CleanupAuthority {
    Member,
    Steward,
    Operator,
}

impl CleanupAuthority {
    pub(crate) fn resolve(
        id: &str,
        session: Option<&SessionSummary>,
        harness: Option<HarnessKind>,
        member_of: Option<&str>,
    ) -> Self {
        match session {
            Some(s)
                if s.role == AgentRole::Steward
                    && s.status != SessionStatus::Stopped
                    && member_of.is_some_and(|room| s.channel_id.as_deref() == Some(room)) =>
            {
                Self::Steward
            }
            // Peer records may outlive a managed session or be recreated by peers/me.
            None if !id.starts_with("sess_")
                && (harness == Some(HarnessKind::Cli)
                    || (id.starts_with("kea-") && id == previews::local_kea_id())) =>
            {
                Self::Operator
            }
            _ => Self::Member,
        }
    }
}

enum SessionCommand {
    Prompt {
        source_seq: Option<u64>,
        prompt: String,
        audience: TurnAudience,
    },
    SetModel {
        driver: Option<String>,
        model: String,
        reply: oneshot::Sender<Result<(SessionSummary, ModelSwitchMode), String>>,
    },
}

struct PendingPermission {
    request: PermissionRequest,
    rpc_id: Value,
}

struct ParentStewardTarget {
    parent_session_id: String,
    parent_handle: Option<String>,
    cmd_tx: mpsc::Sender<SessionCommand>,
}

enum SessionRuntime {
    Detached,
    Live {
        cmd_tx: mpsc::Sender<SessionCommand>,
        perm_reply_tx: mpsc::UnboundedSender<(Value, Option<String>)>,
        cancel_tx: mpsc::UnboundedSender<()>,
        stop: CancellationToken,
    },
}

struct SessionEntry {
    imported_through: Option<u64>,
    summary: SessionSummary,
    turns: Vec<SessionTurn>,
    next_turn_seq: u64,
    system_prompt: Option<String>,
    driver_handle_json: Option<String>,
    in_flight_turn_seq: Option<u64>,
    interrupted: Option<(u64, TurnAudience)>,
    resume_mode: Option<String>,
    created_at: u64,
    runtime_gen: u64,
    runtime: SessionRuntime,
    pending_permissions: HashMap<String, PendingPermission>,
}

impl SessionEntry {
    fn to_store_row(&self, daemon_epoch_id: Option<String>) -> SessionRow {
        SessionRow {
            summary: self.summary.clone(),
            daemon_epoch_id,
            driver_handle_json: self.driver_handle_json.clone(),
            in_flight_turn_seq: self.in_flight_turn_seq,
            interrupted_turn_seq: self.interrupted.map(|(seq, _)| seq),
            resume_mode: self.resume_mode.clone(),
            system_prompt: self.system_prompt.clone(),
            next_turn_seq: self.next_turn_seq,
            created_at: self.created_at,
            updated_at: now_ms(),
        }
    }
}

#[derive(Default)]
struct SessionsInner {
    sessions: HashMap<String, SessionEntry>,
    previews: previews::Previews,
    order: Vec<String>,
}

impl SessionsInner {
    fn bound_stewards(&self, channel_id: &str) -> usize {
        self.sessions
            .values()
            .filter(|entry| {
                entry.summary.channel_id.as_deref() == Some(channel_id)
                    && entry.summary.role == AgentRole::Steward
                    && entry.summary.status != SessionStatus::Stopped
            })
            .count()
    }
}

type SessionBootHook = Arc<dyn Fn(&SessionSummary) + Send + Sync>;

struct RuntimeExit {
    sessions: Arc<SessionManager>,
    id: String,
    generation: u64,
    _writer: crate::pool::runtime::Writer,
}
impl Drop for RuntimeExit {
    fn drop(&mut self) {
        let mut inner = self
            .sessions
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = inner
            .sessions
            .get_mut(&self.id)
            .filter(|e| e.runtime_gen == self.generation)
        else {
            return;
        };
        // Normal completion has already detached. A panic/aborted task must
        // revoke admission just as atomically, before any re-wake can race it.
        if let SessionRuntime::Live { stop, .. } = &entry.runtime {
            stop.cancel();
            entry.runtime = SessionRuntime::Detached;
            entry.summary.status = SessionStatus::Error;
            entry.summary.last_error = Some("Session supervisor exited unexpectedly".into());
        }
        self.sessions.pool.close_session(&self.id);
    }
}

pub struct SessionManager {
    pool: Arc<PoolRuntime>,
    pub(crate) reply_routes: reply_routes::Routes,
    imports: import::Imports,
    wake_lock: Mutex<()>,
    comms: Arc<CommsHub>,
    store: Option<Arc<StateStore>>,
    launch: InteractiveLaunchConfig,
    event_tx: broadcast::Sender<(String, DaemonEvent)>,
    router_started: AtomicBool,
    shutting_down: AtomicBool,
    on_session_boot: OnceLock<SessionBootHook>,
    catalog: ModelCatalogCache,
    inner: Mutex<SessionsInner>,
}

impl SessionManager {
    pub fn new(comms: Arc<CommsHub>) -> Self {
        Self::with_launch_config(comms, InteractiveLaunchConfig::default())
    }

    pub fn with_agy_launch(comms: Arc<CommsHub>, agy_launch: AgyLaunchConfig) -> Self {
        Self::with_launch_config(
            comms,
            InteractiveLaunchConfig {
                agy: agy_launch,
                ..Default::default()
            },
        )
    }

    pub fn with_launch_config(comms: Arc<CommsHub>, launch: InteractiveLaunchConfig) -> Self {
        Self::build(comms, launch, None)
    }

    pub fn with_store(
        comms: Arc<CommsHub>,
        launch: InteractiveLaunchConfig,
        store: Arc<StateStore>,
    ) -> Self {
        Self::build(comms, launch, Some(store))
    }

    fn build(
        comms: Arc<CommsHub>,
        launch: InteractiveLaunchConfig,
        store: Option<Arc<StateStore>>,
    ) -> Self {
        let mut sessions_inner = SessionsInner::default();
        if let Some(ref st) = store {
            if let Err(e) = st.reconcile_previous_epoch() {
                eprintln!("cant session epoch reconcile error: {e}");
            }
            match st.load_sessions_snapshot() {
                Ok(snap) => {
                    for ps in snap.sessions {
                        let sid = ps.row.summary.id.clone();
                        if let Err(e) = comms.restore_session_peer(&ps.row.summary) {
                            eprintln!("cant session membership restore error for {sid}: {e}");
                        }
                        let mut turns = ps.turns;
                        if turns.len() > MAX_SESSION_TURNS {
                            let excess = turns.len() - MAX_SESSION_TURNS;
                            turns.drain(0..excess);
                        }
                        sessions_inner.order.push(sid.clone());
                        sessions_inner.sessions.insert(
                            sid,
                            SessionEntry {
                                imported_through: ps.imported_through,
                                summary: ps.row.summary,
                                turns,
                                next_turn_seq: ps.row.next_turn_seq,
                                system_prompt: ps.row.system_prompt,
                                driver_handle_json: ps.row.driver_handle_json,
                                in_flight_turn_seq: ps.row.in_flight_turn_seq,
                                interrupted: ps
                                    .row
                                    .interrupted_turn_seq
                                    .map(|seq| (seq, ps.interrupted_audience)),
                                resume_mode: ps.row.resume_mode,
                                created_at: ps.row.created_at,
                                runtime_gen: 0,
                                runtime: SessionRuntime::Detached,
                                pending_permissions: HashMap::new(),
                            },
                        );
                    }
                }
                Err(e) => eprintln!("cant sessions hydrate error: {e}"),
            }
        }
        let (event_tx, _) = broadcast::channel(512);
        Self {
            pool: Default::default(),
            imports: import::Imports::default(),
            reply_routes: Default::default(),
            wake_lock: Mutex::new(()),
            comms,
            store,
            launch,
            event_tx,
            router_started: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            on_session_boot: OnceLock::new(),
            catalog: ModelCatalogCache::new(),
            inner: Mutex::new(sessions_inner),
        }
    }

    /// Return the channel bound to `session_id`, or inherited from its ancestor session
    /// so headless child workers can access the parent room's `room/*` environment.
    pub fn room_channel_for_session(&self, session_id: &str) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(session_id)?;
        if let Some(ref ch) = entry.summary.channel_id {
            return Some(ch.clone());
        }
        let mut cur = entry.summary.parent_session_id.as_deref();
        for _ in 0..8 {
            let pid = cur?;
            let parent = inner.sessions.get(pid)?;
            if let Some(ref ch) = parent.summary.channel_id {
                return (!self.comms.is_private_room(ch)).then(|| ch.clone());
            }
            cur = parent.summary.parent_session_id.as_deref();
        }
        None
    }

    pub fn set_on_session_boot(&self, hook: SessionBootHook) {
        let _ = self.on_session_boot.set(hook);
    }

    /// Return the merged cross-harness model catalog (`agy`, `pi`, `codex`).
    pub async fn list_models(&self, refresh: bool) -> Vec<CatalogModel> {
        let agy_models: Vec<ModelOption> = {
            let inner = self.inner.lock().unwrap();
            let mut seen = HashSet::new();
            let mut models = Vec::new();
            for sid in inner.order.iter().rev() {
                let Some(entry) = inner.sessions.get(sid) else {
                    continue;
                };
                if !entry.summary.driver.eq_ignore_ascii_case("agy") {
                    continue;
                }
                for opt in &entry.summary.available_models {
                    if seen.insert(opt.id.to_ascii_lowercase()) {
                        models.push(opt.clone());
                    }
                }
            }
            models
        };
        self.catalog.list_models(agy_models, refresh).await
    }

    fn fire_session_boot(&self, summary: &SessionSummary) {
        if let Some(hook) = self.on_session_boot.get() {
            hook(summary);
        }
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<(String, DaemonEvent)> {
        self.event_tx.subscribe()
    }

    fn emit(&self, session_id: &str, event: DaemonEvent) {
        let _ = self.event_tx.send((session_id.to_string(), event));
    }

    pub fn start_channel_router(self: &Arc<Self>) {
        self.ensure_channel_router();
    }

    fn ensure_channel_router(self: &Arc<Self>) {
        if self
            .router_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let mut rx = self.comms.subscribe_events();
        let mut ch_rx = self.comms.subscribe_channel_updates();
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    ev = rx.recv() => match ev {
                        Ok((recipient_sid, DaemonEvent::ChannelMessage { notice })) => {
                            let Some(mgr) = weak.upgrade() else {
                                break;
                            };
                            mgr.route_channel_notice(&recipient_sid, notice);
                        }
                        Ok((
                            recipient_sid,
                            DaemonEvent::RoomWatchTriggered {
                                channel_id,
                                channel_name,
                                watch_id,
                                change,
                                note,
                            },
                        )) => {
                            let Some(mgr) = weak.upgrade() else {
                                break;
                            };
                            mgr.route_room_watch(
                                &recipient_sid,
                                &channel_id,
                                channel_name.as_deref(),
                                &watch_id,
                                &change,
                                note.as_deref(),
                            );
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    },
                    upd = ch_rx.recv() => match upd {
                        Ok((channel_id, Some(message))) => {
                            let Some(mgr) = weak.upgrade() else {
                                break;
                            };
                            mgr.wake_addressed_hibernated(&channel_id, &message);
                        }
                        Ok(_) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        });
    }

    /// Lazily wake any `Hibernated` (or explicitly `@mentioned` `Interrupted`) room agent when a
    /// message is posted to its bound channel, and enqueue the message for delivery.
    fn wake_addressed_hibernated(
        self: &Arc<Self>,
        channel_id: &str,
        msg: &cant_protocol::daemon::ChannelMessage,
    ) {
        let (targets, audience) = {
            let inner = self.inner.lock().unwrap();
            let bound_active_count = inner
                .sessions
                .values()
                .filter(|s| {
                    s.summary.channel_id.as_deref() == Some(channel_id)
                        && !matches!(
                            s.summary.status,
                            SessionStatus::Stopped | SessionStatus::Error
                        )
                })
                .count();
            let any_peer_mentioned = inner.sessions.values().any(|s| {
                s.summary.channel_id.as_deref() == Some(channel_id)
                    && !matches!(
                        s.summary.status,
                        SessionStatus::Stopped | SessionStatus::Error
                    )
                    && s.summary
                        .handle
                        .as_deref()
                        .is_some_and(|h| mentions_handle(&msg.body, h))
            });
            let audience = TurnAudience::from_sender(&inner, &msg.from);
            let from_is_session = audience == TurnAudience::Coordination;

            let targets = inner
                .sessions
                .values()
                .filter(|entry| {
                    matches!(entry.runtime, SessionRuntime::Detached)
                        && entry.summary.channel_id.as_deref() == Some(channel_id)
                        && entry.summary.id != msg.from
                        && entry.imported_through.is_none_or(|last| msg.seq > last)
                        && matches!(
                            entry.summary.status,
                            SessionStatus::Hibernated | SessionStatus::Interrupted
                        )
                })
                .filter(|entry| {
                    let explicitly_mentioned = entry
                        .summary
                        .handle
                        .as_deref()
                        .is_some_and(|h| mentions_handle(&msg.body, h));
                    if entry.summary.status == SessionStatus::Interrupted {
                        // Never blindly auto-wake an interrupted agent unless explicitly addressed
                        // or it is the sole room agent receiving a fresh human prompt.
                        explicitly_mentioned || (!from_is_session && bound_active_count <= 1)
                    } else if bound_active_count <= 1 {
                        true
                    } else if any_peer_mentioned {
                        explicitly_mentioned
                    } else if !from_is_session {
                        entry.summary.role == AgentRole::Steward
                    } else {
                        false
                    }
                })
                .map(|entry| entry.summary.id.clone())
                .collect::<Vec<_>>();
            (targets, audience)
        };

        for sid in targets {
            if !self.comms.can_access_channel(Some(&sid), channel_id) {
                continue;
            }
            match self.wake_session(&sid, false) {
                Ok(_) => {
                    let prompt = match self.comms.take_env_delta_for_channel(&sid, channel_id) {
                        Some(delta) => format!("{delta}\n\n[{}]: {}", msg.from_handle, msg.body),
                        None => format!("[{}]: {}", msg.from_handle, msg.body),
                    };
                    let cmd_tx = {
                        let inner = self.inner.lock().unwrap();
                        inner.sessions.get(&sid).and_then(|e| match &e.runtime {
                            SessionRuntime::Live { cmd_tx, .. } => Some(cmd_tx.clone()),
                            SessionRuntime::Detached => None,
                        })
                    };
                    if let Some(tx) = cmd_tx {
                        let _ = tx.try_send(SessionCommand::Prompt {
                            prompt,
                            audience,
                            source_seq: Some(msg.seq),
                        });
                    }
                }
                Err(err) => {
                    let updated = {
                        let mut inner = self.inner.lock().unwrap();
                        inner.sessions.get_mut(&sid).map(|entry| {
                            entry.summary.last_error = Some(redact(err));
                            if let Some(ref store) = self.store {
                                let epoch = Some(store.daemon_epoch_id().to_string());
                                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
                            }
                            entry.summary.clone()
                        })
                    };
                    if let Some(session) = updated {
                        self.emit(&sid, DaemonEvent::SessionUpdated { session });
                    }
                }
            }
        }
    }

    fn route_channel_notice(&self, recipient_sid: &str, notice: ChannelNotice) {
        if !self
            .comms
            .can_access_channel(Some(recipient_sid), &notice.channel_id)
        {
            return;
        }
        let (cmd_tx, audience) = {
            let inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get(recipient_sid) else {
                return;
            };
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            ) {
                return;
            }
            if entry.summary.channel_id.as_deref() != Some(notice.channel_id.as_str()) {
                return;
            }
            if notice.from == recipient_sid {
                return;
            }
            let bound_active_count = inner
                .sessions
                .values()
                .filter(|s| {
                    s.summary.channel_id.as_deref() == Some(notice.channel_id.as_str())
                        && !matches!(
                            s.summary.status,
                            SessionStatus::Stopped | SessionStatus::Error
                        )
                })
                .count();

            let audience = TurnAudience::from_sender(&inner, &notice.from);
            let addressed = if bound_active_count <= 1 {
                true
            } else {
                let any_peer_mentioned = inner.sessions.values().any(|s| {
                    s.summary.channel_id.as_deref() == Some(notice.channel_id.as_str())
                        && !matches!(
                            s.summary.status,
                            SessionStatus::Stopped | SessionStatus::Error
                        )
                        && s.summary
                            .handle
                            .as_deref()
                            .is_some_and(|h| mentions_handle(&notice.body, h))
                });
                if any_peer_mentioned {
                    // Hard @specialist bypass: only wake explicitly mentioned peer(s).
                    entry
                        .summary
                        .handle
                        .as_deref()
                        .is_some_and(|h| mentions_handle(&notice.body, h))
                } else if audience == TurnAudience::Room {
                    // Unaddressed human/external message in a multi-agent room routes to the Steward.
                    entry.summary.role == AgentRole::Steward
                } else {
                    // Never auto-bounce another room agent's unmentioned reply into the Steward.
                    false
                }
            };
            if !addressed {
                return;
            }
            match &entry.runtime {
                SessionRuntime::Live { cmd_tx, .. } => (cmd_tx.clone(), audience),
                SessionRuntime::Detached => return,
            }
        };

        let prompt = match self
            .comms
            .take_env_delta_for_channel(recipient_sid, &notice.channel_id)
        {
            Some(delta) => format!("{delta}\n\n[{}]: {}", notice.from_handle, notice.body),
            None => format!("[{}]: {}", notice.from_handle, notice.body),
        };
        let _ = cmd_tx.try_send(SessionCommand::Prompt {
            prompt,
            audience,
            source_seq: Some(notice.seq),
        });
    }

    pub(crate) async fn update_channel(
        self: &Arc<Self>,
        caller_id: Option<String>,
        update: ChannelUpdate,
    ) -> Result<ChannelSummary, String> {
        let sessions = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            // Serialize with admission and wake, including the gap between binding a
            // member in comms and publishing its managed session.
            let _wake = sessions.wake_lock.lock().unwrap();
            let inner = sessions.inner.lock().unwrap();
            let id = caller_id.as_deref();
            let caller = id.and_then(|id| inner.sessions.get(id)).map(|e| &e.summary);
            sessions
                .comms
                .update_channel(id, caller, update, |id| inner.bound_stewards(id))
        })
        .await
        .map_err(|e| format!("Channel update interrupted: {e}"))?
    }

    pub(crate) fn room_env_del(
        &self,
        caller_id: &str,
        channel: Option<&str>,
        key: &str,
    ) -> Result<(String, cant_protocol::daemon::RoomEnvChange), String> {
        // Lock sessions before comms; neither the owner nor its status can change
        // between the steward check and the actual removal.
        let inner = self.inner.lock().unwrap();
        self.comms.room_env_del(caller_id, channel, key, |id| {
            inner.sessions.get(id).map(|entry| &entry.summary)
        })
    }

    fn build_room_primer(
        &self,
        session_id: &str,
        channel_id: &str,
        handle: Option<&str>,
        role: AgentRole,
        system_prompt: Option<&str>,
    ) -> Option<String> {
        let ch = self.comms.channel_summary(Some(session_id), channel_id)?;
        let room_label = ch
            .name
            .as_deref()
            .map(|n| format!("#{n}"))
            .unwrap_or_else(|| ch.id.clone());
        let my_handle = handle.unwrap_or(session_id);
        let mut header = vec![format!(
            "[workbench-context]\nYou are `@{my_handle}` in room `{room_label}` (`{}`).",
            ch.id
        )];
        if let Some(topic) = ch.topic.as_deref().filter(|t| !t.trim().is_empty()) {
            header.push(format!("Topic: {topic}"));
        }
        if !ch.workspaces.is_empty() {
            let ws_list: Vec<String> = ch
                .workspaces
                .iter()
                .map(|w| match w.label.as_deref() {
                    Some(lbl) => format!("{lbl} ({})", w.path),
                    None => w.path.clone(),
                })
                .collect();
            header.push(format!("Mounted workspaces: {}", ws_list.join(", ")));
        }
        if !ch.members.is_empty() {
            header.push(format!("Room peers: {}", ch.members.join(", ")));
        }
        header.push(
            "Room mechanics:\n\
             - Only [room reply] answers auto-post. [coordination] turns are internal, including direct session prompts, peer handoffs and room watches.\n\
             - Only `@mention` another agent when you intentionally want to wake them (mentions inside markdown code spans/fences are ignored).\n\
             - Shared Room Env (`room/*`): publish shared values/functions via `(room/def ...)` / `(room/share ...)`, consume via `(room/use 'ns/name)` / `(room/get ...)`, and register reactive wakeups via `(room/watch ...)`. Updates arrive automatically as `[room-env ...]` deltas with `! stale-read:` warnings.\n\
             - Workbench UI (`ui/*`, when attached): inspect `(capabilities/list #:namespace \"ui\")` to reconfigure panes, splits, layouts, sidebar, Brief drawer, tabs, and views.\n\
             - Steel, Room Env, and channel recipes: read the `cant-steel` skill (`references/room-env.md` and `references/channels.md`)."
                .into(),
        );
        if let Some(prompts) = ch.prompts.as_ref() {
            if let Some(common) = prompts.common.as_deref() {
                header.push(common.to_string());
            }
            if let Some(role_prompt) = prompts.for_role(role) {
                header.push(role_prompt.to_string());
            }
        } else if role == AgentRole::Steward {
            header.push(
                "Role: Steward. Spawn peers with `sessions/start`, update shared room state via `(steward/digest! ...)` / `(steward/notes! ...)`, and watch peer handoffs via `(steward/watch-peer! \"<peer>/status\" \"...\")`."
                    .into(),
            );
        } else {
            header.push(
                "Role: Peer. Consume shared specs/helpers from `room/*` and publish status handoffs via `(peer/status! (obj (status \"done\"|\"blocked\"|\"proposal\"|\"question\") (summary \"...\")))`."
                    .into(),
            );
        }
        let manifest = {
            let inner = self.inner.lock().unwrap();
            self.comms.active_room_manifest(session_id, &ch.id, |id| {
                inner.sessions.get(id).map(|entry| &entry.summary)
            })
        };
        if let Some((rev, active, omitted)) = manifest {
            if !active.is_empty() || omitted > 0 {
                let mut lines = vec![format!(
                    "Active Room Env manifest (rev r{rev}, {} bindings):",
                    active.len()
                )];
                for b in active.iter().take(20) {
                    let doc_suffix = b
                        .doc
                        .as_deref()
                        .filter(|d| !d.trim().is_empty())
                        .map(|d| format!(" — {d}"))
                        .unwrap_or_default();
                    lines.push(format!(
                        "  - {} (r{} · {}){doc_suffix}",
                        b.key, b.rev, b.shape
                    ));
                }
                if active.len() > 20 {
                    lines.push(format!(
                        "  … and {} more via `(room/list)`",
                        active.len() - 20
                    ));
                }
                if omitted > 0 {
                    lines.push(format!(
                        "  … +{omitted} inactive-peer bindings via `(room/list)`"
                    ));
                }
                header.push(lines.join("\n"));
            }
        }
        if let Some(sp) = system_prompt.map(str::trim).filter(|s| !s.is_empty()) {
            header.push(format!("Additional instructions:\n{sp}"));
        }
        Some(header.join("\n"))
    }

    fn route_room_watch(
        &self,
        recipient_sid: &str,
        channel_id: &str,
        channel_name: Option<&str>,
        watch_id: &str,
        change: &cant_protocol::daemon::RoomEnvChange,
        note: Option<&str>,
    ) {
        if !self
            .comms
            .can_access_channel(Some(recipient_sid), channel_id)
        {
            return;
        }
        let cmd_tx = {
            let inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get(recipient_sid) else {
                return;
            };
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            ) {
                return;
            }
            match &entry.runtime {
                SessionRuntime::Live { cmd_tx, .. } => cmd_tx.clone(),
                SessionRuntime::Detached => return,
            }
        };
        let label = channel_name
            .map(|n| format!("#{n}"))
            .unwrap_or_else(|| channel_id.to_string());
        let detail = change.diff.as_deref().unwrap_or(change.shape.as_str());
        let note_line = note.map(|n| format!("\n  note: {n}")).unwrap_or_default();
        let prompt = format!(
            "[room-watch {label} r{} · {watch_id}]\n  {} {}  (by {}){note_line}",
            change.rev, change.key, detail, change.by_handle
        );
        let _ = cmd_tx.try_send(SessionCommand::Prompt {
            source_seq: None,
            prompt,
            audience: TurnAudience::Coordination,
        });
    }

    /// If `session_id` is a room child whose `parent_session_id` points to a live `Steward`
    /// in the same `channel_id`, return `(child_handle, ParentStewardTarget)`.
    fn live_parent_steward(
        &self,
        inner: &SessionsInner,
        session_id: &str,
        channel_id: &str,
    ) -> Option<(String, ParentStewardTarget)> {
        let child = inner.sessions.get(session_id)?;
        if child.summary.channel_id.as_deref() != Some(channel_id) {
            return None;
        }
        let parent_id = child.summary.parent_session_id.as_deref()?;
        if parent_id == session_id {
            return None;
        }
        let parent = inner.sessions.get(parent_id)?;
        if parent.summary.role != AgentRole::Steward
            || parent.summary.channel_id.as_deref() != Some(channel_id)
            || !self.comms.can_access_channel(Some(parent_id), channel_id)
            || matches!(
                parent.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            )
        {
            return None;
        }
        let cmd_tx = match &parent.runtime {
            SessionRuntime::Live { cmd_tx, .. } => cmd_tx.clone(),
            SessionRuntime::Detached => return None,
        };
        let child_handle = child
            .summary
            .handle
            .clone()
            .unwrap_or_else(|| session_id.to_string());
        Some((
            child_handle,
            ParentStewardTarget {
                parent_session_id: parent.summary.id.clone(),
                parent_handle: parent.summary.handle.clone(),
                cmd_tx,
            },
        ))
    }

    fn peer_status_rev(&self, viewer_id: &str, channel_id: &str, peer_handle: &str) -> Option<u64> {
        let key =
            crate::comms::env::RoomBindingKey::for_write("status", peer_handle, false).ok()?;
        let snap = self
            .comms
            .room_env_snapshot(Some(viewer_id), channel_id)
            .ok()?;
        snap.bindings
            .into_iter()
            .find(|b| b.key == key.as_str())
            .map(|b| b.rev)
    }

    /// Record `<handle>/status` rev before a turn starts when `session_id` has a live parent
    /// Steward in `channel_id`. Returns `None` when no live parent Steward is attached.
    fn snapshot_child_status_rev(&self, session_id: &str, channel_id: &str) -> Option<Option<u64>> {
        let inner = self.inner.lock().unwrap();
        let (peer_handle, parent) = self.live_parent_steward(&inner, session_id, channel_id)?;
        Some(self.peer_status_rev(&parent.parent_session_id, channel_id, &peer_handle))
    }

    fn maybe_notify_parent_steward_turn_ended(
        &self,
        session_id: &str,
        channel_id: &str,
        status_rev_before: Option<u64>,
        posted: bool,
        assistant_text: &str,
        turn_error: Option<&str>,
    ) {
        // A public room can turn private mid-turn. Recheck the parent's access
        // and serialize with visibility changes until the notice is queued.
        let inner = self.inner.lock().unwrap();
        let Some((peer_handle, parent)) = self.live_parent_steward(&inner, session_id, channel_id)
        else {
            return;
        };
        let errored = turn_error.is_some();
        if !errored {
            let after_rev =
                self.peer_status_rev(&parent.parent_session_id, channel_id, &peer_handle);
            let status_updated = after_rev > status_rev_before;
            let mentioned_parent = posted
                && !assistant_text.is_empty()
                && parent
                    .parent_handle
                    .as_deref()
                    .is_some_and(|h| mentions_handle(assistant_text, h));
            if status_updated || mentioned_parent {
                return;
            }
        }
        let (kind, raw_excerpt) = match turn_error {
            Some(err) => ("error", err),
            None => ("idle", assistant_text),
        };
        let excerpt = compact_single_line_excerpt(
            raw_excerpt,
            200,
            if errored { "turn failed" } else { "(no reply)" },
        );
        let notice = format!("[peer-turn-ended @{peer_handle} ({kind})]: {excerpt}");
        let prompt = match self
            .comms
            .take_env_delta_for_channel(&parent.parent_session_id, channel_id)
        {
            Some(delta) => format!("{delta}\n\n{notice}"),
            None => notice,
        };
        let _ = parent.cmd_tx.try_send(SessionCommand::Prompt {
            source_seq: None,
            prompt,
            audience: TurnAudience::Coordination,
        });
    }

    pub(crate) fn pool(&self) -> &Arc<PoolRuntime> {
        &self.pool
    }

    pub(crate) fn live_summary(&self, id: &str) -> Option<(SessionSummary, u64)> {
        let inner = self.inner.lock().unwrap();
        inner
            .sessions
            .get(id)
            .filter(|e| matches!(&e.runtime,SessionRuntime::Live{stop,..} if !stop.is_cancelled()))
            .map(|e| (e.summary.clone(), e.runtime_gen))
    }

    pub(crate) async fn start_pooled(
        self: &Arc<Self>,
        mut opts: StartSessionOpts,
        workspace: cant_protocol::pool::WorkspaceOptions,
        admission: SessionAdmission,
    ) -> Result<SessionSummary, String> {
        use crate::capabilities::workspaces::Caller;
        use crate::pool::{Acquire, Claimant};
        Self::validate_driver(&opts.driver)?;
        let caller = || match admission {
            SessionAdmission::LocalAdmin => Ok(Caller::Admin),
            SessionAdmission::Agent => Caller::resolve(
                self,
                &self.comms,
                opts.parent_session_id.as_deref().unwrap_or_default(),
            )
            .map_err(|e| e.to_string()),
        };
        let manager = self.pool.manager().map_err(|e| e.to_string())?;
        let snapshot = manager.snapshot();
        let original = caller()?;
        let repo = original
            .repo(&snapshot, Path::new(opts.cwd.trim()))
            .map_err(|e| e.to_string())?;
        if let Some(channel) = &opts.channel {
            let room = self
                .comms
                .list_channels(None, true)
                .into_iter()
                .find(|r| {
                    r.id == *channel || r.name.as_ref().is_some_and(|n| format!("#{n}") == *channel)
                })
                .ok_or("Unknown or inaccessible room")?;
            if !original.can_start_in(&room.id)
                || (admission == SessionAdmission::Agent && self.comms.is_private_room(&room.id))
            {
                return Err("Unknown or inaccessible room".into());
            }
            opts.channel = Some(room.id);
        }
        let sid = format!("sess_{}", Uuid::new_v4().simple());
        if opts.channel.is_some() {
            opts.handle = Some(
                opts.handle
                    .as_deref()
                    .map(crate::comms::sanitize_slug)
                    .unwrap_or_else(|| format!("worker-{}", &sid[5..13])),
            );
        }
        let grant = manager
            .acquire(Acquire {
                repo: repo.id.clone(),
                claimant: Claimant::Session {
                    session_id: sid.clone(),
                    handle: opts.handle.clone(),
                    channel_id: opts.channel.clone(),
                    bind_cwd: true,
                },
                task: workspace
                    .task
                    .unwrap_or_else(|| "Interactive session".into()),
                base_ref: workspace.base_ref,
            })
            .await
            .map_err(|e| e.to_string())?;
        let grant = self
            .pool
            .register(&sid, grant, true)
            .map_err(|e| e.to_string())?;
        let result = caller()
            .and_then(|c| {
                if !original.same_runtime(&c) {
                    return Err("Stale session admission".into());
                }
                c.repo(&snapshot, &repo.repo)
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
            .and_then(|_| {
                opts.cwd = grant.path.to_string_lossy().into_owned();
                self.start_prepared(opts, admission, sid.clone())
            });
        if result.is_err() {
            self.pool.close_session(&sid);
        }
        result
    }

    pub async fn start_session(
        self: &Arc<Self>,
        opts: StartSessionOpts,
    ) -> Result<SessionSummary, String> {
        self.start_with_admission(opts, SessionAdmission::LocalAdmin)
    }

    fn start_with_admission(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
    ) -> Result<SessionSummary, String> {
        self.pool.reject_bare(Path::new(opts.cwd.trim()))?;
        self.start_prepared(
            opts,
            admission,
            format!("sess_{}", &Uuid::new_v4().simple().to_string()[..12]),
        )
    }

    fn validate_driver(driver: &str) -> Result<String, String> {
        let driver = driver.trim().to_ascii_lowercase();
        if !matches!(driver.as_str(), "agy" | "pi" | "codex") {
            return Err(format!(
                "Unsupported interactive session driver '{driver}'. Supported drivers: agy, pi, codex."
            ));
        }
        Ok(driver)
    }

    fn start_prepared(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
        session_id: String,
    ) -> Result<SessionSummary, String> {
        let driver = Self::validate_driver(&opts.driver)?;
        let cwd_trimmed = opts.cwd.trim();
        if cwd_trimmed.is_empty() {
            return Err("Session working directory (cwd) cannot be empty.".into());
        }
        let cwd_path = PathBuf::from(cwd_trimmed);
        let model = opts
            .model
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty());
        let system_prompt = opts
            .system_prompt
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let role = opts.role;
        let requested_handle = opts
            .handle
            .map(|h| h.trim().to_string())
            .filter(|h| !h.is_empty());
        let requested_channel = opts
            .channel
            .map(|c| c.trim().to_string())
            .filter(|c| !c.is_empty());
        let parent_session_id = opts
            .parent_session_id
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty());

        let registration = match opts.workbench_skills {
            Some(documents)
                if admission == SessionAdmission::LocalAdmin && requested_channel.is_some() =>
            {
                Some(skills::WorkbenchSkills::try_from(documents)?)
            }
            Some(_) => {
                return Err(
                    "Only a local workbench starting a room session can register skills".into(),
                )
            }
            None => None,
        };

        let mut slot_env = Default::default();
        let writer = self
            .pool
            .writer(&session_id, &cwd_path, true, &mut slot_env)
            .map_err(|e| e.to_string())?;

        let mut channel_id = None;
        let mut resolved_handle = requested_handle.clone();
        let mut push_guard: Option<PushGuard> = None;

        // Never let deletion or a visibility change interleave with binding a
        // member and publishing its session.
        let admission_guard = requested_channel
            .as_ref()
            .map(|_| self.wake_lock.lock().unwrap());
        if let Some(ch_ref) = requested_channel {
            let private_invite =
                admission == SessionAdmission::LocalAdmin && self.comms.is_private_room(&ch_ref);
            if private_invite
                && role == AgentRole::Steward
                && self.inner.lock().unwrap().bound_stewards(&ch_ref) > 0
            {
                return Err(
                    "Room already has a steward. Stop or remove it before starting another.".into(),
                );
            }
            self.ensure_channel_router();
            let joined = self.comms.bind_new_session(
                &session_id,
                &cwd_path,
                InteractiveBackend::harness_kind(&driver),
                requested_handle.as_deref(),
                &ch_ref,
                if private_invite {
                    SessionAdmission::LocalAdmin
                } else {
                    SessionAdmission::Agent
                },
            );
            match joined {
                Ok((id, handle)) => {
                    resolved_handle = Some(handle);
                    channel_id = Some(id);
                    push_guard = Some(self.comms.acquire_push(&session_id));
                }
                Err(e) => {
                    self.comms.remove_peer(&session_id);
                    return Err(e);
                }
            }
        }

        let inherited_room_channel = channel_id.clone().or_else(|| {
            parent_session_id
                .as_deref()
                .and_then(|pid| self.room_channel_for_session(pid))
                .filter(|ch| !self.comms.is_private_room(ch))
        });
        let pi_session_file = (driver == "pi")
            .then(|| {
                self.store
                    .as_ref()
                    .and_then(|s| s.pi_session_path(&session_id))
            })
            .flatten();
        if let Some(wrapper) = slot_env.get("RUSTC_WRAPPER").cloned() {
            slot_env.insert("CANT_POOL_RUSTC_WRAPPER".into(), wrapper);
        }
        let spawn_env = InteractiveSpawnEnv {
            slot_env,
            session_id: session_id.clone(),
            room_channel: inherited_room_channel,
            workbench_skills: self.launch_skills(
                &session_id,
                channel_id.as_deref(),
                &cwd_path,
                registration.as_ref(),
            ),
            model: model.clone(),
            system_prompt: system_prompt.clone(),
            pi_session_file,
            resume_handle: None,
            strict_native: false,
        };
        let mut proc = match InteractiveBackend::spawn(&driver, &self.launch, &cwd_path, &spawn_env)
        {
            Ok(p) => p,
            Err(e) => {
                drop(push_guard);
                if channel_id.is_some() {
                    self.comms.remove_peer(&session_id);
                }
                return Err(e);
            }
        };

        if let (Some(channel), Some(skills)) = (channel_id.as_deref(), registration) {
            self.comms
                .register_workbench_skills(&session_id, channel, skills);
        }

        let summary = SessionSummary {
            id: session_id.clone(),
            driver,
            cwd: cwd_trimmed.to_string(),
            model: model.clone(),
            available_models: Vec::new(),
            channel_id: channel_id.clone(),
            handle: resolved_handle.clone(),
            parent_session_id,
            role,
            status: SessionStatus::Starting,
            last_error: None,
            resume_mode: None,
            interrupted_turn_seq: None,
            last_turn_metrics: None,
        };

        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (perm_reply_tx, perm_reply_rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();

        {
            let created_at = now_ms();
            let entry = SessionEntry {
                imported_through: None,
                summary: summary.clone(),
                turns: Vec::new(),
                next_turn_seq: 0,
                system_prompt: spawn_env.system_prompt.clone(),
                driver_handle_json: None,
                in_flight_turn_seq: None,
                interrupted: None,
                resume_mode: None,
                created_at,
                runtime_gen: 1,
                runtime: SessionRuntime::Live {
                    cmd_tx,
                    perm_reply_tx,
                    cancel_tx,
                    stop: stop.clone(),
                },
                pending_permissions: HashMap::new(),
            };
            if let Some(ref store) = self.store {
                let epoch = Some(store.daemon_epoch_id().to_string());
                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
            }
            let mut inner = self.inner.lock().unwrap();
            inner.order.push(session_id.clone());
            inner.sessions.insert(session_id.clone(), entry);
        }
        drop(admission_guard);

        let mgr = Arc::clone(self);
        proc.child().supervise(&writer);
        let exit = RuntimeExit {
            sessions: mgr.clone(),
            id: session_id.clone(),
            generation: 1,
            _writer: writer,
        };
        self.emit(
            &session_id,
            DaemonEvent::SessionUpdated {
                session: summary.clone(),
            },
        );
        self.fire_session_boot(&summary);

        tokio::spawn(async move {
            let _exit = exit;
            mgr.run_session(
                session_id,
                cwd_path,
                spawn_env,
                channel_id,
                resolved_handle,
                role,
                proc,
                cmd_rx,
                perm_reply_rx,
                cancel_rx,
                stop,
                push_guard,
                false,
                1,
            )
            .await;
        });

        Ok(summary)
    }

    /// Resolve an existing working directory for a waking session. If the persisted
    /// `cwd` still exists, returns it unchanged; otherwise falls back to the first
    /// existing mounted workspace on the session's bound channel (if any).
    fn resolve_wake_cwd(
        &self,
        session_id: &str,
        persisted_cwd: &str,
        channel_id: Option<&str>,
    ) -> String {
        if Path::new(persisted_cwd).is_dir() {
            return persisted_cwd.to_string();
        }
        if let Some(ws) = channel_id
            .and_then(|ch_id| self.comms.channel_summary(Some(session_id), ch_id))
            .and_then(|ch| {
                ch.workspaces
                    .into_iter()
                    .find(|w| Path::new(&w.path).is_dir())
            })
        {
            return ws.path;
        }
        persisted_cwd.to_string()
    }

    /// Wake a `Hibernated` or `Interrupted` session lazily (native driver resume when available,
    /// falling back to compact room + turn context replay). Optionally re-enqueues an interrupted turn.
    pub fn wake_session(
        self: &Arc<Self>,
        session_id: &str,
        retry_interrupted: bool,
    ) -> Result<SessionSummary, String> {
        self.ensure_channel_router();
        // Claim the detached -> live transition across spawn. Simultaneous user
        // resume and room wake must not open two writers on the native fork.
        let _wake = self.wake_lock.lock().unwrap();
        let (
            driver,
            cwd,
            model,
            channel_id,
            handle,
            parent_session_id,
            role,
            system_prompt,
            resume_handle,
            strict_native,
            retry_prompt,
        ) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            if matches!(entry.runtime, SessionRuntime::Live { .. }) {
                return Ok(entry.summary.clone());
            }
            if matches!(entry.summary.status, SessionStatus::Stopped) {
                return Err(format!("Session '{session_id}' is permanently stopped."));
            }
            let parsed_handle = entry
                .driver_handle_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<DriverSessionHandle>(s).ok());
            let retry_prompt = if retry_interrupted {
                entry
                    .interrupted
                    .map(|(seq, audience)| {
                        // Never substitute another prompt or infer consent from room membership.
                        let turn = entry
                            .turns
                            .iter()
                            .find(|t| t.seq == seq && t.role == "user")
                            .ok_or("Interrupted prompt unavailable; resume without retrying.")?;
                        Ok::<_, &str>(SessionCommand::Prompt {
                            source_seq: None,
                            prompt: turn.text.clone(),
                            audience,
                        })
                    })
                    .transpose()?
            } else {
                None
            };
            (
                entry.summary.driver.clone(),
                entry.summary.cwd.clone(),
                entry.summary.model.clone(),
                entry.summary.channel_id.clone(),
                entry.summary.handle.clone(),
                entry.summary.parent_session_id.clone(),
                entry.summary.role,
                entry.system_prompt.clone(),
                parsed_handle,
                entry.imported_through.is_some(),
                retry_prompt,
            )
        };

        if strict_native && (!Path::new(&cwd).is_dir() || resume_handle.is_none()) {
            return Err("Native fork or its original working directory is unavailable".into());
        }
        // A durable binding is immutable. Never substitute a room mount, even
        // when the old cache directory is missing or a new pool is disabled.
        let effective_cwd = if self.pool.is_bound(session_id) {
            cwd
        } else {
            self.pool.reject_bare(Path::new(&cwd))?;
            self.resolve_wake_cwd(session_id, &cwd, channel_id.as_deref())
        };
        let mut slot_env = Default::default();
        let writer = self
            .pool
            .writer(session_id, Path::new(&effective_cwd), true, &mut slot_env)
            .map_err(|e| e.to_string())?;
        let cwd_path = PathBuf::from(&effective_cwd);
        let mut push_guard: Option<PushGuard> = None;
        if let Some(ref ch_id) = channel_id {
            let require_membership = strict_native || self.comms.is_private_room(ch_id);
            self.comms.touch_peer(
                session_id,
                &cwd_path,
                InteractiveBackend::harness_kind(&driver),
            );
            if let Some(ref h) = handle {
                let claim =
                    self.comms
                        .claim_handle(session_id, &cwd_path, h, HandleScope::Room(ch_id));
                if require_membership {
                    claim?;
                }
            } else {
                let _ = self.comms.peer_me(session_id, &cwd_path);
            }
            let joined = self.comms.join_channel(session_id, &cwd_path, ch_id);
            if require_membership {
                joined?;
            }
            push_guard = Some(self.comms.acquire_push(session_id));
        }

        let inherited_room_channel = channel_id.clone().or_else(|| {
            parent_session_id
                .as_deref()
                .and_then(|pid| self.room_channel_for_session(pid))
                .filter(|ch| !self.comms.is_private_room(ch))
        });
        let pi_session_file = (driver == "pi")
            .then(|| {
                self.store
                    .as_ref()
                    .and_then(|s| s.pi_session_path(session_id))
            })
            .flatten();
        if let Some(wrapper) = slot_env.get("RUSTC_WRAPPER").cloned() {
            slot_env.insert("CANT_POOL_RUSTC_WRAPPER".into(), wrapper);
        }
        let spawn_env = InteractiveSpawnEnv {
            slot_env,
            session_id: session_id.to_string(),
            room_channel: inherited_room_channel,
            workbench_skills: self.launch_skills(
                session_id,
                channel_id.as_deref(),
                &cwd_path,
                None,
            ),
            model,
            system_prompt,
            pi_session_file,
            resume_handle,
            strict_native,
        };
        let mut proc = match InteractiveBackend::spawn(&driver, &self.launch, &cwd_path, &spawn_env)
        {
            Ok(p) => p,
            Err(e) => {
                drop(push_guard);
                return Err(e);
            }
        };

        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (perm_reply_tx, perm_reply_rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();

        let (summary, runtime_gen) = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.summary.cwd = effective_cwd;
            entry.summary.status = SessionStatus::Starting;
            entry.summary.last_error = None;
            entry.summary.interrupted_turn_seq = None;
            entry.interrupted = None;
            entry.runtime_gen = entry.runtime_gen.saturating_add(1);
            let runtime_gen = entry.runtime_gen;
            entry.runtime = SessionRuntime::Live {
                cmd_tx: cmd_tx.clone(),
                perm_reply_tx,
                cancel_tx,
                stop: stop.clone(),
            };
            if let Some(ref store) = self.store {
                let epoch = Some(store.daemon_epoch_id().to_string());
                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
            }
            (entry.summary.clone(), runtime_gen)
        };

        let mgr = Arc::clone(self);
        let sid = session_id.to_string();
        proc.child().supervise(&writer);
        let exit = RuntimeExit {
            sessions: mgr.clone(),
            id: sid.clone(),
            generation: runtime_gen,
            _writer: writer,
        };
        self.emit(
            session_id,
            DaemonEvent::SessionUpdated {
                session: summary.clone(),
            },
        );
        self.fire_session_boot(&summary);

        if let Some(command) = retry_prompt {
            let _ = cmd_tx.try_send(command);
        }

        tokio::spawn(async move {
            let _exit = exit;
            mgr.run_session(
                sid,
                cwd_path,
                spawn_env,
                channel_id,
                handle,
                role,
                proc,
                cmd_rx,
                perm_reply_rx,
                cancel_rx,
                stop,
                push_guard,
                true,
                runtime_gen,
            )
            .await;
        });

        Ok(summary)
    }

    fn build_resume_replay_preamble(&self, session_id: &str) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get(session_id)?;
        if entry.turns.is_empty() {
            return None;
        }
        let recent: Vec<String> = entry
            .turns
            .iter()
            .rev()
            .take(10)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .map(|t| {
                let mut body = t.text.clone();
                if body.len() > 800 {
                    let mut end = 800;
                    while end > 0 && !body.is_char_boundary(end) {
                        end -= 1;
                    }
                    body.truncate(end);
                    body.push('…');
                }
                format!("- [{}]: {}", t.role, body.replace('\n', " "))
            })
            .collect();
        Some(format!(
            "[resumed-session-context]\nYour previous process restarted; here are the latest turns from this session for continuity:\n{}",
            recent.join("\n")
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_session(
        self: Arc<Self>,
        session_id: String,
        cwd_path: PathBuf,
        spawn_env: InteractiveSpawnEnv,
        channel_id: Option<String>,
        handle: Option<String>,
        role: AgentRole,
        mut proc: InteractiveBackend,
        mut cmd_rx: mpsc::Receiver<SessionCommand>,
        mut perm_reply_rx: mpsc::UnboundedReceiver<(Value, Option<String>)>,
        mut cancel_rx: mpsc::UnboundedReceiver<()>,
        stop: CancellationToken,
        push_guard: Option<PushGuard>,
        is_resume: bool,
        runtime_gen: u64,
    ) {
        let init_started = Instant::now();
        let init_outcome = match proc.initialize(&cwd_path, &spawn_env, &stop).await {
            Ok(outcome) => outcome,
            Err(err) => {
                let stderr = proc.shutdown().await;
                drop(push_guard);
                if channel_id.is_some() && self.is_current_runtime(&session_id, runtime_gen) {
                    self.comms.detach_peer(&session_id);
                }
                if stop.is_cancelled() {
                    self.finish_stopped(&session_id, runtime_gen);
                } else {
                    self.finish_error(&session_id, runtime_gen, enrich_error(err, &stderr));
                }
                return;
            }
        };

        // Record driver resume handle & resume mode.
        {
            let handle_json = init_outcome
                .driver_handle
                .as_ref()
                .and_then(|h| serde_json::to_string(h).ok());
            let resume_mode = if is_resume {
                Some(if init_outcome.resumed_natively {
                    ResumeMode::Native
                } else {
                    ResumeMode::ContextReplay
                })
            } else {
                None
            };
            let mut inner = self.inner.lock().unwrap();
            if let Some(entry) = inner.sessions.get_mut(&session_id) {
                if handle_json.is_some() {
                    entry.driver_handle_json = handle_json.clone();
                }
                if let Some(m) = init_outcome.model {
                    entry.summary.model = Some(m);
                }
                if !init_outcome.available_models.is_empty() {
                    entry.summary.available_models = init_outcome.available_models;
                }
                if let Some(rm) = resume_mode {
                    entry.summary.resume_mode = Some(rm);
                    entry.resume_mode = Some(match rm {
                        ResumeMode::Native => "native".into(),
                        ResumeMode::ContextReplay => "context_replay".into(),
                    });
                }
            }
            if let Some(ref store) = self.store {
                if handle_json.is_some() {
                    store.send(StoreOp::UpdateDriverHandle {
                        session_id: session_id.clone(),
                        driver_handle_json: handle_json,
                    });
                }
            }
        }

        let mut pending_init_ms = Some(init_started.elapsed().as_millis() as u64);
        self.set_status(&session_id, SessionStatus::Idle, None);
        // Native context from outside Cant has no room primer. The imported
        // block is not a turn: only a fresh prompt consumes the first primer.
        let needs_primer = spawn_env.strict_native
            && self
                .inner
                .lock()
                .unwrap()
                .sessions
                .get(&session_id)
                .is_some_and(|e| e.next_turn_seq == 0);
        let mut primer_sent = is_resume && init_outcome.resumed_natively && !needs_primer;
        let mut replay_pending = is_resume && !init_outcome.resumed_natively;
        let mut skill_notice = spawn_env.workbench_skills.notice.as_deref();

        loop {
            let cmd = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = proc.child().wait(), if self.pool.subscribe().is_ok() => {
                    let stderr = proc.shutdown().await;
                    drop(push_guard);
                    if channel_id.is_some() && self.is_current_runtime(&session_id, runtime_gen) {
                        self.comms.detach_peer(&session_id);
                    }
                    self.finish_error(&session_id, runtime_gen, enrich_error("Session process exited".into(), &stderr));
                    return;
                }
                maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                    Some(c) => c,
                    None => break,
                },
            };

            match cmd {
                SessionCommand::Prompt {
                    prompt,
                    audience,
                    source_seq,
                } => {
                    while cancel_rx.try_recv().is_ok() {}
                    let replay = replay_pending
                        .then(|| self.build_resume_replay_preamble(&session_id))
                        .flatten();
                    replay_pending = false;
                    let turn_seq = self.record_turn(&session_id, "user", prompt.clone(), audience);
                    self.claim_in_flight_turn(&session_id, turn_seq);
                    self.set_status(&session_id, SessionStatus::Running, None);

                    let prompt = match channel_id.as_deref() {
                        Some(room) => format!("{}\n{prompt}", audience.instruction(room)),
                        None => prompt,
                    };
                    let effective_prompt = if !primer_sent {
                        primer_sent = true;
                        let base = if let Some(ref ch_id) = channel_id {
                            match self.build_room_primer(
                                &session_id,
                                ch_id,
                                handle.as_deref(),
                                role,
                                spawn_env.system_prompt.as_deref(),
                            ) {
                                Some(primer) => format!("{primer}\n\n{prompt}"),
                                None => prompt.clone(),
                            }
                        } else if let Some(ref sp) = spawn_env.system_prompt {
                            format!("[instructions]\n{sp}\n\n{prompt}")
                        } else {
                            prompt.clone()
                        };
                        match replay {
                            Some(r) => format!("{r}\n\n{base}"),
                            None => base,
                        }
                    } else {
                        prompt.clone()
                    };

                    let effective_prompt = match skill_notice.take() {
                        Some(notice) => format!("[skill discovery] {notice}\n\n{effective_prompt}"),
                        None => effective_prompt,
                    };

                    let status_rev_before = channel_id
                        .as_deref()
                        .and_then(|ch_id| self.snapshot_child_status_rev(&session_id, ch_id));

                    let reply_channel = channel_id
                        .as_deref()
                        .filter(|_| audience == TurnAudience::Room);
                    let mut pending_anchor = reply_channel;
                    let mut reply_position = None;
                    let mut timing = TurnTimingTracker::new(Instant::now());
                    let mut turn_outcome: Option<(String, String, Option<String>)> = None;
                    let reply_turn = reply_channel
                        .zip(source_seq)
                        .and_then(|(room, seq)| self.reply_routes.activate(&session_id, room, seq));
                    let turn_res = proc
                        .run_turn(
                            &session_id,
                            handle.as_deref(),
                            turn_seq,
                            &effective_prompt,
                            &mut perm_reply_rx,
                            &mut cancel_rx,
                            &stop,
                            |ev| match ev {
                                SessionEvent::Delta(text) => {
                                    timing.on_delta(Instant::now());
                                    // A room client treats every delta as a chat bubble, even
                                    // without a reply position. Keep unbound driver streams intact.
                                    if channel_id.is_some() && reply_channel.is_none() {
                                        return;
                                    }
                                    if let Some(ch_id) =
                                        pending_anchor.take_if(|_| !text.is_empty())
                                    {
                                        reply_position = self.comms.start_reply(&session_id, ch_id);
                                    }
                                    self.emit(
                                        &session_id,
                                        DaemonEvent::SessionDelta {
                                            session_id: session_id.clone(),
                                            reply_position,
                                            text,
                                        },
                                    );
                                }
                                SessionEvent::Activity {
                                    summary,
                                    active,
                                    call_id,
                                    tool_name,
                                    code,
                                    language,
                                    output,
                                } => {
                                    let (summary, code, output) =
                                        (redact(summary), code.map(redact), output.map(redact));
                                    timing.on_activity(
                                        Instant::now(),
                                        call_id.as_deref(),
                                        tool_name.as_deref(),
                                        active,
                                    );
                                    let is_thought = is_thought_activity(
                                        call_id.as_deref(),
                                        tool_name.as_deref(),
                                    );
                                    let is_clear_sentinel = !active
                                        && call_id.is_none()
                                        && tool_name.is_none()
                                        && summary.is_empty()
                                        && output.is_none();
                                    let should_persist = if is_clear_sentinel {
                                        false
                                    } else if is_thought {
                                        !active
                                    } else {
                                        !active || output.is_some()
                                    };
                                    if should_persist {
                                        self.persist_activity(
                                            &session_id,
                                            turn_seq,
                                            call_id.clone(),
                                            tool_name.clone().unwrap_or_else(|| "tool".into()),
                                            summary.clone(),
                                            code.clone(),
                                            output.clone(),
                                            false,
                                        );
                                    }
                                    self.emit(
                                        &session_id,
                                        DaemonEvent::SessionActivity {
                                            session_id: session_id.clone(),
                                            summary,
                                            active,
                                            call_id,
                                            tool_name,
                                            code,
                                            language,
                                            output,
                                        },
                                    );
                                }
                                SessionEvent::PermissionRequested { rpc_id, request } => {
                                    self.register_permission(&session_id, rpc_id, request);
                                }
                                SessionEvent::TurnComplete {
                                    assistant_text,
                                    stop_reason,
                                    error,
                                } => {
                                    turn_outcome = Some((
                                        redact(assistant_text),
                                        stop_reason,
                                        error.map(redact),
                                    ));
                                }
                            },
                        )
                        .await;

                    drop(reply_turn);
                    self.clear_pending_permissions(&session_id);

                    match turn_res {
                        Ok(()) => {
                            self.release_in_flight_turn(&session_id);
                            let metrics =
                                timing.finish(Instant::now(), turn_seq, pending_init_ms.take());
                            {
                                let mut inner = self.inner.lock().unwrap();
                                if let Some(entry) = inner.sessions.get_mut(&session_id) {
                                    entry.summary.last_turn_metrics = Some(metrics.clone());
                                }
                            }
                            self.emit(
                                &session_id,
                                DaemonEvent::SessionTurnCompleted {
                                    session_id: session_id.clone(),
                                    metrics,
                                },
                            );
                            let mut posted = false;
                            let (assistant_text, turn_error) =
                                if let Some((assistant_text, _stop_reason, error)) = turn_outcome {
                                    if !assistant_text.is_empty() {
                                        self.record_turn(
                                            &session_id,
                                            "assistant",
                                            assistant_text.clone(),
                                            audience,
                                        );
                                        if let Some(ch_id) = reply_channel {
                                            posted = self
                                                .comms
                                                .send_message_with_position(
                                                    &session_id,
                                                    &cwd_path,
                                                    ch_id,
                                                    assistant_text.clone(),
                                                    reply_position,
                                                )
                                                .is_ok();
                                        }
                                    }
                                    self.set_status(
                                        &session_id,
                                        SessionStatus::Idle,
                                        error.clone(),
                                    );
                                    (assistant_text, error)
                                } else {
                                    self.set_status(&session_id, SessionStatus::Idle, None);
                                    (String::new(), None)
                                };
                            if let (Some(ref ch_id), Some(before_rev)) =
                                (&channel_id, status_rev_before)
                            {
                                self.maybe_notify_parent_steward_turn_ended(
                                    &session_id,
                                    ch_id,
                                    before_rev,
                                    posted,
                                    &assistant_text,
                                    turn_error.as_deref(),
                                );
                            }
                        }
                        Err(err) => {
                            let stderr = proc.shutdown().await;
                            drop(push_guard);
                            if channel_id.is_some()
                                && self.is_current_runtime(&session_id, runtime_gen)
                            {
                                self.comms.detach_peer(&session_id);
                            }
                            if stop.is_cancelled() {
                                self.finish_stopped(&session_id, runtime_gen);
                            } else {
                                let enriched = redact(enrich_error(err, &stderr));
                                self.finish_error(&session_id, runtime_gen, enriched.clone());
                                if !self.shutting_down.load(Ordering::SeqCst) {
                                    if let (Some(ref ch_id), Some(before_rev)) =
                                        (&channel_id, status_rev_before)
                                    {
                                        self.maybe_notify_parent_steward_turn_ended(
                                            &session_id,
                                            ch_id,
                                            before_rev,
                                            false,
                                            "",
                                            Some(&enriched),
                                        );
                                    }
                                }
                            }
                            return;
                        }
                    }
                }
                SessionCommand::SetModel {
                    driver: requested_driver,
                    model,
                    reply,
                } => {
                    let current_driver = match &proc {
                        InteractiveBackend::Agy(_) => "agy",
                        InteractiveBackend::Pi(_) => "pi",
                        InteractiveBackend::Codex(_) => "codex",
                    };
                    let switched_driver = requested_driver
                        .as_deref()
                        .filter(|d| !d.eq_ignore_ascii_case(current_driver))
                        .map(|d| d.to_ascii_lowercase());
                    if let (InteractiveBackend::Agy(agy), None) =
                        (&mut proc, switched_driver.as_deref())
                    {
                        match agy.set_model(&model, &stop).await {
                            Ok(outcome) => {
                                let summary = {
                                    let mut inner = self.inner.lock().unwrap();
                                    let Some(entry) = inner.sessions.get_mut(&session_id) else {
                                        let _ = reply
                                            .send(Err(format!("Unknown session '{session_id}'.")));
                                        continue;
                                    };
                                    entry.summary.model = Some(outcome.model);
                                    if !outcome.available_models.is_empty() {
                                        entry.summary.available_models = outcome.available_models;
                                    }
                                    entry.summary.last_error = None;
                                    if let Some(ref store) = self.store {
                                        let epoch = Some(store.daemon_epoch_id().to_string());
                                        store.send(StoreOp::UpsertSession(
                                            entry.to_store_row(epoch),
                                        ));
                                    }
                                    entry.summary.clone()
                                };
                                self.emit(
                                    &session_id,
                                    DaemonEvent::SessionUpdated {
                                        session: summary.clone(),
                                    },
                                );
                                let _ = reply.send(Ok((summary, ModelSwitchMode::InPlace)));
                            }
                            Err(SetModelError::Rejected(err)) => {
                                let _ = reply.send(Err(err));
                            }
                            Err(SetModelError::Transport(err)) => {
                                let stderr = proc.shutdown().await;
                                drop(push_guard);
                                if channel_id.is_some()
                                    && self.is_current_runtime(&session_id, runtime_gen)
                                {
                                    self.comms.detach_peer(&session_id);
                                }
                                let enriched = redact(enrich_error(err, &stderr));
                                if stop.is_cancelled() {
                                    self.finish_stopped(&session_id, runtime_gen);
                                } else {
                                    self.finish_error(&session_id, runtime_gen, enriched.clone());
                                }
                                let _ = reply.send(Err(enriched));
                                return;
                            }
                        }
                    } else {
                        let _ = proc.shutdown().await;
                        drop(push_guard);
                        let hibernated_summary = {
                            let mut inner = self.inner.lock().unwrap();
                            let Some(entry) = inner.sessions.get_mut(&session_id) else {
                                let _ = reply.send(Err(format!("Unknown session '{session_id}'.")));
                                return;
                            };
                            if entry.runtime_gen != runtime_gen
                                || stop.is_cancelled()
                                || entry.summary.status == SessionStatus::Stopped
                            {
                                let _ = reply.send(Err("Session stopped".into()));
                                return;
                            }
                            entry.runtime = SessionRuntime::Detached;
                            entry.summary.status = SessionStatus::Hibernated;
                            if let Some(ref next_driver) = switched_driver {
                                entry.summary.driver = next_driver.clone();
                                entry.driver_handle_json = None;
                                entry.summary.available_models.clear();
                                entry.summary.resume_mode = None;
                                entry.resume_mode = None;
                            }
                            entry.summary.model = Some(model);
                            entry.summary.last_error = None;
                            if let Some(ref store) = self.store {
                                let epoch = Some(store.daemon_epoch_id().to_string());
                                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
                            }
                            entry.summary.clone()
                        };
                        let switch_mode = if switched_driver.is_some() {
                            ModelSwitchMode::Handoff
                        } else {
                            ModelSwitchMode::Resumed
                        };
                        match self.wake_session(&session_id, false) {
                            Ok(summary) => {
                                let new_cmd_tx = {
                                    let inner = self.inner.lock().unwrap();
                                    inner
                                        .sessions
                                        .get(&session_id)
                                        .and_then(|e| match &e.runtime {
                                            SessionRuntime::Live { cmd_tx, .. } => {
                                                Some(cmd_tx.clone())
                                            }
                                            SessionRuntime::Detached => None,
                                        })
                                };
                                if let Some(tx) = new_cmd_tx {
                                    while let Ok(pending) = cmd_rx.try_recv() {
                                        let _ = tx.try_send(pending);
                                    }
                                }
                                let _ = reply.send(Ok((summary, switch_mode)));
                            }
                            Err(err) => {
                                self.emit(
                                    &session_id,
                                    DaemonEvent::SessionUpdated {
                                        session: hibernated_summary,
                                    },
                                );
                                let _ = reply.send(Err(err));
                            }
                        }
                        return;
                    }
                }
            }
        }

        let _ = proc.shutdown().await;
        drop(push_guard);
        if channel_id.is_some() && self.is_current_runtime(&session_id, runtime_gen) {
            self.comms.detach_peer(&session_id);
        }
        self.finish_stopped(&session_id, runtime_gen);
    }

    pub async fn prompt(self: &Arc<Self>, session_id: &str, prompt: String) -> Result<(), String> {
        if prompt.trim().is_empty() {
            return Err("Prompt cannot be empty.".into());
        }
        let needs_wake = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            if matches!(entry.summary.status, SessionStatus::Stopped) {
                return Err(format!(
                    "Session '{session_id}' is not active (status: {:?}).",
                    entry.summary.status
                ));
            }
            matches!(entry.runtime, SessionRuntime::Detached)
        };
        if needs_wake {
            self.wake_session(session_id, false)?;
        }
        let cmd_tx = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            match &entry.runtime {
                SessionRuntime::Live { cmd_tx, .. } => cmd_tx.clone(),
                SessionRuntime::Detached => {
                    return Err(format!("Session '{session_id}' failed to wake."));
                }
            }
        };
        cmd_tx
            .send(SessionCommand::Prompt {
                source_seq: None,
                prompt,
                audience: TurnAudience::Coordination,
            })
            .await
            .map_err(|_| format!("Session '{session_id}' is no longer running."))
    }

    pub fn respond_permission(
        &self,
        session_id: &str,
        request_id: &str,
        option_id: Option<String>,
    ) -> Result<(), String> {
        let (reply_tx, rpc_id, updated_summary) = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            let pending = entry
                .pending_permissions
                .remove(request_id)
                .ok_or_else(|| {
                    format!(
                        "No pending permission request '{request_id}' for session '{session_id}'."
                    )
                })?;
            let updated = if entry.pending_permissions.is_empty()
                && entry.summary.status == SessionStatus::WaitingPermission
            {
                entry.summary.status = SessionStatus::Running;
                Some(entry.summary.clone())
            } else {
                None
            };
            let perm_reply_tx = match &entry.runtime {
                SessionRuntime::Live { perm_reply_tx, .. } => perm_reply_tx.clone(),
                SessionRuntime::Detached => {
                    return Err(format!("Session '{session_id}' is not running."));
                }
            };
            (perm_reply_tx, pending.rpc_id, updated)
        };

        self.emit(
            session_id,
            DaemonEvent::SessionPermissionResolved {
                session_id: session_id.to_string(),
                request_id: request_id.to_string(),
            },
        );
        if let Some(summary) = updated_summary {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
        reply_tx
            .send((rpc_id, option_id))
            .map_err(|_| format!("Session '{session_id}' is no longer running."))
    }

    pub fn cancel_turn(&self, session_id: &str) -> Result<(), String> {
        let (cancel_tx, perm_reply_tx, cancelled_perms, updated_summary) = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            let cancelled: Vec<(String, Value)> = entry
                .pending_permissions
                .drain()
                .map(|(req_id, p)| (req_id, p.rpc_id))
                .collect();
            let updated = if !cancelled.is_empty()
                && entry.summary.status == SessionStatus::WaitingPermission
            {
                entry.summary.status = SessionStatus::Running;
                Some(entry.summary.clone())
            } else {
                None
            };
            let (cancel_tx, perm_reply_tx) = match &entry.runtime {
                SessionRuntime::Live {
                    cancel_tx,
                    perm_reply_tx,
                    ..
                } => (cancel_tx.clone(), perm_reply_tx.clone()),
                SessionRuntime::Detached => {
                    return Err(format!("Session '{session_id}' is not running."));
                }
            };
            (cancel_tx, perm_reply_tx, cancelled, updated)
        };

        for (request_id, rpc_id) in cancelled_perms {
            let _ = perm_reply_tx.send((rpc_id, None));
            self.emit(
                session_id,
                DaemonEvent::SessionPermissionResolved {
                    session_id: session_id.to_string(),
                    request_id,
                },
            );
        }
        if let Some(summary) = updated_summary {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
        let _ = cancel_tx.send(());
        Ok(())
    }

    pub fn rename_session(
        &self,
        session_id: &str,
        new_handle: &str,
    ) -> Result<SessionSummary, String> {
        let clean = new_handle.trim().trim_start_matches('@').trim();
        if clean.is_empty() {
            return Err("Handle cannot be empty.".into());
        }
        let (cwd, channel_id) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            (
                PathBuf::from(&entry.summary.cwd),
                entry.summary.channel_id.clone(),
            )
        };

        let resolved = if let Some(ref ch_id) = channel_id {
            let peer =
                self.comms
                    .claim_handle(session_id, &cwd, clean, HandleScope::Room(ch_id))?;
            peer.handle
        } else {
            clean.to_string()
        };

        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.summary.handle = Some(resolved);
            if let Some(ref store) = self.store {
                let epoch = Some(store.daemon_epoch_id().to_string());
                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
            }
            entry.summary.clone()
        };

        self.emit(
            session_id,
            DaemonEvent::SessionUpdated {
                session: summary.clone(),
            },
        );
        Ok(summary)
    }

    pub async fn set_model(
        self: &Arc<Self>,
        session_id: &str,
        model: &str,
    ) -> Result<(SessionSummary, ModelSwitchMode), String> {
        self.set_runtime(session_id, None, model).await
    }

    pub async fn set_runtime(
        self: &Arc<Self>,
        session_id: &str,
        driver: Option<&str>,
        model: &str,
    ) -> Result<(SessionSummary, ModelSwitchMode), String> {
        self.set_runtime_with_options(session_id, driver, model, false)
            .await
    }

    pub async fn set_runtime_with_options(
        self: &Arc<Self>,
        session_id: &str,
        driver: Option<&str>,
        model: &str,
        force: bool,
    ) -> Result<(SessionSummary, ModelSwitchMode), String> {
        let clean = model.trim();
        if clean.is_empty() {
            return Err("Model cannot be empty.".into());
        }
        let requested_driver = match driver.map(str::trim).filter(|d| !d.is_empty()) {
            Some(d) => {
                let norm = d.to_ascii_lowercase();
                if !matches!(norm.as_str(), "agy" | "pi" | "codex") {
                    return Err(format!(
                        "Unsupported interactive session driver '{norm}'. Supported drivers: agy, pi, codex."
                    ));
                }
                Some(norm)
            }
            None => None,
        };

        // Pre-validate against the target harness's catalog before mutating or tearing down any live process.
        let (effective_driver, live_same_agy, live_agy_models) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            if entry.imported_through.is_some()
                && requested_driver
                    .as_ref()
                    .is_some_and(|d| d != &entry.summary.driver)
            {
                return Err("Cannot switch native drivers for an imported conversation".into());
            }
            match entry.summary.status {
                SessionStatus::Running | SessionStatus::WaitingPermission => {
                    return Err(
                        "Cannot switch model while a turn is running; interrupt or wait for completion."
                            .into(),
                    );
                }
                SessionStatus::Starting => {
                    return Err(
                        "Cannot switch model while session is starting; wait for initialization to finish."
                            .into(),
                    );
                }
                _ => {}
            }
            let effective = requested_driver
                .clone()
                .unwrap_or_else(|| entry.summary.driver.clone());
            let mut seen = HashSet::new();
            let mut agy_models = Vec::new();
            if entry.summary.driver.eq_ignore_ascii_case("agy") {
                for opt in &entry.summary.available_models {
                    if seen.insert(opt.id.to_ascii_lowercase()) {
                        agy_models.push(opt.clone());
                    }
                }
            }
            for sid in inner.order.iter().rev() {
                let Some(other) = inner.sessions.get(sid) else {
                    continue;
                };
                if !other.summary.driver.eq_ignore_ascii_case("agy") {
                    continue;
                }
                for opt in &other.summary.available_models {
                    if seen.insert(opt.id.to_ascii_lowercase()) {
                        agy_models.push(opt.clone());
                    }
                }
            }
            let live_same_agy = matches!(entry.runtime, SessionRuntime::Live { .. })
                && effective.eq_ignore_ascii_case("agy")
                && entry.summary.driver.eq_ignore_ascii_case("agy");
            (effective, live_same_agy, agy_models)
        };

        let resolved_model = if force {
            clean.to_string()
        } else {
            let catalog = self
                .catalog
                .list_models_with_probes(
                    live_agy_models.clone(),
                    false,
                    self.launch.pi.prefix_args.is_empty(),
                )
                .await;
            match catalog::validate_model_for_driver(
                &effective_driver,
                clean,
                &live_agy_models,
                &catalog,
                false,
            ) {
                ModelCheck::Resolved(m) | ModelCheck::UnverifiedPassThrough(m) => m,
                // Live agy switches in-place without tearing down the process; let ACP
                // authoritatively validate dynamic model/thought options.
                ModelCheck::Rejected(_) if live_same_agy => clean.to_string(),
                ModelCheck::Rejected(err) => return Err(err),
            }
        };

        enum Target {
            Live(mpsc::Sender<SessionCommand>),
            Detached {
                summary: Box<SessionSummary>,
                reannounce: Option<(PathBuf, String, Option<String>)>,
            },
        }

        let target = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            if entry.imported_through.is_some()
                && requested_driver
                    .as_ref()
                    .is_some_and(|d| d != &entry.summary.driver)
            {
                return Err("Cannot switch native drivers for an imported conversation".into());
            }
            match entry.summary.status {
                SessionStatus::Running | SessionStatus::WaitingPermission => {
                    return Err(
                        "Cannot switch model while a turn is running; interrupt or wait for completion."
                            .into(),
                    );
                }
                SessionStatus::Starting => {
                    return Err(
                        "Cannot switch model while session is starting; wait for initialization to finish."
                            .into(),
                    );
                }
                _ => {}
            }
            match &entry.runtime {
                SessionRuntime::Live { cmd_tx, .. } => Target::Live(cmd_tx.clone()),
                SessionRuntime::Detached => {
                    let was_error = entry.summary.status == SessionStatus::Error;
                    if let Some(ref next_driver) = requested_driver {
                        if !next_driver.eq_ignore_ascii_case(&entry.summary.driver) {
                            entry.summary.driver = next_driver.clone();
                            entry.driver_handle_json = None;
                            entry.summary.available_models.clear();
                            entry.summary.resume_mode = None;
                            entry.resume_mode = None;
                        }
                    }
                    entry.summary.model = Some(resolved_model.clone());
                    entry.summary.last_error = None;
                    if was_error {
                        entry.summary.status = SessionStatus::Hibernated;
                    }
                    if let Some(ref store) = self.store {
                        let epoch = Some(store.daemon_epoch_id().to_string());
                        store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
                    }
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
                        summary: Box::new(entry.summary.clone()),
                        reannounce,
                    }
                }
            }
        };

        match target {
            Target::Detached {
                summary,
                reannounce,
            } => {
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
                let summary = *summary;
                self.emit(
                    session_id,
                    DaemonEvent::SessionUpdated {
                        session: summary.clone(),
                    },
                );
                Ok((summary, ModelSwitchMode::DeferredOnWake))
            }
            Target::Live(cmd_tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                cmd_tx
                    .send(SessionCommand::SetModel {
                        driver: requested_driver,
                        model: resolved_model,
                        reply: reply_tx,
                    })
                    .await
                    .map_err(|_| format!("Session '{session_id}' is no longer running."))?;
                reply_rx.await.map_err(|_| {
                    format!("Session '{session_id}' exited before confirming model switch.")
                })?
            }
        }
    }

    pub fn stop_session(&self, session_id: &str) -> Result<(), String> {
        // Do not let a concurrent wake republish this session after revocation.
        let _wake = self.wake_lock.lock().unwrap();
        let (stop, had_channel, resolved_perms, updated_summary) = {
            let mut inner = self.inner.lock().unwrap();
            inner.previews.remove_session(session_id);
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            let resolved: Vec<String> = entry.pending_permissions.drain().map(|(k, _)| k).collect();
            let updated = if entry.summary.status != SessionStatus::Stopped {
                entry.summary.status = SessionStatus::Stopped;
                Some(entry.summary.clone())
            } else {
                None
            };
            if let Some(ref store) = self.store {
                entry.in_flight_turn_seq = None;
                let epoch = Some(store.daemon_epoch_id().to_string());
                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
            }
            let stop = match &entry.runtime {
                SessionRuntime::Live { stop, .. } => Some(stop.clone()),
                SessionRuntime::Detached => None,
            };
            self.pool.close_session(session_id);
            entry.runtime = SessionRuntime::Detached;
            (stop, entry.summary.channel_id.is_some(), resolved, updated)
        };

        if let Some(stop) = stop {
            stop.cancel();
        }
        if had_channel {
            self.comms.remove_peer(session_id);
        }
        for request_id in resolved_perms {
            self.emit(
                session_id,
                DaemonEvent::SessionPermissionResolved {
                    session_id: session_id.to_string(),
                    request_id,
                },
            );
        }
        if let Some(summary) = updated_summary {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
        Ok(())
    }

    pub(crate) fn delete_channel(
        &self,
        viewer: &str,
        id: &str,
        expected_name: &str,
        archived_at: u64,
    ) -> Result<(), String> {
        let _wake = self.wake_lock.lock().unwrap();
        let removed = {
            let mut inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            self.comms
                .delete_archived(viewer, id, expected_name, archived_at)?;
            let ids: Vec<_> = inner
                .sessions
                .values()
                .filter(|entry| entry.summary.channel_id.as_deref() == Some(id))
                .map(|entry| entry.summary.id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|sid| self.take_session(&mut inner, &sid))
                .collect::<Vec<_>>()
        };
        for entry in removed {
            self.finish_removal(entry);
        }
        Ok(())
    }

    fn reset_entry_in_memory(
        &self,
        inner: &mut SessionsInner,
        session_id: &str,
    ) -> Option<(Option<CancellationToken>, Vec<String>, SessionSummary)> {
        inner.previews.remove_session(session_id);
        self.reply_routes.forget(session_id);
        let entry = inner.sessions.get_mut(session_id)?;
        let stop = match std::mem::replace(&mut entry.runtime, SessionRuntime::Detached) {
            SessionRuntime::Live { stop, .. } => Some(stop),
            SessionRuntime::Detached => None,
        };
        self.pool.close_session(session_id);
        entry.runtime_gen = entry.runtime_gen.saturating_add(1);
        entry.imported_through = None;
        entry.driver_handle_json = None;
        entry.turns.clear();
        entry.in_flight_turn_seq = None;
        entry.interrupted = None;
        entry.resume_mode = None;
        entry.summary.status = SessionStatus::Hibernated;
        entry.summary.last_error = None;
        entry.summary.resume_mode = None;
        entry.summary.interrupted_turn_seq = None;
        entry.summary.last_turn_metrics = None;
        let resolved_perms: Vec<String> =
            entry.pending_permissions.drain().map(|(k, _)| k).collect();
        Some((stop, resolved_perms, entry.summary.clone()))
    }

    fn remove_pi_transcript(&self, session_id: &str) {
        if let Some(path) = self
            .store
            .as_ref()
            .and_then(|s| s.pi_session_path(session_id))
        {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Clear a single agent session's conversation context and leave it hibernated for a clean next wake.
    pub fn reset_session(&self, session_id: &str) -> Result<SessionSummary, String> {
        let _wake = self.wake_lock.lock().unwrap();
        let (stop, resolved_perms, channel_id, summary) = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            match entry.summary.status {
                SessionStatus::Running | SessionStatus::WaitingPermission => {
                    return Err(
                        "Cannot reset context while a turn is running; interrupt or wait for completion."
                            .into(),
                    );
                }
                SessionStatus::Starting => {
                    return Err(
                        "Cannot reset context while session is starting; wait for initialization to finish."
                            .into(),
                    );
                }
                _ => {}
            }
            let ch_id = entry.summary.channel_id.clone();
            if let Some(ref store) = self.store {
                store.reset_session(session_id, SessionStatus::Hibernated, now_ms())?;
            }
            let (stop, resolved_perms, summary) = self
                .reset_entry_in_memory(&mut inner, session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            (stop, resolved_perms, ch_id, summary)
        };

        if let Some(stop) = stop {
            stop.cancel();
        }
        self.remove_pi_transcript(session_id);
        if let Some(ref ch_id) = channel_id {
            self.comms.detach_peer(session_id);
            self.comms.advance_session_cursor(ch_id, session_id);
        }
        for request_id in resolved_perms {
            self.emit(
                session_id,
                DaemonEvent::SessionPermissionResolved {
                    session_id: session_id.to_string(),
                    request_id,
                },
            );
        }
        self.emit(
            session_id,
            DaemonEvent::SessionReset {
                session: summary.clone(),
            },
        );
        Ok(summary)
    }

    /// Local workbench only: wipe messages, Room Env (including Living Brief), documents and imports,
    /// prune extra peers, and reset remaining steward context while preserving room identity & mounts.
    pub(crate) fn reset_channel(
        &self,
        viewer: &str,
        channel_id: &str,
    ) -> Result<(ChannelSummary, Vec<String>, Vec<SessionSummary>), String> {
        let _wake = self.wake_lock.lock().unwrap();
        let (channel, pruned_entries, pruned_ids, reset_stops, reset_perms, reset_summaries) = {
            let mut inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            let mut room_sessions: Vec<(String, AgentRole, SessionStatus)> = Vec::new();
            for sid in &inner.order {
                let Some(entry) = inner.sessions.get(sid) else {
                    continue;
                };
                if entry.summary.channel_id.as_deref() != Some(channel_id) {
                    continue;
                }
                match entry.summary.status {
                    SessionStatus::Running
                    | SessionStatus::WaitingPermission
                    | SessionStatus::Starting => {
                        let handle = entry
                            .summary
                            .handle
                            .as_deref()
                            .unwrap_or(entry.summary.driver.as_str());
                        return Err(format!(
                            "Cannot reset channel while @{handle} is busy; interrupt or wait for completion."
                        ));
                    }
                    _ => {}
                }
                room_sessions.push((sid.clone(), entry.summary.role, entry.summary.status));
            }
            let has_steward = room_sessions
                .iter()
                .any(|(_, role, _)| *role == AgentRole::Steward);
            let mut pruned_ids = Vec::new();
            let mut retained_ids = Vec::new();
            for (sid, role, status) in room_sessions {
                let keep = if has_steward {
                    role == AgentRole::Steward
                } else {
                    status != SessionStatus::Stopped
                };
                if keep {
                    retained_ids.push(sid);
                } else {
                    pruned_ids.push(sid);
                }
            }
            // Commit SQLite + CommsHub first so a storage or access failure leaves sessions untouched.
            let channel = self.comms.reset_channel(
                viewer,
                channel_id,
                &pruned_ids,
                &retained_ids,
                SessionStatus::Hibernated,
            )?;
            let pruned_entries: Vec<SessionEntry> = pruned_ids
                .iter()
                .filter_map(|sid| self.take_session(&mut inner, sid))
                .collect();
            let mut reset_stops = Vec::new();
            let mut reset_perms = Vec::new();
            let mut reset_summaries = Vec::new();
            for sid in &retained_ids {
                if let Some((stop, perms, summary)) = self.reset_entry_in_memory(&mut inner, sid) {
                    if let Some(s) = stop {
                        reset_stops.push(s);
                    }
                    for req in perms {
                        reset_perms.push((sid.clone(), req));
                    }
                    reset_summaries.push(summary);
                }
            }
            (
                channel,
                pruned_entries,
                pruned_ids,
                reset_stops,
                reset_perms,
                reset_summaries,
            )
        };

        for stop in reset_stops {
            stop.cancel();
        }
        for s in &reset_summaries {
            self.remove_pi_transcript(&s.id);
            self.comms.detach_peer(&s.id);
        }
        for (sid, request_id) in reset_perms {
            self.emit(
                &sid,
                DaemonEvent::SessionPermissionResolved {
                    session_id: sid.clone(),
                    request_id,
                },
            );
        }
        for entry in pruned_entries {
            self.finish_removal(entry);
        }
        self.comms.emit_channel_reset(
            channel_id.to_owned(),
            DaemonEvent::ChannelReset {
                channel: channel.clone(),
                pruned_session_ids: pruned_ids.clone(),
                reset_sessions: reset_summaries.clone(),
            },
        );
        Ok((channel, pruned_ids, reset_summaries))
    }

    pub fn remove_session(&self, session_id: &str) -> Result<(), String> {
        self.remove_session_as(RemovalCaller::LocalAdmin, session_id)
    }

    fn remove_session_as(&self, caller: RemovalCaller<'_>, session_id: &str) -> Result<(), String> {
        let _wake = self.wake_lock.lock().unwrap();
        let entry = {
            let mut inner = self.inner.lock().unwrap();
            let unknown = || format!("Unknown session '{session_id}'.");
            if let RemovalCaller::Capability(id) = caller {
                let target = &inner.sessions.get(session_id).ok_or_else(unknown)?.summary;
                let caller = inner.sessions.get(id).map(|entry| &entry.summary);
                if !self.comms.can_remove_session(id, caller, target) {
                    return Err(unknown());
                }
            }
            self.take_session(&mut inner, session_id)
                .ok_or_else(unknown)?
        };

        if let Some(store) = &self.store {
            store.send(StoreOp::DeleteSession(session_id.to_owned()));
        }
        self.finish_removal(entry);
        Ok(())
    }

    fn take_session(&self, inner: &mut SessionsInner, session_id: &str) -> Option<SessionEntry> {
        let entry = inner.sessions.remove(session_id)?;
        inner.order.retain(|id| id != session_id);
        inner.previews.remove_session(session_id);
        self.reply_routes.forget(session_id);
        Some(entry)
    }

    fn finish_removal(&self, entry: SessionEntry) {
        let session_id = entry.summary.id.as_str();
        self.pool.close_session(session_id);
        if let SessionRuntime::Live { stop, .. } = entry.runtime {
            stop.cancel();
        }
        let resolved_perms = entry.pending_permissions.into_keys();
        self.comms.remove_peer(session_id);
        if let Some(channel_id) = entry.summary.channel_id.as_deref() {
            self.comms.retire_room_bindings(channel_id, session_id);
        }
        for request_id in resolved_perms {
            self.emit(
                session_id,
                DaemonEvent::SessionPermissionResolved {
                    session_id: session_id.to_string(),
                    request_id,
                },
            );
        }
        self.emit(
            session_id,
            DaemonEvent::SessionRemoved {
                session_id: session_id.to_string(),
            },
        );
        // Never follow a driver-provided path, a workspace path, or a source transcript.
        if let Some(path) = self
            .store
            .as_ref()
            .and_then(|s| s.pi_session_path(session_id))
        {
            let _ = std::fs::remove_file(path);
        }
    }

    pub fn has_session(&self, session_id: &str) -> bool {
        self.inner.lock().unwrap().sessions.contains_key(session_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn emit_repl_activity(
        &self,
        session_id: &str,
        call_id: String,
        tool_name: String,
        summary: String,
        active: bool,
        code: Option<String>,
        language: Option<String>,
        output: Option<String>,
    ) {
        let (summary, code, output) = (redact(summary), code.map(redact), output.map(redact));
        if !active || output.is_some() {
            let turn_seq = self
                .inner
                .lock()
                .unwrap()
                .sessions
                .get(session_id)
                .map(|e| e.next_turn_seq)
                .unwrap_or(0);
            self.persist_activity(
                session_id,
                turn_seq,
                Some(call_id.clone()),
                tool_name.clone(),
                summary.clone(),
                code.clone(),
                output.clone(),
                false,
            );
        }
        self.emit(
            session_id,
            DaemonEvent::SessionActivity {
                session_id: session_id.to_string(),
                summary,
                active,
                call_id: Some(call_id),
                tool_name: Some(tool_name),
                code,
                language,
                output,
            },
        );
    }

    fn session_visible(&self, caller_id: &str, entry: &SessionEntry) -> bool {
        entry
            .summary
            .channel_id
            .as_deref()
            .is_none_or(|ch| self.comms.can_access_channel(Some(caller_id), ch))
    }

    fn authorize_session(&self, caller_id: &str, id: &str) -> Result<(), String> {
        let inner = self.inner.lock().unwrap();
        if inner
            .sessions
            .get(id)
            .is_some_and(|e| self.session_visible(caller_id, e))
        {
            Ok(())
        } else {
            Err(format!("Unknown session '{id}'."))
        }
    }

    pub fn list_sessions(&self) -> (Vec<SessionSummary>, Vec<PermissionRequest>) {
        self.visible_sessions(None)
    }

    fn visible_sessions(
        &self,
        viewer: Option<&str>,
    ) -> (Vec<SessionSummary>, Vec<PermissionRequest>) {
        let inner = self.inner.lock().unwrap();
        let mut sessions = Vec::with_capacity(inner.order.len());
        let mut pending = Vec::new();
        for id in &inner.order {
            if let Some(entry) = inner.sessions.get(id) {
                if viewer.is_some_and(|id| !self.session_visible(id, entry)) {
                    continue;
                }
                sessions.push(entry.summary.clone());
                let mut perms: Vec<PermissionRequest> = entry
                    .pending_permissions
                    .values()
                    .map(|p| p.request.clone())
                    .collect();
                perms.sort_by(|a, b| a.request_id.cmp(&b.request_id));
                pending.extend(perms);
            }
        }
        (sessions, pending)
    }

    pub fn session_activities(
        &self,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<SessionActivityRecord>, String> {
        if !self.has_session(session_id) {
            return Err(format!("Unknown session '{session_id}'."));
        }
        let Some(ref store) = self.store else {
            return Ok(Vec::new());
        };
        store.load_session_activities(session_id, limit.clamp(1, 500))
    }

    pub fn session_history(
        &self,
        session_id: &str,
    ) -> Result<(SessionSummary, Vec<SessionTurn>), String> {
        let inner = self.inner.lock().unwrap();
        let entry = inner
            .sessions
            .get(session_id)
            .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
        Ok((entry.summary.clone(), entry.turns.clone()))
    }

    pub fn shutdown_all(&self) {
        // Mark shutting down so live backends cancel cleanly without flipping persisted sessions
        // to `Stopped` (next boot reconciles idle -> Hibernated and in-flight -> Interrupted).
        self.shutting_down.store(true, Ordering::SeqCst);
        self.pool.stop_admission();
        let stops: Vec<CancellationToken> = {
            let inner = self.inner.lock().unwrap();
            inner
                .sessions
                .values()
                .filter_map(|entry| match &entry.runtime {
                    SessionRuntime::Live { stop, .. } => Some(stop.clone()),
                    SessionRuntime::Detached => None,
                })
                .collect()
        };
        for stop in stops {
            stop.cancel();
        }
    }

    fn set_status(&self, session_id: &str, status: SessionStatus, last_error: Option<String>) {
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if entry.summary.status == SessionStatus::Stopped && status != SessionStatus::Stopped {
                return;
            }
            entry.summary.status = status;
            entry.summary.last_error = last_error.map(redact);
            if !self.shutting_down.load(Ordering::SeqCst) {
                if let Some(ref store) = self.store {
                    let epoch = Some(store.daemon_epoch_id().to_string());
                    store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
                }
            }
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn is_current_runtime(&self, session_id: &str, runtime_gen: u64) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .is_some_and(|entry| entry.runtime_gen == runtime_gen)
    }

    fn finish_stopped(&self, session_id: &str, runtime_gen: u64) {
        if !self.is_current_runtime(session_id, runtime_gen) {
            return;
        }
        self.clear_pending_permissions(session_id);
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            if !inner
                .sessions
                .get(session_id)
                .is_some_and(|entry| entry.runtime_gen == runtime_gen)
            {
                return;
            }
            inner.previews.remove_session(session_id);
            let entry = inner.sessions.get_mut(session_id).unwrap();
            self.pool.close_session(session_id);
            entry.runtime = SessionRuntime::Detached;
            if self.shutting_down.load(Ordering::SeqCst) {
                return;
            }
            if entry.summary.status == SessionStatus::Stopped {
                return;
            }
            entry.summary.status = SessionStatus::Stopped;
            entry.in_flight_turn_seq = None;
            if let Some(ref store) = self.store {
                let epoch = Some(store.daemon_epoch_id().to_string());
                store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
            }
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn finish_error(&self, session_id: &str, runtime_gen: u64, error: String) {
        if !self.is_current_runtime(session_id, runtime_gen) {
            return;
        }
        self.clear_pending_permissions(session_id);
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if entry.runtime_gen != runtime_gen || entry.summary.status == SessionStatus::Stopped {
                return;
            }
            self.pool.close_session(session_id);
            entry.runtime = SessionRuntime::Detached;
            entry.summary.status = SessionStatus::Error;
            entry.summary.last_error = Some(redact(error));
            entry.in_flight_turn_seq = None;
            if !self.shutting_down.load(Ordering::SeqCst) {
                if let Some(ref store) = self.store {
                    let epoch = Some(store.daemon_epoch_id().to_string());
                    store.send(StoreOp::UpsertSession(entry.to_store_row(epoch)));
                }
            }
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn register_permission(&self, session_id: &str, rpc_id: Value, mut request: PermissionRequest) {
        // Stamp once, before the event and pending snapshot take separate copies.
        request.requested_at_ms = Some(now_ms());
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            entry.pending_permissions.insert(
                request.request_id.clone(),
                PendingPermission {
                    request: request.clone(),
                    rpc_id,
                },
            );
            entry.summary.status = SessionStatus::WaitingPermission;
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        self.emit(
            session_id,
            DaemonEvent::SessionPermissionRequested { request },
        );
    }

    fn clear_pending_permissions(&self, session_id: &str) {
        let resolved: Vec<String> = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            entry.pending_permissions.drain().map(|(k, _)| k).collect()
        };
        for request_id in resolved {
            self.emit(
                session_id,
                DaemonEvent::SessionPermissionResolved {
                    session_id: session_id.to_string(),
                    request_id,
                },
            );
        }
    }

    fn claim_in_flight_turn(&self, session_id: &str, turn_seq: u64) {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return;
        };
        entry.in_flight_turn_seq = Some(turn_seq);
        entry.interrupted = None;
        if let Some(ref store) = self.store {
            store.send(StoreOp::ClaimTurn {
                session_id: session_id.to_string(),
                turn_seq,
                daemon_epoch_id: store.daemon_epoch_id().to_string(),
            });
        }
    }

    fn release_in_flight_turn(&self, session_id: &str) {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return;
        };
        entry.in_flight_turn_seq = None;
        entry.interrupted = None;
        if let Some(ref store) = self.store {
            store.send(StoreOp::ReleaseTurnClaim {
                session_id: session_id.to_string(),
            });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_activity(
        &self,
        session_id: &str,
        turn_seq: u64,
        call_id: Option<String>,
        kind: String,
        summary: String,
        code: Option<String>,
        output: Option<String>,
        is_error: bool,
    ) {
        let inner = self.inner.lock().unwrap();
        if !inner.sessions.contains_key(session_id) {
            return;
        }
        if let Some(ref store) = self.store {
            store.send(StoreOp::InsertActivity {
                session_id: session_id.to_string(),
                turn_seq,
                call_id,
                kind,
                summary,
                code,
                output,
                is_error,
                timestamp_ms: now_ms(),
            });
        }
    }

    fn record_turn(
        &self,
        session_id: &str,
        role: &str,
        text: String,
        audience: TurnAudience,
    ) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return 0;
        };
        entry.next_turn_seq += 1;
        let turn = SessionTurn {
            seq: entry.next_turn_seq,
            role: role.to_string(),
            text: redact(text),
            timestamp_ms: now_ms(),
        };
        let seq = turn.seq;
        entry.turns.push(turn.clone());
        if entry.turns.len() > MAX_SESSION_TURNS {
            let excess = entry.turns.len() - MAX_SESSION_TURNS;
            entry.turns.drain(0..excess);
        }
        if let Some(ref store) = self.store {
            store.send(StoreOp::InsertTurn {
                audience,
                session_id: session_id.to_string(),
                next_turn_seq: entry.next_turn_seq,
                turn,
            });
        }
        seq
    }
}

fn compact_single_line_excerpt(raw: &str, max_chars: usize, fallback: &str) -> String {
    let mut out = String::new();
    let mut chars = 0usize;
    let mut truncated = false;
    for word in raw.split_whitespace() {
        if !out.is_empty() {
            if chars + 1 > max_chars {
                truncated = true;
                break;
            }
            out.push(' ');
            chars += 1;
        }
        for ch in word.chars() {
            if chars >= max_chars {
                truncated = true;
                break;
            }
            out.push(ch);
            chars += 1;
        }
        if truncated {
            break;
        }
    }
    if out.is_empty() {
        fallback.to_string()
    } else if truncated {
        out.push('…');
        out
    } else {
        out
    }
}

pub fn register_session_capabilities(catalog: &crate::capability::CapabilityCatalog) {
    capabilities::register(catalog);
}

pub(crate) fn mentions_handle(body: &str, handle: &str) -> bool {
    let needle = handle.trim();
    if needle.is_empty() {
        return false;
    }
    let body_lower = body.to_ascii_lowercase();
    let needle_lower = needle.to_ascii_lowercase();
    let bytes = body_lower.as_bytes();
    let needle_bytes = needle_lower.as_bytes();

    let mut i = 0;
    let mut in_fence = false;
    let mut inline_ticks: usize = 0;
    let mut at_line_start = true;

    while i < bytes.len() {
        if bytes[i] == b'\n' {
            at_line_start = true;
            // Unclosed inline code spans do not cross blank lines.
            if inline_ticks > 0 && i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                inline_ticks = 0;
            }
            i += 1;
            continue;
        }

        // Handle fenced code blocks (``` at line start, ignoring leading spaces).
        if inline_ticks == 0 && at_line_start {
            let mut ws = i;
            while ws < bytes.len() && (bytes[ws] == b' ' || bytes[ws] == b'\t') {
                ws += 1;
            }
            if ws + 3 <= bytes.len() && &bytes[ws..ws + 3] == b"```" {
                in_fence = !in_fence;
                // Skip to end of fence marker line.
                i = ws + 3;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                at_line_start = false;
                continue;
            }
        }

        if bytes[i] != b' ' && bytes[i] != b'\t' {
            at_line_start = false;
        }

        if in_fence {
            i += 1;
            continue;
        }

        // Handle inline code spans (`...` or ``...``).
        if bytes[i] == b'`' {
            let mut ticks = 0;
            while i + ticks < bytes.len() && bytes[i + ticks] == b'`' {
                ticks += 1;
            }
            if inline_ticks == 0 {
                inline_ticks = ticks;
            } else if ticks == inline_ticks {
                inline_ticks = 0;
            }
            i += ticks;
            continue;
        }

        if inline_ticks == 0 && bytes[i] == b'@' {
            let prev_ok = i == 0 || !is_handle_char(bytes[i - 1]);
            let start = i + 1;
            let end = start + needle_bytes.len();
            if prev_ok && end <= bytes.len() && &bytes[start..end] == needle_bytes {
                let next_ok = end == bytes.len() || !is_handle_char(bytes[end]);
                if next_ok {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

fn is_handle_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'-' || b == b'_'
}

/// Tracks wall-clock phase timings for a single interactive agent turn.
/// Uses active-interval union for `tool_exec_ms` so overlapping tool calls are never double-counted.
struct TurnTimingTracker {
    started_at: Instant,
    ttft_ms: Option<u64>,
    first_text_ms: Option<u64>,
    tool_calls: u32,
    active_tools: HashSet<String>,
    tool_span_started: Option<Instant>,
    tool_exec_ms: u64,
    next_anon_tool: u64,
}

impl TurnTimingTracker {
    fn new(started_at: Instant) -> Self {
        Self {
            started_at,
            ttft_ms: None,
            first_text_ms: None,
            tool_calls: 0,
            active_tools: HashSet::new(),
            tool_span_started: None,
            tool_exec_ms: 0,
            next_anon_tool: 0,
        }
    }

    fn elapsed_ms(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.started_at).as_millis() as u64
    }

    fn on_delta(&mut self, now: Instant) {
        let ms = self.elapsed_ms(now);
        if self.ttft_ms.is_none() {
            self.ttft_ms = Some(ms);
        }
        if self.first_text_ms.is_none() {
            self.first_text_ms = Some(ms);
        }
    }

    fn on_activity(
        &mut self,
        now: Instant,
        call_id: Option<&str>,
        tool_name: Option<&str>,
        active: bool,
    ) {
        if is_thought_activity(call_id, tool_name)
            || call_id == Some("plan")
            || tool_name == Some("plan")
        {
            return;
        }
        if active {
            if tool_name.is_none() && call_id.is_none() {
                return;
            }
            if self.ttft_ms.is_none() {
                self.ttft_ms = Some(self.elapsed_ms(now));
            }
            let key = match call_id {
                Some(id) if !id.is_empty() => id.to_string(),
                _ => {
                    self.next_anon_tool += 1;
                    format!("anon-{}", self.next_anon_tool)
                }
            };
            if self.active_tools.insert(key) {
                self.tool_calls += 1;
                if self.active_tools.len() == 1 {
                    self.tool_span_started = Some(now);
                }
            }
        } else {
            if let Some(id) = call_id {
                self.active_tools.remove(id);
            } else {
                self.active_tools.clear();
            }
            if self.active_tools.is_empty() {
                if let Some(span_start) = self.tool_span_started.take() {
                    self.tool_exec_ms = self.tool_exec_ms.saturating_add(
                        now.saturating_duration_since(span_start).as_millis() as u64,
                    );
                }
            }
        }
    }

    fn finish(mut self, now: Instant, turn_seq: u64, init_ms: Option<u64>) -> TurnMetrics {
        if let Some(span_start) = self.tool_span_started.take() {
            self.tool_exec_ms = self
                .tool_exec_ms
                .saturating_add(now.saturating_duration_since(span_start).as_millis() as u64);
        }
        let turn_total_ms = self.elapsed_ms(now);
        TurnMetrics {
            turn_seq,
            init_ms,
            ttft_ms: self.ttft_ms,
            first_text_ms: self.first_text_ms,
            tool_calls: self.tool_calls,
            tool_exec_ms: self.tool_exec_ms.min(turn_total_ms),
            turn_total_ms,
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
