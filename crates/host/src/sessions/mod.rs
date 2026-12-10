//! Durable interactive agent protocol sessions (`sessions/*` and daemon `Session*` RPC).

pub mod agy_acp;
pub mod capabilities;
pub mod codex_app;
pub mod driver;
pub mod pi_rpc;
#[cfg(all(test, unix))]
mod tests;

use self::agy_acp::AgyLaunchConfig;
use self::driver::{
    enrich_error, InteractiveBackend, InteractiveLaunchConfig, InteractiveSpawnEnv, SessionEvent,
};
use crate::comms::{CommsHub, OpenChannelOpts, PushGuard};
use cant_protocol::daemon::{
    AgentRole, ChannelNotice, DaemonEvent, PermissionRequest, SessionStatus, SessionSummary,
    SessionTurn,
};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_SESSION_TURNS: usize = 500;

#[derive(Debug, Clone, Default)]
pub struct StartSessionOpts {
    pub driver: String,
    pub cwd: String,
    pub model: Option<String>,
    pub channel: Option<String>,
    pub handle: Option<String>,
    pub parent_session_id: Option<String>,
    pub system_prompt: Option<String>,
    pub role: AgentRole,
}

enum SessionCommand {
    Prompt {
        prompt: String,
        reply_to_channel: bool,
    },
}

struct PendingPermission {
    request: PermissionRequest,
    rpc_id: Value,
}

struct SessionEntry {
    summary: SessionSummary,
    turns: Vec<SessionTurn>,
    next_turn_seq: u64,
    cmd_tx: mpsc::Sender<SessionCommand>,
    perm_reply_tx: mpsc::UnboundedSender<(Value, Option<String>)>,
    cancel_tx: mpsc::UnboundedSender<()>,
    stop: CancellationToken,
    pending_permissions: HashMap<String, PendingPermission>,
}

#[derive(Default)]
struct SessionsInner {
    sessions: HashMap<String, SessionEntry>,
    order: Vec<String>,
}

pub struct SessionManager {
    comms: Arc<CommsHub>,
    launch: InteractiveLaunchConfig,
    event_tx: broadcast::Sender<(String, DaemonEvent)>,
    router_started: AtomicBool,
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
        let (event_tx, _) = broadcast::channel(512);
        Self {
            comms,
            launch,
            event_tx,
            router_started: AtomicBool::new(false),
            inner: Mutex::new(SessionsInner::default()),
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
                return Some(ch.clone());
            }
            cur = parent.summary.parent_session_id.as_deref();
        }
        None
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<(String, DaemonEvent)> {
        self.event_tx.subscribe()
    }

    fn emit(&self, session_id: &str, event: DaemonEvent) {
        let _ = self.event_tx.send((session_id.to_string(), event));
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
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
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
                }
            }
        });
    }

    fn route_channel_notice(&self, recipient_sid: &str, notice: ChannelNotice) {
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
                } else if !inner.sessions.contains_key(&notice.from) {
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
            entry.cmd_tx.clone()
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
            reply_to_channel: true,
        });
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
            "Room conventions:\n\
             - Replies auto-post to this room — do not call `channels/send` to reply (use it only for mid-turn updates or other rooms).\n\
             - Only `@mention` another agent when you intentionally want to wake them (mentions inside markdown code spans/fences are ignored).\n\
             - Shared Room Env (`room/*`): keep chat focused on conversation; publish reusable datasets/checks via `(room/def ...)` / `(room/share ...)` and consume via `(room/use 'ns/name)` or `(room/get ...)`. Updates arrive automatically as `[room-env ...]` deltas with `! stale-read:` warnings. Use `(room/watch ...)` for opt-in reactive wakeups.\n\
             - Workbench UI (`ui/*`, when attached): inspect `(capabilities/list #:namespace \"ui\")` to live-reconfigure panes, split ratios, layout presets, sidebar, Brief drawer, tabs, and views.\n\
             - Full Steel, Room Env, and channel recipes: read the `cant-steel` skill (`references/room-env.md` and `references/channels.md`)."
                .into(),
        );
        if role == AgentRole::Steward {
            header.push(
                "Steward role (Player-Coach):\n\
                 - Execute quick single-thread questions/edits directly (no unnecessary middleman hop).\n\
                 - For fast silent read-only exploration, use lightweight research subagents; for parallel edits, cross-driver work (`codex`/`pi`/`agy`), or work the human should inspect in `Lanes`/`Inspector`/`room/*`, spawn headless Cant workers (`sessions/start` without `#:channel`) and coordinate via `room/*` + `(room/watch ...)`.\n\
                 - Do not post filler 'still waiting' replies while workers run — update `room/digest` silently and reply once results are ready.\n\
                 - Keep `room/digest` crisp via `(steward/digest! ...)`: short workstream `id` (1–2 words), single-line `summary`; prune completed workstreams when starting a new task or clear with `(room/del \"room/digest\")` when finished.\n\
                 - Escalate a specialist to a visible `RoomPeer` (`sessions/start #:channel ...`) only when the human benefits from conversing with them directly."
                    .into(),
            );
        }
        if let Ok(snap) = self.comms.room_env_snapshot(Some(session_id), channel_id) {
            if !snap.bindings.is_empty() {
                let mut lines = vec![format!(
                    "Active Room Env manifest (rev r{}, {} bindings):",
                    snap.rev,
                    snap.bindings.len()
                )];
                for b in snap.bindings.iter().take(20) {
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
                if snap.bindings.len() > 20 {
                    lines.push(format!(
                        "  … and {} more via `(room/list)`",
                        snap.bindings.len() - 20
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
            entry.cmd_tx.clone()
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
            prompt,
            reply_to_channel: true,
        });
    }

    pub async fn start_session(
        self: &Arc<Self>,
        opts: StartSessionOpts,
    ) -> Result<SessionSummary, String> {
        let driver = opts.driver.trim().to_ascii_lowercase();
        if !matches!(driver.as_str(), "agy" | "pi" | "codex") {
            return Err(format!(
                "Unsupported interactive session driver '{driver}'. Supported drivers: agy, pi, codex."
            ));
        }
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

        let session_id = format!("sess_{}", &Uuid::new_v4().simple().to_string()[..12]);

        let mut channel_id = None;
        let mut resolved_handle = requested_handle.clone();
        let mut push_guard: Option<PushGuard> = None;

        if let Some(ch_ref) = requested_channel {
            self.ensure_channel_router();
            self.comms.touch_peer(
                &session_id,
                &cwd_path,
                InteractiveBackend::harness_kind(&driver),
            );
            if let Some(ref h) = requested_handle {
                match self
                    .comms
                    .announce(&session_id, &cwd_path, Some(h), None, None)
                {
                    Ok(peer) => {
                        resolved_handle = Some(peer.handle);
                    }
                    Err(e) => {
                        self.comms.remove_peer(&session_id);
                        return Err(e);
                    }
                }
            } else {
                let peer = self.comms.peer_me(&session_id, &cwd_path);
                resolved_handle = Some(peer.handle);
            }

            let joined = match self.comms.join_channel(&session_id, &cwd_path, &ch_ref) {
                Ok(ch) => Ok(ch),
                Err(_) if ch_ref.starts_with('#') => self
                    .comms
                    .open_channel(
                        &session_id,
                        &cwd_path,
                        OpenChannelOpts {
                            name: Some(ch_ref.clone()),
                            ..Default::default()
                        },
                    )
                    .map(|res| res.channel),
                Err(e) => Err(e),
            };
            match joined {
                Ok(ch) => {
                    channel_id = Some(ch.id);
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
        });
        let spawn_env = InteractiveSpawnEnv {
            session_id: session_id.clone(),
            room_channel: inherited_room_channel,
            model: model.clone(),
            system_prompt: system_prompt.clone(),
        };
        let proc = match InteractiveBackend::spawn(&driver, &self.launch, &cwd_path, &spawn_env) {
            Ok(p) => p,
            Err(e) => {
                drop(push_guard);
                if channel_id.is_some() {
                    self.comms.remove_peer(&session_id);
                }
                return Err(e);
            }
        };

        let summary = SessionSummary {
            id: session_id.clone(),
            driver,
            cwd: cwd_trimmed.to_string(),
            model: model.clone(),
            channel_id: channel_id.clone(),
            handle: resolved_handle.clone(),
            parent_session_id,
            role,
            status: SessionStatus::Starting,
            last_error: None,
        };

        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (perm_reply_tx, perm_reply_rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();

        {
            let mut inner = self.inner.lock().unwrap();
            inner.order.push(session_id.clone());
            inner.sessions.insert(
                session_id.clone(),
                SessionEntry {
                    summary: summary.clone(),
                    turns: Vec::new(),
                    next_turn_seq: 0,
                    cmd_tx,
                    perm_reply_tx,
                    cancel_tx,
                    stop: stop.clone(),
                    pending_permissions: HashMap::new(),
                },
            );
        }

        self.emit(
            &session_id,
            DaemonEvent::SessionUpdated {
                session: summary.clone(),
            },
        );

        let mgr = Arc::clone(self);
        tokio::spawn(async move {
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
            )
            .await;
        });

        Ok(summary)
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
    ) {
        if let Err(err) = proc.initialize(&cwd_path, &spawn_env, &stop).await {
            let stderr = proc.shutdown().await;
            drop(push_guard);
            if channel_id.is_some() {
                self.comms.remove_peer(&session_id);
            }
            if stop.is_cancelled() {
                self.finish_stopped(&session_id);
            } else {
                self.finish_error(&session_id, enrich_error(err, &stderr));
            }
            return;
        }

        self.set_status(&session_id, SessionStatus::Idle, None);
        let mut primer_sent = false;

        loop {
            let cmd = tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                    Some(c) => c,
                    None => break,
                },
            };

            match cmd {
                SessionCommand::Prompt {
                    prompt,
                    reply_to_channel,
                } => {
                    while cancel_rx.try_recv().is_ok() {}
                    self.record_turn(&session_id, "user", prompt.clone());
                    self.set_status(&session_id, SessionStatus::Running, None);

                    let effective_prompt = if !primer_sent {
                        primer_sent = true;
                        if let Some(ref ch_id) = channel_id {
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
                        }
                    } else {
                        prompt.clone()
                    };

                    let mut turn_outcome: Option<(String, String, Option<String>)> = None;
                    let turn_res = proc
                        .run_turn(
                            &session_id,
                            handle.as_deref(),
                            &effective_prompt,
                            &mut perm_reply_rx,
                            &mut cancel_rx,
                            &stop,
                            |ev| match ev {
                                SessionEvent::Delta(text) => {
                                    self.emit(
                                        &session_id,
                                        DaemonEvent::SessionDelta {
                                            session_id: session_id.clone(),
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
                                    turn_outcome = Some((assistant_text, stop_reason, error));
                                }
                            },
                        )
                        .await;

                    self.clear_pending_permissions(&session_id);

                    match turn_res {
                        Ok(()) => {
                            if let Some((assistant_text, _stop_reason, error)) = turn_outcome {
                                if !assistant_text.is_empty() {
                                    self.record_turn(
                                        &session_id,
                                        "assistant",
                                        assistant_text.clone(),
                                    );
                                    if reply_to_channel {
                                        if let Some(ref ch_id) = channel_id {
                                            let _ = self.comms.send_message(
                                                &session_id,
                                                &cwd_path,
                                                ch_id,
                                                assistant_text,
                                            );
                                        }
                                    }
                                }
                                self.set_status(&session_id, SessionStatus::Idle, error);
                            } else {
                                self.set_status(&session_id, SessionStatus::Idle, None);
                            }
                        }
                        Err(err) => {
                            let stderr = proc.shutdown().await;
                            drop(push_guard);
                            if channel_id.is_some() {
                                self.comms.remove_peer(&session_id);
                            }
                            if stop.is_cancelled() {
                                self.finish_stopped(&session_id);
                            } else {
                                self.finish_error(&session_id, enrich_error(err, &stderr));
                            }
                            return;
                        }
                    }
                }
            }
        }

        let _ = proc.shutdown().await;
        drop(push_guard);
        if channel_id.is_some() {
            self.comms.remove_peer(&session_id);
        }
        self.finish_stopped(&session_id);
    }

    pub async fn prompt(&self, session_id: &str, prompt: String) -> Result<(), String> {
        if prompt.trim().is_empty() {
            return Err("Prompt cannot be empty.".into());
        }
        let cmd_tx = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            ) {
                return Err(format!(
                    "Session '{session_id}' is not active (status: {:?}).",
                    entry.summary.status
                ));
            }
            entry.cmd_tx.clone()
        };
        cmd_tx
            .send(SessionCommand::Prompt {
                prompt,
                reply_to_channel: false,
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
            (entry.perm_reply_tx.clone(), pending.rpc_id, updated)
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
            (
                entry.cancel_tx.clone(),
                entry.perm_reply_tx.clone(),
                cancelled,
                updated,
            )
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

        let resolved = if channel_id.is_some() {
            let peer = self
                .comms
                .announce(session_id, &cwd, Some(clean), None, None)?;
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

    pub fn stop_session(&self, session_id: &str) -> Result<(), String> {
        let (stop, had_channel, resolved_perms, updated_summary) = {
            let mut inner = self.inner.lock().unwrap();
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
            (
                entry.stop.clone(),
                entry.summary.channel_id.is_some(),
                resolved,
                updated,
            )
        };

        stop.cancel();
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

    pub fn list_sessions(&self) -> (Vec<SessionSummary>, Vec<PermissionRequest>) {
        let inner = self.inner.lock().unwrap();
        let mut sessions = Vec::with_capacity(inner.order.len());
        let mut pending = Vec::new();
        for id in &inner.order {
            if let Some(entry) = inner.sessions.get(id) {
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
        let ids: Vec<String> = {
            let inner = self.inner.lock().unwrap();
            inner.order.clone()
        };
        for id in ids {
            let _ = self.stop_session(&id);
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
            entry.summary.last_error = last_error;
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn finish_stopped(&self, session_id: &str) {
        self.clear_pending_permissions(session_id);
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if entry.summary.status == SessionStatus::Stopped {
                return;
            }
            entry.summary.status = SessionStatus::Stopped;
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn finish_error(&self, session_id: &str, error: String) {
        self.clear_pending_permissions(session_id);
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if entry.summary.status == SessionStatus::Stopped {
                return;
            }
            entry.summary.status = SessionStatus::Error;
            entry.summary.last_error = Some(error);
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn register_permission(&self, session_id: &str, rpc_id: Value, request: PermissionRequest) {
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

    fn record_turn(&self, session_id: &str, role: &str, text: String) {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return;
        };
        entry.next_turn_seq += 1;
        entry.turns.push(SessionTurn {
            seq: entry.next_turn_seq,
            role: role.to_string(),
            text,
            timestamp_ms: now_ms(),
        });
        if entry.turns.len() > MAX_SESSION_TURNS {
            let excess = entry.turns.len() - MAX_SESSION_TURNS;
            entry.turns.drain(0..excess);
        }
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

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
