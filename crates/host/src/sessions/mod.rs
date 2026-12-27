//! Durable interactive agent protocol sessions (`sessions/*` and daemon `Session*` RPC).

pub mod agy_acp;
mod bounce;
pub mod capabilities;
pub mod catalog;
pub mod codex_app;
pub(crate) mod compaction;
mod compute;
mod coordination;
use crate::comms::coordination::{
    ChildHandoff, Coordination, InterruptedChild, InterruptedSelf, NoticeKey,
};
use coordination::{
    BootCandidate, InterruptedTurn, NoticeClaim, NoticeKind, RecoveryPhase, WakeIntent,
};
mod documents;
mod drain;
mod janet;
use cant_protocol::daemon::DrainPhase;
use drain::{Drain, Phase, Ticket};
pub(crate) use drain::{Ticket as DrainTicket, REPL_RESPONSE};
pub(crate) use janet::JanetObservation;
pub mod driver;
pub mod pi_rpc;
mod preludes;
pub use preludes::encode_janet_mounts;
pub use preludes::encode_janet_mounts as encode_mounts;
pub use preludes::validate_mounts;
mod previews;
#[cfg(test)]
pub(crate) use previews::local_kea_id;
pub(crate) mod reply_routes;
pub mod skills;
#[cfg(all(test, unix))]
pub(crate) mod tests;
mod upgrade;
pub(crate) use upgrade::UpgradeTarget;

use self::agy_acp::AgyLaunchConfig;
use self::catalog::{ModelCatalogCache, ModelCheck};
pub(crate) use self::documents::DocumentCaller;
use self::driver::{
    enrich_error, is_thought_activity, DriverSessionHandle, InteractiveBackend, InteractiveDriver,
    InteractiveLaunchConfig, InteractiveSpawnEnv, SessionEvent, SetModelError,
};
use crate::comms::{
    ChannelUpdate, CommsHub, HandleScope, ManagedExit, PushGuard, SessionAdmission,
};
use crate::comms::{
    DeferReason, DeliveryOutcome, DeliveryReport, NotAddressedReason, TurnDisposition,
};
use crate::config::GuestId;
use crate::jobs::JobManager;
use crate::language::{Language, Managed, PromptSyntax};
use crate::now_ms;
use crate::pool::runtime::{redact, PoolRuntime, SettlementRx, STOP_SETTLE_TIMEOUT};
use crate::store::{CompactionCeilingKey, CompactionCeilingRow, SessionRow, StateStore, StoreOp};
use cant_protocol::daemon::{
    AgentRole, Backend, BackendChange, BackendPin, BackendSettings, CatalogModel, ChannelMessage,
    ChannelSummary, CompactionCeilingSource, ContextUsage, ContextUsageSource, CwdSwitchMode,
    DaemonEvent, HarnessKind, ModelOption, ModelSwitchMode, PermissionRequest, ReplToolResponse,
    ResumeMode, SessionActivityRecord, SessionStatus, SessionSummary, SessionTurn, TurnMetrics,
};
use cant_protocol::display::Display;
use serde_json::Value;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const SESSION_INBOX_CAPACITY: usize = 64;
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TurnAudience {
    Room,
    Coordination,
    /// Source-scoped coordination, including on an explicit retry.
    Direct,
}

impl TurnAudience {
    fn from_sender(sessions: &SessionsInner, sender: &str) -> Self {
        if sessions.sessions.contains_key(sender) {
            Self::Coordination
        } else {
            Self::Room
        }
    }

    fn instruction(
        self,
        room: &str,
        role: AgentRole,
        language: crate::language::Language,
    ) -> Option<String> {
        Some(match self {
            Self::Direct => return None,
            Self::Room => format!("[room reply · {room}] Your answer posts automatically. Do not send it twice."),
            Self::Coordination if role == AgentRole::Peer => format!(
                "[coordination · {room}] Internal peer turn. Your answer stays in session history. \
                 Report questions, blockers and results through your watched status, not room chat. \
                 Do not send a separate message or mention."
            ),
            Self::Coordination => format!(
                "[coordination · {room}] Your answer stays in session history, not chat. No routine acknowledgment. \
                 If the human needs a result, decision, material disagreement or failure, deliberately send a concise message to {room} using the {send} capability.",
                send = language.prompt_syntax().channel_send(),
            ),
        })
    }
}

#[test]
fn peer_coordination_does_not_invite_room_posts() {
    let instruction = |role| {
        TurnAudience::Coordination
            .instruction("demo", role, crate::language::JANET)
            .unwrap()
    };
    let peer = instruction(AgentRole::Peer);
    assert!(peer.contains("watched status"));
    assert!(!peer.contains("channels/send"));
    assert!(instruction(AgentRole::Steward).contains("channels/send"));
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

struct Admitted {
    command: SessionCommand,
    ticket: Ticket,
}

struct FailoverRetry {
    turn_seq: u64,
    origin: NoticeKind,
    before: Option<u64>,
}

struct FailoverOrigin {
    turn_seq: u64,
    from_driver: &'static str,
    from_model: Option<String>,
    to_driver: &'static str,
    to_model: String,
    quota_code: &'static str,
    handoff_stamp: TurnStamp,
}

struct Handoff {
    init: Ticket,
    pending: Vec<Admitted>,
    overflow: Reservations,
    failover_origin: Option<Box<FailoverOrigin>>,
}

impl Handoff {
    // Called under the admission gate after the old sender is fenced.
    fn drain(init: Ticket, inbox: &mut mpsc::Receiver<Admitted>, overflow: Reservations) -> Self {
        let mut pending = Vec::new();
        while let Ok(command) = inbox.try_recv() {
            pending.push(command);
        }
        Self {
            init,
            pending,
            overflow,
            failover_origin: None,
        }
    }
}

enum SessionCommand {
    Coordinate(NoticeKey),
    Prompt {
        source_seq: Option<u64>,
        prompt: String,
        audience: TurnAudience,
        failover_retry: Option<FailoverRetry>,
    },
    SetModel {
        driver: Option<InteractiveDriver>,
        model: String,
        reply: oneshot::Sender<Result<(SessionSummary, ModelSwitchMode), String>>,
    },
    Bounce {
        guard: Box<bounce::Guard>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Rotate {
        checkpoint_id: String,
    },
    SetCwd {
        cwd: String,
        reply: oneshot::Sender<SetCwdResult>,
    },
}

type SetCwdResult = Result<(SessionSummary, CwdSwitchMode), String>;

struct KeptLiveSetCwd {
    proc: InteractiveBackend,
    push_guard: Option<PushGuard>,
    result: SetCwdResult,
}

enum LiveSetCwdOutcome {
    Detached(Box<SetCwdResult>),
    Kept(Box<KeptLiveSetCwd>),
}

enum RestartReason {
    SetModel {
        driver: Option<InteractiveDriver>,
        model: String,
    },
    Bounce,
}

#[derive(Debug, Clone)]
pub(crate) struct PendingRotation {
    pub checkpoint_id: Option<String>,
    pub cwd_change: bool,
}

struct PendingPermission {
    request: PermissionRequest,
    rpc_id: Value,
}

struct ParentStewardTarget {
    parent_session_id: String,
    parent_handle: Option<String>,
}

/// Also fences reviewed operations across daemon restarts and SID reuse.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Incarnation(Uuid);

impl Default for Incarnation {
    fn default() -> Self {
        Self(Uuid::new_v4())
    }
}

#[derive(Default)]
struct SessionRuntime {
    // Session IDs can be reused and an explicit stop need not bump generation.
    incarnation: Incarnation,
    // Retain the generation even while detached: late exits must not close a newer writer.
    generation: u64,
    live: Option<LiveSession>,
    janet_launch: Option<janet::Published>,
    turn: TurnState,
    auto_paused: bool,
    /// Queued inputs parked while a rotated driver process shuts down; cleared on reset/stop
    /// and adopted cleanly if a competing wake attaches before shutdown finishes.
    rotating_handoff: Option<Reservations>,
}

#[derive(Default, Clone, Copy)]
enum TurnState {
    #[default]
    Idle,
    InFlight(u64),
    // A queued retry is not a durable replacement until its turn claim commits.
    RetryStarting(InterruptedTurn),
    RecoveryOnly {
        parked: InterruptedTurn,
        phase: RecoveryPhase,
    },
    Interrupted {
        seq: u64,
        audience: TurnAudience,
    },
}

// Live drain tickets hold only keys. The inbox, not a writer generation,
// still owns each input until its claim commits.
type Reservations = std::collections::VecDeque<Admitted>;

struct LiveSession {
    queued: HashSet<NoticeKey>,
    overflow: Reservations,
    overflow_ready: Arc<tokio::sync::Notify>,
    cmd_tx: mpsc::Sender<Admitted>,
    perm_reply_tx: mpsc::UnboundedSender<(Value, Option<String>)>,
    cancel_tx: mpsc::UnboundedSender<()>,
    stop: CancellationToken,
}

struct Inbox {
    overflow_ready: Arc<tokio::sync::Notify>,
    cmd_rx: mpsc::Receiver<Admitted>,
    perm_reply_rx: mpsc::UnboundedReceiver<(Value, Option<String>)>,
    cancel_rx: mpsc::UnboundedReceiver<()>,
    stop: CancellationToken,
}

impl SessionRuntime {
    fn attach(&mut self, retry: Option<Admitted>) -> Inbox {
        self.auto_paused = false;
        let (cmd_tx, cmd_rx) = mpsc::channel(SESSION_INBOX_CAPACITY);
        let (perm_reply_tx, perm_reply_rx) = mpsc::unbounded_channel();
        let (cancel_tx, cancel_rx) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let mut queued = HashSet::new();
        let first = retry.as_ref().map(|cmd| &cmd.command);
        if let Some(SessionCommand::Coordinate(key)) = first {
            queued.insert(key.clone());
        }
        if let TurnState::Interrupted { seq, audience } = self.turn {
            let parked = InterruptedTurn { seq, audience };
            self.turn = match first {
                Some(SessionCommand::Coordinate(_)) => TurnState::RecoveryOnly {
                    parked,
                    phase: RecoveryPhase::Starting,
                },
                Some(SessionCommand::Prompt { .. }) => TurnState::RetryStarting(parked),
                _ => TurnState::Idle,
            };
        }
        if let Some(command) = retry {
            cmd_tx.try_send(command).expect("empty inbox");
        }
        {
            self.janet_launch = None;
        }
        self.generation = self.generation.saturating_add(1);
        let overflow_ready = Arc::new(tokio::sync::Notify::new());
        self.live = Some(LiveSession {
            queued,
            overflow: Reservations::new(),
            overflow_ready: overflow_ready.clone(),
            cmd_tx,
            perm_reply_tx,
            cancel_tx,
            stop: stop.clone(),
        });
        Inbox {
            overflow_ready,
            cmd_rx,
            perm_reply_rx,
            cancel_rx,
            stop,
        }
    }

    fn take_live(&mut self) -> Option<LiveSession> {
        {
            self.janet_launch = None;
        }
        self.live.take()
    }

    fn active(&self) -> bool {
        self.live
            .as_ref()
            .is_some_and(|live| !live.stop.is_cancelled())
    }

    fn commands(&self) -> Option<mpsc::Sender<Admitted>> {
        self.live.as_ref().map(|live| live.cmd_tx.clone())
    }
}

#[derive(Clone, Copy)]
struct TurnStamp {
    generation: u64,
    seq: u64,
    audience: TurnAudience,
    origin: NoticeKind,
    // Room revision at turn start; None excludes parent handoff.
    before: Option<u64>,
}

impl SessionRuntime {
    fn owns(&self, stamp: TurnStamp) -> bool {
        self.generation == stamp.generation
            && matches!(self.turn,
            TurnState::InFlight(seq) | TurnState::RecoveryOnly{phase:RecoveryPhase::Running(seq),..} if seq==stamp.seq)
    }
}

enum TurnEnd {
    Complete {
        renew: bool,
        metrics: TurnMetrics,
        progress: String,
        text: String,
        error: Option<String>,
    },
    Failed(String),
}

enum RuntimeEnd {
    Uncommitted(TurnStamp),
    Stopped,
    Error(String),
}

/// Provenance of the summary's exact usage, not of the last attached process.
/// Model/window live on the sample itself. Hydrated history has no such proof.
#[derive(Clone, PartialEq, Eq)]
struct SampleOrigin {
    handle_json: String,
    version: String,
}

impl SampleOrigin {
    fn new(handle: Option<&str>, version: &str) -> Option<Self> {
        let handle = handle.filter(|h| !h.is_empty())?;
        (!version.is_empty() && version != compaction::UNKNOWN_DRIVER_VERSION).then(|| Self {
            handle_json: handle.to_owned(),
            version: version.to_owned(),
        })
    }
}

struct SessionEntry {
    repl_guest: Option<GuestId>,
    imported_through: Option<u64>,
    summary: SessionSummary,
    turns: Vec<SessionTurn>,
    next_turn_seq: u64,
    system_prompt: Option<String>,
    driver_handle_json: Option<String>,
    resume_mode: Option<String>,
    created_at: u64,
    runtime: SessionRuntime,
    pending_permissions: HashMap<String, PendingPermission>,
    pending_rotation: Option<PendingRotation>,
    checkpoint_seed_pending: bool,
    sample_origin: Option<SampleOrigin>,
}

impl SessionEntry {
    fn trim_history(turns: &mut Vec<SessionTurn>, parked: Option<u64>) {
        // A long series of recoveries must never push the original retry out
        // of the in-memory history, including when rehydrating after a crash.
        let excess = turns.len().saturating_sub(MAX_SESSION_TURNS);
        if excess == 0 {
            return;
        }
        if let Some(i) = turns[..excess].iter().position(|t| Some(t.seq) == parked) {
            turns.swap(0, i);
            turns.drain(1..=excess);
        } else {
            turns.drain(..excess);
        }
    }

    /// Idle between turns: settled jobs wait for a wake instead of the next eval.
    fn awaits_jobs(&self) -> bool {
        !self.runtime.auto_paused
            && matches!(self.runtime.turn, TurnState::Idle)
            && matches!(
                self.summary.status,
                SessionStatus::Idle | SessionStatus::Hibernated
            )
    }

    fn persist(&self, store: Option<&StateStore>) {
        if let Some(store) = store {
            let epoch = Some(store.daemon_epoch_id().to_owned());
            store.send(StoreOp::UpsertSession(Box::new(self.to_store_row(epoch))));
        }
    }

    // Called both before the asynchronous catalog probe and again at the mutation boundary.
    fn check_switch(&self, requested_driver: Option<InteractiveDriver>) -> Result<(), String> {
        self.runtime.ensure_available()?;
        if self.imported_through.is_some()
            && requested_driver
                .as_ref()
                .is_some_and(|d| d.name() != self.summary.driver)
        {
            return Err("Cannot switch native drivers for an imported conversation".into());
        }
        match self.summary.status {
            SessionStatus::Running | SessionStatus::WaitingPermission => Err(
                "Cannot switch model while a turn is running; interrupt or wait for completion."
                    .into(),
            ),
            SessionStatus::Starting => Err(
                "Cannot switch model while session is starting; wait for initialization to finish."
                    .into(),
            ),
            _ => Ok(()),
        }
    }

    fn set_driver_handle(&mut self, handle: Option<String>) {
        if self.driver_handle_json != handle {
            self.runtime.janet_launch = None;
        }
        self.driver_handle_json = handle;
    }

    fn change_model(&mut self, driver: Option<InteractiveDriver>, model: String) {
        if let Some(driver) =
            driver.filter(|d| !d.name().eq_ignore_ascii_case(&self.summary.driver))
        {
            self.summary.driver = driver.name().into();
            self.set_driver_handle(None);
            self.summary.available_models.clear();
            self.summary.resume_mode = None;
            self.resume_mode = None;
            self.summary.context_usage = None;
        }
        self.sample_origin = None;
        if self.summary.model.as_ref() != Some(&model) {
            self.summary.context_usage = None;
        }
        self.runtime.auto_paused = false;
        self.summary.model = Some(model);
        self.summary.last_error = None;
    }

    fn to_store_row(&self, daemon_epoch_id: Option<String>) -> SessionRow {
        let (in_flight_turn_seq, interrupted_turn_seq) = match self.runtime.turn {
            TurnState::RecoveryOnly { parked, phase } => (
                match phase {
                    RecoveryPhase::Starting => None,
                    RecoveryPhase::Running(seq) => Some(seq),
                },
                Some(parked.seq),
            ),
            TurnState::Idle => (None, None),
            TurnState::InFlight(seq) => (Some(seq), None),
            TurnState::Interrupted { seq, .. }
            | TurnState::RetryStarting(InterruptedTurn { seq, .. }) => (None, Some(seq)),
        };
        SessionRow {
            repl_guest: self.repl_guest,
            summary: self.summary.clone(),
            daemon_epoch_id,
            driver_handle_json: self.driver_handle_json.clone(),
            in_flight_turn_seq,
            interrupted_turn_seq,
            resume_mode: self.resume_mode.clone(),
            system_prompt: self.system_prompt.clone(),
            checkpoint_seed_pending: self.checkpoint_seed_pending,
            next_turn_seq: self.next_turn_seq,
            created_at: self.created_at,
            updated_at: now_ms(),
        }
    }
}

#[derive(Default)]
struct SessionsInner {
    recovery: coordination::BootRecovery,
    sessions: HashMap<String, SessionEntry>,
    previews: previews::Previews,
    order: Vec<String>,
}

impl SessionsInner {
    fn agy_models(&self, preferred: Option<&SessionEntry>) -> Vec<ModelOption> {
        let mut seen = HashSet::new();
        preferred
            .into_iter()
            .chain(
                self.order
                    .iter()
                    .rev()
                    .filter_map(|id| self.sessions.get(id)),
            )
            .filter(|e| e.summary.driver.eq_ignore_ascii_case("agy"))
            .flat_map(|e| &e.summary.available_models)
            .filter(|opt| seen.insert(opt.id.to_ascii_lowercase()))
            .cloned()
            .collect()
    }

    // An Error session may have been replaced while detached. The room's
    // peer list alone cannot see other detached or hibernated bindings.
    fn pi_error_identity<'a>(
        &self,
        session: &'a SessionSummary,
    ) -> Result<Option<(&'a str, &'a str)>, String> {
        let Some(room) = session.channel_id.as_deref().filter(|_| {
            session.status == SessionStatus::Error && session.driver.eq_ignore_ascii_case("pi")
        }) else {
            return Ok(None);
        };
        let handle = session
            .handle
            .as_deref()
            .filter(|h| !h.is_empty() && crate::comms::sanitize_slug(h) == *h)
            .ok_or("Recovery requires a saved room handle.")?;
        if self.sessions.values().any(|other| {
            let s = &other.summary;
            s.id != session.id
                && s.channel_id.as_deref() == Some(room)
                && s.status != SessionStatus::Stopped
                && ((session.role == AgentRole::Steward && s.role == AgentRole::Steward)
                    || s.handle
                        .as_deref()
                        .is_some_and(|h| h.eq_ignore_ascii_case(handle)))
        }) {
            return Err("Another session already holds the room handle or steward role.".into());
        }
        Ok(Some((room, handle)))
    }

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

enum PreparedSession {
    Unpooled(Option<GuestId>),
    Pooled(String),
}

enum LaunchMode {
    Fresh {
        registration: Option<skills::WorkbenchSkills>,
    },
    Resume {
        handle: Option<DriverSessionHandle>,
        strict_native: bool,
        retry: Option<SessionCommand>,
        handoff: Option<Handoff>,
    },
}

struct Launch {
    repl_guest: GuestId,
    driver: InteractiveDriver,
    summary: SessionSummary,
    system_prompt: Option<String>,
    slot_env: std::collections::BTreeMap<String, String>,
    writer: crate::pool::runtime::Writer,
    push_guard: Option<PushGuard>,
}

struct RuntimeExit {
    sessions: Arc<SessionManager>,
    id: String,
    generation: u64,
    _writer: crate::pool::runtime::Writer,
}
impl RuntimeExit {
    // Keep the inbox attached throughout shutdown: concurrent input can still
    // reserve a ticket, but nothing new can be claimed by the retired process.
    fn renew_pi(
        &self,
        stop: &CancellationToken,
        ticket: Ticket,
        inbox: &mut mpsc::Receiver<Admitted>,
    ) {
        let mgr = &self.sessions;
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) || stop.is_cancelled() {
            return;
        }
        let overflow = {
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(&self.id).filter(|entry| {
                entry.runtime.generation == self.generation && entry.runtime.active()
            }) else {
                return;
            };
            entry.runtime.take_live().unwrap().overflow
        };
        let handoff = Handoff::drain(ticket, inbox, overflow);
        if let Err(err) = mgr.resume_locked(&self.id, WakeIntent::Internal, Some(handoff)) {
            // As with async initialization failure, leave the unclaimed notices
            // durable for explicit resume, not an automatic wake loop.
            mgr.finish_runtime(
                &self.id,
                self.generation,
                RuntimeEnd::Error(format!("Managed Pi renewal failed: {err}")),
            );
        }
    }

    async fn restart(
        &self,
        reason: RestartReason,
        proc: InteractiveBackend,
        push: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        inbox: &mut mpsc::Receiver<Admitted>,
    ) -> Result<SessionSummary, String> {
        // Leave admission open until shutdown finishes. A prompt racing the
        // restart belongs to the replacement, not the retiring process.
        let _ = proc.shutdown().await;
        drop(push);
        let mgr = &self.sessions;
        let ctx_cfg = mgr.context_config_policy();
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) {
            return Err("Daemon stopping".into());
        }
        let bounce = matches!(reason, RestartReason::Bounce);
        let (hibernated, overflow) = {
            let mut inner = mgr.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(&self.id)
                .ok_or_else(|| format!("Unknown session '{}'.", self.id))?;
            if entry.runtime.generation != self.generation
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
            {
                return Err("Session stopped".into());
            }
            let live = entry.runtime.take_live().ok_or("Session detached")?;
            entry.summary.status = SessionStatus::Hibernated;
            if let RestartReason::SetModel { driver, model } = reason {
                entry.change_model(driver, model);
                SessionManager::enrich_summary_with(
                    &ctx_cfg,
                    &mut entry.summary,
                    entry.imported_through.is_some(),
                );
            }
            entry.persist(mgr.store.as_deref());
            (entry.summary.clone(), live.overflow)
        };
        // Internal wake never joins rooms. Don't even relaunch a bounced
        // writer if it lost membership while the process was shutting down.
        if bounce
            && !hibernated
                .channel_id
                .as_deref()
                .is_some_and(|room| mgr.comms.authorized_members(room, &[&self.id]))
        {
            mgr.publish_snapshot(hibernated);
            return Err("Session is no longer a member of the room".into());
        }
        let handoff = Handoff::drain(ticket, inbox, overflow);
        mgr.resume_locked(&self.id, WakeIntent::Internal, Some(handoff))
            .inspect_err(|_| mgr.publish_snapshot(hibernated))
    }

    async fn fail(
        &self,
        proc: InteractiveBackend,
        push: Option<PushGuard>,
        stop: &CancellationToken,
        error: String,
        turn: Option<TurnStamp>,
    ) -> String {
        let stderr = proc.shutdown().await;
        drop(push);
        let error = redact(enrich_error(error, &stderr));
        if stop.is_cancelled() {
            self.sessions
                .finish_runtime(&self.id, self.generation, RuntimeEnd::Stopped);
        } else {
            let end = match turn {
                Some(stamp)
                    if self
                        .sessions
                        .finalize_turn(&self.id, stamp, TurnEnd::Failed(error.clone()), |_, _| {
                            Vec::new()
                        })
                        .is_err() =>
                {
                    RuntimeEnd::Uncommitted(stamp)
                }
                _ => RuntimeEnd::Error(error.clone()),
            };
            self.sessions.finish_runtime(&self.id, self.generation, end);
        }
        error
    }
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
            .filter(|e| e.runtime.generation == self.generation)
        else {
            return;
        };
        // Normal completion has already detached. A panic/aborted task must
        // revoke admission just as atomically, before any re-wake can race it.
        if let Some(live) = entry.runtime.take_live() {
            live.stop.cancel();
            if !entry.restore_parked() {
                entry.summary.status = SessionStatus::Error;
            }
            entry.summary.last_error = Some("Session supervisor exited unexpectedly".into());
            self.sessions.comms.coordination_ready.notify_one();
        }
        self.sessions.pool.close_session(&self.id);
    }
}

#[derive(Default)]
struct CompactionCeilingState {
    persisted: HashMap<CompactionCeilingKey, CompactionCeilingRow>,
    pending_lower: HashMap<CompactionCeilingKey, u64>,
}

/// Only a legacy admission can look up a managed session by caller ID alone.
pub(crate) enum ReplAdmission<'a> {
    Plain(&'a str),
    Janet(&'a crate::store::janet::ScopeGuard),
}

impl<'a> ReplAdmission<'a> {
    fn managed_sid(self) -> Option<&'a str> {
        match self {
            Self::Plain(sid) => Some(sid),
            Self::Janet(guard) => (!guard.is_revoked()
                && guard.scope().owner.as_deref() == Some(guard.sid()))
            .then_some(guard.sid()),
        }
    }
}

/// Single-use authority for a managed activity, not a turn or guest VM stamp.
pub(crate) struct ReplReceipt {
    pub(crate) pin_language: Language,
    launch_stop: Option<CancellationToken>,
    session_id: String,
    incarnation: Incarnation,
    generation: u64,
    was_active: bool,
    turn_seq: u64,
    call_id: String,
    tool_name: String,
    summary: String,
    code: Option<String>,
    language: Option<String>,
}

struct PinRegistration {
    pins: std::sync::Weak<crate::capabilities::workspace::Pins>,
    scope: Option<crate::store::janet::ScopeGuard>,
}

impl PinRegistration {
    fn current(&self) -> bool {
        if let Some(scope) = &self.scope {
            return !scope.is_revoked();
        }
        true
    }
}

pub struct SessionManager {
    pub(crate) daemon_socket: OnceLock<PathBuf>,
    janet_launches: OnceLock<crate::repl::ManagedWorkspaces>,
    pub(crate) language: Language,
    additional_guest: Option<Language>,
    pub(crate) preludes: preludes::Registry,
    pool: Arc<PoolRuntime>,
    pub(crate) reply_routes: reply_routes::Routes,
    pub(crate) adapters: Arc<crate::adapter::AdapterHub>,
    wake_lock: Mutex<Phase>,
    drain: Arc<Drain>,
    comms: Arc<CommsHub>,
    jobs: Arc<JobManager>,
    store: Option<Arc<StateStore>>,
    pub(crate) launch: InteractiveLaunchConfig,
    event_tx: broadcast::Sender<(String, DaemonEvent)>,
    router_started: AtomicBool,
    boot_candidates: Mutex<Vec<BootCandidate>>,
    shutting_down: AtomicBool,
    #[cfg(test)]
    pub(crate) panic_before_supervisor: AtomicBool,
    #[cfg(test)]
    pub(crate) auto_checkpoint_delay_ms: std::sync::atomic::AtomicU64,
    catalog: ModelCatalogCache,
    skill_roots: std::sync::RwLock<skills::SkillDiscoveryRoots>,
    compaction_config_roots: std::sync::RwLock<compaction::CompactionConfigRoots>,
    compaction_ceilings: Mutex<CompactionCeilingState>,
    #[cfg(test)]
    config_path_override: std::sync::RwLock<Option<PathBuf>>,
    #[cfg(test)]
    context_config_override: std::sync::RwLock<Option<crate::config::ContextConfig>>,
    #[cfg(test)]
    auto_brief_hook: std::sync::RwLock<Option<AutoBriefHook>>,
    session_pins: Mutex<HashMap<String, PinRegistration>>,
    strict_imports: Mutex<HashSet<String>>,
    inner: Mutex<SessionsInner>,
}

#[cfg(test)]
pub(crate) type AutoBriefHook = Arc<
    dyn Fn(
            String,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Option<String>, String>> + Send>,
        > + Send
        + Sync,
>;

/// Borrowed only while publishing (admission gate → sessions → comms). The
/// recipient cannot detach or become terminal between inspection and commit.
#[derive(Clone, Copy, Default)]
pub(crate) struct Recipients<'a>(Option<&'a SessionsInner>);

impl Recipients<'_> {
    pub(crate) fn live_steward_home(&self, id: &str) -> Option<&str> {
        let entry = self.0?.sessions.get(id)?;
        if !entry.runtime.active()
            || entry.summary.role != AgentRole::Steward
            || matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            )
        {
            return None;
        }
        entry.summary.channel_id.as_deref()
    }

    pub(crate) fn addressed(
        &self,
        id: &str,
        msg: &ChannelMessage,
    ) -> Result<TurnAudience, NotAddressedReason> {
        let inner = self.0.expect("managed recipient snapshot");
        let entry = &inner.sessions[id];
        if entry.summary.channel_id.as_ref() != Some(&msg.channel_id) {
            return Err(NotAddressedReason::OtherHomeRoom);
        }
        if entry.imported_through.is_some_and(|last| msg.seq <= last) {
            return Err(NotAddressedReason::ImportedHistory);
        }
        let audience = TurnAudience::from_sender(inner, &msg.from);
        let mut members = inner.sessions.values().filter(|e| {
            e.summary.channel_id.as_ref() == Some(&msg.channel_id)
                && !matches!(
                    e.summary.status,
                    SessionStatus::Stopped | SessionStatus::Error
                )
        });
        let mentioned = |e: &SessionEntry| {
            e.summary
                .handle
                .as_deref()
                .is_some_and(|h| mentions_handle(&msg.body, h))
        };
        let addressed = members.clone().take(2).count() <= 1
            || mentioned(entry)
            || (audience == TurnAudience::Room
                && entry.summary.role == AgentRole::Steward
                && !members.any(mentioned));
        addressed
            .then_some(audience)
            .ok_or(NotAddressedReason::NotMentioned)
    }

    pub(crate) fn get(&self, id: &str) -> Option<(&SessionSummary, Option<DeferReason>)> {
        let e = self.0?.sessions.get(id)?;
        let hold = if e.runtime.recovering() {
            Some(DeferReason::Recovering)
        } else if e.summary.status == SessionStatus::Interrupted {
            Some(DeferReason::InterruptedHold)
        } else if e.runtime.auto_paused {
            Some(DeferReason::AutoPaused)
        } else {
            None
        };
        Some((&e.summary, hold))
    }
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
        Self::build(
            comms,
            launch,
            None,
            Arc::new(JobManager::new(Default::default())),
            crate::language::JANET,
        )
    }

    pub fn with_store(
        comms: Arc<CommsHub>,
        launch: InteractiveLaunchConfig,
        store: Arc<StateStore>,
    ) -> Self {
        Self::build(
            comms,
            launch,
            Some(store),
            Arc::new(JobManager::new(Default::default())),
            crate::language::JANET,
        )
    }

    pub(crate) fn build(
        comms: Arc<CommsHub>,
        launch: InteractiveLaunchConfig,
        store: Option<Arc<StateStore>>,
        jobs: Arc<JobManager>,
        language: Language,
    ) -> Self {
        Self::build_with_languages(comms, launch, store, jobs, language, None)
    }

    // Resolve availability before hydration: boot recovery must neither lose
    // interrupted JS turns nor claim them without a configured provider.
    pub(crate) fn build_with_languages(
        comms: Arc<CommsHub>,
        launch: InteractiveLaunchConfig,
        store: Option<Arc<StateStore>>,
        jobs: Arc<JobManager>,
        language: Language,
        additional_guest: Option<Language>,
    ) -> Self {
        jobs.bind_inbox(&comms);
        let mut sessions_inner = SessionsInner::default();
        let mut candidates = Vec::new();
        let mut reconciled = true;
        let mut strict_imports = HashSet::new();
        let mut compaction_ceilings = CompactionCeilingState::default();
        if let Some(ref st) = store {
            match st.load_compaction_ceilings() {
                Ok(rows) => {
                    for row in rows {
                        compaction_ceilings.persisted.insert(row.key(), row);
                    }
                }
                Err(e) => eprintln!("cant compaction ceilings hydrate error: {e}"),
            }
            if let Err(e) = st.reconcile_previous_epoch() {
                reconciled = false;
                eprintln!("cant session epoch reconcile error: {e}");
            }
            match st.load_sessions_snapshot() {
                Ok(snap) => {
                    for ps in snap.sessions {
                        let sid = ps.row.summary.id.clone();
                        let summary = &ps.row.summary;
                        comms.register_managed(&sid, summary.channel_id.as_deref());
                        jobs.register_managed(&sid);
                        if !ps.left_room {
                            if let Err(e) = comms.restore_session_peer(summary) {
                                reconciled = false;
                                eprintln!("cant session membership restore error for {sid}: {e}");
                            }
                        }
                        let mut turns = ps.turns;
                        SessionEntry::trim_history(&mut turns, ps.row.interrupted_turn_seq);
                        let seed_pending = ps.row.checkpoint_seed_pending
                            && ps.row.summary.active_checkpoint_id.is_some();
                        let hydrate_cfg = crate::config::CantConfig::load();
                        let mut hydrated_summary = ps.row.summary;
                        if hydrated_summary.last_turn_metrics.is_none() {
                            hydrated_summary.last_turn_metrics =
                                turns.iter().rev().find_map(|t| t.metrics.clone());
                        }
                        Self::enrich_summary_with(
                            &hydrate_cfg,
                            &mut hydrated_summary,
                            ps.imported_through.is_some(),
                        );
                        if ps.imported_through.is_some() {
                            strict_imports.insert(sid.clone());
                        }
                        let auto_paused =
                            janet::resolve_guest(language, additional_guest, ps.row.repl_guest)
                                .is_err()
                                || hydrated_summary.last_error.as_deref().is_some_and(|error| {
                                    error.starts_with(coordination::QUOTA_PAUSE)
                                });
                        if !auto_paused && hydrated_summary.status == SessionStatus::Interrupted {
                            if let Some(seq) = ps.row.interrupted_turn_seq {
                                if ps.recovery_attempted_seq != Some(seq) {
                                    if hydrated_summary.role == AgentRole::Peer
                                        && hydrated_summary.parent_session_id.is_some()
                                    {
                                        if ps.interrupted_audience != TurnAudience::Direct
                                            && hydrated_summary.channel_id.is_some()
                                        {
                                            if let Some(parent) =
                                                hydrated_summary.parent_session_id.clone()
                                            {
                                                candidates.push(BootCandidate::Child(
                                                    InterruptedChild {
                                                        id: sid.clone(),
                                                        seq,
                                                        parent,
                                                    },
                                                ));
                                            }
                                        }
                                    } else {
                                        candidates.push(BootCandidate::SelfTurn(InterruptedSelf {
                                            id: sid.clone(),
                                            seq,
                                            room: hydrated_summary.channel_id.clone(),
                                        }));
                                    }
                                }
                            }
                        }
                        sessions_inner.order.push(sid.clone());
                        sessions_inner.sessions.insert(
                            sid,
                            SessionEntry {
                                repl_guest: ps.row.repl_guest,
                                imported_through: ps.imported_through,
                                summary: hydrated_summary,
                                turns,
                                next_turn_seq: ps.row.next_turn_seq,
                                system_prompt: ps.row.system_prompt,
                                driver_handle_json: ps.row.driver_handle_json,
                                resume_mode: ps.row.resume_mode,
                                created_at: ps.row.created_at,
                                runtime: SessionRuntime {
                                    auto_paused,
                                    turn: match (
                                        ps.row.interrupted_turn_seq,
                                        ps.row.in_flight_turn_seq,
                                    ) {
                                        (Some(seq), _) => TurnState::Interrupted {
                                            seq,
                                            audience: ps.interrupted_audience,
                                        },
                                        (_, Some(seq)) => TurnState::InFlight(seq),
                                        _ => TurnState::Idle,
                                    },
                                    ..Default::default()
                                },
                                pending_permissions: HashMap::new(),
                                pending_rotation: None,
                                checkpoint_seed_pending: seed_pending,
                                sample_origin: None,
                            },
                        );
                    }
                }
                Err(e) => eprintln!("cant sessions hydrate error: {e}"),
            }
        }
        let (event_tx, _) = broadcast::channel(512);
        Self {
            language,
            additional_guest,
            daemon_socket: OnceLock::new(),
            janet_launches: OnceLock::new(),
            preludes: preludes::Registry::new(store.as_deref(), language),
            pool: Default::default(),
            reply_routes: Default::default(),
            adapters: Arc::default(),
            wake_lock: Mutex::default(),
            drain: Arc::default(),
            comms,
            jobs,
            store,
            launch,
            event_tx,
            router_started: AtomicBool::new(false),
            boot_candidates: Mutex::new(if reconciled { candidates } else { Vec::new() }),
            shutting_down: AtomicBool::new(false),
            #[cfg(test)]
            panic_before_supervisor: AtomicBool::new(false),
            #[cfg(test)]
            auto_checkpoint_delay_ms: std::sync::atomic::AtomicU64::new(0),
            catalog: ModelCatalogCache::new(),
            skill_roots: std::sync::RwLock::new(skills::SkillDiscoveryRoots::default_for_runtime()),
            compaction_config_roots: std::sync::RwLock::new(
                compaction::CompactionConfigRoots::default_for_runtime(),
            ),
            compaction_ceilings: Mutex::new(compaction_ceilings),
            #[cfg(test)]
            config_path_override: std::sync::RwLock::new(None),
            #[cfg(test)]
            context_config_override: std::sync::RwLock::new(None),
            #[cfg(test)]
            auto_brief_hook: std::sync::RwLock::new(None),
            session_pins: Mutex::new(HashMap::new()),
            strict_imports: Mutex::new(strict_imports),
            inner: Mutex::new(sessions_inner),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_config_path_override(&self, path: Option<PathBuf>) {
        *self.config_path_override.write().unwrap() = path;
    }

    #[cfg(test)]
    pub(crate) fn set_auto_brief_hook(&self, hook: Option<AutoBriefHook>) {
        *self.auto_brief_hook.write().unwrap() = hook;
    }

    #[cfg(test)]
    pub(crate) fn set_context_config_override(&self, cfg: Option<crate::config::ContextConfig>) {
        *self.context_config_override.write().unwrap() = cfg;
        let policy = self.context_config_policy();
        let mut inner = self.inner.lock().unwrap();
        for entry in inner.sessions.values_mut() {
            Self::enrich_summary_with(
                &policy,
                &mut entry.summary,
                entry.imported_through.is_some(),
            );
        }
    }

    pub(crate) fn context_config_policy(&self) -> crate::config::CantConfig {
        #[cfg(test)]
        if let Some(path) = self.config_path_override.read().unwrap().clone() {
            return crate::config::CantConfig::load_from(&path);
        }
        #[cfg(test)]
        if let Some(ctx) = self.context_config_override.read().unwrap().clone() {
            return crate::config::CantConfig {
                context: ctx,
                ..crate::config::CantConfig::default()
            };
        }
        crate::config::CantConfig::load()
    }

    fn resolve_quota_failover(
        &self,
        session_id: &str,
        current_driver: InteractiveDriver,
        active_observed_model: Option<&str>,
    ) -> Result<Option<(InteractiveDriver, String)>, String> {
        let cfg = self.context_config_policy();
        let Some(fallback) = cfg.validated_session_fallback() else {
            return Ok(None);
        };
        let target_driver = InteractiveDriver::from_name(&fallback.driver)?;
        let target_model = fallback.model.trim().to_string();
        let inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get(session_id) else {
            return Ok(None);
        };
        if target_driver == current_driver
            && (entry
                .summary
                .model
                .as_deref()
                .is_some_and(|m| model_matches_strict(m, &target_model))
                || active_observed_model.is_some_and(|m| model_matches_strict(m, &target_model)))
        {
            return Ok(None);
        }
        let switched = (target_driver != current_driver).then_some(target_driver);
        if entry.imported_through.is_some() && switched.is_some() {
            return Err("cannot switch native drivers for an imported conversation".into());
        }
        self.check_janet_entry(entry, switched)?;
        Ok(Some((target_driver, target_model)))
    }

    fn emit_failover_activity(
        &self,
        session_id: &str,
        turn_seq: u64,
        from_driver: &str,
        from_model: Option<&str>,
        to_driver: &str,
        to_model: &str,
    ) {
        let summary = format!(
            "Auto-switched to backup {to_driver}/{to_model} after {from_driver} quota exhaustion"
        );
        let output = match from_model {
            Some(m) if !m.is_empty() => format!(
                "Primary {from_driver}/{m} hit provider quota; switched to backup {to_driver}/{to_model} and retried turn."
            ),
            _ => format!(
                "Primary {from_driver} hit provider quota; switched to backup {to_driver}/{to_model} and retried turn."
            ),
        };
        let call_id = format!("failover-{turn_seq}");
        if let Some(store) = &self.store {
            store.send(StoreOp::InsertActivity {
                session_id: session_id.to_owned(),
                turn_seq,
                call_id: Some(call_id.clone()),
                kind: "model_failover".into(),
                summary: summary.clone(),
                code: None,
                language: None,
                output: Some(output.clone()),
                display: None,
                is_error: false,
                timestamp_ms: now_ms(),
            });
        }
        self.emit(
            session_id,
            DaemonEvent::SessionActivity {
                session_id: session_id.to_owned(),
                summary,
                active: false,
                call_id: Some(call_id),
                tool_name: Some("model_failover".into()),
                code: None,
                language: None,
                output: Some(output),
                display: None,
            },
        );
    }

    fn pause_with_quota_error(
        &self,
        session_id: &str,
        generation: u64,
        status: SessionStatus,
        error: String,
        handoff_stamp: Option<TurnStamp>,
        completed_metrics: Option<cant_protocol::daemon::TurnMetrics>,
    ) {
        let policy = self.context_config_policy();
        let mut guard = self.gate();
        if !self.continuing(&mut guard) {
            return;
        }
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get(session_id).filter(|e| {
            e.runtime.generation == generation
                && e.summary.status != SessionStatus::Stopped
                && e.runtime.active()
        }) else {
            return;
        };
        let redacted = redact(error);
        let handoff = handoff_stamp.and_then(|stamp| {
            self.handoff_candidate(&inner, session_id, stamp, &[], "", Some(&redacted))
        });
        let mut updated = entry.summary.clone();
        updated.status = status;
        updated.last_error = Some(redacted.clone());
        Self::enrich_summary_with(&policy, &mut updated, entry.imported_through.is_some());
        let row = self.store.as_ref().map(|store| {
            let mut row = entry.to_store_row(Some(store.daemon_epoch_id().to_owned()));
            row.summary = updated.clone();
            row
        });
        let keep_cwd_rotation = entry
            .pending_rotation
            .as_ref()
            .is_some_and(|p| p.cwd_change);
        let commit = |notice: Option<StoreOp>| {
            if let Some(store) = &self.store {
                let mut ops = vec![StoreOp::UpsertSession(Box::new(row.clone().unwrap()))];
                if !keep_cwd_rotation {
                    ops.push(StoreOp::SetPendingRotation {
                        session_id: session_id.into(),
                        checkpoint_id: None,
                    });
                }
                ops.extend(notice);
                store.commit(StoreOp::Atomic(ops))?;
            }
            Ok(())
        };
        let committed = match handoff {
            Some(candidate) => self.comms.commit_handoff(candidate, commit),
            None => commit(None),
        };
        if committed.is_err() {
            return;
        }
        let entry = inner.sessions.get_mut(session_id).unwrap();
        entry.runtime.auto_paused = true;
        if !keep_cwd_rotation {
            entry.pending_rotation = None;
        }
        entry.summary = updated;
        if let Some(metrics) = completed_metrics {
            entry.summary.last_turn_metrics = Some(metrics.clone());
            self.emit(
                session_id,
                DaemonEvent::SessionTurnCompleted {
                    session_id: session_id.into(),
                    metrics,
                },
            );
        }
        self.publish_summary(entry);
    }

    #[allow(clippy::too_many_arguments)]
    async fn perform_quota_failover_handoff(
        mgr: &Arc<Self>,
        session_id: &str,
        runtime_gen: u64,
        stamp: TurnStamp,
        current_driver: InteractiveDriver,
        target_driver: InteractiveDriver,
        target_model: String,
        quota_code: &'static str,
        restore_checkpoint_seed: bool,
        retry_cmd: SessionCommand,
        proc: InteractiveBackend,
        push_guard: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) {
        let _ = proc.shutdown().await;
        drop(push_guard);
        let ctx_cfg = mgr.context_config_policy();
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) {
            return;
        }
        let switched_driver = (target_driver != current_driver).then_some(target_driver);
        let (prev_state, overflow) = {
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
            {
                return;
            }
            let Some(live) = entry.runtime.take_live() else {
                return;
            };
            let prev_state = (
                entry.summary.driver.clone(),
                entry.summary.model.clone(),
                entry.driver_handle_json.clone(),
                entry.resume_mode.clone(),
                entry.summary.resume_mode,
                entry.summary.available_models.clone(),
                entry.checkpoint_seed_pending,
            );
            entry.summary.status = SessionStatus::Hibernated;
            entry.pending_rotation = None;
            entry.change_model(switched_driver, target_model.clone());
            if restore_checkpoint_seed {
                entry.checkpoint_seed_pending = true;
            }
            Self::enrich_summary_with(
                &ctx_cfg,
                &mut entry.summary,
                entry.imported_through.is_some(),
            );
            entry.persist(mgr.store.as_deref());
            if let Some(ref store) = mgr.store {
                store.send(StoreOp::SetPendingRotation {
                    session_id: session_id.to_owned(),
                    checkpoint_id: None,
                });
            }
            (prev_state, live.overflow)
        };
        let mut all_queued = Reservations::new();
        all_queued.push_back(mgr.admitted(session_id, retry_cmd));
        while let Ok(command) = cmd_rx.try_recv() {
            all_queued.push_back(command);
        }
        for command in overflow {
            all_queued.push_back(command);
        }
        let mut pending = Vec::with_capacity(all_queued.len().min(SESSION_INBOX_CAPACITY));
        while pending.len() < SESSION_INBOX_CAPACITY {
            let Some(cmd) = all_queued.pop_front() else {
                break;
            };
            pending.push(cmd);
        }
        let origin = FailoverOrigin {
            turn_seq: stamp.seq,
            from_driver: current_driver.name(),
            from_model: prev_state.1.clone(),
            to_driver: target_driver.name(),
            to_model: target_model.clone(),
            quota_code,
            handoff_stamp: stamp,
        };
        let handoff = Handoff {
            init: ticket,
            pending,
            overflow: all_queued,
            failover_origin: Some(Box::new(origin)),
        };
        if let Err(err) = mgr.resume_locked(session_id, WakeIntent::Internal, Some(handoff)) {
            if stop.is_cancelled() {
                return;
            }
            let (
                prev_driver,
                prev_model,
                prev_handle,
                prev_rm,
                prev_summary_rm,
                prev_models,
                prev_seed_pending,
            ) = prev_state;
            let msg = redact(format!(
                "{}{quota_code}; auto-failover to {}/{} failed: {err}",
                coordination::QUOTA_PAUSE,
                target_driver.name(),
                target_model,
            ));
            let snapshot = {
                let mut inner = mgr.inner.lock().unwrap();
                let eligible = inner.sessions.get(session_id).is_some_and(|e| {
                    e.runtime.generation == runtime_gen
                        && e.runtime.live.is_none()
                        && e.summary.status != SessionStatus::Stopped
                });
                if !eligible {
                    None
                } else {
                    let handoff =
                        mgr.handoff_candidate(&inner, session_id, stamp, &[], "", Some(&msg));
                    let entry = inner.sessions.get_mut(session_id).unwrap();
                    let in_room = entry.summary.channel_id.is_some();
                    entry.summary.driver = prev_driver;
                    entry.summary.model = prev_model;
                    entry.set_driver_handle(prev_handle);
                    entry.resume_mode = prev_rm;
                    entry.summary.resume_mode = prev_summary_rm;
                    entry.summary.available_models = prev_models;
                    entry.checkpoint_seed_pending = prev_seed_pending;
                    entry.summary.status = SessionStatus::Error;
                    entry.runtime.auto_paused = true;
                    entry.pending_rotation = None;
                    entry.summary.last_error = Some(msg);
                    Self::enrich_summary_with(
                        &ctx_cfg,
                        &mut entry.summary,
                        entry.imported_through.is_some(),
                    );
                    let row = mgr
                        .store
                        .as_ref()
                        .map(|store| entry.to_store_row(Some(store.daemon_epoch_id().to_owned())));
                    let summary = entry.summary.clone();
                    let commit = |notice: Option<StoreOp>| {
                        if let Some(store) = &mgr.store {
                            let mut ops = vec![
                                StoreOp::UpsertSession(Box::new(row.clone().unwrap())),
                                StoreOp::SetPendingRotation {
                                    session_id: session_id.into(),
                                    checkpoint_id: None,
                                },
                            ];
                            ops.extend(notice);
                            store.commit(StoreOp::Atomic(ops))?;
                        }
                        Ok(())
                    };
                    let _ = match handoff {
                        Some(candidate) => mgr.comms.commit_handoff(candidate, commit),
                        None => commit(None),
                    };
                    if in_room {
                        mgr.comms.detach_peer(session_id);
                    }
                    Some(summary)
                }
            };
            mgr.comms.coordination_ready.notify_one();
            if let Some(summary) = snapshot {
                mgr.publish_snapshot(summary);
            }
        }
    }

    fn enrich_summary_with(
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
    async fn rotate_on_usage(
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
        scope: Option<&crate::store::janet::ScopeGuard>,
    ) {
        // Ownerless durable pins belong only to the workspace, not a session.
        if scope.is_some_and(|s| s.scope().owner.as_deref() != Some(session_id)) {
            return;
        }
        let registration = PinRegistration {
            pins: Arc::downgrade(pins),
            scope: scope.cloned(),
        };
        let mut map = self.session_pins.lock().unwrap();
        map.retain(|_, r| r.pins.strong_count() > 0);
        // A replacement may have registered since this request was admitted.
        if registration.current() {
            map.insert(session_id.to_owned(), registration);
        }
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

    pub(super) fn record_turn_context_frame(
        &self,
        session_id: &str,
        channel_id: Option<&str>,
        kind: crate::store::context::FrameKind,
        text: &str,
        turn_seq: u64,
        timestamp_ms: u64,
    ) {
        let Some(ref store) = self.store else {
            return;
        };
        if text.trim().is_empty() {
            return;
        }
        store.send(StoreOp::AppendContextFrame(Box::new(
            crate::store::context::NewContextFrame {
                session_id: session_id.to_owned(),
                channel_id: channel_id.map(ToOwned::to_owned),
                kind,
                summary: None,
                body: text.to_owned(),
                pinned: false,
                refs: Some(serde_json::json!({ "turnSeq": turn_seq })),
                created_at_ms: timestamp_ms,
            },
        )));
    }

    fn coordination_paused(&self, id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(id)
            .is_some_and(|e| e.runtime.auto_paused)
    }

    fn take_pending_rotation(&self, session_id: &str) -> Option<PendingRotation> {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get_mut(session_id)
            .and_then(|e| e.pending_rotation.take())
    }

    fn take_pending_cwd_rotation(&self, session_id: &str) -> Option<PendingRotation> {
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

    fn cwd_diverged(&self, session_id: &str, launch_cwd: &Path) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .is_some_and(|e| Path::new(&e.summary.cwd) != launch_cwd)
    }

    #[cfg(test)]
    fn materialize_auto_checkpoint(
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

    fn auto_brief_eligible(&self, cfg: &crate::config::CantConfig) -> bool {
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

    async fn generate_auto_brief_text(
        &self,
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
        match crate::capabilities::llm::generate_auto_brief(llm_cfg, AUTO_BRIEF_PROMPT, input).await
        {
            Ok(Some(brief)) => Some(brief),
            Ok(None) | Err(_) => None,
        }
    }

    fn build_auto_brief_input(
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

    fn auto_checkpoint_live_parent(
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
    async fn materialize_auto_checkpoint_async(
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
                    res = self.generate_auto_brief_text(&cfg, &input) => res,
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

    #[allow(clippy::too_many_arguments)]
    async fn perform_deferred_rotation(
        mgr: &Arc<Self>,
        session_id: &str,
        runtime_gen: u64,
        cp_id: Option<String>,
        is_manual: bool,
        proc: InteractiveBackend,
        push_guard: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) -> Result<(), Box<(InteractiveBackend, Option<PushGuard>, String)>> {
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
            let mut target_cp_id = cp_id;
            if !is_manual {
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
            let live = entry.runtime.take_live().unwrap();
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

    pub(super) fn skill_roots(&self) -> skills::SkillDiscoveryRoots {
        self.skill_roots.read().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn with_skill_roots(self, roots: skills::SkillDiscoveryRoots) -> Self {
        self.set_skill_roots(roots);
        self
    }

    #[cfg(test)]
    pub(crate) fn set_skill_roots(&self, roots: skills::SkillDiscoveryRoots) {
        *self.skill_roots.write().unwrap() = roots;
    }

    pub(super) fn compaction_config_roots(&self) -> compaction::CompactionConfigRoots {
        self.compaction_config_roots.read().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn set_compaction_config_roots(&self, roots: compaction::CompactionConfigRoots) {
        *self.compaction_config_roots.write().unwrap() = roots;
    }

    /// Resolve once at runtime launch, before taking the lifecycle fence. A new process
    /// at the same path may be a different version, so never reuse another launch's probe.
    async fn resolve_driver_version(
        &self,
        driver: InteractiveDriver,
        init_version: Option<String>,
        stop: &CancellationToken,
    ) -> Option<String> {
        if let Some(v) = init_version
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(v.to_string());
        }
        let (program, prefix) = match driver {
            InteractiveDriver::Agy => (&self.launch.agy.program, &self.launch.agy.prefix_args),
            InteractiveDriver::Pi => (&self.launch.pi.program, &self.launch.pi.prefix_args),
            InteractiveDriver::Codex => {
                (&self.launch.codex.program, &self.launch.codex.prefix_args)
            }
        };
        if !prefix.is_empty() {
            return Some(compaction::UNKNOWN_DRIVER_VERSION.to_string());
        }
        let probed = tokio::select! {
            biased;
            _ = stop.cancelled() => return None,
            probed = compaction::probe_cli_version(program) => probed,
        };
        Some(probed.unwrap_or_else(|| compaction::UNKNOWN_DRIVER_VERSION.to_string()))
    }

    /// Ownership check, observation enqueue and publication are one lifecycle operation.
    /// Only short, synchronous mutations and nonblocking sends belong in `commit`.
    fn with_active_turn(&self, id: &str, stamp: TurnStamp, commit: impl FnOnce(&mut SessionEntry)) {
        let _gate = self.gate();
        let mut inner = self.inner.lock().unwrap();
        if let Some(entry) = inner.sessions.get_mut(id).filter(|e| {
            e.runtime.owns(stamp)
                && e.runtime.active()
                && e.summary.status != SessionStatus::Stopped
        }) {
            commit(entry);
        }
    }

    fn lookup_observed_ceiling(
        &self,
        driver: &str,
        driver_version: &str,
        model: &str,
        context_window: u64,
    ) -> Option<std::num::NonZeroU64> {
        let model = model.trim();
        let driver_version = driver_version.trim();
        if model.is_empty()
            || driver_version.is_empty()
            || context_window == 0
            || i64::try_from(context_window).is_err()
        {
            return None;
        }
        let key = CompactionCeilingKey {
            driver: driver.trim().to_ascii_lowercase(),
            driver_version: driver_version.to_string(),
            model: model.to_string(),
            context_window,
        };
        self.compaction_ceilings
            .lock()
            .unwrap()
            .persisted
            .get(&key)
            .filter(|row| row.source == CompactionCeilingSource::Observed)
            .and_then(|row| std::num::NonZeroU64::new(row.ceiling_tokens.min(context_window)))
    }

    /// Only an accepted calibration warrants a post-compaction checkpoint.
    fn apply_peak_action(
        &self,
        driver: &str,
        version: &str,
        action: compaction::PeakSampleAction,
    ) -> bool {
        use compaction::PeakSampleAction;
        match action {
            PeakSampleAction::CalibrateObserved {
                model,
                context_window,
                ceiling_tokens,
            } => self.record_observed_ceiling(
                driver,
                version,
                &model,
                context_window,
                ceiling_tokens,
                false,
            ),
            PeakSampleAction::MaybeBumpObserved {
                model,
                context_window,
                used_tokens,
            } => {
                self.maybe_bump_observed_ceiling(
                    driver,
                    version,
                    &model,
                    context_window,
                    used_tokens,
                );
                false
            }
            PeakSampleAction::None => false,
        }
    }

    /// Record an observed compaction ceiling with strict bounds pre-validation, ordered persistence,
    /// and single-drop regression protection for heuristic drops below an existing proven ceiling.
    fn record_observed_ceiling(
        &self,
        driver: &str,
        driver_version: &str,
        model: &str,
        context_window: u64,
        ceiling_tokens: u64,
        explicit_harness_signal: bool,
    ) -> bool {
        let driver = driver.trim().to_ascii_lowercase();
        let driver_version = driver_version.trim().to_string();
        let model = model.trim().to_string();
        let clamped = ceiling_tokens.min(context_window);
        let probe_row = CompactionCeilingRow {
            driver: driver.clone(),
            driver_version: driver_version.clone(),
            model: model.clone(),
            context_window,
            ceiling_tokens: clamped,
            source: CompactionCeilingSource::Observed,
            observed_at_ms: now_ms(),
        };
        if crate::store::validate_compaction_ceiling_row(&probe_row).is_err() {
            return false;
        }
        let key = probe_row.key();
        let mut state = self.compaction_ceilings.lock().unwrap();
        let existing = state.persisted.get(&key).cloned();

        let (next_ceiling, prev_ts) = match existing {
            Some(ref prev)
                if prev.source == CompactionCeilingSource::Observed
                    && clamped < prev.ceiling_tokens
                    && !explicit_harness_signal =>
            {
                // Protect against single noisy lower drops overwriting a higher proven ceiling:
                // require a second confirming drop before lowering the persisted observed value.
                match state.pending_lower.get(&key).copied() {
                    None => {
                        state.pending_lower.insert(key, clamped);
                        return false;
                    }
                    Some(prev_cand) => {
                        state.pending_lower.remove(&key);
                        (
                            prev_cand.max(clamped).min(prev.ceiling_tokens),
                            prev.observed_at_ms,
                        )
                    }
                }
            }
            Some(ref prev) => {
                state.pending_lower.remove(&key);
                (clamped, prev.observed_at_ms)
            }
            None => {
                state.pending_lower.remove(&key);
                (clamped, 0)
            }
        };

        let ts = now_ms().max(prev_ts.saturating_add(1));
        let row = CompactionCeilingRow {
            driver,
            driver_version,
            model,
            context_window,
            ceiling_tokens: next_ceiling,
            source: CompactionCeilingSource::Observed,
            observed_at_ms: ts,
        };
        if crate::store::validate_compaction_ceiling_row(&row).is_err() {
            return false;
        }
        state.persisted.insert(row.key(), row.clone());
        // Enqueue non-blocking StoreOp while holding the per-key state lock so SQLite receives
        // updates in the exact same order as the in-memory map.
        if let Some(ref store) = self.store {
            store.send(StoreOp::UpsertCompactionCeiling(row));
        }
        true
    }

    fn maybe_bump_observed_ceiling(
        &self,
        driver: &str,
        driver_version: &str,
        model: &str,
        context_window: u64,
        used_tokens: u64,
    ) {
        let driver = driver.trim().to_ascii_lowercase();
        let driver_version = driver_version.trim().to_string();
        let model = model.trim().to_string();
        let probe_row = CompactionCeilingRow {
            driver: driver.clone(),
            driver_version: driver_version.clone(),
            model: model.clone(),
            context_window,
            ceiling_tokens: used_tokens,
            source: CompactionCeilingSource::Observed,
            observed_at_ms: now_ms(),
        };
        if crate::store::validate_compaction_ceiling_row(&probe_row).is_err() {
            return;
        }
        let key = probe_row.key();
        let mut state = self.compaction_ceilings.lock().unwrap();
        // A second lower peak can exceed the first candidate. Only reaching the
        // proven ceiling refutes the lower range before another drop confirms it.
        if state
            .persisted
            .get(&key)
            .is_some_and(|row| used_tokens >= row.ceiling_tokens)
        {
            state.pending_lower.remove(&key);
        }
        if let Some(row) = state.persisted.get_mut(&key) {
            if row.source == CompactionCeilingSource::Observed && used_tokens > row.ceiling_tokens {
                let ts = now_ms().max(row.observed_at_ms.saturating_add(1));
                if i64::try_from(ts).is_err() {
                    return;
                }
                row.ceiling_tokens = used_tokens;
                row.observed_at_ms = ts;
                let updated = row.clone();
                if let Some(ref store) = self.store {
                    store.send(StoreOp::UpsertCompactionCeiling(updated));
                }
            }
        }
    }

    fn enrich_context_usage(
        &self,
        usage: &mut ContextUsage,
        driver: &str,
        driver_version: &str,
        config: &compaction::DriverCompactionConfig,
    ) {
        let observed = usage.model.as_deref().and_then(|m| {
            self.lookup_observed_ceiling(driver, driver_version, m, usage.context_window.get())
        });
        let resolved = compaction::resolve_effective_ceiling(usage, config, observed);
        usage.set_compaction_ceiling(resolved);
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

    /// Return the merged cross-harness model catalog (`agy`, `pi`, `codex`).
    pub async fn list_models(&self, refresh: bool) -> Vec<CatalogModel> {
        let agy_models = self.inner.lock().unwrap().agy_models(None);
        self.catalog.list_models(agy_models, refresh).await
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<(String, DaemonEvent)> {
        self.event_tx.subscribe()
    }

    fn publish_usage(
        &self,
        entry: &mut SessionEntry,
        usage: Option<ContextUsage>,
        origin: Option<&SampleOrigin>,
    ) {
        entry.sample_origin = origin.cloned();
        if entry.summary.context_usage != usage {
            entry.summary.context_usage = usage;
            self.publish_summary(entry);
        }
    }

    /// Publish a pre-enriched snapshot without reloading policy inside a lifecycle fence.
    fn publish_summary(&self, entry: &SessionEntry) {
        self.publish_snapshot(entry.summary.clone());
    }

    fn publish_snapshot(&self, session: SessionSummary) {
        let _ = self
            .event_tx
            .send((session.id.clone(), DaemonEvent::SessionUpdated { session }));
    }

    fn emit(&self, session_id: &str, mut event: DaemonEvent) {
        match &mut event {
            DaemonEvent::SessionUpdated { session } | DaemonEvent::SessionReset { session } => {
                let cfg = self.context_config_policy();
                let is_import = self.strict_imports.lock().unwrap().contains(&session.id);
                Self::enrich_summary_with(&cfg, session, is_import);
            }
            DaemonEvent::ChannelReset { reset_sessions, .. } => {
                let cfg = self.context_config_policy();
                let imports = self.strict_imports.lock().unwrap();
                for session in reset_sessions.iter_mut() {
                    Self::enrich_summary_with(&cfg, session, imports.contains(&session.id));
                }
            }
            _ => {}
        }
        let _ = self.event_tx.send((session_id.to_string(), event));
    }

    pub fn start_channel_router(self: &Arc<Self>) {
        self.ensure_channel_router();
    }

    fn ensure_channel_router(self: &Arc<Self>) {
        // Don't claim pending recovery notices when no managed writer can run.
        if self.language.integration().managed != Managed::Primary {
            return;
        }
        if self
            .router_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let ready = self.comms.coordination_ready.clone();
        let settled = self.jobs.settled();
        let scanner = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = ready.notified() => {},
                    _ = settled.notified() => {},
                }
                let Some(mgr) = scanner.upgrade() else {
                    break;
                };
                if mgr.shutting_down.load(Ordering::SeqCst) {
                    break;
                }
                mgr.scan_pending_async().await;
            }
        });
    }

    fn stage_jobs_wake(&self, entry: &SessionEntry) {
        let id = &entry.summary.id;
        if let Err(err) = self
            .comms
            .stage_jobs(id, entry.summary.channel_id.as_deref(), &self.jobs)
        {
            tracing::warn!(recipient = %id, %err, "background-job wake not staged");
        }
    }

    fn take_overflow(
        &self,
        sid: &str,
        generation: u64,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) -> Option<Admitted> {
        let mut inner = self.inner.lock().unwrap();
        let entry = inner.sessions.get_mut(sid)?;
        if entry.runtime.generation != generation || !entry.runtime.active() {
            return None;
        }
        let live = entry.runtime.live.as_mut()?;
        // select! may have polled an empty receiver before a whole batch
        // was reserved. Recheck while holding the producers' session lock.
        let command = cmd_rx
            .try_recv()
            .ok()
            .or_else(|| live.overflow.pop_front())?;
        if !live.overflow.is_empty() {
            live.overflow_ready.notify_one();
        }
        Some(command)
    }

    pub(crate) fn backend_settings(
        &self,
        channel_id: Option<&str>,
        update: Option<(&str, BackendChange)>,
    ) -> Result<BackendSettings, String> {
        // Serialize policy changes and pin snapshots with admission through launch.
        let _gate = self.admit()?;
        let inner = self.inner.lock().unwrap();
        let mut settings = self.comms.backend_settings(channel_id, update)?;
        if let Some(room) = channel_id {
            settings.pins = inner
                .sessions
                .values()
                .filter(|e| {
                    e.summary.status != SessionStatus::Stopped
                        && e.summary.channel_id.as_deref() == Some(room)
                })
                .map(|e| BackendPin {
                    session_id: e.summary.id.clone(),
                    guest: e.repl_guest.map(|guest| guest.as_str().to_owned()),
                })
                .collect();
            settings
                .pins
                .sort_unstable_by(|a, b| a.session_id.cmp(&b.session_id));
        }
        Ok(settings)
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
            let _wake = sessions.gate();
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

    fn append_room_prompts(header: &mut Vec<String>, ch: &ChannelSummary, role: AgentRole) {
        if let Some(prompts) = ch.prompts.as_ref() {
            if let Some(common) = prompts.common.as_deref() {
                header.push(common.to_string());
            }
            if let Some(role_prompt) = prompts.for_role(role) {
                header.push(role_prompt.to_string());
            }
        } else {
            header.push(if role == AgentRole::Steward {
                "Role: Steward. Coordinate peers and maintain shared room state.".into()
            } else {
                "Role: Peer. Read shared specs and publish status handoffs.".into()
            });
        }
    }

    // A native transcript may contain stale room instructions. Refresh just the
    // mutable room guidance on the first real turn, not the history or user text.
    fn resumed_room_guidance(
        &self,
        language: Language,
        session_id: &str,
        room: &str,
        role: AgentRole,
    ) -> String {
        let mut header = vec![language.room_repl_guidance()];
        if let Some(ch) = self
            .comms
            .channel_summary(Some(session_id), room)
            .filter(|ch| {
                !ch.closed
                    && ch.archived_at.is_none()
                    && ch.member_ids.iter().any(|id| id == session_id)
            })
        {
            header.push("Current room instructions supersede earlier room instructions:".into());
            Self::append_room_prompts(&mut header, &ch, role);
        }
        header.join("\n")
    }

    fn build_room_primer(
        &self,
        language: Language,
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
        let syntax = language.prompt_syntax();
        header.push(
            "Room mechanics:\n\
             - Only [room reply] answers auto-post. [coordination] turns are internal, including direct session prompts, peer handoffs and room watches.\n\
             - Only `@mention` another agent when you intentionally want to wake them (mentions inside markdown code spans/fences are ignored).".into(),
        );
        header.push(language.room_repl_guidance());
        Self::append_room_prompts(&mut header, &ch, role);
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
                let list = syntax.room_list();
                if active.len() > 20 {
                    lines.push(format!("  … and {} more via {list}", active.len() - 20));
                }
                if omitted > 0 {
                    lines.push(format!("  … +{omitted} inactive-peer bindings via {list}"));
                }
                header.push(lines.join("\n"));
            }
        }
        if let Some(sp) = system_prompt.map(str::trim).filter(|s| !s.is_empty()) {
            header.push(format!("Additional instructions:\n{sp}"));
        }
        Some(header.join("\n"))
    }

    // Snapshot identity and status even when the parent has no live writer.
    fn parent_steward(
        &self,
        inner: &SessionsInner,
        session_id: &str,
        channel_id: &str,
    ) -> Option<(String, ParentStewardTarget)> {
        let child = inner.sessions.get(session_id)?;
        if child.summary.status == SessionStatus::Stopped
            || child.summary.channel_id.as_deref() != Some(channel_id)
        {
            return None;
        }
        let parent_id = child.summary.parent_session_id.as_deref()?;
        if parent_id == session_id {
            return None;
        }
        let parent = inner.sessions.get(parent_id)?;
        if parent.summary.role != AgentRole::Steward
            || !self.comms.authorized_child(
                channel_id,
                session_id,
                parent_id,
                parent.summary.channel_id.as_deref()?,
            )
            || parent.summary.status == SessionStatus::Stopped
        {
            return None;
        }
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
            },
        ))
    }

    fn snapshot_child_room_rev(&self, session_id: &str, channel_id: &str) -> Option<u64> {
        let inner = self.inner.lock().unwrap();
        self.parent_steward(&inner, session_id, channel_id)?;
        self.comms.room_revision(channel_id)
    }

    fn handoff_candidate(
        &self,
        inner: &SessionsInner,
        session_id: &str,
        stamp: TurnStamp,
        posted: &[DeliveryReport],
        assistant_text: &str,
        turn_error: Option<&str>,
    ) -> Option<ChildHandoff> {
        if stamp.audience == TurnAudience::Direct {
            return None;
        }
        let room_rev_before = stamp.before?;
        let channel_id = inner
            .sessions
            .get(session_id)?
            .summary
            .channel_id
            .as_deref()?;
        let (peer_handle, parent) = self.parent_steward(inner, session_id, channel_id)?;
        let errored = turn_error.is_some();
        if !errored && (stamp.origin.is_job() || crate::comms::coordination::silent(assistant_text))
        {
            return None;
        }
        let mentioned = stamp.audience == TurnAudience::Room
            && parent
                .parent_handle
                .as_deref()
                .is_some_and(|h| mentions_handle(assistant_text, h))
            && posted.iter().any(|r| {
                r.peer == parent.parent_session_id
                    && matches!(
                        r.delivery,
                        DeliveryOutcome::Managed(
                            TurnDisposition::Persisted
                                | TurnDisposition::Enqueued
                                | TurnDisposition::Deferred { .. }
                        )
                    )
            });
        if mentioned && !errored {
            tracing::debug!(child = session_id, parent = %parent.parent_session_id, reason = "mention admitted", "parent handoff suppressed");
            return None;
        }
        let mut excerpt = redact(assistant_text.trim().to_owned());
        if let Some(error) = turn_error {
            let detail = redact(error.trim().to_owned());
            let detail = if detail.is_empty() {
                "turn failed"
            } else {
                &detail
            };
            // Keep the failure visible even if the accompanying reply exceeds the preview.
            excerpt = if crate::comms::coordination::silent(&excerpt) || excerpt == detail {
                detail.to_owned()
            } else {
                format!("{detail}\n{excerpt}")
            };
        }
        Some(ChildHandoff {
            room: channel_id.into(),
            parent: parent.parent_session_id,
            before: room_rev_before,
            child_id: session_id.into(),
            turn_seq: stamp.seq,
            handle: peer_handle,
            failed: errored,
            excerpt,
        })
    }

    pub(crate) fn pool(&self) -> &Arc<PoolRuntime> {
        &self.pool
    }

    pub(crate) fn store(&self) -> Option<&Arc<StateStore>> {
        self.store.as_ref()
    }

    fn steward(&self, id: &str) -> Result<SessionSummary, String> {
        self.live_summary(id)
            .map(|(summary, _)| summary)
            .filter(|s| s.role == AgentRole::Steward)
            .ok_or_else(|| "Requires a live Steward session".into())
    }

    pub(crate) fn client_signal(
        &self,
        id: &str,
        target: &str,
        kind: &str,
        reason: Option<&str>,
    ) -> Result<(), String> {
        let steward = self.steward(id)?;
        for (field, value) in [("target", target), ("kind", kind)] {
            if value.len() > 32
                || !value.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                || !value.split('-').all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
            {
                return Err(format!(
                    "{field} must be a lowercase slug (1..=32 characters)"
                ));
            }
        }
        self.emit(
            id,
            DaemonEvent::ClientSignal {
                target: target.into(),
                kind: kind.into(),
                channel_id: steward.channel_id,
                from_session_id: id.into(),
                from_handle: steward.handle.unwrap_or_else(|| id.into()),
                reason: control_reason(reason),
            },
        );
        Ok(())
    }

    pub(crate) fn live_summary(&self, id: &str) -> Option<(SessionSummary, u64)> {
        let inner = self.inner.lock().unwrap();
        inner
            .sessions
            .get(id)
            .filter(|e| e.runtime.active())
            .map(|e| (e.summary.clone(), e.runtime.generation))
    }

    pub(crate) async fn start_pooled(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        workspace: cant_protocol::pool::WorkspaceOptions,
        admission: SessionAdmission,
    ) -> Result<SessionSummary, String> {
        self.start_pooled_inner(opts, workspace, admission, None)
            .await
    }

    pub(crate) async fn start_pooled_with_checkpoint(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        workspace: cant_protocol::pool::WorkspaceOptions,
        admission: SessionAdmission,
        src_checkpoint_id: String,
        src_session_id: String,
    ) -> Result<SessionSummary, String> {
        self.start_pooled_inner(
            opts,
            workspace,
            admission,
            Some((src_checkpoint_id, src_session_id)),
        )
        .await
    }

    async fn start_pooled_inner(
        self: &Arc<Self>,
        mut opts: StartSessionOpts,
        workspace: cant_protocol::pool::WorkspaceOptions,
        admission: SessionAdmission,
        branch_source: Option<(String, String)>,
    ) -> Result<SessionSummary, String> {
        use crate::capabilities::workspaces::Caller;
        use crate::pool::{Acquire, Claimant};
        drop(self.admit()?);
        let driver = InteractiveDriver::parse(&opts.driver)?;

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
        // Fence the visibility check and the guest-specific diagnostic together.
        // Admission resolves the policy again after asynchronous acquisition.
        {
            let _gate = self.admit()?;
            if let Some(channel) = &opts.channel {
                let room = self
                    .comms
                    .list_channels(None, true)
                    .into_iter()
                    .find(|r| {
                        r.id == *channel
                            || r.name.as_ref().is_some_and(|n| format!("#{n}") == *channel)
                    })
                    .ok_or("Unknown or inaccessible room")?;
                if !original.can_start_in(&room.id)
                    || (room.visibility == cant_protocol::daemon::ChannelVisibility::Private
                        && (admission == SessionAdmission::Agent || room.id != *channel))
                {
                    return Err("Unknown or inaccessible room".into());
                }
                opts.channel = Some(room.id);
            }

            let backend = self.comms.new_session_backend(opts.channel.as_deref())?;
            self.new_session_guest(&opts, driver, backend, None)?;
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
                    // The lease belongs to the room authorizing its mount even
                    // when the child itself stays headless (opts.channel == None).
                    channel_id: match &original {
                        Caller::Member { room, .. } => Some(room.clone()),
                        Caller::Admin => opts.channel.clone(),
                    },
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
                self.start_prepared(
                    opts,
                    driver,
                    admission,
                    PreparedSession::Pooled(sid.clone()),
                    branch_source,
                )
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

    /// Explicit in-process selection for fixtures. Socket and agent starts use policy.
    #[doc(hidden)]
    pub async fn start_session_for_guest(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        guest: GuestId,
    ) -> Result<SessionSummary, String> {
        self.start_unpooled(opts, SessionAdmission::LocalAdmin, Some(guest), None)
    }

    pub(crate) fn start_with_checkpoint(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
        src_checkpoint_id: String,
        src_session_id: String,
    ) -> Result<SessionSummary, String> {
        self.start_unpooled(
            opts,
            admission,
            None,
            Some((src_checkpoint_id, src_session_id)),
        )
    }

    fn start_with_admission(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
    ) -> Result<SessionSummary, String> {
        self.start_unpooled(opts, admission, None, None)
    }

    fn start_unpooled(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
        guest: Option<GuestId>,
        branch_source: Option<(String, String)>,
    ) -> Result<SessionSummary, String> {
        drop(self.admit()?);
        self.pool.reject_bare(Path::new(opts.cwd.trim()))?;
        let driver = InteractiveDriver::parse(&opts.driver)?;
        self.start_prepared(
            opts,
            driver,
            admission,
            PreparedSession::Unpooled(guest),
            branch_source,
        )
    }

    fn new_session_guest(
        &self,
        opts: &StartSessionOpts,
        driver: InteractiveDriver,
        backend: Option<Backend>,
        explicit: Option<GuestId>,
    ) -> Result<GuestId, String> {
        let guest = match (explicit, backend) {
            (Some(guest), _) => guest,
            (None, Some(Backend::Janet)) => GuestId::Janet,
            (None, Some(Backend::PsychoScript)) => GuestId::PsychoScript,
            (None, None) => self.language.id.parse().map_err(str::to_owned)?,
        };
        self.check_janet_start(opts, driver, guest)?;
        Ok(guest)
    }

    fn start_prepared(
        self: &Arc<Self>,
        mut opts: StartSessionOpts,
        driver: InteractiveDriver,
        admission: SessionAdmission,
        prepared: PreparedSession,
        branch_source: Option<(String, String)>,
    ) -> Result<SessionSummary, String> {
        let pooled = matches!(prepared, PreparedSession::Pooled(_));
        let (session_id, explicit) = match prepared {
            PreparedSession::Pooled(id) => (id, None),
            PreparedSession::Unpooled(guest) => (
                format!("sess_{}", &Uuid::new_v4().simple().to_string()[..12]),
                guest,
            ),
        };
        let cwd_trimmed = opts.cwd.trim();
        if cwd_trimmed.is_empty() {
            return Err("Session working directory (cwd) cannot be empty.".into());
        }
        let cwd_path = PathBuf::from(cwd_trimmed);
        let role = opts.role;
        let requested_handle = opts
            .handle
            .as_deref()
            .map(str::trim)
            .filter(|h| !h.is_empty());
        let requested_channel = opts
            .channel
            .as_deref()
            .map(str::trim)
            .filter(|c| !c.is_empty());
        let registration = match opts.workbench_skills.take() {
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

        // Never let deletion, visibility or backend changes interleave with
        // binding a member and publishing its pinned session.
        let _admission_guard = self.admit()?;
        let check = |backend| self.new_session_guest(&opts, driver, backend, explicit);
        let (channel_id, resolved_handle, push_guard, repl_guest) = if let Some(ch_ref) =
            requested_channel
        {
            let private_invite =
                admission == SessionAdmission::LocalAdmin && self.comms.is_private_room(ch_ref);
            if private_invite
                && role == AgentRole::Steward
                && self.inner.lock().unwrap().bound_stewards(ch_ref) > 0
            {
                return Err(
                    "Room already has a steward. Stop or remove it before starting another.".into(),
                );
            }
            let (id, handle, guest) = self
                .comms
                .bind_new_session_checked(
                    &session_id,
                    &cwd_path,
                    driver.harness_kind(),
                    requested_handle,
                    ch_ref,
                    if private_invite {
                        SessionAdmission::LocalAdmin
                    } else {
                        SessionAdmission::Agent
                    },
                    |room, backend| {
                        // The lease was authorized for an exact room. Don't bind
                        // to a namesake if it disappeared during acquisition.
                        if pooled && room != Some(ch_ref) {
                            return Err("Stale session admission".into());
                        }
                        check(backend)
                    },
                )
                .inspect_err(|_| self.comms.detach_peer(&session_id))?;
            let push = self.comms.acquire_push(&session_id, Some(&id));
            (Some(id), Some(handle), Some(push), guest)
        } else {
            let guest = check(self.comms.new_session_backend(None)?)?;
            (None, requested_handle.map(str::to_owned), None, guest)
        };
        let cloned_checkpoint = if let Some((src_cp_id, src_sid)) = branch_source {
            let store = self
                .store
                .as_ref()
                .ok_or_else(|| "Context store is not configured".to_string())?;
            match store.clone_checkpoint_for_branch(
                &src_cp_id,
                &src_sid,
                &session_id,
                channel_id.clone(),
                now_ms(),
            ) {
                Ok(cloned) => Some(cloned),
                Err(e) => {
                    drop(push_guard);
                    if channel_id.is_some() {
                        self.comms.remove_peer(&session_id);
                    }
                    return Err(e);
                }
            }
        } else {
            None
        };
        let active_checkpoint_id = cloned_checkpoint.as_ref().map(|c| c.id.clone());
        let last_checkpoint_stats = cloned_checkpoint.as_ref().map(|c| c.telemetry());
        let trimmed =
            |value: Option<String>| value.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
        let model = trimmed(opts.model);
        let system_prompt = trimmed(opts.system_prompt);
        let parent_session_id = trimmed(opts.parent_session_id);

        let ctx_cfg = self.context_config_policy();
        let mut summary = SessionSummary {
            id: session_id.clone(),
            driver: driver.name().into(),
            cwd: cwd_trimmed.to_string(),
            model,
            available_models: Vec::new(),
            channel_id,
            handle: resolved_handle,
            parent_session_id,
            role,
            status: SessionStatus::Starting,
            last_error: None,
            resume_mode: None,
            interrupted_turn_seq: None,
            last_turn_metrics: None,
            context_usage: None,
            active_checkpoint_id: active_checkpoint_id.clone(),
            auto_rotate_percent: None,
            last_checkpoint_stats,
        };
        Self::enrich_summary_with(&ctx_cfg, &mut summary, false);

        let launched = self.launch(
            Launch {
                repl_guest,
                driver,
                summary,
                system_prompt,
                slot_env,
                writer,
                push_guard,
            },
            LaunchMode::Fresh { registration },
        );
        if launched.is_err() && active_checkpoint_id.is_some() {
            if let Some(ref store) = self.store {
                store.send(StoreOp::DeleteSessionContext {
                    session_id: session_id.clone(),
                });
            }
        }
        launched
    }

    /// If `session_id` is a detached pooled session
    /// without an active in-memory lease, re-lease and rebind its own slot via
    /// the pool actor without holding `wake_lock` or `inner`.
    async fn reacquire_for_resume(
        self: &Arc<Self>,
        session_id: &str,
        intent: WakeIntent<'_>,
    ) -> Result<bool, String> {
        drop(self.admit()?);
        let rebind = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.runtime.ensure_available()?;
            intent.validate(self, entry)?;
            self.check_janet_entry(entry, None)?;
            if entry.runtime.live.is_some() {
                return Ok(false);
            }
            if matches!(entry.summary.status, SessionStatus::Stopped) {
                return Err(format!("Session '{session_id}' is permanently stopped."));
            }
            if !matches!(
                entry.summary.status,
                SessionStatus::Hibernated | SessionStatus::Interrupted | SessionStatus::Error
            ) {
                return Ok(false);
            }
            let cwd_path = PathBuf::from(&entry.summary.cwd);
            if let Some((room, handle)) = inner.pi_error_identity(&entry.summary)? {
                self.comms.check_recovery_member(session_id, room, handle)?;
            }
            // Register pending rebind while still holding `inner` (canonical lock
            // order: `inner` -> `pool.state`) so a concurrent `stop_session_settled`
            // either observes `Stopped` first or fences and awaits rollback.
            self.pool.begin_rebind(session_id, &cwd_path)?
        };
        let Some(handle) = rebind else {
            return Ok(false);
        };
        match handle.complete().await {
            Ok(reacquired) => Ok(reacquired),
            Err(err) => {
                let live_non_recovering = self
                    .inner
                    .lock()
                    .unwrap()
                    .sessions
                    .get(session_id)
                    .is_some_and(|e| e.runtime.active() && !e.runtime.recovering());
                if live_non_recovering {
                    Ok(false)
                } else {
                    Err(err)
                }
            }
        }
    }

    /// Wake a detached session, including `Error` (native driver resume when available,
    /// falling back to compact room + turn context replay). Optionally re-enqueues an interrupted turn.
    pub async fn wake_session(
        self: &Arc<Self>,
        session_id: &str,
        retry_interrupted: bool,
    ) -> Result<SessionSummary, String> {
        // A refused wake must not start background delivery. Revalidate under
        // the session locks before pool rebind and again before attachment.
        if !self.router_started.load(Ordering::Acquire) {
            let inner = self.inner.lock().unwrap();
            if let Some(entry) = inner.sessions.get(session_id) {
                self.check_janet_entry(entry, None)?;
            }
        }
        self.ensure_channel_router();
        let intent = if retry_interrupted {
            WakeIntent::Retry
        } else {
            WakeIntent::Resume
        };
        let reacquired = self.reacquire_for_resume(session_id, intent).await?;
        // Claim the detached -> live transition across spawn. Simultaneous user
        // resume and room wake must not open two writers on the native fork.
        let guard = match self.admit() {
            Ok(g) => g,
            Err(err) => {
                if reacquired && self.live_summary(session_id).is_none() {
                    self.pool.close_session(session_id);
                }
                return Err(err);
            }
        };
        let result = self.wake_session_locked(&guard, session_id, intent);
        if result.is_err() && reacquired && self.live_summary(session_id).is_none() {
            self.pool.close_session(session_id);
        }
        result
    }

    fn check_child_owner(&self, caller_id: &str, session_id: &str) -> Result<(), String> {
        let inner = self.inner.lock().unwrap();
        let entry = inner
            .sessions
            .get(session_id)
            .filter(|e| self.session_visible(caller_id, e))
            .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
        if entry.summary.parent_session_id.as_deref() != Some(caller_id) {
            return Err(format!(
                "Only the owning parent session may resume '{session_id}'."
            ));
        }
        Ok(())
    }

    pub(crate) async fn resume_child_session(
        self: &Arc<Self>,
        caller_id: &str,
        session_id: &str,
        retry_interrupted: bool,
    ) -> Result<SessionSummary, String> {
        self.check_child_owner(caller_id, session_id)?;
        self.wake_session(session_id, retry_interrupted).await
    }

    fn wake_session_locked(
        self: &Arc<Self>,
        guard: &std::sync::MutexGuard<'_, Phase>,
        session_id: &str,
        intent: WakeIntent<'_>,
    ) -> Result<SessionSummary, String> {
        if !guard.running() {
            return Err("daemon draining; retry after restart".into());
        }
        self.resume_locked(session_id, intent, None)
    }

    fn resume_locked(
        self: &Arc<Self>,
        session_id: &str,
        intent: WakeIntent<'_>,
        handoff: Option<Handoff>,
    ) -> Result<SessionSummary, String> {
        let (summary, repl_guest, system_prompt, resume_handle, strict_native, retry) = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.runtime.ensure_available()?;
            intent.validate(self, entry)?;
            let repl_guest = self.check_janet_entry(entry, None)?;
            if entry.runtime.live.is_some() {
                if !intent.automatic()
                    && entry.runtime.auto_paused
                    && entry.summary.status == SessionStatus::Idle
                {
                    entry.runtime.auto_paused = false;
                    entry.summary.last_error = None;
                    entry.persist(self.store.as_deref());
                    self.publish_summary(entry);
                    self.comms.coordination_ready.notify_one();
                }
                return Ok(entry.summary.clone());
            }
            if matches!(entry.summary.status, SessionStatus::Stopped) {
                return Err(format!("Session '{session_id}' is permanently stopped."));
            }
            let parsed_handle = entry
                .driver_handle_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<DriverSessionHandle>(s).ok());
            let retry = match entry.runtime.turn {
                TurnState::Interrupted { seq, audience } if matches!(intent, WakeIntent::Retry) => {
                    // Never substitute another prompt or infer consent from room membership.
                    let turn = entry
                        .turns
                        .iter()
                        .find(|t| t.seq == seq && t.role == "user")
                        .ok_or("Interrupted prompt unavailable; resume without retrying.")?;
                    Some(SessionCommand::Prompt {
                        source_seq: None,
                        prompt: turn.text.clone(),
                        audience,
                        failover_retry: None,
                    })
                }
                _ => intent
                    .key()
                    .map(|key| SessionCommand::Coordinate(key.clone())),
            };
            (
                entry.summary.clone(),
                repl_guest,
                entry.system_prompt.clone(),
                parsed_handle,
                entry.imported_through.is_some(),
                retry,
            )
        };
        let driver = InteractiveDriver::from_name(&summary.driver)?;
        let cwd_path = PathBuf::from(&summary.cwd);
        if strict_native && (!cwd_path.is_dir() || resume_handle.is_none()) {
            return Err("Native fork or its original working directory is unavailable".into());
        }
        // A room's mounts do not determine its sessions' working directories.
        if !self.pool.is_bound(session_id) {
            self.pool.reject_bare(&cwd_path)?;
        }
        let mut slot_env = Default::default();
        let writer = self
            .pool
            .writer(session_id, &cwd_path, true, &mut slot_env)
            .map_err(|e| e.to_string())?;
        if !cwd_path.is_dir() {
            return Err(format!("Session working directory '{}' is unavailable. Restore it or start a new session with an explicit cwd.", cwd_path.display()));
        }
        let mut push_guard: Option<PushGuard> = None;
        let mut restored_peer = false;
        // Recheck under the admission gate after the asynchronous pool rebind.
        let recovery = self.inner.lock().unwrap().pi_error_identity(&summary)?;
        if let Some((room, handle)) = recovery {
            let (push, created) = self.comms.restore_recovery_peer(
                session_id,
                room,
                handle,
                &cwd_path,
                driver.harness_kind(),
            )?;
            push_guard = Some(push);
            restored_peer = created;
        } else if let Some(ref ch_id) = summary.channel_id {
            let require_membership =
                intent.automatic() || strict_native || self.comms.is_private_room(ch_id);
            self.comms
                .touch_peer(session_id, &cwd_path, driver.harness_kind());
            if let Some(ref h) = summary.handle {
                let claim =
                    self.comms
                        .claim_handle(session_id, &cwd_path, h, HandleScope::Room(ch_id));
                if require_membership {
                    claim?;
                }
            } else {
                let _ = self.comms.peer_me(session_id, &cwd_path);
            }
            if !intent.automatic() {
                let joined = self.comms.join_channel(session_id, &cwd_path, ch_id);
                if require_membership {
                    joined?;
                }
            }
            push_guard = Some(self.comms.acquire_push(session_id, Some(ch_id)));
        }

        if intent.automatic() {
            let inner = self.inner.lock().unwrap();
            intent.validate(self, &inner.sessions[session_id])?;
        }
        self.launch(
            Launch {
                repl_guest,
                driver,
                summary,
                system_prompt,
                slot_env,
                writer,
                push_guard,
            },
            LaunchMode::Resume {
                handle: resume_handle,
                strict_native,
                retry,
                handoff,
            },
        )
        .inspect_err(|_| {
            if restored_peer {
                self.comms.detach_peer(session_id);
            }
        })
    }

    fn launch(
        self: &Arc<Self>,
        launch: Launch,
        mut mode: LaunchMode,
    ) -> Result<SessionSummary, String> {
        let Launch {
            repl_guest,
            driver,
            summary,
            system_prompt,
            mut slot_env,
            writer,
            push_guard,
        } = launch;
        let session_id = summary.id.clone();
        let cwd_path = PathBuf::from(&summary.cwd);
        let channel = summary.channel_id.as_deref();
        let is_resume = matches!(mode, LaunchMode::Resume { .. });
        let (registration, resume_handle, strict_native) = match &mut mode {
            LaunchMode::Fresh { registration, .. } => (registration.take(), None, false),
            LaunchMode::Resume {
                handle,
                strict_native,
                ..
            } => (None, handle.take(), *strict_native),
        };
        if let Some(wrapper) = slot_env.get("RUSTC_WRAPPER").cloned() {
            slot_env.insert("CANT_POOL_RUSTC_WRAPPER".into(), wrapper);
        }
        // Preflight before bind/rebind; recheck the actual backend at issuance.
        let language = self.managed_language(Some(repl_guest))?;
        self.check_janet_summary(language, &summary, Some(driver))?;
        slot_env.remove("CANT_REPL_LAUNCH");
        let spawn_env = InteractiveSpawnEnv {
            repl_guest,
            launch: self
                .janet_launches
                .get()
                .map(|_| cant_protocol::daemon::ReplLaunchId(Uuid::new_v4().to_string())),
            daemon_socket: self.daemon_socket.get().cloned(),
            slot_env,
            session_id: session_id.clone(),
            room_channel: summary.channel_id.clone().or_else(|| {
                summary
                    .parent_session_id
                    .as_deref()
                    .and_then(|pid| self.room_channel_for_session(pid))
                    .filter(|ch| !self.comms.is_private_room(ch))
            }),
            session_skills: self.launch_skills_for(
                language,
                &session_id,
                driver,
                channel,
                &cwd_path,
                registration.as_ref(),
            ),
            model: summary.model.clone(),
            system_prompt,
            pi_session_file: (driver == InteractiveDriver::Pi)
                .then(|| {
                    self.store.as_ref().and_then(|s| {
                        if resume_handle.is_none() {
                            if let Some(cp_id) = summary.active_checkpoint_id.as_deref() {
                                return s.fresh_pi_session_path(&session_id, cp_id);
                            }
                        }
                        s.pi_session_path(&session_id)
                    })
                })
                .flatten(),
            resume_handle,
            strict_native,
        };
        let mut proc = match InteractiveBackend::spawn_resolved(
            Ok(driver),
            &self.launch,
            &cwd_path,
            &spawn_env,
        ) {
            Ok(p) => p,
            Err(e) => {
                drop(push_guard);
                if !is_resume && channel.is_some() {
                    self.comms.remove_peer(&session_id);
                }
                return Err(e);
            }
        };
        if let (Some(channel), Some(skills)) = (channel, registration) {
            self.comms
                .register_workbench_skills(&session_id, channel, skills);
        }
        let (summary, generation, inbox, init, failover_origin) = {
            let mut inner = self.inner.lock().unwrap();
            let (retry, handoff) = match mode {
                LaunchMode::Resume { retry, handoff, .. } => (retry, handoff),
                LaunchMode::Fresh { .. } => {
                    inner.order.push(session_id.clone());
                    inner.sessions.insert(
                        session_id.clone(),
                        SessionEntry {
                            repl_guest: Some(repl_guest),
                            imported_through: None,
                            summary: summary.clone(),
                            turns: Vec::new(),
                            next_turn_seq: 0,
                            system_prompt: spawn_env.system_prompt.clone(),
                            driver_handle_json: None,
                            resume_mode: None,
                            created_at: now_ms(),
                            runtime: SessionRuntime::default(),
                            pending_permissions: HashMap::new(),
                            pending_rotation: None,
                            checkpoint_seed_pending: summary.active_checkpoint_id.is_some(),
                            sample_origin: None,
                        },
                    );
                    (None, None)
                }
            };
            let entry = inner
                .sessions
                .get_mut(&session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.summary.cwd = summary.cwd;
            entry.summary.status = SessionStatus::Starting;
            entry.summary.last_error = None;
            entry.pending_rotation = None;
            let adopted_handoff = entry.runtime.rotating_handoff.take();
            let inbox = entry
                .runtime
                .attach(retry.map(|cmd| self.admitted(&session_id, cmd)));
            let (init, failover_origin) = if let Some(Handoff {
                init,
                pending,
                overflow,
                failover_origin,
            }) = handoff
            {
                // The old bounded inbox is fenced and the new one still private.
                // Transfer every command, including durable notice reservations.
                let live = entry.runtime.live.as_mut().unwrap();
                for cmd in pending {
                    if let SessionCommand::Coordinate(key) = &cmd.command {
                        live.queued.insert(key.clone());
                    }
                    live.cmd_tx.try_send(cmd).expect("handoff fits empty inbox");
                }
                if !overflow.is_empty() {
                    for cmd in &overflow {
                        if let SessionCommand::Coordinate(key) = &cmd.command {
                            live.queued.insert(key.clone());
                        }
                    }
                    live.overflow = overflow;
                    live.overflow_ready.notify_one();
                }
                init.set(DrainPhase::Initializing, None);
                (init, failover_origin)
            } else {
                (
                    self.drain.ticket(&session_id, DrainPhase::Initializing),
                    None,
                )
            };
            if let Some(saved) = adopted_handoff.filter(|q| !q.is_empty()) {
                let live = entry.runtime.live.as_mut().unwrap();
                for cmd in saved {
                    if let SessionCommand::Coordinate(key) = &cmd.command {
                        live.queued.insert(key.clone());
                    }
                    live.overflow.push_back(cmd);
                }
                live.overflow_ready.notify_one();
            }
            if matches!(entry.runtime.turn, TurnState::Idle) {
                entry.summary.interrupted_turn_seq = None;
            }
            entry.persist(self.store.as_deref());
            self.jobs.register_managed(&session_id);
            self.comms
                .register_managed(&session_id, entry.summary.channel_id.as_deref());
            (
                entry.summary.clone(),
                entry.runtime.generation,
                inbox,
                init,
                failover_origin,
            )
        };
        self.ensure_channel_router();
        self.comms.coordination_ready.notify_one();
        proc.child()
            .supervise_group(&writer, Some(self.drain.owner()));
        let exit = RuntimeExit {
            sessions: self.clone(),
            id: session_id.clone(),
            generation,
            _writer: writer,
        };
        self.publish_snapshot(summary.clone());
        #[cfg(test)]
        assert!(is_resume || !self.panic_before_supervisor.load(Ordering::Relaxed));
        self.drain.supervise(Self::run_session(
            exit,
            summary.clone(),
            language,
            spawn_env,
            proc,
            (inbox, init),
            push_guard,
            is_resume,
            failover_origin,
        ));
        Ok(summary)
    }

    fn has_pending_checkpoint_seed(&self, session_id: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .sessions
            .get(session_id)
            .is_some_and(|e| e.checkpoint_seed_pending && e.summary.active_checkpoint_id.is_some())
    }

    /// Atomically validate/fetch the owned checkpoint seed and clear `checkpoint_seed_pending`
    /// in SQLite BEFORE updating RAM; propagates storage/missing-seed errors cleanly.
    fn consume_pending_checkpoint_seed(&self, session_id: &str) -> Result<Option<String>, String> {
        let mut inner = self.inner.lock().unwrap();
        let Some(entry) = inner.sessions.get_mut(session_id) else {
            return Ok(None);
        };
        if !entry.checkpoint_seed_pending {
            return Ok(None);
        }
        let Some(cp_id) = entry.summary.active_checkpoint_id.clone() else {
            return Err("Pending checkpoint seed has no active checkpoint ID.".into());
        };
        let Some(ref store) = self.store else {
            return Err("Durable state store unavailable for pending checkpoint seed.".into());
        };
        let seed = store.consume_pending_checkpoint_seed(session_id, &cp_id)?;
        entry.checkpoint_seed_pending = false;
        Ok(Some(seed))
    }

    fn build_resume_replay_preamble(
        &self,
        session_id: &str,
        exclude_turn_seq: u64,
    ) -> Option<String> {
        let (active_cp, fallback_turns) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner.sessions.get(session_id)?;
            let prior_turns: Vec<SessionTurn> = entry
                .turns
                .iter()
                .filter(|t| t.seq < exclude_turn_seq)
                .cloned()
                .collect();
            (entry.summary.active_checkpoint_id.clone(), prior_turns)
        };
        if let Some(ref store) = self.store {
            // Non-native ContextReplay fallback: use observation-masked durable frame projection,
            // excluding the just-claimed live turn so it is never duplicated and legacy v19
            // sessions without prior frames fall through cleanly to legacy turn history.
            let cfg = self.context_config_policy();
            let prior_brief = active_cp.as_deref().and_then(|id| {
                let cp = store.get_context_checkpoint(id).ok().flatten()?;
                if cp.session_id == session_id && !cp.brief.trim().is_empty() {
                    Some((cp.id, cp.brief))
                } else {
                    None
                }
            });
            let (digest_rev, digest_snapshot) = self
                .room_channel_for_session(session_id)
                .map(|ch| self.comms.room_digest_info(&ch))
                .unwrap_or((None, None));
            let opts = crate::store::context::SliceOptions {
                recent_full_frames: cfg.context.recent_full_frames,
                max_seed_tokens: cfg.context.max_seed_tokens,
                header_label: active_cp.clone().unwrap_or_else(|| "context-replay".into()),
                brief: None,
                prior_brief,
                pins: Some(self.snapshot_pins(session_id)),
                digest_rev,
                digest_snapshot,
                carry_pinned: true,
                exclude_turn_seq: Some(exclude_turn_seq),
            };
            if let Ok(proj) =
                store.slice_context_frames(session_id, active_cp.clone(), None, None, opts)
            {
                if !proj.frames.is_empty() {
                    return Some(proj.seed_text);
                }
            }
            if let Some(cp_id) = active_cp {
                if let Ok(Some(cp)) = store.get_context_checkpoint(&cp_id) {
                    if cp.session_id == session_id {
                        return Some(cp.projected_seed);
                    }
                }
            }
        }
        if fallback_turns.is_empty() {
            return None;
        }
        let recent: Vec<String> = fallback_turns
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
        exit: RuntimeExit,
        summary: SessionSummary,
        pin_language: Language,
        spawn_env: InteractiveSpawnEnv,
        mut proc: InteractiveBackend,
        (inbox, init): (Inbox, Ticket),
        mut push_guard: Option<PushGuard>,
        is_resume: bool,
        failover_origin: Option<Box<FailoverOrigin>>,
    ) {
        let mgr = &exit.sessions;
        let runtime_gen = exit.generation;
        // The process, not mutable session metadata, decides whether a handoff is needed.
        let current_driver = match &proc {
            InteractiveBackend::Agy(_) => InteractiveDriver::Agy,
            InteractiveBackend::Pi(_) => InteractiveDriver::Pi,
            InteractiveBackend::Codex(_) => InteractiveDriver::Codex,
        };
        let SessionSummary {
            id: session_id,
            cwd,
            channel_id,
            handle,
            role,
            ..
        } = summary;
        let cwd_path = PathBuf::from(cwd);
        let Inbox {
            overflow_ready,
            mut cmd_rx,
            mut perm_reply_rx,
            mut cancel_rx,
            stop,
        } = inbox;
        let init_started = Instant::now();
        let init_outcome = match proc.initialize(&cwd_path, &spawn_env, &stop).await {
            Ok(outcome) => outcome,
            Err(err) => {
                let err = if !stop.is_cancelled() {
                    if let Some(origin) = failover_origin {
                        let msg = format!(
                            "{}{}; auto-failover ({} -> {}/{}) failed: {}",
                            coordination::QUOTA_PAUSE,
                            origin.quota_code,
                            origin.from_driver,
                            origin.to_driver,
                            origin.to_model,
                            redact(err)
                        );
                        mgr.pause_with_quota_error(
                            &session_id,
                            runtime_gen,
                            SessionStatus::Error,
                            msg.clone(),
                            Some(origin.handoff_stamp),
                            None,
                        );
                        msg
                    } else {
                        err
                    }
                } else {
                    err
                };
                exit.fail(proc, push_guard, &stop, err, None).await;
                return;
            }
        };

        // Record driver resume handle & resume mode.
        let mut active_observed_model = init_outcome
            .observed_model
            .clone()
            .or_else(|| init_outcome.model.clone());
        let Some(driver_version) = mgr
            .resolve_driver_version(current_driver, init_outcome.driver_version.clone(), &stop)
            .await
        else {
            let _ = proc.shutdown().await;
            drop(push_guard);
            mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
            return;
        };
        let (mut driver_compaction_config, policy) = {
            let roots = mgr.compaction_config_roots();
            let cwd_for_cfg = cwd_path.clone();
            let sessions = Arc::clone(mgr);
            let cfg_task = tokio::task::spawn_blocking(move || {
                (
                    compaction::load_driver_compaction_config(current_driver, &roots, &cwd_for_cfg),
                    sessions.context_config_policy(),
                )
            });
            tokio::select! {
                biased;
                _ = stop.cancelled() => {
                    let _ = proc.shutdown().await;
                    drop(push_guard);
                    mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
                    return;
                }
                res = cfg_task => res.unwrap_or_else(|_| (compaction::DriverCompactionConfig::None, Default::default())),
            }
        };
        driver_compaction_config
            .apply_driver_auto_compaction_flag(init_outcome.auto_compaction_enabled);
        let mut peak_tracker = compaction::CompactionPeakTracker::default();
        let handle_json = init_outcome
            .driver_handle
            .as_ref()
            .and_then(|h| serde_json::to_string(h).ok());
        let origin = SampleOrigin::new(handle_json.as_deref(), &driver_version);
        let published = {
            let mut gate = mgr.gate();
            if !mgr.continuing(&mut gate) {
                false
            } else {
                let resume_mode = if is_resume {
                    Some(if init_outcome.resumed_natively {
                        ResumeMode::Native
                    } else {
                        ResumeMode::ContextReplay
                    })
                } else {
                    None
                };
                let mut inner = mgr.inner.lock().unwrap();
                inner
                    .sessions
                    .get_mut(&session_id)
                    .filter(|entry| {
                        entry.runtime.generation == runtime_gen
                            && !stop.is_cancelled()
                            && entry.summary.status != SessionStatus::Stopped
                            // The inbox also identifies the exact writer if a SID is reused.
                            && entry.runtime.live.as_ref().is_some_and(|live| {
                                !live.stop.is_cancelled()
                                    && Arc::ptr_eq(&live.overflow_ready, &overflow_ready)
                            })
                    })
                    .map(|entry| {
                        let handle_changed =
                            handle_json.is_some() && entry.driver_handle_json != handle_json;
                        let configured_mismatch =
                            active_observed_model.as_deref().is_some_and(|model| {
                                entry.summary.model.as_deref().is_some_and(|prev| {
                                    !observed_model_matches_configured(prev, model)
                                })
                            });
                        let sample_changed =
                            entry.summary.context_usage.as_ref().is_some_and(|u| {
                                init_outcome
                                    .observed_context_window
                                    .is_some_and(|w| u.context_window.get() != w)
                                    || active_observed_model
                                        .as_ref()
                                        .zip(u.model.as_ref())
                                        .is_some_and(|(a, b)| a != b)
                            });
                        if !init_outcome.resumed_natively
                            || handle_changed
                            || configured_mismatch
                            || sample_changed
                        {
                            entry.summary.context_usage = None;
                            entry.sample_origin = None;
                        } else if let Some(preserved) = entry.summary.context_usage.as_mut() {
                            // Historical occupancy may still be useful to display. Never promote it
                            // to a sample of this process merely because the process attached.
                            let proven = origin.is_some()
                                && entry.sample_origin == origin
                                && handle_json == entry.driver_handle_json
                                && active_observed_model.as_deref().is_some_and(|m| {
                                    !m.is_empty() && Some(m) == preserved.model.as_deref()
                                })
                                && init_outcome.observed_context_window
                                    == Some(preserved.context_window.get());
                            if proven {
                                peak_tracker.seed_from_preserved_usage(preserved);
                            } else {
                                entry.sample_origin = None;
                                preserved.set_compaction_ceiling(None);
                            }
                            mgr.enrich_context_usage(
                                preserved,
                                current_driver.name(),
                                &driver_version,
                                &driver_compaction_config,
                            );
                        }
                        if handle_json.is_some() {
                            entry.set_driver_handle(handle_json.clone());
                            if let Some(id) = spawn_env.launch {
                                entry.runtime.janet_launch = Some(janet::Published::new(
                                    id,
                                    cwd_path.to_string_lossy().into_owned(),
                                    &stop,
                                ));
                            }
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
                        entry.summary.status = SessionStatus::Idle;
                        entry.summary.last_error = None;
                        Self::enrich_summary_with(
                            &policy,
                            &mut entry.summary,
                            entry.imported_through.is_some(),
                        );
                        if !mgr.shutting_down.load(Ordering::SeqCst) {
                            entry.persist(mgr.store.as_deref());
                            if let Some(ref store) = mgr.store {
                                if handle_json.is_some() {
                                    store.send(StoreOp::UpdateDriverHandle {
                                        session_id: session_id.clone(),
                                        driver_handle_json: handle_json,
                                    });
                                }
                            }
                        }
                        mgr.publish_summary(entry);
                    })
                    .is_some()
            }
        };
        if !published {
            let _ = proc.shutdown().await;
            drop(push_guard);
            mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
            return;
        }
        if let Some(origin) = failover_origin {
            mgr.emit_failover_activity(
                &session_id,
                origin.turn_seq,
                origin.from_driver,
                origin.from_model.as_deref(),
                origin.to_driver,
                active_observed_model.as_deref().unwrap_or(&origin.to_model),
            );
        }

        let mut pending_init_ms = Some(init_started.elapsed().as_millis() as u64);
        drop(init);
        mgr.comms.coordination_ready.notify_one();
        // An imported conversation or an idle writer relaunched before its
        // first prompt can have a native handle but no Cant primer yet.
        let needs_primer = (spawn_env.strict_native || channel_id.is_some())
            && mgr
                .inner
                .lock()
                .unwrap()
                .sessions
                .get(&session_id)
                .is_some_and(|e| e.next_turn_seq == 0);
        let native_resume = is_resume && init_outcome.resumed_natively;
        let has_native_primer = native_resume && !needs_primer;
        let started_from_checkpoint = mgr.has_pending_checkpoint_seed(&session_id);
        let mut seed_delivered_this_handle = false;
        let context_resume = is_resume && !init_outcome.resumed_natively;
        let mut turns_on_handle: u64 = 0;
        let syntax = pin_language.prompt_syntax();
        let mut skill_context = spawn_env.session_skills.format_prompt_context(syntax);

        let mut immediate_cmd: Option<Admitted> = None;
        let mut pending_failover_seed: Option<String> = None;

        loop {
            let Admitted {
                command: cmd,
                ticket,
            } = if let Some(cmd) = immediate_cmd.take() {
                cmd
            } else {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = proc.child().wait(), if mgr.pool.subscribe().is_ok() => {
                        let stderr = proc.shutdown().await;
                        drop(push_guard);
                        mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Error(enrich_error("Session process exited".into(), &stderr)));
                        return;
                    }
                    maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                        Some(c) => c,
                        None => break,
                    },
                    _ = overflow_ready.notified() => match mgr.take_overflow(&session_id, runtime_gen, &mut cmd_rx) {
                        Some(c) => c,
                        None => continue,
                    },
                }
            };

            if !mgr.continuing(&mut mgr.gate()) {
                break;
            }
            mgr.comms.coordination_ready.notify_one();
            let (cmd, claim) = match cmd {
                SessionCommand::Coordinate(key) => {
                    match mgr.begin_coordination(&key, runtime_gen) {
                        Ok(Some(NoticeClaim { prompt, seq, kind })) => (
                            SessionCommand::Prompt {
                                prompt,
                                source_seq: kind.source_seq(),
                                audience: kind.audience(),
                                failover_retry: None,
                            },
                            Some((seq, kind)),
                        ),
                        Ok(None) => {
                            if mgr.is_recovering(&session_id) {
                                break;
                            }
                            continue;
                        }
                        Err(_) => {
                            exit.fail(
                                proc,
                                push_guard,
                                &stop,
                                "Could not claim durable coordination turn".into(),
                                None,
                            )
                            .await;
                            return;
                        }
                    }
                }
                other => (other, None),
            };
            match cmd {
                SessionCommand::Coordinate(_) => unreachable!(),
                SessionCommand::Prompt {
                    prompt,
                    audience,
                    source_seq,
                    failover_retry,
                } => {
                    let original_prompt = prompt.clone();
                    let failover_attempted = failover_retry.is_some();
                    while cancel_rx.try_recv().is_ok() {}
                    let is_manual_compact_turn = compaction::is_manual_compact_prompt(&prompt);
                    if is_manual_compact_turn {
                        peak_tracker.on_manual_compact_turn_start();
                    }
                    let recovery = matches!(
                        claim,
                        Some((_, NoticeKind::Recovery | NoticeKind::RecoveryOnly))
                    );
                    // A direct thread has its own reply instruction. Never forward
                    // its response excerpt to a home-room parent as a handoff.
                    let direct = audience == TurnAudience::Direct;
                    let (turn_seq, turn_origin, before) = if let Some(retry) = failover_retry {
                        match mgr.reclaim_turn_for_failover(
                            &session_id,
                            runtime_gen,
                            retry.turn_seq,
                        ) {
                            Ok(Some(seq)) => (seq, retry.origin, retry.before),
                            Ok(None) => break,
                            Err(_) => {
                                exit.fail(
                                    proc,
                                    push_guard,
                                    &stop,
                                    "Could not re-claim session turn for failover".into(),
                                    None,
                                )
                                .await;
                                return;
                            }
                        }
                    } else {
                        let turn_seq = match claim {
                            Some((seq, _)) => seq,
                            None => {
                                match mgr.begin_prompt(&session_id, runtime_gen, &prompt, audience)
                                {
                                    Ok(Some(seq)) => seq,
                                    Ok(None) => break,
                                    Err(_) => {
                                        exit.fail(
                                            proc,
                                            push_guard,
                                            &stop,
                                            "Could not claim session turn".into(),
                                            None,
                                        )
                                        .await;
                                        return;
                                    }
                                }
                            }
                        };
                        let before = channel_id
                            .as_deref()
                            .filter(|_| !recovery && !direct)
                            .and_then(|ch_id| mgr.snapshot_child_room_rev(&session_id, ch_id));
                        let turn_origin = claim.map_or(NoticeKind::Ordinary, |(_, kind)| kind);
                        (turn_seq, turn_origin, before)
                    };

                    let stamp = TurnStamp {
                        generation: runtime_gen,
                        seq: turn_seq,
                        origin: turn_origin,
                        audience,
                        before,
                    };

                    if is_manual_compact_turn {
                        mgr.with_active_turn(&session_id, stamp, |entry| {
                            mgr.publish_usage(entry, None, None);
                        });
                    }

                    // Atomically fetch + consume durable checkpoint seed ONLY after an eligible
                    // non-recovery turn is claimed; propagate storage/missing-seed failures cleanly.
                    let mut consumed_checkpoint_seed: Option<String> = None;
                    let context = if let Some(seed) = pending_failover_seed.take() {
                        consumed_checkpoint_seed = Some(seed.clone());
                        Some(seed)
                    } else if !recovery && !mgr.cwd_diverged(&session_id, &cwd_path) {
                        match mgr.consume_pending_checkpoint_seed(&session_id) {
                            Ok(Some(seed)) => {
                                seed_delivered_this_handle = true;
                                consumed_checkpoint_seed = Some(seed.clone());
                                Some(seed)
                            }
                            Ok(None) if context_resume && turns_on_handle == 0 => {
                                mgr.build_resume_replay_preamble(&session_id, turn_seq)
                            }
                            Ok(None) => None,
                            Err(err) => {
                                exit.fail(
                                    proc,
                                    push_guard,
                                    &stop,
                                    format!("Could not consume pending checkpoint seed: {err}"),
                                    Some(stamp),
                                )
                                .await;
                                return;
                            }
                        }
                    } else {
                        None
                    };

                    ticket.set(DrainPhase::Running, Some(turn_seq));
                    let prompt = match channel_id
                        .as_deref()
                        .and_then(|room| audience.instruction(room, role, pin_language))
                    {
                        Some(instruction) => format!("{instruction}\n{prompt}"),
                        None => prompt,
                    };
                    let native_room_resume = channel_id
                        .as_deref()
                        .filter(|_| turns_on_handle == 0 && has_native_primer);
                    let effective_prompt = if let Some(room) = native_room_resume {
                        let guidance =
                            mgr.resumed_room_guidance(pin_language, &session_id, room, role);
                        format!("{guidance}\n\n{prompt}")
                    } else if turns_on_handle == 0 && !has_native_primer {
                        if let Some(ref ch_id) = channel_id {
                            match mgr.build_room_primer(
                                pin_language,
                                &session_id,
                                ch_id,
                                handle.as_deref(),
                                role,
                                spawn_env.system_prompt.as_deref(),
                            ) {
                                Some(primer) => format!("{primer}\n\n{prompt}"),
                                None => prompt,
                            }
                        } else if let Some(ref sp) = spawn_env.system_prompt {
                            format!("[instructions]\n{sp}\n\n{prompt}")
                        } else {
                            prompt
                        }
                    } else {
                        prompt
                    };
                    // A native handle may contain another guest's instructions even
                    // without a room, a prior Cant turn, or a projected seed.
                    let refresh_guest = turns_on_handle == 0
                        && matches!(syntax, PromptSyntax::Janet | PromptSyntax::PsychoScript);
                    let effective_prompt = if refresh_guest && channel_id.is_none() {
                        format!("{}\n\n{effective_prompt}", pin_language.repl_guidance())
                    } else {
                        effective_prompt
                    };
                    // Stored projections may include another guest's recovery syntax.
                    // Correct it after the history, outside the immutable seed and its budget.
                    let effective_prompt = match context {
                        Some(seed) => format!(
                            "{seed}\n\n[context recovery · {}] {}\n\n{effective_prompt}",
                            pin_language.name, pin_language.recovery_guidance(),
                        ),
                        None if refresh_guest && native_resume => format!(
                            "[workbench-resume]\n{}\n{effective_prompt}",
                            pin_language.recovery_guidance(),
                        ),
                        None if native_room_resume.is_some() => format!(
                            "[workbench-resume]\nCurrent `repl` syntax ({}) supersedes earlier REPL instructions. Do not replay prior calls.\n{effective_prompt}",
                            pin_language.program_format,
                        ),
                        None => effective_prompt,
                    };

                    let saved_skill_context = skill_context.take();
                    let effective_prompt = match saved_skill_context.as_deref() {
                        Some(ctx) => format!("{ctx}\n\n{effective_prompt}"),
                        None => effective_prompt,
                    };

                    let reply_channel = channel_id
                        .as_deref()
                        .filter(|_| audience == TurnAudience::Room);
                    let mut progress = String::new();
                    let mut reply_position = None;
                    let mut timing = TurnTimingTracker::new(Instant::now());
                    let mut turn_outcome: Option<(String, String, Option<String>)> = None;
                    let mut exact_usage_this_turn = None;
                    let mut harness_compacted_this_turn = false;
                    let reply_turn = reply_channel
                        .zip(source_seq)
                        .and_then(|(room, seq)| mgr.reply_routes.activate(&session_id, room, seq));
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
                                    if direct
                                        || stop.is_cancelled()
                                        || (channel_id.is_some() && reply_channel.is_none())
                                    {
                                        return;
                                    }
                                    if reply_position.is_none() && !text.is_empty() {
                                        reply_position = reply_channel.and_then(|room| {
                                            mgr.comms.start_reply(&session_id, room)
                                        });
                                    }
                                    mgr.emit(
                                        &session_id,
                                        DaemonEvent::SessionDelta {
                                            session_id: session_id.clone(),
                                            reply_position,
                                            text: redact(text),
                                        },
                                    );
                                }
                                SessionEvent::DiscardPartial => reply_position = None,
                                SessionEvent::Progress(text) => {
                                    let text = redact(text);
                                    if !progress.is_empty() {
                                        progress.push_str("\n\n");
                                    }
                                    progress.push_str(&text);
                                    mgr.publish_progress(
                                        &session_id,
                                        stamp,
                                        text,
                                        reply_position.take(),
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
                                    let language = if code.is_some()
                                        && tool_name.as_deref().is_some_and(|name| {
                                            matches!(name, "repl" | "cant_repl" | "cant/repl")
                                                || name.starts_with("repl ")
                                        })
                                        && language
                                            .as_deref()
                                            .is_none_or(|id| id == pin_language.id)
                                    {
                                        Some(pin_language.program_format.into())
                                    } else {
                                        language.and_then(activity_language)
                                    };
                                    if should_persist {
                                        mgr.persist_activity(
                                            &session_id,
                                            turn_seq,
                                            stamp,
                                            call_id.clone(),
                                            tool_name.clone().unwrap_or_else(|| "tool".into()),
                                            summary.clone(),
                                            code.clone(),
                                            language.clone(),
                                            output.clone(),
                                        );
                                    }
                                    mgr.emit(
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
                                            display: None,
                                        },
                                    );
                                }
                                SessionEvent::PermissionRequested { rpc_id, request } => {
                                    mgr.register_permission(
                                        &session_id,
                                        Some(stamp),
                                        rpc_id,
                                        request,
                                    );
                                }
                                SessionEvent::ObservedModel(model) => {
                                    active_observed_model = Some(model);
                                    peak_tracker.reset();
                                    exact_usage_this_turn = None;
                                    harness_compacted_this_turn = false;
                                    mgr.with_active_turn(&session_id, stamp, |entry| {
                                        mgr.publish_usage(entry, None, None);
                                    });
                                }
                                SessionEvent::ContextUsage(mut usage) => {
                                    if is_manual_compact_turn {
                                        usage = None;
                                    }
                                    if let Some(u) = usage.as_mut().filter(|u| u.model.is_none()) {
                                        u.model.clone_from(&active_observed_model);
                                    }
                                    let action = match usage.as_ref() {
                                        Some(u) if u.source == ContextUsageSource::Exact => {
                                            peak_tracker.on_exact_sample(
                                                u.used_tokens,
                                                u.context_window.get(),
                                                u.model.as_deref(),
                                                is_manual_compact_turn,
                                            )
                                        }
                                        Some(u) => {
                                            peak_tracker
                                                .on_estimated_window(u.context_window.get());
                                            compaction::PeakSampleAction::None
                                        }
                                        None => {
                                            peak_tracker.clear_peak();
                                            compaction::PeakSampleAction::None
                                        }
                                    };
                                    mgr.with_active_turn(&session_id, stamp, |entry| {
                                        harness_compacted_this_turn |= mgr.apply_peak_action(
                                            current_driver.name(),
                                            &driver_version,
                                            action,
                                        );
                                        if let Some(u) = usage.as_mut() {
                                            mgr.enrich_context_usage(
                                                u,
                                                current_driver.name(),
                                                &driver_version,
                                                &driver_compaction_config,
                                            );
                                        }
                                        exact_usage_this_turn = usage
                                            .as_ref()
                                            .filter(|u| u.source == ContextUsageSource::Exact)
                                            .map(|u| (u.used_tokens, u.effective_window().get()));
                                        mgr.publish_usage(
                                            entry,
                                            usage,
                                            exact_usage_this_turn.and(origin.as_ref()),
                                        );
                                    });
                                }
                                SessionEvent::HarnessAutoCompacted => {
                                    if let Some((model, context_window, ceiling_tokens)) =
                                        peak_tracker
                                            .on_harness_auto_compacted(is_manual_compact_turn)
                                    {
                                        mgr.with_active_turn(&session_id, stamp, |_| {
                                            mgr.record_observed_ceiling(
                                                current_driver.name(),
                                                &driver_version,
                                                &model,
                                                context_window,
                                                ceiling_tokens,
                                                true,
                                            );
                                            harness_compacted_this_turn = true;
                                        });
                                    }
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

                    ticket.set(DrainPhase::Finalizing, Some(turn_seq));
                    drop(reply_turn);
                    mgr.clear_pending_permissions(&session_id, stamp);

                    let renew = matches!(&proc, InteractiveBackend::Pi(pi) if pi.retired);
                    match turn_res {
                        Ok(()) => {
                            let metrics =
                                timing.finish(Instant::now(), turn_seq, pending_init_ms.take());
                            let (text, stop_reason, error) = turn_outcome.unwrap_or_default();
                            let cancelled = renew
                                || stop.is_cancelled()
                                || stop_reason.eq_ignore_ascii_case("cancelled");
                            let quota = !cancelled
                                && crate::quota::is_quota_exhausted(error.as_deref(), &text);
                            let mut quota_note: Option<String> = None;

                            if quota && !failover_attempted && !recovery {
                                let code = if error.as_deref().is_some_and(|e| e.contains("429")) {
                                    " (429)"
                                } else {
                                    ""
                                };
                                match mgr.resolve_quota_failover(
                                    &session_id,
                                    current_driver,
                                    active_observed_model.as_deref(),
                                ) {
                                    Ok(Some((target_driver, target_model))) => {
                                        if mgr
                                            .finalize_turn_for_failover(
                                                &session_id,
                                                stamp,
                                                Some(metrics.clone()),
                                            )
                                            .is_err()
                                        {
                                            let _ = proc.shutdown().await;
                                            drop(push_guard);
                                            mgr.finish_runtime(
                                                &session_id,
                                                runtime_gen,
                                                RuntimeEnd::Uncommitted(stamp),
                                            );
                                            return;
                                        }
                                        let retry_cmd = SessionCommand::Prompt {
                                            source_seq,
                                            prompt: original_prompt,
                                            audience,
                                            failover_retry: Some(FailoverRetry {
                                                turn_seq: stamp.seq,
                                                origin: stamp.origin,
                                                before: stamp.before,
                                            }),
                                        };
                                        if target_driver == current_driver
                                            && !mgr.cwd_diverged(&session_id, &cwd_path)
                                        {
                                            if let InteractiveBackend::Agy(agy) = &mut proc {
                                                match agy.set_model(&target_model, &stop).await {
                                                    Ok(outcome) => {
                                                        let policy = mgr.context_config_policy();
                                                        let prev_model = {
                                                            let mut inner =
                                                                mgr.inner.lock().unwrap();
                                                            let Some(entry) = inner
                                                                .sessions
                                                                .get_mut(&session_id)
                                                                .filter(|e| {
                                                                    e.runtime.generation
                                                                        == runtime_gen
                                                                        && e.runtime.active()
                                                                        && !stop.is_cancelled()
                                                                })
                                                            else {
                                                                break;
                                                            };
                                                            let prev_model = active_observed_model
                                                                .clone()
                                                                .or_else(|| {
                                                                    entry.summary.model.clone()
                                                                });
                                                            if active_observed_model.as_ref()
                                                                != Some(&outcome.model)
                                                            {
                                                                entry.summary.context_usage = None;
                                                            }
                                                            entry.sample_origin = None;
                                                            peak_tracker.reset();
                                                            active_observed_model =
                                                                Some(outcome.model.clone());
                                                            entry.summary.model =
                                                                Some(outcome.model.clone());
                                                            if !outcome.available_models.is_empty()
                                                            {
                                                                entry.summary.available_models =
                                                                    outcome.available_models;
                                                            }
                                                            entry.runtime.auto_paused = false;
                                                            entry.summary.last_error = None;
                                                            Self::enrich_summary_with(
                                                                &policy,
                                                                &mut entry.summary,
                                                                entry.imported_through.is_some(),
                                                            );
                                                            entry.persist(mgr.store.as_deref());
                                                            mgr.publish_summary(entry);
                                                            prev_model
                                                        };
                                                        mgr.emit_failover_activity(
                                                            &session_id,
                                                            turn_seq,
                                                            current_driver.name(),
                                                            prev_model.as_deref(),
                                                            target_driver.name(),
                                                            active_observed_model
                                                                .as_deref()
                                                                .unwrap_or(&target_model),
                                                        );
                                                        if turns_on_handle == 0 {
                                                            skill_context = saved_skill_context;
                                                            pending_failover_seed =
                                                                consumed_checkpoint_seed;
                                                        } else {
                                                            turns_on_handle =
                                                                turns_on_handle.saturating_add(1);
                                                        }
                                                        immediate_cmd = Some(
                                                            mgr.admitted(&session_id, retry_cmd),
                                                        );
                                                        continue;
                                                    }
                                                    Err(SetModelError::Rejected(err)) => {
                                                        if stop.is_cancelled() {
                                                            break;
                                                        }
                                                        let msg = format!(
                                                            "{}{code}; auto-failover to {}/{} failed: {}",
                                                            coordination::QUOTA_PAUSE,
                                                            target_driver.name(),
                                                            target_model,
                                                            redact(err)
                                                        );
                                                        mgr.pause_with_quota_error(
                                                            &session_id,
                                                            runtime_gen,
                                                            SessionStatus::Idle,
                                                            msg,
                                                            Some(stamp),
                                                            Some(metrics),
                                                        );
                                                        if let Some(pending) = mgr
                                                            .take_pending_cwd_rotation(&session_id)
                                                        {
                                                            match Self::perform_deferred_rotation(
                                                                mgr,
                                                                &session_id,
                                                                runtime_gen,
                                                                pending.checkpoint_id,
                                                                true,
                                                                proc,
                                                                push_guard,
                                                                &stop,
                                                                ticket,
                                                                &mut cmd_rx,
                                                            )
                                                            .await
                                                            {
                                                                Ok(()) => return,
                                                                Err(err_box) => {
                                                                    let (kept_proc, kept_push, err) =
                                                                        *err_box;
                                                                    eprintln!(
                                                                        "cant cwd rotation failed after quota failover reject for {session_id}: {err}"
                                                                    );
                                                                    proc = kept_proc;
                                                                    push_guard = kept_push;
                                                                }
                                                            }
                                                        }
                                                        continue;
                                                    }
                                                    Err(SetModelError::Transport(err)) => {
                                                        let msg = format!(
                                                            "{}{code}; auto-failover to {}/{} failed: {}",
                                                            coordination::QUOTA_PAUSE,
                                                            target_driver.name(),
                                                            target_model,
                                                            redact(err)
                                                        );
                                                        if !stop.is_cancelled() {
                                                            mgr.pause_with_quota_error(
                                                                &session_id,
                                                                runtime_gen,
                                                                SessionStatus::Error,
                                                                msg.clone(),
                                                                Some(stamp),
                                                                None,
                                                            );
                                                        }
                                                        exit.fail(
                                                            proc, push_guard, &stop, msg, None,
                                                        )
                                                        .await;
                                                        return;
                                                    }
                                                }
                                            }
                                        }
                                        Self::perform_quota_failover_handoff(
                                            mgr,
                                            &session_id,
                                            runtime_gen,
                                            stamp,
                                            current_driver,
                                            target_driver,
                                            target_model,
                                            code,
                                            consumed_checkpoint_seed.is_some(),
                                            retry_cmd,
                                            proc,
                                            push_guard,
                                            &stop,
                                            ticket,
                                            &mut cmd_rx,
                                        )
                                        .await;
                                        return;
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        quota_note =
                                            Some(format!("auto-failover unavailable: {err}"));
                                    }
                                }
                            } else if quota && failover_attempted {
                                let backup_model = active_observed_model
                                    .clone()
                                    .or_else(|| {
                                        mgr.inner
                                            .lock()
                                            .unwrap()
                                            .sessions
                                            .get(&session_id)
                                            .and_then(|e| e.summary.model.clone())
                                    })
                                    .unwrap_or_else(|| "default".into());
                                quota_note = Some(format!(
                                    "backup {}/{} also exhausted quota",
                                    current_driver.name(),
                                    backup_model
                                ));
                            }

                            // Interrupted, failed, direct and incomplete turns are
                            // never delegated, even if the driver supplied usage.
                            let policy_room = channel_id.as_deref().filter(|_| {
                                !direct
                                    && !cancelled
                                    && !quota
                                    && error.is_none()
                                    && matches!(
                                        stop_reason.as_str(),
                                        "end_turn" | "completed" | "stop"
                                    )
                            });
                            let end = TurnEnd::Complete {
                                renew,
                                metrics,
                                progress,
                                text,
                                error,
                            };
                            let committed = mgr.finalize_turn_with_note(
                                &session_id,
                                stamp,
                                end,
                                quota_note.as_deref(),
                                |text, recipients| {
                                    reply_channel.map_or_else(Vec::new, |room| {
                                        mgr.comms
                                            .send_message_with_position(
                                                &session_id,
                                                &cwd_path,
                                                room,
                                                text.to_owned(),
                                                reply_position,
                                                recipients,
                                            )
                                            .map(|sent| sent.deliveries)
                                            .unwrap_or_default()
                                    })
                                },
                            );
                            if committed.is_err() {
                                let _ = proc.shutdown().await;
                                drop(push_guard);
                                mgr.finish_runtime(
                                    &session_id,
                                    runtime_gen,
                                    RuntimeEnd::Uncommitted(stamp),
                                );
                                return;
                            }
                            if mgr.is_recovering(&session_id) {
                                break;
                            }
                            turns_on_handle = turns_on_handle.saturating_add(1);
                            if !renew && mgr.coordination_paused(&session_id) {
                                if let Some(pending) = mgr.take_pending_cwd_rotation(&session_id) {
                                    match Self::perform_deferred_rotation(
                                        mgr,
                                        &session_id,
                                        runtime_gen,
                                        pending.checkpoint_id,
                                        true,
                                        proc,
                                        push_guard,
                                        &stop,
                                        ticket,
                                        &mut cmd_rx,
                                    )
                                    .await
                                    {
                                        Ok(()) => return,
                                        Err(err_box) => {
                                            let (kept_proc, kept_push, err) = *err_box;
                                            eprintln!(
                                                "cant cwd rotation failed after quota pause for {session_id}: {err}"
                                            );
                                            proc = kept_proc;
                                            push_guard = kept_push;
                                            continue;
                                        }
                                    }
                                }
                                continue;
                            }
                            let manual_cp = mgr.take_pending_rotation(&session_id);
                            let is_manual_rotation = manual_cp.is_some();
                            let rotate_cp_id = if let Some(pending) = manual_cp {
                                Some(pending.checkpoint_id)
                            } else if !renew && !mgr.is_strict_import(&session_id) {
                                let min_turns =
                                    if started_from_checkpoint || seed_delivered_this_handle {
                                        2
                                    } else {
                                        1
                                    };
                                if turns_on_handle >= min_turns && mgr.store.is_some() {
                                    if let Some(threshold) =
                                        mgr.effective_rotate_percent(current_driver.name())
                                    {
                                        if harness_compacted_this_turn
                                            || mgr
                                                .rotate_on_usage(
                                                    &session_id,
                                                    policy_room,
                                                    current_driver.name(),
                                                    threshold,
                                                    exact_usage_this_turn,
                                                    &stop,
                                                )
                                                .await
                                        {
                                            #[cfg(test)]
                                            {
                                                let delay = mgr
                                                    .auto_checkpoint_delay_ms
                                                    .load(Ordering::SeqCst);
                                                if delay > 0 {
                                                    tokio::time::sleep(
                                                        std::time::Duration::from_millis(delay),
                                                    )
                                                    .await;
                                                }
                                            }
                                            match mgr
                                                .materialize_auto_checkpoint_async(
                                                    &session_id,
                                                    channel_id.as_deref(),
                                                    runtime_gen,
                                                    &stop,
                                                )
                                                .await
                                            {
                                                Ok(Some(cp)) => Some(Some(cp.id)),
                                                Ok(None) => None,
                                                Err(e) => {
                                                    eprintln!(
                                                        "cant auto-checkpoint error for {session_id}: {e}"
                                                    );
                                                    None
                                                }
                                            }
                                        } else {
                                            None
                                        }
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            let mut ticket = ticket;
                            if let Some(cp_id) = rotate_cp_id {
                                match Self::perform_deferred_rotation(
                                    mgr,
                                    &session_id,
                                    runtime_gen,
                                    cp_id,
                                    is_manual_rotation,
                                    proc,
                                    push_guard,
                                    &stop,
                                    ticket,
                                    &mut cmd_rx,
                                )
                                .await
                                {
                                    Ok(()) => return,
                                    Err(err_box) => {
                                        let (kept_proc, kept_push, err) = *err_box;
                                        eprintln!(
                                            "cant deferred rotation failed for {session_id}: {err}"
                                        );
                                        proc = kept_proc;
                                        push_guard = kept_push;
                                        ticket =
                                            mgr.drain.ticket(&session_id, DrainPhase::Finalizing);
                                    }
                                }
                            }
                            if renew {
                                let _ = proc.shutdown().await;
                                drop(push_guard);
                                exit.renew_pi(&stop, ticket, &mut cmd_rx);
                                return;
                            }
                        }
                        Err(err) => {
                            if !renew
                                && !stop.is_cancelled()
                                && !failover_attempted
                                && !recovery
                                && crate::quota::is_quota_exhausted(Some(&err), "")
                            {
                                if let Ok(Some((target_driver, target_model))) = mgr
                                    .resolve_quota_failover(
                                        &session_id,
                                        current_driver,
                                        active_observed_model.as_deref(),
                                    )
                                {
                                    if mgr
                                        .finalize_turn_for_failover(&session_id, stamp, None)
                                        .is_ok()
                                    {
                                        let code = if err.contains("429") { " (429)" } else { "" };
                                        let retry_cmd = SessionCommand::Prompt {
                                            source_seq,
                                            prompt: original_prompt,
                                            audience,
                                            failover_retry: Some(FailoverRetry {
                                                turn_seq: stamp.seq,
                                                origin: stamp.origin,
                                                before: stamp.before,
                                            }),
                                        };
                                        Self::perform_quota_failover_handoff(
                                            mgr,
                                            &session_id,
                                            runtime_gen,
                                            stamp,
                                            current_driver,
                                            target_driver,
                                            target_model,
                                            code,
                                            consumed_checkpoint_seed.is_some(),
                                            retry_cmd,
                                            proc,
                                            push_guard,
                                            &stop,
                                            ticket,
                                            &mut cmd_rx,
                                        )
                                        .await;
                                        return;
                                    }
                                }
                            }
                            exit.fail(proc, push_guard, &stop, err, Some(stamp)).await;
                            return;
                        }
                    }
                }
                SessionCommand::Rotate { checkpoint_id } => {
                    if mgr.coordination_paused(&session_id) {
                        continue;
                    }
                    match Self::perform_deferred_rotation(
                        mgr,
                        &session_id,
                        runtime_gen,
                        Some(checkpoint_id),
                        true,
                        proc,
                        push_guard,
                        &stop,
                        ticket,
                        &mut cmd_rx,
                    )
                    .await
                    {
                        Ok(()) => return,
                        Err(err_box) => {
                            let (kept_proc, kept_push, err) = *err_box;
                            eprintln!("cant idle rotation failed for {session_id}: {err}");
                            proc = kept_proc;
                            push_guard = kept_push;
                        }
                    }
                }
                SessionCommand::SetCwd { cwd, reply } => {
                    ticket.set(DrainPhase::Running, None);
                    match Self::perform_live_set_cwd(
                        mgr,
                        &session_id,
                        runtime_gen,
                        cwd,
                        proc,
                        push_guard,
                        &stop,
                        ticket,
                        &mut cmd_rx,
                    )
                    .await
                    {
                        LiveSetCwdOutcome::Detached(result) => {
                            let _ = reply.send(*result);
                            return;
                        }
                        LiveSetCwdOutcome::Kept(kept) => {
                            let KeptLiveSetCwd {
                                proc: kept_proc,
                                push_guard: kept_push,
                                result,
                            } = *kept;
                            proc = kept_proc;
                            push_guard = kept_push;
                            let _ = reply.send(result);
                        }
                    }
                }
                SessionCommand::SetModel {
                    driver: requested_driver,
                    model,
                    reply,
                } => {
                    ticket.set(DrainPhase::Running, None);
                    let switched_driver = requested_driver.filter(|d| *d != current_driver);
                    if let (InteractiveBackend::Agy(agy), None) = (&mut proc, switched_driver) {
                        match agy.set_model(&model, &stop).await {
                            Ok(outcome) => {
                                let policy = mgr.context_config_policy();
                                let summary = {
                                    let mut inner = mgr.inner.lock().unwrap();
                                    let Some(entry) = inner.sessions.get_mut(&session_id) else {
                                        let _ = reply
                                            .send(Err(format!("Unknown session '{session_id}'.")));
                                        continue;
                                    };
                                    if entry.runtime.generation != runtime_gen
                                        || !entry.runtime.active()
                                    {
                                        let _ = reply.send(Err("Session no longer active".into()));
                                        continue;
                                    }
                                    if active_observed_model.as_ref() != Some(&outcome.model) {
                                        entry.summary.context_usage = None;
                                    }
                                    entry.sample_origin = None;
                                    peak_tracker.reset();
                                    active_observed_model = Some(outcome.model.clone());
                                    entry.summary.model = Some(outcome.model);
                                    if !outcome.available_models.is_empty() {
                                        entry.summary.available_models = outcome.available_models;
                                    }
                                    entry.runtime.auto_paused = false;
                                    entry.summary.last_error = None;
                                    Self::enrich_summary_with(
                                        &policy,
                                        &mut entry.summary,
                                        entry.imported_through.is_some(),
                                    );
                                    entry.persist(mgr.store.as_deref());
                                    mgr.publish_summary(entry);
                                    mgr.comms.coordination_ready.notify_one();
                                    entry.summary.clone()
                                };
                                let _ = reply.send(Ok((summary, ModelSwitchMode::InPlace)));
                            }
                            Err(SetModelError::Rejected(err)) => {
                                let _ = reply.send(Err(err));
                            }
                            Err(SetModelError::Transport(err)) => {
                                let enriched = exit.fail(proc, push_guard, &stop, err, None).await;
                                let _ = reply.send(Err(enriched));
                                return;
                            }
                        }
                    } else {
                        let switch_mode = if switched_driver.is_some() {
                            ModelSwitchMode::Handoff
                        } else {
                            ModelSwitchMode::Resumed
                        };
                        let result = exit
                            .restart(
                                RestartReason::SetModel {
                                    driver: switched_driver,
                                    model,
                                },
                                proc,
                                push_guard,
                                &stop,
                                ticket,
                                &mut cmd_rx,
                            )
                            .await;
                        let _ = reply.send(result.map(|summary| (summary, switch_mode)));
                        return;
                    }
                }
                SessionCommand::Bounce { guard, reply } => {
                    ticket.set(DrainPhase::Running, None);
                    if let Err(err) = guard.check(mgr, &session_id, &ticket).await {
                        let _ = reply.send(Err(err));
                        continue;
                    }
                    let result = exit
                        .restart(
                            RestartReason::Bounce,
                            proc,
                            push_guard,
                            &stop,
                            ticket,
                            &mut cmd_rx,
                        )
                        .await;
                    let _ = reply.send(result.map(|_| ()));
                    return;
                }
            }
        }

        let _ = proc.shutdown().await;
        drop(push_guard);
        mgr.finish_runtime(&session_id, runtime_gen, RuntimeEnd::Stopped);
    }

    pub(crate) async fn prompt_from_session(
        self: &Arc<Self>,
        caller_id: &str,
        session_id: &str,
        prompt: String,
    ) -> Result<(), String> {
        if prompt.trim().is_empty() {
            return Err("Prompt cannot be empty.".into());
        }
        let wake_interrupted_child = {
            drop(self.admit()?);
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
            entry.runtime.ensure_available()?;
            entry.summary.status == SessionStatus::Interrupted
                && entry.runtime.live.is_none()
                && entry.summary.parent_session_id.as_deref() == Some(caller_id)
        };
        if !wake_interrupted_child {
            return self.prompt(session_id, prompt).await;
        }
        let reacquired = self
            .reacquire_for_resume(session_id, WakeIntent::Internal)
            .await?;
        let guard = match self.admit() {
            Ok(g) => g,
            Err(err) => {
                if reacquired && self.live_summary(session_id).is_none() {
                    self.pool.close_session(session_id);
                }
                return Err(err);
            }
        };
        let should_wake = {
            let mut inner = self.inner.lock().unwrap();
            let entry = match inner.sessions.get(session_id) {
                Some(entry) => entry,
                None => {
                    if reacquired {
                        self.pool.close_session(session_id);
                    }
                    return Err(format!("Unknown session '{session_id}'."));
                }
            };
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            ) {
                let status = entry.summary.status;
                if reacquired {
                    self.pool.close_session(session_id);
                }
                return Err(format!(
                    "Session '{session_id}' is not active (status: {status:?})."
                ));
            }
            if let Err(err) = entry.runtime.ensure_available() {
                if reacquired && entry.runtime.live.is_none() {
                    self.pool.close_session(session_id);
                }
                return Err(err);
            }
            let key = match self.comms.stage_prompt(
                session_id,
                entry.summary.channel_id.as_deref(),
                prompt,
            ) {
                Ok(key) => key,
                Err(err) => {
                    if reacquired && entry.runtime.live.is_none() {
                        self.pool.close_session(session_id);
                    }
                    return Err(err);
                }
            };
            tracing::debug!(
                recipient = session_id,
                cause = %key.cause,
                status = ?entry.summary.status,
                "prompt staged by owning parent"
            );
            let should_wake = entry.summary.status == SessionStatus::Interrupted
                && entry.runtime.live.is_none()
                && entry.summary.parent_session_id.as_deref() == Some(caller_id);
            if !should_wake {
                self.reserve_admitted(&mut inner);
            }
            should_wake
        };
        if should_wake {
            if let Err(err) = self.wake_session_locked(&guard, session_id, WakeIntent::Internal) {
                if reacquired && self.live_summary(session_id).is_none() {
                    self.pool.close_session(session_id);
                }
                return Err(err);
            }
            let mut inner = self.inner.lock().unwrap();
            self.reserve_admitted(&mut inner);
        }
        drop(guard);
        self.ensure_channel_router();
        Ok(())
    }

    pub async fn prompt(self: &Arc<Self>, session_id: &str, prompt: String) -> Result<(), String> {
        if prompt.trim().is_empty() {
            return Err("Prompt cannot be empty.".into());
        }
        let _gate = self.admit()?;
        let mut inner = self.inner.lock().unwrap();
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
        entry.runtime.ensure_available()?;
        self.check_janet_entry(entry, None)?;
        let key =
            self.comms
                .stage_prompt(session_id, entry.summary.channel_id.as_deref(), prompt)?;
        tracing::debug!(recipient = session_id, cause = %key.cause, status = ?entry.summary.status, "prompt staged");
        self.reserve_admitted(&mut inner);
        self.ensure_channel_router();
        Ok(())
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
            let perm_reply_tx = entry
                .runtime
                .live
                .as_ref()
                .ok_or_else(|| format!("Session '{session_id}' is not running."))?
                .perm_reply_tx
                .clone();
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
            let live = entry
                .runtime
                .live
                .as_ref()
                .ok_or_else(|| format!("Session '{session_id}' is not running."))?;
            if entry.runtime.recovering() {
                // This writer is disposable. Also cancel initialization, when there
                // is not yet a driver turn listening on cancel_tx.
                live.stop.cancel();
            }
            (
                live.cancel_tx.clone(),
                live.perm_reply_tx.clone(),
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
        // Serialize the room claim and saved identity with recovery admission.
        let _gate = self.gate();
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
            entry.persist(self.store.as_deref());
            self.visible_summary(entry)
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
        drop(self.admit()?);
        let clean = model.trim();
        if clean.is_empty() {
            return Err("Model cannot be empty.".into());
        }
        let requested_driver = driver
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(InteractiveDriver::parse)
            .transpose()?;

        // Pre-validate against the target harness's catalog before mutating or tearing down any live process.
        let (effective_driver, live_same_agy, live_agy_models) = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.check_switch(requested_driver)?;
            self.check_janet_entry(entry, requested_driver)?;
            let effective = requested_driver
                .map(|d| d.name().to_owned())
                .unwrap_or_else(|| entry.summary.driver.clone());
            let agy_models = inner.agy_models(Some(entry));
            let live_same_agy = entry.runtime.live.is_some()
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
            Live(mpsc::Sender<Admitted>),
            Detached {
                summary: Box<SessionSummary>,
                reannounce: Option<(PathBuf, String, Option<String>)>,
            },
        }

        let ctx_cfg = self.context_config_policy();
        let target = {
            // A detached switch must not rewrite the driver between wake's snapshot
            // and attach. Neither lock may span the catalog probe or command awaits.
            let _wake = self.admit()?;
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            entry.check_switch(requested_driver)?;
            self.check_janet_entry(entry, requested_driver)?;
            match entry.runtime.commands() {
                Some(tx) => Target::Live(tx),
                None => {
                    let was_error = entry.summary.status == SessionStatus::Error;
                    entry.change_model(requested_driver, resolved_model.clone());
                    Self::enrich_summary_with(
                        &ctx_cfg,
                        &mut entry.summary,
                        entry.imported_through.is_some(),
                    );
                    if was_error {
                        entry.summary.status = SessionStatus::Hibernated;
                    }
                    entry.persist(self.store.as_deref());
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
                self.publish_snapshot(summary.clone());
                self.comms.coordination_ready.notify_one();
                Ok((summary, ModelSwitchMode::DeferredOnWake))
            }
            Target::Live(cmd_tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.enqueue(
                    session_id,
                    cmd_tx,
                    SessionCommand::SetModel {
                        driver: requested_driver,
                        model: resolved_model,
                        reply: reply_tx,
                    },
                )
                .await?;
                reply_rx.await.map_err(|_| {
                    format!("Session '{session_id}' exited before confirming model switch.")
                })?
            }
        }
    }

    fn validate_set_cwd_path(&self, raw: &str) -> Result<String, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("Session working directory (cwd) cannot be empty.".into());
        }
        let path = Path::new(trimmed);
        if !path.is_absolute() {
            return Err(format!(
                "Session working directory must be an absolute path: '{trimmed}'"
            ));
        }
        let meta = std::fs::metadata(path).map_err(|e| {
            format!("Working directory '{trimmed}' does not exist or is inaccessible: {e}")
        })?;
        if !meta.is_dir() {
            return Err(format!(
                "Working directory path is not a directory: '{trimmed}'"
            ));
        }
        let canonical = std::fs::canonicalize(path)
            .map_err(|e| format!("Cannot canonicalize working directory '{trimmed}': {e}"))?;
        let canonical_str = canonical
            .to_str()
            .ok_or_else(|| format!("Working directory path must be valid UTF-8: '{trimmed}'"))?
            .to_owned();
        if canonical_str.len() > 4096 {
            return Err("Working directory path exceeds 4096 bytes.".into());
        }
        self.pool.reject_bare(&canonical)?;
        Ok(canonical_str)
    }

    fn check_set_cwd_entry(&self, entry: &SessionEntry, new_cwd: &str) -> Result<(), String> {
        if entry.summary.status == SessionStatus::Stopped {
            return Err("Cannot change cwd of a stopped session.".into());
        }
        if entry.summary.status == SessionStatus::Starting {
            return Err(
                "Cannot change cwd while session is starting; wait for initialization to finish."
                    .into(),
            );
        }
        if entry.imported_through.is_some() {
            return Err(
                "Cannot change cwd of an imported native session; imported sessions require their native handle."
                    .into(),
            );
        }
        if self.pool.has_workspace_lease(&entry.summary.id) {
            return Err(
                "Cannot change cwd while session holds an active or bound pooled workspace slot."
                    .into(),
            );
        }
        let language = self.managed_language(entry.repl_guest)?;
        let mut preview = entry.summary.clone();
        preview.cwd = new_cwd.to_owned();
        self.check_janet_summary(language, &preview, None)?;
        Ok(())
    }

    async fn materialize_cwd_checkpoint(
        &self,
        session_id: &str,
        channel_id: Option<&str>,
        parent_cp_id: Option<String>,
    ) -> Result<Option<crate::store::context::ContextCheckpoint>, String> {
        let Some(ref store) = self.store else {
            return Ok(None);
        };
        let cfg = self.context_config_policy();
        let pins = self.snapshot_pins(session_id);
        let (digest_rev, digest_snapshot) = channel_id
            .map(|ch| self.comms.room_digest_info(ch))
            .unwrap_or((None, None));
        let created_at_ms = now_ms();
        let build_req = |max_seed_tokens: usize| crate::store::context::CreateCheckpointRequest {
            session_id: session_id.to_owned(),
            channel_id: channel_id.map(ToOwned::to_owned),
            parent_cp_id: parent_cp_id.clone(),
            since_cp_id: parent_cp_id.clone(),
            brief: String::new(),
            pins: pins.clone(),
            digest_rev,
            digest_snapshot: digest_snapshot.clone(),
            brief_source: None,
            recent_full_frames: cfg.context.recent_full_frames,
            max_seed_tokens,
            trigger: crate::store::context::CheckpointTrigger::Manual,
            created_at_ms,
        };
        let store_clone = Arc::clone(store);
        let default_budget = cfg.context.max_seed_tokens;
        let max_budget = crate::store::context::MAX_SEED_BYTES / 4;
        let req = build_req(default_budget);
        let first = tokio::task::spawn_blocking(move || store_clone.create_context_checkpoint(req))
            .await
            .map_err(|e| format!("cwd checkpoint worker join error: {e}"))?;
        match first {
            Ok(cp) => Ok(Some(cp)),
            Err(err) if err.contains("Context budget exceeded") && default_budget < max_budget => {
                let store_clone = Arc::clone(store);
                let retry_req = build_req(max_budget);
                let cp = tokio::task::spawn_blocking(move || {
                    store_clone.create_context_checkpoint(retry_req)
                })
                .await
                .map_err(|e| format!("cwd checkpoint worker join error: {e}"))??;
                Ok(Some(cp))
            }
            Err(err) => Err(err),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn perform_live_set_cwd(
        mgr: &Arc<Self>,
        session_id: &str,
        runtime_gen: u64,
        new_cwd: String,
        proc: InteractiveBackend,
        push_guard: Option<PushGuard>,
        stop: &CancellationToken,
        ticket: Ticket,
        cmd_rx: &mut mpsc::Receiver<Admitted>,
    ) -> LiveSetCwdOutcome {
        let (channel_id, parent_cp_id) = {
            let inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get(session_id) else {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(format!("Unknown session '{session_id}'.")),
                }));
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_none()
            {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err("Session no longer active".into()),
                }));
            }
            if let Err(err) = mgr.check_set_cwd_entry(entry, &new_cwd) {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(err),
                }));
            }
            if entry.summary.cwd == new_cwd {
                let summary = mgr.visible_summary(entry);
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Ok((summary, CwdSwitchMode::Unchanged)),
                }));
            }
            let parent_cp = entry
                .pending_rotation
                .as_ref()
                .and_then(|p| p.checkpoint_id.clone())
                .or_else(|| entry.summary.active_checkpoint_id.clone());
            (entry.summary.channel_id.clone(), parent_cp)
        };

        // Materialize a fresh checkpoint at this exact idle boundary so any prompt
        // that raced ahead in `cmd_rx` is captured rather than dropped or rewound.
        let cp = match mgr
            .materialize_cwd_checkpoint(session_id, channel_id.as_deref(), parent_cp_id)
            .await
        {
            Ok(cp) => cp,
            Err(err) => {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(err),
                }));
            }
        };
        let cp_id = cp.as_ref().map(|c| c.id.clone());

        let (room, cp_digest_rev, peer_cwd, detached_summary, pending_cwds) = {
            let mut gate = mgr.gate();
            if !mgr.continuing(&mut gate) {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err("Daemon stopping".into()),
                }));
            }
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(format!("Unknown session '{session_id}'.")),
                }));
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_none()
            {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err("Session no longer active".into()),
                }));
            }
            if let Err(err) = mgr.check_set_cwd_entry(entry, &new_cwd) {
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Err(err),
                }));
            }
            if entry.summary.cwd == new_cwd {
                let summary = mgr.visible_summary(entry);
                return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                    proc,
                    push_guard,
                    result: Ok((summary, CwdSwitchMode::Unchanged)),
                }));
            }
            let mut drained_cmd = Vec::new();
            while let Ok(admitted) = cmd_rx.try_recv() {
                drained_cmd.push(admitted);
            }
            if let (Some(store), Some(cp_id)) = (mgr.store.as_ref(), cp_id.as_ref()) {
                if let Err(err) = store.commit(StoreOp::SetSessionCwd {
                    session_id: session_id.to_owned(),
                    cwd: new_cwd.clone(),
                    active_checkpoint_id: cp_id.clone(),
                    deferred: false,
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
                    return LiveSetCwdOutcome::Kept(Box::new(KeptLiveSetCwd {
                        proc,
                        push_guard,
                        result: Err(err),
                    }));
                }
            }
            let live = entry.runtime.take_live().unwrap();
            entry.summary.cwd = new_cwd.clone();
            entry.summary.status = SessionStatus::Hibernated;
            entry.set_driver_handle(None);
            entry.summary.context_usage = None;
            entry.summary.resume_mode = None;
            entry.resume_mode = None;
            entry.sample_origin = None;
            entry.summary.last_error = None;
            entry.summary.interrupted_turn_seq = None;
            entry.runtime.turn = TurnState::Idle;
            entry.runtime.auto_paused = false;
            let mut cp_digest_rev = None;
            if let Some(ref cp) = cp {
                entry.summary.active_checkpoint_id = Some(cp.id.clone());
                cp_digest_rev = cp.digest_rev;
                entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                entry.checkpoint_seed_pending = true;
            }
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
            (
                entry.summary.channel_id.clone(),
                cp_digest_rev,
                PathBuf::from(&new_cwd),
                mgr.visible_summary(entry),
                pending_cwds,
            )
        };
        mgr.comms.update_peer_cwd(session_id, &peer_cwd);
        if let Some(room_id) = room.as_deref() {
            mgr.comms
                .reconcile_watches_on_rotation(session_id, room_id, cp_digest_rev);
        }
        let _ = proc.shutdown().await;
        drop(push_guard);
        for (queued_cwd, queued_reply) in pending_cwds {
            let res = mgr.set_cwd(session_id, &queued_cwd).await;
            let _ = queued_reply.send(res);
        }
        let mut gate = mgr.gate();
        if !mgr.continuing(&mut gate) {
            return LiveSetCwdOutcome::Detached(Box::new(Ok((
                detached_summary,
                CwdSwitchMode::DeferredOnWake,
            ))));
        }
        let (latest_summary, saved_handoff) = {
            let mut inner = mgr.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return LiveSetCwdOutcome::Detached(Box::new(Ok((
                    detached_summary,
                    CwdSwitchMode::DeferredOnWake,
                ))));
            };
            if entry.runtime.generation != runtime_gen
                || stop.is_cancelled()
                || entry.summary.status == SessionStatus::Stopped
                || entry.runtime.live.is_some()
            {
                return LiveSetCwdOutcome::Detached(Box::new(Ok((
                    mgr.visible_summary(entry),
                    CwdSwitchMode::DeferredOnWake,
                ))));
            }
            (
                mgr.visible_summary(entry),
                entry.runtime.rotating_handoff.take(),
            )
        };
        if let Some(overflow) = saved_handoff.filter(|q| !q.is_empty()) {
            let handoff = Handoff {
                init: ticket,
                pending: Vec::new(),
                overflow,
                failover_origin: None,
            };
            let result = match mgr.resume_locked(session_id, WakeIntent::Internal, Some(handoff)) {
                Ok(woke) => woke,
                Err(_) => {
                    mgr.publish_snapshot(latest_summary.clone());
                    latest_summary
                }
            };
            LiveSetCwdOutcome::Detached(Box::new(Ok((result, CwdSwitchMode::DeferredOnWake))))
        } else {
            mgr.publish_snapshot(latest_summary.clone());
            drop(ticket);
            drop(gate);
            mgr.comms.coordination_ready.notify_one();
            LiveSetCwdOutcome::Detached(Box::new(Ok((
                latest_summary,
                CwdSwitchMode::DeferredOnWake,
            ))))
        }
    }

    pub async fn set_cwd(
        self: &Arc<Self>,
        session_id: &str,
        cwd: &str,
    ) -> Result<(SessionSummary, CwdSwitchMode), String> {
        drop(self.admit()?);
        let raw_cwd = cwd.to_owned();
        let mgr_for_path = Arc::clone(self);
        let new_cwd =
            tokio::task::spawn_blocking(move || mgr_for_path.validate_set_cwd_path(&raw_cwd))
                .await
                .map_err(|e| format!("cwd validation join error: {e}"))??;

        enum InitialState {
            Unchanged(Box<SessionSummary>),
            LiveIdle(mpsc::Sender<Admitted>),
            ReuseCheckpoint(String),
            NeedsCheckpoint {
                channel_id: Option<String>,
                parent_cp_id: Option<String>,
            },
        }

        let initial = {
            let inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            self.check_set_cwd_entry(entry, &new_cwd)?;
            if entry.summary.cwd == new_cwd {
                InitialState::Unchanged(Box::new(self.visible_summary(entry)))
            } else if entry.runtime.live.is_some()
                && matches!(entry.runtime.turn, TurnState::Idle)
                && !matches!(
                    entry.summary.status,
                    SessionStatus::Running | SessionStatus::WaitingPermission
                )
            {
                InitialState::LiveIdle(entry.runtime.commands().expect("live runtime commands"))
            } else if entry.checkpoint_seed_pending {
                if let Some(existing) = entry.summary.active_checkpoint_id.clone() {
                    // Already rotated with an unconsumed checkpoint seed (e.g. back-to-back
                    // set_cwd or post-rotation migration): reuse it rather than chaining an
                    // empty child checkpoint whose `since_cp_id` hides prior frames.
                    InitialState::ReuseCheckpoint(existing)
                } else {
                    InitialState::NeedsCheckpoint {
                        channel_id: entry.summary.channel_id.clone(),
                        parent_cp_id: None,
                    }
                }
            } else {
                let parent_cp = entry
                    .pending_rotation
                    .as_ref()
                    .and_then(|p| p.checkpoint_id.clone())
                    .or_else(|| entry.summary.active_checkpoint_id.clone());
                InitialState::NeedsCheckpoint {
                    channel_id: entry.summary.channel_id.clone(),
                    parent_cp_id: parent_cp,
                }
            }
        };

        let cp = match initial {
            InitialState::Unchanged(summary) => return Ok((*summary, CwdSwitchMode::Unchanged)),
            InitialState::LiveIdle(cmd_tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.enqueue(
                    session_id,
                    cmd_tx,
                    SessionCommand::SetCwd {
                        cwd: new_cwd,
                        reply: reply_tx,
                    },
                )
                .await?;
                return reply_rx.await.map_err(|_| {
                    format!("Session '{session_id}' exited before confirming cwd change.")
                })?;
            }
            InitialState::ReuseCheckpoint(existing_id) => self
                .store
                .as_ref()
                .and_then(|store| store.get_context_checkpoint(&existing_id).ok().flatten()),
            InitialState::NeedsCheckpoint {
                channel_id,
                parent_cp_id,
            } => {
                self.materialize_cwd_checkpoint(session_id, channel_id.as_deref(), parent_cp_id)
                    .await?
            }
        };

        enum Target {
            Unchanged(Box<SessionSummary>),
            Detached {
                summary: Box<SessionSummary>,
                room: Option<String>,
                cp_digest_rev: Option<u64>,
                reannounce: Option<(PathBuf, String, Option<String>)>,
            },
            Running {
                summary: Box<SessionSummary>,
            },
            LiveIdle(mpsc::Sender<Admitted>),
        }

        let target = {
            let _wake = self.admit()?;
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            self.check_set_cwd_entry(entry, &new_cwd)?;
            if entry.summary.cwd == new_cwd {
                Target::Unchanged(Box::new(self.visible_summary(entry)))
            } else if entry.runtime.live.is_none() {
                if let (Some(store), Some(cp)) = (self.store.as_ref(), cp.as_ref()) {
                    store.commit(StoreOp::SetSessionCwd {
                        session_id: session_id.to_owned(),
                        cwd: new_cwd.clone(),
                        active_checkpoint_id: cp.id.clone(),
                        deferred: false,
                        updated_at: now_ms(),
                    })?;
                }
                let was_error = entry.summary.status == SessionStatus::Error;
                entry.summary.cwd = new_cwd.clone();
                entry.summary.status = SessionStatus::Hibernated;
                entry.set_driver_handle(None);
                entry.sample_origin = None;
                entry.summary.context_usage = None;
                entry.summary.resume_mode = None;
                entry.resume_mode = None;
                entry.summary.last_error = None;
                entry.summary.interrupted_turn_seq = None;
                entry.runtime.turn = TurnState::Idle;
                entry.runtime.auto_paused = false;
                let cp_digest_rev = cp.as_ref().and_then(|c| c.digest_rev);
                if let Some(ref cp) = cp {
                    entry.summary.active_checkpoint_id = Some(cp.id.clone());
                    entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                    entry.checkpoint_seed_pending = true;
                }
                entry.pending_rotation = None;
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
                    summary: Box::new(self.visible_summary(entry)),
                    room: entry.summary.channel_id.clone(),
                    cp_digest_rev,
                    reannounce,
                }
            } else if !matches!(entry.runtime.turn, TurnState::Idle)
                || matches!(
                    entry.summary.status,
                    SessionStatus::Running | SessionStatus::WaitingPermission
                )
            {
                if let (Some(store), Some(cp)) = (self.store.as_ref(), cp.as_ref()) {
                    store.commit(StoreOp::SetSessionCwd {
                        session_id: session_id.to_owned(),
                        cwd: new_cwd.clone(),
                        active_checkpoint_id: cp.id.clone(),
                        deferred: true,
                        updated_at: now_ms(),
                    })?;
                }
                entry.summary.cwd = new_cwd.clone();
                // Keep `entry.runtime.janet_launch` alive with its original launch cwd until
                // `perform_deferred_rotation` shuts down this process at the end of the turn.
                entry.driver_handle_json = None;
                let cp_id = cp.as_ref().map(|c| c.id.clone());
                if let Some(ref cp) = cp {
                    entry.summary.active_checkpoint_id = Some(cp.id.clone());
                    entry.summary.last_checkpoint_stats = Some(cp.telemetry());
                    entry.checkpoint_seed_pending = true;
                }
                entry.pending_rotation = Some(PendingRotation {
                    checkpoint_id: cp_id,
                    cwd_change: true,
                });
                Target::Running {
                    summary: Box::new(self.visible_summary(entry)),
                }
            } else {
                let tx = entry.runtime.commands().expect("live runtime commands");
                Target::LiveIdle(tx)
            }
        };

        match target {
            Target::Unchanged(summary) => Ok((*summary, CwdSwitchMode::Unchanged)),
            Target::Detached {
                summary,
                room,
                cp_digest_rev,
                reannounce,
            } => {
                self.comms.update_peer_cwd(session_id, Path::new(&new_cwd));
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
                if let Some(room_id) = room.as_deref() {
                    self.comms
                        .reconcile_watches_on_rotation(session_id, room_id, cp_digest_rev);
                }
                let summary = *summary;
                self.publish_snapshot(summary.clone());
                self.comms.coordination_ready.notify_one();
                Ok((summary, CwdSwitchMode::DeferredOnWake))
            }
            Target::Running { summary } => {
                self.comms.update_peer_cwd(session_id, Path::new(&new_cwd));
                let summary = *summary;
                self.publish_snapshot(summary.clone());
                Ok((summary, CwdSwitchMode::DeferredAfterTurn))
            }
            Target::LiveIdle(cmd_tx) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                self.enqueue(
                    session_id,
                    cmd_tx,
                    SessionCommand::SetCwd {
                        cwd: new_cwd,
                        reply: reply_tx,
                    },
                )
                .await?;
                reply_rx.await.map_err(|_| {
                    format!("Session '{session_id}' exited before confirming cwd change.")
                })?
            }
        }
    }

    fn stop_session_inner(&self, session_id: &str) -> Result<Vec<SettlementRx>, String> {
        // Do not let a concurrent wake republish this session after revocation.
        let _wake = self.gate();
        let (stop, pool_waiters, resolved_perms, updated_summary) = {
            let mut inner = self.inner.lock().unwrap();
            if !inner.sessions.contains_key(session_id) {
                return Err(format!("Unknown session '{session_id}'."));
            }
            self.comms.revoke_managed(session_id, ManagedExit::Stop)?;
            self.jobs.reset_managed(session_id);
            inner.previews.remove_session(session_id);
            let entry = inner.sessions.get_mut(session_id).unwrap();
            let resolved: Vec<String> = entry.pending_permissions.drain().map(|(k, _)| k).collect();
            entry.summary.interrupted_turn_seq = None;
            let updated = if entry.summary.status != SessionStatus::Stopped {
                entry.summary.status = SessionStatus::Stopped;
                Some(self.visible_summary(entry))
            } else {
                None
            };
            entry.runtime.turn = TurnState::Idle;
            entry.runtime.rotating_handoff = None;
            entry.pending_rotation = None;
            entry.runtime.incarnation = Incarnation::default();
            if let Some(ref store) = self.store {
                store.send(StoreOp::SetPendingRotation {
                    session_id: session_id.to_owned(),
                    checkpoint_id: None,
                });
            }
            let pool_waiters = self.pool.close_session_waiters(session_id);
            let stop = entry.runtime.take_live().map(|live| live.stop);
            (stop, pool_waiters, resolved, updated)
        };

        if let Some(stop) = stop {
            stop.cancel();
        }
        self.comms.coordination_ready.notify_one();
        self.emit_resolved(session_id, resolved_perms);
        if let Some(summary) = updated_summary {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
        Ok(pool_waiters)
    }

    pub fn stop_session(&self, session_id: &str) -> Result<(), String> {
        self.stop_session_inner(session_id).map(|_| ())
    }

    /// Stop `session_id` and wait (bounded) for all pooled workspace leases owned by
    /// `session_id` — both bound session workspaces (`bound = true`) and standalone
    /// `workspaces/acquire` leases (`bound = false`), plus any concurrent rebind
    /// rollbacks — to settle before returning.
    ///
    /// Never holds `self.inner` or `self.gate()` across `.await`. Sessions owning no
    /// active, closing, or pending-rebind leases return immediately with zero delay.
    /// Propagates an error if a release fails or times out (while background cleanup
    /// continues running).
    pub async fn stop_session_settled(&self, session_id: &str) -> Result<(), String> {
        self.stop_session_settled_with_timeout(session_id, STOP_SETTLE_TIMEOUT)
            .await
    }

    pub(crate) async fn stop_session_settled_with_timeout(
        &self,
        session_id: &str,
        timeout: std::time::Duration,
    ) -> Result<(), String> {
        let pool_waiters = self.stop_session_inner(session_id)?;
        PoolRuntime::wait_settled(pool_waiters, timeout).await
    }

    pub(crate) fn delete_channel(
        &self,
        viewer: &str,
        id: &str,
        expected_name: &str,
        archived_at: u64,
    ) -> Result<(), String> {
        let _wake = self.gate();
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
            self.comms.retire_managed(&entry.summary.id);
            self.finish_removal(entry);
        }
        Ok(())
    }

    pub(crate) fn delete_ephemeral_channel(&self, viewer: &str, id: &str) -> Result<(), String> {
        let _wake = self.gate();
        let removed = {
            let mut inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            self.comms.delete_ephemeral(viewer, id)?;
            inner.recovery.rooms.remove(id);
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
            self.comms.retire_managed(&entry.summary.id);
            self.finish_removal(entry);
        }
        Ok(())
    }

    fn blocks_ephemeral_prune(entry: &SessionEntry) -> bool {
        matches!(
            entry.summary.status,
            SessionStatus::Starting
                | SessionStatus::Running
                | SessionStatus::WaitingPermission
                | SessionStatus::Interrupted
        ) || entry.summary.interrupted_turn_seq.is_some()
            || !matches!(entry.runtime.turn, TurnState::Idle)
            || entry.runtime.rotating_handoff.is_some()
            || entry
                .runtime
                .live
                .as_ref()
                .is_some_and(|live| !live.queued.is_empty() || !live.overflow.is_empty())
    }

    pub(crate) fn has_expired_ephemeral_channels_now(&self) -> bool {
        let ttl_ms = self.comms.ephemeral_ttl_ms();
        ttl_ms > 0
            && self
                .comms
                .has_expired_ephemeral(now_ms().saturating_sub(ttl_ms))
    }

    pub(crate) fn prune_expired_ephemeral_channels_now(
        &self,
        dry_run: bool,
    ) -> Result<Vec<String>, String> {
        self.prune_expired_ephemeral_channels(now_ms(), dry_run)
    }

    pub(crate) fn prune_expired_ephemeral_channels(
        &self,
        now: u64,
        dry_run: bool,
    ) -> Result<Vec<String>, String> {
        let ttl_ms = self.comms.ephemeral_ttl_ms();
        if ttl_ms == 0 {
            return Ok(Vec::new());
        }
        let cutoff = now.saturating_sub(ttl_ms);
        let _wake = self.gate();
        let (result, removed) = {
            let mut inner = self.inner.lock().unwrap();
            let mut busy: HashSet<String> = inner
                .sessions
                .values()
                .filter(|entry| Self::blocks_ephemeral_prune(entry))
                .filter_map(|entry| entry.summary.channel_id.clone())
                .collect();
            busy.extend(inner.recovery.rooms.keys().cloned());
            let (deleted_ids, err) =
                match self.comms.prune_expired_ephemeral(cutoff, &busy, dry_run) {
                    Ok(ids) => (ids, None),
                    Err((partial, e)) => (partial, Some(e)),
                };
            let removed = if dry_run || deleted_ids.is_empty() {
                Vec::new()
            } else {
                let deleted_set: HashSet<&str> = deleted_ids.iter().map(String::as_str).collect();
                for id in &deleted_ids {
                    inner.recovery.rooms.remove(id);
                }
                let sids: Vec<String> = inner
                    .sessions
                    .values()
                    .filter(|entry| {
                        entry
                            .summary
                            .channel_id
                            .as_deref()
                            .is_some_and(|cid| deleted_set.contains(cid))
                    })
                    .map(|entry| entry.summary.id.clone())
                    .collect();
                sids.into_iter()
                    .filter_map(|sid| self.take_session(&mut inner, &sid))
                    .collect::<Vec<_>>()
            };
            let result = match err {
                Some(e) => Err(e),
                None => Ok(deleted_ids),
            };
            (result, removed)
        };
        for entry in removed {
            self.comms.retire_managed(&entry.summary.id);
            self.finish_removal(entry);
        }
        result
    }

    fn reset_entry_in_memory(
        &self,
        inner: &mut SessionsInner,
        session_id: &str,
    ) -> Option<(Option<CancellationToken>, Vec<String>, SessionSummary)> {
        inner.previews.remove_session(session_id);
        self.reply_routes.forget(session_id);
        let entry = inner.sessions.get_mut(session_id)?;
        self.jobs.reset_managed(session_id);
        let stop = entry.runtime.take_live().map(|live| live.stop);
        self.pool.close_session(session_id);
        entry.runtime.generation = entry.runtime.generation.saturating_add(1);
        entry.imported_through = None;
        self.strict_imports.lock().unwrap().remove(session_id);
        entry.set_driver_handle(None);
        entry.sample_origin = None;
        entry.turns.clear();
        entry.next_turn_seq = 0;
        entry.runtime.auto_paused = self.managed_language(entry.repl_guest).is_err();
        entry.runtime.turn = TurnState::Idle;
        entry.runtime.rotating_handoff = None;
        entry.resume_mode = None;
        entry.summary.status = SessionStatus::Hibernated;
        entry.summary.last_error = None;
        self.comms
            .register_managed(session_id, entry.summary.channel_id.as_deref());
        entry.summary.resume_mode = None;
        entry.summary.interrupted_turn_seq = None;
        entry.summary.last_turn_metrics = None;
        entry.summary.context_usage = None;
        entry.summary.active_checkpoint_id = None;
        entry.summary.last_checkpoint_stats = None;
        entry.checkpoint_seed_pending = false;
        entry.pending_rotation = None;
        let ctx_cfg = self.context_config_policy();
        Self::enrich_summary_with(&ctx_cfg, &mut entry.summary, false);
        self.unregister_pins(session_id);
        let resolved_perms: Vec<String> =
            entry.pending_permissions.drain().map(|(k, _)| k).collect();
        Some((stop, resolved_perms, self.visible_summary(entry)))
    }

    fn remove_pi_transcript(&self, session_id: &str) {
        if let Some(store) = self.store.as_ref() {
            store.remove_pi_session_files(session_id);
        }
    }

    /// Clear a single agent session's conversation context and leave it hibernated for a clean next wake.
    pub fn reset_session(&self, session_id: &str) -> Result<SessionSummary, String> {
        let _wake = self.gate();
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
            entry.runtime.ensure_available()?;
            self.comms.reset_coordination(session_id, || {
                if let Some(ref store) = self.store {
                    store.reset_session(session_id, SessionStatus::Hibernated, now_ms())?;
                }
                Ok(())
            })?;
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
            self.comms.advance_session_read_cursor(ch_id, session_id);
        }
        self.emit_resolved(session_id, resolved_perms);
        self.emit(
            session_id,
            DaemonEvent::SessionReset {
                session: summary.clone(),
            },
        );
        Ok(summary)
    }

    /// Local workbench only: wipe messages, Room Env (except an optional shared value),
    /// documents and imports, prune peers and reset context, preserving room identity & mounts.
    pub(crate) fn reset_channel(
        &self,
        viewer: &str,
        channel_id: &str,
        keep_key: Option<&str>,
    ) -> Result<(ChannelSummary, Vec<String>, Vec<SessionSummary>), String> {
        let _wake = self.gate();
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
                entry.runtime.ensure_available()?;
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
                keep_key,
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
            self.comms.retire_managed(&entry.summary.id);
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
        let _wake = self.gate();
        let entry = {
            let mut inner = self.inner.lock().unwrap();
            let unknown = || format!("Unknown session '{session_id}'.");
            let target = &inner.sessions.get(session_id).ok_or_else(unknown)?.summary;
            if let RemovalCaller::Capability(id) = caller {
                let caller = inner.sessions.get(id).map(|entry| &entry.summary);
                if !self.comms.can_remove_session(id, caller, target) {
                    return Err(unknown());
                }
            }
            self.comms.revoke_managed(session_id, ManagedExit::Remove)?;
            self.take_session(&mut inner, session_id).unwrap()
        };

        self.finish_removal(entry);
        Ok(())
    }

    fn take_session(&self, inner: &mut SessionsInner, session_id: &str) -> Option<SessionEntry> {
        // Removal cleanup runs outside `inner`; revoke the launch before handing it off.
        if let Some(entry) = inner.sessions.get_mut(session_id) {
            entry.runtime.janet_launch = None;
        }
        let entry = inner.sessions.remove(session_id)?;
        self.comms.coordination_ready.notify_one();
        inner.order.retain(|id| id != session_id);
        inner.previews.remove_session(session_id);
        self.reply_routes.forget(session_id);
        Some(entry)
    }

    fn finish_removal(&self, entry: SessionEntry) {
        let session_id = entry.summary.id.as_str();
        self.jobs.forget_managed(session_id);
        self.pool.close_session(session_id);
        self.unregister_pins(session_id);
        self.strict_imports.lock().unwrap().remove(session_id);
        if let Some(live) = entry.runtime.live {
            live.stop.cancel();
        }
        let resolved_perms = entry.pending_permissions.into_keys();
        if let Some(channel_id) = entry.summary.channel_id.as_deref() {
            self.comms.retire_room_bindings(channel_id, session_id);
        }
        self.emit_resolved(session_id, resolved_perms);
        self.emit(
            session_id,
            DaemonEvent::SessionRemoved {
                session_id: session_id.to_string(),
            },
        );
        // Never follow a driver-provided path, a workspace path, or a source transcript.
        if let Some(store) = self.store.as_ref() {
            store.remove_pi_session_files(session_id);
        }
    }

    /// Resolve at launch and at scoped reads, not at completion: an old Codex
    /// thread can cease to be live during rotation or a driver switch.
    pub(crate) fn job_owner(&self, sid: &str) -> String {
        if sid.starts_with("codex-") {
            if let Some(owner) = self.resolve_live_codex_session(sid) {
                return owner;
            }
        }
        sid.to_owned()
    }

    pub fn has_session(&self, session_id: &str) -> bool {
        self.inner.lock().unwrap().sessions.contains_key(session_id)
    }

    /// Bind the start to the exact managed session at workspace admission.
    /// Restored, detached sessions can still accept explicit REPL requests.
    pub(crate) fn begin_managed_repl(
        &self,
        admission: ReplAdmission<'_>,
        call_id: String,
        tool_name: String,
        summary: String,
        code: Option<String>,
        language: Option<String>,
    ) -> Option<ReplReceipt> {
        let summary = redact(summary);
        let code = code.map(redact);
        let language = language.and_then(activity_language);
        let _gate = self.gate();
        let inner = self.inner.lock().unwrap();
        // Reset can retain the SID but revoke the caller's scope. Check under
        // the same fence as the start event and runtime generation capture.
        let session_id = admission.managed_sid()?;
        let entry = inner.sessions.get(session_id)?;
        let pin_language = self.managed_language(entry.repl_guest).ok()?;
        self.emit(
            session_id,
            DaemonEvent::SessionActivity {
                session_id: session_id.into(),
                summary: format!("{summary} (running)"),
                active: true,
                call_id: Some(call_id.clone()),
                tool_name: Some(tool_name.clone()),
                code: code.clone(),
                language: language.clone(),
                output: None,
                display: None,
            },
        );
        Some(ReplReceipt {
            pin_language,
            // Reset/Close retire the workspace scope, not the managed launch.
            launch_stop: entry
                .runtime
                .janet_launch
                .as_ref()
                .map(janet::Published::stop_token),
            session_id: session_id.into(),
            incarnation: entry.runtime.incarnation,
            generation: entry.runtime.generation,
            was_active: entry.runtime.active(),
            turn_seq: entry.next_turn_seq,
            call_id,
            tool_name,
            summary,
            code,
            language,
        })
    }

    /// Never let an old workspace completion target a new session or runtime.
    /// A stale receipt suppresses managed effects, not the caller's RPC reply.
    pub(crate) fn complete_managed_repl(
        &self,
        receipt: ReplReceipt,
        is_eval: bool,
        reply: &ReplToolResponse,
        output: String,
        display: Option<Display>,
    ) -> bool {
        let ReplReceipt {
            pin_language,
            launch_stop,
            session_id,
            incarnation,
            generation,
            was_active,
            turn_seq,
            call_id,
            tool_name,
            summary,
            code,
            language,
        } = receipt;
        let preview = if is_eval {
            self.encode_repl_preview(pin_language, reply)
        } else {
            None
        };
        let output = redact(output);
        // The daemon checked guest provenance. Recheck the final authorized
        // carrier: clipping or redaction invalidates even same-length offsets.
        let display = display.filter(|d| {
            is_eval
                && !reply.is_error
                && reply.status == "ok"
                && reply
                    .raw_value
                    .as_ref()
                    .is_some_and(|raw| raw.get("view").is_none())
                && language.as_deref() == Some(pin_language.program_format)
                && output == reply.text
                && d.valid_for(&output)
        });
        let status = if reply.is_error { "error" } else { "ok" };
        let summary = format!("{summary} ({status})");
        let _gate = self.gate();
        let mut inner = self.inner.lock().unwrap();
        if !inner.sessions.get(&session_id).is_some_and(|entry| {
            // Pi renewal revokes the launch before detaching the old writer.
            launch_stop.as_ref().is_none_or(|stop| !stop.is_cancelled())
                && incarnation == entry.runtime.incarnation
                && generation == entry.runtime.generation
                && (!was_active || entry.runtime.active())
        }) {
            return false;
        }
        // Capture before notifying subscribers. The nonblocking store enqueue
        // shares the reset fence, so a following reset deletes this row too.
        if let Some(view) = preview {
            self.capture_repl_preview(&mut inner, &session_id, &call_id, view);
        }
        if let Some(store) = &self.store {
            store.send(StoreOp::InsertActivity {
                session_id: session_id.clone(),
                turn_seq,
                call_id: Some(call_id.clone()),
                kind: tool_name.clone(),
                summary: summary.clone(),
                code: code.clone(),
                language: language.clone(),
                output: Some(output.clone()),
                display: display.clone(),
                is_error: reply.is_error,
                timestamp_ms: now_ms(),
            });
        }
        self.emit(
            &session_id,
            DaemonEvent::SessionActivity {
                session_id: session_id.clone(),
                summary,
                active: false,
                call_id: Some(call_id),
                tool_name: Some(tool_name),
                code,
                language,
                output: Some(output),
                display,
            },
        );
        true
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

    // A configuration mismatch is local to this boot. Never let a rename or
    // shutdown persist the diagnostic over a quota pause or driver failure.
    fn visible_summary(&self, entry: &SessionEntry) -> SessionSummary {
        let mut summary = entry.summary.clone();
        if let Err(error) = self.managed_language(entry.repl_guest) {
            summary.last_error = Some(error);
        }
        summary
    }

    pub fn list_sessions(&self) -> (Vec<SessionSummary>, Vec<PermissionRequest>) {
        self.visible_sessions(None)
    }

    fn visible_sessions(
        &self,
        viewer: Option<&str>,
    ) -> (Vec<SessionSummary>, Vec<PermissionRequest>) {
        let ctx_cfg = self.context_config_policy();
        let inner = self.inner.lock().unwrap();
        let mut sessions = Vec::with_capacity(inner.order.len());
        let mut pending = Vec::new();
        for id in &inner.order {
            if let Some(entry) = inner.sessions.get(id) {
                if viewer.is_some_and(|id| !self.session_visible(id, entry)) {
                    continue;
                }
                let mut summary = self.visible_summary(entry);
                Self::enrich_summary_with(&ctx_cfg, &mut summary, entry.imported_through.is_some());
                sessions.push(summary);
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
        Ok((self.visible_summary(entry), entry.turns.clone()))
    }

    #[cfg(test)]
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
                entry.persist(self.store.as_deref());
            }
            entry.summary.clone()
        };
        self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
    }

    fn finish_runtime(&self, session_id: &str, generation: u64, end: RuntimeEnd) -> bool {
        let (resolved, summary) = {
            let mut inner = self.inner.lock().unwrap();
            let SessionsInner {
                sessions, previews, ..
            } = &mut *inner;
            let Some(entry) = sessions
                .get_mut(session_id)
                .filter(|e| e.runtime.generation == generation)
            else {
                return false;
            };
            if let RuntimeEnd::Uncommitted(stamp) = end {
                if !entry.runtime.owns(stamp) {
                    return false;
                }
            }
            // Check the generation once, before touching *any* state. A replacement
            // supervisor owns its own permissions, peer, previews and pool admission.
            if entry.summary.channel_id.is_some() {
                self.comms.detach_peer(session_id);
            }
            let resolved: Vec<_> = entry
                .pending_permissions
                .drain()
                .map(|(id, _)| id)
                .collect();
            if matches!(end, RuntimeEnd::Stopped) {
                previews.remove_session(session_id);
            }
            self.pool.close_session(session_id);
            entry.runtime.take_live();
            entry.pending_rotation = None;
            let shutdown = self.shutting_down.load(Ordering::SeqCst);
            if !shutdown {
                if let Some(ref store) = self.store {
                    store.send(StoreOp::SetPendingRotation {
                        session_id: session_id.to_owned(),
                        checkpoint_id: None,
                    });
                }
            }
            // Clean shutdown leaves the durable in-flight claim for epoch reconciliation.
            let summary = if entry.summary.status == SessionStatus::Stopped
                || (shutdown && matches!(end, RuntimeEnd::Stopped))
            {
                None
            } else if entry.restore_parked() {
                match end {
                    RuntimeEnd::Error(error) => {
                        if !entry.runtime.auto_paused {
                            entry.summary.last_error = Some(redact(error));
                        }
                    }
                    RuntimeEnd::Uncommitted(_) => {
                        entry.summary.last_error =
                            Some("Recovery could not be finalized; original retry retained".into())
                    }
                    RuntimeEnd::Stopped => {}
                }
                if !shutdown {
                    entry.persist(self.store.as_deref());
                }
                Some(entry.summary.clone())
            } else {
                entry.runtime.turn = TurnState::Idle;
                match end {
                    RuntimeEnd::Uncommitted(stamp) => {
                        entry.summary.status = SessionStatus::Interrupted;
                        entry.summary.interrupted_turn_seq = Some(stamp.seq);
                        entry.summary.last_error = Some(
                            "Could not commit turn and handoff. Inspect completed effects before retrying.".into(),
                        );
                        entry.runtime.turn = TurnState::Interrupted {
                            seq: stamp.seq,
                            audience: stamp.audience,
                        };
                    }
                    RuntimeEnd::Stopped => {
                        entry.summary.status = SessionStatus::Stopped;
                        self.comms.remove_peer(session_id);
                    }
                    RuntimeEnd::Error(error) => {
                        entry.summary.status = SessionStatus::Error;
                        if !entry.runtime.auto_paused {
                            entry.summary.last_error = Some(redact(error));
                        }
                    }
                }
                if !shutdown {
                    entry.persist(self.store.as_deref());
                }
                Some(entry.summary.clone())
            };
            (resolved, summary)
        };
        self.comms.coordination_ready.notify_one();
        self.emit_resolved(session_id, resolved);
        if let Some(session) = summary {
            self.emit(session_id, DaemonEvent::SessionUpdated { session });
            true
        } else {
            false
        }
    }

    fn register_permission(
        &self,
        session_id: &str,
        stamp: Option<TurnStamp>,
        rpc_id: Value,
        mut request: PermissionRequest,
    ) {
        // Stamp once, before the event and pending snapshot take separate copies.
        request.requested_at_ms = Some(now_ms());
        let summary = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner.sessions.get_mut(session_id) else {
                return;
            };
            if stamp.is_some_and(|s| !entry.runtime.owns(s)) {
                return;
            }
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

    fn clear_pending_permissions(&self, session_id: &str, stamp: TurnStamp) {
        let resolved: Vec<String> = {
            let mut inner = self.inner.lock().unwrap();
            let Some(entry) = inner
                .sessions
                .get_mut(session_id)
                .filter(|e| e.runtime.owns(stamp))
            else {
                return;
            };
            entry.pending_permissions.drain().map(|(k, _)| k).collect()
        };
        self.emit_resolved(session_id, resolved);
    }

    fn emit_resolved(&self, session_id: &str, resolved: impl IntoIterator<Item = String>) {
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

    #[allow(clippy::too_many_arguments)]
    fn persist_activity(
        &self,
        session_id: &str,
        turn_seq: u64,
        stamp: TurnStamp,
        call_id: Option<String>,
        kind: String,
        summary: String,
        code: Option<String>,
        language: Option<String>,
        output: Option<String>,
    ) {
        let inner = self.inner.lock().unwrap();
        if !inner
            .sessions
            .get(session_id)
            .is_some_and(|e| e.runtime.owns(stamp))
        {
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
                language,
                output,
                display: None,
                is_error: false,
                timestamp_ms: now_ms(),
            });
        }
    }
}

// A syntax tag is an identifier, not a preview. Omit invalid driver input
// rather than clipping it into a different tag. Apply before emit and save.
fn activity_language(tag: String) -> Option<String> {
    (tag.len() <= 64 && !tag.trim().is_empty() && !tag.chars().any(char::is_control))
        .then(|| redact(tag))
}

fn control_reason(reason: Option<&str>) -> Option<String> {
    let text: String = reason?
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|word| !word.is_empty())
        .flat_map(|word| word.chars().chain(std::iter::once(' ')))
        .take(240)
        .collect();
    (!text.is_empty()).then(|| text.trim_end().to_owned())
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

fn observed_model_matches_configured(configured: &str, observed: &str) -> bool {
    let cfg = configured.trim().split(':').next().unwrap_or("").trim();
    let obs = observed.trim().split(':').next().unwrap_or("").trim();
    if cfg.is_empty() || obs.is_empty() {
        return true;
    }
    model_matches_strict(cfg, obs)
}

/// Strict non-empty normalized model equality for quota self-switch guards:
/// ASCII case-insensitive, strips optional `:thinking` suffix, and matches a
/// bare model name against `provider/model` (e.g. `gpt-6.3-astra` == `openai-codex/gpt-6.3-astra`).
fn model_matches_strict(a: &str, b: &str) -> bool {
    let a = a.trim().split(':').next().unwrap_or("").trim();
    let b = b.trim().split(':').next().unwrap_or("").trim();
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a.eq_ignore_ascii_case(b) {
        return true;
    }
    match (a.split_once('/'), b.split_once('/')) {
        (Some((ap, am)), Some((bp, bm))) => {
            ap.eq_ignore_ascii_case(bp) && am.eq_ignore_ascii_case(bm)
        }
        (None, Some((_, bm))) => a.eq_ignore_ascii_case(bm),
        (Some((_, am)), None) => am.eq_ignore_ascii_case(b),
        (None, None) => false,
    }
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
