//! Durable interactive agent protocol sessions (`sessions/*` and daemon `Session*` RPC).

pub mod agy_acp;
mod bounce;
mod ceilings;
mod failover;
mod primer;
mod remote;
mod rotation;
mod runtime;
mod set_cwd;

use runtime::model_matches_strict;
#[cfg(test)]
use runtime::TurnTimingTracker;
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
mod durable;
use cant_protocol::daemon::DrainPhase;
use drain::{Drain, Phase, Ticket};
pub(crate) use drain::{Ticket as DrainTicket, REPL_RESPONSE};
pub(crate) use durable::JanetObservation;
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
use crate::config::{GuestId, SessionGuest};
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
    pub guest: Option<Backend>,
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

impl PendingRotation {
    fn context(checkpoint_id: String) -> Self {
        Self {
            checkpoint_id: Some(checkpoint_id),
            cwd_change: false,
        }
    }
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
    janet_launch: Option<durable::Published>,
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
    guest_pinned: bool,
    guest_switch_note: Option<String>,
    repl_guest: Option<SessionGuest>,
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
    remote: Option<remote::RemoteSessionBinding>,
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
            guest_pinned: self.guest_pinned,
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
    Unpooled(Option<SessionGuest>),
    Pooled(String, Option<SessionGuest>),
}

enum LaunchMode {
    Fresh {
        guest_pinned: bool,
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
    repl_guest: SessionGuest,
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
    Janet(&'a crate::store::checkpoints::ScopeGuard),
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
    // Only retained between clean rotation and the first new managed admission.
    carried: Option<Arc<crate::capabilities::workspace::Pins>>,
    pins: std::sync::Weak<crate::capabilities::workspace::Pins>,
    scope: Option<crate::store::checkpoints::ScopeGuard>,
}

impl PinRegistration {
    fn current(&self) -> bool {
        if let Some(scope) = &self.scope {
            return if self.carried.is_some() {
                !scope.authority_revoked().is_cancelled()
            } else {
                !scope.is_revoked()
            };
        }
        true
    }
}

pub struct SessionManager {
    pub(crate) daemon_socket: OnceLock<PathBuf>,
    node_hub: OnceLock<std::sync::Weak<crate::node::hub::NodeHub>>,
    janet_launches: OnceLock<crate::repl::ManagedWorkspaces>,
    pub(crate) language: Language,
    additional_guests: Vec<Language>,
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
        Self::build_with_languages(comms, launch, store, jobs, language, Vec::new())
    }

    // Resolve availability before hydration: boot recovery must neither lose
    // interrupted JS turns nor claim them without a configured provider.
    pub(crate) fn build_with_languages(
        comms: Arc<CommsHub>,
        launch: InteractiveLaunchConfig,
        store: Option<Arc<StateStore>>,
        jobs: Arc<JobManager>,
        language: Language,
        additional_guests: Vec<Language>,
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
                            durable::resolve_guest(language, &additional_guests, ps.row.repl_guest)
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
                                guest_pinned: ps.row.guest_pinned,
                                guest_switch_note: None,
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
                                remote: None,
                            },
                        );
                    }
                }
                Err(e) => eprintln!("cant sessions hydrate error: {e}"),
            }
        }
        let (event_tx, _) = broadcast::channel(512);
        let preludes =
            preludes::Registry::with_secondary(store.as_deref(), language, &additional_guests);
        Self {
            language,
            additional_guests,
            daemon_socket: OnceLock::new(),
            node_hub: OnceLock::new(),
            janet_launches: OnceLock::new(),
            preludes,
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

    pub(crate) fn skill_roots(&self) -> skills::SkillDiscoveryRoots {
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
            sessions.comms.update_channel_with_recipients(
                id,
                caller,
                update,
                Recipients(Some(&inner)),
                |id| inner.bound_stewards(id),
            )
        })
        .await
        .map_err(|e| format!("Channel update interrupted: {e}"))?
    }

    pub(crate) fn archive_channel(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        archived: bool,
    ) -> Result<ChannelSummary, String> {
        let inner = self.inner.lock().unwrap();
        self.comms.archive_channel_with_recipients(
            caller_id,
            channel,
            archived,
            Recipients(Some(&inner)),
        )
    }

    pub(crate) fn add_workspace(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        path: &str,
        label: Option<String>,
    ) -> Result<ChannelSummary, String> {
        let inner = self.inner.lock().unwrap();
        self.comms.add_workspace_with_recipients(
            caller_id,
            channel,
            path,
            label,
            Recipients(Some(&inner)),
        )
    }

    pub(crate) fn remove_workspace(
        &self,
        caller_id: Option<&str>,
        channel: &str,
        path: &str,
    ) -> Result<ChannelSummary, String> {
        let inner = self.inner.lock().unwrap();
        self.comms.remove_workspace_with_recipients(
            caller_id,
            channel,
            path,
            Recipients(Some(&inner)),
        )
    }

    pub(crate) fn set_workspaces(
        &self,
        caller_id: Option<&str>,
        channel_id: &str,
        workspaces: Vec<cant_protocol::daemon::ChannelWorkspaceInput>,
        expected_rev: Option<u64>,
    ) -> Result<ChannelSummary, String> {
        let inner = self.inner.lock().unwrap();
        self.comms.set_workspaces_with_recipients(
            caller_id,
            channel_id,
            workspaces,
            expected_rev,
            Recipients(Some(&inner)),
        )
    }

    pub(crate) fn replace_workspaces(
        &self,
        caller_id: Option<&str>,
        target: crate::comms::Target<'_>,
        workspaces: Vec<cant_protocol::daemon::ChannelWorkspaceInput>,
        expected_rev: Option<u64>,
    ) -> Result<ChannelSummary, String> {
        let inner = self.inner.lock().unwrap();
        self.comms.replace_workspaces_with_recipients(
            caller_id,
            target,
            workspaces,
            expected_rev,
            Recipients(Some(&inner)),
        )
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
        let manager = self
            .pool
            .ensure_manager()
            .await
            .map_err(|e| e.to_string())?;
        let original = caller()?;
        let requested_path = PathBuf::from(opts.cwd.trim());
        let repo = {
            let snapshot = manager.snapshot();
            match original.repo(&snapshot, &requested_path) {
                Ok(found) => found.clone(),
                Err(cant_protocol::pool::PoolError::NotFound)
                    if original.can_manage_repo(&requested_path) && requested_path.is_dir() =>
                {
                    let updated = manager
                        .upsert_repo_detailed(requested_path.clone(), None, None, None, None, None)
                        .await
                        .map_err(|e| e.to_string())?;
                    original
                        .repo(&updated, &requested_path)
                        .map_err(|e| e.to_string())?
                        .clone()
                }
                Err(e) => return Err(e.to_string()),
            }
        };
        // Fence the visibility check and the guest-specific diagnostic together.
        // Admission resolves the policy again after asynchronous acquisition.
        {
            let _gate = self.admit()?;
            if let Some(channel) = &opts.channel {
                let (room_id, _) = self
                    .comms
                    .inspect_start_room(channel, admission)
                    .ok()
                    .flatten()
                    .ok_or("Unknown or inaccessible room")?;
                if !original.can_start_in(&room_id) {
                    return Err("Unknown or inaccessible room".into());
                }
                opts.channel = Some(room_id);
            }
        }
        let explicit_guest = self.resolve_guest_override(&opts, driver, admission).await;
        {
            let _gate = self.admit()?;
            let backend = self.comms.new_session_backend(opts.channel.as_deref())?;
            self.new_session_guest(&opts, driver, backend, explicit_guest)?;
        }
        let targets_remote =
            workspace.node.as_deref().is_some_and(|n| n != "local") || !workspace.labels.is_empty();
        if targets_remote {
            let hub = self.node_hub().ok_or_else(|| {
                "Remote node placement is not enabled on this Hub (configure http.nodeListen)"
                    .to_owned()
            })?;
            let base_ref = workspace
                .base_ref
                .clone()
                .or_else(|| repo.base_ref.clone())
                .unwrap_or_else(|| "trunk".to_owned());
            let target_node = workspace.node.clone().filter(|n| n != "local");
            drop(manager);
            return hub
                .start_remote_session(crate::node::hub::StartRemoteSessionRequest {
                    repo_summary: repo,
                    base_ref,
                    driver: opts.driver,
                    model: opts.model,
                    guest: opts.guest,
                    role: opts.role,
                    admission,
                    channel_id: opts.channel,
                    handle: opts.handle,
                    parent_session_id: opts.parent_session_id,
                    system_prompt: opts.system_prompt,
                    skills_snapshot: opts.workbench_skills.unwrap_or_default(),
                    target_node,
                    required_labels: workspace.labels,
                })
                .await;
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
                c.repo(&manager.snapshot(), &repo.repo)
                    .map(|_| ())
                    .map_err(|e| e.to_string())
            })
            .and_then(|_| {
                opts.cwd = grant.path.to_string_lossy().into_owned();
                self.start_prepared(
                    opts,
                    driver,
                    admission,
                    PreparedSession::Pooled(sid.clone(), explicit_guest),
                    branch_source,
                )
            });
        if result.is_err() {
            self.pool.close_session(&sid);
        }
        result
    }

    pub(crate) fn data_dir(&self) -> Option<PathBuf> {
        self.store
            .as_ref()
            .and_then(|s| s.data_dir())
            .map(Path::to_path_buf)
    }

    pub(crate) fn usage_attribution(&self, session_id: &str) -> crate::usage_log::UsageAttribution {
        let info = {
            let inner = self.inner.lock().unwrap();
            inner.sessions.get(session_id).map(|entry| {
                let lang = entry
                    .repl_guest
                    .map(|g| g.as_str().to_string())
                    .unwrap_or_else(|| self.language.id.to_string());
                (lang, entry.summary.channel_id.clone())
            })
        };
        let Some((language, channel_id)) = info else {
            return crate::usage_log::UsageAttribution::default();
        };
        let channel_name = channel_id
            .as_deref()
            .and_then(|cid| self.usage_channel_name(cid));
        crate::usage_log::UsageAttribution {
            session_id: Some(session_id.to_string()),
            language: Some(language),
            channel_id,
            channel_name,
        }
    }

    fn usage_channel_name(&self, cid: &str) -> Option<String> {
        self.comms
            .list_channels(None, true)
            .into_iter()
            .find(|c| c.id == cid)
            .and_then(|c| c.name)
    }

    pub async fn start_session(
        self: &Arc<Self>,
        opts: StartSessionOpts,
    ) -> Result<SessionSummary, String> {
        self.start_with_admission(opts, SessionAdmission::LocalAdmin)
            .await
    }

    /// Explicit in-process selection for fixtures. Socket and agent starts use policy.
    #[doc(hidden)]
    pub async fn start_session_for_guest(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        guest: GuestId,
    ) -> Result<SessionSummary, String> {
        self.start_unpooled(opts, SessionAdmission::LocalAdmin, Some(guest.into()), None)
    }

    pub(crate) fn start_with_checkpoint(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
        src_checkpoint_id: String,
        src_session_id: String,
    ) -> Result<SessionSummary, String> {
        let explicit = opts.guest.map(SessionGuest::from);
        self.start_unpooled(
            opts,
            admission,
            explicit,
            Some((src_checkpoint_id, src_session_id)),
        )
    }

    async fn start_with_admission(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
    ) -> Result<SessionSummary, String> {
        let driver = InteractiveDriver::parse(&opts.driver)?;
        let explicit = self.resolve_guest_override(&opts, driver, admission).await;
        self.start_unpooled(opts, admission, explicit, None)
    }

    fn available_backends_for_driver(&self, driver: InteractiveDriver) -> Vec<Backend> {
        let mut out = Vec::new();
        for lang in std::iter::once(self.language).chain(self.additional_guests.iter().copied()) {
            if lang.check_managed_driver(driver.name()).is_err() {
                continue;
            }
            let backend = match lang.id {
                "janet" => Backend::Janet,
                "psychoscript" => Backend::PsychoScript,
                "monty" => Backend::Monty,
                "lua" => Backend::Lua,
                _ => continue,
            };
            if !out.contains(&backend) {
                out.push(backend);
            }
        }
        if !self.additional_guests.is_empty() {
            out.push(Backend::Native);
        }
        out
    }

    async fn resolve_guest_override(
        &self,
        opts: &StartSessionOpts,
        driver: InteractiveDriver,
        admission: SessionAdmission,
    ) -> Option<SessionGuest> {
        if let Some(explicit) = opts.guest {
            return Some(SessionGuest::from(explicit));
        }
        let available = self.available_backends_for_driver(driver);
        if available.len() <= 1 {
            return None;
        }
        let (channel_id, is_private) = if let Some(ch_ref) = opts
            .channel
            .as_deref()
            .map(str::trim)
            .filter(|c| !c.is_empty())
        {
            match self.comms.inspect_start_room(ch_ref, admission) {
                Ok(Some((id, priv_room))) => (Some(id), priv_room),
                Ok(None) => (None, false),
                Err(_) => return None,
            }
        } else {
            (None, false)
        };
        let fut = self.adapters.request_guest_policy(
            channel_id.as_deref(),
            is_private,
            opts.role,
            driver.name(),
            &available,
        )?;
        fut.await.map(SessionGuest::from)
    }

    fn start_unpooled(
        self: &Arc<Self>,
        opts: StartSessionOpts,
        admission: SessionAdmission,
        guest: Option<SessionGuest>,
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
        explicit: Option<SessionGuest>,
    ) -> Result<SessionGuest, String> {
        let guest = match explicit.or_else(|| backend.map(SessionGuest::from)) {
            Some(guest) => guest,
            None => SessionGuest::Repl(self.language.id.parse().map_err(str::to_owned)?),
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
        let pooled = matches!(prepared, PreparedSession::Pooled(_, _));
        let (session_id, explicit) = match prepared {
            PreparedSession::Pooled(id, guest) => (id, guest),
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
            node_id: None,
            node_name: None,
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
            LaunchMode::Fresh {
                registration,
                guest_pinned: opts.guest.is_some(),
            },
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
            isolate_node_env: false,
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
                LaunchMode::Fresh { guest_pinned, .. } => {
                    inner.order.push(session_id.clone());
                    inner.sessions.insert(
                        session_id.clone(),
                        SessionEntry {
                            guest_pinned,
                            guest_switch_note: None,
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
                            remote: None,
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
            // Native MCP and Pi discover tools during initialization, before the
            // driver can return a handle. Bind only to this live writer; the
            // launch cannot authorize any REPL operation.
            if repl_guest == SessionGuest::Native {
                let launch = spawn_env.launch.clone().expect("native requires a launch");
                entry.runtime.janet_launch = Some(durable::Published::new(
                    launch,
                    entry.summary.cwd.clone(),
                    &inbox.stop,
                ));
            }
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
        let remote_dispatch = {
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
            if matches!(
                entry.summary.status,
                SessionStatus::Stopped | SessionStatus::Error
            ) || (entry.remote.is_some() && entry.summary.status == SessionStatus::Interrupted)
            {
                return Err(format!(
                    "Session '{session_id}' is not active (status: {:?}).",
                    entry.summary.status
                ));
            }
            if let Some((nid, aid, epoch, turn_seq)) = entry.remote.as_mut().map(|remote| {
                let turn_seq = entry.next_turn_seq.saturating_add(1);
                entry.next_turn_seq = turn_seq;
                remote.active_turn_seq = turn_seq;
                remote.turn_started_ms = Some(now_ms());
                (
                    remote.node_id.clone(),
                    remote.assignment_id.clone(),
                    remote.lease_epoch,
                    turn_seq,
                )
            }) {
                entry.summary.status = SessionStatus::Running;
                let user_turn = SessionTurn {
                    seq: turn_seq,
                    role: "user".into(),
                    text: prompt.clone(),
                    timestamp_ms: now_ms(),
                    metrics: None,
                };
                entry.turns.push(user_turn.clone());
                if let Some(ref store) = self.store {
                    store.send(StoreOp::InsertTurn {
                        session_id: session_id.to_owned(),
                        next_turn_seq: entry.next_turn_seq,
                        turn: user_turn,
                        audience: TurnAudience::Direct,
                    });
                }
                let summary = self.visible_summary(entry);
                Some((nid, aid, epoch, turn_seq, summary))
            } else {
                None
            }
        };
        if let Some((node_id, assignment_id, lease_epoch, turn_seq, summary)) = remote_dispatch {
            drop(_gate);
            let hub = self
                .node_hub()
                .ok_or_else(|| "Hub node coordinator unavailable".to_owned())?;
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
            return hub
                .prompt_remote_session(&node_id, assignment_id, lease_epoch, turn_seq, prompt)
                .await;
        }
        let mut inner = self.inner.lock().unwrap();
        let entry = inner
            .sessions
            .get(session_id)
            .ok_or_else(|| format!("Unknown session '{session_id}'."))?;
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
            if let Some(ref remote) = entry.remote {
                let nid = remote.node_id.clone();
                let aid = remote.assignment_id.clone();
                let epoch = remote.lease_epoch;
                let allow = option_id.is_some();
                drop(inner);
                self.emit(
                    session_id,
                    DaemonEvent::SessionPermissionResolved {
                        session_id: session_id.to_string(),
                        request_id: request_id.to_string(),
                    },
                );
                if let Some(summary) = updated {
                    self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
                }
                let hub = self
                    .node_hub()
                    .ok_or_else(|| "Hub node coordinator unavailable".to_owned())?;
                let req_id_owned = request_id.to_owned();
                tokio::spawn(async move {
                    let _ = hub
                        .send_permission_decision(&nid, aid, epoch, req_id_owned, allow)
                        .await;
                });
                return Ok(());
            }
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
            if let Some(ref remote) = entry.remote {
                let nid = remote.node_id.clone();
                let aid = remote.assignment_id.clone();
                let epoch = remote.lease_epoch;
                let cancelled_ids: Vec<String> = cancelled.into_iter().map(|(id, _)| id).collect();
                drop(inner);
                self.emit_resolved(session_id, cancelled_ids);
                if let Some(summary) = updated {
                    self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
                }
                if let Some(hub) = self.node_hub() {
                    tokio::spawn(async move {
                        let _ = hub.cancel_remote_session(&nid, aid, epoch).await;
                    });
                }
                return Ok(());
            }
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

    fn stop_session_inner(&self, session_id: &str) -> Result<Vec<SettlementRx>, String> {
        // Do not let a concurrent wake republish this session after revocation.
        let _wake = self.gate();
        let (stop, pool_waiters, resolved_perms, updated_summary, remote_fence) = {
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
            let remote_fence = entry.remote.as_mut().map(|r| {
                let old_epoch = r.lease_epoch;
                r.lease_epoch = r.lease_epoch.saturating_add(1);
                (r.node_id.clone(), r.assignment_id.clone(), old_epoch)
            });
            let pool_waiters = self.pool.close_session_waiters(session_id);
            let stop = entry.runtime.take_live().map(|live| live.stop);
            (stop, pool_waiters, resolved, updated, remote_fence)
        };
        if let Some((nid, aid, epoch)) = remote_fence {
            if let Some(hub) = self.node_hub() {
                tokio::spawn(async move {
                    hub.fence_and_stop_remote_session(&nid, &aid, epoch, "session stopped", false)
                        .await;
                });
            }
        }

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

    /// Gracefully hibernate a strictly `Idle` session (without stopping or
    /// resetting it) and wait for its pooled workspace lease to settle into
    /// `ReadyToLand`. Returns `Err(PoolError::Busy)` if the session is running
    /// or waiting for permission, so callers can safely land an idle bound slot
    /// while keeping the session alive to auto-reacquire on conflict.
    pub(crate) async fn hibernate_idle_for_land_settled(
        &self,
        session_id: &str,
    ) -> Result<(), cant_protocol::pool::PoolError> {
        use cant_protocol::pool::PoolError;
        let (stop, pool_waiters, updated_summary) = {
            let _wake = self.gate();
            let mut inner = self.inner.lock().unwrap();
            let entry = inner
                .sessions
                .get_mut(session_id)
                .ok_or(PoolError::NotFound)?;
            match entry.summary.status {
                SessionStatus::Hibernated => {
                    let waiters = self.pool.close_session_waiters(session_id);
                    (None, waiters, None)
                }
                SessionStatus::Idle
                    if matches!(entry.runtime.turn, TurnState::Idle)
                        && entry.pending_permissions.is_empty()
                        && entry.runtime.rotating_handoff.is_none()
                        && entry.runtime.live.as_ref().is_none_or(|live| {
                            live.queued.is_empty() && live.overflow.is_empty()
                        }) =>
                {
                    entry.summary.status = SessionStatus::Hibernated;
                    entry.runtime.generation = entry.runtime.generation.saturating_add(1);
                    entry.persist(self.store.as_deref());
                    let summary = self.visible_summary(entry);
                    let waiters = self.pool.close_session_waiters(session_id);
                    let stop = entry.runtime.take_live().map(|live| live.stop);
                    (stop, waiters, Some(summary))
                }
                _ => return Err(PoolError::Busy),
            }
        };
        if let Some(stop) = stop {
            stop.cancel();
        }
        if let Some(summary) = updated_summary {
            self.emit(session_id, DaemonEvent::SessionUpdated { session: summary });
        }
        PoolRuntime::wait_settled(pool_waiters, STOP_SETTLE_TIMEOUT)
            .await
            .map_err(|_| PoolError::Busy)
    }

    pub(crate) fn delete_channel(
        &self,
        viewer: &str,
        id: &str,
        expected_name: &str,
        archived_at: u64,
    ) -> Result<(), String> {
        let _wake = self.gate();
        let (removed, eval_summaries) = {
            let mut inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            let ids: Vec<_> = inner
                .sessions
                .values()
                .filter(|entry| entry.summary.channel_id.as_deref() == Some(id))
                .map(|entry| entry.summary.id.clone())
                .collect();
            let eval_summaries = self.capture_eval_summaries(ids.iter().map(String::as_str));
            self.comms
                .delete_archived(viewer, id, expected_name, archived_at)?;
            let removed = ids
                .into_iter()
                .filter_map(|sid| self.take_session(&mut inner, &sid))
                .collect::<Vec<_>>();
            (removed, eval_summaries)
        };
        for entry in removed {
            if let Some(summary) = eval_summaries.get(&entry.summary.id) {
                self.record_eval_summary(&entry, summary);
            }
            self.comms.retire_managed(&entry.summary.id);
            self.finish_removal(entry);
        }
        Ok(())
    }

    pub(crate) fn delete_ephemeral_channel(&self, viewer: &str, id: &str) -> Result<(), String> {
        let _wake = self.gate();
        let (removed, eval_summaries) = {
            let mut inner = self.inner.lock().unwrap();
            Self::check_local_kea(&inner, viewer)?;
            let ids: Vec<_> = inner
                .sessions
                .values()
                .filter(|entry| entry.summary.channel_id.as_deref() == Some(id))
                .map(|entry| entry.summary.id.clone())
                .collect();
            let eval_summaries = self.capture_eval_summaries(ids.iter().map(String::as_str));
            self.comms.delete_ephemeral(viewer, id)?;
            inner.recovery.rooms.remove(id);
            let removed = ids
                .into_iter()
                .filter_map(|sid| self.take_session(&mut inner, &sid))
                .collect::<Vec<_>>();
            (removed, eval_summaries)
        };
        for entry in removed {
            if let Some(summary) = eval_summaries.get(&entry.summary.id) {
                self.record_eval_summary(&entry, summary);
            }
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
        entry.guest_switch_note = None;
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
        let (
            channel,
            pruned_entries,
            eval_summaries,
            pruned_ids,
            reset_stops,
            reset_perms,
            reset_summaries,
        ) = {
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
            let eval_summaries = self.capture_eval_summaries(pruned_ids.iter().map(String::as_str));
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
                eval_summaries,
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
            if let Some(summary) = eval_summaries.get(&entry.summary.id) {
                self.record_eval_summary(&entry, summary);
            }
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

    fn capture_eval_summary(
        &self,
        session_id: &str,
    ) -> Option<crate::store::SessionReplEvalSummary> {
        let store = self.store.as_ref()?;
        store.data_dir()?;
        store
            .summarize_session_repl_evals(session_id)
            .ok()
            .filter(|s| s.evals > 0)
    }

    fn capture_eval_summaries<'a>(
        &self,
        session_ids: impl IntoIterator<Item = &'a str>,
    ) -> HashMap<String, crate::store::SessionReplEvalSummary> {
        let mut out = HashMap::new();
        let Some(store) = self.store.as_ref() else {
            return out;
        };
        if store.data_dir().is_none() {
            return out;
        }
        for sid in session_ids {
            if let Ok(summary) = store.summarize_session_repl_evals(sid) {
                if summary.evals > 0 {
                    out.insert(sid.to_string(), summary);
                }
            }
        }
        out
    }

    fn record_eval_summary(
        &self,
        entry: &SessionEntry,
        summary: &crate::store::SessionReplEvalSummary,
    ) {
        let Some(data_dir) = self.data_dir() else {
            return;
        };
        let language = summary
            .language
            .as_deref()
            .or_else(|| entry.repl_guest.map(|g| g.as_str()))
            .or(Some(self.language.id));
        crate::usage_log::record_session_eval_summary(
            Some(&data_dir),
            crate::usage_log::SessionEvalSummaryRecord {
                session_id: &entry.summary.id,
                handle: entry.summary.handle.as_deref(),
                channel_id: entry.summary.channel_id.as_deref(),
                driver: &entry.summary.driver,
                model: entry.summary.model.as_deref(),
                role: entry.summary.role,
                language,
                evals: summary.evals,
                ok: summary.ok,
                errors: summary.errors,
                retry_evals: summary.retry_evals,
                max_error_streak: summary.max_error_streak,
            },
        );
    }

    pub fn remove_session(&self, session_id: &str) -> Result<(), String> {
        self.remove_session_as(RemovalCaller::LocalAdmin, session_id)
    }

    fn remove_session_as(&self, caller: RemovalCaller<'_>, session_id: &str) -> Result<(), String> {
        let _wake = self.gate();
        let (entry, eval_summary) = {
            let mut inner = self.inner.lock().unwrap();
            let unknown = || format!("Unknown session '{session_id}'.");
            let target = &inner.sessions.get(session_id).ok_or_else(unknown)?.summary;
            if let RemovalCaller::Capability(id) = caller {
                let caller = inner.sessions.get(id).map(|entry| &entry.summary);
                if !self.comms.can_remove_session(id, caller, target) {
                    return Err(unknown());
                }
            }
            let eval_summary = self.capture_eval_summary(session_id);
            self.comms.revoke_managed(session_id, ManagedExit::Remove)?;
            let entry = self.take_session(&mut inner, session_id).unwrap();
            (entry, eval_summary)
        };

        if let Some(summary) = eval_summary {
            self.record_eval_summary(&entry, &summary);
        }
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
        if let Some(remote) = entry.remote {
            if let Some(hub) = self.node_hub() {
                tokio::spawn(async move {
                    hub.fence_and_stop_remote_session(
                        &remote.node_id,
                        &remote.assignment_id,
                        remote.lease_epoch,
                        "session removed",
                        true,
                    )
                    .await;
                });
            }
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
                .map(durable::Published::stop_token),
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
