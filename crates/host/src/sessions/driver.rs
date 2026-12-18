//! Unified interactive agent protocol session abstraction (`agy`, `pi`, `codex`).

use super::agy_acp::{AgyInteractiveProcess, AgyLaunchConfig};
use super::codex_app::{CodexAppProcess, CodexLaunchConfig};
use super::pi_rpc::{PiLaunchConfig, PiRpcProcess};
use cant_protocol::daemon::{HarnessKind, ModelOption, PermissionRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(crate) const THOUGHT_TOOL_NAME: &str = "thought";
pub(crate) const THOUGHT_MAX_BYTES: usize = 16 * 1024;
pub(crate) const THOUGHT_EMIT_INTERVAL: Duration = Duration::from_millis(200);
const THOUGHT_SUMMARY_MAX_CHARS: usize = 100;
const THOUGHT_TRUNCATION_SUFFIX: &str = "\n… [truncated]";

pub(crate) fn is_thought_activity(call_id: Option<&str>, tool_name: Option<&str>) -> bool {
    tool_name == Some(THOUGHT_TOOL_NAME)
        || call_id.is_some_and(|id| id == THOUGHT_TOOL_NAME || id.starts_with("thought-"))
}

pub(crate) fn summarize_thought(text: &str) -> String {
    let line = text
        .lines()
        .map(str::trim)
        .map(|l| l.trim_start_matches('#').trim())
        .map(|l| l.trim_matches('*').trim())
        .find(|l| {
            !l.is_empty()
                && !l.starts_with("```")
                && !l.chars().all(|c| matches!(c, '-' | '=' | '_'))
        });
    let Some(line) = line else {
        return "Thinking...".into();
    };
    if line.chars().count() <= THOUGHT_SUMMARY_MAX_CHARS {
        line.to_string()
    } else {
        let mut out: String = line.chars().take(THOUGHT_SUMMARY_MAX_CHARS - 1).collect();
        out.push('…');
        out
    }
}

struct ActiveThoughtBurst {
    call_id: String,
    text: String,
    truncated: bool,
    last_emit: Instant,
}

impl ActiveThoughtBurst {
    fn append_capped(&mut self, delta: &str) -> bool {
        if self.truncated || delta.is_empty() {
            return false;
        }
        let remaining = THOUGHT_MAX_BYTES.saturating_sub(self.text.len());
        if delta.len() <= remaining {
            self.text.push_str(delta);
            return true;
        }
        let max_body = THOUGHT_MAX_BYTES.saturating_sub(THOUGHT_TRUNCATION_SUFFIX.len());
        if self.text.len() > max_body {
            let mut trim = max_body;
            while trim > 0 && !self.text.is_char_boundary(trim) {
                trim -= 1;
            }
            self.text.truncate(trim);
        } else {
            let room = max_body - self.text.len();
            let mut cut = room.min(delta.len());
            while cut > 0 && !delta.is_char_boundary(cut) {
                cut -= 1;
            }
            if cut > 0 {
                self.text.push_str(&delta[..cut]);
            }
        }
        self.text.push_str(THOUGHT_TRUNCATION_SUFFIX);
        self.truncated = true;
        true
    }

    fn to_event(&self, active: bool) -> SessionEvent {
        let output = (!self.text.trim().is_empty()).then(|| self.text.clone());
        SessionEvent::Activity {
            summary: summarize_thought(&self.text),
            active,
            call_id: Some(self.call_id.clone()),
            tool_name: Some(THOUGHT_TOOL_NAME.into()),
            code: None,
            language: None,
            output,
        }
    }
}

/// Accumulates streaming thinking/reasoning deltas into per-burst `SessionEvent::Activity` updates.
///
/// Emits an immediate `active: true` update on the first delta of each burst, throttled (~200ms)
/// live `active: true` updates thereafter, and a single finalizing `active: false` update when the
/// burst ends (tool call, message delta, plan, or turn completion). Capped at 16 KiB per burst.
pub(crate) struct ThoughtBurstTracker {
    turn_seq: u64,
    next_burst_idx: usize,
    active: Option<ActiveThoughtBurst>,
}

impl ThoughtBurstTracker {
    pub(crate) fn new(turn_seq: u64) -> Self {
        Self {
            turn_seq,
            next_burst_idx: 0,
            active: None,
        }
    }

    fn alloc_call_id(&mut self) -> String {
        let idx = self.next_burst_idx;
        self.next_burst_idx += 1;
        format!("thought-{}-{idx}", self.turn_seq)
    }

    pub(crate) fn push_delta(&mut self, delta: &str, now: Instant) -> Option<SessionEvent> {
        if delta.is_empty() {
            return None;
        }
        if let Some(ref mut burst) = self.active {
            let changed = burst.append_capped(delta);
            if changed && now.saturating_duration_since(burst.last_emit) >= THOUGHT_EMIT_INTERVAL {
                burst.last_emit = now;
                Some(burst.to_event(true))
            } else {
                None
            }
        } else {
            let call_id = self.alloc_call_id();
            let mut burst = ActiveThoughtBurst {
                call_id,
                text: String::new(),
                truncated: false,
                last_emit: now,
            };
            burst.append_capped(delta);
            let ev = burst.to_event(true);
            self.active = Some(burst);
            Some(ev)
        }
    }

    pub(crate) fn push_separator(&mut self) {
        if let Some(ref mut burst) = self.active {
            if !burst.text.is_empty() && !burst.text.ends_with('\n') {
                burst.append_capped("\n");
            }
        }
    }

    pub(crate) fn finalize(&mut self) -> Option<SessionEvent> {
        self.active.take().map(|burst| burst.to_event(false))
    }

    pub(crate) fn finalize_with_fallback(
        &mut self,
        fallback: Option<&str>,
    ) -> Option<SessionEvent> {
        if self.active.is_some() {
            return self.finalize();
        }
        let text = fallback.filter(|s| !s.trim().is_empty())?;
        let call_id = self.alloc_call_id();
        let mut burst = ActiveThoughtBurst {
            call_id,
            text: String::new(),
            truncated: false,
            last_emit: Instant::now(),
        };
        burst.append_capped(text);
        Some(burst.to_event(false))
    }
}

#[derive(Debug, Clone, Default)]
pub struct InteractiveLaunchConfig {
    pub agy: AgyLaunchConfig,
    pub pi: PiLaunchConfig,
    pub codex: CodexLaunchConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "driver", rename_all = "snake_case")]
pub enum DriverSessionHandle {
    Pi {
        session_file: PathBuf,
    },
    Codex {
        thread_id: String,
    },
    Agy {
        acp_session_id: String,
        #[serde(default)]
        supports_load: bool,
    },
}

#[derive(Debug, Clone, Default)]
pub struct InitOutcome {
    pub driver_handle: Option<DriverSessionHandle>,
    pub resumed_natively: bool,
    pub model: Option<String>,
    /// Effective model reported by the driver on attach, used to detect silent
    /// fallback on native resume without rewriting user aliases in `summary.model`.
    pub observed_model: Option<String>,
    /// Effective context window reported by the driver on attach, if known.
    pub observed_context_window: Option<u64>,
    pub available_models: Vec<ModelOption>,
}

#[derive(Debug, Clone)]
pub struct SetModelOutcome {
    pub model: String,
    pub available_models: Vec<ModelOption>,
}

#[derive(Debug, Clone)]
pub enum SetModelError {
    /// ACP/driver rejected the requested model, but the process remains healthy.
    Rejected(String),
    /// Transport/process failure or cancellation; the backend process is no longer usable.
    Transport(String),
}

#[derive(Debug, Clone)]
pub struct InteractiveSpawnEnv {
    pub slot_env: std::collections::BTreeMap<String, String>,
    pub session_id: String,
    pub room_channel: Option<String>,
    pub model: Option<String>,
    pub system_prompt: Option<String>,
    pub session_skills: super::skills::SessionSkillLaunch,
    pub pi_session_file: Option<PathBuf>,
    pub resume_handle: Option<DriverSessionHandle>,
    /// Imported sessions must never start blank or replay prompts on a failed load.
    pub strict_native: bool,
}

pub enum SessionEvent {
    Delta(String),
    Activity {
        summary: String,
        active: bool,
        call_id: Option<String>,
        tool_name: Option<String>,
        code: Option<String>,
        language: Option<String>,
        output: Option<String>,
    },
    PermissionRequested {
        rpc_id: Value,
        request: PermissionRequest,
    },
    ContextUsage(Option<cant_protocol::daemon::ContextUsage>),
    TurnComplete {
        assistant_text: String,
        stop_reason: String,
        error: Option<String>,
    },
}

pub enum InteractiveBackend {
    Agy(AgyInteractiveProcess),
    Pi(PiRpcProcess),
    Codex(CodexAppProcess),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum InteractiveDriver {
    Agy,
    Pi,
    Codex,
}

impl InteractiveDriver {
    pub(super) fn parse(raw: &str) -> Result<Self, String> {
        Self::from_name(&raw.trim().to_ascii_lowercase())
    }

    pub(super) fn from_name(name: &str) -> Result<Self, String> {
        match name {
            "agy" => Ok(Self::Agy),
            "pi" => Ok(Self::Pi),
            "codex" => Ok(Self::Codex),
            other => Err(format!(
                "Unsupported interactive session driver '{other}'. Supported drivers: agy, pi, codex."
            )),
        }
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Pi => "pi",
            Self::Codex => "codex",
        }
    }

    pub(super) fn harness_kind(self) -> HarnessKind {
        match self {
            Self::Pi => HarnessKind::Pi,
            Self::Codex => HarnessKind::Codex,
            Self::Agy => HarnessKind::Antigravity,
        }
    }
}

impl InteractiveBackend {
    // Direct backend callers historically use exact names, not the normalized
    // session-start option. Keep their fallback and cwd-first error ordering.
    pub fn harness_kind(driver: &str) -> HarnessKind {
        InteractiveDriver::from_name(driver)
            .unwrap_or(InteractiveDriver::Agy)
            .harness_kind()
    }

    pub fn spawn(
        driver: &str,
        launch: &InteractiveLaunchConfig,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
    ) -> Result<Self, String> {
        Self::spawn_resolved(InteractiveDriver::from_name(driver), launch, cwd, env)
    }

    pub(super) fn spawn_resolved(
        driver: Result<InteractiveDriver, String>,
        launch: &InteractiveLaunchConfig,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
    ) -> Result<Self, String> {
        let abs_cwd = std::path::absolute(cwd).map_err(|e| {
            format!(
                "resolving session working directory '{}': {e}",
                cwd.display()
            )
        })?;
        if !abs_cwd.is_dir() {
            return Err(format!(
                "Session working directory '{}' does not exist or is not a directory.",
                abs_cwd.display()
            ));
        }
        match driver? {
            InteractiveDriver::Agy => Ok(Self::Agy(AgyInteractiveProcess::spawn(
                &launch.agy,
                cwd,
                env,
            )?)),
            InteractiveDriver::Pi => Ok(Self::Pi(PiRpcProcess::spawn(&launch.pi, cwd, env)?)),
            InteractiveDriver::Codex => Ok(Self::Codex(CodexAppProcess::spawn(
                &launch.codex,
                cwd,
                env,
            )?)),
        }
    }

    pub(super) fn child(&mut self) -> &mut crate::pool::runtime::GroupChild {
        match self {
            Self::Agy(p) => &mut p.child,
            Self::Pi(p) => &mut p.child,
            Self::Codex(p) => &mut p.child,
        }
    }

    pub async fn initialize(
        &mut self,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
        stop: &CancellationToken,
    ) -> Result<InitOutcome, String> {
        let outcome = match self {
            Self::Agy(p) => p.initialize(cwd, env, stop).await,
            Self::Pi(p) => p.initialize(env, stop).await,
            Self::Codex(p) => p.initialize(cwd, env, stop).await,
        }?;
        if env.strict_native
            && (!outcome.resumed_natively || outcome.driver_handle != env.resume_handle)
        {
            return Err("Driver did not resume the confirmed native fork".into());
        }
        Ok(outcome)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_turn<F>(
        &mut self,
        session_id: &str,
        handle: Option<&str>,
        turn_seq: u64,
        prompt: &str,
        perm_reply_rx: &mut mpsc::UnboundedReceiver<(Value, Option<String>)>,
        cancel_rx: &mut mpsc::UnboundedReceiver<()>,
        stop: &CancellationToken,
        on_event: F,
    ) -> Result<(), String>
    where
        F: FnMut(SessionEvent),
    {
        match self {
            Self::Agy(p) => {
                p.run_turn(
                    session_id,
                    handle,
                    turn_seq,
                    prompt,
                    perm_reply_rx,
                    cancel_rx,
                    stop,
                    on_event,
                )
                .await
            }
            Self::Pi(p) => {
                p.run_turn(
                    session_id,
                    handle,
                    turn_seq,
                    prompt,
                    perm_reply_rx,
                    cancel_rx,
                    stop,
                    on_event,
                )
                .await
            }
            Self::Codex(p) => {
                p.run_turn(
                    session_id,
                    handle,
                    turn_seq,
                    prompt,
                    perm_reply_rx,
                    cancel_rx,
                    stop,
                    on_event,
                )
                .await
            }
        }
    }

    pub async fn shutdown(self) -> String {
        match self {
            Self::Agy(p) => p.shutdown().await,
            Self::Pi(p) => p.shutdown().await,
            Self::Codex(p) => p.shutdown().await,
        }
    }
}

pub(super) async fn shutdown_gracefully(
    stdin: &mut Option<tokio::process::ChildStdin>,
    stdout: &mut tokio::io::BufReader<tokio::process::ChildStdout>,
    child: &mut crate::pool::runtime::GroupChild,
    stderr_task: &mut Option<tokio::task::JoinHandle<String>>,
) -> String {
    use tokio::time::timeout;
    // Standalone backends have no session supervisor. Install the same owner
    // before EOF; a managed driver already has one and keeps its lease guard.
    child.supervise_group(&Default::default(), None);
    // Unix ChildStdin::poll_shutdown is a no-op. Close the descriptor, and
    // keep consuming output so even a full pipe cannot prevent a clean exit.
    drop(stdin.take());
    let mut sink = tokio::io::sink();
    let wait = async {
        tokio::select! {
            result = child.wait() => result,
            _ = tokio::io::copy(stdout, &mut sink) => child.wait().await,
        }
    };
    if !matches!(timeout(Duration::from_secs(2), wait).await, Ok(Ok(_))) {
        child.start_kill();
        let _ = timeout(Duration::from_secs(1), child.wait()).await;
    }
    if let Some(task) = stderr_task {
        match timeout(Duration::from_millis(250), &mut *task).await {
            Ok(Ok(log)) => return log,
            _ => task.abort(),
        }
    }
    String::new()
}

pub(super) fn json_u64(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_i64().and_then(|n| u64::try_from(n).ok()))
}

pub(super) fn json_u64_field(obj: &Value, keys: &[&str]) -> Option<u64> {
    let map = obj.as_object()?;
    keys.iter().find_map(|k| map.get(*k).and_then(json_u64))
}

pub(crate) fn enrich_error(err: String, stderr: &str) -> String {
    let stderr = stderr.trim();
    if stderr.is_empty() {
        err
    } else {
        format!("{err}\nstderr: {stderr}")
    }
}
