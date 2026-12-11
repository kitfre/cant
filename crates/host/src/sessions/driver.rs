//! Unified interactive agent protocol session abstraction (`agy`, `pi`, `codex`).

use super::agy_acp::{AgyInteractiveProcess, AgyLaunchConfig};
use super::codex_app::{CodexAppProcess, CodexLaunchConfig};
use super::pi_rpc::{PiLaunchConfig, PiRpcProcess};
use cant_protocol::daemon::{HarnessKind, ModelOption, PermissionRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(crate) const MAX_FRAME: usize = 8 * 1024 * 1024;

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
    pub session_id: String,
    pub room_channel: Option<String>,
    pub model: Option<String>,
    pub system_prompt: Option<String>,
    pub pi_session_file: Option<PathBuf>,
    pub resume_handle: Option<DriverSessionHandle>,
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

impl InteractiveBackend {
    pub fn harness_kind(driver: &str) -> HarnessKind {
        match driver {
            "pi" => HarnessKind::Pi,
            "codex" => HarnessKind::Codex,
            _ => HarnessKind::Antigravity,
        }
    }

    pub fn spawn(
        driver: &str,
        launch: &InteractiveLaunchConfig,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
    ) -> Result<Self, String> {
        match driver {
            "agy" => Ok(Self::Agy(AgyInteractiveProcess::spawn(
                &launch.agy,
                cwd,
                env,
            )?)),
            "pi" => Ok(Self::Pi(PiRpcProcess::spawn(&launch.pi, cwd, env)?)),
            "codex" => Ok(Self::Codex(CodexAppProcess::spawn(
                &launch.codex,
                cwd,
                env,
            )?)),
            other => Err(format!(
                "Unsupported interactive session driver '{other}'. Supported drivers: agy, pi, codex."
            )),
        }
    }

    pub async fn initialize(
        &mut self,
        cwd: &Path,
        env: &InteractiveSpawnEnv,
        stop: &CancellationToken,
    ) -> Result<InitOutcome, String> {
        match self {
            Self::Agy(p) => p.initialize(cwd, env, stop).await,
            Self::Pi(p) => p.initialize(env, stop).await,
            Self::Codex(p) => p.initialize(cwd, env, stop).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_turn<F>(
        &mut self,
        session_id: &str,
        handle: Option<&str>,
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

pub(crate) fn enrich_error(err: String, stderr: &str) -> String {
    let stderr = stderr.trim();
    if stderr.is_empty() {
        err
    } else {
        format!("{err}\nstderr: {stderr}")
    }
}

pub(crate) fn kill_pg(pid: u32) {
    #[cfg(unix)]
    unsafe {
        if let Ok(pgid) = i32::try_from(pid) {
            libc::killpg(pgid, libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = pid;
}
