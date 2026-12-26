//! Local Unix-socket daemon (`cant daemon`) with request/response RPC,
//! live event subscriptions (`Subscribe`), and bidirectional reverse-RPC (`AttachAdapter`).

use crate::comms::env::CasExpectation;
use crate::config::{CantConfig, GuestId};
use crate::jobs::NotifyMode;
use crate::language::{Exposure, Managed};
use crate::repl::{ReplManager, ReplTarget};
use crate::sessions::DocumentCaller;
use cant_protocol::daemon::{
    DaemonEvent, DaemonRequest, DaemonResponse, ReplToolResponse, RoomBindingRevision,
};
use cant_protocol::display::Display;
use cant_protocol::runner::{encode_frame, DEFAULT_MAX_PROTOCOL_BYTES};
use serde::Deserialize;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

fn describe_repl_request(
    request: &cant_protocol::daemon::ReplRequest,
    installed: crate::language::Language,
) -> (String, String, Option<String>, Option<String>) {
    use cant_protocol::daemon::ReplRequest;
    match request {
        ReplRequest::Eval { code, .. } => (
            "repl eval".into(),
            "repl eval".into(),
            Some(code.clone()),
            Some(installed.program_format.to_string()),
        ),
        ReplRequest::Inspect { name, .. } => {
            let detail = match name {
                Some(n) => format!("repl inspect {n}"),
                None => "repl inspect".into(),
            };
            ("repl inspect".into(), detail, None, None)
        }
        ReplRequest::Search { query, .. } => {
            let detail = match query {
                Some(q) => format!("repl search {q:?}"),
                None => "repl search".into(),
            };
            ("repl search".into(), detail, None, None)
        }
        ReplRequest::Describe { name } => (
            "repl describe".into(),
            format!("repl describe {name}"),
            None,
            None,
        ),
        ReplRequest::History { id, .. } => {
            let detail = match id {
                Some(i) => format!("repl history #{i}"),
                None => "repl history".into(),
            };
            ("repl history".into(), detail, None, None)
        }
        ReplRequest::Reset => ("repl reset".into(), "repl reset".into(), None, None),
        ReplRequest::Close => ("repl close".into(), "repl close".into(), None, None),
    }
}

const ACTIVITY_OUTPUT_BYTES: usize = 16 * 1024;

// The runner's spans have already been rebased onto the final reply. Never
// apply them to a shortened managed copy, even when the slot itself would fit.
fn activity_display(
    language: crate::language::Language,
    is_eval: bool,
    reply: &ReplToolResponse,
) -> Option<Display> {
    if !is_eval
        || !language.supports_display()
        || reply.is_error
        || reply.status != "ok"
        || reply.submission_id? == 0
        || reply.text.len() > ACTIVITY_OUTPUT_BYTES
    {
        return None;
    }
    let raw = reply.raw_value.as_ref()?;
    if raw.get("kind")?.as_str()? != language.program_format
        || raw.get("truncated")?.as_bool()?
        || raw.get("view").is_some()
    {
        return None;
    }
    let display = Display::decode(&reply.text, raw.get("display")?)?;
    let slot = reply.text.get(display.start..display.end)?;
    (slot == raw.get("preview")?.as_str()?).then_some(display)
}

fn truncate_repl_event_output(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n… (truncated)", &text[..end])
}

pub fn default_socket_path() -> PathBuf {
    if let Ok(explicit) = std::env::var("CANT_SOCKET") {
        if !explicit.trim().is_empty() {
            return PathBuf::from(explicit);
        }
    }
    #[cfg(target_os = "macos")]
    {
        let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
        PathBuf::from(home)
            .join("Library")
            .join("Caches")
            .join("cant")
            .join("cant.sock")
    }
    #[cfg(not(target_os = "macos"))]
    {
        if let Ok(runtime) = std::env::var("XDG_RUNTIME_DIR") {
            if !runtime.trim().is_empty() {
                return PathBuf::from(runtime).join("cant.sock");
            }
        }
        std::env::temp_dir().join(format!("cant-{}.sock", unsafe { libc::geteuid() }))
    }
}

/// Identify the socket, not just its pathname: another daemon may have rebound it.
fn socket_id(path: &Path) -> Result<Option<(u64, u64)>, String> {
    match std::fs::symlink_metadata(path) {
        Ok(m) if m.file_type().is_socket() => Ok(Some((m.dev(), m.ino()))),
        Ok(_) => Err(format!("Not a Unix socket: {}", path.display())),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("Cannot inspect {}: {e}", path.display())),
    }
}

pub(crate) fn socket_lock_path(socket_path: &Path) -> PathBuf {
    let mut os = socket_path.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

/// Exclusive ownership of a daemon Unix socket and its sibling `<socket>.lock` flock.
///
/// Acquired and bound BEFORE opening SQLite / constructing `ReplManager` so
/// duplicate `cant daemon` invocations fail fast without touching `cant.db`.
pub struct DaemonSocketGuard {
    listener: Option<UnixListener>,
    socket_path: PathBuf,
    bound_id: Option<(u64, u64)>,
    cleaned: bool,
    // Dropped last so the sibling flock stays held until after socket unlink.
    _lock_file: File,
}

impl DaemonSocketGuard {
    pub async fn bind(socket_path: &Path) -> Result<Self, String> {
        // Managed children run in their own working directories. Bind the same
        // absolute path we pass to them, including for foreground --socket.
        let absolute = absolute_socket_path(socket_path)?;
        let socket_path = absolute.as_path();
        if let Some(parent) = socket_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                format!("Failed creating socket directory {}: {e}", parent.display())
            })?;
        }
        let lock_path = socket_lock_path(socket_path);
        let lock_file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .map_err(|e| format!("Failed opening daemon lock {}: {e}", lock_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&lock_path, std::fs::Permissions::from_mode(0o600));
        }
        match lock_file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(format!(
                    "Cant daemon is already running on {} (lock held: {})",
                    socket_path.display(),
                    lock_path.display()
                ));
            }
            Err(TryLockError::Error(e)) => {
                return Err(format!("Failed locking {}: {e}", lock_path.display()));
            }
        }

        // Also probe the socket path itself in case an older cantd (without
        // `<socket>.lock`) is already listening on it.
        if let Some(id) = socket_id(socket_path)? {
            match UnixStream::connect(socket_path).await {
                Ok(_) => {
                    return Err(format!(
                        "Cant daemon is already listening on {}",
                        socket_path.display()
                    ));
                }
                Err(e)
                    if e.kind() == ErrorKind::ConnectionRefused
                        && socket_id(socket_path)? == Some(id) =>
                {
                    std::fs::remove_file(socket_path)
                        .map_err(|e| format!("Removing stale socket: {e}"))?;
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(format!("Cannot probe {}: {e}", socket_path.display())),
            }
        }

        let listener = UnixListener::bind(socket_path)
            .map_err(|e| format!("Failed binding {}: {e}", socket_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))
                .map_err(|e| format!("Cannot restrict daemon socket permissions: {e}"))?;
        }

        let bound_id = socket_id(socket_path)?;
        Ok(Self {
            listener: Some(listener),
            socket_path: absolute,
            bound_id,
            cleaned: false,
            _lock_file: lock_file,
        })
    }

    pub(crate) fn configure_workers(
        &self,
        sessions: &crate::sessions::SessionManager,
    ) -> Result<(), String> {
        sessions
            .daemon_socket
            .set(self.socket_path.clone())
            .map_err(|_| "Session manager already assigned a daemon socket".into())
    }

    fn listener(&self) -> &UnixListener {
        self.listener
            .as_ref()
            .expect("DaemonSocketGuard listener is live until cleanup")
    }

    pub fn cleanup(mut self) -> Result<(), String> {
        self.listener.take();
        self.cleaned = true;
        if socket_id(&self.socket_path)? == self.bound_id {
            std::fs::remove_file(&self.socket_path)
                .map_err(|e| format!("Removing daemon socket: {e}"))?;
        }
        Ok(())
    }
}

impl Drop for DaemonSocketGuard {
    fn drop(&mut self) {
        self.listener.take();
        if !self.cleaned {
            if let Ok(current) = socket_id(&self.socket_path) {
                if current == self.bound_id {
                    let _ = std::fs::remove_file(&self.socket_path);
                }
            }
            self.cleaned = true;
        }
    }
}

/// How a `cant daemon` process should exit after clean teardown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DaemonExit {
    Shutdown,
    /// Under systemd (`NOTIFY_SOCKET`), exit with `RESTART_EXIT_CODE` (75) so
    /// `RestartForceExitStatus=75` starts the replacement binary cleanly in
    /// `cant.service`'s own cgroup.
    RestartViaSupervisor,
}

pub async fn run_daemon(socket_path: &Path, manager: Arc<ReplManager>) -> Result<(), String> {
    run_daemon_with(socket_path, move || Ok(manager)).await
}

pub async fn run_daemon_with<F>(socket_path: &Path, make_manager: F) -> Result<(), String>
where
    F: FnOnce() -> Result<Arc<ReplManager>, String>,
{
    let _ = run_daemon_supervised(socket_path, make_manager).await?;
    Ok(())
}

pub async fn run_daemon_supervised<F>(
    socket_path: &Path,
    make_manager: F,
) -> Result<DaemonExit, String>
where
    F: FnOnce() -> Result<Arc<ReplManager>, String>,
{
    let guard = DaemonSocketGuard::bind(socket_path).await?;
    let manager = make_manager()?;
    let notifier = Arc::new(crate::systemd::Notifier::from_env());
    run_with_relaunch_notifier(guard, manager, notifier, launch_replacement).await
}

pub async fn run_daemon_with_guard(
    guard: DaemonSocketGuard,
    manager: Arc<ReplManager>,
) -> Result<(), String> {
    let _ = run_with_relaunch(guard, manager, launch_replacement).await?;
    Ok(())
}

pub(crate) async fn run_with_relaunch<F: std::future::Future<Output = Result<(), String>>>(
    guard: DaemonSocketGuard,
    manager: Arc<ReplManager>,
    relaunch: impl FnMut(PathBuf, std::process::Command) -> F,
) -> Result<DaemonExit, String> {
    let notifier = Arc::new(crate::systemd::Notifier::disabled());
    run_with_relaunch_notifier(guard, manager, notifier, relaunch).await
}

async fn run_with_relaunch_notifier<F: std::future::Future<Output = Result<(), String>>>(
    mut guard: DaemonSocketGuard,
    mut manager: Arc<ReplManager>,
    notifier: Arc<crate::systemd::Notifier>,
    mut relaunch: impl FnMut(PathBuf, std::process::Command) -> F,
) -> Result<DaemonExit, String> {
    let socket = guard.socket_path.clone();
    loop {
        let shutdown = CancellationToken::new();
        let restart =
            serve_epoch(&guard, &manager, Arc::clone(&notifier), shutdown.clone()).await?;
        if restart {
            notifier.notify_stopping("Draining complete; restarting");
        } else {
            notifier.notify_stopping("Shutting down");
        }
        // Under systemd supervision, hand restart directly to the supervisor via
        // RESTART_EXIT_CODE after clean teardown rather than spawning a child.
        if restart && notifier.is_supervised() {
            shutdown.cancel();
            manager.shutdown().await;
            guard.cleanup()?;
            return Ok(DaemonExit::RestartViaSupervisor);
        }
        // Preflight again after draining: the install may have changed. Capture
        // the active DB directory before the detached child switches to `/`.
        let command =
            restart.then(|| daemon_command(&socket, Launch::Relaunch(manager.store().data_dir())));
        shutdown.cancel();
        manager.shutdown().await;
        let Some(command) = command else {
            guard.cleanup()?;
            return Ok(DaemonExit::Shutdown);
        };
        match command {
            Err(e) => eprintln!("[cantd] restart preflight failed: {e}; restoring service"),
            Ok(command) => {
                guard.cleanup()?;
                match relaunch(socket.clone(), command).await {
                    Ok(()) => return Ok(DaemonExit::Shutdown),
                    Err(e) => eprintln!("[cantd] restart failed: {e}; restoring service"),
                }
                let Some(reclaimed) = reclaim_socket(&socket).await? else {
                    return Ok(DaemonExit::Shutdown);
                };
                guard = reclaimed;
            }
        }
        manager = manager.reopen()?;
    }
}

const EPHEMERAL_GC_INTERVAL: Duration = Duration::from_secs(15 * 60);

pub(crate) fn spawn_ephemeral_gc(
    sessions: Arc<crate::sessions::SessionManager>,
    interval: Duration,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await; // consume immediate 0s tick
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = tick.tick() => {
                    let sess = Arc::clone(&sessions);
                    let _ = tokio::task::spawn_blocking(move || {
                        sess.prune_expired_ephemeral_channels_now(false)
                    })
                    .await;
                }
            }
        }
    })
}

fn spawn_systemd_watchdog(
    socket: PathBuf,
    store: Arc<crate::store::StateStore>,
    notifier: Arc<crate::systemd::Notifier>,
    interval: Duration,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    let probe_timeout = (interval / 2).clamp(Duration::from_millis(200), Duration::from_secs(5));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await; // consume immediate 0s tick
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                _ = tick.tick() => {
                    // Probe real Tokio + SQLite actor + Unix accept-loop liveness.
                    let store_ok = tokio::time::timeout(probe_timeout, store.health_ping())
                        .await
                        .unwrap_or(false);
                    let self_pid = std::process::id();
                    let sock_ok = if store_ok {
                        matches!(
                            tokio::time::timeout(
                                probe_timeout,
                                send_daemon_request_if_running(&socket, &DaemonRequest::Ping),
                            )
                            .await,
                            Ok(Ok(Some(DaemonResponse::Pong { pid, .. }))) if pid == self_pid
                        )
                    } else {
                        false
                    };
                    if store_ok && sock_ok {
                        notifier.notify_watchdog();
                    } else {
                        eprintln!(
                            "[cantd] watchdog liveness probe failed (store_ok={store_ok}, sock_ok={sock_ok}); skipping WATCHDOG=1"
                        );
                    }
                }
            }
        }
    })
}

async fn serve_epoch(
    guard: &DaemonSocketGuard,
    manager: &Arc<ReplManager>,
    notifier: Arc<crate::systemd::Notifier>,
    shutdown: CancellationToken,
) -> Result<bool, String> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|e| e.to_string())?;
    let mut terminate = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    // Recovery can launch workers before the first incoming request.
    guard.configure_workers(manager.sessions())?;
    manager
        .sessions()
        .pool()
        .boot(manager, &manager.pool_config)
        .await
        .map_err(|e| e.to_string())?;
    // Boot sweep for expired idle ephemeral channels before starting boot recovery.
    if manager.sessions().has_expired_ephemeral_channels_now() {
        let boot_sessions = Arc::clone(manager.sessions());
        let _ = tokio::task::spawn_blocking(move || {
            boot_sessions.prune_expired_ephemeral_channels_now(false)
        })
        .await;
    }
    manager.sessions().start_boot_recovery(shutdown.clone());
    spawn_ephemeral_gc(
        Arc::clone(manager.sessions()),
        EPHEMERAL_GC_INTERVAL,
        shutdown.clone(),
    );
    let _idle_reaper = manager.spawn_idle_reaper(shutdown.clone());
    // Background periodic GC + WAL checkpointing (delayed initial pass so startup stays instant).
    if manager.store().is_persistent() {
        let gc_store = Arc::clone(manager.store());
        let gc_sessions = Arc::clone(manager.sessions());
        let gc_stop = shutdown.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(6 * 60 * 60));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await; // consume immediate 0s tick
            tokio::select! {
                _ = gc_stop.cancelled() => return,
                _ = tokio::time::sleep(Duration::from_secs(300)) => {}
            }
            loop {
                let st = Arc::clone(&gc_store);
                let sess = Arc::clone(&gc_sessions);
                let _ = tokio::task::spawn_blocking(move || {
                    let _ = sess.prune_expired_ephemeral_channels_now(false);
                    st.run_gc_without_ephemeral(false, false)
                })
                .await;
                tokio::select! {
                    _ = gc_stop.cancelled() => break,
                    _ = tick.tick() => {}
                }
            }
        });
    }
    let watchdog = notifier.watchdog_interval().map(|interval| {
        spawn_systemd_watchdog(
            guard.socket_path.clone(),
            Arc::clone(manager.store()),
            Arc::clone(&notifier),
            interval,
            shutdown.clone(),
        )
    });
    notifier.notify_ready();
    let stopping = manager.sessions().wait_stopping();
    tokio::pin!(stopping);
    let restart = loop {
        tokio::select! {
            biased;
            restart = &mut stopping => break restart,
            _ = interrupt.recv() => manager.sessions().shutdown_signal(),
            _ = terminate.recv() => manager.sessions().shutdown_signal(),
            accept_res = guard.listener().accept() => {
                match accept_res {
                    Ok((stream, _)) => {
                        let mgr = Arc::clone(manager);
                        let shutdown = shutdown.clone();
                        let client_notifier = Arc::clone(&notifier);
                        tokio::spawn(async move {
                            handle_client_with_notifier(stream, mgr, client_notifier, shutdown).await;
                        });
                    }
                    Err(e) => {
                        eprintln!("[cantd] accept error: {e}");
                    }
                }
            }
        }
    };
    // Stop watchdog before reporting STOPPING=1 or unlinking the socket.
    shutdown.cancel();
    if let Some(watchdog) = watchdog {
        watchdog.abort();
        let _ = watchdog.await;
    }

    Ok(restart)
}

fn field_present<'de, D: serde::Deserializer<'de>>(de: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(de).map(|_| true)
}

// DaemonRequest requires the right selector for each scoped variant, but ignores
// unrelated fields for compatibility. Scan just the REPL envelope for extras:
// aliases make any two selectors a duplicate, even with escaped keys or nulls.
fn valid_repl_selector(line: &str, target: ReplTarget<'_>) -> bool {
    #[derive(Deserialize)]
    struct Envelope {
        #[serde(
            default,
            rename = "launch",
            alias = "route",
            alias = "workspace_id",
            deserialize_with = "field_present"
        )]
        selected: bool,
    }

    serde_json::from_str::<Envelope>(line)
        .is_ok_and(|fields| fields.selected != matches!(target, ReplTarget::Plain))
}

#[allow(dead_code)]
pub(crate) async fn handle_client(
    stream: UnixStream,
    manager: Arc<ReplManager>,
    shutdown: CancellationToken,
) {
    handle_client_with_notifier(
        stream,
        manager,
        Arc::new(crate::systemd::Notifier::disabled()),
        shutdown,
    )
    .await;
}

async fn handle_client_with_notifier(
    stream: UnixStream,
    manager: Arc<ReplManager>,
    notifier: Arc<crate::systemd::Notifier>,
    shutdown: CancellationToken,
) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();

    loop {
        line.clear();
        let read = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            read = reader.read_line(&mut line) => read,
        };
        let n = match read {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
        if n > DEFAULT_MAX_PROTOCOL_BYTES {
            let _ = write_response(
                &mut write_half,
                &mut DaemonResponse::Error {
                    message: "Request frame exceeds byte limit.".into(),
                },
            )
            .await;
            break;
        }
        let req: DaemonRequest = match serde_json::from_str(line.trim_end()) {
            Ok(r) => r,
            Err(e) => {
                let _ = write_response(
                    &mut write_half,
                    &mut DaemonResponse::Error {
                        message: format!("Invalid request: {e}"),
                    },
                )
                .await;
                continue;
            }
        };

        // Long-lived streaming modes take over the connection.
        match req {
            DaemonRequest::Subscribe {
                session_id,
                include_channels,
                include_channel_updates,
                include_workspace_pool,
                include_output,
            } => {
                run_subscription(
                    SubscriptionFilter {
                        session_id,
                        include_channels,
                        include_channel_updates,
                        include_workspace_pool,
                        include_output,
                    },
                    reader,
                    write_half,
                    manager,
                    shutdown,
                )
                .await;
                return;
            }
            DaemonRequest::AttachAdapter { .. } | DaemonRequest::AttachManagedV1 { .. } => {
                if run_adapter_connection(
                    req,
                    line.as_bytes(),
                    reader,
                    &mut write_half,
                    &manager,
                    &shutdown,
                )
                .await
                .is_err()
                {
                    // Detach before reporting a protocol fault, even if the peer stopped reading.
                    let _ = tokio::time::timeout(
                        Duration::from_millis(250),
                        write_response(
                            &mut write_half,
                            &mut DaemonResponse::Error {
                                message: "Adapter attachment or message rejected.".into(),
                            },
                        ),
                    )
                    .await;
                }
                return;
            }
            _ => {}
        }

        // Borrow the variant-specific field before moving the common fields in the shared arm.
        let keep_key = match &req {
            DaemonRequest::ChannelResetKeeping { keep_key, .. } => Some(keep_key.clone()),
            _ => None,
        };
        let compute_data = match req {
            DaemonRequest::RoomComputeData { ref data, .. } => Some(data.as_str()),
            _ => None,
        };
        let expectation = match req {
            DaemonRequest::RoomEnvCompareAndSet { expected_rev, .. } => {
                expected_rev.map_or(CasExpectation::Absent, CasExpectation::Rev)
            }
            _ => CasExpectation::Any,
        };
        let target = match req {
            DaemonRequest::ReplAttached {
                ref workspace_id, ..
            } => ReplTarget::Attached(workspace_id),
            DaemonRequest::ReplRoomV1 { ref route, .. } => ReplTarget::Room(route),
            DaemonRequest::ReplManagedV1 { ref launch, .. } => ReplTarget::Managed(launch),
            _ => ReplTarget::Plain,
        };
        let pooled_start = matches!(&req, DaemonRequest::SessionStartPooled { .. });
        let _response_guard = matches!(
            &req,
            DaemonRequest::RequestDaemonRestart { .. }
                | DaemonRequest::SessionReplUpgradeApply { .. }
                | DaemonRequest::SetGuestLanguage { restart: true, .. }
        )
        .then(|| manager.sessions().response_guard());
        // Keep an idle restart's ticket through reply delivery, not just evaluation.
        let repl_response;
        let mut ack = None;
        let mut reply_socket = None;
        let mut resp = match req {
            DaemonRequest::Ping => DaemonResponse::Pong {
                version: env!("CARGO_PKG_VERSION").to_string(),
                pid: std::process::id(),
                languages: vec![manager.language().identity().id.into()],
                drivers: manager.jobs().drivers.ids(),
                supervised: notifier.is_supervised(),
            },
            DaemonRequest::CheckManagedLaunchV1 {
                driver,
                session_id,
                cwd,
                launch,
            } => {
                if matches!(driver.as_str(), "agy" | "codex")
                    && manager
                        .sessions()
                        .managed_launch_language(&session_id, &cwd, &driver, &launch)
                        .is_ok_and(|language| language.integration().managed == Managed::MixedOnly)
                {
                    DaemonResponse::Ok
                } else {
                    DaemonResponse::Error {
                        message: "Stale managed REPL launch".into(),
                    }
                }
            }
            DaemonRequest::CheckAgyLaunchV1 {
                session_id,
                cwd,
                launch,
            } => {
                match manager
                    .sessions()
                    .check_agy_launch(&session_id, &cwd, &launch)
                {
                    Ok(()) => DaemonResponse::Ok,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::Status => {
                let workspaces = manager.list_workspaces().await;
                let auto_rotate_percent = manager.sessions().global_auto_rotate_percent();
                let st = Arc::clone(manager.store());
                match tokio::task::spawn_blocking(move || st.restart_totals(None)).await {
                    Ok(Ok(repl_restarts)) => DaemonResponse::Status {
                        status: cant_protocol::daemon::DaemonStatusSnapshot {
                            version: env!("CARGO_PKG_VERSION").to_string(),
                            pid: std::process::id(),
                            workspaces,
                            repl_restarts,
                            auto_rotate_percent,
                        },
                    },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("status task failed: {e}"),
                    },
                }
            }
            DaemonRequest::Repl { key, request }
            | DaemonRequest::ReplRoomV1 { key, request, .. }
            | DaemonRequest::ReplManagedV1 { key, request, .. }
            | DaemonRequest::ReplAttached { key, request, .. } => 'repl: {
                if !valid_repl_selector(&line, target) {
                    break 'repl DaemonResponse::Error {
                        message: "Conflicting REPL selectors.".into(),
                    };
                }

                repl_response = Arc::new(std::sync::OnceLock::new());
                let is_eval = matches!(request, cant_protocol::daemon::ReplRequest::Eval { .. });
                let run = manager.run_target(key, request, target, |admission, call| {
                    let (tool_name, summary, code, lang) =
                        describe_repl_request(call.request, call.language);
                    manager.sessions().begin_managed_repl(
                        admission,
                        format!("repl-{}", uuid::Uuid::new_v4().simple()),
                        tool_name,
                        summary,
                        code,
                        lang,
                    )
                });
                let result = tokio::select! {
                    _ = shutdown.cancelled() => return,
                    result = crate::sessions::REPL_RESPONSE.scope(repl_response.clone(), run) => result,
                };
                match result {
                    Ok((reply, receipt)) => {
                        if let Some(receipt) = receipt {
                            let output =
                                truncate_repl_event_output(&reply.text, ACTIVITY_OUTPUT_BYTES);
                            let display = activity_display(receipt.pin_language, is_eval, &reply);
                            // A stale receipt loses the managed completion and preview,
                            // not the original caller's response.
                            manager
                                .sessions()
                                .complete_managed_repl(receipt, is_eval, &reply, output, display);
                        }
                        DaemonResponse::Repl(reply)
                    }
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ListWorkspaces => DaemonResponse::Workspaces {
                workspaces: manager.list_workspaces().await,
            },
            DaemonRequest::ToolInfo {
                language,
                disabled_namespaces,
                session_id,
            } => match manager
                .tool_info(&language, &disabled_namespaces, session_id.as_deref())
                .await
            {
                Ok((description, input_schema)) => DaemonResponse::ToolInfo {
                    name: "repl".into(),
                    description,
                    input_schema,
                },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ListJobs { session_id } => DaemonResponse::Jobs {
                jobs: manager.jobs().list_all_jobs(
                    session_id
                        .as_deref()
                        .map(|s| manager.sessions().job_owner(s))
                        .as_deref(),
                ),
            },
            DaemonRequest::JobTail {
                id,
                max_bytes,
                session_id,
            } => match manager.jobs().read_tail(
                &id,
                max_bytes,
                session_id
                    .as_deref()
                    .map(|s| manager.sessions().job_owner(s))
                    .as_deref(),
            ) {
                Ok(tail) => DaemonResponse::JobTail {
                    id,
                    kind: tail.summary.kind.clone(),
                    status: tail.summary.status.clone(),
                    output: tail.output,
                    summary: Some(tail.summary),
                },
                Err(err) => DaemonResponse::Error {
                    message: err.to_string(),
                },
            },
            DaemonRequest::StartScriptJob {
                session_id,
                cwd,
                script,
                args,
                env,
                notify,
            } => match NotifyMode::parse(Some(&notify)) {
                Ok(mode) => {
                    let cwd_path = PathBuf::from(&cwd);
                    manager.comms().touch_peer(
                        &session_id,
                        &cwd_path,
                        crate::comms::infer_harness(&session_id),
                    );
                    match crate::jobs::background::start_script_job(
                        manager.sessions(),
                        manager.jobs(),
                        session_id,
                        cwd_path,
                        script,
                        args,
                        env,
                        mode,
                    )
                    .await
                    {
                        Ok((job, pid)) => DaemonResponse::ScriptJobStarted { job, pid },
                        Err(err) => DaemonResponse::Error {
                            message: err.to_string(),
                        },
                    }
                }
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::CancelJob { id, session_id } => {
                match manager.jobs().cancel_any_job(
                    &id,
                    session_id
                        .as_deref()
                        .map(|s| manager.sessions().job_owner(s))
                        .as_deref(),
                ) {
                    Ok(()) => DaemonResponse::Ok,
                    Err(err) => DaemonResponse::Error {
                        message: err.to_string(),
                    },
                }
            }
            DaemonRequest::DismissNotice { session_id, job_id } => {
                manager
                    .jobs()
                    .dismiss_notice(&manager.sessions().job_owner(&session_id), &job_id);
                DaemonResponse::Ok
            }
            DaemonRequest::DrainNotices {
                session_id,
                include_passive,
                cwd,
                harness,
            } => {
                let cwd_path = Path::new(cwd.as_deref().unwrap_or(""));
                let kind = harness.unwrap_or_else(|| crate::comms::infer_harness(&session_id));
                manager.comms().touch_peer(&session_id, cwd_path, kind);
                DaemonResponse::Notices {
                    notices: manager
                        .jobs()
                        .drain_notices(&manager.sessions().job_owner(&session_id), include_passive),
                    channel_messages: manager.comms().drain_notices(&session_id),
                }
            }
            DaemonRequest::ListPeers { include_stale } => DaemonResponse::Peers {
                peers: manager.comms().list_peers(None, None, include_stale),
            },
            DaemonRequest::ListChannels {
                session_id,
                include_closed,
            } => DaemonResponse::Channels {
                channels: manager
                    .comms()
                    .list_channels(session_id.as_deref(), include_closed),
            },
            // Trusted local control socket only. Never expose as a REPL capability.
            DaemonRequest::Conversation {
                session_id,
                handle,
                request,
            } => match manager.comms().history_page(&session_id, &handle, request) {
                Ok(response) => DaemonResponse::Conversation { response },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelRead {
                channel,
                session_id,
                limit,
            } => match manager
                .comms()
                .peek_channel(session_id.as_deref(), &channel, limit)
            {
                Ok((summary, messages)) => DaemonResponse::ChannelMessages {
                    channel: summary,
                    messages,
                },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelForget {
                channel_id,
                member_id,
            } => match manager
                .comms()
                .forget_channel_member(&channel_id, &member_id)
            {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelSend {
                target,
                body,
                session_id,
                handle,
                cwd,
                reply_capabilities,
            } => {
                let sid = session_id.unwrap_or_else(|| "cli".into());
                let cwd_path = Path::new(cwd.as_deref().unwrap_or(""));
                let sent = manager.sessions().publish(|recipients| {
                    let send = || {
                        manager.comms().send_to_target_with(
                            &sid,
                            cwd_path,
                            handle.as_deref(),
                            &target,
                            body,
                            recipients,
                        )
                    };
                    if !reply_capabilities.is_empty() {
                        manager
                            .sessions()
                            .reply_routes
                            .send(reply_capabilities, send)
                            .map(|(result, socket)| {
                                reply_socket = Some(socket);
                                result
                            })
                    } else {
                        send()
                    }
                });
                match sent {
                    Ok(res) => DaemonResponse::ChannelSent {
                        channel_id: res.channel_id,
                        message: res.message,
                        deliveries: res.deliveries,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ChannelOpenPrivate {
                session_id,
                handle,
                cwd,
                name,
                prompts,
                group,
                workspaces,
                ephemeral,
            } => match manager.comms().create_private_room(
                &session_id,
                &handle,
                Path::new(&cwd),
                crate::comms::PrivateRoomOpts {
                    name,
                    prompts,
                    group,
                    workspaces,
                    topic: None,
                    ephemeral,
                },
            ) {
                Ok(channel) => DaemonResponse::ChannelOpened {
                    channel,
                    message: None,
                    deliveries: Vec::new(),
                },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelOpen {
                group,
                name,
                topic,
                workspaces,
                prompts,
                message,
                session_id,
                handle,
                cwd,
                ephemeral,
            } => {
                let sid = session_id.unwrap_or_else(|| "cli".into());
                let cwd_path = Path::new(cwd.as_deref().unwrap_or(""));
                let posting = message.is_some();
                let open = |recipients: crate::sessions::Recipients<'_>| {
                    manager.comms().open_channel_with_mode(
                        &sid,
                        cwd_path,
                        crate::comms::OpenChannelOpts {
                            to: None,
                            group,
                            name,
                            members: Vec::new(),
                            topic,
                            workspaces,
                            prompts,
                            message,
                            ephemeral,
                        },
                        crate::comms::OpenMode::Join,
                        handle.as_deref(),
                        recipients,
                    )
                };
                match if posting {
                    manager.sessions().publish(open)
                } else {
                    open(Default::default())
                } {
                    Ok(res) => DaemonResponse::ChannelOpened {
                        channel: res.channel,
                        message: res.message,
                        deliveries: res.deliveries,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ChannelSetPrompts {
                channel,
                prompts,
                session_id,
            } => match manager
                .comms()
                .set_channel_prompts(session_id.as_deref(), &channel, prompts)
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelAddWorkspace {
                channel,
                path,
                label,
                session_id,
            } => match manager
                .comms()
                .add_workspace(session_id.as_deref(), &channel, &path, label)
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelRemoveWorkspace {
                channel,
                path,
                session_id,
            } => match manager
                .comms()
                .remove_workspace(session_id.as_deref(), &channel, &path)
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelSetWorkspaces {
                channel_id,
                session_id,
                workspaces,
                expected_workspaces_rev,
            } => match manager.comms().set_workspaces(
                session_id.as_deref(),
                &channel_id,
                workspaces,
                expected_workspaces_rev,
            ) {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            // Trusted local control socket only. Never expose as a REPL/MCP capability.
            DaemonRequest::SessionReplUpgradePreview {
                channel_id,
                session_id,
            } => {
                let plan = manager.upgrade_preview(&channel_id, &session_id).await;
                DaemonResponse::SessionReplUpgradePlan {
                    channel_id,
                    session_id,
                    plan,
                }
            }
            DaemonRequest::SessionReplUpgradeApply {
                channel_id,
                session_id,
                action,
                revision,
            } => {
                match manager
                    .upgrade_apply(&channel_id, &session_id, action, &revision)
                    .await
                {
                    Ok(summary) => DaemonResponse::SessionReplUpgraded {
                        channel_id,
                        session_id,
                        action,
                        summary,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ChannelBouncePreview { channel_id } => {
                match manager.sessions().bounce_preview(&channel_id) {
                    Ok((revision, agents)) => DaemonResponse::ChannelBouncePlan {
                        channel_id,
                        revision,
                        agents,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ChannelBounce {
                channel_id,
                revision,
                documents,
            } => match crate::sessions::skills::WorkbenchSkills::try_from(documents) {
                Ok(skills) => match manager
                    .sessions()
                    .bounce(&channel_id, &revision, skills)
                    .await
                {
                    Ok(agents) => DaemonResponse::ChannelBounced { channel_id, agents },
                    Err(message) => DaemonResponse::Error { message },
                },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id,
                documents,
            } => match crate::sessions::skills::WorkbenchSkills::try_from(documents)
                .and_then(|skills| manager.comms().set_workbench_skills(&channel_id, skills))
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelUpdate {
                channel,
                group,
                session_id,
                name,
                topic,
                visibility,
                pinned,
                hub,
                ephemeral,
            } => match manager
                .sessions()
                .update_channel(
                    session_id,
                    crate::comms::ChannelUpdate {
                        channel,
                        group,
                        name,
                        topic,
                        visibility,
                        pinned,
                        hub,
                        ephemeral,
                    },
                )
                .await
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelClose {
                channel,
                summary,
                session_id,
            } => match manager
                .comms()
                .close_channel_opt(session_id.as_deref(), &channel, summary)
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::Skills {
                session_id,
                request,
            } => match manager.sessions().manage_skills(&session_id, request) {
                Ok(crate::sessions::skills::SkillManageReply::Ok) => DaemonResponse::Ok,
                Ok(crate::sessions::skills::SkillManageReply::Catalog(entries)) => {
                    DaemonResponse::SkillCatalog { entries }
                }
                Ok(crate::sessions::skills::SkillManageReply::Document(doc)) => {
                    DaemonResponse::SkillDocument {
                        name: doc.name,
                        origin: doc.origin,
                        digest: doc.digest,
                        path: doc.path,
                        markdown: doc.markdown,
                        editable: doc.editable,
                    }
                }
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::SessionStart {
                driver,
                cwd,
                model,
                channel,
                handle,
                parent_session_id,
                system_prompt,
                role,
                workbench_skills,
            } => match manager
                .sessions()
                .start_session(crate::sessions::StartSessionOpts {
                    workbench_skills,
                    driver,
                    cwd,
                    model,
                    channel,
                    handle,
                    parent_session_id,
                    system_prompt,
                    role,
                })
                .await
            {
                Ok(session) => DaemonResponse::SessionStarted { session },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::SessionStartPooled {
                workspace,
                driver,
                cwd,
                model,
                channel,
                handle,
                parent_session_id,
                system_prompt,
                role,
                workbench_skills,
            } => match manager
                .sessions()
                .start_pooled(
                    crate::sessions::StartSessionOpts {
                        workbench_skills,
                        driver,
                        cwd,
                        model,
                        channel,
                        handle,
                        parent_session_id,
                        system_prompt,
                        role,
                    },
                    workspace,
                    crate::comms::SessionAdmission::LocalAdmin,
                )
                .await
            {
                Ok(session) => DaemonResponse::SessionStarted { session },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::WorkspacePool { request } => {
                use crate::capabilities::workspaces::{dispatch, Caller};
                use cant_protocol::pool::PoolReply;
                let sessions = manager.sessions();
                let reply = dispatch(sessions, manager.comms(), Caller::Admin, request)
                    .await
                    .unwrap_or_else(|failure| PoolReply::Failed {
                        code: failure.code,
                        message: failure.message(),
                    });
                DaemonResponse::WorkspacePool { reply }
            }
            DaemonRequest::SessionPrompt { session_id, prompt } => {
                match manager.sessions().prompt(&session_id, prompt).await {
                    Ok(()) => DaemonResponse::Ok,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionPermissionRespond {
                session_id,
                request_id,
                option_id,
            } => match manager
                .sessions()
                .respond_permission(&session_id, &request_id, option_id)
            {
                Ok(()) => DaemonResponse::Ok,
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::SessionCancel { session_id } => {
                match manager.sessions().cancel_turn(&session_id) {
                    Ok(()) => DaemonResponse::Ok,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionRename { session_id, handle } => {
                match manager.sessions().rename_session(&session_id, &handle) {
                    Ok(session) => DaemonResponse::SessionRenamed { session },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionSetModel {
                session_id,
                driver,
                model,
                force,
            } => {
                match manager
                    .sessions()
                    .set_runtime_with_options(&session_id, driver.as_deref(), &model, force)
                    .await
                {
                    Ok((session, mode)) => DaemonResponse::SessionModelSet { session, mode },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionReset { session_id } => {
                let sessions = Arc::clone(manager.sessions());
                match tokio::task::spawn_blocking(move || sessions.reset_session(&session_id)).await
                {
                    Ok(Ok(session)) => DaemonResponse::SessionReset { session },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("Session reset interrupted: {e}"),
                    },
                }
            }
            DaemonRequest::ModelsList { refresh } => {
                let models = manager.sessions().list_models(refresh).await;
                DaemonResponse::ModelsList { models }
            }
            DaemonRequest::SessionStop { session_id } => {
                match manager.sessions().stop_session_settled(&session_id).await {
                    Ok(()) => DaemonResponse::Ok,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionRemove { session_id } => {
                match manager.sessions().remove_session(&session_id) {
                    Ok(()) => DaemonResponse::Ok,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionResume {
                session_id,
                retry_interrupted,
            } => match manager
                .sessions()
                .wake_session(&session_id, retry_interrupted)
                .await
            {
                Ok(session) => DaemonResponse::SessionStarted { session },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ListSessions => {
                let (sessions, pending_permissions) = manager.sessions().list_sessions();
                DaemonResponse::Sessions {
                    sessions,
                    pending_permissions,
                }
            }
            DaemonRequest::SessionHistory { session_id } => {
                match manager.sessions().session_history(&session_id) {
                    Ok((session, turns)) => DaemonResponse::SessionHistoryResp { session, turns },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionActivities { session_id, limit } => {
                match manager
                    .sessions()
                    .session_activities(&session_id, limit.unwrap_or(100))
                {
                    Ok(activities) => DaemonResponse::SessionActivities {
                        session_id,
                        activities,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ListPreludes => match manager.sessions().preludes.snapshot() {
                Ok(preludes) => DaemonResponse::Preludes { preludes },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::MountPrelude {
                name,
                language,
                preview_kinds,
                source,
                exports,
            } => {
                let prelude = cant_protocol::runner::MountedPrelude {
                    name: name.clone(),
                    language,
                    preview_kinds,
                    source,
                    exports,
                    sha256: String::new(),
                };
                match manager
                    .sessions()
                    .mount_prelude(manager.language(), manager.catalog(), prelude)
                    .await
                {
                    Ok((sha256, updated)) => DaemonResponse::PreludeMounted {
                        name,
                        sha256,
                        updated,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::UnmountPrelude { name } => {
                match manager.sessions().unmount_prelude(name).await {
                    Ok(()) => DaemonResponse::Ok,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::SessionPreviews {
                session_id,
                channel_id,
            } => match manager
                .sessions()
                .session_previews(&session_id, &channel_id)
            {
                Ok(entries) => DaemonResponse::SessionPreviews {
                    channel_id,
                    entries,
                },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::RoomCompute {
                session_id,
                channel_id,
                key,
                revision,
                state,
            }
            | DaemonRequest::RoomComputeData {
                session_id,
                channel_id,
                key,
                revision,
                state,
                ..
            } => {
                let pin = RoomBindingRevision { key, revision };
                // Kea keeps its write half open until cancellation. EOF or shutdown
                // drops the runner and slot; nonempty lookahead stays buffered for
                // the next request and disables only the EOF arm of this select.
                let result = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return,
                    Ok([]) | Err(_) = reader.fill_buf() => return,
                    result = manager.sessions().room_compute(
                        manager.language(), &session_id, &channel_id, &pin, compute_data, state,
                    ) => result,
                };
                let RoomBindingRevision { key, revision } = pin;
                match result {
                    Ok((value, Some(data))) => DaemonResponse::RoomComputeData {
                        channel_id,
                        key,
                        revision,
                        value,
                        data,
                    },
                    Ok((value, None)) => DaemonResponse::RoomCompute {
                        channel_id,
                        key,
                        revision,
                        value,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::RoomDocument {
                session_id,
                channel_id,
                request,
            } => match manager
                .sessions()
                .room_document(
                    DocumentCaller::LocalKea(session_id),
                    channel_id.clone(),
                    request,
                )
                .await
            {
                Ok(reply) => DaemonResponse::RoomDocument { channel_id, reply },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelPin {
                channel,
                pinned,
                session_id,
            } => match manager
                .comms()
                .pin_channel(session_id.as_deref(), &channel, pinned)
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::ChannelDelete {
                session_id,
                channel_id,
                expected_name,
                archived_at,
            } => {
                let sessions = Arc::clone(manager.sessions());
                match tokio::task::spawn_blocking(move || {
                    sessions.delete_channel(
                        &session_id,
                        &channel_id,
                        &expected_name,
                        archived_at,
                    )?;
                    Ok::<_, String>(channel_id)
                })
                .await
                {
                    Ok(Ok(channel_id)) => DaemonResponse::ChannelDeleted { channel_id },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("Channel deletion interrupted: {e}"),
                    },
                }
            }
            DaemonRequest::ChannelDeleteEphemeral {
                session_id,
                channel_id,
            } => {
                let sessions = Arc::clone(manager.sessions());
                match tokio::task::spawn_blocking(move || {
                    sessions.delete_ephemeral_channel(&session_id, &channel_id)?;
                    Ok::<_, String>(channel_id)
                })
                .await
                {
                    Ok(Ok(channel_id)) => DaemonResponse::ChannelDeleted { channel_id },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("Ephemeral channel deletion interrupted: {e}"),
                    },
                }
            }
            DaemonRequest::ChannelReset {
                session_id,
                channel_id,
            }
            | DaemonRequest::ChannelResetKeeping {
                session_id,
                channel_id,
                ..
            } => {
                let sessions = Arc::clone(manager.sessions());
                match tokio::task::spawn_blocking(move || {
                    sessions.reset_channel(&session_id, &channel_id, keep_key.as_deref())
                })
                .await
                {
                    Ok(Ok((channel, pruned_session_ids, reset_sessions))) => {
                        DaemonResponse::ChannelReset {
                            channel,
                            pruned_session_ids,
                            reset_sessions,
                        }
                    }
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("Channel reset interrupted: {e}"),
                    },
                }
            }
            DaemonRequest::ChannelArchive {
                channel,
                archived,
                session_id,
            } => match manager
                .comms()
                .archive_channel(session_id.as_deref(), &channel, archived)
            {
                Ok(channel) => DaemonResponse::ChannelUpdatedResp { channel },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::SearchMessages { query, limit } => {
                let st = Arc::clone(manager.store());
                let lim = limit.unwrap_or(30);
                match tokio::task::spawn_blocking(move || st.search_messages(&query, lim)).await {
                    Ok(Ok(hits)) => DaemonResponse::SearchResults { hits },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("search task failed: {e}"),
                    },
                }
            }
            DaemonRequest::StorageStatus => {
                let st = Arc::clone(manager.store());
                match tokio::task::spawn_blocking(move || st.storage_stats()).await {
                    Ok(Ok(status)) => DaemonResponse::StorageStatus { status },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("storage status failed: {e}"),
                    },
                }
            }
            DaemonRequest::StorageGc { dry_run } => {
                let st = Arc::clone(manager.store());
                let sessions = Arc::clone(manager.sessions());
                match tokio::task::spawn_blocking(move || {
                    let pruned = sessions.prune_expired_ephemeral_channels_now(dry_run)?;
                    let mut report = st.run_gc_without_ephemeral(dry_run, true)?;
                    report.expired_ephemeral_rooms = pruned.len();
                    Ok::<_, String>(report)
                })
                .await
                {
                    Ok(Ok(report)) => DaemonResponse::StorageGc { report },
                    Ok(Err(message)) => DaemonResponse::Error { message },
                    Err(e) => DaemonResponse::Error {
                        message: format!("storage gc failed: {e}"),
                    },
                }
            }
            DaemonRequest::RoomEnvSnapshot {
                channel,
                session_id,
            } => match manager
                .comms()
                .room_env_snapshot(session_id.as_deref(), &channel)
            {
                Ok(snapshot) => DaemonResponse::RoomEnv { snapshot },
                Err(message) => DaemonResponse::Error { message },
            },
            DaemonRequest::RoomEnvSet {
                channel,
                name,
                value,
                doc,
                shared,
                session_id,
            }
            | DaemonRequest::RoomEnvCompareAndSet {
                channel,
                name,
                value,
                doc,
                shared,
                session_id,
                ..
            } => {
                let opts = crate::comms::env::RoomSetOpts {
                    name,
                    kind: cant_protocol::daemon::RoomBindingKind::Value { value },
                    doc,
                    shared,
                    expectation,
                };
                match manager
                    .comms()
                    .room_env_set_snapshot(session_id.as_deref(), &channel, opts)
                {
                    Ok(snapshot) => DaemonResponse::RoomEnv { snapshot },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::RequestDaemonRestart {
                session_id,
                reason,
                drain_timeout_secs,
            } => {
                match manager.sessions().request_restart(
                    &session_id,
                    reason.as_deref(),
                    drain_timeout_secs,
                ) {
                    Ok((already_scheduled, active_turns)) => DaemonResponse::RestartScheduled {
                        already_scheduled,
                        active_turns,
                    },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            // Local administration only; these are not registered agent capabilities.
            DaemonRequest::BackendSettings { channel_id } => {
                backend_settings(&manager, channel_id, None).await
            }
            DaemonRequest::SetBackend {
                channel_id,
                revision,
                change,
            } => backend_settings(&manager, channel_id, Some((revision, change))).await,
            DaemonRequest::SetGuestLanguage {
                session_id,
                language,
                restart,
                drain_timeout_secs,
            } => {
                match set_guest_language(
                    &manager,
                    session_id,
                    language,
                    restart,
                    drain_timeout_secs,
                )
                .await
                {
                    Ok(response) => response,
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::ClientSignal {
                session_id,
                target,
                kind,
                reason,
            } => {
                match manager.sessions().client_signal(
                    &session_id,
                    &target,
                    &kind,
                    reason.as_deref(),
                ) {
                    Ok(()) => DaemonResponse::ClientSignaled { target, kind },
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::Shutdown | DaemonRequest::DrainShutdown { .. } => {
                let (duration, restart, force) = match req {
                    DaemonRequest::DrainShutdown {
                        drain_ms,
                        restart,
                        force,
                    } => {
                        // Only hand restart off to the daemon exit path when supervised
                        // (exiting RESTART_EXIT_CODE=75 for systemd). Unsupervised CLI
                        // `cant restart` spawns the replacement itself with caller flags.
                        let sup = notifier.is_supervised();
                        (Some(drain_ms), restart && sup, force && sup)
                    }
                    _ => (None, false, false),
                };
                match manager
                    .sessions()
                    .request_shutdown_with_restart(duration, restart, force)
                {
                    Ok((mut response, token)) => {
                        if let DaemonResponse::Draining {
                            ref mut supervised, ..
                        } = response
                        {
                            *supervised = notifier.is_supervised();
                        }
                        ack = Some(token);
                        response
                    }
                    Err(message) => DaemonResponse::Error { message },
                }
            }
            DaemonRequest::UpdateCapabilities { .. }
            | DaemonRequest::UpdateManagedCapabilitiesV1 { .. }
            | DaemonRequest::AdapterResult { .. }
            | DaemonRequest::AdapterWorkerProgress { .. } => DaemonResponse::Error {
                message: "Adapter messages require an active AttachAdapter connection.".into(),
            },
            DaemonRequest::Subscribe { .. }
            | DaemonRequest::AttachAdapter { .. }
            | DaemonRequest::AttachManagedV1 { .. } => unreachable!(),
        };

        if let Some(token) = ack {
            let sent = tokio::time::timeout(
                Duration::from_millis(250),
                write_response(&mut write_half, &mut resp),
            )
            .await;
            drop(token);
            if matches!(sent, Ok(Ok(()))) && matches!(resp, DaemonResponse::Draining { .. }) {
                continue;
            }
            return;
        }
        let result = write_response(&mut write_half, &mut resp).await;
        if result.is_err() {
            match &resp {
                DaemonResponse::SessionStarted { session } if pooled_start => {
                    let _ = manager.sessions().stop_session(&session.id);
                }
                DaemonResponse::WorkspacePool {
                    reply: cant_protocol::pool::PoolReply::Granted { grant },
                } => {
                    if let Ok(pool) = manager.sessions().pool().manager() {
                        let _ = pool
                            .release(
                                grant.slot_id.clone(),
                                grant.lease_id.clone(),
                                crate::pool::WriterStatus::Quiescent,
                            )
                            .await;
                    }
                }
                _ => (),
            }
        }
        if let Some(socket) = reply_socket {
            if result.is_ok() {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => (),
                    _ = tokio::time::sleep(Duration::from_secs(300)) => (),
                    _ = serve_reply_socket(socket, reader, write_half) => (),
                }
            }
            return;
        }
        if result.is_err() {
            break;
        }
    }
}

async fn serve_reply_socket(
    mut socket: crate::sessions::reply_routes::Socket<'_>,
    mut reader: BufReader<tokio::net::unix::OwnedReadHalf>,
    mut writer: tokio::net::unix::OwnedWriteHalf,
) {
    // The first caller claims this socket. Its turn also cancels idle reads
    // between calls, so a completed turn doesn't hold a client slot open.
    let mut turn = CancellationToken::new();
    loop {
        let mut call = tokio::select! {
            biased;
            _ = turn.cancelled() => return,
            _ = reader.fill_buf() => return, // EOF or unsolicited input
            call = &mut socket.call => match call { Ok(call) => call, Err(_) => return },
        };
        turn = call.cancel;
        let result = tokio::select! {
            biased;
            _ = turn.cancelled() => return,
            _ = call.reply.closed() => return,
            _ = tokio::time::sleep(Duration::from_secs(20)) => return,
            result = reply_call(call.caller, call.tool, call.args, &mut reader, &mut writer) => result,
        };
        let Some(result) = result else { return };
        if !socket.complete(call.reply, result) {
            return;
        }
    }
}

async fn reply_call(
    caller: String,
    tool: String,
    args: serde_json::Value,
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut tokio::net::unix::OwnedWriteHalf,
) -> Option<crate::sessions::reply_routes::Reply> {
    use tokio::io::AsyncReadExt;
    let call_id = uuid::Uuid::new_v4().to_string();
    let mut request = DaemonResponse::InvokeCapability {
        caller_session_id: Some(caller),
        call_id: call_id.clone(),
        tool_name: tool,
        args,
    };
    write_response(writer, &mut request).await.ok()?;
    let mut line = String::new();
    reader.take(8192).read_line(&mut line).await.ok()?;
    if !line.ends_with('\n') {
        return None;
    }
    let DaemonRequest::AdapterResult {
        call_id: id,
        ok,
        value,
        error,
    } = serde_json::from_str(&line).ok()?
    else {
        return None;
    };
    if id != call_id {
        return None;
    }
    Some(if ok {
        Ok(value.unwrap_or_default())
    } else {
        Err(error.unwrap_or_else(|| "Client request failed".into()))
    })
}

struct SubscriptionFilter {
    session_id: Option<String>,
    include_channels: bool,
    include_channel_updates: bool,
    include_workspace_pool: bool,
    include_output: bool,
}

impl SubscriptionFilter {
    #[cfg(test)]
    fn all(session_id: Option<String>) -> Self {
        Self {
            session_id,
            include_channels: true,
            include_channel_updates: false,
            include_workspace_pool: false,
            include_output: true,
        }
    }
}

async fn run_subscription(
    filter: SubscriptionFilter,
    mut reader: BufReader<tokio::net::unix::OwnedReadHalf>,
    mut write_half: tokio::net::unix::OwnedWriteHalf,
    manager: Arc<ReplManager>,
    shutdown: CancellationToken,
) {
    let SubscriptionFilter {
        session_id: session_filter,
        include_channels,
        include_channel_updates,
        include_workspace_pool,
        include_output,
    } = filter;
    // Subscribe before acknowledging so events emitted right after Ok cannot be missed.
    let mut pool_rx = if include_workspace_pool && session_filter.is_none() {
        manager.sessions().pool().subscribe().ok()
    } else {
        None
    };
    // Revalidate the thread alias on each job event: a subscription can
    // outlive the managed driver's native handle.
    let job_filter = || {
        session_filter
            .as_deref()
            .map(|sid| manager.sessions().job_owner(sid))
    };
    let mut rx = manager.jobs().subscribe_split();
    let mut sessions_rx = manager.sessions().subscribe_events();
    let mut comms_rx = include_channels.then(|| manager.comms().subscribe_events());
    // Only the unscoped local workbench can receive deleted IDs: there is no
    // longer a channel against which to check scoped viewers' membership.
    let mut deletions = (include_channel_updates && session_filter.is_none())
        .then(|| manager.comms().subscribe_deletions());
    let mut channel_updates_rx =
        include_channel_updates.then(|| manager.comms().subscribe_channel_updates());
    let mut env_updates_rx =
        include_channel_updates.then(|| manager.comms().subscribe_env_updates());
    let _push_guard = if include_channels {
        session_filter
            .as_deref()
            .map(|sid| manager.comms().acquire_push(sid, None))
    } else {
        None
    };
    if write_response(&mut write_half, &mut DaemonResponse::Ok)
        .await
        .is_err()
    {
        return;
    }
    if let Some(rx) = &mut pool_rx {
        let snapshot = (**rx.borrow_and_update()).clone();
        if write_response(
            &mut write_half,
            &mut DaemonResponse::Event(cant_protocol::daemon::DaemonEvent::WorkspacePoolUpdated {
                snapshot,
            }),
        )
        .await
        .is_err()
        {
            return;
        }
    }
    if include_channels {
        if let Some(ref sid) = session_filter {
            for notice in manager.comms().drain_notices(sid) {
                let ev = cant_protocol::daemon::DaemonEvent::ChannelMessage { notice };
                if write_response(&mut write_half, &mut DaemonResponse::Event(ev))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        }
    }
    let mut dummy = String::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            read_res = reader.read_line(&mut dummy) => {
                if matches!(read_res, Ok(0) | Err(_)) {
                    break;
                }
                dummy.clear();
            }
            changed = async { pool_rx.as_mut().unwrap().changed().await }, if pool_rx.is_some() => {
                if changed.is_err() {
                    pool_rx = None;
                    continue;
                }
                let snapshot = (**pool_rx.as_mut().unwrap().borrow_and_update()).clone();
                let event = cant_protocol::daemon::DaemonEvent::WorkspacePoolUpdated { snapshot };
                if write_response(&mut write_half, &mut DaemonResponse::Event(event)).await.is_err() {
                    break;
                }
            }
            ev = rx.lifecycle.recv() => {
                match ev {
                    Ok((sid, event)) => {
                        if job_filter().as_deref().is_none_or(|f| f == sid)
                            && write_response(&mut write_half, &mut DaemonResponse::Event(event))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let jobs = manager.jobs().list_all_jobs(job_filter().as_deref());
                        for job in jobs {
                            let ev = cant_protocol::daemon::DaemonEvent::JobUpdated { job };
                            if write_response(&mut write_half, &mut DaemonResponse::Event(ev))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            ev = async { comms_rx.as_mut().unwrap().recv().await }, if comms_rx.is_some() => {
                match ev {
                    Ok((sid, event)) => {
                        let authorized = match &event {
                            DaemonEvent::ChannelMessage { notice } => manager.comms().can_access_channel(Some(&sid), &notice.channel_id),
                            DaemonEvent::RoomWatchTriggered { channel_id, .. } => manager.comms().can_access_channel(Some(&sid), channel_id),
                            _ => false,
                        };
                        if session_filter.as_deref() == Some(sid.as_str()) && authorized
                            && write_response(&mut write_half, &mut DaemonResponse::Event(event))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        if let Some(ref sid) = session_filter {
                            for notice in manager.comms().drain_notices(sid) {
                                let ev = cant_protocol::daemon::DaemonEvent::ChannelMessage { notice };
                                if write_response(&mut write_half, &mut DaemonResponse::Event(ev))
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            ev = async { deletions.as_mut().unwrap().recv().await }, if deletions.is_some() => {
                // Reconnect for a fresh snapshot if a slow client missed a deletion.
                let Ok(channel_id) = ev else { break };
                if write_response(&mut write_half, &mut DaemonResponse::ChannelDeleted { channel_id }).await.is_err() {
                    break;
                }
            }
            ev = async { channel_updates_rx.as_mut().unwrap().recv().await }, if channel_updates_rx.is_some() => {
                match ev {
                    Ok(update) => {
                        if let Some(ev) = manager
                            .comms()
                            .project_channel_update(session_filter.as_deref(), update)
                        {
                            if write_response(&mut write_half, &mut DaemonResponse::Event(ev))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        for channel in manager
                            .comms()
                            .list_channels(session_filter.as_deref(), false)
                        {
                            let ev = cant_protocol::daemon::DaemonEvent::ChannelUpdated {
                                channel,
                                last_message: None,
                            };
                            if write_response(&mut write_half, &mut DaemonResponse::Event(ev))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            ev = async { env_updates_rx.as_mut().unwrap().recv().await }, if env_updates_rx.is_some() => {
                match ev {
                    Ok((channel_id, event)) => {
                        if manager
                            .comms()
                            .can_access_channel(session_filter.as_deref(), &channel_id)
                            && write_response(&mut write_half, &mut DaemonResponse::Event(event))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            ev = sessions_rx.recv() => {
                match ev {
                    Ok((sid, event)) => {
                        if session_filter.as_deref().is_none_or(|f| f == sid)
                            && write_response(&mut write_half, &mut DaemonResponse::Event(event))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let (sessions, pending) = manager.sessions().list_sessions();
                        for session in sessions {
                            if session_filter.as_deref().is_none_or(|f| f == session.id)
                                && write_response(
                                    &mut write_half,
                                    &mut DaemonResponse::Event(
                                        cant_protocol::daemon::DaemonEvent::SessionUpdated { session },
                                    ),
                                )
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                        for request in pending {
                            if session_filter
                                .as_deref()
                                .is_none_or(|f| f == request.session_id)
                                && write_response(
                                    &mut write_half,
                                    &mut DaemonResponse::Event(
                                        cant_protocol::daemon::DaemonEvent::SessionPermissionRequested {
                                            request,
                                        },
                                    ),
                                )
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
            ev = rx.output.recv(), if include_output => {
                match ev {
                    Ok((sid, event)) => {
                        if job_filter().as_deref().is_none_or(|f| f == sid)
                            && write_response(&mut write_half, &mut DaemonResponse::Event(event))
                                .await
                                .is_err()
                        {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

// A launch belongs only on AttachManagedV1. In particular, a legacy attach
// must not silently discard a launch (even null) as an unknown field.
fn unstamped_adapter_frame(frame: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Envelope {
        #[serde(default, deserialize_with = "field_present")]
        launch: bool,
    }
    serde_json::from_slice::<Envelope>(frame).is_ok_and(|fields| !fields.launch)
}

struct AdapterConnection<'a> {
    manager: &'a ReplManager,
    session: Arc<crate::adapter::AdapterSession>,
    // None is legacy; zero precedes the first managed update.
    revision: Option<u64>,
}

impl Drop for AdapterConnection<'_> {
    fn drop(&mut self) {
        self.manager.adapters().detach(&self.session);
    }
}

impl<'a> AdapterConnection<'a> {
    fn attach(
        manager: &'a ReplManager,
        request: DaemonRequest,
        frame: &[u8],
        outbound: mpsc::Sender<DaemonResponse>,
    ) -> Option<(Self, DaemonResponse)> {
        if manager.language().identity().integration().exposure != Exposure::SessionId
            || !frame.ends_with(b"\n")
        {
            return None;
        }
        let (session, rejected_capabilities, revision, rotation_policy_v1) = match request {
            DaemonRequest::AttachAdapter {
                rotation_policy_v1,
                private_room_aware,
                adapter_id,
                session_id,
                scope,
                capabilities,
                worker_driver,
            } if unstamped_adapter_frame(frame) => {
                {
                    let sessions = manager.sessions();
                    sessions.check_legacy_adapter(&session_id).ok()?;
                    if sessions.janet_launches_enabled()
                        && worker_driver.as_deref().map(str::trim) == Some("pi")
                    {
                        return None;
                    }
                }
                let (session, rejected) = manager.adapters().attach(
                    adapter_id,
                    session_id,
                    scope,
                    private_room_aware,
                    worker_driver,
                    capabilities,
                    outbound,
                );
                let accepted = rotation_policy_v1
                    && rejected.is_empty()
                    && manager.adapters().claim_rotation_policy(&session);
                (session, rejected, None, accepted)
            }
            DaemonRequest::AttachManagedV1 {
                adapter_id,
                session_id,
                launch,
                private_room_aware,
                capabilities,
                scope: cant_protocol::daemon::AdapterScope::Session,
                worker_driver: None,
            } => {
                let attach = crate::adapter::ManagedAttach {
                    adapter_id,
                    session_id,
                    launch,
                    private_room_aware,
                    capabilities,
                };
                let session = manager
                    .adapters()
                    .attach_managed(manager.sessions(), attach, outbound)
                    .ok()?;
                (session, vec![], Some(0), false)
            }
            _ => return None,
        };
        let ack = DaemonResponse::AdapterAttached {
            rotation_policy_v1,
            adapter_id: session.adapter_id.clone(),
            rejected_capabilities,
        };
        Some((
            Self {
                manager,
                session,
                revision,
            },
            ack,
        ))
    }

    fn incoming(&mut self, frame: &[u8]) -> Result<Option<DaemonResponse>, ()> {
        let request = match serde_json::from_slice::<DaemonRequest>(frame) {
            Ok(req) if unstamped_adapter_frame(frame) => req,
            Err(_) if self.revision.is_none() => return Ok(None),
            _ => return Err(()),
        };
        match (self.revision, request) {
            (
                Some(last),
                DaemonRequest::UpdateManagedCapabilitiesV1 {
                    revision,
                    capabilities,
                },
            ) if revision > last && (last != 0 || revision == 1) => {
                self.session
                    .update_managed(self.manager.sessions(), capabilities)
                    .map_err(|_| ())?;
                self.revision = Some(revision);
                Ok(Some(DaemonResponse::ManagedCapabilitiesUpdated {
                    revision,
                }))
            }
            (None, DaemonRequest::UpdateCapabilities { capabilities }) => {
                let rejected = self.session.set_capabilities(capabilities);
                Ok((!rejected.is_empty()).then(|| {
                    let summary = rejected
                        .iter()
                        .map(|r| format!("{} ({:?}): {}", r.tool_name, r.api_path, r.reason))
                        .collect::<Vec<_>>()
                        .join("; ");
                    DaemonResponse::Error {
                        message: format!(
                            "Rejected {} external capability spec(s): {summary}",
                            rejected.len()
                        ),
                    }
                }))
            }
            (
                _,
                DaemonRequest::AdapterResult {
                    call_id,
                    ok,
                    value,
                    error,
                },
            ) => {
                self.session.resolve_result(&call_id, ok, value, error);
                Ok(None)
            }
            (None, DaemonRequest::AdapterWorkerProgress { call_id, chunk }) => {
                self.session.forward_progress(&call_id, chunk);
                Ok(None)
            }
            (_, DaemonRequest::UpdateManagedCapabilitiesV1 { .. }) | (Some(_), _) => Err(()),
            _ => Ok(None),
        }
    }
}

async fn run_adapter_connection(
    request: DaemonRequest,
    frame: &[u8],
    reader: BufReader<tokio::net::unix::OwnedReadHalf>,
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    manager: &ReplManager,
    shutdown: &CancellationToken,
) -> Result<(), ()> {
    use tokio::io::AsyncReadExt;

    let (tx, mut outbound) = mpsc::channel(64);
    let (mut connection, ack) = AdapterConnection::attach(manager, request, frame, tx).ok_or(())?;
    let closed = connection
        .session
        .managed_closed()
        .cloned()
        .unwrap_or_else(|| shutdown.clone());

    // ACKs precede the next read or queued invocation. All writes (including
    // the first ACK) must be interruptible without retrying a partial frame.
    let mut next = Some(ack);
    let limit = DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1;
    let mut reader = reader.take(limit);
    let mut line = Vec::new();
    loop {
        if let Some(mut response) = next.take() {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return Ok(()),
                _ = closed.cancelled() => return Ok(()),
                sent = write_response(writer, &mut response) => if sent.is_err() { return Ok(()); },
            }
        }
        // read_until retains partial bytes if outbound wins the race. Keep
        // the same byte budget and buffer until the whole NDJSON frame arrives.
        tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            _ = closed.cancelled() => return Ok(()),
            read = reader.read_until(b'\n', &mut line) => {
                if matches!(read, Err(_) | Ok(0)) || line.len() > DEFAULT_MAX_PROTOCOL_BYTES || !line.ends_with(b"\n") {
                    return Ok(());
                }
                next = connection.incoming(&line)?;
                line.clear();
                reader.set_limit(limit);
            }
            Some(response) = outbound.recv() => next = Some(response),
        }
    }
}

// Keep the optional annotation from crowding out the original reply. Only
// re-encode before any socket I/O; never retry a write or replay the request.
fn response_frame(resp: &mut DaemonResponse) -> Result<String, String> {
    let error = match encode_frame(resp, DEFAULT_MAX_PROTOCOL_BYTES) {
        Ok(frame) => return Ok(frame),
        Err(error) => error,
    };
    let stripped = match resp {
        DaemonResponse::Event(DaemonEvent::SessionActivity { display, .. }) => {
            display.take().is_some()
        }
        DaemonResponse::SessionActivities { activities, .. } => {
            let mut removed = false;
            for row in activities {
                removed |= row.display.take().is_some();
            }
            removed
        }
        DaemonResponse::Repl(reply) => reply
            .raw_value
            .as_mut()
            .filter(|raw| raw.get("kind").is_some_and(|kind| kind == "python"))
            .and_then(serde_json::Value::as_object_mut)
            .and_then(|raw| raw.remove("display"))
            .is_some(),
        _ => false,
    };
    if stripped {
        encode_frame(resp, DEFAULT_MAX_PROTOCOL_BYTES)
    } else {
        Err(error)
    }
}

async fn write_response(
    writer: &mut tokio::net::unix::OwnedWriteHalf,
    resp: &mut DaemonResponse,
) -> Result<(), String> {
    let frame = response_frame(resp)?;
    // Keep direct grant replies intact. Activity is redacted before persistence;
    // cover echoed credentials in other subscription streams (e.g. job output).
    let frame = if matches!(
        resp,
        DaemonResponse::Event(_) | DaemonResponse::Error { .. }
    ) {
        crate::pool::runtime::redact(frame)
    } else {
        frame
    };
    writer
        .write_all(frame.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    writer.flush().await.map_err(|e| e.to_string())
}

async fn exchange_on_stream(
    mut stream: UnixStream,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    exchange(&mut stream, request).await
}

/// Keep the verified socket for a subsequent operation, never reconnect by path.
pub(crate) async fn exchange(
    stream: &mut UnixStream,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    use tokio::io::AsyncReadExt;
    let frame = encode_frame(request, DEFAULT_MAX_PROTOCOL_BYTES)?;
    stream
        .write_all(frame.as_bytes())
        .await
        .map_err(|e| format!("Failed writing to cant daemon: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("Failed flushing to cant daemon: {e}"))?;

    let mut reader = BufReader::new(stream).take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .await
        .map_err(|e| format!("Failed reading from cant daemon: {e}"))?;
    if !line.ends_with('\n') {
        return Err("Incomplete or oversized cant daemon reply.".into());
    }
    serde_json::from_str(line.trim_end()).map_err(|e| format!("Malformed daemon response: {e}"))
}

/// Sends a request to an already-running daemon without spawning one (ideal for fast hooks).
pub async fn send_daemon_request_if_running(
    socket_path: &Path,
    request: &DaemonRequest,
) -> Result<Option<DaemonResponse>, String> {
    let Ok(stream) = UnixStream::connect(socket_path).await else {
        return Ok(None);
    };
    exchange_on_stream(stream, request).await.map(Some)
}

#[derive(Clone, Copy)]
pub enum StopMode {
    Immediate,
    Drain(Duration),
}

pub async fn shutdown_daemon(path: &Path) -> Result<(), String> {
    stop_daemon(path, StopMode::Immediate).await
}

fn drain_progress(
    remaining_ms: u64,
    total: usize,
    queued: usize,
    sessions: &[cant_protocol::daemon::DrainSession],
) -> String {
    use std::fmt::Write;
    let seconds = remaining_ms.div_ceil(1000);
    let mut progress =
        format!("Draining: {total} unfinished, {queued} queued, {seconds}s remaining");
    for session in sessions {
        let room = session.channel_id.as_deref().unwrap_or("-");
        let name = session
            .handle
            .as_ref()
            .map(|h| format!("@{h}"))
            .unwrap_or_else(|| session.session_id.clone());
        let turn = session
            .turn_seq
            .map(|n| format!(" turn {n}"))
            .unwrap_or_default();
        let _ = write!(
            progress,
            "\n  {room} {name}: {:?}{turn}, {} permission waits, {} queued",
            session.phase, session.pending_permissions, session.queued
        );
    }
    progress
}

/// Retry only against the original endpoint: older daemons could acknowledge
/// shutdown but wake a subscriber instead of the accept loop. Never signal a PID.
pub async fn stop_daemon(path: &Path, mode: StopMode) -> Result<(), String> {
    let _ = stop_daemon_inner(path, mode, false).await?;
    Ok(())
}

async fn stop_daemon_inner(path: &Path, mode: StopMode, restart: bool) -> Result<bool, String> {
    let id = socket_id(path)?;
    let mut supervised = false;
    let mut force_restart = false;
    if restart && matches!(mode, StopMode::Immediate) && id.is_some() {
        match tokio::time::timeout(
            Duration::from_secs(2),
            send_daemon_request_if_running(path, &DaemonRequest::Ping),
        )
        .await
        {
            Ok(Ok(Some(DaemonResponse::Pong {
                supervised: true, ..
            }))) => {
                supervised = true;
                force_restart = true;
            }
            Ok(Ok(Some(DaemonResponse::Pong { .. }))) | Ok(Ok(None)) => {}
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                return Err(format!(
                    "Failed checking daemon supervision before force restart on {}: {e}",
                    path.display()
                ));
            }
            Err(_) => {
                return Err(format!(
                    "Timed out checking daemon supervision before force restart on {}",
                    path.display()
                ));
            }
        }
    }
    let effective_mode = if force_restart {
        // Force-restarting a supervised daemon uses DrainShutdown(force=true, restart=true)
        // so it aborts any active drain and exits RESTART_EXIT_CODE (75) for systemd.
        StopMode::Drain(Duration::from_millis(1))
    } else {
        mode
    };
    let (request, wait) = match effective_mode {
        StopMode::Immediate => (DaemonRequest::Shutdown, Duration::ZERO),
        StopMode::Drain(wait) => (
            DaemonRequest::DrainShutdown {
                drain_ms: wait.as_millis() as u64,
                restart,
                force: force_restart,
            },
            wait,
        ),
    };
    let margin = Duration::from_secs(20);
    let mut deadline = tokio::time::Instant::now() + wait + margin;
    let mut previous = None;
    let mut accepted = false;
    let timed_out = || {
        format!(
            "Timed out waiting for daemon on {} to shut down",
            path.display()
        )
    };
    while id.is_some() && socket_id(path)? == id {
        let stream = match tokio::time::timeout_at(deadline, UnixStream::connect(path))
            .await
            .map_err(|_| timed_out())?
        {
            Ok(stream) => stream,
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => {
                break
            }
            Err(e) => return Err(format!("Cannot connect to {}: {e}", path.display())),
        };
        if socket_id(path)? != id {
            break;
        }
        // During teardown a listener can still exist but no longer accept.
        let result = tokio::time::timeout(
            Duration::from_millis(500),
            exchange_on_stream(stream, &request),
        )
        .await;
        match result {
            Ok(Ok(DaemonResponse::Ok)) if wait.is_zero() => accepted = true,
            Ok(Ok(DaemonResponse::Draining {
                remaining_ms,
                total,
                sessions,
                queued,
                supervised: s,
            })) if !wait.is_zero() => {
                supervised |= s;
                if !accepted {
                    // We may have joined an older, longer drain. Only the first
                    // reply sets our budget; polling never renews it.
                    let remaining = Duration::from_millis(remaining_ms.min(3_600_000));
                    deadline = tokio::time::Instant::now() + remaining + margin;
                    accepted = true;
                }
                let progress = drain_progress(remaining_ms, total, queued, &sessions);
                if previous.as_ref() != Some(&progress) {
                    eprintln!("{progress}");
                    previous = Some(progress);
                }
            }
            Err(_) => (),
            Ok(Err(_)) if socket_id(path)? != id => break,
            Ok(Err(_)) if accepted => (),
            Ok(_) if !wait.is_zero() => {
                return Err("Daemon did not accept turn draining. Use --force to stop without waiting for turns.".into());
            }
            Ok(Ok(DaemonResponse::Error { message })) | Ok(Err(message)) => return Err(message),
            Ok(Ok(_)) => return Err("Unexpected response to Shutdown".into()),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(timed_out());
        }
        let poll = if wait.is_zero() { 100 } else { 500 };
        tokio::time::sleep(Duration::from_millis(poll)).await;
    }
    // An unlink (or stale socket) alone doesn't prove teardown completed.
    let lock_path = socket_lock_path(path);
    loop {
        if socket_id(path)?.is_some_and(|current| Some(current) != id) {
            break;
        }
        match OpenOptions::new().read(true).write(true).open(&lock_path) {
            Ok(file) => match file.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) => (),
                Err(TryLockError::Error(e)) => {
                    return Err(format!("Cannot check daemon lock: {e}"))
                }
            },
            Err(e) if e.kind() == ErrorKind::NotFound => break,
            Err(e) => return Err(format!("Cannot open daemon lock: {e}")),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(timed_out());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(supervised)
}

pub(crate) fn pong_guest(response: DaemonResponse) -> Result<GuestId, String> {
    match response {
        DaemonResponse::Pong {
            languages, drivers, ..
        } => {
            let [id] = languages.as_slice() else {
                return Err("Expected exactly one active daemon language.".into());
            };
            let guest = id
                .parse::<GuestId>()
                .map_err(|e| format!("Unsupported daemon language: {e}."))?;
            if guest.language().integration().managed != Managed::Primary && !drivers.is_empty() {
                return Err(format!(
                    "{} daemon unexpectedly advertises workers.",
                    guest.name()
                ));
            }
            if guest.requires_checkpoints()
                && drivers
                    .iter()
                    .any(|driver| driver.trim().eq_ignore_ascii_case("pi"))
            {
                return Err(format!(
                    "{} daemon unexpectedly advertises Pi workers.",
                    guest.name()
                ));
            }
            Ok(guest)
        }
        DaemonResponse::Error { message } => Err(message),
        _ => Err("Unexpected daemon response to ping.".into()),
    }
}

/// A concurrent starter can win the socket. Verify the observed guest once;
/// this does not prove which process or build won, and we must not stop it again.
pub async fn restart_daemon(path: &Path, mode: StopMode, expected: GuestId) -> Result<(), String> {
    // Resolve the exact child paths while failure can still spare the listener.
    let command = daemon_command(path, Launch::Restart(expected))?;
    let supervised = stop_daemon_inner(path, mode, true).await?;
    let reply = if supervised {
        // Supervisor (e.g. systemd RestartForceExitStatus=75) owns launching the
        // replacement daemon in its service cgroup; never spawn a competing child.
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(stream) = UnixStream::connect(path).await {
                    if let Ok(reply) = exchange_on_stream(stream, &DaemonRequest::Ping).await {
                        return Ok::<_, String>(reply);
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .map_err(|_| {
            format!(
                "Timed out waiting for supervised daemon to restart on {}",
                path.display()
            )
        })??
    } else {
        tokio::time::timeout(Duration::from_secs(5), async {
            let stream = connect_with_command(path, || Ok(command)).await?;
            exchange_on_stream(stream, &DaemonRequest::Ping).await
        })
        .await
        .map_err(|_| format!("Timed out pinging daemon on {}", path.display()))??
    };
    let observed = pong_guest(reply)?;
    if observed != expected {
        return Err(format!(
            "Expected daemon language {}, observed {}.",
            expected.as_str(),
            observed.as_str()
        ));
    }
    Ok(())
}

/// Live event subscription stream from the local Cant daemon.
pub struct DaemonSubscription {
    reader: BufReader<tokio::net::unix::OwnedReadHalf>,
    _write_half: tokio::net::unix::OwnedWriteHalf,
}

impl DaemonSubscription {
    pub async fn next_event(&mut self) -> Result<Option<DaemonEvent>, String> {
        let mut line = String::new();
        let n = self
            .reader
            .read_line(&mut line)
            .await
            .map_err(|e| format!("Failed reading daemon event: {e}"))?;
        if n == 0 {
            return Ok(None);
        }
        match serde_json::from_str::<DaemonResponse>(line.trim_end())
            .map_err(|e| format!("Malformed daemon event: {e}"))?
        {
            DaemonResponse::Event(ev) => Ok(Some(ev)),
            DaemonResponse::Error { message } => Err(message),
            other => Err(format!("Unexpected daemon subscription frame: {other:?}")),
        }
    }
}

/// Open a live subscription to the local daemon, auto-starting it if needed.
pub async fn open_subscription(
    socket_path: &Path,
    session_id: Option<String>,
    include_channels: bool,
    include_output: bool,
) -> Result<DaemonSubscription, String> {
    let stream = connect_or_spawn(socket_path).await?;
    subscribe_on_stream(stream, session_id, include_channels, include_output).await
}

pub(crate) async fn subscribe_on_stream(
    stream: UnixStream,
    session_id: Option<String>,
    include_channels: bool,
    include_output: bool,
) -> Result<DaemonSubscription, String> {
    let (read_half, mut write_half) = stream.into_split();
    let req = DaemonRequest::Subscribe {
        session_id,
        include_channels,
        include_channel_updates: false,
        include_workspace_pool: false,
        include_output,
    };
    let frame = encode_frame(&req, DEFAULT_MAX_PROTOCOL_BYTES).map_err(|e| e.to_string())?;
    write_half
        .write_all(frame.as_bytes())
        .await
        .map_err(|e| format!("Failed sending Subscribe to daemon: {e}"))?;
    write_half
        .flush()
        .await
        .map_err(|e| format!("Failed flushing Subscribe to daemon: {e}"))?;

    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    let n = reader
        .read_line(&mut line)
        .await
        .map_err(|e| format!("Failed reading Subscribe ack from daemon: {e}"))?;
    if n == 0 {
        return Err("Cant daemon closed connection before acknowledging Subscribe.".into());
    }
    match serde_json::from_str::<DaemonResponse>(line.trim_end())
        .map_err(|e| format!("Malformed Subscribe ack: {e}"))?
    {
        DaemonResponse::Ok => Ok(DaemonSubscription {
            reader,
            _write_half: write_half,
        }),
        DaemonResponse::Error { message } => Err(message),
        other => Err(format!("Unexpected Subscribe ack: {other:?}")),
    }
}

/// Sends a single request to the local daemon, auto-starting the daemon via `current_exe daemon`
/// if it is not yet running.
pub async fn send_daemon_request(
    socket_path: &Path,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    let stream = connect_or_spawn(socket_path).await?;
    exchange_on_stream(stream, request).await
}

/// Ephemeral per-run / per-repository environment variables that a detached,
/// user-wide daemon must not inherit from whichever process auto-started it.
/// Session-scoped overrides flow per request via `WorkspaceKey::env`.
const STRIPPED_DAEMON_ENV_KEYS: &[&str] = &[
    "CARGO_TARGET_DIR",
    "CARGO_BUILD_TARGET_DIR",
    "CARGO_MANIFEST_DIR",
    "CARGO_MANIFEST_PATH",
    "CARGO_CRATE_NAME",
    "CARGO_PRIMARY_PACKAGE",
    "CARGO_MAKEFLAGS",
    "CARGO_ENCODED_RUSTFLAGS",
    "VIRTUAL_ENV",
    "CANT_WORKER",
    "CANT_WORKER_SESSION_ID",
    "CANT_ROOM_CHANNEL",
    "CANT_AGY_CWD",
    "CANT_MCP_CWD",
    "CANT_REPL_LAUNCH",
    "CANT_REPL_GUEST",
    "NOTIFY_SOCKET",
    "WATCHDOG_USEC",
    "WATCHDOG_PID",
];

const STRIPPED_DAEMON_ENV_PREFIXES: &[&str] = &["BEAVER_", "CARGO_PKG_", "CARGO_BIN_EXE_"];

fn should_strip_daemon_env(name: &str) -> bool {
    STRIPPED_DAEMON_ENV_KEYS.contains(&name)
        || STRIPPED_DAEMON_ENV_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

fn strip_ephemeral_daemon_env(cmd: &mut std::process::Command) {
    if let Some(auto) = std::env::var_os("CANT_POOL_RUSTC_WRAPPER") {
        cmd.env_remove("CANT_POOL_RUSTC_WRAPPER");
        if !auto.is_empty() && std::env::var_os("RUSTC_WRAPPER") == Some(auto) {
            cmd.env_remove("RUSTC_WRAPPER");
        }
    }
    for key in STRIPPED_DAEMON_ENV_KEYS {
        cmd.env_remove(key);
    }
    for (key, _) in std::env::vars_os() {
        if let Some(name) = key.to_str() {
            if should_strip_daemon_env(name) {
                cmd.env_remove(&key);
            }
        }
    }
}

pub(crate) fn absolute_socket_path(path: &Path) -> Result<PathBuf, String> {
    let absolute = absolutize_path(path)?;
    std::os::unix::net::SocketAddr::from_pathname(&absolute)
        .map_err(|e| format!("Invalid daemon socket {}: {e}", absolute.display()))?;
    Ok(absolute)
}

fn absolutize_path(path: &Path) -> Result<PathBuf, String> {
    let raw = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| format!("Failed resolving current directory: {e}"))?
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in raw.components() {
        if component != std::path::Component::CurDir {
            normalized.push(component);
        }
    }
    Ok(normalized)
}

fn absolutize_env_path(cmd: &mut std::process::Command, key: &str) {
    if let Some(raw) = std::env::var_os(key).filter(|v| !v.is_empty()) {
        let path = PathBuf::from(&raw);
        if !path.is_absolute() {
            if let Ok(abs) = absolutize_path(&path) {
                cmd.env(key, abs);
            }
        }
    }
}

#[cfg(unix)]
fn max_open_fd_hint() -> libc::c_int {
    // Query before `fork()` so `pre_exec` stays strictly async-signal-safe.
    // Cap the fallback scan bound so containers with huge `RLIMIT_NOFILE`
    // don't burn seconds if `close_range` is unavailable.
    const DEFAULT_MAX_FD: libc::c_long = 4096;
    const CAP_MAX_FD: libc::c_long = 65_536;
    let limit = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
    let bounded = if limit > 3 {
        limit.min(CAP_MAX_FD)
    } else {
        DEFAULT_MAX_FD
    };
    bounded as libc::c_int
}

#[cfg(unix)]
unsafe fn close_inherited_fds_on_exec(max_fd: libc::c_int) {
    // Mark all non-stdio descriptors (`>= 3`) close-on-exec instead of closing
    // them eagerly in `pre_exec`: `std::process::Command` relies on its internal
    // CLOEXEC error pipe remaining open until `execve` to report spawn failures,
    // and the kernel atomically closes every CLOEXEC descriptor on `execve`.
    #[cfg(target_os = "linux")]
    {
        // Linux 5.11+ `CLOSE_RANGE_CLOEXEC` (uapi/linux/close_range.h).
        const CLOSE_RANGE_CLOEXEC: libc::c_uint = 1 << 2;
        if libc::syscall(
            libc::SYS_close_range,
            3 as libc::c_ulong,
            libc::c_uint::MAX as libc::c_ulong,
            CLOSE_RANGE_CLOEXEC as libc::c_ulong,
        ) == 0
        {
            return;
        }
    }

    for fd in 3..max_fd {
        let _ = libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
    }
}

// Linux appends this marker to /proc/self/exe after an atomic binary replacement.
fn strip_deleted_exe_path(path: &Path) -> &Path {
    use std::os::unix::ffi::OsStrExt;
    match path.as_os_str().as_bytes().strip_suffix(b" (deleted)") {
        Some(bytes) if !path.exists() => Path::new(std::ffi::OsStr::from_bytes(bytes)),
        _ => path,
    }
}

pub(crate) fn daemon_executable() -> Result<PathBuf, String> {
    let exe = std::env::current_exe().map_err(|e| format!("Failed resolving current exe: {e}"))?;
    checked_executable(&exe)
}

fn check_language_override(
    target: GuestId,
    env_value: Option<&std::ffi::OsStr>,
) -> Result<(), String> {
    let Some(raw) = env_value else {
        return Ok(());
    };
    let text = raw.to_str().ok_or_else(|| {
        "Cannot switch guest language: CANT_LANGUAGE is not valid UTF-8; unset CANT_LANGUAGE and restart Cant."
            .to_string()
    })?;
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    match trimmed.parse::<GuestId>() {
        Ok(locked) if locked == target => Ok(()),
        _ => Err(format!(
            "Cannot switch guest language to '{}': CANT_LANGUAGE='{}' is set in the daemon environment and conflicts with config.json; unset CANT_LANGUAGE and restart Cant.",
            target.as_str(),
            trimmed
        )),
    }
}

fn preflight_monty_runner(
    exe: &Path,
    monty_pin: Option<&str>,
    monty_runner_env: Option<&std::ffi::OsStr>,
) -> Result<(), String> {
    if let Some(path) = monty_runner_env.filter(|s| !s.is_empty()) {
        let runner = PathBuf::from(path);
        if !runner.is_file() || rustix::fs::access(&runner, rustix::fs::Access::EXEC_OK).is_err() {
            return Err(format!(
                "Monty runner not found or not executable at {}. Reinstall Cant or set CANT_MONTY_RUNNER.",
                runner.display()
            ));
        }
        return Ok(());
    }
    crate::runner_process::RunnerExecutable::pin_sibling_monty(exe, monty_pin)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn preflight_guest_switch(
    target: GuestId,
    cfg: &CantConfig,
    socket: Option<&Path>,
    active_dir: Option<&Path>,
    exe: &Path,
    janet_pin: Option<&str>,
    monty_pin: Option<&str>,
    monty_runner_env: Option<&std::ffi::OsStr>,
) -> Result<(), String> {
    use crate::runner_process::RunnerExecutable;
    if target.requires_checkpoints() {
        let socket = socket.ok_or_else(|| {
            format!(
                "Daemon socket path unavailable for {} preflight",
                target.name()
            )
        })?;
        crate::store::StateStore::preflight_checkpoints(
            target,
            &cfg.persistence,
            socket,
            active_dir,
        )?;
    }
    match target {
        GuestId::Janet => RunnerExecutable::pin_sibling_janet(exe, janet_pin).map(drop),
        GuestId::PsychoScript => RunnerExecutable::pin_sibling_psychoscript(exe).map(drop),
        GuestId::Monty => preflight_monty_runner(exe, monty_pin, monty_runner_env),
    }
}

async fn backend_settings(
    manager: &ReplManager,
    channel_id: Option<String>,
    update: Option<(String, cant_protocol::daemon::BackendChange)>,
) -> DaemonResponse {
    // Reads and writes both serialize with session admission and store commits.
    let sessions = manager.sessions().clone();
    match tokio::task::spawn_blocking(move || {
        sessions.backend_settings(
            channel_id.as_deref(),
            update
                .as_ref()
                .map(|(revision, change)| (revision.as_str(), *change)),
        )
    })
    .await
    {
        Ok(Ok(settings)) => DaemonResponse::BackendSettings { settings },
        Ok(Err(message)) => DaemonResponse::Error { message },
        Err(e) => DaemonResponse::Error {
            message: format!("Backend request interrupted: {e}"),
        },
    }
}

async fn set_guest_language(
    manager: &Arc<ReplManager>,
    session_id: Option<String>,
    language: String,
    restart: bool,
    drain_timeout_secs: Option<u64>,
) -> Result<DaemonResponse, String> {
    set_guest_language_with(
        manager,
        session_id,
        language,
        restart,
        drain_timeout_secs,
        std::env::var_os("CANT_LANGUAGE"),
        daemon_executable,
        std::env::var_os("CANT_MONTY_RUNNER"),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn set_guest_language_with(
    manager: &Arc<ReplManager>,
    session_id: Option<String>,
    language: String,
    restart: bool,
    drain_timeout_secs: Option<u64>,
    lang_override: Option<std::ffi::OsString>,
    resolve_exe: impl FnOnce() -> Result<PathBuf, String>,
    monty_runner_env: Option<std::ffi::OsString>,
) -> Result<DaemonResponse, String> {
    if manager.mixed_guests() {
        return Err("Cannot switch the daemon primary in mixed mode; choose a room or default backend instead.".into());
    }
    let target: GuestId = language.parse().map_err(str::to_owned)?;
    check_language_override(target, lang_override.as_deref())?;

    let _switch_guard = manager.language_switch_lock().lock().await;
    let previous = manager.language().identity().id.to_string();
    let config_path = manager
        .pool_config
        .loaded_from
        .clone()
        .or_else(CantConfig::config_path)
        .ok_or_else(|| {
            "Cannot resolve Cant config path (set CANT_CONFIG, XDG_CONFIG_HOME, or HOME)."
                .to_string()
        })?;
    let update = CantConfig::prepare_language_update(&config_path, target)?;
    let active_matches = previous == target.as_str();
    if active_matches && update.already_matches {
        return Ok(DaemonResponse::GuestLanguageSet {
            language: target.as_str().to_string(),
            previous,
            restart_scheduled: false,
            active_turns: manager.sessions().active_turns(),
        });
    }

    let needs_restart = restart && !active_matches;
    if needs_restart {
        manager.sessions().check_restart_allowed()?;
    }

    let exe = resolve_exe()?;
    let socket = manager.sessions().daemon_socket.get().cloned();
    let active_dir = manager.store().data_dir().map(Path::to_owned);
    let cfg_for_preflight = update.config.clone();
    let janet_pin = manager.janet_runner_pin();
    let monty_pin = manager.monty_runner_pin();
    tokio::task::spawn_blocking(move || {
        preflight_guest_switch(
            target,
            &cfg_for_preflight,
            socket.as_deref(),
            active_dir.as_deref(),
            &exe,
            janet_pin,
            monty_pin,
            monty_runner_env.as_deref(),
        )
    })
    .await
    .map_err(|e| format!("Guest preflight task failed: {e}"))??;

    if !update.already_matches {
        let to_commit = update.clone();
        tokio::task::spawn_blocking(move || to_commit.commit())
            .await
            .map_err(|e| format!("Config commit task failed: {e}"))??;
    }

    if needs_restart {
        let origin = session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let reason = format!(
            "guest language switched from {previous} to {}",
            target.as_str()
        );
        let (_already_scheduled, active_turns) = manager.sessions().request_operator_restart(
            origin,
            Some(&reason),
            drain_timeout_secs,
        )?;
        Ok(DaemonResponse::GuestLanguageSet {
            language: target.as_str().to_string(),
            previous,
            restart_scheduled: true,
            active_turns,
        })
    } else {
        Ok(DaemonResponse::GuestLanguageSet {
            language: target.as_str().to_string(),
            previous,
            restart_scheduled: false,
            active_turns: manager.sessions().active_turns(),
        })
    }
}

fn checked_executable(path: &Path) -> Result<PathBuf, String> {
    let exe = strip_deleted_exe_path(path);
    if !exe.is_file() || rustix::fs::access(exe, rustix::fs::Access::EXEC_OK).is_err() {
        return Err(format!(
            "Missing or non-executable daemon binary: {}",
            exe.display()
        ));
    }
    Ok(exe.to_owned())
}

enum Launch<'a> {
    Auto,
    Guest(GuestId),
    Restart(GuestId),
    Relaunch(Option<&'a Path>),
}

// The detached process starts in /. Preserve the path exactly (including a
// trailing slash or a missing config); env::var must not silently lose it.
fn detached_path(path: &Path) -> Result<PathBuf, String> {
    let path = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()
            .map_err(|e| format!("Cannot resolve daemon path: {e}"))?
            .join(path)
    };
    path.to_str()
        .ok_or("Detached daemon paths must be valid UTF-8")?;
    Ok(path)
}

fn daemon_command(socket_path: &Path, launch: Launch<'_>) -> Result<std::process::Command, String> {
    let abs_socket = absolute_socket_path(socket_path)?;
    let config = CantConfig::config_path()
        .as_deref()
        .map(detached_path)
        .transpose()?;
    let cfg = config
        .as_deref()
        .map(CantConfig::load_from)
        .unwrap_or_default();
    let guest = cfg.validated_language()?;
    let active_dir = match launch {
        Launch::Guest(expected) if guest != expected => {
            return Err(format!(
                "Daemon now configured for {}; reload the client.",
                guest.as_str()
            ))
        }
        Launch::Restart(expected) if guest != expected => {
            return Err("Daemon language changed before restart".into())
        }
        Launch::Relaunch(dir) => dir,
        _ => None,
    };
    // Never turn an invalid relative storage override into a valid absolute one.
    if guest.requires_checkpoints() {
        crate::store::StateStore::preflight_checkpoints(
            guest,
            &cfg.persistence,
            &abs_socket,
            active_dir,
        )?;
    }
    let exe = daemon_executable()?;
    // Report a missing opt-in runner here: detached daemon stderr is discarded.
    if guest == GuestId::PsychoScript {
        crate::runner_process::RunnerExecutable::pin_sibling_psychoscript(&exe)?;
    }
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["daemon", "--socket"])
        .arg(&abs_socket)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if let Some(path) = config {
        cmd.env("CANT_CONFIG", path);
    } else {
        cmd.env_remove("CANT_CONFIG");
    }
    if let Some(dir) = active_dir {
        cmd.env("CANT_DATA_DIR", detached_path(dir)?);
    } else if let Ok(raw) = std::env::var("CANT_DATA_DIR") {
        if !raw.trim().is_empty() {
            cmd.env("CANT_DATA_DIR", detached_path(Path::new(&raw))?);
        }
    }
    cmd.env("CANT_SOCKET", &abs_socket);
    absolutize_env_path(&mut cmd, "CANT_MONTY_RUNNER");
    strip_ephemeral_daemon_env(&mut cmd);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.current_dir("/");
        let max_fd = max_open_fd_hint();
        unsafe {
            cmd.pre_exec(move || {
                libc::setsid();
                close_inherited_fds_on_exec(max_fd);
                Ok(())
            });
        }
    }
    Ok(cmd)
}

async fn ping_running(path: &Path) -> bool {
    matches!(
        send_daemon_request_if_running(path, &DaemonRequest::Ping).await,
        Ok(Some(DaemonResponse::Pong { .. }))
    )
}

pub(crate) async fn launch_replacement(
    socket: PathBuf,
    command: std::process::Command,
) -> Result<(), String> {
    let mut child = tokio::process::Command::from(command)
        .spawn()
        .map_err(|e| format!("Failed spawning replacement: {e}"))?;
    tokio::select! {
        status = child.wait() => Err(format!("Replacement exited before readiness: {status:?}")),
        _ = async {
            while !ping_running(&socket).await {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        } => Ok(()),
        _ = tokio::time::sleep(Duration::from_secs(5)) => {
            // Never kill a competing listener. Only reap our own failed child.
            let _ = child.kill().await;
            Err("Replacement did not become ready".into())
        }
    }
}

// A concurrent auto-start may already be booting. Never reopen the database
// without reacquiring the socket lock, or replace a live listener.
async fn reclaim_socket(socket: &Path) -> Result<Option<DaemonSocketGuard>, String> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(guard) = DaemonSocketGuard::bind(socket).await {
                return Some(guard);
            }
            if ping_running(socket).await {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .map_err(|_| {
        format!(
            "Could not reclaim {} or verify another listener",
            socket.display()
        )
    })
}

pub async fn connect_or_spawn(socket_path: &Path) -> Result<UnixStream, String> {
    connect_with_command(socket_path, || daemon_command(socket_path, Launch::Auto)).await
}

// Try the running listener first. Only fallback may read a new selector, and
// it must still agree with the class selected when the client was opened.
pub(crate) async fn connect_for_guest(path: &Path, guest: GuestId) -> Result<UnixStream, String> {
    connect_with_command(path, || daemon_command(path, Launch::Guest(guest))).await
}

pub async fn send_guest_request(
    path: &Path,
    guest: GuestId,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    exchange_on_stream(connect_for_guest(path, guest).await?, request).await
}

async fn connect_with_command(
    socket_path: &Path,
    prepare: impl FnOnce() -> Result<std::process::Command, String>,
) -> Result<UnixStream, String> {
    if let Ok(stream) = UnixStream::connect(socket_path).await {
        return Ok(stream);
    }
    let mut cmd = prepare()?;
    cmd.spawn().map_err(|e| {
        format!(
            "Failed auto-starting cant daemon ({}): {e}",
            Path::new(cmd.get_program()).display()
        )
    })?;

    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(stream) = UnixStream::connect(socket_path).await {
            return Ok(stream);
        }
    }
    Err(format!(
        "Timed out waiting for cant daemon on {}",
        socket_path.display()
    ))
}

#[cfg(test)]
mod display_tests;
#[cfg(test)]
pub(crate) mod launch_tests;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::adapter::AdapterHub;
    use crate::capability::CapabilityCatalog;
    use crate::jobs::driver::WorkerDriverRegistry;
    use crate::jobs::JobManager;
    use crate::language::StubLang;
    use cant_protocol::daemon::{CompletionNotice, DaemonEvent, JobSummary};
    use tokio::time::timeout;

    #[tokio::test]
    async fn restart_pong_must_match_without_restopping_a_competing_listener() {
        if crate::daemon::launch_tests::run_isolated(
            "daemon::tests::restart_pong_must_match_without_restopping_a_competing_listener",
        ) {
            return;
        }
        for (languages, accepted) in [
            (vec!["janet"], true),
            (vec!["monty"], false),
            (vec!["psychoscript"], false),
            (vec!["janet", "monty"], false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("rpc");
            let old = UnixListener::bind(&path).unwrap();
            let serve = async {
                let (reader, mut writer) = old.accept().await.unwrap().0.into_split();
                let mut original = BufReader::new(reader);
                let mut line = String::new();
                original.read_line(&mut line).await.unwrap();
                assert!(matches!(
                    serde_json::from_str(&line),
                    Ok(DaemonRequest::Ping)
                ));
                write_response(
                    &mut writer,
                    &mut DaemonResponse::Pong {
                        version: "test".into(),
                        pid: 1,
                        languages: vec!["janet".into()],
                        drivers: vec![],
                        supervised: false,
                    },
                )
                .await
                .unwrap();
                let (reader, mut writer) = old.accept().await.unwrap().0.into_split();
                let mut original = BufReader::new(reader);
                line.clear();
                original.read_line(&mut line).await.unwrap();
                assert!(matches!(
                    serde_json::from_str(&line),
                    Ok(DaemonRequest::Shutdown)
                ));
                std::fs::remove_file(&path).unwrap();
                let winner = UnixListener::bind(&path).unwrap();
                write_response(&mut writer, &mut DaemonResponse::Ok)
                    .await
                    .unwrap();
                let (reader, mut writer) = winner.accept().await.unwrap().0.into_split();
                let mut replacement = BufReader::new(reader);
                line.clear();
                replacement.read_line(&mut line).await.unwrap();
                assert!(matches!(
                    serde_json::from_str(&line),
                    Ok(DaemonRequest::Ping)
                ));
                write_response(
                    &mut writer,
                    &mut DaemonResponse::Pong {
                        version: "test".into(),
                        pid: 1,
                        languages: languages.into_iter().map(String::from).collect(),
                        drivers: vec![],
                        supervised: false,
                    },
                )
                .await
                .unwrap();
                winner
            };
            let (result, _winner) = timeout(Duration::from_secs(3), async {
                tokio::join!(
                    restart_daemon(&path, StopMode::Immediate, GuestId::Janet),
                    serve
                )
            })
            .await
            .unwrap();
            assert_eq!(result.is_ok(), accepted);
        }
    }

    #[tokio::test]
    async fn restart_recovery_yields_to_a_live_listener() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("demo.sock");
        let guard = DaemonSocketGuard::bind(&path).await.unwrap();
        let server = tokio::spawn(run_daemon_with_guard(guard, test_manager()));
        assert!(reclaim_socket(&path).await.unwrap().is_none());
        assert!(ping_running(&path).await);
        shutdown_daemon(&path).await.unwrap();
        server.await.unwrap().unwrap();
    }

    #[test]
    fn resolves_replaced_binary_without_changing_an_existing_filename() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("demo");
        let marked = dir.path().join("demo (deleted)");
        assert_eq!(strip_deleted_exe_path(&marked), binary);
        assert_eq!(strip_deleted_exe_path(&binary), binary);
        assert!(checked_executable(&marked).is_err());
        std::fs::write(&binary, "").unwrap();
        assert!(checked_executable(&marked).is_err());
        std::fs::write(&marked, "").unwrap();
        assert_eq!(strip_deleted_exe_path(&marked), marked);
    }

    fn test_manager() -> Arc<ReplManager> {
        Arc::new(ReplManager::for_test())
    }

    pub(crate) async fn rpc(manager: &Arc<ReplManager>, req: &DaemonRequest) -> DaemonResponse {
        raw_rpc(manager, &serde_json::to_string(req).unwrap()).await
    }

    async fn raw_rpc(manager: &Arc<ReplManager>, payload: &str) -> DaemonResponse {
        let (server, client) = UnixStream::pair().unwrap();
        let sd = CancellationToken::new();
        let task = tokio::spawn(handle_client(server, Arc::clone(manager), sd));
        let (r, mut w) = client.into_split();
        w.write_all(payload.as_bytes()).await.unwrap();
        w.write_all(b"\n").await.unwrap();
        w.shutdown().await.unwrap();
        let mut reader = BufReader::new(r);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        task.await.unwrap();
        serde_json::from_str(line.trim_end()).unwrap()
    }

    fn summary(session_id: &str, id: &str, status: &str) -> JobSummary {
        JobSummary {
            id: id.into(),
            kind: "script".into(),
            name: "build".into(),
            session_id: session_id.into(),
            status: status.into(),
            elapsed_ms: 10,
            started_at_ms: None,
            finished_at_ms: None,
            summary: String::new(),
            cwd: None,
        }
    }

    #[tokio::test]
    async fn agy_preflight_requires_managed_janet() {
        let request = DaemonRequest::CheckAgyLaunchV1 {
            session_id: "sess_demo".into(),
            cwd: "/workspace/demo".into(),
            launch: cant_protocol::daemon::ReplLaunchId("demo".into()),
        };
        assert!(matches!(
            rpc(&test_manager(), &request).await,
            DaemonResponse::Error { .. }
        ));
    }

    #[tokio::test]
    async fn noisy_output_never_drops_lifecycle_events() {
        let manager = test_manager();
        let (server, client) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = server.into_split();
        let shutdown = CancellationToken::new();

        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter::all(Some("s1".into())),
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut client_reader = BufReader::new(client);
        let mut line = String::new();
        client_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        // Emit job start, then flood >256 output chunks before finishing.
        manager.jobs().emit_event(
            "s1",
            DaemonEvent::JobUpdated {
                job: summary("s1", "job-1", "running"),
            },
        );
        for i in 0..400 {
            manager.jobs().emit_event(
                "s1",
                DaemonEvent::JobOutput {
                    id: "job-1".into(),
                    chunk: format!("line {i}\n"),
                },
            );
        }
        manager.jobs().emit_event(
            "s1",
            DaemonEvent::JobUpdated {
                job: summary("s1", "job-1", "succeeded"),
            },
        );
        manager.jobs().emit_event(
            "s1",
            DaemonEvent::JobCompleted {
                notice: CompletionNotice {
                    job_id: "job-1".into(),
                    kind: "script".into(),
                    name: "build".into(),
                    status: "succeeded".into(),
                    notify: "active".into(),
                    summary: "done".into(),
                    exit_code: Some(0),
                    log_hint: None,
                    revision: None,
                    finished_at_ms: None,
                },
            },
        );

        let mut statuses = Vec::new();
        let mut saw_completed = false;
        while !saw_completed {
            line.clear();
            let n = timeout(Duration::from_secs(2), client_reader.read_line(&mut line))
                .await
                .expect("timed out waiting for lifecycle event")
                .unwrap();
            assert!(n > 0, "subscription closed prematurely");
            if let DaemonResponse::Event(ev) = serde_json::from_str(line.trim_end()).unwrap() {
                match ev {
                    DaemonEvent::JobUpdated { job } => statuses.push(job.status),
                    DaemonEvent::JobCompleted { .. } => saw_completed = true,
                    DaemonEvent::JobOutput { .. }
                    | DaemonEvent::ChannelMessage { .. }
                    | DaemonEvent::ChannelUpdated { .. }
                    | DaemonEvent::ChannelReset { .. }
                    | DaemonEvent::RoomEnvUpdated { .. }
                    | DaemonEvent::RoomWatchTriggered { .. }
                    | DaemonEvent::SessionUpdated { .. }
                    | DaemonEvent::SessionRemoved { .. }
                    | DaemonEvent::SessionReset { .. }
                    | DaemonEvent::SessionDelta { .. }
                    | DaemonEvent::SessionActivity { .. }
                    | DaemonEvent::SessionPermissionRequested { .. }
                    | DaemonEvent::SessionPermissionResolved { .. }
                    | DaemonEvent::WorkspacePoolUpdated { .. }
                    | DaemonEvent::ClientSignal { .. }
                    | DaemonEvent::SessionTurnCompleted { .. } => {}
                }
            }
        }

        assert_eq!(
            statuses,
            vec!["running".to_string(), "succeeded".to_string()],
            "noisy JobOutput must never evict JobUpdated lifecycle events"
        );

        shutdown.cancel();
        let _ = sub_task.await;
    }

    #[tokio::test]
    async fn lifecycle_lag_resyncs_current_jobs() {
        let manager = test_manager();
        let (server, client) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = server.into_split();
        let shutdown = CancellationToken::new();

        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter::all(Some("s1".into())),
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut client_reader = BufReader::new(client);
        let mut line = String::new();
        client_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        // Insert a real tracked job for s1 and emit its start, then overflow the lifecycle buffer with other sessions.
        manager.jobs().delegates.lock().unwrap().insert(
            "del-1".into(),
            Arc::new(std::sync::Mutex::new(crate::jobs::agents::DelegateJob {
                id: "del-1".into(),
                session_id: "s1".into(),
                name: "tracked".into(),
                cwd: std::path::PathBuf::from("/workspace/demo"),
                notify: crate::jobs::NotifyMode::Active,
                status: crate::jobs::agents::WorkerStatus::Running,
                timing: crate::jobs::JobTiming::start(),
                cancel_token: CancellationToken::new(),
                task: "review".into(),
                monitor: String::new(),
            })),
        );
        manager.jobs().emit_event(
            "s1",
            DaemonEvent::JobUpdated {
                job: summary("s1", "del-1", "running"),
            },
        );
        for i in 0..300 {
            manager.jobs().emit_event(
                "other-session",
                DaemonEvent::JobUpdated {
                    job: summary("other-session", &format!("other-{i}"), "running"),
                },
            );
        }

        line.clear();
        let n = timeout(Duration::from_secs(1), client_reader.read_line(&mut line))
            .await
            .expect("expected lagged subscriber to resync current jobs")
            .unwrap();
        assert!(n > 0);
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::Event(DaemonEvent::JobUpdated { job }) => {
                assert_eq!(job.id, "del-1");
                assert_eq!(job.status, "running");
            }
            other => panic!("expected resynced JobUpdated for del-1, got {other:?}"),
        }

        shutdown.cancel();
        let _ = sub_task.await;
    }

    #[tokio::test]
    async fn subscription_pushes_channel_messages_and_tracks_push_reachability() {
        use crate::comms::OpenChannelOpts;
        use cant_protocol::daemon::{HarnessKind, PeerReachability};

        let manager = test_manager();
        manager
            .comms()
            .touch_peer("pi-1", Path::new("/repo/pi"), HarnessKind::Pi);
        manager
            .comms()
            .touch_peer("agy-1", Path::new("/repo/agy"), HarnessKind::Antigravity);

        let (server, client) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = server.into_split();
        let shutdown = CancellationToken::new();

        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter::all(Some("pi-1".into())),
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut client_reader = BufReader::new(client);
        let mut line = String::new();
        client_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        assert_eq!(
            manager
                .comms()
                .peer_me("pi-1", Path::new("/repo/pi"))
                .reachability,
            PeerReachability::Push
        );

        manager
            .comms()
            .open_channel(
                "agy-1",
                Path::new("/repo/agy"),
                OpenChannelOpts {
                    to: Some("pi".into()),
                    message: Some("hello from agy".into()),
                    ..Default::default()
                },
            )
            .unwrap();

        line.clear();
        let n = timeout(Duration::from_secs(1), client_reader.read_line(&mut line))
            .await
            .expect("expected pushed ChannelMessage event")
            .unwrap();
        assert!(n > 0);
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::Event(DaemonEvent::ChannelMessage { notice }) => {
                assert_eq!(notice.body, "hello from agy");
                assert_eq!(notice.from_handle, "agy");
            }
            other => panic!("expected ChannelMessage, got {other:?}"),
        }

        shutdown.cancel();
        let _ = sub_task.await;
        assert_eq!(
            manager
                .comms()
                .peer_me("pi-1", Path::new("/repo/pi"))
                .reachability,
            PeerReachability::Idle
        );
    }

    #[tokio::test]
    async fn queued_channel_message_survives_job_only_subscription_for_next_channel_subscriber() {
        use crate::comms::OpenChannelOpts;
        use cant_protocol::daemon::HarnessKind;

        let manager = test_manager();
        manager
            .comms()
            .touch_peer("pi-2", Path::new("/repo/pi"), HarnessKind::Pi);
        manager
            .comms()
            .touch_peer("agy-2", Path::new("/repo/agy"), HarnessKind::Antigravity);

        // Message arrives before pi-2 subscribes
        manager
            .comms()
            .open_channel(
                "agy-2",
                Path::new("/repo/agy"),
                OpenChannelOpts {
                    to: Some("pi".into()),
                    message: Some("queued before connect".into()),
                    ..Default::default()
                },
            )
            .unwrap();

        // A background job waiter for the same session connects and leaves first.
        let (server, client) = UnixStream::pair().unwrap();
        let waiter = tokio::spawn(handle_client(
            server,
            Arc::clone(&manager),
            CancellationToken::new(),
        ));
        let ack = exchange_on_stream(
            client,
            &DaemonRequest::Subscribe {
                session_id: Some("pi-2".into()),
                include_channels: false,
                include_channel_updates: false,
                include_workspace_pool: false,
                include_output: false,
            },
        )
        .await
        .unwrap();
        assert!(matches!(ack, DaemonResponse::Ok));
        waiter.await.unwrap();

        let (server, client) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = server.into_split();
        let shutdown = CancellationToken::new();
        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter::all(Some("pi-2".into())),
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut client_reader = BufReader::new(client);
        let mut line = String::new();
        client_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        line.clear();
        timeout(Duration::from_secs(1), client_reader.read_line(&mut line))
            .await
            .expect("expected flushed ChannelMessage")
            .unwrap();
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::Event(DaemonEvent::ChannelMessage { notice }) => {
                assert_eq!(notice.body, "queued before connect");
            }
            other => panic!("expected flushed ChannelMessage, got {other:?}"),
        }

        shutdown.cancel();
        let _ = sub_task.await;
    }

    #[tokio::test]
    async fn sessionless_subscription_does_not_receive_channel_messages() {
        use crate::comms::OpenChannelOpts;
        use cant_protocol::daemon::HarnessKind;

        let manager = test_manager();
        manager
            .comms()
            .touch_peer("pi-1", Path::new("/repo/pi"), HarnessKind::Pi);
        manager
            .comms()
            .touch_peer("agy-1", Path::new("/repo/agy"), HarnessKind::Antigravity);

        // Session-scoped subscriber (pi-1) and sessionless subscriber (None)
        let (srv_scoped, cli_scoped) = UnixStream::pair().unwrap();
        let (srv_global, cli_global) = UnixStream::pair().unwrap();
        let shutdown = CancellationToken::new();

        let (scoped_r, scoped_w) = srv_scoped.into_split();
        let scoped_task = tokio::spawn(run_subscription(
            SubscriptionFilter::all(Some("pi-1".into())),
            BufReader::new(scoped_r),
            scoped_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));
        let (global_r, global_w) = srv_global.into_split();
        let global_task = tokio::spawn(run_subscription(
            SubscriptionFilter::all(None),
            BufReader::new(global_r),
            global_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut scoped_reader = BufReader::new(cli_scoped);
        let mut global_reader = BufReader::new(cli_global);
        let mut line = String::new();
        scoped_reader.read_line(&mut line).await.unwrap();
        line.clear();
        global_reader.read_line(&mut line).await.unwrap();

        manager
            .comms()
            .open_channel(
                "agy-1",
                Path::new("/repo/agy"),
                OpenChannelOpts {
                    to: Some("pi".into()),
                    message: Some("private dm".into()),
                    ..Default::default()
                },
            )
            .unwrap();

        // Session-scoped subscriber receives the DM event.
        line.clear();
        timeout(Duration::from_secs(1), scoped_reader.read_line(&mut line))
            .await
            .expect("scoped subscriber should receive ChannelMessage")
            .unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Event(DaemonEvent::ChannelMessage { .. })
        ));

        // Sessionless subscriber must NOT receive channel messages.
        let mut global_line = String::new();
        let got_global = timeout(
            Duration::from_millis(100),
            global_reader.read_line(&mut global_line),
        )
        .await;
        assert!(
            got_global.is_err(),
            "sessionless subscriber unexpectedly received: {global_line}"
        );

        shutdown.cancel();
        let _ = scoped_task.await;
        let _ = global_task.await;
    }

    #[tokio::test]
    async fn cli_channel_read_requires_member_session_for_dm_and_peeks_without_consuming() {
        use crate::comms::OpenChannelOpts;
        use cant_protocol::daemon::HarnessKind;

        let manager = test_manager();
        manager
            .comms()
            .touch_peer("alice", Path::new("/repo/alice"), HarnessKind::Antigravity);
        manager
            .comms()
            .touch_peer("bob", Path::new("/repo/bob"), HarnessKind::Antigravity);
        manager.comms().touch_peer(
            "charlie",
            Path::new("/repo/charlie"),
            HarnessKind::Antigravity,
        );

        let dm = manager
            .comms()
            .open_channel(
                "alice",
                Path::new("/repo/alice"),
                OpenChannelOpts {
                    to: Some("bob".into()),
                    message: Some("hello bob".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;

        async fn send_req(manager: &Arc<ReplManager>, req: &DaemonRequest) -> DaemonResponse {
            let (server, client) = UnixStream::pair().unwrap();
            let shutdown = CancellationToken::new();
            let task = tokio::spawn(handle_client(server, Arc::clone(manager), shutdown));
            let (r, mut w) = client.into_split();
            let payload = format!("{}\n", serde_json::to_string(req).unwrap());
            w.write_all(payload.as_bytes()).await.unwrap();
            w.shutdown().await.unwrap();
            let mut reader = BufReader::new(r);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let _ = task.await;
            serde_json::from_str(line.trim_end()).unwrap()
        }

        // Sessionless and nonmember reads are rejected for a DM.
        let resp_none = send_req(
            &manager,
            &DaemonRequest::ChannelRead {
                channel: dm.clone(),
                session_id: None,
                limit: 50,
            },
        )
        .await;
        assert!(
            matches!(resp_none, DaemonResponse::Error { .. }),
            "got {resp_none:?}"
        );

        let resp_charlie = send_req(
            &manager,
            &DaemonRequest::ChannelRead {
                channel: dm.clone(),
                session_id: Some("charlie".into()),
                limit: 50,
            },
        )
        .await;
        assert!(
            matches!(resp_charlie, DaemonResponse::Error { .. }),
            "got {resp_charlie:?}"
        );

        // Member read succeeds and peeks without advancing Bob's unread or notice cursors.
        let resp_bob = send_req(
            &manager,
            &DaemonRequest::ChannelRead {
                channel: dm.clone(),
                session_id: Some("bob".into()),
                limit: 50,
            },
        )
        .await;
        match resp_bob {
            DaemonResponse::ChannelMessages { channel, messages } => {
                assert_eq!(channel.id, dm);
                assert_eq!(channel.unread, 1);
                assert_eq!(messages.len(), 1);
                assert_eq!(messages[0].body, "hello bob");
            }
            other => panic!("expected ChannelMessages, got {other:?}"),
        }

        // Bob's queued notice and unread message must still be available.
        let notices = manager.comms().drain_notices("bob");
        assert_eq!(notices.len(), 1);
        assert_eq!(notices[0].body, "hello bob");
        let (_, unread) = manager
            .comms()
            .read_channel(Some("bob"), &dm, true, 50)
            .unwrap();
        assert_eq!(unread.len(), 1);
    }

    #[test]
    fn absolutize_path_resolves_relative_and_strips_curdir_segments() {
        let cwd = std::env::current_dir().unwrap();
        assert_eq!(
            absolutize_path(Path::new("./cant.sock")).unwrap(),
            cwd.join("cant.sock")
        );
        assert_eq!(
            absolutize_path(Path::new("nested/./cant.sock")).unwrap(),
            cwd.join("nested/cant.sock")
        );
        assert_eq!(
            absolutize_path(Path::new("/tmp/cant.sock")).unwrap(),
            PathBuf::from("/tmp/cant.sock")
        );
    }

    #[tokio::test]
    async fn room_env_cas_guards_create_and_update_over_the_socket() {
        use crate::comms::SessionAdmission;
        use cant_protocol::daemon::{HarnessKind, RoomBindingKind, RoomEnvSnapshot};
        use serde_json::json;

        let manager = test_manager();
        let hub = manager.comms();
        let cwd = Path::new("/workspace/demo");
        let room = hub
            .open_private_room("editor", "author", cwd, Some("drafts"), Default::default())
            .unwrap()
            .id;
        hub.bind_new_session(
            "publisher",
            cwd,
            HarnessKind::Pi,
            None,
            &room,
            SessionAdmission::LocalAdmin,
        )
        .unwrap();
        let snapshot = || hub.room_env_snapshot(Some("editor"), &room).unwrap();
        let cas = |session: &str, expected_rev, text: &str| DaemonRequest::RoomEnvCompareAndSet {
            channel: room.clone(),
            name: "notes".into(),
            value: json!([text]),
            doc: None,
            shared: true,
            expected_rev,
            session_id: Some(session.into()),
        };
        let saved = |response| -> RoomEnvSnapshot {
            match response {
                DaemonResponse::RoomEnv { snapshot } => snapshot,
                other => panic!("expected RoomEnv, got {other:?}"),
            }
        };

        let empty = snapshot();
        for invalid in [
            cas("outsider", None, "denied"),
            cas("editor", Some(0), "zero"),
            cas("editor", Some(1), "missing"),
        ] {
            assert!(matches!(
                rpc(&manager, &invalid).await,
                DaemonResponse::Error { .. }
            ));
            assert_eq!(snapshot(), empty);
        }
        let created = saved(rpc(&manager, &cas("editor", None, "draft")).await);
        let first = &created.bindings[0];
        assert_eq!(first.key, "room/notes");
        assert_eq!(first.owner_session_id, "editor");
        let updated = saved(rpc(&manager, &cas("editor", Some(first.rev), "ready")).await);
        let second = &updated.bindings[0];
        assert_eq!(second.rev, first.rev + 1);
        assert_eq!(
            second.kind,
            RoomBindingKind::Value {
                value: json!(["ready"])
            }
        );

        // An unconditional write from another session invalidates both stale and create-only edits.
        let other = saved(
            rpc(
                &manager,
                &DaemonRequest::RoomEnvSet {
                    channel: room.clone(),
                    name: "notes".into(),
                    value: json!(["published"]),
                    doc: None,
                    shared: true,
                    session_id: Some("publisher".into()),
                },
            )
            .await,
        );
        assert_eq!(other.bindings[0].rev, second.rev + 1);
        for expected in [None, Some(second.rev)] {
            let result = rpc(&manager, &cas("editor", expected, "lost update")).await;
            assert!(
                matches!(result, DaemonResponse::Error { message } if message.contains("Conflict writing 'room/notes'"))
            );
            assert_eq!(snapshot(), other);
        }
    }

    #[tokio::test]
    async fn public_and_private_rooms_create_with_exact_initial_mounts() {
        use cant_protocol::daemon::{ChannelVisibility, ChannelWorkspace};
        let manager = test_manager();
        let neutral = tempfile::tempdir().unwrap();
        let cwd = neutral.path().display().to_string();
        let mut workspaces = Vec::new();
        for n in 0..=2 {
            for private in [false, true] {
                let name = Some(format!("notes-{private}-{n}"));
                let group = Some("  Ideas  ".to_owned());
                let request = if private {
                    DaemonRequest::ChannelOpenPrivate {
                        session_id: "cli-demo".into(),
                        handle: "guide".into(),
                        cwd: cwd.clone(),
                        name,
                        prompts: Default::default(),
                        group,
                        workspaces: Some(workspaces.clone()),
                        ephemeral: false,
                    }
                } else {
                    DaemonRequest::ChannelOpen {
                        session_id: Some("cli-demo".into()),
                        handle: Some("guide".into()),
                        cwd: Some(cwd.clone()),
                        name,
                        prompts: None,
                        group,
                        workspaces: workspaces.clone(),
                        topic: None,
                        message: None,
                        ephemeral: false,
                    }
                };
                let DaemonResponse::ChannelOpened { channel, .. } = rpc(&manager, &request).await
                else {
                    panic!("open failed")
                };
                assert_eq!(channel.visibility == ChannelVisibility::Private, private);
                assert_eq!(channel.group.as_deref(), Some("Ideas"));
                assert_eq!(channel.workspaces, workspaces);
                assert_eq!(channel.workspaces_rev, 0);
            }
            let path = neutral.path().join(format!("repo-{n}"));
            std::fs::create_dir(&path).unwrap();
            workspaces.push(ChannelWorkspace {
                path: path.canonicalize().unwrap().display().to_string(),
                label: Some(format!("Source {n}")),
                added_by: Some("guide".into()),
            });
        }
    }

    #[tokio::test]
    async fn repl_selectors_never_downgrade_or_mix() {
        let manager = test_manager();
        // Send raw keys: going through Value would collapse duplicates.
        for fields in [
            r#""type":"repl", "launch":"demo-launch""#,
            r#""type":"repl", "la\u0075nch":null"#,
            r#""type":"repl", "route":{}"#,
            r#""type":"repl", "workspace_id":"live""#,
            r#""type":"repl_managed_v1""#,
            r#""type":"repl_managed_v1", "launch":"demo-launch", "launch":"other""#,
            r#""type":"repl_managed_v1", "launch":"demo-launch", "route":null"#,
            r#""type":"repl_managed_v1", "launch":"demo-launch", "workspace_id":"live""#,
            r#""type":"repl_room_v1", "route":{"channelId":"ch-1","epoch":"old"}, "launch":"demo-launch""#,
            r#""type":"repl_attached", "workspace_id":"live", "launch":"demo-launch""#,
            r#""type":"repl_attached", "workspace_id":"live", "route":null"#,
        ] {
            let frame = format!(
                r#"{{{fields},"key":{{"sessionId":"visitor","cwd":"/workspace/demo"}},"request":{{"op":"history"}}}}"#
            );
            let DaemonResponse::Error { message } = raw_rpc(&manager, &frame).await else {
                panic!("accepted {fields}");
            };
            assert!(
                message.starts_with("Invalid request:") || message == "Conflicting REPL selectors.",
                "{message}"
            );
            assert!(!message.contains("demo-launch"));
        }
        assert!(manager.list_workspaces().await.is_empty());
    }

    #[tokio::test]
    async fn repl_managed_v1_routes_every_op_even_without_opt_in() {
        let manager = test_manager();
        for op in [
            "eval", "inspect", "search", "describe", "history", "reset", "close",
        ] {
            let mut frame = serde_json::json!({
                "type":"repl_managed_v1", "launch":"demo-launch",
                "key":{"sessionId":"visitor", "cwd":"/workspace/demo"}, "request":{"op":op}
            });
            match op {
                "eval" => frame["request"]["code"] = "21".into(),
                "describe" => frame["request"]["name"] = "demo".into(),
                _ => {}
            }
            assert!(matches!(raw_rpc(&manager, &frame.to_string()).await,
                DaemonResponse::Error { message } if message == "Managed REPL routing is unavailable."));
        }
        assert!(manager.list_workspaces().await.is_empty());
    }

    #[tokio::test]
    async fn repl_room_v1_fails_closed_without_opt_in() {
        use cant_protocol::daemon::{ReplRequest, ReplRoomRoute, ReplRouteEpoch, WorkspaceKey};
        let manager = test_manager();
        let key = WorkspaceKey {
            session_id: "visitor".into(),
            cwd: "/workspace/demo".into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "pi".into(),
            env: Default::default(),
        };
        let request = ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        };
        let scoped = DaemonRequest::ReplRoomV1 {
            key: key.clone(),
            request: request.clone(),
            route: ReplRoomRoute {
                channel_id: "ch-1".into(),
                epoch: ReplRouteEpoch("old".into()),
            },
        };
        assert!(matches!(
            rpc(&manager, &scoped).await,
            DaemonResponse::Error { .. }
        ));
        assert!(manager.list_workspaces().await.is_empty());
        assert!(matches!(
            rpc(&manager, &DaemonRequest::Repl { key, request }).await,
            DaemonResponse::Repl(_)
        ));
    }

    #[tokio::test]
    async fn stale_workspace_id_never_resolves_to_a_replacement_alias() {
        let manager = test_manager();
        let hub = manager.comms();
        let dir = tempfile::tempdir().unwrap();
        let open = |name: &str| {
            hub.open_channel(
                "cli",
                dir.path(),
                crate::comms::OpenChannelOpts {
                    name: Some(name.into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
        };
        let original = open("garden");
        let at = hub
            .archive_channel(None, &original.id, true)
            .unwrap()
            .archived_at
            .unwrap();
        hub.delete_archived("cli", &original.id, "garden", at)
            .unwrap();
        let replacement = open(&original.id);
        assert_ne!(replacement.id, original.id);
        assert_eq!(replacement.workspaces_rev, original.workspaces_rev);
        let updates = hub.subscribe_channel_updates();
        for channel_id in [original.id.clone(), format!("#{}", original.id)] {
            let request = DaemonRequest::ChannelSetWorkspaces {
                channel_id,
                session_id: None,
                workspaces: vec![],
                expected_workspaces_rev: Some(original.workspaces_rev),
            };
            assert!(matches!(
                rpc(&manager, &request).await,
                DaemonResponse::Error { .. }
            ));
        }
        assert!(updates.is_empty());
        assert_eq!(
            hub.channel_summary(None, &replacement.id)
                .unwrap()
                .workspaces_rev,
            0
        );
    }

    #[tokio::test]
    async fn daemon_room_update_and_workspace_rpcs_emit_channel_updated_events() {
        use cant_protocol::daemon::{ChannelVisibility, ChannelWorkspace};

        let manager = test_manager();
        let (sub_srv, sub_cli) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = sub_srv.into_split();
        let shutdown = CancellationToken::new();

        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter {
                session_id: None,
                include_channels: false,
                include_channel_updates: true,
                include_workspace_pool: false,
                include_output: false,
            },
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut sub_reader = BufReader::new(sub_cli);
        let mut line = String::new();
        sub_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        let root = tempfile::tempdir().unwrap();
        let demo = root.path().canonicalize().unwrap().display().to_string();
        let service = format!("{demo}/service");
        std::fs::create_dir(&service).unwrap();
        let open_resp = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: Some("Workbench".into()),
                name: Some("#ws-room".into()),
                topic: Some("multi workspace".into()),
                workspaces: vec![ChannelWorkspace {
                    path: demo.clone(),
                    label: Some("demo".into()),
                    added_by: None,
                }],
                prompts: None,
                message: None,
                session_id: Some("cli-1".into()),
                handle: Some("coord".into()),
                cwd: Some("/workspace/demo".into()),
                ephemeral: false,
            },
        )
        .await;
        match open_resp {
            DaemonResponse::ChannelOpened { channel, .. } => {
                assert_eq!(channel.workspaces.len(), 1);
                assert_eq!(channel.workspaces[0].path, demo);
                assert_eq!(channel.group.as_deref(), Some("Workbench"));
            }
            other => panic!("expected ChannelOpened, got {other:?}"),
        }

        // Expect ChannelUpdated event from open.
        line.clear();
        timeout(Duration::from_secs(1), sub_reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::Event(DaemonEvent::ChannelUpdated { channel, .. }) => {
                assert_eq!(channel.workspaces.len(), 1);
            }
            other => panic!("expected ChannelUpdated, got {other:?}"),
        }

        let patch = |session_id| DaemonRequest::ChannelUpdate {
            group: Some(None),
            hub: None,
            channel: "#ws-room".into(),
            session_id,
            name: None,
            topic: Some("".into()),
            visibility: Some(ChannelVisibility::Private),
            pinned: Some(true),
            ephemeral: None,
        };
        assert!(matches!(
            rpc(&manager, &patch(Some("visitor".into()))).await,
            DaemonResponse::Error { .. }
        ));
        let DaemonResponse::ChannelUpdatedResp { channel: updated } =
            rpc(&manager, &patch(None)).await
        else {
            panic!("local admin update failed");
        };
        assert_eq!(updated.visibility, ChannelVisibility::Private);
        assert!(updated.pinned && updated.topic.is_none() && updated.group.is_none());
        line.clear();
        timeout(Duration::from_secs(1), sub_reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        let DaemonResponse::Event(DaemonEvent::ChannelUpdated {
            channel,
            last_message: None,
        }) = serde_json::from_str(&line).unwrap()
        else {
            panic!("expected a room update without a message");
        };
        assert_eq!(
            serde_json::to_value(channel).unwrap(),
            serde_json::to_value(&updated).unwrap()
        );

        let add_resp = rpc(
            &manager,
            &DaemonRequest::ChannelAddWorkspace {
                channel: "#ws-room".into(),
                path: service.clone(),
                label: Some("svc".into()),
                session_id: Some("cli-1".into()),
            },
        )
        .await;
        match add_resp {
            DaemonResponse::ChannelUpdatedResp { channel } => {
                assert_eq!(channel.workspaces.len(), 2);
            }
            other => panic!("expected ChannelUpdatedResp, got {other:?}"),
        }
        line.clear();
        timeout(Duration::from_secs(1), sub_reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::Event(DaemonEvent::ChannelUpdated { channel, .. }) => {
                assert_eq!(channel.workspaces.len(), 2);
            }
            other => panic!("expected ChannelUpdated after add, got {other:?}"),
        }

        let rm_resp = rpc(
            &manager,
            &DaemonRequest::ChannelRemoveWorkspace {
                channel: "#ws-room".into(),
                path: format!("{service}/"),
                session_id: Some("cli-1".into()),
            },
        )
        .await;
        match rm_resp {
            DaemonResponse::ChannelUpdatedResp { channel } => {
                assert_eq!(channel.workspaces.len(), 1);
            }
            other => panic!("expected ChannelUpdatedResp, got {other:?}"),
        }

        let set = DaemonRequest::ChannelSetWorkspaces {
            channel_id: updated.id,
            session_id: Some("cli-1".into()),
            workspaces: Vec::new(),
            expected_workspaces_rev: Some(2),
        };
        let DaemonResponse::ChannelUpdatedResp { channel } = rpc(&manager, &set).await else {
            panic!("set failed")
        };
        assert!(channel.workspaces.is_empty());
        assert_eq!(channel.workspaces_rev, 3);
        assert!(matches!(
            rpc(&manager, &set).await,
            DaemonResponse::Error { .. }
        ));
        // The queued remove may already show the latest summary, but set emits its own event.
        for _ in 0..2 {
            line.clear();
            timeout(Duration::from_secs(1), sub_reader.read_line(&mut line))
                .await
                .unwrap()
                .unwrap();
        }
        let DaemonResponse::Event(DaemonEvent::ChannelUpdated { channel: live, .. }) =
            serde_json::from_str(&line).unwrap()
        else {
            panic!("expected set event")
        };
        assert_eq!(live.workspaces_rev, 3);

        let close_resp = rpc(
            &manager,
            &DaemonRequest::ChannelClose {
                channel: "#ws-room".into(),
                summary: Some("wrapped up".into()),
                session_id: Some("cli-1".into()),
            },
        )
        .await;
        match close_resp {
            DaemonResponse::ChannelUpdatedResp { channel } => {
                assert!(channel.closed);
                assert_eq!(channel.summary.as_deref(), Some("wrapped up"));
            }
            other => panic!("expected ChannelUpdatedResp on close, got {other:?}"),
        }

        shutdown.cancel();
        let _ = sub_task.await;
    }

    #[tokio::test]
    async fn adapter_rejects_stamped_legacy_and_unavailable_managed_attaches() {
        let manager = test_manager();
        let legacy = r#"{"type":"attach_adapter","adapter_id":"bridge","session_id":"visitor","scope":"global","extra":{"launch":"nested"}}"#;
        assert!(matches!(
            raw_rpc(&manager, legacy).await,
            DaemonResponse::AdapterAttached { .. }
        ));
        for frame in [
            legacy.replace("\"extra\"", r#""launch":"demo-launch","extra""#),
            legacy.replace("\"extra\"", r#""la\u0075nch":null,"extra""#),
            r#"{"type":"attach_managed_v1","session_id":"visitor","launch":"demo-launch","adapter_id":"bridge","scope":"session","private_room_aware":true,"capabilities":[]}"#.into(),
        ] {
            assert!(matches!(raw_rpc(&manager, &frame).await, DaemonResponse::Error { message } if !message.contains("demo-launch")));
        }
    }

    const DEMO_ATTACH: &[u8] = b"{\"type\":\"attach_adapter\",\"adapter_id\":\"bridge\",\"session_id\":\"visitor\",\"worker_driver\":\"demo\"}\n";

    #[tokio::test]
    async fn adapter_preserves_partial_reply_across_output_and_refuses_crossed_updates() {
        let manager = test_manager();
        let (server, client) = UnixStream::pair().unwrap();
        let (reader, mut writer) = client.into_split();
        let mut lines = BufReader::new(reader).lines();
        let reply =
            "{\"type\":\"adapter_result\",\"call_id\":\"one\",\"ok\":true,\"value\":\"é\"}\n";
        let (head, tail) = reply.as_bytes().split_at(reply.find('é').unwrap() + 1);
        writer.write_all(DEMO_ATTACH).await.unwrap();
        writer.write_all(head).await.unwrap();
        let task = tokio::spawn(handle_client(
            server,
            manager.clone(),
            CancellationToken::new(),
        ));
        timeout(Duration::from_secs(2), async {
            let ack = lines.next_line().await.unwrap().unwrap();
            assert!(matches!(serde_json::from_str(&ack).unwrap(), DaemonResponse::AdapterAttached { .. }));
            let adapter = manager.adapters().driver_adapter("demo").unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel();
            adapter.pending_caps.lock().unwrap().insert("one".into(), tx);
            adapter.outbound.try_send(DaemonResponse::Ok).unwrap();
            let output = lines.next_line().await.unwrap().unwrap();
            assert!(matches!(serde_json::from_str(&output).unwrap(), DaemonResponse::Ok));
            writer.write_all(tail).await.unwrap();
            assert_eq!(rx.await.unwrap().unwrap(), "é");

            writer.write_all(b"{\"type\":\"update_managed_capabilities_v1\",\"revision\":1,\"capabilities\":[]}\n").await.unwrap();
            let error = lines.next_line().await.unwrap().unwrap();
            assert!(matches!(serde_json::from_str(&error).unwrap(), DaemonResponse::Error {..}));
            assert!(lines.next_line().await.unwrap().is_none());
            task.await.unwrap();
            assert!(manager.adapters().driver_adapter("demo").is_none());
        }).await.unwrap();
    }

    #[tokio::test]
    async fn adapter_blocked_first_ack_is_cancellable_and_fails_pending_calls() {
        let manager = test_manager();
        let (server, _unread) = UnixStream::pair().unwrap();
        server.writable().await.unwrap();
        // Fill the socket before attachment so even the first ACK has to wait.
        while server.try_write(&[0; 8192]).is_ok() {}
        let (reader, mut writer) = server.into_split();
        let stop = CancellationToken::new();
        let serving = run_adapter_connection(
            serde_json::from_slice(DEMO_ATTACH).unwrap(),
            DEMO_ATTACH,
            BufReader::new(reader),
            &mut writer,
            &manager,
            &stop,
        );
        tokio::pin!(serving);
        tokio::select! {
            biased;
            _ = &mut serving => panic!("attachment unexpectedly ended"),
            _ = std::future::ready(()) => {}
        }
        let adapter = manager.adapters().driver_adapter("demo").unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        adapter
            .pending_caps
            .lock()
            .unwrap()
            .insert("one".into(), tx);
        stop.cancel();
        timeout(Duration::from_secs(2), serving)
            .await
            .unwrap()
            .unwrap();
        assert!(manager.adapters().driver_adapter("demo").is_none());
        assert!(rx.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn rotation_policy_v1_socket_negotiates_and_uses_adapter_result() {
        use serde_json::{json, Value};

        let manager = test_manager();
        let (server, client) = UnixStream::pair().unwrap();
        let task = tokio::spawn(handle_client(
            server,
            manager.clone(),
            CancellationToken::new(),
        ));
        timeout(Duration::from_secs(2), async {
            let (reader, mut writer) = client.into_split();
            let mut lines = BufReader::new(reader).lines();
            let attach = json!({
                "type":"attach_adapter", "adapter_id":"bridge", "session_id":"visitor",
                "scope":"global", "rotation_policy_v1":true
            });
            writer.write_all(format!("{attach}\n").as_bytes()).await.unwrap();
            let ack: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(ack, json!({"type":"adapter_attached", "adapter_id":"bridge", "rotation_policy_v1":true}));

            for error in [None, Some("declined")] {
                let decision = manager.adapters().request_rotation("demo", "ch-1", "pi", 72_000, 100_000, 80).unwrap();
                let frame: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                let id = frame["call_id"].as_str().unwrap();
                assert_eq!(frame, json!({
                    "type":"rotation_policy_v1", "call_id":id, "session_id":"demo", "channel_id":"ch-1",
                    "driver":"pi", "used_tokens":72_000, "effective_window":100_000, "threshold":80
                }));
                let mut reply = json!({"type":"adapter_result", "call_id":id, "ok":true, "value":{"rotate":true}});
                if let Some(message) = error {
                    reply["error"] = json!(message);
                }
                writer.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
                assert_eq!(decision.await, error.is_none());
            }
            drop(writer);
            task.await.unwrap();
        }).await.unwrap();
    }

    #[tokio::test]
    async fn global_adapter_connection_attaches_and_cleans_up_on_disconnect() {
        use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};

        let manager = test_manager();
        let (server, client) = UnixStream::pair().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(handle_client(
            server,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let (r, mut w) = client.into_split();
        let req = DaemonRequest::AttachAdapter {
            rotation_policy_v1: false,
            private_room_aware: true,
            adapter_id: "global-bridge".into(),
            session_id: "bridge-host".into(),
            scope: AdapterScope::Global,
            capabilities: vec![ExternalCapabilitySpec {
                tool_name: "ext_ping".into(),
                api_path: vec!["ext".into(), "ping".into()],
                description: "global ping".into(),
                params_schema: serde_json::json!({ "type": "object" }),
                result_schema: serde_json::json!({ "type": "object" }),
                positional: None,
            }],
            worker_driver: None,
        };
        let payload = format!("{}\n", serde_json::to_string(&req).unwrap());
        w.write_all(payload.as_bytes()).await.unwrap();

        let mut reader = BufReader::new(r);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::AdapterAttached { .. }
        ));
        assert!(!line.contains("rotation_policy_v1"));

        // Visible from any unrelated session while connected.
        assert_eq!(
            manager
                .adapters()
                .capabilities_for_session("other-session")
                .len(),
            1
        );

        // Dropping the adapter socket disconnects and cleans up the global adapter.
        drop(w);
        drop(reader);
        timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert!(manager
            .adapters()
            .capabilities_for_session("other-session")
            .is_empty());
    }

    #[tokio::test]
    async fn adapter_attach_and_update_report_rejected_invalid_capabilities() {
        use cant_protocol::daemon::{AdapterScope, ExternalCapabilitySpec};

        let manager = test_manager();
        let shutdown = CancellationToken::new();
        let (server, client) = UnixStream::pair().unwrap();
        let task = tokio::spawn(handle_client(
            server,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let (r, mut w) = client.into_split();
        let attach = DaemonRequest::AttachAdapter {
            rotation_policy_v1: true,
            private_room_aware: true,
            adapter_id: "emu-ui".into(),
            session_id: "emu-user".into(),
            scope: AdapterScope::Global,
            capabilities: vec![
                ExternalCapabilitySpec {
                    tool_name: "ui/get-state".into(),
                    api_path: vec!["ui".into(), "get-state".into()],
                    description: "bad hyphen".into(),
                    params_schema: serde_json::json!({ "type": "object" }),
                    result_schema: serde_json::json!({ "type": "object" }),
                    positional: None,
                },
                ExternalCapabilitySpec {
                    tool_name: "ui/split".into(),
                    api_path: vec!["ui".into(), "split".into()],
                    description: "valid".into(),
                    params_schema: serde_json::json!({ "type": "object" }),
                    result_schema: serde_json::json!({ "type": "object" }),
                    positional: None,
                },
            ],
            worker_driver: None,
        };
        w.write_all(format!("{}\n", serde_json::to_string(&attach).unwrap()).as_bytes())
            .await
            .unwrap();

        let mut reader = BufReader::new(r);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::AdapterAttached {
                rotation_policy_v1: false,
                adapter_id,
                rejected_capabilities,
            } => {
                assert_eq!(adapter_id, "emu-ui");
                assert_eq!(rejected_capabilities.len(), 1);
                assert_eq!(rejected_capabilities[0].tool_name, "ui/get-state");
            }
            other => panic!("expected AdapterAttached, got {other:?}"),
        }

        // Only the valid capability is visible.
        let caps = manager.adapters().capabilities_for_session("any");
        assert_eq!(caps.len(), 1);
        assert_eq!(caps[0].meta().tool_name, "ui/split");

        // UpdateCapabilities with an invalid spec returns an explicit Error frame.
        let update = DaemonRequest::UpdateCapabilities {
            capabilities: vec![ExternalCapabilitySpec {
                tool_name: "ui/set-chrome".into(),
                api_path: vec!["ui".into(), "set-chrome".into()],
                description: "bad hyphen".into(),
                params_schema: serde_json::json!({ "type": "object" }),
                result_schema: serde_json::json!({ "type": "object" }),
                positional: None,
            }],
        };
        w.write_all(format!("{}\n", serde_json::to_string(&update).unwrap()).as_bytes())
            .await
            .unwrap();
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        match serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap() {
            DaemonResponse::Error { message } => {
                assert!(message.contains("ui/set-chrome"), "{message}");
            }
            other => panic!("expected Error response, got {other:?}"),
        }

        drop(w);
        drop(reader);
        timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn daemon_env_filter_strips_ephemeral_vars_and_keeps_user_toolchain_vars() {
        let mut cmd = std::process::Command::new("demo");
        cmd.env("CANT_REPL_LAUNCH", "demo-launch");
        strip_ephemeral_daemon_env(&mut cmd);
        assert!(cmd
            .get_envs()
            .any(|(key, value)| key == "CANT_REPL_LAUNCH" && value.is_none()));
        for stripped in [
            "CARGO_TARGET_DIR",
            "CARGO_BUILD_TARGET_DIR",
            "CARGO_MANIFEST_DIR",
            "CARGO_MANIFEST_PATH",
            "CARGO_CRATE_NAME",
            "CARGO_PRIMARY_PACKAGE",
            "CARGO_MAKEFLAGS",
            "CARGO_ENCODED_RUSTFLAGS",
            "CARGO_PKG_NAME",
            "CARGO_BIN_EXE_cant",
            "BEAVER_RUN_ID",
            "BEAVER_RESULT_FILE",
            "VIRTUAL_ENV",
            "CANT_WORKER",
            "CANT_AGY_CWD",
            "CANT_MCP_CWD",
            "CANT_REPL_GUEST",
            "CANT_WORKER_SESSION_ID",
        ] {
            assert!(
                should_strip_daemon_env(stripped),
                "expected {stripped} to be stripped"
            );
        }

        for kept in [
            "PATH",
            "HOME",
            "CARGO_HOME",
            "RUSTUP_HOME",
            "XDG_RUNTIME_DIR",
            "TMPDIR",
            "TOKIO_WORKER_THREADS",
            "CANT_CONFIG",
            "CANT_SOCKET",
        ] {
            assert!(
                !should_strip_daemon_env(kept),
                "expected {kept} to be preserved"
            );
        }
    }

    #[tokio::test]
    async fn channel_updates_subscription_emits_accessible_lifecycle_and_isolates_dms() {
        let manager = test_manager();
        let cwd = std::path::Path::new("/workspace/demo");
        manager
            .comms()
            .announce("alice", cwd, Some("alice"), None, None)
            .unwrap();
        manager
            .comms()
            .announce("bob", cwd, Some("bob"), None, None)
            .unwrap();
        manager
            .comms()
            .announce("carol", cwd, Some("carol"), None, None)
            .unwrap();

        let (server, client) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = server.into_split();
        let shutdown = CancellationToken::new();
        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter {
                session_id: Some("carol".into()),
                include_channels: false,
                include_channel_updates: true,
                include_workspace_pool: false,
                include_output: false,
            },
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));

        let mut reader = BufReader::new(client);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(&line).unwrap(),
            DaemonResponse::Ok
        ));

        // A private room and its updates must not be visible in a scoped subscription.
        let (server, client) = UnixStream::pair().unwrap();
        let task = tokio::spawn(handle_client(
            server,
            Arc::clone(&manager),
            shutdown.clone(),
        ));
        let req = DaemonRequest::ChannelOpenPrivate {
            group: None,
            workspaces: None,
            session_id: "alice".into(),
            handle: "alice".into(),
            cwd: "/workspace/demo".into(),
            name: Some("design".into()),
            prompts: Default::default(),
            ephemeral: false,
        };
        let DaemonResponse::ChannelOpened {
            channel,
            message: None,
            ..
        } = exchange_on_stream(client, &req).await.unwrap()
        else {
            panic!("expected a new private room")
        };
        assert_eq!(
            channel.visibility,
            cant_protocol::daemon::ChannelVisibility::Private
        );
        task.await.unwrap();
        manager
            .comms()
            .send_message("alice", cwd, &channel.id, "draft".into())
            .unwrap();
        assert!(manager
            .comms()
            .peek_channel(Some("carol"), &channel.id, 1)
            .is_err());
        assert!(manager.comms().can_access_channel(None, &channel.id));

        // Private DM between alice and bob must NOT leak to carol.
        let dm = manager
            .comms()
            .open_channel(
                "alice",
                cwd,
                crate::comms::OpenChannelOpts {
                    to: Some("bob".into()),
                    message: Some("secret".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let _ = dm;

        // Public room opened by alice and messaged by bob IS visible to carol.
        let room_id = manager
            .comms()
            .open_channel(
                "alice",
                cwd,
                crate::comms::OpenChannelOpts {
                    name: Some("ops".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        manager
            .comms()
            .send_message("bob", cwd, &room_id, "deploy ready".into())
            .unwrap();
        manager
            .comms()
            .close_channel("alice", &room_id, Some("done".into()))
            .unwrap();

        let mut events = Vec::new();
        for _ in 0..3 {
            line.clear();
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                reader.read_line(&mut line),
            )
            .await
            .expect("expected ChannelUpdated event")
            .unwrap();
            match serde_json::from_str::<DaemonResponse>(&line).unwrap() {
                DaemonResponse::Event(DaemonEvent::ChannelUpdated {
                    channel,
                    last_message,
                }) => events.push((channel, last_message)),
                other => panic!("expected ChannelUpdated, got {other:?}"),
            }
        }

        assert_eq!(events[0].0.id, room_id);
        assert_eq!(events[0].0.name.as_deref(), Some("ops"));
        assert!(events[0].1.is_none());

        assert_eq!(events[1].0.id, room_id);
        assert_eq!(events[1].0.message_count, 1);
        assert_eq!(
            events[1].1.as_ref().map(|m| m.body.as_str()),
            Some("deploy ready")
        );

        assert_eq!(events[2].0.id, room_id);
        assert!(events[2].0.closed);

        shutdown.cancel();
        let _ = sub_task.await;
    }

    #[tokio::test]
    async fn channel_prompts_rpc_sets_updates_and_clears_prompts() {
        let manager = test_manager();
        let open_resp = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: Some("#prompted".into()),
                topic: None,
                workspaces: Vec::new(),
                prompts: Some(cant_protocol::daemon::RoomPrompts {
                    common: Some("  shared guidance  ".into()),
                    steward: Some("steward guidance".into()),
                    peer: Some("   ".into()),
                }),
                message: None,
                session_id: Some("cli-1".into()),
                handle: Some("coord".into()),
                cwd: Some("/workspace/demo".into()),
                ephemeral: false,
            },
        )
        .await;
        match open_resp {
            DaemonResponse::ChannelOpened { channel, .. } => {
                assert_eq!(
                    channel.prompts,
                    Some(cant_protocol::daemon::RoomPrompts {
                        common: Some("shared guidance".into()),
                        steward: Some("steward guidance".into()),
                        peer: None,
                    })
                );
            }
            other => panic!("expected ChannelOpened, got {other:?}"),
        }

        let set_resp = rpc(
            &manager,
            &DaemonRequest::ChannelSetPrompts {
                channel: "#prompted".into(),
                prompts: Some(cant_protocol::daemon::RoomPrompts {
                    common: Some("updated common".into()),
                    steward: None,
                    peer: Some("peer guidance".into()),
                }),
                session_id: Some("cli-1".into()),
            },
        )
        .await;
        match set_resp {
            DaemonResponse::ChannelUpdatedResp { channel } => {
                assert_eq!(
                    channel.prompts,
                    Some(cant_protocol::daemon::RoomPrompts {
                        common: Some("updated common".into()),
                        steward: None,
                        peer: Some("peer guidance".into()),
                    })
                );
            }
            other => panic!("expected ChannelUpdatedResp, got {other:?}"),
        }

        let clear_resp = rpc(
            &manager,
            &DaemonRequest::ChannelSetPrompts {
                channel: "#prompted".into(),
                prompts: None,
                session_id: Some("cli-1".into()),
            },
        )
        .await;
        match clear_resp {
            DaemonResponse::ChannelUpdatedResp { channel } => {
                assert!(channel.prompts.is_none());
            }
            other => panic!("expected ChannelUpdatedResp on clear, got {other:?}"),
        }
    }

    fn restored_session() -> (tempfile::TempDir, Arc<ReplManager>) {
        restored_session_with(Arc::new(StubLang))
    }

    pub(super) fn restored_session_with(
        language: Arc<dyn crate::language::GuestLanguage>,
    ) -> (tempfile::TempDir, Arc<ReplManager>) {
        use crate::config::PersistenceConfig;
        use crate::store::{SessionRow, StateStore, StoreOp};
        use cant_protocol::daemon::{AgentRole, SessionStatus, SessionSummary};

        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..PersistenceConfig::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        {
            let (store, _) = StateStore::open(&cfg).unwrap();
            store.send(StoreOp::UpsertSession(Box::new(SessionRow {
                repl_guest: Some(language.identity().id.parse().unwrap()),
                summary: SessionSummary {
                    id: "sess_dead".into(),
                    channel_id: None,
                    parent_session_id: None,
                    driver: "pi".into(),
                    cwd: "/workspace/demo".into(),
                    model: None,
                    available_models: Vec::new(),
                    handle: Some("dead-pi".into()),
                    role: AgentRole::Peer,
                    status: SessionStatus::Stopped,
                    last_error: None,
                    resume_mode: None,
                    interrupted_turn_seq: None,
                    last_turn_metrics: None,
                    context_usage: None,
                    active_checkpoint_id: None,
                    auto_rotate_percent: None,
                    last_checkpoint_stats: None,
                },
                daemon_epoch_id: Some(store.daemon_epoch_id().to_string()),
                driver_handle_json: None,
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                checkpoint_seed_pending: false,
                next_turn_seq: 0,
                created_at: 100,
                updated_at: 100,
            })));
            store.flush();
            store.shutdown();
        }

        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let manager = Arc::new(ReplManager::with_store(
            language,
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            store,
        ));
        (dir, manager)
    }

    #[tokio::test]
    async fn guest_boundary_rejected_eval_does_not_touch_restored_session() {
        let (_dir, manager) = restored_session();
        let sessions = manager.sessions();
        let mut events = sessions.subscribe_events();
        let mut key: cant_protocol::daemon::WorkspaceKey =
            serde_json::from_value(serde_json::json!({
                "sessionId": "sess_dead", "cwd": "/workspace/demo", "language": "monty"
            }))
            .unwrap();
        let request = cant_protocol::daemon::ReplRequest::Eval {
            code: "answer = 42".into(),
            inputs: Default::default(),
            tool_summary: None,
        };
        for call in [
            DaemonRequest::Repl {
                key: key.clone(),
                request: request.clone(),
            },
            DaemonRequest::ReplAttached {
                key: key.clone(),
                request: request.clone(),
                workspace_id: "old-workspace".into(),
            },
        ] {
            assert!(matches!(rpc(&manager, &call).await,
                DaemonResponse::Error { message } if message.contains("Requested REPL language")));
        }
        assert!(manager.list_workspaces().await.is_empty());

        // The session ID and language survive a restart, but the workspace ID does not.
        key.language = "janet".into();
        key.disabled_namespaces = vec!["files".into()];
        let history = cant_protocol::daemon::ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        };
        let workspace_id = manager
            .run(key.clone(), history.clone())
            .await
            .unwrap()
            .workspace_id;
        for (id, disabled, expected) in [
            (
                uuid::Uuid::new_v4().to_string(),
                "files",
                "no longer exists",
            ),
            (
                workspace_id.clone(),
                "system",
                "incompatible disabled namespaces",
            ),
        ] {
            let mut attached = key.clone();
            attached.disabled_namespaces = vec![disabled.into()];
            let call = DaemonRequest::ReplAttached {
                key: attached,
                request: request.clone(),
                workspace_id: id,
            };
            assert!(matches!(rpc(&manager, &call).await,
                DaemonResponse::Error { message } if message.contains(expected)));
        }
        manager.store().flush();
        let rows = sessions.session_activities("sess_dead", 10).unwrap();
        assert!(
            events.is_empty() && rows.is_empty(),
            "events: {}, records: {}",
            events.len(),
            rows.len()
        );

        // A compatible attachment inherits the workspace restrictions. Both RPCs
        // emit exactly one start and one persisted completion, with matching IDs.
        let mut attached = key.clone();
        attached.disabled_namespaces.clear();
        for call in [
            DaemonRequest::Repl {
                key,
                request: history.clone(),
            },
            DaemonRequest::ReplAttached {
                key: attached,
                request: history,
                workspace_id,
            },
        ] {
            assert!(
                matches!(rpc(&manager, &call).await, DaemonResponse::Repl(reply) if !reply.is_error)
            );
            let mut activity = |running| {
                let (
                    _,
                    DaemonEvent::SessionActivity {
                        active,
                        call_id: Some(call_id),
                        ..
                    },
                ) = events.try_recv().unwrap()
                else {
                    panic!("expected REPL activity");
                };
                assert_eq!(active, running);
                call_id
            };
            let id = activity(true);
            assert_eq!(activity(false), id);
            assert!(events.is_empty());
            manager.store().flush();
            let rows = sessions.session_activities("sess_dead", 10).unwrap();
            assert_eq!(
                rows.iter()
                    .filter(|row| row.call_id.as_ref() == Some(&id))
                    .count(),
                1
            );
        }
        manager.store().shutdown();
    }

    #[tokio::test]
    async fn session_remove_rpc_deletes_session_and_broadcasts_removed() {
        let (_dir, manager) = restored_session();
        let store = manager.store();
        let (sub_srv, sub_cli) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = sub_srv.into_split();
        let shutdown = CancellationToken::new();
        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter {
                session_id: None,
                include_channels: false,
                include_channel_updates: false,
                include_workspace_pool: false,
                include_output: false,
            },
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));
        let mut sub_reader = BufReader::new(sub_cli);
        let mut line = String::new();
        sub_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        let set_resp = rpc(
            &manager,
            &DaemonRequest::SessionSetModel {
                session_id: "sess_dead".into(),
                driver: None,
                model: "fixture-switched".into(),
                force: true,
            },
        )
        .await;
        assert!(matches!(
            set_resp,
            DaemonResponse::SessionModelSet {
                ref session,
                mode: cant_protocol::daemon::ModelSwitchMode::DeferredOnWake,
            } if session.id == "sess_dead" && session.model.as_deref() == Some("fixture-switched")
        ));

        line.clear();
        timeout(Duration::from_secs(2), sub_reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Event(DaemonEvent::SessionUpdated { ref session })
                if session.id == "sess_dead"
                    && session.model.as_deref() == Some("fixture-switched")
        ));

        let resp = rpc(
            &manager,
            &DaemonRequest::SessionRemove {
                session_id: "sess_dead".into(),
            },
        )
        .await;
        assert!(matches!(resp, DaemonResponse::Ok));

        line.clear();
        timeout(Duration::from_secs(2), sub_reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Event(DaemonEvent::SessionRemoved { ref session_id })
                if session_id == "sess_dead"
        ));

        let missing = rpc(
            &manager,
            &DaemonRequest::SessionRemove {
                session_id: "sess_dead".into(),
            },
        )
        .await;
        assert!(matches!(missing, DaemonResponse::Error { .. }));

        shutdown.cancel();
        let _ = sub_task.await;
        store.flush();
        store.shutdown();
    }

    #[tokio::test]
    async fn duplicate_daemon_startup_fails_fast_before_manager_factory() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();

        // 1. Existing daemon holding DaemonSocketGuard (`<sock>.lock` + listener).
        let sock_locked = dir.path().join("locked.sock");
        let guard = DaemonSocketGuard::bind(&sock_locked)
            .await
            .expect("bind first");
        let called = Arc::new(AtomicBool::new(false));
        let called_flag = Arc::clone(&called);
        let err = run_daemon_with(&sock_locked, move || {
            called_flag.store(true, Ordering::SeqCst);
            Ok(test_manager())
        })
        .await
        .expect_err("duplicate daemon must fail");
        assert!(
            !called.load(Ordering::SeqCst),
            "manager factory must not run when daemon lock is held"
        );
        assert!(
            err.contains("already running"),
            "unexpected duplicate error: {err}"
        );
        guard.cleanup().expect("cleanup first guard");

        // 2. Legacy daemon listening on the socket without `<sock>.lock`.
        let sock_legacy = dir.path().join("legacy.sock");
        let legacy_listener = UnixListener::bind(&sock_legacy).expect("bind legacy listener");
        let called_flag = Arc::clone(&called);
        let err = run_daemon_with(&sock_legacy, move || {
            called_flag.store(true, Ordering::SeqCst);
            Ok(test_manager())
        })
        .await
        .expect_err("duplicate against legacy listener must fail");
        assert!(
            !called.load(Ordering::SeqCst),
            "manager factory must not run when socket is already listening"
        );
        assert!(
            err.contains("already listening"),
            "unexpected legacy listener error: {err}"
        );
        drop(legacy_listener);
        let _ = std::fs::remove_file(&sock_legacy);

        // 3. Factory failure releases both the freshly bound socket and `<sock>.lock`.
        let sock_fail = dir.path().join("factory-fail.sock");
        let err = run_daemon_with(&sock_fail, || Err("simulated store failure".into()))
            .await
            .expect_err("factory error must propagate");
        assert!(
            err.contains("simulated store failure"),
            "unexpected factory error: {err}"
        );
        assert!(
            !sock_fail.exists(),
            "socket should be unlinked when manager factory fails"
        );
        // Retry briefly in case a parallel test thread forked before execve while
        // `sock_fail.lock` was open (O_CLOEXEC clears on execve).
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        let rebound = loop {
            match DaemonSocketGuard::bind(&sock_fail).await {
                Ok(g) => break g,
                Err(e) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    let _ = e;
                }
                Err(e) => panic!("rebind after factory failure: {e}"),
            }
        };
        rebound.cleanup().expect("cleanup rebound guard");
    }

    #[tokio::test]
    async fn daemon_status_snapshot_reports_workspaces_and_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("status.sock");
        let mgr = test_manager();
        mgr.store().record_restart(crate::store::RestartEvent {
            reason: cant_protocol::daemon::RestartReason::BudgetEvaluations,
            session_id: "sess_demo".into(),
            cwd: "/workspace/demo".into(),
            evaluations: 10_000,
            source_bytes: 4096,
            timestamp_ms: 1_234,
        });
        let server = tokio::spawn({
            let sock = sock.clone();
            async move { run_daemon(&sock, mgr).await }
        });
        for _ in 0..50 {
            if matches!(
                send_daemon_request_if_running(&sock, &DaemonRequest::Ping).await,
                Ok(Some(DaemonResponse::Pong { .. }))
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let resp = send_daemon_request(&sock, &DaemonRequest::Status)
            .await
            .expect("status request");
        match resp {
            DaemonResponse::Status { status } => {
                assert_eq!(status.repl_restarts.budget_evaluations, 1);
                assert_eq!(status.repl_restarts.total, 1);
                assert_eq!(status.repl_restarts.last_restart_at_ms, Some(1_234));
            }
            other => panic!("unexpected response: {other:?}"),
        }

        let _ = send_daemon_request(&sock, &DaemonRequest::Shutdown).await;
        let _ = server.await;
    }

    #[test]
    fn language_override_rejects_conflicting_or_invalid_values() {
        use std::ffi::OsStr;
        assert!(check_language_override(GuestId::Monty, None).is_ok());
        assert!(check_language_override(GuestId::Monty, Some(OsStr::new(""))).is_ok());
        assert!(check_language_override(GuestId::Monty, Some(OsStr::new("  "))).is_ok());
        assert!(check_language_override(GuestId::Monty, Some(OsStr::new("monty"))).is_ok());

        let conflict =
            check_language_override(GuestId::Monty, Some(OsStr::new("janet"))).unwrap_err();
        assert!(conflict.contains("CANT_LANGUAGE"));
        assert!(conflict.contains("janet"));

        let bogus = check_language_override(GuestId::Janet, Some(OsStr::new("steel"))).unwrap_err();
        assert!(bogus.contains("CANT_LANGUAGE"));

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            assert!(
                check_language_override(GuestId::Janet, Some(OsStr::from_bytes(b"\xff"))).is_err()
            );
        }
    }

    #[tokio::test]
    async fn set_guest_language_validates_preflights_preserves_config_and_handles_noop() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        let socket = dir.path().join("cant.sock");
        let cfg_path = dir.path().join("config.json");
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir(&bin_dir).unwrap();
        let fake_exe = bin_dir.join("cant");
        std::fs::write(&fake_exe, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&fake_exe, std::fs::Permissions::from_mode(0o700)).unwrap();

        let initial = serde_json::json!({
            "language": "monty",
            "persistence": { "enabled": true, "dataDir": data },
            "pool": { "sccache": "auto" },
            "models": { "default": "demo" },
            "customFutureKey": { "keep": true }
        });
        std::fs::write(&cfg_path, serde_json::to_string_pretty(&initial).unwrap()).unwrap();

        let (store, _) = crate::store::StateStore::open(&crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(data.clone()),
            ..Default::default()
        })
        .unwrap();
        let mgr = Arc::new(
            ReplManager::with_store(
                Arc::new(crate::language::StubMontyLang),
                Arc::new(crate::capability::CapabilityCatalog::new()),
                Arc::new(crate::adapter::AdapterHub::new()),
                Arc::new(crate::jobs::JobManager::new(Arc::new(
                    crate::jobs::driver::WorkerDriverRegistry::new(),
                ))),
                Arc::new(store),
            )
            .with_pool_config(CantConfig::load_from(&cfg_path)),
        );
        mgr.sessions().daemon_socket.set(socket.clone()).unwrap();

        // 1. Invalid language rejected without touching config.json.
        let before = std::fs::read_to_string(&cfg_path).unwrap();
        let err = set_guest_language_with(
            &mgr,
            None,
            "steel".into(),
            true,
            None,
            None,
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap_err();
        assert!(err.contains("Steel"));
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

        // 2. Conflicting CANT_LANGUAGE rejected without touching config.json.
        let err = set_guest_language_with(
            &mgr,
            None,
            "janet".into(),
            true,
            None,
            Some("monty".into()),
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap_err();
        assert!(err.contains("CANT_LANGUAGE"));
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

        // 3. A missing sibling runner fails preflight BEFORE mutating config.json.
        for guest in ["janet", "psychoscript"] {
            let err = set_guest_language_with(
                &mgr,
                None,
                guest.into(),
                true,
                None,
                None,
                || Ok(fake_exe.clone()),
                None,
            )
            .await
            .unwrap_err();
            assert!(
                err.contains(&format!("cant-{guest}-runner")),
                "unexpected error: {err}"
            );
            assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);
        }

        // 4. No-op switch to active language succeeds without restart or write.
        let resp = set_guest_language_with(
            &mgr,
            None,
            "monty".into(),
            true,
            None,
            None,
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            resp,
            DaemonResponse::GuestLanguageSet {
                ref language,
                ref previous,
                restart_scheduled: false,
                active_turns: 0,
            } if language == "monty" && previous == "monty"
        ));

        // 5. With a valid sibling cant-janet-runner, switching to janet (restart: false)
        //    atomically updates ONLY "language" and preserves all existing keys.
        let fake_janet_runner = bin_dir.join("cant-janet-runner");
        std::fs::write(&fake_janet_runner, b"runner-fixture").unwrap();
        std::fs::set_permissions(&fake_janet_runner, std::fs::Permissions::from_mode(0o700))
            .unwrap();
        let resp = set_guest_language_with(
            &mgr,
            None,
            "janet".into(),
            false,
            None,
            None,
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            resp,
            DaemonResponse::GuestLanguageSet {
                ref language,
                ref previous,
                restart_scheduled: false,
                active_turns: 0,
            } if language == "janet" && previous == "monty"
        ));
        let after: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
        assert_eq!(after["language"], "janet");
        assert_eq!(after["persistence"], initial["persistence"]);
        assert_eq!(after["pool"], initial["pool"]);
        assert_eq!(after["models"], initial["models"]);
        assert_eq!(after["customFutureKey"], initial["customFutureKey"]);

        // 6. Calling again with restart: true schedules restart even though config already says janet.
        let resp = set_guest_language_with(
            &mgr,
            None,
            "janet".into(),
            true,
            Some(5),
            None,
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            resp,
            DaemonResponse::GuestLanguageSet {
                ref language,
                ref previous,
                restart_scheduled: true,
                active_turns: 0,
            } if language == "janet" && previous == "monty"
        ));
        assert!(mgr.sessions().wait_stopping().await);
    }

    #[tokio::test]
    async fn set_guest_language_rejects_janet_when_persistence_disabled_without_mutating_config() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("cant.sock");
        let cfg_path = dir.path().join("config.json");
        let bin_dir = dir.path().join("bin");
        std::fs::create_dir(&bin_dir).unwrap();
        let fake_exe = bin_dir.join("cant");
        std::fs::write(&fake_exe, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&fake_exe, std::fs::Permissions::from_mode(0o700)).unwrap();
        let fake_janet = bin_dir.join("cant-janet-runner");
        std::fs::write(&fake_janet, b"runner").unwrap();
        std::fs::set_permissions(&fake_janet, std::fs::Permissions::from_mode(0o700)).unwrap();

        let original = r#"{"language":"monty","persistence":{"enabled":false}}"#;
        std::fs::write(&cfg_path, original).unwrap();

        let mgr = Arc::new(
            ReplManager::for_test_monty().with_pool_config(CantConfig::load_from(&cfg_path)),
        );
        mgr.sessions().daemon_socket.set(socket).unwrap();

        let err = set_guest_language_with(
            &mgr,
            None,
            "janet".into(),
            true,
            None,
            None,
            || Ok(fake_exe.clone()),
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.contains("persistent storage"),
            "expected preflight_janet error, got: {err}"
        );
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), original);
    }

    #[tokio::test]
    async fn ephemeral_channel_rpcs_promote_discard_and_periodic_gc() {
        use cant_protocol::daemon::DaemonEvent;
        use tokio::io::AsyncBufReadExt;
        use tokio::time::timeout;

        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ephemeral_room_ttl_hours: 1,
            ..Default::default()
        };
        let (store, _) = crate::store::StateStore::open(&cfg).unwrap();
        let manager = Arc::new(ReplManager::with_store(
            Arc::new(crate::language::StubMontyLang),
            Arc::new(crate::capability::CapabilityCatalog::new()),
            Arc::new(crate::adapter::AdapterHub::new()),
            Arc::new(crate::jobs::JobManager::new(Arc::new(
                crate::jobs::driver::WorkerDriverRegistry::new(),
            ))),
            Arc::new(store),
        ));

        let (sub_srv, sub_cli) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = sub_srv.into_split();
        let shutdown = CancellationToken::new();
        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter {
                session_id: None,
                include_channels: false,
                include_channel_updates: true,
                include_workspace_pool: false,
                include_output: false,
            },
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            shutdown.clone(),
        ));
        let mut sub_reader = BufReader::new(sub_cli);
        let mut line = String::new();
        sub_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        // 1. Open persistent room & verify one-way ephemeral guards.
        let DaemonResponse::ChannelOpened {
            channel: persist, ..
        } = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: Some("persist".into()),
                topic: None,
                workspaces: vec![],
                prompts: None,
                message: None,
                session_id: Some("cli-1".into()),
                handle: Some("coord".into()),
                cwd: Some("/workspace/demo".into()),
                ephemeral: false,
            },
        )
        .await
        else {
            panic!("expected ChannelOpened");
        };
        assert!(!persist.ephemeral);
        assert_eq!(persist.expires_at_ms, None);

        // Re-opening existing persistent room with ephemeral=true MUST fail.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelOpen {
                    group: None,
                    name: Some("persist".into()),
                    topic: None,
                    workspaces: vec![],
                    prompts: None,
                    message: None,
                    session_id: Some("cli-1".into()),
                    handle: Some("coord".into()),
                    cwd: Some("/workspace/demo".into()),
                    ephemeral: true,
                },
            )
            .await,
            DaemonResponse::Error { message } if message.contains("persistent")
        ));

        // Demoting persistent room via ChannelUpdate { ephemeral: Some(true) } MUST fail.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelUpdate {
                    channel: persist.id.clone(),
                    group: None,
                    session_id: None,
                    name: None,
                    topic: None,
                    visibility: None,
                    pinned: None,
                    hub: None,
                    ephemeral: Some(true),
                },
            )
            .await,
            DaemonResponse::Error { message } if message.contains("ephemeral")
        ));

        // 2. Open ephemeral private room -> ephemeral=true, expires_at_ms=Some(...).
        let viewer = crate::sessions::local_kea_id();
        let DaemonResponse::ChannelOpened {
            channel: scratch, ..
        } = rpc(
            &manager,
            &DaemonRequest::ChannelOpenPrivate {
                session_id: viewer.clone(),
                handle: "demo".into(),
                cwd: "/workspace/demo".into(),
                name: Some("quick-ask-1".into()),
                prompts: Default::default(),
                group: None,
                workspaces: Some(vec![]),
                ephemeral: true,
            },
        )
        .await
        else {
            panic!("expected private ephemeral ChannelOpened");
        };
        assert!(scratch.ephemeral);
        let initial_exp = scratch.expires_at_ms.expect("ephemeral expires_at_ms");

        // Pinning clears expires_at_ms; unpinning restores it.
        let DaemonResponse::ChannelUpdatedResp { channel: pinned } = rpc(
            &manager,
            &DaemonRequest::ChannelPin {
                channel: scratch.id.clone(),
                pinned: true,
                session_id: Some(viewer.clone()),
            },
        )
        .await
        else {
            panic!("expected ChannelUpdatedResp");
        };
        assert!(pinned.pinned);
        assert!(pinned.ephemeral);
        assert_eq!(pinned.expires_at_ms, None);

        let DaemonResponse::ChannelUpdatedResp { channel: unpinned } = rpc(
            &manager,
            &DaemonRequest::ChannelPin {
                channel: scratch.id.clone(),
                pinned: false,
                session_id: Some(viewer.clone()),
            },
        )
        .await
        else {
            panic!("expected ChannelUpdatedResp");
        };
        assert!(unpinned.expires_at_ms.unwrap() >= initial_exp);

        // Cannot make an ephemeral room a group hub before promoting it.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelUpdate {
                    channel: scratch.id.clone(),
                    group: Some(Some("Ops".into())),
                    session_id: None,
                    name: None,
                    topic: None,
                    visibility: None,
                    pinned: None,
                    hub: Some(true),
                    ephemeral: None,
                },
            )
            .await,
            DaemonResponse::Error { message } if message.contains("Promote")
        ));

        // Atomic in-place promotion into a grouped hub room succeeds in one RPC!
        let DaemonResponse::ChannelUpdatedResp { channel: promoted } = rpc(
            &manager,
            &DaemonRequest::ChannelUpdate {
                channel: scratch.id.clone(),
                group: Some(Some("Ops".into())),
                session_id: None,
                name: Some("ops-main".into()),
                topic: Some("Promoted thread".into()),
                visibility: None,
                pinned: None,
                hub: Some(true),
                ephemeral: Some(false),
            },
        )
        .await
        else {
            panic!("expected atomic promotion ChannelUpdatedResp");
        };
        assert!(!promoted.ephemeral);
        assert_eq!(promoted.expires_at_ms, None);
        assert_eq!(promoted.name.as_deref(), Some("ops-main"));
        assert_eq!(promoted.group.as_deref(), Some("Ops"));
        assert!(promoted.hub);

        // 3. Open second ephemeral room and discard immediately via ChannelDeleteEphemeral.
        let DaemonResponse::ChannelOpened {
            channel: discard_me,
            ..
        } = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: None,
                topic: Some("throwaway".into()),
                workspaces: vec![],
                prompts: None,
                message: None,
                session_id: Some(viewer.clone()),
                handle: Some("demo".into()),
                cwd: Some("/workspace/demo".into()),
                ephemeral: true,
            },
        )
        .await
        else {
            panic!("expected unnamed ephemeral ChannelOpened");
        };
        assert!(discard_me.ephemeral);

        // Refuses persistent room.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelDeleteEphemeral {
                    session_id: viewer.clone(),
                    channel_id: promoted.id.clone(),
                },
            )
            .await,
            DaemonResponse::Error { message } if message.contains("Only ephemeral")
        ));

        // Discards ephemeral room and emits ChannelDeleted to live subscriber.
        let del_resp = rpc(
            &manager,
            &DaemonRequest::ChannelDeleteEphemeral {
                session_id: viewer.clone(),
                channel_id: discard_me.id.clone(),
            },
        )
        .await;
        assert!(matches!(
            del_resp,
            DaemonResponse::ChannelDeleted { ref channel_id } if channel_id == &discard_me.id
        ));

        async fn wait_deleted(reader: &mut BufReader<UnixStream>, expected: &str) {
            let mut buf = String::new();
            loop {
                buf.clear();
                timeout(Duration::from_secs(2), reader.read_line(&mut buf))
                    .await
                    .expect("timed out waiting for ChannelDeleted")
                    .unwrap();
                match serde_json::from_str::<DaemonResponse>(buf.trim_end()).unwrap() {
                    DaemonResponse::ChannelDeleted { channel_id } if channel_id == expected => {
                        return;
                    }
                    DaemonResponse::Event(DaemonEvent::ChannelUpdated { .. }) => continue,
                    other => panic!("unexpected subscription frame: {other:?}"),
                }
            }
        }
        wait_deleted(&mut sub_reader, &discard_me.id).await;

        // 4. Periodic live GC (spawn_ephemeral_gc) prunes expired ephemeral channel and notifies subscriber.
        let DaemonResponse::ChannelOpened { channel: stale, .. } = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: Some("stale-scratch".into()),
                topic: None,
                workspaces: vec![],
                prompts: None,
                message: None,
                session_id: Some(viewer.clone()),
                handle: Some("demo".into()),
                cwd: Some("/workspace/demo".into()),
                ephemeral: true,
            },
        )
        .await
        else {
            panic!("expected stale ephemeral ChannelOpened");
        };
        // Shut down manager1, age `stale` past the 1h TTL in SQLite, and boot manager2 to exercise live periodic GC.
        shutdown.cancel();
        let _ = sub_task.await;
        manager.store().flush();
        manager.store().shutdown();
        drop(manager);
        let db_path = dir.path().join("cant.db");
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute(
                "UPDATE channels SET updated_at = 1 WHERE id = ?1",
                rusqlite::params![&stale.id],
            )
            .unwrap();
        }
        let (store2, _) = crate::store::StateStore::open(&cfg).unwrap();
        let manager2 = Arc::new(ReplManager::with_store(
            Arc::new(crate::language::StubMontyLang),
            Arc::new(crate::capability::CapabilityCatalog::new()),
            Arc::new(crate::adapter::AdapterHub::new()),
            Arc::new(crate::jobs::JobManager::new(Arc::new(
                crate::jobs::driver::WorkerDriverRegistry::new(),
            ))),
            Arc::new(store2),
        ));
        let (sub_srv2, sub_cli2) = UnixStream::pair().unwrap();
        let (srv_r2, srv_w2) = sub_srv2.into_split();
        let stop2 = CancellationToken::new();
        let sub_task2 = tokio::spawn(run_subscription(
            SubscriptionFilter {
                session_id: None,
                include_channels: false,
                include_channel_updates: true,
                include_workspace_pool: false,
                include_output: false,
            },
            BufReader::new(srv_r2),
            srv_w2,
            Arc::clone(&manager2),
            stop2.clone(),
        ));
        let mut sub_reader2 = BufReader::new(sub_cli2);
        line.clear();
        sub_reader2.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        let gc_task = spawn_ephemeral_gc(
            Arc::clone(manager2.sessions()),
            Duration::from_millis(20),
            stop2.clone(),
        );
        wait_deleted(&mut sub_reader2, &stale.id).await;
        assert!(manager2.comms().channel_summary(None, &stale.id).is_none());
        assert!(manager2
            .comms()
            .channel_summary(None, &promoted.id)
            .is_some());
        assert!(manager2
            .comms()
            .channel_summary(None, &persist.id)
            .is_some());

        stop2.cancel();
        let _ = gc_task.await;
        let _ = sub_task2.await;
        manager2.store().shutdown();
    }

    #[tokio::test]
    async fn channel_set_workbench_skills_heals_stale_templates_persists_and_enforces_invariants() {
        use cant_protocol::daemon::{ChannelKind, SkillRequest, SkillScope};

        const STALE_STEEL: &str = "---\nname: kea-apps\ndescription: Build Kea views.\n---\n<!--cant:skill-v1-->\n<!--cant:slot mount steel-->(mount-steel)<!--cant:end-->\n";
        const FRESH_JANET: &str = "---\nname: kea-apps\ndescription: Build Kea views.\n---\n<!--cant:skill-v1-->\n<!--cant:slot mount janet-->SECRET_JANET_MOUNT_BODY<!--cant:end-->\n";
        const ROOM_SCOPED: &str =
            "---\nname: room-custom\ndescription: Room guidance.\n---\nKeep room notes tidy.\n";
        const WS_SCOPED: &str = "---\nname: ws-custom\ndescription: Workspace guidance.\n---\nFollow workspace style.\n";

        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("demo-ws");
        std::fs::create_dir_all(&ws_dir).unwrap();
        let ws_canon = ws_dir.canonicalize().unwrap();
        let ws_path = ws_canon.display().to_string();

        let cfg = crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        };
        let boot = |cfg: &crate::config::PersistenceConfig| {
            let (store, _) = crate::store::StateStore::open(cfg).unwrap();
            Arc::new(ReplManager::with_store(
                Arc::new(StubLang),
                Arc::new(CapabilityCatalog::new()),
                Arc::new(AdapterHub::new()),
                Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
                Arc::new(store),
            ))
        };

        let manager = boot(&cfg);
        let owner = "owner-1".to_owned();
        let peer_b = "peer-b".to_owned();
        manager
            .comms()
            .announce(&owner, &ws_canon, Some("owner"), None, None)
            .unwrap();
        manager
            .comms()
            .announce(&peer_b, &ws_canon, Some("bob"), None, None)
            .unwrap();

        // Open room with workspace mounted.
        let DaemonResponse::ChannelOpened { channel: room, .. } = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: Some("kea".into()),
                topic: None,
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: ws_path.clone(),
                    label: None,
                    added_by: None,
                }],
                prompts: None,
                message: None,
                session_id: Some(owner.clone()),
                handle: Some("owner".into()),
                cwd: Some(ws_path.clone()),
                ephemeral: false,
            },
        )
        .await
        else {
            panic!("expected ChannelOpened");
        };

        // Scenario 4 setup: add room-scoped skill, workspace-scoped skill, and override.
        for req in [
            SkillRequest::Add {
                scope: SkillScope::Room(room.id.clone()),
                markdown: ROOM_SCOPED.into(),
            },
            SkillRequest::Add {
                scope: SkillScope::Workspace(ws_path.clone()),
                markdown: WS_SCOPED.into(),
            },
            SkillRequest::SetEnabled {
                scope: SkillScope::Room(room.id.clone()),
                name: "room-custom".into(),
                enabled: Some(false),
            },
        ] {
            assert!(matches!(
                rpc(
                    &manager,
                    &DaemonRequest::Skills {
                        session_id: owner.clone(),
                        request: req,
                    },
                )
                .await,
                DaemonResponse::Ok
            ));
        }

        // Seed stale Steel-only template (simulating legacy pre-Janet room).
        let stale_skills =
            crate::sessions::skills::WorkbenchSkills::try_from(vec![STALE_STEEL.into()]).unwrap();
        manager
            .comms()
            .register_workbench_skills(&owner, &room.id, stale_skills);

        let list_skills = |mgr: &Arc<ReplManager>, room_id: &str| {
            let mgr = Arc::clone(mgr);
            let owner = owner.clone();
            let room_id = room_id.to_owned();
            let ws_path = ws_path.clone();
            async move {
                let DaemonResponse::SkillCatalog { entries } = rpc(
                    &mgr,
                    &DaemonRequest::Skills {
                        session_id: owner,
                        request: SkillRequest::List {
                            scope: SkillScope::Room(room_id),
                            cwd: ws_path,
                        },
                    },
                )
                .await
                else {
                    panic!("expected SkillCatalog");
                };
                entries
            }
        };

        // Verify stale Steel template is withheld on Janet before refresh.
        let before = list_skills(&manager, &room.id).await;
        let stale_row = before.iter().find(|e| e.name == "kea-apps").unwrap();
        assert!(!stale_row.effective_enabled);

        // Attach a live ChannelUpdated subscriber to assert ZERO broadcasts and ZERO body leakage.
        let (sub_srv, sub_cli) = UnixStream::pair().unwrap();
        let (srv_r, srv_w) = sub_srv.into_split();
        let stop = CancellationToken::new();
        let sub_task = tokio::spawn(run_subscription(
            SubscriptionFilter {
                session_id: None,
                include_channels: false,
                include_channel_updates: true,
                include_workspace_pool: false,
                include_output: false,
            },
            BufReader::new(srv_r),
            srv_w,
            Arc::clone(&manager),
            stop.clone(),
        ));
        let mut sub_reader = BufReader::new(sub_cli);
        let mut line = String::new();
        sub_reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            serde_json::from_str::<DaemonResponse>(line.trim_end()).unwrap(),
            DaemonResponse::Ok
        ));

        // Scenario 1: Heal stale Steel template with fresh Janet template via local-admin RPC.
        let DaemonResponse::ChannelUpdatedResp { channel: updated } = rpc(
            &manager,
            &DaemonRequest::ChannelSetWorkbenchSkills {
                channel_id: room.id.clone(),
                documents: vec![FRESH_JANET.into()],
            },
        )
        .await
        else {
            panic!("expected ChannelUpdatedResp on workbench skill refresh");
        };
        assert_eq!(updated.id, room.id);

        // Idempotent second call with identical documents succeeds as a no-op.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: room.id.clone(),
                    documents: vec![FRESH_JANET.into()],
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { ref channel } if channel.id == room.id
        ));

        // Fence the subscription stream with ChannelPin: the very first event must be the pin,
        // proving ChannelSetWorkbenchSkills emitted NO ChannelUpdated events or skill bodies.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelPin {
                    channel: room.id.clone(),
                    pinned: true,
                    session_id: None,
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { .. }
        ));
        line.clear();
        timeout(Duration::from_secs(1), sub_reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        assert!(!line.contains("SECRET_JANET_MOUNT_BODY"));
        assert!(!line.contains("kea-apps"));
        let DaemonResponse::Event(DaemonEvent::ChannelUpdated { channel: ev_ch, .. }) =
            serde_json::from_str(line.trim_end()).unwrap()
        else {
            panic!("expected ChannelUpdated for ChannelPin fence, got {line}");
        };
        assert!(ev_ch.pinned);
        assert_eq!(ev_ch.id, room.id);

        stop.cancel();
        let _ = sub_task.await;

        // Verify fresh Janet skill is immediately enabled AND scoped_skills/overrides are untouched.
        let after = list_skills(&manager, &room.id).await;
        let healed = after.iter().find(|e| e.name == "kea-apps").unwrap();
        assert!(healed.effective_enabled);
        let room_custom = after.iter().find(|e| e.name == "room-custom").unwrap();
        assert_eq!(room_custom.room_override, Some(false));
        assert!(!room_custom.effective_enabled);
        let ws_custom = after.iter().find(|e| e.name == "ws-custom").unwrap();
        assert!(ws_custom.effective_enabled);

        // Scenario 3: Invalid workbench skills rejected without mutating existing room skills.
        let malformed = vec!["not valid skill frontmatter".to_owned()];
        let duplicate = vec![FRESH_JANET.to_owned(), FRESH_JANET.to_owned()];
        let too_many: Vec<String> = (0..33)
            .map(|i| format!("---\nname: skill-{i}\ndescription: Skill {i}.\n---\nBody {i}.\n"))
            .collect();
        let oversized = vec![format!(
            "---\nname: huge-skill\ndescription: Oversized.\n---\n{}\n",
            "x".repeat(260 * 1024)
        )];
        for bad_docs in [malformed, duplicate, too_many, oversized] {
            assert!(matches!(
                rpc(
                    &manager,
                    &DaemonRequest::ChannelSetWorkbenchSkills {
                        channel_id: room.id.clone(),
                        documents: bad_docs,
                    },
                )
                .await,
                DaemonResponse::Error { .. }
            ));
        }
        // Existing healed skill must remain untouched after all rejected writes.
        let still_healed = list_skills(&manager, &room.id).await;
        assert!(
            still_healed
                .iter()
                .find(|e| e.name == "kea-apps")
                .unwrap()
                .effective_enabled
        );

        // Scenario 2: Missing, alias, direct, archived, and closed channels rejected without mutation.
        // 2a. Nonexistent channel & name alias (must require channel_id).
        for missing in ["ch-does-not-exist", "#kea"] {
            assert!(matches!(
                rpc(
                    &manager,
                    &DaemonRequest::ChannelSetWorkbenchSkills {
                        channel_id: missing.into(),
                        documents: vec![],
                    },
                )
                .await,
                DaemonResponse::Error { .. }
            ));
        }

        // 2b. Direct channel.
        let DaemonResponse::ChannelSent {
            channel_id: dm_id, ..
        } = rpc(
            &manager,
            &DaemonRequest::ChannelSend {
                target: "@bob".into(),
                body: "hi".into(),
                session_id: Some(owner.clone()),
                handle: Some("owner".into()),
                cwd: Some(ws_path.clone()),
                reply_capabilities: vec![],
            },
        )
        .await
        else {
            panic!("expected direct ChannelSent");
        };
        assert_eq!(
            manager
                .comms()
                .channel_summary(Some(&owner), &dm_id)
                .unwrap()
                .kind,
            ChannelKind::Direct
        );
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: dm_id,
                    documents: vec![FRESH_JANET.into()],
                },
            )
            .await,
            DaemonResponse::Error { .. }
        ));

        // 2c. Archived room rejected and existing workbench skills stay intact once restored.
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelArchive {
                    channel: room.id.clone(),
                    archived: true,
                    session_id: None,
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { .. }
        ));
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: room.id.clone(),
                    documents: vec![],
                },
            )
            .await,
            DaemonResponse::Error { .. }
        ));
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelArchive {
                    channel: room.id.clone(),
                    archived: false,
                    session_id: None,
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { .. }
        ));
        assert!(
            list_skills(&manager, &room.id)
                .await
                .iter()
                .find(|e| e.name == "kea-apps")
                .unwrap()
                .effective_enabled
        );

        // 2d. Closed room rejected without mutating stored skills.
        let DaemonResponse::ChannelOpened {
            channel: doomed, ..
        } = rpc(
            &manager,
            &DaemonRequest::ChannelOpen {
                group: None,
                name: Some("doomed".into()),
                topic: None,
                workspaces: vec![],
                prompts: None,
                message: None,
                session_id: Some(owner.clone()),
                handle: Some("owner".into()),
                cwd: Some(ws_path.clone()),
                ephemeral: false,
            },
        )
        .await
        else {
            panic!("expected ChannelOpened for doomed room");
        };
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelClose {
                    channel: doomed.id.clone(),
                    summary: None,
                    session_id: None,
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { .. }
        ));
        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: doomed.id.clone(),
                    documents: vec![FRESH_JANET.into()],
                },
            )
            .await,
            DaemonResponse::Error { .. }
        ));

        // Scenario 1 persistence: shut down manager1 and boot manager2 from the same SQLite store.
        manager.store().flush();
        manager.store().shutdown();
        drop(manager);

        let manager2 = boot(&cfg);
        let reloaded = list_skills(&manager2, &room.id).await;
        let reloaded_kea = reloaded.iter().find(|e| e.name == "kea-apps").unwrap();
        assert!(reloaded_kea.effective_enabled);
        assert_eq!(
            reloaded
                .iter()
                .find(|e| e.name == "room-custom")
                .unwrap()
                .room_override,
            Some(false)
        );
        assert!(
            reloaded
                .iter()
                .find(|e| e.name == "ws-custom")
                .unwrap()
                .effective_enabled
        );

        // Clearing workbench skills with [] persists across reload too, without touching scoped skills.
        assert!(matches!(
            rpc(
                &manager2,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: room.id.clone(),
                    documents: vec![],
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { .. }
        ));
        let cleared = list_skills(&manager2, &room.id).await;
        assert!(cleared.iter().all(|e| e.name != "kea-apps"));
        assert!(cleared.iter().any(|e| e.name == "room-custom"));
        assert!(cleared.iter().any(|e| e.name == "ws-custom"));

        manager2.store().flush();
        manager2.store().shutdown();
        drop(manager2);

        let manager3 = boot(&cfg);
        let after_clear_reload = list_skills(&manager3, &room.id).await;
        assert!(after_clear_reload.iter().all(|e| e.name != "kea-apps"));
        assert!(after_clear_reload.iter().any(|e| e.name == "room-custom"));
        assert!(after_clear_reload.iter().any(|e| e.name == "ws-custom"));
        manager3.store().shutdown();
    }

    #[tokio::test]
    async fn skills_read_rpc_resolves_scoped_db_workbench_disk_conflicts_and_bounds() {
        use cant_protocol::daemon::{SkillOrigin, SkillRequest, SkillScope, MAX_SKILL_BYTES};

        const ROOM_DOC: &str =
            "---\nname: room-guide\ndescription: Room guidance.\n---\nRoom secret body.\n";
        const WS_DOC: &str =
            "---\nname: ws-guide\ndescription: Workspace guidance.\n---\nWorkspace secret body.\n";
        const BUILTIN_DOC: &str =
            "---\nname: builtin-guide\ndescription: Embedded guide.\n---\nEmbedded read-only body.\n";
        const CLASH_ROOM: &str =
            "---\nname: clash-guide\ndescription: Room variant.\n---\nRoom clash body.\n";
        const CLASH_DISK: &str =
            "---\nname: clash-guide\ndescription: Disk variant.\n---\nDisk clash body.\n";
        const DISK_DOC: &str =
            "---\nname: disk-guide\ndescription: Repo disk guide.\n---\nLocal disk body.\n";

        let dir = tempfile::tempdir().unwrap();
        let ws_dir = dir.path().join("demo-ws");
        let other_ws_dir = dir.path().join("other-ws");
        std::fs::create_dir_all(ws_dir.join(".agents/skills/disk-guide")).unwrap();
        std::fs::create_dir_all(ws_dir.join(".agents/skills/clash-guide")).unwrap();
        std::fs::create_dir_all(ws_dir.join(".agents/skills/oversized-guide")).unwrap();
        std::fs::create_dir_all(other_ws_dir.join(".agents/skills/other-disk")).unwrap();
        std::fs::write(ws_dir.join(".agents/skills/disk-guide/SKILL.md"), DISK_DOC).unwrap();
        std::fs::write(
            ws_dir.join(".agents/skills/clash-guide/SKILL.md"),
            CLASH_DISK,
        )
        .unwrap();
        std::fs::write(
            ws_dir.join(".agents/skills/oversized-guide/SKILL.md"),
            format!(
                "---\nname: oversized-guide\ndescription: Too large.\n---\n{}\n",
                "x".repeat(MAX_SKILL_BYTES + 64)
            ),
        )
        .unwrap();
        std::fs::write(
            other_ws_dir.join(".agents/skills/other-disk/SKILL.md"),
            "---\nname: other-disk\ndescription: Other repo.\n---\nOther repo body.\n",
        )
        .unwrap();

        let ws_canon = ws_dir.canonicalize().unwrap();
        let ws_path = ws_canon.display().to_string();
        let other_ws_path = other_ws_dir.canonicalize().unwrap().display().to_string();

        let store = Arc::new(crate::store::StateStore::in_memory());
        let manager = Arc::new(ReplManager::with_store(
            Arc::new(StubLang),
            Arc::new(CapabilityCatalog::new()),
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            store,
        ));
        let owner = "owner-1".to_owned();
        let outsider = "outsider-1".to_owned();
        manager
            .comms()
            .announce(&owner, &ws_canon, Some("owner"), None, None)
            .unwrap();
        manager
            .comms()
            .announce(&outsider, &ws_canon, Some("outsider"), None, None)
            .unwrap();

        let DaemonResponse::ChannelOpened { channel: room, .. } = rpc(
            &manager,
            &DaemonRequest::ChannelOpenPrivate {
                group: None,
                name: Some("private-demo".into()),
                workspaces: Some(vec![cant_protocol::daemon::ChannelWorkspace {
                    path: ws_path.clone(),
                    label: None,
                    added_by: None,
                }]),
                prompts: Default::default(),
                session_id: owner.clone(),
                handle: "owner".into(),
                cwd: ws_path.clone(),
                ephemeral: false,
            },
        )
        .await
        else {
            panic!("expected private ChannelOpened");
        };

        for req in [
            SkillRequest::Add {
                scope: SkillScope::Room(room.id.clone()),
                markdown: ROOM_DOC.into(),
            },
            SkillRequest::Add {
                scope: SkillScope::Room(room.id.clone()),
                markdown: CLASH_ROOM.into(),
            },
            SkillRequest::Add {
                scope: SkillScope::Workspace(ws_path.clone()),
                markdown: WS_DOC.into(),
            },
        ] {
            assert!(matches!(
                rpc(
                    &manager,
                    &DaemonRequest::Skills {
                        session_id: owner.clone(),
                        request: req,
                    },
                )
                .await,
                DaemonResponse::Ok
            ));
        }

        assert!(matches!(
            rpc(
                &manager,
                &DaemonRequest::ChannelSetWorkbenchSkills {
                    channel_id: room.id.clone(),
                    documents: vec![BUILTIN_DOC.into()],
                },
            )
            .await,
            DaemonResponse::ChannelUpdatedResp { .. }
        ));

        // 1. Direct Room DB read (`cwd: None`): editable=true, exact markdown & digest, path=None.
        let DaemonResponse::SkillDocument {
            name,
            origin,
            digest,
            path,
            markdown,
            editable,
        } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "room-guide".into(),
                    cwd: None,
                    digest: None,
                },
            },
        )
        .await
        else {
            panic!("expected SkillDocument for room-guide");
        };
        assert_eq!(name, "room-guide");
        assert_eq!(origin, SkillOrigin::Room);
        assert_eq!(
            digest,
            blake3::hash(ROOM_DOC.as_bytes()).to_hex().to_string()
        );
        assert_eq!(path, None);
        assert_eq!(markdown, ROOM_DOC);
        assert!(editable);

        // 2. Direct Workspace DB read (`cwd: None`): editable=true, exact markdown & digest.
        let DaemonResponse::SkillDocument {
            name,
            origin,
            digest,
            path,
            markdown,
            editable,
        } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::Read {
                    scope: SkillScope::Workspace(ws_path.clone()),
                    name: "ws-guide".into(),
                    cwd: None,
                    digest: None,
                },
            },
        )
        .await
        else {
            panic!("expected SkillDocument for ws-guide");
        };
        assert_eq!(name, "ws-guide");
        assert_eq!(origin, SkillOrigin::Workspace);
        assert_eq!(digest, blake3::hash(WS_DOC.as_bytes()).to_hex().to_string());
        assert_eq!(path, None);
        assert_eq!(markdown, WS_DOC);
        assert!(editable);

        // 3. Embedded workbench built-in (`cwd: Some(ws)`): editable=false, path=None.
        let DaemonResponse::SkillDocument {
            origin,
            path,
            markdown,
            editable,
            ..
        } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "builtin-guide".into(),
                    cwd: Some(ws_path.clone()),
                    digest: None,
                },
            },
        )
        .await
        else {
            panic!("expected SkillDocument for builtin-guide");
        };
        assert_eq!(origin, SkillOrigin::Workbench);
        assert_eq!(path, None);
        assert_eq!(markdown, BUILTIN_DOC);
        assert!(!editable);

        // 4. Writable local disk skill (`cwd: Some(ws)`): editable=true, path=Some(...).
        let DaemonResponse::SkillDocument {
            origin,
            path,
            markdown,
            editable,
            ..
        } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "disk-guide".into(),
                    cwd: Some(ws_path.clone()),
                    digest: None,
                },
            },
        )
        .await
        else {
            panic!("expected SkillDocument for disk-guide");
        };
        assert_eq!(origin, SkillOrigin::SharedRepo);
        assert!(path.as_deref().unwrap().ends_with("disk-guide/SKILL.md"));
        assert_eq!(markdown, DISK_DOC);
        assert!(editable);

        // 5. SkillCatalog stays strictly body-free, and conflicts disambiguate via digest.
        let DaemonResponse::SkillCatalog { entries } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::List {
                    scope: SkillScope::Room(room.id.clone()),
                    cwd: ws_path.clone(),
                },
            },
        )
        .await
        else {
            panic!("expected SkillCatalog");
        };
        let catalog_json = serde_json::to_string(&entries).unwrap();
        for secret in [
            "Room secret body.",
            "Workspace secret body.",
            "Embedded read-only body.",
            "Room clash body.",
            "Disk clash body.",
            "Local disk body.",
        ] {
            assert!(
                !catalog_json.contains(secret),
                "SkillCatalog leaked body fragment: {secret}"
            );
        }
        let clash_rows: Vec<_> = entries.iter().filter(|e| e.name == "clash-guide").collect();
        assert_eq!(clash_rows.len(), 2);
        assert!(clash_rows.iter().all(|e| e.conflict));

        // Ambiguous read without digest is rejected cleanly.
        let DaemonResponse::Error { message } = rpc(
            &manager,
            &DaemonRequest::Skills {
                session_id: owner.clone(),
                request: SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "clash-guide".into(),
                    cwd: Some(ws_path.clone()),
                    digest: None,
                },
            },
        )
        .await
        else {
            panic!("expected error for ambiguous conflicted read");
        };
        assert!(message.contains("digest"), "unexpected error: {message}");

        // Disambiguating by digest returns each variant cleanly with editable=false (conflicted).
        for (expected_origin, expected_body) in [
            (SkillOrigin::Room, CLASH_ROOM),
            (SkillOrigin::SharedRepo, CLASH_DISK),
        ] {
            let wanted = blake3::hash(expected_body.as_bytes()).to_hex().to_string();
            let DaemonResponse::SkillDocument {
                origin,
                digest,
                markdown,
                editable,
                ..
            } = rpc(
                &manager,
                &DaemonRequest::Skills {
                    session_id: owner.clone(),
                    request: SkillRequest::Read {
                        scope: SkillScope::Room(room.id.clone()),
                        name: "clash-guide".into(),
                        cwd: Some(ws_path.clone()),
                        digest: Some(wanted.clone()),
                    },
                },
            )
            .await
            else {
                panic!("expected SkillDocument for disambiguated clash-guide");
            };
            assert_eq!(origin, expected_origin);
            assert_eq!(digest, wanted);
            assert_eq!(markdown, expected_body);
            assert!(!editable);
        }

        // 6. Security & error paths: missing skill, invalid/traversal name, unauthorized room,
        //    unmounted workspace, and > 256 KiB oversized file.
        for (caller, req, expected_substr) in [
            (
                owner.clone(),
                SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "no-such-skill".into(),
                    cwd: Some(ws_path.clone()),
                    digest: None,
                },
                "not found",
            ),
            (
                owner.clone(),
                SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "../etc/passwd".into(),
                    cwd: Some(ws_path.clone()),
                    digest: None,
                },
                "Invalid skill name",
            ),
            (
                outsider.clone(),
                SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "room-guide".into(),
                    cwd: None,
                    digest: None,
                },
                "membership",
            ),
            (
                owner.clone(),
                SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "other-disk".into(),
                    cwd: Some(other_ws_path.clone()),
                    digest: None,
                },
                "not found",
            ),
            (
                owner.clone(),
                SkillRequest::Read {
                    scope: SkillScope::Room(room.id.clone()),
                    name: "oversized-guide".into(),
                    cwd: Some(ws_path.clone()),
                    digest: None,
                },
                "exceeds maximum size",
            ),
        ] {
            let DaemonResponse::Error { message } = rpc(
                &manager,
                &DaemonRequest::Skills {
                    session_id: caller,
                    request: req,
                },
            )
            .await
            else {
                panic!("expected DaemonResponse::Error containing '{expected_substr}'");
            };
            assert!(
                message.contains(expected_substr),
                "expected '{expected_substr}' in '{message}'"
            );
        }
    }
}
