//! Cant Protocol v2 daemon (`cant daemon`): unified HTTP/1.1 + RFC 6455 WebSocket
//! control plane over local Unix domain sockets and opt-in loopback TCP.

mod adapter;
mod client;
mod dispatch;
mod launch;

#[cfg(test)]
mod display_tests;
#[cfg(test)]
pub(crate) mod launch_tests;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use adapter::{
    attach_adapter_connection, encode_daemon_response, encode_ws_frame, unstamped_adapter_frame,
    AdapterConnection,
};
pub(crate) use client::{exchange, pong_guest, subscribe_on_stream};
pub use client::{
    health_endpoint, open_subscription, restart_daemon, send_daemon_request,
    send_daemon_request_if_running, send_endpoint_request, send_endpoint_request_if_running,
    shutdown_daemon, stop_daemon, DaemonSubscription, StopMode,
};
pub(crate) use dispatch::{dispatch_rpc, rollback_undelivered_response, ReplySocketCleanup};
pub(crate) use launch::{
    absolute_socket_path, connect_for_guest, daemon_executable, launch_replacement,
};
pub use launch::{connect_or_spawn, send_guest_request};

#[cfg(test)]
use client::exchange_on_stream;
#[cfg(test)]
use dispatch::{activity_display, ACTIVITY_OUTPUT_BYTES};
#[cfg(test)]
use launch::{
    absolutize_path, check_language_override, checked_executable, ping_running,
    set_guest_language_with, should_strip_daemon_env, strip_deleted_exe_path,
    strip_ephemeral_daemon_env,
};
use launch::{daemon_command, reclaim_socket, Launch};

use crate::repl::ReplManager;
use crate::transport::event_log::EventLog;
use crate::transport::idempotency::IdempotencyStore;
use crate::transport::server::ServerState;
use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
use serde::Deserialize;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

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
pub(super) fn socket_id(path: &Path) -> Result<Option<(u64, u64)>, String> {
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
        // Brief retry on WouldBlock avoids losing a race against a transient
        // `stop_daemon` probe lock during a rapid supervised restart.
        let mut locked = false;
        for attempt in 0..6 {
            match lock_file.try_lock() {
                Ok(()) => {
                    locked = true;
                    break;
                }
                Err(TryLockError::WouldBlock) if attempt < 5 => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(TryLockError::WouldBlock) => break,
                Err(TryLockError::Error(e)) => {
                    return Err(format!("Failed locking {}: {e}", lock_path.display()));
                }
            }
        }
        if !locked {
            return Err(format!(
                "Cant daemon is already running on {} (lock held: {})",
                socket_path.display(),
                lock_path.display()
            ));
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
    run_daemon_supervised_with_http(socket_path, None, make_manager).await
}

pub async fn run_daemon_supervised_with_http<F>(
    socket_path: &Path,
    http_listen: Option<SocketAddr>,
    make_manager: F,
) -> Result<DaemonExit, String>
where
    F: FnOnce() -> Result<Arc<ReplManager>, String>,
{
    if let Some(addr) = http_listen {
        if !addr.ip().is_loopback() {
            return Err(format!(
                "Refusing non-loopback HTTP listen address '{addr}': bind 127.0.0.1 / [::1] until scoped capability tokens ship."
            ));
        }
    }
    let guard = DaemonSocketGuard::bind(socket_path).await?;
    let manager = make_manager()?;
    let notifier = Arc::new(crate::systemd::Notifier::from_env());
    run_with_relaunch_notifier(guard, manager, notifier, http_listen, launch_replacement).await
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
    run_with_relaunch_notifier(guard, manager, notifier, None, relaunch).await
}

async fn run_with_relaunch_notifier<F: std::future::Future<Output = Result<(), String>>>(
    mut guard: DaemonSocketGuard,
    mut manager: Arc<ReplManager>,
    notifier: Arc<crate::systemd::Notifier>,
    http_listen: Option<SocketAddr>,
    mut relaunch: impl FnMut(PathBuf, std::process::Command) -> F,
) -> Result<DaemonExit, String> {
    let socket = guard.socket_path.clone();
    loop {
        let shutdown = CancellationToken::new();
        let restart = serve_epoch(
            &guard,
            &manager,
            Arc::clone(&notifier),
            http_listen,
            shutdown.clone(),
        )
        .await?;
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
    http_listen: Option<SocketAddr>,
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
    let _node_server = if let Some(node_addr) = manager
        .pool_config
        .http
        .resolved_node_listen()
        .map_err(|e| format!("Invalid http.nodeListen: {e}"))?
    {
        let data_dir = manager
            .store()
            .data_dir()
            .ok_or_else(|| "http.nodeListen requires persistent daemon storage".to_owned())?;
        let key_path = data_dir.join("node-identity.key");
        let hub_kp = Arc::new(
            crate::node::crypto::HybridKeypair::load_or_generate(&key_path)
                .map_err(|e| format!("Failed loading Hub node identity: {e}"))?,
        );
        let tls_material = match (
            manager.pool_config.http.node_tls_cert.as_deref(),
            manager.pool_config.http.node_tls_key.as_deref(),
        ) {
            (Some(cert), Some(key)) => crate::node::tls::load_custom_hub_cert(cert, key)
                .map_err(|e| format!("Failed loading custom nodeTlsCert/Key: {e}"))?,
            _ => crate::node::tls::load_or_generate_hub_cert(
                &data_dir.join("node-tls"),
                &["localhost".into(), "127.0.0.1".into(), "::1".into()],
            )
            .map_err(|e| format!("Failed initializing Hub node TLS cert: {e}"))?,
        };
        let hub = crate::node::hub::NodeHub::new(
            hub_kp,
            tls_material.fingerprint_sha256,
            Arc::clone(manager.store()),
            Arc::clone(manager.sessions()),
            Arc::clone(manager.catalog()),
            manager.pool_config.disabled_namespaces.clone(),
            crate::node::hub::NodeHubTimings::default(),
        );
        manager.sessions().set_node_hub(Arc::clone(&hub));
        hub.start_boot_grace(shutdown.clone()).await;
        let handle = crate::node::server::spawn_node_server(
            node_addr,
            &tls_material,
            manager.pool_config.http.require_pq_kx(),
            Arc::clone(&hub),
            shutdown.clone(),
        )
        .await?;
        eprintln!(
            "[cantd] Node PQ-TLS listening on wss://{}/v2/node (hub_id={})",
            handle.local_addr,
            hub.hub_id()
        );
        Some(handle)
    } else {
        None
    };
    let tcp_listener = if let Some(addr) = http_listen {
        if !addr.ip().is_loopback() {
            return Err(format!(
                "Refusing non-loopback HTTP listen address '{addr}'"
            ));
        }
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| format!("Failed to bind HTTP/WS listener on {addr}: {e}"))?;
        if let Ok(local) = listener.local_addr() {
            eprintln!("[cantd] Protocol v2 HTTP/WS listening on http://{local}");
        }
        Some(listener)
    } else {
        None
    };
    let event_log = Arc::new(EventLog::new());
    let collector = event_log.spawn_collector(manager, shutdown.clone());
    let idempotency = Arc::new(IdempotencyStore::new());
    let server_state = Arc::new(ServerState::new(
        Arc::clone(manager),
        Arc::clone(&notifier),
        Arc::clone(&event_log),
        idempotency,
        shutdown.clone(),
    ));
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
                        let st = Arc::clone(&server_state);
                        tokio::spawn(async move {
                            crate::transport::server::serve_connection(stream, st).await;
                        });
                    }
                    Err(e) => {
                        eprintln!("[cantd] accept error: {e}");
                    }
                }
            }
            tcp_res = async { tcp_listener.as_ref().unwrap().accept().await }, if tcp_listener.is_some() => {
                match tcp_res {
                    Ok((stream, _)) => {
                        let _ = stream.set_nodelay(true);
                        let st = Arc::clone(&server_state);
                        tokio::spawn(async move {
                            crate::transport::server::serve_connection(stream, st).await;
                        });
                    }
                    Err(e) => {
                        eprintln!("[cantd] TCP accept error: {e}");
                    }
                }
            }
        }
    };
    // Stop watchdog & event collector before reporting STOPPING=1 or unlinking the socket.
    shutdown.cancel();
    collector.abort();
    let _ = collector.await;
    if let Some(watchdog) = watchdog {
        watchdog.abort();
        let _ = watchdog.await;
    }

    Ok(restart)
}

pub(super) fn field_present<'de, D: serde::Deserializer<'de>>(de: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(de).map(|_| true)
}

#[cfg(test)]
pub(crate) async fn handle_client(
    stream: UnixStream,
    manager: Arc<ReplManager>,
    shutdown: CancellationToken,
) {
    let event_log = Arc::new(EventLog::new());
    let collector = event_log.spawn_collector(&manager, shutdown.clone());
    let state = Arc::new(ServerState::new(
        manager,
        Arc::new(crate::systemd::Notifier::disabled()),
        event_log,
        Arc::new(IdempotencyStore::new()),
        shutdown,
    ));
    crate::transport::server::serve_connection(stream, state).await;
    collector.abort();
    let _ = collector.await;
}
