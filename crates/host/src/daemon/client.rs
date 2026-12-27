//! Daemon client RPC helpers, stop/restart drain polling, and WebSocket event subscriptions.

use super::launch::{connect_or_spawn, connect_with_command, daemon_command, Launch};
use super::{socket_id, socket_lock_path};
use crate::config::GuestId;
use crate::language::Managed;
use crate::transport::client::WsClient;
use crate::transport::DaemonEndpoint;
use cant_protocol::daemon::{
    DaemonEvent, DaemonRequest, DaemonResponse, HealthResponse, WsClientFrame, WsServerFrame,
};
use std::fs::{OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;
use tokio::net::UnixStream;

pub(super) async fn exchange_on_stream(
    stream: UnixStream,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    crate::transport::client::http_rpc_on_unix_stream(stream, request, None).await
}

/// Keep the verified socket for a subsequent operation, never reconnect by path.
pub(crate) async fn exchange(
    stream: &mut UnixStream,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    crate::transport::client::http_rpc_keepalive_on_unix_stream(stream, request).await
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
        match OpenOptions::new().read(true).open(&lock_path) {
            Ok(file) => match file.try_lock_shared() {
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
                    if let Ok(Ok(reply)) = tokio::time::timeout(
                        Duration::from_secs(2),
                        exchange_on_stream(stream, &DaemonRequest::Ping),
                    )
                    .await
                    {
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

/// Live event subscription stream over Protocol v2 WebSocket (`GET /v2/ws`).
pub struct DaemonSubscription {
    ws: WsClient,
    pending: std::collections::VecDeque<DaemonEvent>,
}

impl DaemonSubscription {
    pub async fn next_event(&mut self) -> Result<Option<DaemonEvent>, String> {
        if let Some(event) = self.pending.pop_front() {
            return Ok(Some(event));
        }
        loop {
            match self.ws.recv_frame().await? {
                None => return Ok(None),
                Some(WsServerFrame::Event { event, .. }) => return Ok(Some(event)),
                Some(WsServerFrame::Synced { .. } | WsServerFrame::ResyncRequired { .. }) => {
                    continue
                }
                Some(WsServerFrame::Error { message, .. }) => return Err(message),
                Some(other) => {
                    return Err(format!("Unexpected daemon subscription frame: {other:?}"))
                }
            }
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
    let mut ws = WsClient::from_unix_stream(stream).await?;
    ws.send_frame(&WsClientFrame::Sync {
        epoch: None,
        since: None,
        session_id,
        include_channels,
        include_channel_updates: false,
        include_workspace_pool: false,
        include_output,
    })
    .await?;
    let mut pending = std::collections::VecDeque::new();
    loop {
        match ws.recv_frame().await? {
            Some(WsServerFrame::Synced { .. }) => return Ok(DaemonSubscription { ws, pending }),
            Some(WsServerFrame::Event { event, .. }) => pending.push_back(event),
            Some(WsServerFrame::ResyncRequired { .. }) => continue,
            Some(WsServerFrame::Error { message, .. }) => return Err(message),
            Some(other) => return Err(format!("Unexpected Sync ack: {other:?}")),
            None => {
                return Err(
                    "Cant daemon closed WebSocket connection before acknowledging Sync.".into(),
                )
            }
        }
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

/// Send a single request to any `DaemonEndpoint` (UDS auto-starts locally; HTTP targets remote/loopback).
pub async fn send_endpoint_request(
    endpoint: &DaemonEndpoint,
    request: &DaemonRequest,
    idempotency_key: Option<&str>,
) -> Result<DaemonResponse, String> {
    match endpoint {
        DaemonEndpoint::Unix(path) => {
            let stream = connect_or_spawn(path).await?;
            crate::transport::client::http_rpc_on_unix_stream(stream, request, idempotency_key)
                .await
        }
        DaemonEndpoint::Http(_) => {
            crate::transport::client::http_rpc(endpoint, request, idempotency_key).await
        }
    }
}

/// Send a single request to an already-running `DaemonEndpoint` without auto-starting.
pub async fn send_endpoint_request_if_running(
    endpoint: &DaemonEndpoint,
    request: &DaemonRequest,
    idempotency_key: Option<&str>,
) -> Result<Option<DaemonResponse>, String> {
    match endpoint {
        DaemonEndpoint::Unix(path) => {
            let Ok(stream) = UnixStream::connect(path).await else {
                return Ok(None);
            };
            crate::transport::client::http_rpc_on_unix_stream(stream, request, idempotency_key)
                .await
                .map(Some)
        }
        DaemonEndpoint::Http(_) => {
            crate::transport::client::http_rpc(endpoint, request, idempotency_key)
                .await
                .map(Some)
        }
    }
}

/// Query `GET /v2/health` on any `DaemonEndpoint`.
pub async fn health_endpoint(endpoint: &DaemonEndpoint) -> Result<HealthResponse, String> {
    crate::transport::client::http_health(endpoint).await
}
