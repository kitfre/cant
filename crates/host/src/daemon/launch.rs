//! Detached daemon spawning, environment sanitization, socket reclamation, and guest switching.

use super::client::{exchange_on_stream, send_daemon_request_if_running};
use super::DaemonSocketGuard;
use crate::config::{CantConfig, GuestId};
use crate::repl::ReplManager;
use cant_protocol::daemon::{DaemonRequest, DaemonResponse};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UnixStream;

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

pub(super) fn should_strip_daemon_env(name: &str) -> bool {
    STRIPPED_DAEMON_ENV_KEYS.contains(&name)
        || STRIPPED_DAEMON_ENV_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

pub(super) fn strip_ephemeral_daemon_env(cmd: &mut std::process::Command) {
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

pub(super) fn absolutize_path(path: &Path) -> Result<PathBuf, String> {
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
pub(super) fn strip_deleted_exe_path(path: &Path) -> &Path {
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

pub(super) fn check_language_override(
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
        GuestId::Lua => RunnerExecutable::pin_sibling_lua(exe).map(drop),
        GuestId::Janet => RunnerExecutable::pin_sibling_janet(exe, janet_pin).map(drop),
        GuestId::PsychoScript => RunnerExecutable::pin_sibling_psychoscript(exe).map(drop),
        GuestId::Monty => preflight_monty_runner(exe, monty_pin, monty_runner_env),
    }
}

pub(super) async fn backend_settings(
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

pub(super) async fn set_guest_language(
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
pub(super) async fn set_guest_language_with(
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

pub(super) fn checked_executable(path: &Path) -> Result<PathBuf, String> {
    let exe = strip_deleted_exe_path(path);
    if !exe.is_file() || rustix::fs::access(exe, rustix::fs::Access::EXEC_OK).is_err() {
        return Err(format!(
            "Missing or non-executable daemon binary: {}",
            exe.display()
        ));
    }
    Ok(exe.to_owned())
}

pub(super) enum Launch<'a> {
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

pub(super) fn daemon_command(
    socket_path: &Path,
    launch: Launch<'_>,
) -> Result<std::process::Command, String> {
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
    if guest == GuestId::Lua {
        crate::runner_process::RunnerExecutable::pin_sibling_lua(&exe)?;
    }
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

pub(super) async fn ping_running(path: &Path) -> bool {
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
pub(super) async fn reclaim_socket(socket: &Path) -> Result<Option<DaemonSocketGuard>, String> {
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

pub(super) async fn connect_with_command(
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
