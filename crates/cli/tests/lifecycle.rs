use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

struct TestDir(PathBuf);
impl TestDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("cant-{name}-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        let socket = self.0.join("cant.sock");
        if let Ok(mut stream) = UnixStream::connect(socket) {
            let _ = stream.write_all(b"{\"type\":\"shutdown\"}\n");
        }
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn cli(socket: &Path, cmd: &str) {
    let base = socket.parent().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", base.join("data"))
        .env("CANT_CONFIG", base.join("config.toml"))
        .arg("--socket")
        .arg(socket)
        .arg(cmd)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{cmd}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
fn request(socket: &Path, kind: &str) -> (Value, BufReader<UnixStream>) {
    exchange(socket, json!({"type": kind}))
}
fn exchange(socket: &Path, message: Value) -> (Value, BufReader<UnixStream>) {
    let stream = UnixStream::connect(socket).unwrap();
    // REPL requests may cold-start a debug Steel runner on slower CI hosts.
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let mut reader = BufReader::new(stream);
    writeln!(reader.get_mut(), "{message}").unwrap();
    (read_frame(&mut reader), reader)
}
fn read_frame(reader: &mut BufReader<UnixStream>) -> Value {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    serde_json::from_str(&line).unwrap()
}
#[test]
fn repl_ignores_non_unicode_environment_entries() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = TestDir::new("env-bytes");
    let socket = dir.0.join("cant.sock");
    let output = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_CONFIG", dir.0.join("config.toml"))
        .env("CARGO_DEMO", OsStr::from_bytes(b"\xff"))
        .arg("--socket")
        .arg(&socket)
        .args(["repl", "(+ 2 3)"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("⇒ 5"));
}

#[test]
fn shutdown_idle_creates_nothing() {
    let dir = TestDir::new("idle");
    let socket = dir.0.join("missing/cant.sock");
    cli(&socket, "shutdown");
    assert!(!socket.parent().unwrap().exists());
}
#[test]
fn shutdown_retries_acknowledged_but_missed_wakeup() {
    let dir = TestDir::new("missed");
    let socket = dir.0.join("cant.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut line = String::new();
            BufReader::new(&stream).read_line(&mut line).unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&line).unwrap()["type"],
                "shutdown"
            );
            stream.write_all(b"{\"type\":\"ok\"}\n").unwrap();
        }
        // Leave a stale socket behind, as if the daemon exited abruptly.
    });
    cli(&socket, "shutdown");
    assert!(server.is_finished());
    server.join().unwrap();
    cli(&socket, "restart");
    assert_eq!(request(&socket, "ping").0["type"], "pong");
    cli(&socket, "shutdown");
}

#[test]
fn single_shutdown_frame_with_subscribers() {
    let dir = TestDir::new("broadcast");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let subscribers = subscribers(&socket);
    assert_eq!(request(&socket, "shutdown").0["type"], "ok");
    for mut reader in subscribers {
        assert_eq!(reader.read_line(&mut String::new()).unwrap(), 0);
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while socket.exists() {
        assert!(
            std::time::Instant::now() < deadline,
            "accept loop still running"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn subscribers(socket: &Path) -> Vec<BufReader<UnixStream>> {
    (0..3)
        .map(|_| {
            let (reply, reader) = request(socket, "subscribe");
            assert_eq!(reply["type"], "ok");
            reader
        })
        .collect()
}

#[test]
fn restart_idle_then_live_with_subscribers() {
    let dir = TestDir::new("restart");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "restart");
    let pid = || request(&socket, "ping").0["pid"].as_u64().unwrap();
    let old = pid();
    let subscribers = subscribers(&socket);
    cli(&socket, "restart");
    assert_ne!(old, pid());
    for mut reader in subscribers {
        assert_eq!(reader.read_line(&mut String::new()).unwrap(), 0);
    }
    cli(&socket, "shutdown");
    assert!(!socket.exists());
    cli(&socket, "shutdown");
}

fn eval(socket: &Path, code: &str) -> Value {
    exchange(socket, json!({
        "type": "repl",
        "key": {"sessionId": "session-a", "cwd": socket.parent().unwrap(), "disabledNamespaces": ["ignored"]},
        "request": {"op": "eval", "code": code},
    })).0
}

fn attach(socket: &Path, session: &str, id: &str, capabilities: Value) -> BufReader<UnixStream> {
    let (ack, adapter) = exchange(
        socket,
        json!({
            "type": "attach_adapter", "session_id": session, "adapter_id": id, "capabilities": capabilities,
        }),
    );
    assert_eq!(ack["type"], "adapter_attached", "{ack}");
    adapter
}

fn detach(mut adapter: BufReader<UnixStream>) {
    adapter.get_ref().shutdown(Shutdown::Write).unwrap();
    assert_eq!(adapter.read_line(&mut String::new()).unwrap(), 0);
}

fn assert_eval(reply: Value, generation: u64, preview: &str) {
    assert_eq!(reply["status"], "ok", "{reply}");
    assert_eq!(reply["generation"], generation, "{reply}");
    assert_eq!(reply["rawValue"]["preview"], preview, "{reply}");
}

#[test]
fn unrelated_adapter_lifecycle_preserves_workspace() {
    let dir = TestDir::new("catalog-unrelated");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    assert_eval(eval(&socket, "(define retained 41) retained"), 1, "41");
    let other = attach(&socket, "session-b", "adapter-b", json!([]));
    assert_eval(eval(&socket, "retained"), 1, "41");
    detach(other);
    assert_eval(eval(&socket, "retained"), 1, "41");
}

#[test]
fn workspace_uses_current_adapter_and_only_resets_for_visible_metadata_changes() {
    let dir = TestDir::new("catalog-visible");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let capabilities = |result, ignored_description| {
        json!([
            {"toolName": "echo", "apiPath": ["fixture", "echo"], "description": "Echo a string.",
             "paramsSchema": {"type": "object", "properties": {"message": {"type": "string"}}},
             "steelPositional": ["message"], "resultSchema": {"type": result}},
            {"toolName": "ignored", "apiPath": ["ignored", "fixture"], "description": ignored_description,
             "paramsSchema": {"type": "object"}},
        ])
    };
    let original = attach(
        &socket,
        "session-a",
        "original",
        capabilities("string", "Before"),
    );
    assert_eval(eval(&socket, "(define retained 41) retained"), 1, "41");

    let mut replacement_capabilities = capabilities("string", "After");
    replacement_capabilities.as_array_mut().unwrap().extend([
        json!({"toolName": "invalid", "apiPath": ["fixture", "bad-path"],
               "description": "Invalid binding path.", "paramsSchema": {"type": "object"}}),
        json!({"toolName": "duplicate", "apiPath": ["fixture", "echo"],
               "description": "Duplicate binding path.", "paramsSchema": {"type": "object"}}),
    ]);
    let mut replacement = attach(
        &socket,
        "session-a",
        "replacement",
        replacement_capabilities,
    );
    detach(original);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let invocation = read_frame(&mut replacement);
            assert_eq!(invocation["type"], "invoke_capability");
            assert_eq!(invocation["args"], json!({"message":"hello"}));
            let response = json!({"type":"adapter_result", "call_id":invocation["call_id"],
                "ok":true, "value":"new adapter"});
            writeln!(replacement.get_mut(), "{response}").unwrap();
        });
        assert_eval(
            eval(&socket, "(list retained (fixture/echo \"hello\"))"),
            1,
            "(41 \"new adapter\")",
        );
    });

    let changed = attach(
        &socket,
        "session-a",
        "changed",
        capabilities("number", "After"),
    );
    detach(replacement);
    let lost = eval(&socket, "(fixture/echo \"do not execute\")");
    assert_eq!(lost["status"], "lost", "{lost}");
    assert_eq!(lost["generation"], 2);
    assert!(lost.get("submissionId").is_none());
    assert!(lost["text"].as_str().unwrap().contains("catalog_changed"));
    assert_eval(eval(&socket, "42"), 2, "42");
    detach(changed);
}

#[test]
fn spawned_daemon_does_not_inherit_flock_fd() {
    use std::fs::OpenOptions;
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;

    let dir = TestDir::new("flock-fd");
    let socket = dir.0.join("cant.sock");
    let lock_path = dir.0.join("cache.lock");

    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)
        .unwrap();
    let lock_fd = lock_file.as_raw_fd();
    assert_eq!(
        unsafe { libc::flock(lock_fd, libc::LOCK_EX | libc::LOCK_NB) },
        0,
        "failed to acquire initial flock"
    );

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_cant"));
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_CONFIG", dir.0.join("config.toml"))
        .arg("--socket")
        .arg(&socket)
        .arg("ping");
    unsafe {
        // Mirror an automation runner passing a non-CLOEXEC lease FD to its child.
        cmd.pre_exec(move || {
            if libc::fcntl(lock_fd, libc::F_SETFD, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "ping: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    // Drop the parent handle; if the detached daemon inherited lock_fd, flock stays held.
    drop(lock_file);

    let probe = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .unwrap();
    let rc = unsafe { libc::flock(probe.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    assert_eq!(
        rc,
        0,
        "detached daemon is still holding inherited flock: {}",
        std::io::Error::last_os_error()
    );
    // Confirm the daemon is still alive while we hold the exclusive lock.
    assert_eq!(request(&socket, "ping").0["type"], "pong");
    cli(&socket, "shutdown");
}

#[test]
fn spawned_daemon_strips_ephemeral_env_and_detaches_cwd() {
    let dir = TestDir::new("env-cwd");
    let socket = dir.0.join("cant.sock");
    let ephemeral_cwd = dir.0.join("ephemeral-work");
    std::fs::create_dir(&ephemeral_cwd).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_cant"))
        .current_dir(&ephemeral_cwd)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_CONFIG", dir.0.join("config.toml"))
        .env("CARGO_TARGET_DIR", "/workspace/demo-target")
        .env("BEAVER_RUN_ID", "demo-run-1")
        .env("VIRTUAL_ENV", "/workspace/demo-venv")
        .env("CANT_WORKER", "1")
        .env("CARGO_HOME", "/workspace/demo-cargo-home")
        .arg("--socket")
        .arg(&socket)
        .arg("ping")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "ping: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let pong = request(&socket, "ping").0;
    assert_eq!(pong["type"], "pong");
    #[cfg(target_os = "linux")]
    {
        let pid = pong["pid"].as_u64().unwrap();
        assert_eq!(
            std::fs::read_link(format!("/proc/{pid}/cwd")).unwrap(),
            PathBuf::from("/")
        );
    }
    std::fs::remove_dir(&ephemeral_cwd).unwrap();

    // Evaluate with an empty WorkspaceKey::env so system/exec observes the daemon's own env.
    let probe = r#"(get (system/exec "sh" '("-c" "printf '%s|%s|%s|%s|%s' \"${CARGO_TARGET_DIR-UNSET}\" \"${BEAVER_RUN_ID-UNSET}\" \"${VIRTUAL_ENV-UNSET}\" \"${CANT_WORKER-UNSET}\" \"${CARGO_HOME-UNSET}\"")) 'stdout)"#;
    assert_eval(
        eval(&socket, probe),
        1,
        "UNSET|UNSET|UNSET|UNSET|/workspace/demo-cargo-home",
    );
    cli(&socket, "shutdown");
}

#[test]
fn spawned_daemon_handles_relative_socket_path() {
    let dir = TestDir::new("rel-sock");
    let abs_socket = dir.0.join("cant.sock");

    let ping = Command::new(env!("CARGO_BIN_EXE_cant"))
        .current_dir(&dir.0)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", "./data")
        .env("CANT_CONFIG", "./config.toml")
        .args(["--socket", "./cant.sock", "ping"])
        .output()
        .unwrap();
    assert!(
        ping.status.success(),
        "ping: {}",
        String::from_utf8_lossy(&ping.stderr)
    );
    assert!(abs_socket.exists());
    assert_eq!(request(&abs_socket, "ping").0["type"], "pong");

    let shutdown = Command::new(env!("CARGO_BIN_EXE_cant"))
        .current_dir(&dir.0)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", "./data")
        .env("CANT_CONFIG", "./config.toml")
        .args(["--socket", "./cant.sock", "shutdown"])
        .output()
        .unwrap();
    assert!(
        shutdown.status.success(),
        "shutdown: {}",
        String::from_utf8_lossy(&shutdown.stderr)
    );
    assert!(!abs_socket.exists());
}
