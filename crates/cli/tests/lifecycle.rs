use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

fn rt() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    })
}

fn try_http_rpc(socket: &Path, message: &Value, timeout: Duration) -> Result<Value, String> {
    let mut stream = UnixStream::connect(socket).map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| e.to_string())?;
    let body = serde_json::to_vec(message).map_err(|e| e.to_string())?;
    let head = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(head.as_bytes())
        .map_err(|e| e.to_string())?;
    stream.write_all(&body).map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "missing HTTP header terminator".to_string())?;
    serde_json::from_slice(&raw[split + 4..]).map_err(|e| e.to_string())
}

fn read_http_rpc_sync(stream: &mut UnixStream) -> Value {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    let header_end = loop {
        stream.read_exact(&mut byte).unwrap();
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            break buf.len();
        }
    };
    let head = std::str::from_utf8(&buf[..header_end]).unwrap();
    let len = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

fn write_http_json_sync(stream: &mut UnixStream, value: &Value) {
    let body = serde_json::to_vec(value).unwrap();
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&body).unwrap();
}

struct WsConn(cant_host::transport::client::WsClient);

impl WsConn {
    fn connect(socket: &Path) -> Self {
        let ws = rt()
            .block_on(cant_host::transport::client::WsClient::connect_unix(socket))
            .unwrap();
        Self(ws)
    }

    fn sync(socket: &Path, session_id: Option<&str>, include_channel_updates: bool) -> Self {
        let mut conn = Self::connect(socket);
        let frame = cant_protocol::daemon::WsClientFrame::Sync {
            epoch: None,
            since: None,
            session_id: session_id.map(String::from),
            include_channels: true,
            include_channel_updates,
            include_workspace_pool: true,
            include_output: true,
        };
        rt().block_on(conn.0.send_frame(&frame)).unwrap();
        loop {
            match rt().block_on(conn.0.recv_frame()).unwrap().unwrap() {
                cant_protocol::daemon::WsServerFrame::Synced { .. } => break,
                cant_protocol::daemon::WsServerFrame::Event { .. } => {}
                other => panic!("unexpected frame before Synced: {other:?}"),
            }
        }
        conn
    }

    fn request_json(socket: &Path, req: Value) -> (Value, Self) {
        let mut conn = Self::connect(socket);
        let env = json!({"kind": "request", "id": "r1", "request": req});
        rt().block_on(conn.0.send_raw_text(env.to_string()))
            .unwrap();
        match rt().block_on(conn.0.recv_frame()).unwrap().unwrap() {
            cant_protocol::daemon::WsServerFrame::Response { response, .. } => {
                (serde_json::to_value(response).unwrap(), conn)
            }
            other => panic!("expected WS Response frame, got {other:?}"),
        }
    }

    fn next_event(&mut self) -> Value {
        match rt()
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(15), self.0.recv_frame()).await
            })
            .expect("timed out waiting for WS event")
            .unwrap()
            .expect("WS closed unexpectedly")
        {
            cant_protocol::daemon::WsServerFrame::Event { event, .. } => {
                serde_json::to_value(event).unwrap()
            }
            other => panic!("expected WS Event frame, got {other:?}"),
        }
    }

    fn next_frame_json(&mut self) -> Value {
        let frame = rt()
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(15), self.0.recv_frame()).await
            })
            .expect("timed out waiting for WS frame")
            .unwrap()
            .expect("WS closed unexpectedly");
        serde_json::to_value(frame).unwrap()
    }

    fn send_json(&mut self, value: &Value) {
        rt().block_on(self.0.send_raw_text(value.to_string()))
            .unwrap();
    }

    fn wait_closed(&mut self) {
        loop {
            match rt().block_on(async {
                tokio::time::timeout(Duration::from_secs(15), self.0.recv_frame()).await
            }) {
                Ok(Ok(None)) | Ok(Err(_)) => return,
                Ok(Ok(Some(_))) => continue,
                Err(_) => panic!("timed out waiting for WS close"),
            }
        }
    }

    fn close(mut self) {
        rt().block_on(self.0.close());
    }
}

struct TestDir(PathBuf);
impl TestDir {
    fn new(name: &str) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().canonicalize().unwrap();
        let path = root.join(format!("cant-{name}-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        let data = path.join("data");
        std::fs::create_dir(&data).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self(path)
    }
}
impl Drop for TestDir {
    fn drop(&mut self) {
        let socket = self.0.join("cant.sock");
        let _ = try_http_rpc(
            &socket,
            &json!({"type": "shutdown"}),
            Duration::from_secs(2),
        );
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn cli_command(socket: &Path) -> Command {
    let base = socket.parent().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_cant"));
    command
        .env_remove("NOTIFY_SOCKET")
        .env_remove("WATCHDOG_USEC")
        .env_remove("WATCHDOG_PID")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", base.join("data"))
        .env("CANT_CONFIG", base.join("config.toml"))
        .arg("--socket")
        .arg(socket);
    command
}
fn cli(socket: &Path, cmd: &str) {
    let output = cli_command(socket).arg(cmd).output().unwrap();
    assert!(
        output.status.success(),
        "{cmd}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
fn request(socket: &Path, kind: &str) -> (Value, ()) {
    exchange(socket, json!({"type": kind}))
}
fn exchange(socket: &Path, message: Value) -> (Value, ()) {
    // REPL requests may cold-start a debug runner on slower CI hosts.
    (
        try_http_rpc(socket, &message, Duration::from_secs(15)).unwrap(),
        (),
    )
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
fn attach_preserves_active_policy_and_bindings_from_a_subdirectory() {
    // Monty supports implicit subdirectory --attach; Janet requires explicit --workspace-id.
    {
        let language = "monty";
        let dir = TestDir::new("attach-monty");
        let socket = dir.0.join("cant.sock");
        let root = dir.0.join("demo");
        let nested = root.join("src");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(
            dir.0.join("config.toml"),
            json!({"language":language}).to_string(),
        )
        .unwrap();
        let run = |cwd: &Path, args: &[&str], ok| {
            let out = cli_command(&socket)
                .env("CANT_MONTY_RUNNER", env!("CARGO_BIN_EXE_cant-monty-runner"))
                .current_dir(cwd)
                .args(args)
                .output()
                .unwrap();
            assert_eq!(out.status.success(), ok, "{language} {args:?}: {out:?}");
            String::from_utf8(out.stdout).unwrap()
        };
        let owner = |code| {
            run(
                &root,
                &[
                    "repl",
                    "--language",
                    language,
                    "--session",
                    "codex-demo",
                    "--disable",
                    "agents",
                    "--driver",
                    "codex",
                    code,
                ],
                true,
            )
        };
        owner("answer = 42");
        let vars = run(&nested, &["repl", "--attach", "--op", "inspect"], true);
        assert!(vars.contains("answer"), "{vars}");
        run(
            &nested,
            &["repl", "--attach", "--disable", "files", "--op", "inspect"],
            false,
        );
        run(&dir.0, &["jobs", "list", "--attach"], false);
        run(
            &nested,
            &["jobs", "list", "--attach", "--session", "codex-missing"],
            false,
        );
        let stale = exchange(
            &socket,
            json!({
                "type":"repl_attached", "workspace_id":"old-workspace",
                "key":{"sessionId":"codex-demo", "cwd":root, "language":language},
                "request":{"op":"reset"}
            }),
        )
        .0;
        assert_eq!(stale["type"], "error", "{stale}");
        assert!(owner("answer").contains("42"));
        cli(&socket, "shutdown");
    }
    {
        let dir = TestDir::new("attach-janet");
        let socket = dir.0.join("cant.sock");
        let root = dir.0.join("demo");
        let nested = root.join("src");
        std::fs::create_dir_all(&nested).unwrap();
        let run = |cwd: &Path, args: &[&str], ok| {
            let out = cli_command(&socket)
                .current_dir(cwd)
                .args(args)
                .output()
                .unwrap();
            assert_eq!(out.status.success(), ok, "janet {args:?}: {out:?}");
            String::from_utf8(out.stdout).unwrap()
        };
        let seeded = run(
            &root,
            &["repl", "--session", "demo", "(def answer 42)"],
            true,
        );
        assert!(seeded.contains("42"), "{seeded}");
        // Janet --attach requires --workspace-id.
        run(&nested, &["repl", "--attach", "--op", "inspect"], false);
        let ws = exchange(&socket, json!({"type":"list_workspaces"})).0;
        let ws_id = ws["workspaces"][0]["workspaceId"]
            .as_str()
            .unwrap()
            .to_owned();
        let vars = run(
            &nested,
            &[
                "repl",
                "--attach",
                "--workspace-id",
                &ws_id,
                "--op",
                "inspect",
            ],
            true,
        );
        assert!(vars.contains("answer"), "{vars}");
        let stale = exchange(
            &socket,
            json!({
                "type":"repl_attached", "workspace_id":"old-workspace",
                "key":{"sessionId":"demo", "cwd":root, "language":"janet"},
                "request":{"op":"reset"}
            }),
        )
        .0;
        assert_eq!(stale["type"], "error", "{stale}");
        assert!(run(&root, &["repl", "--session", "demo", "answer"], true).contains("42"));
        cli(&socket, "shutdown");
    }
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
            let req = read_http_rpc_sync(&mut stream);
            assert_eq!(req["type"], "shutdown");
            write_http_json_sync(&mut stream, &json!({"type": "ok"}));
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
    for mut sub in subscribers {
        sub.wait_closed();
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

fn subscribers(socket: &Path) -> Vec<WsConn> {
    (0..3).map(|_| WsConn::sync(socket, None, false)).collect()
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
    for mut sub in subscribers {
        sub.wait_closed();
    }
    cli(&socket, "shutdown");
    assert!(!socket.exists());
    cli(&socket, "shutdown");
}

#[test]
fn drain_flags_validate_and_legacy_daemon_never_receives_implicit_force() {
    let dir = TestDir::new("legacy-drain");
    let socket = dir.0.join("cant.sock");
    for args in [
        vec!["restart", "--drain", "0"],
        vec!["shutdown", "--drain", "3601"],
        vec!["restart", "--force", "--drain", "1"],
    ] {
        assert!(!cli_command(&socket)
            .args(args)
            .output()
            .unwrap()
            .status
            .success());
    }
    let listener = UnixListener::bind(&socket).unwrap();
    let server = std::thread::spawn(move || {
        let mut client = listener.accept().unwrap().0;
        assert_eq!(
            read_http_rpc_sync(&mut client),
            json!({"type":"drain_shutdown","drain_ms":30000,"restart":true})
        );
        write_http_json_sync(
            &mut client,
            &json!({"type":"error","message":"unknown request"}),
        );
    });
    let output = cli_command(&socket).arg("restart").output().unwrap();
    server.join().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--force"));
}

fn mock_pi(dir: &TestDir) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let pi = dir.0.join("pi");
    std::fs::write(&pi, r#"#!/bin/sh
sess=""
while [ "$#" -gt 0 ]; do
    if [ "$1" = "--session" ] && [ "$#" -gt 1 ]; then sess="$2"; shift 2; else shift; fi
done
if [ -n "${CANT_REPL_LAUNCH:-}" ] && [ -n "${CANT_WORKER_SESSION_ID:-}" ]; then
    printf '%s' "$CANT_REPL_LAUNCH" > "launch.$CANT_WORKER_SESSION_ID.tmp"
    mv "launch.$CANT_WORKER_SESSION_ID.tmp" "launch.$CANT_WORKER_SESSION_ID"
fi
read -r init || exit 1
printf '{"type":"response","id":"init-1","command":"get_state","success":true,"data":{"sessionFile":"%s","sessionId":"mock-pi-1"}}\n' "$sess"
while IFS= read -r line; do
    case "$line" in
        *'"type":"get_commands"'*)
            cid=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
            printf '{"type":"response","id":"%s","command":"get_commands","success":true,"data":{"commands":[{"name":"cant-janet-v1","description":"Cant managed Janet v1","source":"extension","sourceInfo":{"path":"/workspace/demo/ext.ts","source":"cant","scope":"temporary","origin":"package"}}]}}\n' "$cid"
            ;;
        *'"type":"prompt"'*)
            pid=$(printf '%s' "$line" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
            if [ -n "$pid" ]; then
                printf '{"type":"response","id":"%s","command":"prompt","success":true,"data":{"disposition":"started"}}\n' "$pid"
            fi
            echo '{"type":"extension_ui_request","method":"confirm","id":"ready"}'
            read -r confirmation || exit 1
            echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Completed"}}'
            echo '{"type":"agent_settled"}'
            ;;
    esac
done
echo closed > eof
"#).unwrap();
    std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
    pi
}

fn blocked_turn(dir: &TestDir) -> (PathBuf, Value, Value, Value, WsConn) {
    let socket = dir.0.join("cant.sock");
    let pi = mock_pi(dir);
    assert!(cli_command(&socket)
        .env("CANT_PI_BIN", pi)
        .arg("ping")
        .output()
        .unwrap()
        .status
        .success());
    let rpc = |m| exchange(&socket, m).0;
    let room =
        rpc(json!({"type":"channel_open", "name":"demo", "cwd":dir.0}))["channel"]["id"].clone();
    let sid = rpc(json!({"type":"session_start", "driver":"pi", "cwd":dir.0, "handle":"helper", "channel":room}))["session"]["id"].clone();
    let mut events = WsConn::sync(&socket, None, false);
    assert_eq!(
        rpc(json!({"type":"channel_send", "target":room, "body":"@helper draft"}))["type"],
        "channel_sent"
    );
    let permission = next_permission(&mut events);
    assert_eq!(
        rpc(json!({"type":"session_prompt", "session_id":sid, "prompt":"follow-up"}))["type"],
        "ok"
    );
    (socket, room, sid, permission, events)
}

fn next_permission(events: &mut WsConn) -> Value {
    loop {
        let event = events.next_event();
        if event["event"] == "session_permission_requested" {
            return event["request"]["requestId"].clone();
        }
    }
}

fn wait_for_ping(socket: &Path) -> Value {
    // The old listener can still accept connections during shutdown. Wait for
    // a reply from the replacement without using the auto-starting CLI.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let pong: Value = loop {
        if let Ok(reply) = try_http_rpc(socket, &json!({"type": "ping"}), Duration::from_secs(2)) {
            break reply;
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(pong["type"], "pong");
    pong
}

#[test]
fn idle_restart_waits_for_repl_reply_and_preserves_relative_data_dir() {
    let dir = TestDir::new("idle-restart");
    let socket = dir.0.join("cant.sock");
    std::fs::write(
        dir.0.join("config.toml"),
        r#"{"language":"monty","persistence":{"dataDir":"state"}}"#,
    )
    .unwrap();
    let mut daemon = cli_command(&socket)
        .current_dir(&dir.0)
        .env_remove("CANT_DATA_DIR")
        .env("CANT_PI_BIN", mock_pi(&dir))
        .env("CANT_MONTY_RUNNER", env!("CARGO_BIN_EXE_cant-monty-runner"))
        .arg("daemon")
        .spawn()
        .unwrap();
    assert_eq!(wait_for_ping(&socket)["pid"], daemon.id());
    assert!(dir.0.join("state/cant.db").is_file());
    let started = exchange(&socket, json!({"type":"session_start", "driver":"pi", "cwd":dir.0, "handle":"lead", "role":"steward"})).0;
    let sid = started["session"]["id"].as_str().unwrap();
    // Deliberately exceed the ordinary 250ms shutdown acknowledgement barrier.
    let reply = exchange(
        &socket,
        json!({
            "type": "repl",
            "key": {"sessionId": sid, "cwd": dir.0, "language": "monty", "disabledNamespaces": ["ignored"]},
            "request": {"op": "eval", "code": "daemon.restart()\nsystem.run(['sleep', '0.6']).ok"},
        }),
    )
    .0;
    assert_eval(reply, 1, "True");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while daemon.try_wait().unwrap().is_none() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(daemon.wait().unwrap().success());
    assert_ne!(wait_for_ping(&socket)["pid"], daemon.id());
    let history = exchange(&socket, json!({"type":"session_history", "session_id":sid})).0;
    assert_eq!(history["session"]["id"], sid, "{history}");
    cli(&socket, "shutdown");
}

#[test]
fn steward_controls_via_janet_and_rpc_restart_only_the_test_daemon() {
    let dir = TestDir::new("steward-controls");
    let (socket, room, peer, first, mut events) = blocked_turn(&dir);
    let rpc = |m| exchange(&socket, m).0;
    let old_pid = request(&socket, "ping").0["pid"].clone();
    let signal = |id: &str| json!({"type":"client_signal", "session_id":id, "target":"web", "kind":"refresh"});
    let restart = |id: &str| json!({"type":"request_daemon_restart", "session_id":id});
    for id in [peer.as_str().unwrap(), "unknown"] {
        for message in [signal(id), restart(id)] {
            let reply = rpc(message);
            assert_eq!(reply["type"], "error", "{reply}");
            assert!(reply["message"].as_str().unwrap().contains("Steward"));
        }
    }
    let started = rpc(json!({"type":"session_start", "driver":"pi", "cwd":dir.0,
        "handle":"lead", "channel":room, "role":"steward"}));
    let sid = started["session"]["id"].as_str().unwrap();
    assert_eq!(
        rpc(json!({"type":"session_prompt", "session_id":sid, "prompt":"Update"}))["type"],
        "ok"
    );
    let lead = next_permission(&mut events);
    let janet = |code| eval_managed(&socket, sid, code);
    for (code, expected) in [
        (
            r#"(capabilities/list :namespace "client")"#,
            "client/signal",
        ),
        (
            r#"(capabilities/search "restart" :namespace "daemon")"#,
            "daemon/restart",
        ),
        (
            r#"(capabilities/describe "daemon/restart")"#,
            "drain-timeout",
        ),
    ] {
        let reply = janet(code);
        assert!(
            reply["text"].as_str().unwrap().contains(expected),
            "{reply}"
        );
    }
    assert_eval(
        janet(
            r#"(= (get (client/signal "web" "refresh" :reason "  assets\n updated ") :target) "web")"#,
        ),
        1,
        "true",
    );
    loop {
        let event = events.next_event();
        if event["event"] == "client_signal" {
            assert_eq!(
                event,
                json!({"event":"client_signal", "target":"web", "kind":"refresh",
                "from_session_id":sid, "from_handle":"lead", "channel_id":room, "reason":"assets updated"})
            );
            break;
        }
    }
    assert_eq!(rpc(signal(sid))["type"], "client_signaled");
    assert_eval(
        janet(
            r#"(not (get (daemon/restart :reason "update" :drain-timeout 30) :already-scheduled))"#,
        ),
        1,
        "true",
    );
    assert_eq!(
        rpc(restart(sid)),
        json!({"type":"restart_scheduled", "active_turns":2, "already_scheduled":true})
    );
    let allow = |id| {
        assert_eq!(
            rpc(
                json!({"type":"session_permission_respond", "session_id":peer, "request_id":id, "option_id":"allow"})
            )["type"],
            "ok"
        )
    };
    assert_eq!(
        rpc(
            json!({"type":"session_permission_respond", "session_id":sid, "request_id":lead, "option_id":"allow"})
        )["type"],
        "ok"
    );
    allow(first);
    allow(next_permission(&mut events));
    events.wait_closed();
    let pong = wait_for_ping(&socket);
    assert_ne!(pong["pid"], old_pid);
    assert_eq!(
        rpc(json!({"type":"session_history", "session_id":peer}))["turns"][3]["text"],
        "Completed"
    );
    cli(&socket, "shutdown");
}

#[test]
fn drain_keeps_permissions_and_accepted_queue_live_but_rejects_fresh_work() {
    let dir = TestDir::new("drain");
    let (socket, room, sid, first, mut events) = blocked_turn(&dir);
    let rpc = |m| exchange(&socket, m).0;
    for invalid in [0, 3_600_001] {
        assert_eq!(
            rpc(json!({"type":"drain_shutdown", "drain_ms":invalid}))["type"],
            "error"
        );
    }
    let (snapshot, _) = exchange(&socket, json!({"type":"drain_shutdown", "drain_ms":30000}));
    assert_eq!(snapshot["total"], 2, "{snapshot}");
    assert_eq!(snapshot["queued"], 1);
    assert_eq!(snapshot["sessions"][0]["pending_permissions"], 1);
    assert_eq!(snapshot["sessions"][0]["turn_seq"], 1);
    assert!(!snapshot.to_string().contains("draft"));
    for message in [
        json!({"type":"session_prompt", "session_id":sid, "prompt":"late"}),
        json!({"type":"session_start", "driver":"pi", "cwd":dir.0}),
        json!({"type":"session_resume", "session_id":sid}),
        json!({"type":"channel_send", "target":room, "body":"late"}),
        json!({"type":"channel_open", "name":"other", "message":"late"}),
    ] {
        let error = rpc(message);
        assert!(
            error["message"]
                .as_str()
                .is_some_and(|m| m.contains("draining")),
            "{error}"
        );
    }
    // Under Janet, draining rejects new REPL admissions outright at scope capture.
    let error = eval_managed(&socket, sid.as_str().unwrap(), "(+ 1 1)");
    assert_eq!(error["type"], "error", "{error}");
    let mut restart = cli_command(&socket)
        .args(["restart", "--drain", "60"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut progress = BufReader::new(restart.stderr.take().unwrap());
    let mut lines = String::new();
    progress.read_line(&mut lines).unwrap();
    progress.read_line(&mut lines).unwrap();
    assert!(
        lines.contains("1 queued") && lines.contains("@helper") && lines.contains("turn 1"),
        "{lines}"
    );
    assert!(!lines.contains("draft") && !lines.contains(dir.0.to_str().unwrap()));
    assert!(restart.try_wait().unwrap().is_none());
    let later = rpc(json!({"type":"drain_shutdown", "drain_ms":3600000}));
    assert!(later["remaining_ms"].as_u64().unwrap() < snapshot["remaining_ms"].as_u64().unwrap());
    let allow = |id| {
        assert_eq!(
            rpc(
                json!({"type":"session_permission_respond", "session_id":sid, "request_id":id, "option_id":"allow"})
            )["type"],
            "ok"
        )
    };
    allow(first);
    let second = next_permission(&mut events);
    let last = rpc(json!({"type":"drain_shutdown", "drain_ms":1000}));
    assert_eq!(last["total"], 1);
    assert_eq!(last["queued"], 0);
    allow(second);
    assert!(restart.wait().unwrap().success());
    assert!(dir.0.join("eof").exists());
    let history = rpc(json!({"type":"session_history", "session_id":sid}));
    assert_eq!(history["session"]["status"], "hibernated", "{history}");
    assert_eq!(history["turns"].as_array().unwrap().len(), 4);
    assert_eq!(history["turns"][3]["text"], "Completed");
    let messages = rpc(json!({"type":"channel_read", "channel":room}));
    assert_eq!(messages["messages"].as_array().unwrap().len(), 2);
    assert_eq!(messages["messages"][1]["body"], "Completed");
    cli(&socket, "shutdown");
}

fn wait_for_shutdown(socket: &Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(8);
    while socket.exists() {
        assert!(std::time::Instant::now() < deadline, "daemon still running");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn drain_expiry_and_force_interrupt_only_the_claimed_turn() {
    for (name, force) in [("drain-force", true), ("drain-expire", false)] {
        let dir = TestDir::new(name);
        let (socket, _, sid, _, _events) = blocked_turn(&dir);
        let snapshot = exchange(
            &socket,
            json!({"type":"drain_shutdown", "drain_ms":if force {30000} else {250}}),
        )
        .0;
        assert_eq!(snapshot["total"], 2);
        if force {
            let out = cli_command(&socket)
                .args(["shutdown", "--force"])
                .output()
                .unwrap();
            assert!(out.status.success());
        }
        wait_for_shutdown(&socket);
        // Check the restart boundary before boot recovery can claim the
        // interruption and start a replacement driver from the user's PATH.
        let cfg = cant_host::config::PersistenceConfig {
            data_dir: Some(dir.0.join("data")),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        let store = cant_host::store::StateStore::open(&cfg).unwrap().0;
        store.reconcile_previous_epoch().unwrap();
        let snapshot = store.load_sessions_snapshot().unwrap();
        let [session] = snapshot.sessions.as_slice() else {
            panic!("expected only the blocked session");
        };
        assert_eq!(session.row.summary.id, sid.as_str().unwrap());
        assert_eq!(
            session.row.summary.status,
            cant_protocol::daemon::SessionStatus::Interrupted
        );
        assert_eq!(session.row.interrupted_turn_seq, Some(1));
        assert_eq!(session.turns.len(), 1);
        store.shutdown();
    }
}

#[test]
fn channels_update_accepts_janet_keywords_and_keeps_the_caller_scoped() {
    let dir = TestDir::new("room-patch");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code| eval_for(&socket, "cli-demo", code);
    assert_eq!(run(r#"(channels/open :name "garden")"#)["status"], "ok");
    let mut updates = WsConn::sync(&socket, Some("session-a"), true);
    assert_eval(
        run(r##"
            (def updated (channels/update "#garden" :name "grove" :topic "planting"
                                          :visibility :private :pinned true))
            (and (get updated :pinned) (= (get updated :topic) "planting")
                 (= (get updated :visibility) "private"))
        "##),
        1,
        "true",
    );
    // The outsider's next event must be for a different public room.
    assert_eq!(run(r#"(channels/open :name "meadow")"#)["status"], "ok");
    assert_eq!(updates.next_event()["channel"]["name"], "meadow");
    assert_eval(
        run(
            r##"(get (channels/update "#grove" :topic "" :visibility :public :pinned false) :pinned)"##,
        ),
        1,
        "false",
    );
    assert_eq!(updates.next_event()["channel"]["name"], "grove");
    assert_eq!(
        eval(&socket, r##"(channels/update "#grove" :pinned true)"##)["status"],
        "error"
    );
}

#[test]
fn topic_rooms_accept_janet_group_and_atomic_mount_edits() {
    let dir = TestDir::new("topic-room");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code| eval_for(&socket, "cli-demo", code);
    let code = format!(
        r##"
        (def topic (get (channels/open :name "notes" :visibility :private :group "Drafts" :workspaces []) :channel))
        (def grouped (channels/update "#notes" :group "Garden"))
        (channels/open :name "flowers" :group "Garden")
        (def promoted (channels/update "#flowers" :hub true))
        (def demoted (channels/update "#flowers" :hub false))
        (def changed (channels/set-workspaces "#notes" [{:?} {{"path" {:?} "label" "Ideas"}}] :expected-rev 0))
        (and (get topic :hub) (get grouped :hub) (get promoted :hub) (not (get demoted :hub))
             (= (get topic :visibility) "private") (= (get topic :group) "Drafts")
             (= (get grouped :group) "Garden") (= (get changed :workspaces-rev) 1)
             (= (get (get (get changed :workspaces) 1) :label) "Ideas"))
    "##,
        dir.0,
        dir.0.join("ideas")
    );
    std::fs::create_dir(dir.0.join("ideas")).unwrap();
    assert_eval(run(&code), 1, "true");
    assert_eq!(
        run(r##"(channels/set-workspaces "#notes" [] :expected-rev 0)"##)["status"],
        "error"
    );
    assert_eval(
        run(r##"
        (def ungrouped (channels/update "#notes" :group cant/null))
        (channels/set-workspaces "#notes" [] :expected-rev 1)
        (channels/archive "#notes")
        (def restored (channels/restore "#notes"))
        (and (not (get ungrouped :hub)) (nil? (get ungrouped :group)) (= (get restored :workspaces-rev) 2))
    "##),
        1,
        "true",
    );
}

fn pool_command(root: &Path) -> Command {
    let mut cmd = cli_command(&root.join("cant.sock"));
    cmd.current_dir(root)
        .env("CANT_CONFIG", root.join("config/config.json"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env_remove("CANT_POOL_DIR");
    cmd
}

fn pool_ok(root: &Path, args: &[&str]) -> String {
    let out = pool_command(root).arg("pool").args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn pool_config_round_trip_is_offline_and_preserves_other_settings() {
    let dir = TestDir::new("pool-config");
    let root = dir.0.canonicalize().unwrap();
    let path = root.join("config/config.json");
    let repo = root.join("demo");
    for name in ["demo", "library", "config"] {
        std::fs::create_dir(root.join(name)).unwrap();
    }
    let original = json!({"workerDriver":"pi", "disabledNamespaces":["web"], "persistence":{"maxTotalMb":48,"enabled":false}, "strict":true});
    std::fs::write(&path, original.to_string()).unwrap();
    let stored = || serde_json::from_slice::<Value>(&std::fs::read(&path).unwrap()).unwrap();
    let run = |args: &[&str]| pool_ok(&root, args);
    let pool_dir = root.join("pool");
    let path_arg = pool_dir.to_str().unwrap();
    let saved = run(&[
        "set",
        "--pool-dir",
        path_arg,
        "--slots",
        "4",
        "--sccache",
        "off",
    ]);
    assert!(saved.contains("cant restart"));
    let add = "add ./demo --slots 2 --base-ref trunk --overlay .env --overlay assets:symlink \
               --sibling lib=./library --run-cmd cargo run --release";
    assert!(run(&add.split_whitespace().collect::<Vec<_>>()).contains("cant restart"));

    let cfg = stored();
    let shown: Value = serde_json::from_str(&run(&["config", "--json"])).unwrap();
    assert_eq!(shown, json!({"poolDir":pool_dir,"pool":cfg["pool"]}));
    assert_eq!(shown["pool"]["slots"], 4);
    assert_eq!(shown["pool"]["sccache"], "off");
    assert_eq!(
        shown["pool"]["repos"][repo.to_str().unwrap()],
        json!({
            "slots":2, "baseRef":"trunk", "siblings":{"lib":root.join("library")},
            "overlay":[{"path":".env","mode":"copy"},{"path":"assets","mode":"symlink"}],
            "runCmd":["cargo","run","--release"]
        })
    );
    assert!(run(&["config"]).contains("symlink"));
    let override_dir = root.join("other");
    let out = pool_command(&root)
        .env("CANT_POOL_DIR", &override_dir)
        .args(["pool", "config", "--json"])
        .output()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["poolDir"],
        json!(override_dir)
    );
    assert_eq!(stored(), cfg);
    assert!(run(&["remove", "demo"]).contains("cant restart"));
    assert!(repo.is_dir());
    run(&["add", "demo"]);
    std::fs::remove_dir(&repo).unwrap();
    run(&["remove", repo.to_str().unwrap()]);
    run(&["set", "--clear-pool-dir"]);
    let cfg = stored();
    assert!(cfg.get("poolDir").is_none());
    assert_eq!(cfg["pool"]["repos"], json!({}));
    assert_eq!(cfg["workerDriver"], "pi");
    assert_eq!(cfg["disabledNamespaces"], json!(["web"]));
    assert_eq!(cfg["persistence"]["maxTotalMb"], 48);
    assert_eq!(cfg["persistence"]["enabled"], false);
    assert_eq!(cfg["strict"], true);
    assert!(!root.join("cant.sock").exists() && !pool_dir.exists());
}

#[test]
fn pool_config_rejects_invalid_edits_without_writing() {
    let dir = TestDir::new("pool-invalid");
    let root = dir.0.canonicalize().unwrap();
    let path = root.join("config/config.json");
    for name in ["demo", "other", "library"] {
        std::fs::create_dir(root.join(name)).unwrap();
    }
    pool_ok(&root, &["add", "demo", "--overlay", ".env"]);
    let reject = |args: &[&str]| {
        let before = std::fs::read(&path).unwrap();
        let out = pool_command(&root)
            .env("CANT_POOL_DIR", root.join("override"))
            .arg("pool")
            .args(args)
            .output()
            .unwrap();
        assert!(!out.status.success() && !out.stderr.is_empty(), "{args:?}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
    };
    reject(&["add", "./demo"]);
    reject(&["add", "missing"]);
    reject(&["add", "other", "--overlay", "../out"]);
    reject(&["add", "other", "--overlay", "local:unknown"]);
    reject(&["add", "other", "--sibling", "slot-1=library"]);
    reject(&[
        "add",
        "other",
        "--sibling",
        "lib=library",
        "--sibling",
        "lib=demo",
    ]);
    reject(&["add", "other", "--slots", "0"]);
    reject(&[
        "set",
        "--pool-dir",
        root.join("cache").to_str().unwrap(),
        "--clear-pool-dir",
    ]);
    reject(&["set", "--slots", "65"]);
    reject(&[
        "set",
        "--pool-dir",
        root.join("demo/pool").to_str().unwrap(),
    ]);
    reject(&["set", "--pool-dir", "relative"]);
    for text in ["{", r#"{"pool":{"slots":"many"}}"#] {
        std::fs::write(&path, text).unwrap();
        reject(&["config", "--json"]);
        reject(&["set", "--slots", "3"]);
        reject(&["add", "other"]);
        reject(&["remove", "demo"]);
    }
}

#[test]
fn pool_live_status_refresh_land_discard_and_reset() {
    use std::process::Stdio;
    let dir = TestDir::new("pool-live");
    let root = dir.0.canonicalize().unwrap();
    let socket = root.join("cant.sock");
    let repo = root.join("demo");
    std::fs::create_dir(&repo).unwrap();
    init_pool_repo(&repo);
    let run = |args: &[&str]| pool_ok(&root, args);
    let unavailable = || {
        let out = pool_command(&root).arg("pool").output().unwrap();
        assert!(!out.status.success());
        String::from_utf8(out.stderr).unwrap()
    };
    assert!(unavailable().contains("not running"));
    assert!(!socket.exists());
    assert!(pool_command(&root)
        .arg("ping")
        .output()
        .unwrap()
        .status
        .success());
    assert!(run(&[]).contains("No matching repository in the running pool."));
    run(&["set", "--sccache", "off"]);
    run(&[
        "add",
        "demo",
        "--base-ref",
        "trunk",
        "--run-cmd",
        "cargo",
        "run",
    ]);

    assert!(pool_command(&root)
        .arg("restart")
        .output()
        .unwrap()
        .status
        .success());
    // A pending local edit must not be mistaken for the live configuration.
    run(&["set", "--sccache", "auto"]);
    let rpc = |request| {
        exchange(&socket, json!({"type":"workspace_pool", "request":request})).0["reply"].clone()
    };
    for action in ["land", "discard", "reset"] {
        let reply = rpc(
            json!({"op":"acquire","repo":repo,"task":"check demo","client":"tester","runId":"run-1"}),
        );
        assert_eq!(reply["kind"], "granted");
        let grant = &reply["grant"];
        let slot = grant["slotId"].as_str().unwrap();
        let token = grant["leaseId"].as_str().unwrap();
        let checkout = Path::new(grant["path"].as_str().unwrap());
        let status = run(&[]);
        for text in [
            slot,
            "leased",
            "tester/run-1",
            "check demo",
            "baseRef: trunk",
            "sccache: off",
        ] {
            assert!(status.contains(text), "missing {text}");
        }
        let snapshot = run(&["list", "--repo", "./demo", "--json"]);
        for text in [&status, &snapshot] {
            assert!(!text.contains(token) && !text.contains("leaseId"));
        }
        let snapshot: Value = serde_json::from_str(&snapshot).unwrap();
        let summary = &snapshot["repos"][0];
        assert_eq!(summary["baseRef"], "trunk");
        assert_eq!(summary["sccache"], "off");
        assert_eq!(summary["slots"][0]["sccache"], "off");
        assert_eq!(summary["runCmd"], json!(["cargo", "run"]));
        assert_eq!(summary["slots"][0]["id"], slot);
        std::fs::write(checkout.join(action), "demo").unwrap();
        if action == "land" {
            pool_git(checkout, "add land");
            pool_git(checkout, "commit -m update");
        }
        let released = rpc(json!({"op":"release","slotId":slot,"leaseId":token}));
        assert_eq!(released["kind"], "updated");
        let refreshed = run(&["refresh", slot]);
        assert!(refreshed.contains(if action == "land" {
            "ready_to_land"
        } else {
            "dirty"
        }));
        let snapshot: Value = serde_json::from_str(&run(&["status", "--json"])).unwrap();
        let version = snapshot["repos"][0]["slots"][0]["version"].to_string();
        if action == "reset" {
            let mut cmd = pool_command(&root);
            cmd.args(["pool", action, slot, "--version", &version]);
            assert_eq!(cmd.output().unwrap().status.code(), Some(2));
            assert!(checkout.join(action).exists());
            assert!(run(&[action, slot, "--version", &version, "--confirm"]).contains("idle"));
            assert!(!checkout.join(action).exists());
            continue;
        }
        if action == "land" {
            let attempt = |args: &[&str]| {
                pool_command(&root)
                    .args(["pool", action, slot, "--version", &version])
                    .args(args)
                    .output()
                    .unwrap()
            };
            assert_eq!(attempt(&[]).status.code(), Some(2));
            assert_eq!(
                attempt(&["--lease-id-stdin", "--session-id", "demo"])
                    .status
                    .code(),
                Some(2)
            );
            // A session ID cannot authorize an external lease. No automatic retry.
            assert_eq!(attempt(&["--session-id", "demo"]).status.code(), Some(1));
            let denied = attempt(&["--lease-id", "not-the-credential"]);
            assert_eq!(denied.status.code(), Some(1));
            assert!(!String::from_utf8_lossy(&denied.stderr).contains("not-the-credential"));
            assert!(!repo.join(action).exists());
        }
        let mut cmd = pool_command(&root);
        cmd.args([
            "pool",
            action,
            slot,
            "--version",
            &version,
            "--lease-id-stdin",
        ]);

        if action == "discard" {
            assert_eq!(cmd.output().unwrap().status.code(), Some(2));
            assert!(checkout.join(action).exists());
            cmd.arg("--confirm");
        }
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(child.stdin.take().unwrap(), "{token}").unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(!String::from_utf8_lossy(&out.stdout).contains(token));
        assert!(!String::from_utf8_lossy(&out.stderr).contains(token));
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8_lossy(&out.stdout).contains("idle"));
        assert_eq!(checkout.join(action).exists(), action == "land");
        assert_eq!(repo.join(action).exists(), action == "land");
    }
    cli(&socket, "shutdown");
}

fn init_pool_repo(repo: &Path) {
    pool_git(repo, "init -b trunk");
    pool_git(repo, "commit --allow-empty -m base");
}

fn pool_git(repo: &Path, args: &str) {
    assert!(Command::new("git")
        .current_dir(repo)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .args(["-c", "user.name=Demo", "-c", "user.email=demo@example.com"])
        .args(args.split_whitespace())
        .output()
        .unwrap()
        .status
        .success());
}

#[test]
fn workspace_pool_janet_keywords_and_durable_config() {
    let dir = TestDir::new("janet-pool");
    let socket = dir.0.join("cant.sock");
    let root = dir.0.canonicalize().unwrap();
    let repo = root.join("demo");
    let cfg = root.join("config/config.json");
    std::fs::create_dir(cfg.parent().unwrap()).unwrap();
    std::fs::create_dir(&repo).unwrap();
    std::fs::write(
        &cfg,
        json!({"poolDir":root.join("pool"),"pool":{"repos":{(repo.to_str().unwrap()):{}}}})
            .to_string(),
    )
    .unwrap();
    init_pool_repo(&repo);

    use std::os::unix::fs::PermissionsExt;
    let pi = root.join("pi");
    std::fs::write(
        &pi,
        r#"#!/bin/sh
read -r init
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
read -r done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(cli_command(&socket)
        .env("CANT_PI_BIN", pi)
        .env("CANT_CONFIG", cfg)
        .env_remove("CANT_POOL_DIR")
        .arg("ping")
        .output()
        .unwrap()
        .status
        .success());
    let rpc = |msg| exchange(&socket, msg).0;
    let room =
        rpc(json!({"type":"channel_open","name":"garden","cwd":repo,"workspaces":[{"path":repo}]}));
    let channel = &room["channel"]["id"];
    let started = rpc(json!({"type":"session_start","driver":"pi","channel":channel,"cwd":repo}));
    assert_eq!(started["type"], "session_started", "{started}");
    let workspaces = || rpc(json!({"type":"list_workspaces"}))["workspaces"].clone();
    assert_eq!(workspaces(), json!([]));
    let restricted = |code: String, env: Value| {
        rpc(
            json!({"type":"repl","key":{"sessionId":"cli-pool","cwd":repo,"disabledNamespaces":["workspaces.acquire"],"env":env},"request":{"op":"eval","code":code}}),
        )
    };
    let src = json!(repo);
    assert_eval(
        restricted("(length (get (workspaces/list) :repos))".into(), json!({})),
        1,
        "1",
    );
    let active = workspaces();
    assert_eq!(active[0]["sessionId"], "cli-pool");
    assert_eq!(active[0]["language"], "janet");
    assert_eq!(active[0]["active"], true);
    assert_eq!(
        restricted(format!("(workspaces/acquire {src})"), json!({}))["status"],
        "error"
    );
    assert_eq!(
        restricted(
            format!(r#"(sessions/start "pi" {src} :workspace {{"task" "demo"}})"#),
            json!({})
        )["status"],
        "error"
    );
    let list = rpc(json!({"type":"workspace_pool","request":{"op":"list"}}));
    assert_eq!(list["reply"]["snapshot"]["repos"][0]["slots"], json!([]));
    let check = r#"(get (system/run ["/bin/sh" "-c" "printf %s $CANT_TEST_VALUE"]) :stdout)"#;
    assert_eval(
        restricted(check.into(), json!({"CANT_TEST_VALUE":"sample"})),
        1,
        "\"sample\"",
    );
    assert_eval(restricted(check.into(), json!({})), 1, "\"\"");
    let secret = "cant_lease_0123456789abcdef0123456789abcdef";
    for code in [
        format!(r#"(print "{secret}") "{secret}""#),
        format!(r#"(error "{secret}")"#),
    ] {
        let result = restricted(code, json!({})).to_string();
        assert!(!result.contains(secret) && result.contains("[redacted]"));
    }
    let malformed =
        rpc(json!({"type":"workspace_pool","request":{"op":"acquire","repo":repo,"ttlMs":secret}}));
    assert_eq!(malformed["type"], "error");
    assert!(!malformed.to_string().contains(secret));
    let reply = eval_for(
        &socket,
        "cli-demo",
        r#"
        (def source (get (get (get (workspaces/list) :repos) 0) :repo))
        (def grant (workspaces/acquire source :task "demo" :base-ref "trunk" :ttl-ms 60000))
        (def slot (get grant :slot-id))
        (def token (get grant :lease-id))
        (workspaces/renew slot :lease-id token :ttl-ms 120000)
        (workspaces/release slot :lease-id token)
        (= (get-in (workspaces/refresh slot) [:state :kind]) "idle")
    "#,
    );
    assert_eval(reply, 1, "true");
    cli(&socket, "shutdown");
}

fn eval(socket: &Path, code: &str) -> Value {
    eval_for(socket, "session-a", code)
}
fn eval_for(socket: &Path, session: &str, code: &str) -> Value {
    exchange(socket, json!({
        "type": "repl",
        "key": {"sessionId": session, "cwd": socket.parent().unwrap(), "disabledNamespaces": ["ignored"]},
        "request": {"op": "eval", "code": code},
    })).0
}
fn eval_managed(socket: &Path, session: &str, code: &str) -> Value {
    let dir = socket.parent().unwrap();
    let launch = std::fs::read_to_string(dir.join(format!("launch.{session}"))).unwrap();
    exchange(
        socket,
        json!({
            "type": "repl_managed_v1",
            "launch": launch.trim(),
            "key": {"sessionId": session, "cwd": dir, "language": "janet"},
            "request": {"op": "eval", "code": code},
        }),
    )
    .0
}

fn attach(socket: &Path, session: &str, id: &str, capabilities: Value) -> WsConn {
    let (ack, adapter) = WsConn::request_json(
        socket,
        json!({
            "type": "attach_adapter", "session_id": session, "adapter_id": id, "capabilities": capabilities,
        }),
    );
    assert_eq!(ack["type"], "adapter_attached", "{ack}");
    adapter
}

fn detach(adapter: WsConn) {
    adapter.close();
}

fn assert_eval(reply: Value, generation: u64, preview: &str) {
    assert_eq!(reply["status"], "ok", "{reply}");
    assert_eq!(reply["generation"], generation, "{reply}");
    assert_eq!(reply["rawValue"]["preview"], preview, "{reply}");
}

fn fixture_cap(name: &str) -> Value {
    json!({
        "toolName":format!("fixture/{name}"), "apiPath":["fixture",name], "description":"Fixture.",
        "paramsSchema":{"type":"object","properties":{"value":{"type":"integer"}}},
        "positional":["value"], "resultSchema":{"type":"integer"}
    })
}

fn answer_once(client: &mut WsConn, tool: &str, check: impl FnOnce()) {
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let call = client.next_frame_json();
            assert_eq!(call["kind"], "invoke_capability", "{call}");
            assert_eq!(call["tool_name"], tool);
            assert_eq!(call["args"], json!({"value":41}));
            let response =
                json!({"kind":"adapter_result", "call_id":call["call_id"], "ok":true, "value":42});
            client.send_json(&response);
        });
        check();
    });
}

fn global_adapter(socket: &Path, id: &str, capabilities: Value) -> WsConn {
    let (ack, conn) = WsConn::request_json(
        socket,
        json!({"type":"attach_adapter", "adapter_id":id,
        "session_id":"provider", "scope":"global", "capabilities":capabilities}),
    );
    assert_eq!(ack["type"], "adapter_attached", "{ack}");
    conn
}

// Record persistent runner starts (but not prelude validation subprocesses).
// exec preserves the PID, and the log detects replacements even after PID reuse.
fn monty_daemon(name: &str) -> (TestDir, PathBuf) {
    use std::os::unix::fs::{symlink, PermissionsExt};
    let dir = TestDir::new(name);
    let socket = dir.0.join("cant.sock");
    let selector = dir.0.join("config.json");
    std::fs::write(&selector, r#"{"language":"monty"}"#).unwrap();
    symlink(
        env!("CARGO_BIN_EXE_cant-monty-runner"),
        dir.0.join("runner"),
    )
    .unwrap();
    let launcher = dir.0.join("launch");
    std::fs::write(
        &launcher,
        r#"#!/bin/sh
if [ "$#" -eq 0 ]; then echo "$$" >> "${0%/*}/pids"; fi
exec "${0%/*}/runner" "$@"
"#,
    )
    .unwrap();
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env_clear()
        .env("HOME", &dir.0)
        .env("TMPDIR", &dir.0)
        .env("CANT_CONFIG", selector)
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_MONTY_RUNNER", launcher)
        .env("CANT_PI_BIN", mock_pi(&dir))
        .env("TOKIO_WORKER_THREADS", "2")
        .arg("--socket")
        .arg(&socket)
        .arg("ping")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    (dir, socket)
}

fn monty_eval(socket: &Path, session: &str, disabled: &[&str], code: &str) -> Value {
    monty_request(socket, session, disabled, json!({"op":"eval","code":code}))
}

fn monty_request(socket: &Path, session: &str, disabled: &[&str], request: Value) -> Value {
    exchange(socket, json!({
        "type": "repl",
        "key": {"sessionId":session,"language":"monty","cwd":socket.parent().unwrap(),"disabledNamespaces":disabled},
        "request":request
    })).0
}

fn assert_retired(reply: Value) {
    assert_eq!(reply["generation"], 1, "{reply}");
    assert_eq!(reply["status"], "error", "{reply}");
    assert!(
        reply["text"].as_str().unwrap().contains("NameError"),
        "{reply}"
    );
}

#[test]
fn monty_visibility_refresh_preserves_state_but_not_dormant_methods() {
    let (dir, socket) = monty_daemon("monty-policy");
    std::fs::write(dir.0.join("sample"), "demo").unwrap();
    let run = |disabled: &[&str], code| monty_eval(&socket, "demo", disabled, code);
    assert_eval(run(&[], "saved = files.read\nkeep = 41\nkeep"), 1, "41");
    let pids = || std::fs::read_to_string(dir.0.join("pids")).unwrap();
    let before = pids();
    assert!(before.trim().parse::<u32>().unwrap() > 0);
    let inspect = monty_request(
        &socket,
        "demo",
        &["files.read"],
        json!({"op":"inspect","name":"keep"}),
    );
    assert_eq!(inspect["status"], "ok", "{inspect}");
    assert_retired(run(&[], "saved('sample')"));
    assert_eval(run(&[], "saved = files.read\nkeep"), 1, "41");
    assert_retired(run(&["files.read"], "saved('sample')"));
    assert_eval(
        run(
            &["files"],
            "files = 7\ncapabilities.describe('files.read') is None",
        ),
        1,
        "True",
    );
    assert_retired(run(&[], "saved('sample')"));
    assert_eval(run(&[], "from cant import files as fresh\n(files, keep, results.get(1), fresh.read('sample').text)"), 1, "(7, 41, 41, 'demo')");
    assert_eq!(before, pids());

    let mount = |name: &str| {
        exchange(&socket, json!({"type":"mount_prelude","language":"monty","name":"demo",
        "source":format!("def _{}(): return 42", name.replace('.', "__")),"exports":[{"name":name,"signature":format!("{name}()")}]})).0
    };
    for name in ["files.demo", "other.files.demo", "other.background.demo"] {
        assert_eq!(mount(name)["type"], "error", "{name}");
    }
    assert_eval(run(&[], "keep"), 1, "41");
    assert_eq!(mount("demo.card")["updated"], true);
    let stopped = run(&[], "keep = 0");
    assert_eq!(stopped["status"], "lost", "{stopped}");
    assert!(stopped.get("submissionId").is_none());
    assert_eq!(stopped["generation"], 2);
    assert_eval(run(&[], "demo.card()"), 2, "42");
    assert_eq!(pids().lines().count(), 2);
}

#[test]
fn monty_flat_mounts_stay_inert_until_an_atomic_qualified_replacement() {
    use cant_host::{
        config::PersistenceConfig,
        store::{StateStore, StoreOp},
    };
    let dir = TestDir::new("monty-migration");
    let socket = dir.0.join("cant.sock");
    std::fs::write(dir.0.join("config.toml"), r#"{"language":"monty"}"#).unwrap();
    let cfg = PersistenceConfig {
        data_dir: Some(dir.0.join("data")),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let store = StateStore::open(&cfg).unwrap().0;
    // Valid pre-upgrade content hashes, not arbitrary corrupt rows. One ID
    // will be republished with both operations, one left untouched on disk.
    let legacy = |name: &str, export: &str, hash: &str| {
        json!({
        "type":"mount_prelude", "language":"monty", "name":name,"sha256":hash,
        "source":format!("def {export}(): return 1"),
        "exports":[{"name":export,"signature":format!("{export}()")}]})
    };
    let old = legacy(
        "demo.main",
        "demo_card",
        "ebeebfbfe017f2aa0ba161f26ad20b1c556daa26bd73ab62b4c6b870d656d8db",
    );
    let other = legacy(
        "demo.extra",
        "demo_badge",
        "60ec4aba9141a141b79842d35d82ef8b24fc1d01ee294c4b40cfe61cc9c9b4de",
    );
    for row in [old.clone(), other] {
        store.send(StoreOp::MountPrelude(serde_json::from_value(row).unwrap()));
    }
    store.shutdown();
    cli(&socket, "ping");
    let rpc = |msg| exchange(&socket, msg).0;
    let list = || rpc(json!({"type":"list_preludes"}))["preludes"].clone();
    assert_eq!(list(), json!([]));
    let error = rpc(old.clone());
    assert_eq!(error["type"], "error", "{error}");
    assert!(error["message"].as_str().unwrap().contains("demo.card"));
    let combined = json!({
        "type":"mount_prelude", "language":"monty", "name":"demo.main", "sha256":old["sha256"],
        "source":"def _demo__card(): return 40\ndef _demo__panel__badge(): return 2",
        "exports":[{"name":"demo.card","signature":"demo.card()"},
                   {"name":"demo.panel.badge","signature":"demo.panel.badge()"}]});
    let mut incomplete = combined.clone();
    incomplete["source"] = json!("def _demo__card(): return 99");
    assert_eq!(rpc(incomplete.clone())["type"], "error");
    assert_eq!(list(), json!([]));
    let mounted = rpc(combined.clone());
    assert_eq!(mounted["updated"], true, "{mounted}");
    assert_ne!(mounted["sha256"], old["sha256"]);
    assert_eq!(rpc(combined.clone())["updated"], false);
    let snapshot = list();
    assert_eq!(snapshot.as_array().unwrap().len(), 1);
    assert_eq!(snapshot[0]["exports"], combined["exports"]);
    let run = |id| {
        monty_eval(
            &socket,
            id,
            &[],
            "from demo import panel\ndemo.card() + panel.badge()",
        )
    };
    assert_eval(run("first"), 1, "42");
    assert_eq!(rpc(incomplete)["type"], "error");
    assert_eq!(rpc(old)["type"], "error");
    assert_eq!(list(), snapshot);
    assert_eval(run("first"), 1, "42");
    cli(&socket, "restart");
    assert_eq!(list(), snapshot);
    assert_eval(run("fresh"), 1, "42");
    for name in ["demo_card", "demo_badge"] {
        let missing = monty_eval(&socket, "fresh", &[], name);
        assert_eq!(missing["status"], "error", "{missing}");
    }
}

#[test]
fn monty_dynamic_names_respect_builtin_mount_and_retired_prefixes() {
    let (_dir, socket) = monty_daemon("monty-prefixes");
    let mounted = exchange(
        &socket,
        json!({"type":"mount_prelude","language":"monty","name":"demo",
        "source":"def _demo__banner__card(): return 42", "exports":[{"name":"demo.banner.card","signature":"demo.banner.card()"}]}),
    )
    .0;
    assert_eq!(mounted["updated"], true, "{mounted}");
    let op =
        |tool: &str, path: &[&str]| json!({"toolName":tool, "apiPath":path, "description":"Demo"});
    let connect = |caps| attach(&socket, "demo", "client", caps);
    let run = |code| {
        monty_eval(
            &socket,
            "demo",
            &["files.read", "system.exec", "hidden"],
            code,
        )
    };
    let first = connect(json!([
        op("fixture/one", &["fixture", "branch", "op"]),
        op("fixture/two", &["fixture", "branch"]),
        op("fixture/three", &["files", "read", "op"]),
        op("fixture/four", &["banner", "op"]),
        op("fixture/five", &["demo", "op"]),
        op("system.run", &["fixture", "decoy"]),
        op("fixture.other_tool", &["fixture", "readURL"]),
        // Dormant provider owns both its exact name and its normalized SDK leaf.
        op("fixture.hidden_tool", &["hidden", "readURL"]),
        op("new/tool", &["fixture", "hiddenTool"]),
        op("hidden.read_url", &["fixture", "alias"]),
        // A single operation may legitimately use its SDK spelling as its tool.
        op("same.read_url", &["same", "readURL"]),
    ]));
    assert_eval(
        run("[c.binding for c in capabilities.list(namespace='fixture')]"),
        1,
        "['fixture.read_url']",
    );
    assert_eval(run("all(capabilities.describe(n) is None for n in ['system.run', 'files.read.op', 'banner.op', 'demo.op'])"), 1, "True");
    assert_eval(
        run("capabilities.describe('same.read_url').binding"),
        1,
        "same.read_url",
    );
    detach(first);
    // Neither an ancestor/descendant nor a tool name may take over an absent leaf.
    let next = connect(json!([
        op("new/child", &["fixture", "read_url", "sub"]),
        op("fixture.read_url", &["fixture", "other"]),
        op("new/other", &["fixture", "otherTool"]),
        fixture_cap("echo"),
    ]));
    assert_eval(
        run("[c.binding for c in capabilities.list(namespace='fixture')]"),
        1,
        "['fixture.echo']",
    );
    assert_eval(
        run("capabilities.describe('fixture.read_url') is None"),
        1,
        "True",
    );
    detach(next);
}

#[test]
fn monty_retires_a_continuous_registration_only_after_observing_its_absence() {
    let (_dir, socket) = monty_daemon("monty-shadow");
    let run = |code| monty_eval(&socket, "demo", &[], code);
    let mut global = global_adapter(&socket, "global", json!([fixture_cap("echo")]));
    let shadow = || attach(&socket, "demo", "local", json!([fixture_cap("echo")]));
    assert_eval(run("saved = fixture.echo\nkeep = 41\nkeep"), 1, "41");
    // Invisible shadow and restoration do not replace the original registration.
    detach(shadow());
    answer_once(&mut global, "fixture/echo", || {
        assert_eval(run("saved(keep)"), 1, "42")
    });
    // The ledger withholds a different scope. Once observed, this absence
    // revokes saved even when the identical global registration wins again.
    let local = shadow();
    assert_eval(
        run("capabilities.describe('fixture.echo') is None"),
        1,
        "True",
    );
    detach(local);
    answer_once(&mut global, "fixture/echo", || {
        assert_retired(run("saved(1)"));
        assert_eval(run("fixture.echo(keep)"), 1, "42");
    });
    detach(global);
}

#[test]
fn monty_identical_adapter_replacement_retires_saved_methods() {
    let (dir, socket) = monty_daemon("monty-adapter");
    let run = |code| monty_eval(&socket, "demo", &[], code);
    let connect = || attach(&socket, "demo", "client", json!([fixture_cap("echo")]));
    let first = connect();
    assert_eval(run("saved = fixture.echo\nkeep = 41\nkeep"), 1, "41");
    // No intervening evaluation: even the adapter id and schema are identical.
    let mut second = connect();
    detach(first);
    answer_once(&mut second, "fixture/echo", || {
        assert_retired(run("saved(1)"));
        assert_eval(run("second = fixture.echo\nsecond(keep)"), 1, "42");
    });
    detach(second);
    assert_retired(run("second(1)"));
    let mut third = connect();
    answer_once(&mut third, "fixture/echo", || {
        assert_retired(run("second(1)"));
        assert_eval(run("fixture.echo(results.get(1))"), 1, "42");
    });
    detach(third);
    assert_eq!(
        std::fs::read_to_string(dir.0.join("pids"))
            .unwrap()
            .lines()
            .count(),
        1
    );
}

#[test]
fn monty_reply_methods_are_scoped_to_the_originating_turn() {
    let (_dir, socket) = monty_daemon("monty-reply");
    let rpc = |msg| exchange(&socket, msg).0;
    let cwd = socket.parent().unwrap();
    let channel =
        rpc(json!({"type":"channel_open", "name":"demo", "cwd":cwd}))["channel"]["id"].clone();
    let started = rpc(
        json!({"type":"session_start", "driver":"pi", "cwd":cwd,"channel":channel, "handle":"helper"}),
    );
    let sid = started["session"]["id"].as_str().unwrap();
    let run = |code| monty_eval(&socket, sid, &[], code);
    let mut events = WsConn::sync(&socket, None, false);
    for turn in 1..=2 {
        let (sent, mut client) = WsConn::request_json(
            &socket,
            json!({
                "type":"channel_send", "target":channel, "body":"@helper demo",
                "reply_capabilities":[fixture_cap("echo")],
            }),
        );
        assert_eq!(sent["type"], "channel_sent", "{sent}");
        let request = next_permission(&mut events);
        answer_once(&mut client, "fixture/echo", || {
            if turn == 1 {
                assert_eval(run("saved = fixture.echo\nkeep = 41\nkeep"), 1, "41");
                assert_eval(run("saved(keep)"), 1, "42");
            } else {
                assert_retired(run("saved(1)"));
                assert_eval(run("fixture.echo(keep)"), 1, "42");
            }
        });
        assert_eq!(
            rpc(
                json!({"type":"session_permission_respond", "session_id":sid,
            "request_id":request, "option_id":"allow"})
            )["type"],
            "ok"
        );
        client.close();
    }
}

#[test]
fn spawned_daemon_does_not_inherit_flock_fd() {
    use std::ffi::CString;
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;

    let dir = TestDir::new("flock-fd");
    let socket = dir.0.join("cant.sock");
    let lock_path = dir.0.join("cache.lock");

    let probe = std::fs::File::create_new(&lock_path).unwrap();
    let lock_path = CString::new(lock_path.as_os_str().as_encoded_bytes()).unwrap();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_cant"));
    cmd.env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_CONFIG", dir.0.join("config.toml"))
        .arg("--socket")
        .arg(&socket)
        .arg("ping");
    unsafe {
        // Open the inheritable lease only in the child. A parallel test forking
        // from this process must not briefly share the locked file description.
        cmd.pre_exec(move || {
            let fd = libc::open(lock_path.as_ptr(), libc::O_RDWR);
            if fd == -1 || libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) == -1 {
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
    let probe = r#"(get (system/run ["sh" "-c" "printf '%s|%s|%s|%s|%s' \"${CARGO_TARGET_DIR-UNSET}\" \"${BEAVER_RUN_ID-UNSET}\" \"${VIRTUAL_ENV-UNSET}\" \"${CANT_WORKER-UNSET}\" \"${CARGO_HOME-UNSET}\""]) :stdout)"#;
    assert_eval(
        eval(&socket, probe),
        1,
        "\"UNSET|UNSET|UNSET|UNSET|/workspace/demo-cargo-home\"",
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
        .env("CANT_DATA_DIR", dir.0.join("data"))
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
        .env("CANT_DATA_DIR", dir.0.join("data"))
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

#[test]
fn plain_build_janet_daemon_evaluates_and_checkpoints_via_runtime_fd_pin() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TestDir::new("jpin");
    let socket = dir.0.join("cant.sock");
    let work = dir.0.join("work");
    std::fs::create_dir(&work).unwrap();

    // Plain cargo build has no baked CANT_BUILD_JANET_SHA256; cant must fd-pin
    // its sibling cant-janet-runner, evaluate Janet, and restore across restart.
    let seed = cli_command(&socket)
        .current_dir(&work)
        .args(["repl", "--session", "demo", "(def x 40) (+ x 2)"])
        .output()
        .unwrap();
    assert!(
        seed.status.success(),
        "{}",
        String::from_utf8_lossy(&seed.stderr)
    );
    assert!(
        String::from_utf8_lossy(&seed.stdout).contains("⇒ 42"),
        "{}",
        String::from_utf8_lossy(&seed.stdout)
    );

    // Restart daemon and confirm persisted Janet checkpoint restores x = 40.
    cli(&socket, "restart");
    let restored = cli_command(&socket)
        .current_dir(&work)
        .args(["repl", "--session", "demo", "(+ x 2)"])
        .output()
        .unwrap();
    assert!(
        restored.status.success(),
        "{}",
        String::from_utf8_lossy(&restored.stderr)
    );
    assert!(
        String::from_utf8_lossy(&restored.stdout).contains("⇒ 42"),
        "{}",
        String::from_utf8_lossy(&restored.stdout)
    );
    cli(&socket, "shutdown");

    // Copy cant into an isolated dir without sibling cant-janet-runner: must fail cleanly.
    let isolated = dir.0.join("isolated-bin");
    std::fs::create_dir(&isolated).unwrap();
    let lone_cant = isolated.join("cant");
    std::fs::copy(env!("CARGO_BIN_EXE_cant"), &lone_cant).unwrap();
    std::fs::set_permissions(&lone_cant, std::fs::Permissions::from_mode(0o700)).unwrap();
    let missing = Command::new(&lone_cant)
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_CONFIG", dir.0.join("config.toml"))
        .arg("--socket")
        .arg(dir.0.join("m.sock"))
        .arg("daemon")
        .output()
        .unwrap();
    assert!(!missing.status.success());
    let stderr = String::from_utf8_lossy(&missing.stderr);
    assert!(
        stderr.contains("cant-janet-runner"),
        "expected missing sibling runner diagnostic, got: {stderr}"
    );
}

fn wait_for_pong_with_new_pid(socket: &Path, old_pid: u64) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < deadline {
        if let Ok(resp) = try_http_rpc(socket, &json!({"type": "ping"}), Duration::from_secs(2)) {
            if resp["type"] == "pong" && resp["pid"].as_u64() != Some(old_pid) {
                return resp;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("daemon did not restart with a new pid after {old_pid}");
}

#[test]
fn set_guest_language_switches_janet_and_monty_with_restart_and_preserves_config() {
    let dir = TestDir::new("lang-sw");
    let socket = dir.0.join("cant.sock");
    let data = dir.0.join("data");
    let cfg_path = dir.0.join("config.json");
    let initial = json!({
        "language": "janet",
        "persistence": { "enabled": true, "dataDir": data },
        "pool": { "sccache": "auto" },
        "models": { "default": "demo-model" },
        "futureSection": { "items": [1, 2], "enabled": true }
    });
    std::fs::write(&cfg_path, serde_json::to_string_pretty(&initial).unwrap()).unwrap();

    // Auto-start real daemon via `cant ping`.
    let boot = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", &data)
        .env("CANT_CONFIG", &cfg_path)
        .env("CANT_MONTY_RUNNER", env!("CARGO_BIN_EXE_cant-monty-runner"))
        .arg("--socket")
        .arg(&socket)
        .arg("ping")
        .output()
        .unwrap();
    assert!(
        boot.status.success(),
        "boot ping failed: {}",
        String::from_utf8_lossy(&boot.stderr)
    );

    let (pong1, _) = request(&socket, "ping");
    assert_eq!(pong1["type"], "pong");
    assert_eq!(pong1["languages"], json!(["janet"]));
    let pid1 = pong1["pid"].as_u64().unwrap();

    // No-op switch to active language does not bounce the daemon.
    let (noop, _) = exchange(
        &socket,
        json!({
            "type": "set_guest_language",
            "language": "janet",
            "restart": true
        }),
    );
    assert_eq!(noop["type"], "guest_language_set");
    assert_eq!(noop["language"], "janet");
    assert_eq!(noop["previous"], "janet");
    assert_eq!(noop["restart_scheduled"], false);
    assert_eq!(noop["active_turns"], 0);
    let (pong_noop, _) = request(&socket, "ping");
    assert_eq!(pong_noop["pid"].as_u64(), Some(pid1));

    // Invalid language fails without modifying config or bouncing daemon.
    let cfg_before_err = std::fs::read_to_string(&cfg_path).unwrap();
    let (bad, _) = exchange(
        &socket,
        json!({
            "type": "set_guest_language",
            "language": "bogus",
            "restart": true
        }),
    );
    assert_eq!(bad["type"], "error");
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), cfg_before_err);
    let (pong_bad, _) = request(&socket, "ping");
    assert_eq!(pong_bad["pid"].as_u64(), Some(pid1));

    // Switch janet -> monty with restart.
    let (to_monty, _) = exchange(
        &socket,
        json!({
            "type": "set_guest_language",
            "language": "monty",
            "restart": true,
            "drain_timeout_secs": 10
        }),
    );
    assert_eq!(to_monty["type"], "guest_language_set");
    assert_eq!(to_monty["language"], "monty");
    assert_eq!(to_monty["previous"], "janet");
    assert_eq!(to_monty["restart_scheduled"], true);

    let pong2 = wait_for_pong_with_new_pid(&socket, pid1);
    assert_eq!(pong2["languages"], json!(["monty"]));
    let pid2 = pong2["pid"].as_u64().unwrap();
    assert_ne!(pid2, pid1);

    let cfg_after_monty: Value =
        serde_json::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    assert_eq!(cfg_after_monty["language"], "monty");
    assert_eq!(cfg_after_monty["persistence"], initial["persistence"]);
    assert_eq!(cfg_after_monty["pool"], initial["pool"]);
    assert_eq!(cfg_after_monty["models"], initial["models"]);
    assert_eq!(cfg_after_monty["futureSection"], initial["futureSection"]);

    // Switch monty -> janet with restart.
    let (to_janet, _) = exchange(
        &socket,
        json!({
            "type": "set_guest_language",
            "language": "janet",
            "restart": true,
            "drain_timeout_secs": 10
        }),
    );
    assert_eq!(to_janet["type"], "guest_language_set");
    assert_eq!(to_janet["language"], "janet");
    assert_eq!(to_janet["previous"], "monty");
    assert_eq!(to_janet["restart_scheduled"], true);

    let pong3 = wait_for_pong_with_new_pid(&socket, pid2);
    assert_eq!(pong3["languages"], json!(["janet"]));
    let pid3 = pong3["pid"].as_u64().unwrap();
    assert_ne!(pid3, pid2);

    let cfg_after_janet: Value =
        serde_json::from_str(&std::fs::read_to_string(&cfg_path).unwrap()).unwrap();
    assert_eq!(cfg_after_janet["language"], "janet");
    assert_eq!(cfg_after_janet["futureSection"], initial["futureSection"]);

    let _ = request(&socket, "shutdown");
}

#[test]
fn set_guest_language_preflight_failures_leave_daemon_and_config_untouched() {
    use std::os::unix::fs::PermissionsExt;

    // A: Missing sibling cant-janet-runner rejects switching monty -> janet.
    {
        let dir = TestDir::new("lang-norun");
        let socket = dir.0.join("cant.sock");
        let data = dir.0.join("data");
        let cfg_path = dir.0.join("config.json");
        let isolated = dir.0.join("bin");
        std::fs::create_dir(&isolated).unwrap();
        let lone_cant = isolated.join("cant");
        std::fs::copy(env!("CARGO_BIN_EXE_cant"), &lone_cant).unwrap();
        std::fs::set_permissions(&lone_cant, std::fs::Permissions::from_mode(0o700)).unwrap();

        let original_cfg = serde_json::to_string_pretty(&json!({
            "language": "monty",
            "persistence": { "enabled": true, "dataDir": data },
            "keepMe": 123
        }))
        .unwrap();
        std::fs::write(&cfg_path, &original_cfg).unwrap();

        let boot = Command::new(&lone_cant)
            .env("TOKIO_WORKER_THREADS", "2")
            .env("CANT_DATA_DIR", &data)
            .env("CANT_CONFIG", &cfg_path)
            .env("CANT_MONTY_RUNNER", env!("CARGO_BIN_EXE_cant-monty-runner"))
            .arg("--socket")
            .arg(&socket)
            .arg("ping")
            .output()
            .unwrap();
        assert!(
            boot.status.success(),
            "boot monty failed: {}",
            String::from_utf8_lossy(&boot.stderr)
        );
        let (pong1, _) = request(&socket, "ping");
        assert_eq!(pong1["languages"], json!(["monty"]));
        let pid1 = pong1["pid"].as_u64().unwrap();

        let (reply, _) = exchange(
            &socket,
            json!({
                "type": "set_guest_language",
                "language": "janet",
                "restart": true
            }),
        );
        assert_eq!(reply["type"], "error", "expected error, got: {reply}");
        assert!(
            reply["message"]
                .as_str()
                .unwrap_or("")
                .contains("cant-janet-runner"),
            "unexpected error: {reply}"
        );
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), original_cfg);
        let (pong2, _) = request(&socket, "ping");
        assert_eq!(pong2["pid"].as_u64(), Some(pid1));
        assert_eq!(pong2["languages"], json!(["monty"]));
        let _ = request(&socket, "shutdown");
    }

    // B: Conflicting CANT_LANGUAGE env var rejects switching without mutating config or bouncing.
    {
        let dir = TestDir::new("lang-env");
        let socket = dir.0.join("cant.sock");
        let data = dir.0.join("data");
        let cfg_path = dir.0.join("config.json");
        let original_cfg = serde_json::to_string_pretty(&json!({
            "language": "monty",
            "persistence": { "enabled": true, "dataDir": data }
        }))
        .unwrap();
        std::fs::write(&cfg_path, &original_cfg).unwrap();

        let boot = Command::new(env!("CARGO_BIN_EXE_cant"))
            .env("TOKIO_WORKER_THREADS", "2")
            .env("CANT_DATA_DIR", &data)
            .env("CANT_CONFIG", &cfg_path)
            .env("CANT_LANGUAGE", "monty")
            .env("CANT_MONTY_RUNNER", env!("CARGO_BIN_EXE_cant-monty-runner"))
            .arg("--socket")
            .arg(&socket)
            .arg("ping")
            .output()
            .unwrap();
        assert!(
            boot.status.success(),
            "boot monty failed: {}",
            String::from_utf8_lossy(&boot.stderr)
        );
        let (pong1, _) = request(&socket, "ping");
        let pid1 = pong1["pid"].as_u64().unwrap();

        let (reply, _) = exchange(
            &socket,
            json!({
                "type": "set_guest_language",
                "language": "janet",
                "restart": true
            }),
        );
        assert_eq!(reply["type"], "error", "expected error, got: {reply}");
        assert!(
            reply["message"]
                .as_str()
                .unwrap_or("")
                .contains("CANT_LANGUAGE"),
            "unexpected error: {reply}"
        );
        assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), original_cfg);
        let (pong2, _) = request(&socket, "ping");
        assert_eq!(pong2["pid"].as_u64(), Some(pid1));
        let _ = request(&socket, "shutdown");
    }
}

#[test]
fn ephemeral_channel_create_promote_discard_over_live_daemon_socket() {
    let dir = TestDir::new("ephemeral");
    let socket = dir.0.join("cant.sock");
    let data = dir.0.join("data");
    let cfg_path = dir.0.join("config.json");
    std::fs::write(
        &cfg_path,
        serde_json::to_string_pretty(&json!({
            "language": "janet",
            "persistence": {
                "enabled": true,
                "dataDir": data,
                "ephemeralRoomTtlHours": 12
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let boot = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("TOKIO_WORKER_THREADS", "2")
        .env("CANT_DATA_DIR", &data)
        .env("CANT_CONFIG", &cfg_path)
        .env("CANT_LANGUAGE", "janet")
        .arg("--socket")
        .arg(&socket)
        .arg("ping")
        .output()
        .unwrap();
    assert!(
        boot.status.success(),
        "boot cantd failed: {}",
        String::from_utf8_lossy(&boot.stderr)
    );

    let user = std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .unwrap_or_default();
    let slug: String = user
        .trim()
        .chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '_' => c.to_ascii_lowercase(),
            _ => '-',
        })
        .collect();
    let slug = slug.trim_matches('-');
    let viewer = format!("kea-{}", if slug.is_empty() { "human" } else { slug });

    let mut sub_reader = WsConn::sync(&socket, None, true);

    // 1. Open ephemeral channel with initial message.
    let (opened, _) = exchange(
        &socket,
        json!({
            "type": "channel_open",
            "name": "quick-q1",
            "message": "hello scratch",
            "session_id": viewer,
            "handle": "demo",
            "cwd": dir.0.display().to_string(),
            "ephemeral": true
        }),
    );
    assert_eq!(opened["type"], "channel_opened", "got: {opened}");
    let ch_id = opened["channel"]["id"].as_str().unwrap().to_string();
    assert_eq!(opened["channel"]["ephemeral"], true);
    assert!(opened["channel"]["expiresAtMs"].as_u64().is_some());

    // 2. Atomically promote in-place to persistent room.
    let (promoted, _) = exchange(
        &socket,
        json!({
            "type": "channel_update",
            "channel": ch_id,
            "name": "saved-room",
            "ephemeral": false
        }),
    );
    assert_eq!(promoted["type"], "channel_updated_resp", "got: {promoted}");
    assert_eq!(promoted["channel"]["ephemeral"], false);
    assert!(promoted["channel"].get("expiresAtMs").is_none());
    assert_eq!(promoted["channel"]["name"], "saved-room");
    assert_eq!(promoted["channel"]["messageCount"], 1);

    // 3. One-way guard: cannot demote promoted room back to ephemeral.
    let (demote, _) = exchange(
        &socket,
        json!({
            "type": "channel_update",
            "channel": ch_id,
            "ephemeral": true
        }),
    );
    assert_eq!(demote["type"], "error", "expected error, got: {demote}");

    // 4. Discard refuses promoted persistent room.
    let (bad_discard, _) = exchange(
        &socket,
        json!({
            "type": "channel_delete_ephemeral",
            "session_id": viewer,
            "channel_id": ch_id
        }),
    );
    assert_eq!(
        bad_discard["type"], "error",
        "expected error discarding persistent room, got: {bad_discard}"
    );

    // 5. Open a second ephemeral room and discard it immediately; live subscriber receives channel_deleted.
    let (opened2, _) = exchange(
        &socket,
        json!({
            "type": "channel_open",
            "topic": "ephemeral-to-discard",
            "session_id": viewer,
            "handle": "demo",
            "cwd": dir.0.display().to_string(),
            "ephemeral": true
        }),
    );
    assert_eq!(opened2["type"], "channel_opened", "got: {opened2}");
    let discard_id = opened2["channel"]["id"].as_str().unwrap().to_string();
    assert_eq!(opened2["channel"]["ephemeral"], true);

    let (discarded, _) = exchange(
        &socket,
        json!({
            "type": "channel_delete_ephemeral",
            "session_id": viewer,
            "channel_id": discard_id
        }),
    );
    assert_eq!(discarded["type"], "channel_deleted", "got: {discarded}");
    assert_eq!(discarded["channel_id"], discard_id);

    let mut saw_deleted = false;
    for _ in 0..16 {
        let event = sub_reader.next_event();
        if event["event"] == "channel_deleted" && event["channel_id"] == discard_id {
            saw_deleted = true;
            break;
        }
    }
    assert!(
        saw_deleted,
        "live subscriber did not receive channel_deleted"
    );

    let (gc_resp, _) = exchange(&socket, json!({ "type": "storage_gc", "dry_run": true }));
    assert_eq!(gc_resp["type"], "storage_gc", "got: {gc_resp}");
    assert_eq!(gc_resp["report"]["expiredEphemeralRooms"], 0);

    let _ = request(&socket, "shutdown");
}

#[test]
fn durable_monty_daemon_without_env_override_supports_cli_attach_and_mcp_routes() {
    use std::process::Stdio;

    let dir = TestDir::new("durable-monty-e2e");
    let socket = dir.0.join("cant.sock");
    let work = dir.0.join("work");
    let sub = work.join("nested");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(
        dir.0.join("config.toml"),
        json!({"language": "monty"}).to_string(),
    )
    .unwrap();

    // Deliberately do NOT set CANT_MONTY_RUNNER so cant pins sibling cant-monty-runner
    // and activates durable checkpoints (`with_durable_checkpoints()`).
    let run_cli = |cwd: &Path, args: &[&str], extra_env: &[(&str, &str)]| {
        let mut cmd = cli_command(&socket);
        cmd.env_remove("CANT_MONTY_RUNNER")
            .env_remove("CANT_ROOM_CHANNEL")
            .env_remove("CANT_REPL_LAUNCH")
            .current_dir(cwd)
            .args(args);
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        cmd.output().unwrap()
    };

    // 1. Standalone CLI eval -> durable checkpoint survives daemon restart.
    let eval1 = run_cli(
        &work,
        &["repl", "--session", "cli-demo", "x = 41\nx + 1"],
        &[],
    );
    assert!(
        eval1.status.success(),
        "durable monty eval1 failed: {}",
        String::from_utf8_lossy(&eval1.stderr)
    );
    assert!(String::from_utf8_lossy(&eval1.stdout).contains("⇒ 42"));

    // 2. Relative --cwd resolves cleanly to an absolute path.
    let rel = run_cli(
        &work,
        &["repl", "--session", "cli-demo", "--cwd", ".", "x"],
        &[],
    );
    assert!(
        rel.status.success(),
        "relative cwd failed: {}",
        String::from_utf8_lossy(&rel.stderr)
    );
    assert!(String::from_utf8_lossy(&rel.stdout).contains("⇒ 41"));

    // 3. Implicit subdirectory --attach without --workspace-id still works!
    let attach = run_cli(&sub, &["repl", "--attach", "--op", "inspect"], &[]);
    assert!(
        attach.status.success(),
        "durable monty --attach failed: {}",
        String::from_utf8_lossy(&attach.stderr)
    );
    assert!(String::from_utf8_lossy(&attach.stdout).contains("x"));

    // 4. Reserved session IDs and inherited room routing are rejected upfront.
    let bad_sid = run_cli(&work, &["repl", "--session", "codex-demo", "1"], &[]);
    assert!(!bad_sid.status.success());
    let bad_env = run_cli(
        &work,
        &["repl", "--session", "cli-demo", "1"],
        &[("CANT_ROOM_CHANNEL", "ch-1")],
    );
    assert!(!bad_env.status.success());

    // 5. Daemon restart cold-restores durable Monty state!
    cli(&socket, "restart");
    let after_restart = run_cli(&work, &["repl", "--session", "cli-demo", "x"], &[]);
    assert!(
        after_restart.status.success(),
        "after restart failed: {}",
        String::from_utf8_lossy(&after_restart.stderr)
    );
    let out_str = String::from_utf8_lossy(&after_restart.stdout);
    assert!(out_str.contains("⇒ 41"), "{out_str}");

    // 6. Direct Monty MCP (`cant mcp --session mcp-demo`) discovers and executes Monty.
    let mcp_call = |args: &[&str], env: &[(&str, &str)], reqs: &[Value]| -> Vec<Value> {
        let mut cmd = cli_command(&socket);
        cmd.env_remove("CANT_MONTY_RUNNER")
            .env_remove("CANT_ROOM_CHANNEL")
            .env_remove("CANT_REPL_LAUNCH")
            .current_dir(&work)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().unwrap();
        {
            let mut stdin = child.stdin.take().unwrap();
            for req in reqs {
                writeln!(stdin, "{req}").unwrap();
            }
        }
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "mcp {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };

    let direct_replies = mcp_call(
        &["mcp", "--session", "mcp-demo"],
        &[],
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"repl","arguments":{"language":"monty","op":"eval","code":"m = 7\nm * 6"}}}),
        ],
    );
    assert_eq!(direct_replies.len(), 2, "{direct_replies:?}");
    assert_eq!(
        direct_replies[0]["result"]["tools"][0]["inputSchema"]["properties"]["language"]["enum"],
        json!(["monty"])
    );
    assert!(
        direct_replies[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("⇒ 42"),
        "{:?}",
        direct_replies[1]
    );

    // 7. Standalone hooked Antigravity Monty MCP (`cant mcp --driver agy`) routes cleanly.
    let agy_hook_replies = mcp_call(
        &["mcp", "--driver", "agy"],
        &[],
        &[
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"repl","arguments":{"language":"monty","sessionId":"agy-demo","cwd":work.to_str().unwrap(),"op":"eval","code":"a = 10\na + 5"}}}),
        ],
    );
    assert_eq!(agy_hook_replies.len(), 2, "{agy_hook_replies:?}");
    assert!(
        agy_hook_replies[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("⇒ 15"),
        "{:?}",
        agy_hook_replies[1]
    );

    // 8. Managed Antigravity Monty MCP (`CANT_REPL_LAUNCH` set) routes through McpTarget::agy_for(Monty)
    //    instead of failing upfront with "A managed launch cannot be used for standalone MCP".
    let managed_replies = mcp_call(
        &["mcp", "--driver", "agy"],
        &[
            ("CANT_WORKER", "1"),
            ("CANT_WORKER_SESSION_ID", "sess_demo"),
            ("CANT_AGY_CWD", work.to_str().unwrap()),
            ("CANT_REPL_LAUNCH", "12345678-90ab-4cde-8123-456789abcdef"),
            ("CANT_SOCKET", socket.to_str().unwrap()),
        ],
        &[json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}})],
    );
    assert_eq!(managed_replies.len(), 1, "{managed_replies:?}");
    assert_eq!(
        managed_replies[0]["result"]["tools"][0]["name"],
        json!("repl")
    );

    let _ = request(&socket, "shutdown");
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_notify_ready_watchdog_and_steward_restart_exits_75() {
    use std::os::unix::net::UnixDatagram;

    let dir = TestDir::new("sd-notify-steward");
    let socket = dir.0.join("cant.sock");
    let notify_path = dir.0.join("notify.sock");
    let notify = UnixDatagram::bind(&notify_path).unwrap();
    notify
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let mut daemon = cli_command(&socket)
        .env("NOTIFY_SOCKET", &notify_path)
        .env("WATCHDOG_USEC", "800000")
        .env("CANT_PI_BIN", mock_pi(&dir))
        .env("CANT_JANET_RUNNER", env!("CARGO_BIN_EXE_cant-janet-runner"))
        .arg("daemon")
        .spawn()
        .unwrap();

    let read_notify = || {
        let mut buf = [0u8; 512];
        let n = notify.recv(&mut buf).unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    };

    // Wait for READY=1, then at least one real WATCHDOG=1 heartbeat.
    let mut saw_ready = false;
    let mut saw_watchdog = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while !(saw_ready && saw_watchdog) {
        assert!(
            std::time::Instant::now() < deadline,
            "missing sd_notify events: ready={saw_ready} watchdog={saw_watchdog}"
        );
        let msg = read_notify();
        if msg.lines().any(|l| l == "READY=1") {
            saw_ready = true;
        }
        if msg.lines().any(|l| l == "WATCHDOG=1") {
            saw_watchdog = true;
        }
    }

    let pong = wait_for_ping(&socket);
    assert_eq!(pong["pid"], daemon.id());
    assert_eq!(pong["supervised"], true, "{pong}");

    // Start a steward and run a REPL eval that calls (daemon/restart) then sleeps
    // past the ordinary 250ms response barrier: the turn must complete cleanly
    // before drain exits with RESTART_EXIT_CODE (75).
    let started = exchange(
        &socket,
        json!({"type":"session_start", "driver":"pi", "cwd":dir.0, "handle":"lead", "role":"steward"}),
    )
    .0;
    let sid = started["session"]["id"].as_str().unwrap();
    let launch_file = dir.0.join(format!("launch.{sid}"));
    let launch_deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let ready = launch_file.is_file()
            && exchange(&socket, json!({"type": "list_sessions"})).0["sessions"]
                .as_array()
                .is_some_and(|list| list.iter().any(|s| s["id"] == sid && s["status"] == "idle"));
        if ready {
            break;
        }
        assert!(
            std::time::Instant::now() < launch_deadline,
            "mock pi did not finish startup and write launch token"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let reply = eval_managed(
        &socket,
        sid,
        "(do (daemon/restart :drain-timeout 30) (get (system/run [\"sleep\" \"0.5\"]) :ok))",
    );
    assert_eval(reply, 1, "true");

    let exit_deadline = std::time::Instant::now() + Duration::from_secs(15);
    let status = loop {
        if let Some(status) = daemon.try_wait().unwrap() {
            break status;
        }
        assert!(
            std::time::Instant::now() < exit_deadline,
            "supervised daemon did not exit after steward restart"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        status.code(),
        Some(75),
        "expected RESTART_EXIT_CODE 75, got {status:?}"
    );

    // Drain any buffered datagrams and assert STOPPING=1 was emitted.
    notify.set_nonblocking(true).unwrap();
    let mut saw_stopping = false;
    let mut buf = [0u8; 512];
    while let Ok(n) = notify.recv(&mut buf) {
        let msg = String::from_utf8_lossy(&buf[..n]);
        if msg.lines().any(|l| l == "STOPPING=1") {
            saw_stopping = true;
        }
    }
    assert!(saw_stopping, "expected STOPPING=1 before exit 75");
}

#[cfg(target_os = "linux")]
#[test]
fn cli_restart_and_shutdown_under_supervisor_exit_codes() {
    use std::os::unix::net::UnixDatagram;
    use std::sync::mpsc;

    let dir = TestDir::new("sd-cli-restart");
    let socket = dir.0.join("cant.sock");
    let notify_path = dir.0.join("notify.sock");
    let notify = UnixDatagram::bind(&notify_path).unwrap();
    notify
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let spawn_supervised = |sock: &Path, notify_sock: &Path, tag: &str| {
        let log = std::fs::File::create(sock.parent().unwrap().join(format!("{tag}.err"))).unwrap();
        cli_command(sock)
            .env("NOTIFY_SOCKET", notify_sock)
            .env("CANT_JANET_RUNNER", env!("CARGO_BIN_EXE_cant-janet-runner"))
            .arg("daemon")
            .stderr(std::process::Stdio::from(log))
            .spawn()
            .unwrap()
    };

    let mut first = spawn_supervised(&socket, &notify_path, "first");
    let first_pid = first.id();
    let pong1 = wait_for_ping(&socket);
    assert_eq!(pong1["pid"], first_pid);
    assert_eq!(pong1["supervised"], true, "{pong1}");

    // Simulated supervisor: waits for daemon 1 to exit 75 and launches daemon 2.
    let (tx, rx) = mpsc::channel();
    let sock_sup = socket.clone();
    let notify_sup = notify_path.clone();
    let supervisor = std::thread::spawn(move || {
        let status = first.wait().unwrap();
        let code = status.code();
        let first_err = std::fs::read_to_string(sock_sup.parent().unwrap().join("first.err"))
            .unwrap_or_default();
        assert_eq!(
            code,
            Some(75),
            "expected exit 75 on restart, got {status:?}\nfirst stderr:\n{first_err}"
        );
        let second = spawn_supervised(&sock_sup, &notify_sup, "second");
        let second_pid = second.id();
        tx.send(second_pid).unwrap();
        second
    });

    // CLI `cant restart` must wait for the supervisor's replacement daemon rather
    // than spawning its own child or touching any live systemd unit.
    let out = cli_command(&socket).arg("restart").output().unwrap();
    if !out.status.success() {
        let first_err = std::fs::read_to_string(dir.0.join("first.err")).unwrap_or_default();
        let second_err = std::fs::read_to_string(dir.0.join("second.err")).unwrap_or_default();
        let spawned = rx.try_recv().ok();
        panic!(
            "restart failed: {}\nspawned_second={spawned:?}\nfirst stderr:\n{first_err}\nsecond stderr:\n{second_err}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let second_pid = rx.recv_timeout(Duration::from_secs(15)).unwrap();
    let mut second = supervisor.join().unwrap();
    let pong2 = wait_for_ping(&socket);
    assert_eq!(pong2["pid"], second_pid, "{pong2}");
    assert_ne!(second_pid, first_pid);
    assert_eq!(pong2["supervised"], true, "{pong2}");

    // CLI `cant shutdown` under a supervisor must exit 0 (not 75) so systemd
    // leaves the unit cleanly stopped.
    cli(&socket, "shutdown");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let status2 = loop {
        if let Some(status) = second.try_wait().unwrap() {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "supervised daemon did not exit on shutdown"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        status2.code(),
        Some(0),
        "expected exit 0 on shutdown, got {status2:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn cli_force_restart_interrupts_active_drain_under_supervisor() {
    use std::os::unix::net::UnixDatagram;
    use std::sync::mpsc;

    let dir = TestDir::new("sd-force-restart");
    let socket = dir.0.join("cant.sock");
    let notify_path = dir.0.join("notify.sock");
    let _notify = UnixDatagram::bind(&notify_path).unwrap();
    let pi = mock_pi(&dir);

    let spawn_supervised = |sock: &Path, notify_sock: &Path, pi_bin: &Path, tag: &str| {
        let log = std::fs::File::create(sock.parent().unwrap().join(format!("{tag}.err"))).unwrap();
        cli_command(sock)
            .env("NOTIFY_SOCKET", notify_sock)
            .env("CANT_PI_BIN", pi_bin)
            .env("CANT_JANET_RUNNER", env!("CARGO_BIN_EXE_cant-janet-runner"))
            .arg("daemon")
            .stderr(std::process::Stdio::from(log))
            .spawn()
            .unwrap()
    };

    let mut first = spawn_supervised(&socket, &notify_path, &pi, "first");
    let first_pid = first.id();
    assert_eq!(wait_for_ping(&socket)["pid"], first_pid);

    // Block a turn so a 30s non-restart drain stays active.
    let rpc = |m| exchange(&socket, m).0;
    let room =
        rpc(json!({"type":"channel_open", "name":"demo", "cwd":dir.0}))["channel"]["id"].clone();
    let _sid = rpc(
        json!({"type":"session_start", "driver":"pi", "cwd":dir.0, "handle":"helper", "channel":room}),
    )["session"]["id"]
        .clone();
    let mut events = WsConn::sync(&socket, None, false);
    assert_eq!(
        rpc(json!({"type":"channel_send", "target":room, "body":"@helper block"}))["type"],
        "channel_sent"
    );
    let _perm = next_permission(&mut events);
    let draining = rpc(json!({"type":"drain_shutdown", "drain_ms":30000}));
    assert_eq!(draining["type"], "draining", "{draining}");
    assert_eq!(draining["supervised"], true, "{draining}");

    let (tx, rx) = mpsc::channel();
    let sock_sup = socket.clone();
    let notify_sup = notify_path.clone();
    let pi_sup = pi.clone();
    let supervisor = std::thread::spawn(move || {
        let status = first.wait().unwrap();
        let first_err = std::fs::read_to_string(sock_sup.parent().unwrap().join("first.err"))
            .unwrap_or_default();
        assert_eq!(
            status.code(),
            Some(75),
            "force restart during active drain must exit 75, got {status:?}\nfirst stderr:\n{first_err}"
        );
        let second = spawn_supervised(&sock_sup, &notify_sup, &pi_sup, "second");
        tx.send(second.id()).unwrap();
        second
    });

    // `cant restart --force` must abort the 30s drain immediately, exit 75, and
    // wait for the supervisor's replacement daemon.
    let out = cli_command(&socket)
        .args(["restart", "--force"])
        .output()
        .unwrap();
    if !out.status.success() {
        let first_err = std::fs::read_to_string(dir.0.join("first.err")).unwrap_or_default();
        let second_err = std::fs::read_to_string(dir.0.join("second.err")).unwrap_or_default();
        let spawned = rx.try_recv().ok();
        panic!(
            "cant restart --force failed: {}\nspawned_second={spawned:?}\nfirst stderr:\n{first_err}\nsecond stderr:\n{second_err}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let second_pid = rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let mut second = supervisor.join().unwrap();
    assert_eq!(wait_for_ping(&socket)["pid"], second_pid);

    cli(&socket, "shutdown");
    let _ = second.wait();
}

#[test]
fn protocol_schema_cli_is_offline_and_matches_checked_in_snapshot() {
    let dir = TestDir::new("protocol-schema");
    let socket = dir.0.join("cant.sock");
    let out = cli_command(&socket)
        .args(["protocol", "schema"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "cant protocol schema failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !socket.exists(),
        "cant protocol schema must stay completely offline without starting a daemon"
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let checked_in = include_str!("../../../docs/protocol/v2.schema.json");
    assert_eq!(stdout, checked_in);

    let compact = cli_command(&socket)
        .args(["protocol", "schema", "--compact"])
        .output()
        .unwrap();
    assert!(compact.status.success());
    assert!(!socket.exists());
    let compact_str = String::from_utf8(compact.stdout).unwrap();
    assert_eq!(compact_str.lines().count(), 1);
    let parsed_pretty: Value = serde_json::from_str(&stdout).unwrap();
    let parsed_compact: Value = serde_json::from_str(&compact_str).unwrap();
    assert_eq!(parsed_pretty, parsed_compact);
}
