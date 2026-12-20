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
fn cli_command(socket: &Path) -> Command {
    let base = socket.parent().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_cant"));
    command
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
fn attach_preserves_active_policy_and_bindings_from_a_subdirectory() {
    for (language, define) in [("steel", "(define answer 42)"), ("monty", "answer = 42")] {
        let dir = TestDir::new(&format!("attach-{language}"));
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
                .env("CANT_STEEL_RUNNER", env!("CARGO_BIN_EXE_cant-steel-runner"))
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
        owner(define);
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
        let mut client = BufReader::new(listener.accept().unwrap().0);
        assert_eq!(
            read_frame(&mut client),
            json!({"type":"drain_shutdown","drain_ms":30000})
        );
        writeln!(
            client.get_mut(),
            "{}",
            json!({"type":"error","message":"unknown request"})
        )
        .unwrap();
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
read -r init || exit 1
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
while IFS= read -r prompt; do
    echo '{"type":"extension_ui_request","method":"confirm","id":"ready"}'
    read -r confirmation || exit 1
    echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Completed"}}'
    echo '{"type":"agent_settled"}'
done
echo closed > eof
"#).unwrap();
    std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
    pi
}

fn blocked_turn(dir: &TestDir) -> (PathBuf, Value, Value, Value, BufReader<UnixStream>) {
    let socket = dir.0.join("cant.sock");
    let pi = mock_pi(dir);
    assert!(cli_command(&socket)
        .env("CANT_PI_BIN", pi)
        .env("CANT_STEEL_RUNNER", env!("CARGO_BIN_EXE_cant-steel-runner"))
        .arg("ping")
        .output()
        .unwrap()
        .status
        .success());
    let rpc = |m| exchange(&socket, m).0;
    let room =
        rpc(json!({"type":"channel_open", "name":"demo", "cwd":dir.0}))["channel"]["id"].clone();
    let sid = rpc(json!({"type":"session_start", "driver":"pi", "cwd":dir.0, "handle":"helper", "channel":room}))["session"]["id"].clone();
    let (_, mut events) = request(&socket, "subscribe");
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

fn next_permission(events: &mut BufReader<UnixStream>) -> Value {
    loop {
        let event = read_frame(events);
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
        if let Ok(mut stream) = UnixStream::connect(socket) {
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut line = String::new();
            if stream.write_all(b"{\"type\":\"ping\"}\n").is_ok()
                && BufReader::new(stream)
                    .read_line(&mut line)
                    .is_ok_and(|n| n > 0)
            {
                break serde_json::from_str(&line).unwrap();
            }
        }
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(pong["type"], "pong");
    pong
}

#[test]
fn idle_restart_waits_for_steel_reply_and_preserves_relative_data_dir() {
    let dir = TestDir::new("idle-restart");
    let socket = dir.0.join("cant.sock");
    std::fs::write(
        dir.0.join("config.toml"),
        r#"{"persistence":{"dataDir":"state"}}"#,
    )
    .unwrap();
    let mut daemon = cli_command(&socket)
        .current_dir(&dir.0)
        .env_remove("CANT_DATA_DIR")
        .env("CANT_PI_BIN", mock_pi(&dir))
        .env("CANT_STEEL_RUNNER", env!("CARGO_BIN_EXE_cant-steel-runner"))
        .arg("daemon")
        .spawn()
        .unwrap();
    assert_eq!(wait_for_ping(&socket)["pid"], daemon.id());
    assert!(dir.0.join("state/cant.db").is_file());
    let started = exchange(&socket, json!({"type":"session_start", "driver":"pi", "cwd":dir.0, "handle":"lead", "role":"steward"})).0;
    let sid = started["session"]["id"].as_str().unwrap();
    // Deliberately exceed the ordinary 250ms shutdown acknowledgement barrier.
    let reply = eval_for(
        &socket,
        sid,
        r#"
        (daemon/restart)
        (get (system/exec "sleep" (list "0.6")) 'ok)
    "#,
    );
    assert_eval(reply, 1, "#t");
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
fn steward_controls_via_steel_and_rpc_restart_only_the_test_daemon() {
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
    let steel = |code| eval_for(&socket, sid, code);
    for (code, expected) in [
        (
            r#"(capabilities/list #:namespace "client")"#,
            "client/signal",
        ),
        (
            r#"(capabilities/search "restart" #:namespace "daemon")"#,
            "daemon/restart",
        ),
        ("(capabilities/describe 'daemon/restart)", "#:drain-timeout"),
    ] {
        let reply = steel(code);
        assert!(
            reply["text"].as_str().unwrap().contains(expected),
            "{reply}"
        );
    }
    assert_eval(
        steel(
            r#"(equal? (get (client/signal "web" "refresh" #:reason "  assets\n updated ") 'target) "web")"#,
        ),
        1,
        "#t",
    );
    loop {
        let event = read_frame(&mut events);
        if event["event"] == "client_signal" {
            assert_eq!(
                event,
                json!({"type":"event", "event":"client_signal", "target":"web", "kind":"refresh",
                "from_session_id":sid, "from_handle":"lead", "channel_id":room, "reason":"assets updated"})
            );
            break;
        }
    }
    assert_eq!(rpc(signal(sid))["type"], "client_signaled");
    assert_eval(
        steel(
            r#"(not (get (daemon/restart #:reason "update" #:drain-timeout 30) 'alreadyScheduled))"#,
        ),
        1,
        "#t",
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
    while events.read_line(&mut String::new()).unwrap() != 0 {}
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
    let (snapshot, mut control) =
        exchange(&socket, json!({"type":"drain_shutdown", "drain_ms":30000}));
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
    for code in [
        "(sessions/start \"pi\" \".\")",
        "(background/start \"true\")",
        "(channels/send \"#demo\" \"late\")",
    ] {
        let error = eval_for(&socket, sid.as_str().unwrap(), code);
        assert!(
            error["text"]
                .as_str()
                .is_some_and(|m| m.contains("draining")),
            "{error}"
        );
    }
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
    writeln!(
        control.get_mut(),
        "{}",
        json!({"type":"drain_shutdown", "drain_ms":3600000})
    )
    .unwrap();
    let later = read_frame(&mut control);
    drop(control);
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
        cli(&socket, "ping");
        let history = exchange(&socket, json!({"type":"session_history", "session_id":sid})).0;
        assert_eq!(history["session"]["status"], "interrupted", "{history}");
        assert_eq!(history["session"]["interruptedTurnSeq"], 1);
        assert_eq!(history["turns"].as_array().unwrap().len(), 1);
        cli(&socket, "shutdown");
    }
}

#[test]
fn channels_update_accepts_steel_keywords_and_keeps_the_caller_scoped() {
    let dir = TestDir::new("room-patch");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code| eval_for(&socket, "cli-demo", code);
    assert_eq!(run(r#"(channels/open #:name "garden")"#)["status"], "ok");
    let (ack, mut updates) = exchange(
        &socket,
        json!({
            "type":"subscribe", "session_id":"session-a", "include_channel_updates":true
        }),
    );
    assert_eq!(ack["type"], "ok");
    assert_eval(
        run(r##"
            (define updated (channels/update "#garden" #:name "grove" #:topic "planting"
                                             #:visibility "private" #:pinned #t))
            (and (get updated 'pinned) (equal? (get updated 'topic) "planting")
                 (equal? (get updated 'visibility) "private"))
        "##),
        1,
        "#t",
    );
    // The outsider's next event must be for a different public room.
    assert_eq!(run(r#"(channels/open #:name "meadow")"#)["status"], "ok");
    assert_eq!(read_frame(&mut updates)["channel"]["name"], "meadow");
    assert_eval(
        run(
            r##"(get (channels/update "#grove" #:topic "" #:visibility "public" #:pinned #f) 'pinned)"##,
        ),
        1,
        "#f",
    );
    assert_eq!(read_frame(&mut updates)["channel"]["name"], "grove");
    assert_eq!(
        eval(&socket, r##"(channels/update "#grove" #:pinned #t)"##)["status"],
        "error"
    );
}

#[test]
fn topic_rooms_accept_steel_group_and_atomic_mount_edits() {
    let dir = TestDir::new("topic-room");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code| eval_for(&socket, "cli-demo", code);
    let code = format!(
        r##"
        (define topic (get (channels/open #:name "notes" #:visibility "private" #:group "Drafts" #:workspaces (list)) 'channel))
        (define grouped (channels/update "#notes" #:group "Garden"))
        (channels/open #:name "flowers" #:group "Garden")
        (define promoted (channels/update "#flowers" #:hub #t))
        (define demoted (channels/update "#flowers" #:hub #f))
        (define changed (channels/set-workspaces "#notes" (list {:?} (obj (path {:?}) (label "Ideas"))) #:expected-rev 0))
        (and (get topic 'hub) (get grouped 'hub) (get promoted 'hub) (not (get demoted 'hub))
             (equal? (get topic 'visibility) "private") (equal? (get topic 'group) "Drafts")
             (equal? (get grouped 'group) "Garden") (= (get changed 'workspacesRev) 1)
             (equal? (get (cadr (get changed 'workspaces)) 'label) "Ideas"))
    "##,
        dir.0,
        dir.0.join("ideas")
    );
    std::fs::create_dir(dir.0.join("ideas")).unwrap();
    assert_eval(run(&code), 1, "#t");
    assert_eq!(
        run(r##"(channels/set-workspaces "#notes" (list) #:expected-rev 0)"##)["status"],
        "error"
    );
    assert_eval(
        run(r##"
        (define ungrouped (channels/update "#notes" #:group json-null))
        (channels/set-workspaces "#notes" (list) #:expected-rev 1)
        (channels/archive "#notes")
        (define restored (channels/restore "#notes"))
        (and (not (get ungrouped 'hub)) (not (hash-contains? ungrouped "group")) (= (get restored 'workspacesRev) 2))
    "##),
        1,
        "#t",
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
    assert!(unavailable().contains("No workspace pool"));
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
fn workspace_pool_steel_keywords_and_durable_config() {
    let dir = TestDir::new("steel-pool");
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
    let sid = &started["session"]["id"];
    let workspaces = || rpc(json!({"type":"list_workspaces"}))["workspaces"].clone();
    assert_eq!(workspaces(), json!([]));
    let restricted = |code: String, env: Value| {
        rpc(
            json!({"type":"repl","key":{"sessionId":sid,"cwd":repo,"disabledNamespaces":["workspaces.acquire"],"env":env},"request":{"op":"eval","code":code}}),
        )
    };
    let src = json!(repo);
    assert_eval(
        restricted("(length (get (workspaces/list) 'repos))".into(), json!({})),
        1,
        "1",
    );
    let active = workspaces();
    assert_eq!(active[0]["sessionId"], *sid);
    assert_eq!(active[0]["language"], "steel");
    assert_eq!(active[0]["active"], true);
    assert_eq!(
        restricted(format!("(workspaces/acquire {src})"), json!({}))["status"],
        "error"
    );
    assert_eq!(
        restricted(
            format!(r#"(sessions/start "pi" {src} #:workspace (obj (task "demo")))"#),
            json!({})
        )["status"],
        "error"
    );
    let list = rpc(json!({"type":"workspace_pool","request":{"op":"list"}}));
    assert_eq!(list["reply"]["snapshot"]["repos"][0]["slots"], json!([]));
    let check = r#"(get (system/exec "/bin/sh" '("-c" "printf %s $CANT_TEST_VALUE")) 'stdout)"#;
    assert_eval(
        restricted(check.into(), json!({"CANT_TEST_VALUE":"sample"})),
        1,
        "sample",
    );
    assert_eval(restricted(check.into(), json!({})), 1, "");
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
        (define source (get (car (get (workspaces/list) 'repos)) 'repo))
        (define grant (workspaces/acquire source #:task "demo" #:base-ref "trunk" #:ttl-ms 60000))
        (define slot (get grant 'slotId))
        (define token (get grant 'leaseId))
        (workspaces/renew slot #:lease-id token #:ttl-ms 120000)
        (workspaces/release slot #:lease-id token)
        (equal? (get-in (workspaces/refresh slot) '(state kind)) "idle")
    "#,
    );
    assert_eval(reply, 1, "#t");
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

fn compute_daemon(name: &str) -> (TestDir, PathBuf, PathBuf) {
    let dir = TestDir::new(name);
    let scratch = dir.0.join("scratch");
    std::fs::create_dir(&scratch).unwrap();
    let socket = dir.0.join("cant.sock");
    assert!(Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("USER", "demo")
        .env("TMPDIR", &scratch)
        .env("CANT_STEEL_RUNNER", env!("CARGO_BIN_EXE_cant-steel-runner"))
        .env("CANT_DATA_DIR", dir.0.join("data"))
        .env("CANT_CONFIG", dir.0.join("config.toml"))
        .env("TOKIO_WORKER_THREADS", "2")
        .arg("--socket")
        .arg(&socket)
        .arg("ping")
        .output()
        .unwrap()
        .status
        .success());
    (dir, socket, scratch)
}

#[test]
fn failed_live_mount_is_recoverable_in_the_same_generation() {
    let (_dir, socket, _) = compute_daemon("mount-recover");
    let rpc = |msg| exchange(&socket, msg).0;
    assert_eval(
        eval(
            &socket,
            r#"(define saved 40) (define (get x y) (error "shadowed")) saved"#,
        ),
        1,
        "40",
    );
    let mounted = rpc(json!({"type":"mount_prelude","name":"demo",
        "source":"(define demo/partial 1) (define demo/value (get (obj (n 2)) 'n))"}));
    assert_eq!(mounted["updated"], true, "{mounted}");
    let failed = eval(&socket, "(define saved 0)");
    assert_eq!(failed["generation"], 1, "{failed}");
    assert_eq!(failed["isError"], true, "{failed}");
    assert_eq!(
        rpc(json!({"type":"unmount_prelude","name":"demo"}))["type"],
        "ok"
    );
    assert_eval(eval(&socket, "(print saved) (+ saved 2)"), 1, "42");
    assert_eq!(eval(&socket, "demo/partial")["isError"], true);
    cli(&socket, "shutdown");
}

#[test]
fn steel_exports_precede_adapters_and_incompatible_changes_stop_before_submission() {
    let (_dir, socket, _) = compute_daemon("mount-adapter");
    let rpc = |msg| exchange(&socket, msg).0;
    let mount = || {
        let reply = rpc(json!({"type":"mount_prelude", "name":"demo",
            "source":"(define (fixture/echo n) (+ n 2))",
            "exports":[{"name":"fixture/echo","signature":"(fixture/echo n)"}]}));
        assert_eq!(reply["updated"], true, "{reply}");
    };
    let unmount = || {
        assert_eq!(
            rpc(json!({"type":"unmount_prelude", "name":"demo"}))["type"],
            "ok"
        )
    };
    let connect = || attach(&socket, "session-a", "demo", json!([fixture_cap("echo")]));
    let run = |code| eval(&socket, code);
    let lost = |generation| {
        let reply = run("(error \"must not execute\")");
        assert_eq!(reply["status"], "lost", "{reply}");
        assert_eq!(reply["generation"], generation);
        assert!(reply.get("submissionId").is_none());
        assert!(reply["text"].as_str().unwrap().contains("catalog_changed"));
    };
    let mounted =
        r#"(and (equal? (capabilities/describe "fixture/echo") json-null) (fixture/echo 40))"#;
    mount();
    let mut adapter = connect();
    assert_eval(run(mounted), 1, "42");
    unmount();
    lost(2);
    answer_once(&mut adapter, "fixture/echo", || {
        assert_eval(run("(fixture/echo 41)"), 2, "42")
    });
    mount();
    lost(3);
    detach(adapter);
    assert_eval(run(mounted), 3, "42");
    let adapter = connect();
    assert_eval(run(mounted), 3, "42");
    detach(adapter);
    unmount();
    assert_eval(run("(+ 1 1)"), 3, "2");
    let adapter = connect();
    lost(4);
    detach(adapter);
    cli(&socket, "shutdown");
}

#[test]
fn mount_rejects_private_collisions_and_reserved_repl_names() {
    let (_dir, socket, _) = compute_daemon("mount-conflicts");
    let rpc = |msg| exchange(&socket, msg).0;
    assert_eq!(
        rpc(json!({"type":"mount_prelude", "name":"aa", "source":"(define demo/private 1)"}))
            ["updated"],
        true
    );
    for (name, source) in [
        ("demo/private", "(define demo/private 2)"),
        (
            "demo/private",
            "(define-syntax demo/private (syntax-rules () ((_) 3)))",
        ),
        ("result", "(define result 4)"),
        (
            "results",
            "(define-syntax results (syntax-rules () ((_) 5)))",
        ),
        ("files/read", "(define files/read 6)"),
    ] {
        let reply = rpc(
            json!({"type":"mount_prelude", "name":"bb", "source":source, "exports":[{"name":name, "signature":name}]}),
        );
        assert_eq!(reply["type"], "error", "{source}: {reply}");
    }
    assert_eq!(
        rpc(json!({"type":"list_preludes"}))["preludes"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eval(eval(&socket, "demo/private"), 1, "1");
    cli(&socket, "shutdown");
}

#[test]
fn mounted_preludes_are_checked_durable_and_sync_to_idle_workspaces() {
    let (_dir, socket, _) = compute_daemon("mounted-prelude");
    let rpc = |msg| exchange(&socket, msg).0;
    let list = || rpc(json!({"type":"list_preludes"}))["preludes"].clone();
    let mut mount = json!({"type":"mount_prelude", "name":"demo.card", "sha256":"client-supplied",
        "preview_kinds":["demo.card/v1"],
        "source":r#"(define (demo/card x) (obj (kind "demo.card/v1") (n (+ x 1))))"#,
        "exports":[{"name":"demo/card","signature":"(demo/card x)","doc":"A number card."}]});
    assert_eval(
        eval(&socket, "(define saved-number 8) saved-number"),
        1,
        "8",
    );
    for patch in [
        json!({"name":"bad name"}),
        json!({"language":"lua"}),
        json!({"preview_kinds":[""]}),
        json!({"preview_kinds":vec!["tag";9]}),
        json!({"exports":vec![json!({"name":"x","signature":"x"});129]}),
        json!({"source":"x".repeat(65537)}),
        json!({"source":"(define"}),
        json!({"source":"(error \"bad\")"}),
        json!({"source":"(files/read \"example.txt\")"}),
    ] {
        let mut invalid = mount.clone();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        assert_eq!(rpc(invalid)["type"], "error");
    }
    assert_eq!(list(), json!([]));
    let first = rpc(mount.clone());
    assert_eq!(first["type"], "prelude_mounted", "{first}");
    assert_eq!(first["updated"], true);
    assert_eq!(first["sha256"].as_str().unwrap().len(), 64);
    let same = rpc(mount.clone());
    assert_eq!(same["sha256"], first["sha256"]);
    assert_eq!(same["updated"], false);
    let call = || eval(&socket, "(demo/card saved-number)")["rawValue"]["view"]["n"].clone();
    assert_eq!(call(), 9);
    mount["source"] = json!(mount["source"].as_str().unwrap().replace("x 1", "x 2"));
    let second = rpc(mount.clone());
    assert_eq!(second["updated"], true);
    assert_ne!(second["sha256"], first["sha256"]);
    assert_eq!(call(), 10);
    let durable = list();
    mount["source"] = json!("(error \"reject update\")");
    assert_eq!(rpc(mount)["type"], "error");
    cli(&socket, "restart");
    assert_eq!(list(), durable);
    assert_eq!(eval(&socket, "(demo/card 1)")["rawValue"]["view"]["n"], 3);
    assert_eq!(
        rpc(json!({"type":"unmount_prelude", "name":"demo.card"}))["type"],
        "ok"
    );
    assert_eq!(list(), json!([]));
    assert_ne!(eval(&socket, "(demo/card 1)")["status"], "ok");
    assert!(eval(&socket, r#"(obj (kind "demo.card/v1"))"#)["rawValue"]
        .get("view")
        .is_none());
    cli(&socket, "shutdown");
}

#[test]
fn room_compute_runs_only_a_pinned_shared_function_without_repl_authority() {
    let (_dir, socket, scratch) = compute_daemon("room-compute");
    let mounted = exchange(&socket, json!({"type":"mount_prelude", "name":"demo.card",
        "source":r#"(define (demo/button label pin) (obj (kind "demo.card/v1") (type "button") (label label) (id "grow") (compute pin)))"#})).0;
    assert_eq!(mounted["type"], "prelude_mounted", "{mounted}");
    let setup = eval(
        &socket,
        r##"
        (channels/open #:name "#garden")
        (define private-value 42)
        (room/share (grow state)
          (demo/button (get state 'label) (get state 'binding)))
        (room/share seed 7)
        (room/def (personal state) state)
        (room/share (leak state) private-value)
        (room/share (history-read state) (result 1))
        (room/share (room-read state) (room/get "room/seed"))
        (room/share (spin state) (let loop () (loop)))
        (room/share (large state) (make-string (get state 'n) #\x))
    "##,
    );
    assert_eq!(setup["status"], "ok", "{setup}");
    let rpc = |msg| exchange(&socket, msg).0;
    let snapshot =
        || rpc(json!({"type":"room_env_snapshot", "channel":"#garden"}))["snapshot"].clone();
    let before = snapshot();
    let id = &before["channelId"];
    let pin = json!({"key":"room/grow", "revision":1});
    let label = "Seed \"(error)\"";
    let request = json!({"type":"room_compute", "channel_id":id, "session_id":"kea-demo",
        "key":"room/grow", "revision":1, "state":{"label":label, "binding":pin}});
    let expected = json!({"type":"room_compute", "channel_id":id, "key":"room/grow", "revision":1,
        "value":{"kind":"demo.card/v1", "type":"button", "label":label, "id":"grow", "compute":pin}});
    assert_eq!(rpc(request.clone()), expected);
    for patch in [
        json!({"session_id":"session-a"}),
        json!({"channel_id":"#garden"}),
        json!({"key":"grow"}),
        json!({"key":"room/seed", "revision":2}),
        json!({"key":"session-a/personal", "revision":3}),
        json!({"revision":2}),
        json!({"state":[]}),
        json!({"state":{"label":label, "binding":pin, "data":null}}),
        json!({"state":{"label":"x".repeat(65536)}}),
        json!({"key":"room/leak", "revision":4}),
        json!({"key":"room/history-read", "revision":5}),
        json!({"key":"room/room-read", "revision":6}),
    ] {
        let mut invalid = request.clone();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        assert_eq!(rpc(invalid)["type"], "error");
    }
    let mut large = request.clone();
    large["key"] = json!("room/large");
    large["revision"] = json!(8);
    large["state"] = json!({"n":512 * 1024 - 2});
    assert_eq!(
        rpc(large.clone())["value"].as_str().unwrap().len(),
        512 * 1024 - 2
    );
    large["state"]["n"] = json!(512 * 1024 - 1);
    assert_eq!(rpc(large)["type"], "error");
    let mut spin = request.clone();
    spin["key"] = json!("room/spin");
    spin["revision"] = json!(7);
    let mut data_spin = spin.clone();
    data_spin["type"] = json!("room_compute_data");
    data_spin["data"] = json!("room/seed");
    let send = |frames: &str| {
        let mut stream = UnixStream::connect(&socket).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        writeln!(stream, "{frames}").unwrap();
        BufReader::new(stream)
    };
    // Wait for both runners' private scratch dirs before probing admission:
    // a third concurrent request must not race to grab one of the two slots.
    let runners = || std::fs::read_dir(&scratch).unwrap().count();
    let baseline = runners();
    let saturate = || {
        let clients = [send(&data_spin.to_string()), send(&spin.to_string())];
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while runners() != baseline + 2 {
            assert!(std::time::Instant::now() < deadline, "slots never filled");
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(rpc(spin.clone())["message"], "Room computation busy.");
        clients
    };
    let [mut cancelled, mut spinning] = saturate();
    cancelled.get_mut().shutdown(Shutdown::Write).unwrap();
    assert_eq!(cancelled.read_line(&mut String::new()).unwrap(), 0);
    assert_eq!(runners(), baseline + 1);
    // The slot is already reusable. Lookahead must not eat the next frame.
    let mut pipeline = send(&format!("{request}\n{{\"type\":\"ping\"}}"));
    for client in [&mut pipeline, &mut spinning] {
        client
            .get_mut()
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
    }
    assert_eq!(read_frame(&mut pipeline), expected);
    assert_eq!(read_frame(&mut pipeline)["type"], "pong");
    assert_eq!(
        read_frame(&mut spinning)["message"],
        "Room computation timed out."
    );
    assert_eq!(snapshot(), before);
    assert_eq!(eval(&socket, "(room/share (grow state) 9)")["status"], "ok");
    assert_eq!(rpc(request.clone())["type"], "error");
    let pending = saturate();
    assert_eq!(rpc(json!({"type":"shutdown"}))["type"], "ok");
    for mut client in pending {
        assert_eq!(client.read_line(&mut String::new()).unwrap(), 0);
    }
}

#[test]
fn room_compute_data_binds_current_json_with_host_provenance_and_a_total_state_budget() {
    let (_dir, socket, _) = compute_daemon("room-input");
    let setup = eval(
        &socket,
        r##"
        (channels/open #:name "#orchard")
        (room/share (echo state) state)
        (room/share (pretend state) (obj (data (obj (key "room/fake") (revision 99)))))
    "##,
    );
    assert_eq!(setup["status"], "ok", "{setup}");
    let rpc = |msg| exchange(&socket, msg).0;
    let publish = |value: Value| {
        rpc(json!({"type":"room_env_set", "channel":"#orchard", "name":"rows", "value":value}))
            ["snapshot"]
            .clone()
    };
    let rows = json!({"items":["(error \"not code\")",null,7,true]});
    let before = publish(rows.clone());
    let id = &before["channelId"];
    let request = json!({"type":"room_compute_data", "channel_id":id, "session_id":"kea-demo",
        "key":"room/echo", "revision":1, "state":{"label":""}, "data":"room/rows"});
    let expected = json!({"type":"room_compute_data", "channel_id":id, "key":"room/echo", "revision":1,
        "value":{"label":"", "data":{"key":"room/rows", "revision":3, "value":rows}},
        "data":{"key":"room/rows", "revision":3}});
    assert_eq!(rpc(request.clone()), expected);
    let mut plain = request.clone();
    plain["type"] = json!("room_compute");
    plain.as_object_mut().unwrap().remove("data");
    assert_eq!(rpc(plain)["value"], request["state"]);
    let mut pretend = request.clone();
    pretend["key"] = json!("room/pretend");
    pretend["revision"] = json!(2);
    let reply = rpc(pretend);
    assert_eq!(reply["value"]["data"]["key"], "room/fake");
    assert_eq!(reply["data"], expected["data"]);
    for patch in [
        json!({"state":{"data":null}}),
        json!({"state":{"data":expected["value"]["data"]}}),
        json!({"data":null}),
        json!({"data":"rows"}),
        json!({"data":"room/pretend"}),
        json!({"channel_id":"#orchard"}),
        json!({"session_id":"session-a"}),
        json!({"revision":2}),
    ] {
        let mut invalid = request.clone();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        assert_eq!(rpc(invalid)["type"], "error", "{patch}");
    }
    let mut boundary = request.clone();
    let remaining = 65536 - expected["value"].to_string().len();
    boundary["state"]["label"] = json!("x".repeat(remaining));
    assert_eq!(rpc(boundary.clone())["type"], "room_compute_data");
    boundary["state"]["label"] = json!("x".repeat(remaining + 1));
    assert_eq!(rpc(boundary)["type"], "error");
    assert_eq!(
        rpc(json!({"type":"room_env_snapshot", "channel":"#orchard"}))["snapshot"],
        before
    );
    publish(Value::Null);
    let updated = rpc(request.clone());
    assert_eq!(updated["data"], json!({"key":"room/rows", "revision":4}));
    assert_eq!(
        updated["value"]["data"],
        json!({"key":"room/rows", "revision":4, "value":null})
    );
    publish(json!("x".repeat(65536)));
    assert_eq!(rpc(request)["type"], "error");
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
fn source_views_are_compact_parallel_and_retain_records() {
    let dir = TestDir::new("source-views");
    let socket = dir.0.join("cant.sock");
    std::fs::create_dir(dir.0.join("src")).unwrap();
    std::fs::write(dir.0.join("src/demo.rs"), "first\nα hit\nnext hit\nlast\n").unwrap();
    cli(&socket, "ping");
    let reply = eval(
        &socket,
        r#"(parallel-calls
        (grep "hit" "src" "src/demo.rs" #:context 1)
        (excerpt "src/demo.rs" 2 3)
        (ls "src"))"#,
    );
    assert_eq!(reply["status"], "ok", "{reply}");
    let preview = reply["rawValue"]["preview"].as_str().unwrap();
    assert!(
        preview.contains("1 · first\n    2 │ α hit\n    3 │ next hit\n    4 · last"),
        "{preview}"
    );
    assert_eq!(preview.matches("α hit").count(), 2);
    assert!(!preview.contains("(hash"));
    assert!(preview.contains("ls src"));
    assert_eval(
        eval(
            &socket,
            r#"(define batch (last-result))
        (list (pluck 'column (car batch)) (get (cadr batch) 'text)
              (pluck 'name (get (caddr batch) 'entries)))"#,
        ),
        1,
        r#"((3 6) "α hit\nnext hit" ("demo.rs"))"#,
    );
    let capped = eval(&socket, r#"(grep "hit" "src" #:limit 1)"#);
    assert!(capped["rawValue"]["preview"]
        .as_str()
        .unwrap()
        .contains("limit reached"));
    assert_eval(
        eval(&socket, r#"(get (car (last-result)) 'limitReached)"#),
        1,
        "#t",
    );
    assert_eq!(
        eval(&socket, r#"(excerpt "src/demo.rs" 3 2)"#)["status"],
        "error"
    );
    assert_eval(eval(&socket, r#"(grep "absent" "src")"#), 1, "()");
    // Searching the whole file must not grant replacement coverage. The
    // excerpt and direct file API share the same versioned read ledger.
    assert_eval(
        eval(&socket, r#"(get (cadr batch) 'coverageComplete)"#),
        1,
        "#f",
    );
    assert_eval(
        eval(
            &socket,
            r#"(get (excerpt "src/demo.rs" 1 1) 'coverageComplete)"#,
        ),
        1,
        "#f",
    );
    assert_eval(
        eval(
            &socket,
            r#"(get (files/read "src/demo.rs" #:offset 4) 'coverageComplete)"#,
        ),
        1,
        "#t",
    );
    assert_eval(
        eval(
            &socket,
            r#"(get (files/grep "hit" #:path "src" #:limit 1) 'limitReached)"#,
        ),
        1,
        "#t",
    );
}

#[test]
fn dense_grep_context_returns_a_usable_prefix_in_steel() {
    let dir = TestDir::new("dense-grep");
    let socket = dir.0.join("cant.sock");
    // Overlapping context exhausts Steel's JSON node budget before the byte or hit limit.
    std::fs::write(dir.0.join("dense"), "x\n".repeat(2000)).unwrap();
    cli(&socket, "ping");
    assert_eval(
        eval(
            &socket,
            r#"(let ([hit (car (grep "x" "dense" #:context 20 #:limit 3000))])
                (list (get hit 'limitReached) (length (get hit 'after))))"#,
        ),
        1,
        "(#t 20)",
    );
}

#[test]
fn captured_rows_can_be_grouped_after_the_inline_preview_was_truncated() {
    let dir = TestDir::new("capture");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let reply = eval(
        &socket,
        r#"(system/exec "printf" '("team,score\na,3\na,4\nb,0\n") #:capture #t #:max-output-bytes 3)"#,
    );
    assert_eq!(reply["rawValue"]["retained"], true, "{reply}");
    let id = reply["submissionId"].as_u64().unwrap();
    let summary = eval(
        &socket,
        &format!(
            r#"
        (define reply (result {id}))
        (define log-id (get-in reply '(stdoutArtifact id)))
        (define rows (csv/parse (get (output/tail log-id) 'text)))
        (define counts (->> rows (filter (lambda (r) (> (string->number (get r 'score)) 0)))
                                 (group-by 'team) (map-values length)))
        (list (get reply 'stdoutTruncated) (get counts 'a) (get counts 'b 0))"#
        ),
    );
    assert_eval(summary, 1, "(#t 2 0)");
}

#[test]
fn recovery_is_explicit_and_snapshots_never_execute_source() {
    let dir = TestDir::new("recovery");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code| eval(&socket, code);
    let pin = run(r#"(workspace/pin "draft" (obj (rows '(3 1 2)) (source "(error 42)")))"#);
    assert_eq!(pin["status"], "ok", "{pin}");
    let save = r#"(workspace/save "snapshot.json" (workspace/pins))"#;
    let reply = run(save);
    assert_eq!(reply["status"], "ok", "{reply}");
    assert_eq!(run(save)["status"], "error");
    let reset = exchange(&socket, json!({
        "type":"repl", "key":{"sessionId":"session-a", "cwd":dir.0, "disabledNamespaces":["ignored"]},
        "request":{"op":"reset"}
    })).0;
    assert_eq!(reset["status"], "ok");
    assert_eval(run("(get (workspace/pins) 'draft #f)"), 2, "#f");
    assert_eval(
        run(r#"(get-in (workspace/load "snapshot.json") '(draft source))"#),
        2,
        "(error 42)",
    );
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
fn reply_capabilities_follow_each_turn_without_resetting_steel() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TestDir::new("reply-caps");
    let socket = dir.0.join("cant.sock");
    let pi = dir.0.join("pi");
    // Each confirmation holds the originating turn open while we drive its REPL.
    std::fs::write(
        &pi,
        r#"#!/bin/sh
read -r init || exit 1
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
while IFS= read -r prompt; do
    echo '{"type":"extension_ui_request","method":"confirm","id":"ready"}'
    read -r confirmation || exit 1
    echo '{"type":"agent_settled"}'
done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(cli_command(&socket)
        .env("CANT_PI_BIN", pi)
        .env("CANT_STEEL_RUNNER", env!("CARGO_BIN_EXE_cant-steel-runner"))
        .arg("ping")
        .output()
        .unwrap()
        .status
        .success());

    let rpc = |message| exchange(&socket, message).0;
    let room = rpc(json!({"type":"channel_open", "name":"demo", "cwd":dir.0}));
    assert_eq!(room["type"], "channel_opened", "{room}");
    let channel = &room["channel"]["id"];
    let started = rpc(json!({"type":"session_start", "driver":"pi", "cwd":dir.0,
        "channel":channel, "handle":"helper"}));
    assert_eq!(started["type"], "session_started", "{started}");
    let session = started["session"]["id"].as_str().unwrap();
    let run = |code: &str| eval_for(&socket, session, code);
    let adapter = attach(&socket, session, "adapter", json!([fixture_cap("adapter")]));
    assert_eval(
        run("(define from-adapter fixture/adapter) (define retained 41) retained"),
        1,
        "41",
    );
    detach(adapter);

    let (_, mut events) = request(&socket, "subscribe");
    let mut turn = |caps: Value, tools: &[&str], check: &dyn Fn()| {
        let tool = tools[0];
        let (sent, mut client) = exchange(
            &socket,
            json!({
                "type": "channel_send", "target": channel,
                "body": "@helper test", "reply_capabilities": caps,
            }),
        );
        assert_eq!(sent["type"], "channel_sent", "{sent}");
        let ready = loop {
            let event = read_frame(&mut events);
            if event["event"] == "session_permission_requested" {
                break event;
            }
        };
        let probe = format!("(and (procedure? {tool}) retained)");
        assert_eval(run(&probe), 1, "41");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut ids = std::collections::HashSet::new();
                for &tool in tools {
                    let call = read_frame(&mut client);
                    assert!(ids.insert(call["call_id"].as_str().unwrap().to_owned()));
                    assert_eq!(call["type"], "invoke_capability", "{call}");
                    assert_eq!(call["caller_session_id"], session);
                    assert_eq!(call["tool_name"], tool);
                    assert_eq!(call["args"], json!({"value":41}));
                    let result = json!({
                        "type": "adapter_result", "call_id": call["call_id"],
                        "ok": true, "value": 42,
                    });
                    writeln!(client.get_mut(), "{result}").unwrap();
                }
            });
            check();
        });
        let done = rpc(json!({
            "type": "session_permission_respond", "session_id": session,
            "request_id": ready["request"]["requestId"], "option_id": "allow",
        }));
        assert_eq!(done["type"], "ok", "{done}");
        // An idle socket closes with its turn, not five minutes later.
        assert!(client.fill_buf().unwrap().is_empty());
    };
    let cap = |name: &str, description: &str| {
        let mut cap = fixture_cap(name);
        cap["description"] = json!(description);
        cap
    };
    let advertises_echo = || {
        let info = rpc(json!({"type":"tool_info", "session_id":session}));
        info["description"]
            .as_str()
            .unwrap()
            .contains("fixture/echo")
    };
    let echo = cap("echo", "Echo a value.");
    let other = cap("other", "Another operation.");
    let added = cap("added", "New operation.");
    turn(
        json!([echo, other, fixture_cap("adapter")]),
        &["fixture/echo", "fixture/other", "fixture/echo"],
        &|| {
            assert!(advertises_echo());
            assert_denied(run("(from-adapter 41)"));
            let code = "(define again (let ([saved fixture/echo]) (lambda () (saved retained))))
                    (and (equal? (capabilities/describe 'fixture/adapter) json-null)
                         (+ (fixture/echo retained) (fixture/other retained)))";
            assert_eval(run(code), 1, "84");
            assert_eval(run("(again)"), 1, "42");
        },
    );
    let mut reworded = cap("echo", "Reworded.");
    reworded["resultSchema"] = json!({});
    let revised = json!([other, reworded, added]);
    turn(revised, &["fixture/echo"], &|| {
        assert_eval(
            run(r#"(define added fixture/added)
            (and (equal? (get (capabilities/describe 'fixture/echo) 'description) "Reworded.") (again))"#),
            1,
            "42",
        );
    });
    turn(json!([added]), &["fixture/added"], &|| {
        let denied = run("(again)");
        assert_eq!(denied["status"], "error", "{denied}");
        assert_eq!(denied["generation"], 1);
        let text = denied["text"].as_str().unwrap();
        assert!(text.contains("CapabilityNotFoundError"), "{text}");
        // Denied operations do not affect the live reply socket.
        assert_eval(run("(added retained)"), 1, "42");
    });
    let mut positional = echo.clone();
    positional["steelPositional"] = json!([]);
    let mut schema = echo.clone();
    schema["paramsSchema"]["properties"]["value"]["enum"] = json!([1, 2]);
    // A different path with the same normalized Steel name cannot take over.
    let alias = cap("Echo", "Different path.");
    for changed in [positional, schema, alias] {
        turn(json!([changed, added]), &["fixture/added"], &|| {
            assert!(!advertises_echo());
            let denied = run("(again)");
            assert_eq!(denied["status"], "error", "{denied}");
            assert_eval(
                run("(and (equal? (capabilities/describe 'fixture/echo) json-null) (added retained))"),
                1,
                "42",
            );
        });
    }
    let adapter = attach(&socket, session, "adapter", json!([echo]));
    assert!(!advertises_echo());
    assert_denied(run("(again)"));
    detach(adapter);
    turn(json!([echo]), &["fixture/echo"], &|| {
        assert!(advertises_echo());
        assert_eval(
            run("(car (parallel-calls (fixture/echo (result 1))))"),
            1,
            "42",
        );
    });
    cli(&socket, "shutdown");
}

fn fixture_cap(name: &str) -> Value {
    json!({
        "toolName":format!("fixture/{name}"), "apiPath":["fixture",name], "description":"Fixture.",
        "paramsSchema":{"type":"object","properties":{"value":{"type":"integer"}}},
        "steelPositional":["value"], "resultSchema":{"type":"integer"}
    })
}

fn assert_denied(reply: Value) {
    assert_eq!(reply["status"], "error", "{reply}");
    assert_eq!(reply["generation"], 1);
    let text = reply["text"].as_str().unwrap();
    assert!(
        text.contains("CapabilityNotFoundError") || text.contains("CapabilityDisabledError"),
        "{text}"
    );
}

fn answer_once(client: &mut BufReader<UnixStream>, tool: &str, check: impl FnOnce()) {
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let call = read_frame(client);
            assert_eq!(call["type"], "invoke_capability", "{call}");
            assert_eq!(call["tool_name"], tool);
            assert_eq!(call["args"], json!({"value":41}));
            let response =
                json!({"type":"adapter_result", "call_id":call["call_id"], "ok":true, "value":42});
            writeln!(client.get_mut(), "{response}").unwrap();
        });
        check();
    });
}

#[test]
fn open_schema_uses_one_dotted_argument_and_keeps_exact_tool_routes() {
    let dir = TestDir::new("catalog-open");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let mut cap = fixture_cap("openObject");
    cap["paramsSchema"]["additionalProperties"] = json!(true);
    let mut client = attach(&socket, "session-a", "open", json!([cap]));
    assert_eval(
        eval(
            &socket,
            r#"(and (not (bound? 'fixture/open-object))
        (get (capabilities/describe "fixture/openObject") 'signature))"#,
        ),
        1,
        "(tools.fixture.openObject argument)",
    );
    for code in [
        "(tools.fixture.openObject (obj (value 41)))",
        r#"(tool-call "fixture/openObject" (obj (value 41)))"#,
        r#"(get (tool-raw "fixture/openObject" (obj (value 41))) 'details)"#,
    ] {
        answer_once(&mut client, "fixture/openObject", || {
            assert_eval(eval(&socket, code), 1, "42")
        });
    }
    detach(client);
}

#[test]
fn adapter_exact_tools_precede_paths_in_both_orders_and_across_policy_changes() {
    let dir = TestDir::new("catalog-precedence");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let mut exact = fixture_cap("echo");
    exact["apiPath"] = json!(["local", "run"]);
    let mut fallback = fixture_cap("echo");
    fallback["toolName"] = json!("fallback");
    let tool = r#"(tool-call "fixture/echo" (obj (value 41)))"#;
    let raw = r#"(get (tool-raw "fixture/echo" (obj (value 41))) 'details)"#;
    for (session, caps) in [
        ("forward", json!([exact, fallback])),
        ("reverse", json!([fallback, exact])),
    ] {
        let mut client = attach(&socket, session, session, caps);
        let run = |code: &str| eval_for(&socket, session, code);
        assert_eval(
            run(
                r#"(and (not (bound? 'fixture/echo)) (get (capabilities/describe "fixture/echo") 'apiPath))"#,
            ),
            1,
            "local.run",
        );
        for code in [tool, raw] {
            answer_once(&mut client, "fixture/echo", || {
                assert_eval(run(code), 1, "42")
            });
        }
        detach(client);
    }

    let (ack, global) = exchange(
        &socket,
        json!({"type":"attach_adapter","adapter_id":"global","session_id":"provider",
        "scope":"global", "capabilities":[fallback, fixture_cap("other")]}),
    );
    assert_eq!(ack["type"], "adapter_attached");
    let mut hidden = exact.clone();
    hidden["apiPath"] = json!(["ignored", "run"]);
    let mut builtin_alias = fixture_cap("read");
    builtin_alias["toolName"] = json!("files/read");
    builtin_alias["apiPath"] = json!(["ignored", "read"]);
    let local = attach(
        &socket,
        "session-a",
        "local",
        json!([hidden, builtin_alias]),
    );
    let run = |code: &str| eval(&socket, code);
    let denied = || {
        for code in [tool, raw] {
            assert_denied(run(code));
        }
        assert_eval(
            run(
                r#"(and (procedure? fixture/other) (equal? (capabilities/describe "fixture/echo") json-null))"#,
            ),
            1,
            "#t",
        );
        let info = exchange(
            &socket,
            json!({"type":"tool_info","session_id":"session-a","disabled_namespaces":["ignored"]}),
        )
        .0;
        let description = info["description"].as_str().unwrap();
        assert!(
            description.contains("fixture/other")
                && !description.contains("fixture/echo")
                && !description.contains("local/run")
        );
    };
    denied(); // the disabled exact route must not promote the global fallback
              // A hidden exact name can't fall through to a builtin path either.
    assert_denied(run(r#"(tool-raw "files/read" (obj))"#));
    assert_eval(run("(procedure? files/read)"), 1, "#t");
    detach(local);
    assert_eval(
        run("(define saved fixture/echo) (procedure? saved)"),
        1,
        "#t",
    );
    let local = attach(&socket, "session-a", "local", json!([exact]));
    denied(); // existing path reservation blocks the new exact route, too
    assert_denied(run("(saved 41)"));
    detach(local);
    detach(global);
}

fn global_adapter(socket: &Path, id: &str, capabilities: Value) -> BufReader<UnixStream> {
    let (ack, reader) = exchange(
        socket,
        json!({"type":"attach_adapter", "adapter_id":id,
        "session_id":"provider", "scope":"global", "capabilities":capabilities}),
    );
    assert_eq!(ack["type"], "adapter_attached", "{ack}");
    reader
}

#[test]
fn losing_adapters_still_claim_both_exact_names_and_wire_paths() {
    let dir = TestDir::new("catalog-losing-claims");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let cap =
        |tool: &str, path: &[&str]| json!({"toolName":tool,"apiPath":path,"description":"Demo"});
    let local = || {
        attach(
            &socket,
            "session-a",
            "local",
            json!([cap("owner", &["ignored", "run"])]),
        )
    };
    for local_first in [true, false] {
        let early = local_first.then(local);
        let losing = global_adapter(
            &socket,
            "first",
            json!([
                cap("fixture/echo", &["ignored", "run"]), // path loses, exact name still claimed
                cap("owner", &["fixture", "other"]),      // tool loses, path still claimed
            ]),
        );
        let fallback = global_adapter(
            &socket,
            "second",
            json!([
                cap("fallback", &["fixture", "echo"]),
                cap("second", &["fixture", "other"]),
            ]),
        );
        let owner = early.unwrap_or_else(local);
        let run = |code| eval(&socket, code);
        assert_eval(run("(capabilities/list #:namespace \"fixture\")"), 1, "()");
        assert_denied(run(r#"(tool-call "fixture/echo" (obj))"#));
        assert_denied(run(r#"(tool-raw "fixture/echo" (obj))"#));
        assert_denied(run(r#"(tool-call "second" (obj))"#));
        detach(fallback);
        detach(losing);
        detach(owner);
    }
}

#[test]
fn adapter_literal_tools_path_cannot_shadow_builtin_discovery() {
    let dir = TestDir::new("catalog-tools");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code: &str| eval(&socket, code);
    assert_eval(
        run("(define key 'tools/files/read) (procedure? files/read)"),
        1,
        "#t",
    );
    let mut literal = fixture_cap("read");
    literal["apiPath"] = json!(["tools", "files", "read"]);
    literal["toolName"] = json!("tools/files/read");
    let client = attach(&socket, "session-a", "literal", json!([literal]));
    let check = || {
        let unknown = run("(capabilities/describe key)");
        assert_eq!(unknown["status"], "error");
        assert!(unknown["text"]
            .as_str()
            .unwrap()
            .contains("Unknown capability symbol tools/files/read"));
        assert_eval(
            run(
                r#"(and (not (bound? key)) (not (bound? 'tools.tools.files.read))
              (equal? (capabilities/describe "tools/files/read") json-null)
              (get (capabilities/describe 'files/read) 'toolName))"#,
            ),
            1,
            "read",
        );
    };
    check();
    assert_denied(run(r#"(tool-raw "tools/files/read" (obj))"#));
    detach(client);
    check();
}

#[test]
fn oversized_adapter_projection_is_not_submitted_or_reserved() {
    let dir = TestDir::new("catalog-frame");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code: &str| eval(&socket, code);
    assert_eval(run("(define retained 41) retained"), 1, "41");
    let fields: serde_json::Map<_, _> = (0..30)
        .map(|i| (format!("value{i}"), json!({"type":"integer"})))
        .collect();
    let caps: Vec<_> = (0..1400)
        .map(|i| {
            json!({"apiPath":["fixture",format!("op{i}")], "toolName":format!("fixture/op{i}"),
                   "description":"Demo", "paramsSchema":{"type":"object","properties":fields}})
        })
        .collect();
    let client = attach(&socket, "session-a", "large", Value::Array(caps));
    let info = exchange(
        &socket,
        json!({"type":"tool_info","session_id":"session-a"}),
    )
    .0;
    assert_eq!(info["type"], "error");
    assert!(info["message"].as_str().unwrap().contains("frame exceeds"));
    let error = run("(define retained 0) (fixture/op0)");
    assert_eq!(error["status"], "error", "{error}");
    assert!(error["text"]
        .as_str()
        .unwrap()
        .contains("ReplPreparationError"));
    assert!(error.get("submissionId").is_none());
    detach(client);
    let after = run("(+ retained (result 1))");
    assert_eq!(after["submissionId"], 2);
    assert_eval(after, 1, "82");
    // Different input schema: the rejected plan must not have pinned op0.
    let small = attach(&socket, "session-a", "small", json!([fixture_cap("op0")]));
    assert_eval(run("(procedure? fixture/op0)"), 1, "#t");
    detach(small);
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
    let (_, mut events) = request(&socket, "subscribe");
    for turn in 1..=2 {
        let (sent, mut client) = exchange(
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
        assert!(client.fill_buf().unwrap().is_empty());
    }
}

#[test]
fn workspace_hot_swaps_adapters_and_rechecks_namespace_policy() {
    let dir = TestDir::new("catalog-visible");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let echo = fixture_cap("echo");
    let other = fixture_cap("other");
    let original = attach(&socket, "session-a", "fixture", json!([echo, other]));
    let run = |code: &str| eval(&socket, code);
    let saved = run(r#"
        (define saved fixture/echo)
        (define dotted tools.fixture.echo)
        (define (again) (saved 41))
        (system/exec "printf" '("orchid") #:capture #t #:max-output-bytes 1)"#);
    assert_eq!(saved["submissionId"], 1, "{saved}");
    let mut revised = echo.clone();
    revised["description"] = json!("Revised.");
    revised["resultSchema"] = json!({"type":"number"});
    let mut replacement = attach(
        &socket,
        "session-a",
        "fixture",
        json!([other, revised, fixture_cap("added"),
        fixture_cap("bad-path"), {"toolName":"duplicate", "apiPath":["fixture","echo"], "description":"duplicate"}]),
    );
    detach(original); // A superseded socket must not detach its replacement.
    let info = run(r#"
        (define info (capabilities/describe 'fixture/echo))
        (list (procedure? fixture/added) (get info 'description) (get-in info '(resultSchema type))
              (get (output/tail (get-in (result 1) '(stdoutArtifact id))) 'text))"#);
    assert_eq!(info["submissionId"], 2, "{info}");
    assert_eval(info, 1, r#"(#t "Revised." "number" "orchid")"#);
    answer_once(&mut replacement, "fixture/echo", || {
        assert_eval(run("(again)"), 1, "42")
    });
    detach(replacement);

    let mut swapped = attach(&socket, "session-a", "fixture", json!([other]));
    let stale = [
        "(again)",
        "(dotted (obj (value 41)))",
        "(parallel-calls (saved 41))",
        "(tool-call \"fixture/echo\" (obj (value 41)))",
        "(tool-raw \"tools.fixture.echo\" (obj (value 41)))",
    ];
    let hidden = "(equal? (capabilities/describe 'fixture/echo) json-null)";
    assert_eval(run(hidden), 1, "#t");
    for code in stale {
        assert_denied(run(code));
    }
    answer_once(&mut swapped, "fixture/other", || {
        assert_eval(run("(fixture/other 41)"), 1, "42")
    });
    detach(swapped);

    let mut returned = attach(&socket, "session-a", "new", json!([echo]));
    let disabled = |code: &str| {
        exchange(&socket, json!({"type":"repl",
        "key":{"sessionId":"session-a", "cwd":dir.0, "disabledNamespaces":["fixture", "ignored", "fixture"]},
        "request":{"op":"eval", "code":code}})).0
    };
    assert_eval(disabled(hidden), 1, "#t");
    for code in stale {
        assert_denied(disabled(code));
    }
    answer_once(&mut returned, "fixture/echo", || {
        assert_eval(run("(car (parallel-calls (saved 41)))"), 1, "42")
    });
    detach(returned);
    let lost = exchange(&socket, json!({"type":"repl", "key":{"sessionId":"session-a", "cwd":dir.0,
        "disabledNamespaces":["files"]}, "request":{"op":"eval","code":"(error \"must not execute\")"}})).0;
    assert_eq!(lost["status"], "lost", "{lost}");
    assert_eq!(lost["generation"], 2);
    assert!(lost.get("submissionId").is_none());
    assert!(lost["text"].as_str().unwrap().contains("catalog_changed"));
}

#[test]
fn incompatible_adapters_cannot_take_over_absent_names_or_change_projection() {
    let dir = TestDir::new("catalog-conflicts");
    let socket = dir.0.join("cant.sock");
    cli(&socket, "ping");
    let run = |code: &str| eval(&socket, code);
    let echo = fixture_cap("getState");
    let alias = fixture_cap("get_state");
    let ambiguous = attach(&socket, "session-a", "ambiguous", json!([echo, alias]));
    assert_eval(run("(or (bound? 'fixture/get-state) (bound? 'tools.fixture.getState) (bound? 'tools.fixture.get_state))"), 1, "#f");
    detach(ambiguous);
    let original = attach(&socket, "session-a", "initial", json!([echo]));
    assert_eval(
        run("(define saved fixture/get-state) (procedure? saved)"),
        1,
        "#t",
    );
    detach(original);
    assert_denied(run("(saved 41)"));
    let mut changed_tool = echo.clone();
    changed_tool["toolName"] = json!("new-name");
    let mut changed_path = echo.clone();
    changed_path["apiPath"] = json!(["fixture", "different"]);
    let mut changed_schema = echo.clone();
    changed_schema["paramsSchema"]["properties"]["value"]["type"] = json!("number");
    let mut positional = echo.clone();
    positional["steelPositional"] = json!([]);
    for cap in [
        changed_tool,
        changed_path,
        changed_schema,
        positional,
        alias.clone(),
    ] {
        let replacement = attach(&socket, "session-a", "change", json!([cap]));
        let info = exchange(
            &socket,
            json!({"type":"tool_info", "session_id":"session-a"}),
        )
        .0;
        assert!(
            !info["description"].as_str().unwrap().contains("fixture/"),
            "{info}"
        );
        assert_denied(run("(saved 41)"));
        assert_eval(
            run("(equal? (capabilities/describe 'fixture/get-state) json-null)"),
            1,
            "#t",
        );
        detach(replacement);
    }
    let mut both = attach(&socket, "session-a", "both", json!([alias, echo]));
    answer_once(&mut both, "fixture/getState", || {
        assert_eval(
            run("(and (not (bound? 'tools.fixture.get_state)) (saved 41))"),
            1,
            "42",
        )
    });
    detach(both);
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
