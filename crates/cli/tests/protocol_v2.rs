//! End-to-end integration tests for Cant Protocol v2 (HTTP/1.1 + RFC 6455 WebSocket
//! over both Unix domain sockets and opt-in loopback TCP).

use cant_host::transport::client::{http_health, http_rpc, WsClient};
use cant_host::transport::DaemonEndpoint;
use cant_protocol::daemon::{
    AdapterScope, DaemonEvent, DaemonRequest, DaemonResponse, ResyncReason, WsClientFrame,
    WsServerFrame, PROTOCOL_V2,
};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct V2Daemon {
    dir: tempfile::TempDir,
    socket: PathBuf,
    http_url: String,
    tcp_addr: String,
    child: Child,
}

fn free_loopback_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

impl V2Daemon {
    fn spawn() -> Self {
        Self::spawn_with(|_| {})
    }

    fn spawn_with(configure: impl FnOnce(&mut Command)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
        let socket = dir.path().join("cant.sock");
        let port = free_loopback_port();
        let tcp_addr = format!("127.0.0.1:{port}");
        let http_url = format!("http://{tcp_addr}");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cant"));
        configure(&mut cmd);
        let child = cmd
            .env_remove("NOTIFY_SOCKET")
            .env_remove("WATCHDOG_USEC")
            .env_remove("WATCHDOG_PID")
            .env("TOKIO_WORKER_THREADS", "2")
            .env("CANT_DATA_DIR", &data)
            .env("CANT_CONFIG", dir.path().join("config.json"))
            .args([
                "daemon",
                "--socket",
                socket.to_str().unwrap(),
                "--listen",
                &tcp_addr,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let daemon = Self {
            dir,
            socket,
            http_url,
            tcp_addr,
            child,
        };
        daemon.wait_ready();
        daemon
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok((200, _, _)) = raw_http_tcp(&self.tcp_addr, "GET", "/v2/health", &[], &[]) {
                if self.socket.exists() {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!("v2 daemon did not become healthy on {}", self.tcp_addr);
    }

    fn cli(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cant"));
        cmd.env_remove("NOTIFY_SOCKET")
            .env_remove("WATCHDOG_USEC")
            .env_remove("WATCHDOG_PID")
            .env("CANT_DATA_DIR", self.dir.path().join("data"))
            .env("CANT_CONFIG", self.dir.path().join("config.json"));
        cmd
    }
}

impl Drop for V2Daemon {
    fn drop(&mut self) {
        let _ = raw_http_unix(
            &self.socket,
            "POST",
            "/v2/rpc",
            &[],
            br#"{"type":"shutdown"}"#,
        );
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn parse_http_response(raw: &[u8]) -> (u16, String, Vec<u8>) {
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("missing HTTP header terminator");
    let headers = String::from_utf8_lossy(&raw[..split]).into_owned();
    let status: u16 = headers
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let body = raw[split + 4..].to_vec();
    (status, headers, body)
}

fn assert_fixed_content_length(headers: &str, body: &[u8]) {
    let lower = headers.to_ascii_lowercase();
    assert!(
        !lower.contains("transfer-encoding:"),
        "v2 must never use chunked Transfer-Encoding:\n{headers}"
    );
    let cl: usize = headers
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .unwrap_or_else(|| panic!("missing Content-Length header:\n{headers}"));
    assert_eq!(cl, body.len(), "Content-Length mismatch:\n{headers}");
}

fn send_raw_http<S: Read + Write>(
    mut stream: S,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(u16, String, Vec<u8>), String> {
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n",
        body.len()
    );
    if !body.is_empty() {
        req.push_str("Content-Type: application/json\r\n");
    }
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| e.to_string())?;
    if !body.is_empty() {
        stream.write_all(body).map_err(|e| e.to_string())?;
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
    Ok(parse_http_response(&raw))
}

fn raw_http_unix(
    socket: &Path,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(u16, String, Vec<u8>), String> {
    let stream = UnixStream::connect(socket).map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| e.to_string())?;
    send_raw_http(stream, method, path, extra_headers, body)
}

fn raw_http_tcp(
    addr: &str,
    method: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(u16, String, Vec<u8>), String> {
    let stream = TcpStream::connect(addr).map_err(|e| e.to_string())?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .map_err(|e| e.to_string())?;
    send_raw_http(stream, method, path, extra_headers, body)
}

#[tokio::test]
async fn uds_and_tcp_parity_fixed_content_length_and_cli_url() {
    let daemon = V2Daemon::spawn();
    let uds = DaemonEndpoint::Unix(daemon.socket.clone());
    let tcp = DaemonEndpoint::parse_http(&daemon.http_url).unwrap();

    // 1. /v2/health parity over UDS and TCP + fixed Content-Length.
    let h_uds = http_health(&uds).await.unwrap();
    let h_tcp = http_health(&tcp).await.unwrap();
    assert_eq!(h_uds.protocol, PROTOCOL_V2);
    assert_eq!(h_uds.epoch, h_tcp.epoch);
    assert_eq!(h_uds.pid, h_tcp.pid);
    assert_eq!(h_uds.version, h_tcp.version);

    let (status, headers, body) =
        raw_http_unix(&daemon.socket, "GET", "/v2/health", &[], &[]).unwrap();
    assert_eq!(status, 200);
    assert_fixed_content_length(&headers, &body);

    // 2. Error codes (404, 405, 400 invalid JSON, 400 WS-only request) all emit fixed Content-Length.
    for (method, path, payload, expected) in [
        ("GET", "/v2/unknown", &b""[..], 404u16),
        ("GET", "/v2/rpc", &b""[..], 405),
        ("POST", "/v2/rpc", &b"{not-json"[..], 400),
        (
            "POST",
            "/v2/rpc",
            br#"{"type":"attach_adapter","adapter_id":"a","session_id":"s"}"#,
            400,
        ),
    ] {
        let (code, hdrs, raw_body) =
            raw_http_tcp(&daemon.tcp_addr, method, path, &[], payload).unwrap();
        assert_eq!(code, expected, "{method} {path}: {hdrs}");
        assert_fixed_content_length(&hdrs, &raw_body);
        let v: Value = serde_json::from_slice(&raw_body).unwrap();
        assert_eq!(v["type"], "error");
    }

    // 3. Oversized (>16 MiB) RPC body returns 413 Payload Too Large with fixed Content-Length.
    let huge = vec![b' '; 16 * 1024 * 1024 + 64];
    let (code, hdrs, raw_body) =
        raw_http_tcp(&daemon.tcp_addr, "POST", "/v2/rpc", &[], &huge).unwrap();
    assert_eq!(code, 413);
    assert_fixed_content_length(&hdrs, &raw_body);

    // 4. Stateless CLI commands work with --url; local-only commands reject --url cleanly.
    for args in [
        vec!["--url", daemon.http_url.as_str(), "ping"],
        vec!["--url", daemon.http_url.as_str(), "status"],
        vec!["--url", daemon.http_url.as_str(), "channels"],
        vec!["--url", daemon.http_url.as_str(), "workspaces"],
        vec!["--url", daemon.http_url.as_str(), "storage"],
        vec!["--url", daemon.http_url.as_str(), "jobs"],
    ] {
        let out = daemon.cli().args(&args).output().unwrap();
        assert!(
            out.status.success(),
            "CLI {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let bad_shutdown = daemon
        .cli()
        .args(["--url", &daemon.http_url, "shutdown"])
        .output()
        .unwrap();
    assert!(!bad_shutdown.status.success());
    assert!(String::from_utf8_lossy(&bad_shutdown.stderr).contains("local Unix socket"));
}

#[test]
fn non_loopback_http_listen_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
    let sock = dir.path().join("cant.sock");
    let out = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("CANT_DATA_DIR", &data)
        .env("CANT_CONFIG", dir.path().join("config.json"))
        .args([
            "daemon",
            "--socket",
            sock.to_str().unwrap(),
            "--listen",
            "0.0.0.0:17499",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.to_ascii_lowercase().contains("loopback"),
        "expected loopback error, got: {stderr}"
    );
}

#[test]
fn invalid_http_listen_in_config_json_fails_daemon_startup() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
    let cfg = dir.path().join("config.json");
    std::fs::write(&cfg, r#"{"http":{"listen":"0.0.0.0:17499"}}"#).unwrap();
    let sock = dir.path().join("cant.sock");
    let out = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env_remove("CANT_HTTP_LISTEN")
        .env("CANT_DATA_DIR", &data)
        .env("CANT_CONFIG", &cfg)
        .args(["daemon", "--socket", sock.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.to_ascii_lowercase().contains("http")
            && stderr.to_ascii_lowercase().contains("loopback"),
        "expected invalid config.json http error, got: {stderr}"
    );
}

fn send_raw_http_exact<S: Read + Write>(
    mut stream: S,
    raw_req: &[u8],
) -> Result<(u16, String, Vec<u8>), String> {
    stream.write_all(raw_req).map_err(|e| e.to_string())?;
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("EOF before HTTP response headers".into());
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let headers = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let cl: usize = headers
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .ok_or_else(|| format!("missing Content-Length header:\n{headers}"))?;
    let need = header_end + 4 + cl;
    while raw.len() < need {
        let n = stream.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err(format!("truncated HTTP body: got {} of {need}", raw.len()));
        }
        raw.extend_from_slice(&buf[..n]);
    }
    Ok(parse_http_response(&raw[..need]))
}

#[tokio::test]
async fn csrf_content_type_and_cswsh_origin_are_enforced() {
    let daemon = V2Daemon::spawn();
    let ping = br#"{"type":"ping"}"#;

    // Missing Content-Type -> 415 Unsupported Media Type with fixed Content-Length.
    let missing_ct = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        daemon.tcp_addr,
        ping.len()
    );
    let mut req_bytes = missing_ct.into_bytes();
    req_bytes.extend_from_slice(ping);
    let s = TcpStream::connect(&daemon.tcp_addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let (code, hdrs, body) = send_raw_http_exact(s, &req_bytes).unwrap();
    assert_eq!(code, 415, "missing Content-Type must be 415:\n{hdrs}");
    assert_fixed_content_length(&hdrs, &body);

    // text/plain (browser CORS simple-request CSRF) -> 415 with fixed Content-Length.
    let text_ct = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: {}\r\nContent-Type: text/plain\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        daemon.tcp_addr,
        ping.len()
    );
    let mut req_bytes = text_ct.into_bytes();
    req_bytes.extend_from_slice(ping);
    let s = TcpStream::connect(&daemon.tcp_addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let (code, hdrs, body) = send_raw_http_exact(s, &req_bytes).unwrap();
    assert_eq!(code, 415, "text/plain Content-Type must be 415:\n{hdrs}");
    assert_fixed_content_length(&hdrs, &body);

    // application/json; charset=utf-8 -> 200 OK.
    let json_charset = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json; charset=utf-8\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        daemon.tcp_addr,
        ping.len()
    );
    let mut req_bytes = json_charset.into_bytes();
    req_bytes.extend_from_slice(ping);
    let s = TcpStream::connect(&daemon.tcp_addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let (code, hdrs, body) = send_raw_http_exact(s, &req_bytes).unwrap();
    assert_eq!(
        code, 200,
        "application/json; charset=utf-8 must succeed:\n{hdrs}"
    );
    assert_fixed_content_length(&hdrs, &body);

    // Cross-origin, null-origin, and wrong-port WS upgrades -> 403 Forbidden with fixed Content-Length.
    for bad_origin in ["https://evil.example", "null", "http://127.0.0.1:9"] {
        let ws_req = format!(
            "GET /v2/ws HTTP/1.1\r\nHost: {}\r\nOrigin: {bad_origin}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
            daemon.tcp_addr
        );
        let s = TcpStream::connect(&daemon.tcp_addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let (code, hdrs, body) = send_raw_http_exact(s, ws_req.as_bytes()).unwrap();
        assert_eq!(code, 403, "Origin {bad_origin} must be 403:\n{hdrs}");
        assert_fixed_content_length(&hdrs, &body);
    }

    // Same-origin WS upgrade succeeds with 101 Switching Protocols.
    let good_origin = format!("http://{}", daemon.tcp_addr);
    let ws_req = format!(
        "GET /v2/ws HTTP/1.1\r\nHost: {}\r\nOrigin: {good_origin}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        daemon.tcp_addr
    );
    let mut s = TcpStream::connect(&daemon.tcp_addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(ws_req.as_bytes()).unwrap();
    let mut buf = [0u8; 512];
    let n = s.read(&mut buf).unwrap();
    let head = String::from_utf8_lossy(&buf[..n]);
    assert!(
        head.starts_with("HTTP/1.1 101 "),
        "same-origin WS must upgrade with 101, got:\n{head}"
    );
}

#[tokio::test]
async fn idempotency_key_deduplicates_writes_and_conflicts_on_mismatch() {
    let daemon = V2Daemon::spawn();
    let tcp = DaemonEndpoint::parse_http(&daemon.http_url).unwrap();

    let DaemonResponse::ChannelOpened { channel, .. } = http_rpc(
        &tcp,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("idem-room".into()),
            topic: None,
            workspaces: vec![],
            prompts: None,
            message: None,
            session_id: Some("cli-1".into()),
            handle: Some("tester".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: false,
        },
        None,
    )
    .await
    .unwrap() else {
        panic!("expected ChannelOpened");
    };

    let send_body = serde_json::to_vec(&DaemonRequest::ChannelSend {
        target: channel.id.clone(),
        body: "hello once".into(),
        session_id: Some("cli-1".into()),
        handle: Some("tester".into()),
        cwd: Some("/workspace/demo".into()),
        reply_capabilities: vec![],
    })
    .unwrap();

    // First send with Idempotency-Key succeeds.
    let (s1, h1, b1) = raw_http_tcp(
        &daemon.tcp_addr,
        "POST",
        "/v2/rpc",
        &[("Idempotency-Key", "send-1")],
        &send_body,
    )
    .unwrap();
    assert_eq!(s1, 200);
    assert_fixed_content_length(&h1, &b1);
    let r1: Value = serde_json::from_slice(&b1).unwrap();
    assert_eq!(r1["type"], "channel_sent");

    // Identical retry returns exact same seq and does not duplicate the message.
    let (s2, h2, b2) = raw_http_tcp(
        &daemon.tcp_addr,
        "POST",
        "/v2/rpc",
        &[("Idempotency-Key", "send-1")],
        &send_body,
    )
    .unwrap();
    assert_eq!(s2, 200);
    assert_fixed_content_length(&h2, &b2);
    let r2: Value = serde_json::from_slice(&b2).unwrap();
    assert_eq!(r1["message"]["seq"], r2["message"]["seq"]);

    // Same key with different payload returns 409 Conflict with fixed Content-Length.
    let diff_body = serde_json::to_vec(&DaemonRequest::ChannelSend {
        target: channel.id.clone(),
        body: "hello twice".into(),
        session_id: Some("cli-1".into()),
        handle: Some("tester".into()),
        cwd: Some("/workspace/demo".into()),
        reply_capabilities: vec![],
    })
    .unwrap();
    let (s3, h3, b3) = raw_http_tcp(
        &daemon.tcp_addr,
        "POST",
        "/v2/rpc",
        &[("Idempotency-Key", "send-1")],
        &diff_body,
    )
    .unwrap();
    assert_eq!(s3, 409);
    assert_fixed_content_length(&h3, &b3);

    // Invalid Idempotency-Key (whitespace) returns 400 Bad Request with fixed Content-Length.
    let (s4, h4, b4) = raw_http_tcp(
        &daemon.tcp_addr,
        "POST",
        "/v2/rpc",
        &[("Idempotency-Key", "bad key")],
        &send_body,
    )
    .unwrap();
    assert_eq!(s4, 400);
    assert_fixed_content_length(&h4, &b4);

    // Confirm only 1 message is stored in the channel.
    let DaemonResponse::ChannelMessages { messages, .. } = http_rpc(
        &tcp,
        &DaemonRequest::ChannelRead {
            channel: channel.id,
            session_id: None,
            limit: 20,
        },
        None,
    )
    .await
    .unwrap() else {
        panic!("expected ChannelMessages");
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body, "hello once");
}

#[tokio::test]
async fn ws_sync_cold_warm_replay_resync_and_channel_deleted() {
    let daemon = V2Daemon::spawn();
    let uds = DaemonEndpoint::Unix(daemon.socket.clone());
    let tcp = DaemonEndpoint::parse_http(&daemon.http_url).unwrap();

    // 1. Cold connect over TCP emits ONLY Synced (no ResyncRequired).
    let mut ws = WsClient::connect(&tcp).await.unwrap();
    ws.send_frame(&WsClientFrame::Sync {
        epoch: None,
        since: None,
        session_id: None,
        include_channels: false,
        include_channel_updates: true,
        include_workspace_pool: false,
        include_output: false,
    })
    .await
    .unwrap();
    let epoch = match ws.recv_frame().await.unwrap().unwrap() {
        WsServerFrame::Synced { epoch, seq } => {
            assert_eq!(seq, 0);
            epoch
        }
        other => panic!("expected Synced on cold connect, got {other:?}"),
    };

    let viewer = format!(
        "kea-{}",
        std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .unwrap_or_else(|_| "user".into())
    );
    // 2. Open an ephemeral room and delete it -> verify ChannelUpdated + uniform ChannelDeleted.
    let DaemonResponse::ChannelOpened { channel, .. } = http_rpc(
        &tcp,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("ephem-v2".into()),
            topic: None,
            workspaces: vec![],
            prompts: None,
            message: None,
            session_id: Some(viewer.clone()),
            handle: Some("viewer".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: true,
        },
        None,
    )
    .await
    .unwrap() else {
        panic!("expected ChannelOpened");
    };

    let open_seq = match tokio::time::timeout(Duration::from_secs(3), ws.recv_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        WsServerFrame::Event {
            seq: Some(seq),
            event: DaemonEvent::ChannelUpdated { channel: ch, .. },
        } => {
            assert_eq!(ch.id, channel.id);
            seq
        }
        other => panic!("expected ChannelUpdated, got {other:?}"),
    };

    let del_resp = http_rpc(
        &tcp,
        &DaemonRequest::ChannelDeleteEphemeral {
            session_id: viewer.clone(),
            channel_id: channel.id.clone(),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        matches!(del_resp, DaemonResponse::ChannelDeleted { .. }),
        "expected ChannelDeleted, got {del_resp:?}"
    );

    let del_seq = match tokio::time::timeout(Duration::from_secs(3), ws.recv_frame())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        WsServerFrame::Event {
            seq: Some(seq),
            event: DaemonEvent::ChannelDeleted { channel_id },
        } => {
            assert_eq!(channel_id, channel.id);
            seq
        }
        other => panic!("expected uniform Event(ChannelDeleted), got {other:?}"),
    };
    assert!(del_seq > open_seq);
    ws.close().await;

    // 3. Warm reconnect over UDS with since=0 (earliest_seq=1 boundary: since+1 == earliest_seq)
    //    must replay both durable events cleanly WITHOUT ResyncRequired!
    let mut replay_ws = WsClient::connect(&uds).await.unwrap();
    replay_ws
        .send_frame(&WsClientFrame::Sync {
            epoch: Some(epoch.clone()),
            since: Some(0),
            session_id: None,
            include_channels: false,
            include_channel_updates: true,
            include_workspace_pool: false,
            include_output: false,
        })
        .await
        .unwrap();
    let mut replayed = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(3), replay_ws.recv_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
        {
            WsServerFrame::Event {
                seq: Some(seq),
                event,
            } => replayed.push((seq, event)),
            WsServerFrame::Synced { epoch: ep, seq } => {
                assert_eq!(ep, epoch);
                assert!(seq >= del_seq);
                break;
            }
            other => panic!("unexpected frame during warm replay: {other:?}"),
        }
    }
    assert!(
        replayed.iter().any(|(_, e)| matches!(e, DaemonEvent::ChannelDeleted { channel_id } if channel_id == &channel.id)),
        "expected replayed ChannelDeleted, got {replayed:?}"
    );
    replay_ws.close().await;

    // 4. Epoch mismatch -> ResyncRequired(EpochChanged) + Synced.
    let mut bad_epoch_ws = WsClient::connect(&tcp).await.unwrap();
    bad_epoch_ws
        .send_frame(&WsClientFrame::Sync {
            epoch: Some("wrong-epoch".into()),
            since: Some(1),
            session_id: None,
            include_channels: false,
            include_channel_updates: true,
            include_workspace_pool: false,
            include_output: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        bad_epoch_ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::ResyncRequired {
            reason: ResyncReason::EpochChanged,
            ..
        }
    ));
    assert!(matches!(
        bad_epoch_ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Synced { .. }
    ));
    bad_epoch_ws.close().await;

    // 5. Cursor ahead -> ResyncRequired(CursorAhead) + Synced.
    let mut ahead_ws = WsClient::connect(&uds).await.unwrap();
    ahead_ws
        .send_frame(&WsClientFrame::Sync {
            epoch: Some(epoch),
            since: Some(999_999),
            session_id: None,
            include_channels: false,
            include_channel_updates: true,
            include_workspace_pool: false,
            include_output: false,
        })
        .await
        .unwrap();
    assert!(matches!(
        ahead_ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::ResyncRequired {
            reason: ResyncReason::CursorAhead,
            ..
        }
    ));
    assert!(matches!(
        ahead_ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Synced { .. }
    ));
    ahead_ws.close().await;
}

#[tokio::test]
async fn ws_adapter_without_sync_receives_no_events_and_multiplexes_requests() {
    let daemon = V2Daemon::spawn();
    let tcp = DaemonEndpoint::parse_http(&daemon.http_url).unwrap();

    // Dedicated adapter WS without Sync.
    let mut ws = WsClient::connect(&tcp).await.unwrap();
    ws.send_frame(&WsClientFrame::Request {
        id: "attach-1".into(),
        idempotency_key: None,
        request: DaemonRequest::AttachAdapter {
            workbench_skills: vec![],
            adapter_id: "kea-adapter".into(),
            session_id: "workbench".into(),
            scope: AdapterScope::Global,
            private_room_aware: true,
            rotation_policy_v1: true,
            guest_policy_v1: false,
            capabilities: vec![],
            worker_driver: None,
        },
    })
    .await
    .unwrap();
    assert!(matches!(
        ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Response {
            ref id,
            response: DaemonResponse::AdapterAttached {
                rotation_policy_v1: true,
                ..
            },
        } if id == "attach-1"
    ));

    // Generate channel traffic via HTTP RPC.
    let _ = http_rpc(
        &tcp,
        &DaemonRequest::ChannelOpen {
            group: None,
            name: Some("quiet-for-adapter".into()),
            topic: None,
            workspaces: vec![],
            prompts: None,
            message: Some("adapter should never see this event".into()),
            session_id: Some("cli-1".into()),
            handle: Some("tester".into()),
            cwd: Some("/workspace/demo".into()),
            ephemeral: false,
        },
        None,
    )
    .await
    .unwrap();

    // Adapter WS must NOT receive any chat/channel events.
    let unexpected = tokio::time::timeout(Duration::from_millis(150), ws.recv_frame()).await;
    assert!(
        unexpected.is_err(),
        "dedicated adapter unexpectedly received: {unexpected:?}"
    );

    // Multiplexed request on the same WS still works cleanly.
    ws.send_frame(&WsClientFrame::Request {
        id: "ping-1".into(),
        idempotency_key: None,
        request: DaemonRequest::Ping,
    })
    .await
    .unwrap();
    assert!(matches!(
        ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Response {
            ref id,
            response: DaemonResponse::Pong { .. },
        } if id == "ping-1"
    ));
    ws.close().await;
}

#[tokio::test]
async fn sessions_set_cwd_cli_and_protocol_v2_roundtrip_persists_across_restart() {
    use cant_protocol::daemon::CwdSwitchMode;

    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let dir_a = root.path().join("repo-a");
    let dir_b = root.path().join("repo-b");
    std::fs::create_dir_all(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    let dir_a_canon = std::fs::canonicalize(&dir_a)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let dir_b_canon = std::fs::canonicalize(&dir_b)
        .unwrap()
        .to_string_lossy()
        .into_owned();

    // Seed a detached persisted session in `data/cant.db` before booting the daemon.
    {
        let cfg = cant_host::config::PersistenceConfig {
            data_dir: Some(data.clone()),
            ..Default::default()
        };
        let (store, _) = cant_host::store::StateStore::open(&cfg).unwrap();
        store.send(cant_host::store::StoreOp::UpsertSession(Box::new(
            cant_host::store::SessionRow {
                summary: cant_protocol::daemon::SessionSummary {
                    id: "sess_cli_cwd".into(),
                    channel_id: None,
                    parent_session_id: None,
                    driver: "agy".into(),
                    cwd: dir_a_canon.clone(),
                    model: None,
                    available_models: Vec::new(),
                    handle: Some("steward".into()),
                    role: cant_protocol::daemon::AgentRole::Steward,
                    status: cant_protocol::daemon::SessionStatus::Hibernated,
                    last_error: None,
                    resume_mode: None,
                    interrupted_turn_seq: None,
                    last_turn_metrics: None,
                    context_usage: None,
                    active_checkpoint_id: None,
                    auto_rotate_percent: None,
                    last_checkpoint_stats: None,
                    node_id: None,
                    node_name: None,
                },
                daemon_epoch_id: Some("old-epoch".into()),
                driver_handle_json: Some(r#"{"kind":"agy","session_id":"old-acp"}"#.into()),
                in_flight_turn_seq: None,
                interrupted_turn_seq: None,
                resume_mode: None,
                system_prompt: None,
                next_turn_seq: 1,
                created_at: 100,
                updated_at: 100,
                checkpoint_seed_pending: false,
                guest_pinned: false,
                repl_guest: Some(cant_host::config::GuestId::Janet.into()),
            },
        )));
        store.shutdown();
    }

    let spawn_on = |socket: &Path, tcp_addr: &str| {
        Command::new(env!("CARGO_BIN_EXE_cant"))
            .env_remove("NOTIFY_SOCKET")
            .env_remove("WATCHDOG_USEC")
            .env_remove("WATCHDOG_PID")
            .env("TOKIO_WORKER_THREADS", "2")
            .env("CANT_DATA_DIR", &data)
            .env("CANT_CONFIG", root.path().join("config.json"))
            .args([
                "daemon",
                "--socket",
                socket.to_str().unwrap(),
                "--listen",
                tcp_addr,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    };

    let socket1 = root.path().join("cant1.sock");
    let port1 = free_loopback_port();
    let tcp1 = format!("127.0.0.1:{port1}");
    let url1 = format!("http://{tcp1}");
    let mut child1 = spawn_on(&socket1, &tcp1);
    let endpoint1 = DaemonEndpoint::parse_http(&url1).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if http_health(&endpoint1).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let mut ws = WsClient::connect(&endpoint1).await.unwrap();
    ws.send_frame(&WsClientFrame::Sync {
        epoch: None,
        since: None,
        session_id: None,
        include_channels: false,
        include_channel_updates: true,
        include_workspace_pool: false,
        include_output: false,
    })
    .await
    .unwrap();
    let _synced = ws.recv_frame().await.unwrap().unwrap();

    // Run CLI `cant --url ... sessions set-cwd` against the live Protocol v2 daemon.
    let cli_out = Command::new(env!("CARGO_BIN_EXE_cant"))
        .env("CANT_DATA_DIR", &data)
        .args(["--url", &url1, "sessions", "set-cwd", "sess_cli_cwd"])
        .arg(&dir_b)
        .output()
        .unwrap();
    assert!(
        cli_out.status.success(),
        "cli set-cwd failed: stdout={} stderr={}",
        String::from_utf8_lossy(&cli_out.stdout),
        String::from_utf8_lossy(&cli_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&cli_out.stdout);
    assert!(
        stdout.contains(&dir_b_canon) && stdout.contains("deferred_on_wake"),
        "unexpected stdout: {stdout}"
    );

    // WS receives SessionUpdated with the canonicalized new cwd and checkpoint ID.
    let mut saw_update = false;
    for _ in 0..5 {
        let frame = tokio::time::timeout(Duration::from_secs(2), ws.recv_frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let WsServerFrame::Event {
            event: DaemonEvent::SessionUpdated { session },
            ..
        } = frame
        {
            if session.id == "sess_cli_cwd" && session.cwd == dir_b_canon {
                assert!(session.active_checkpoint_id.is_some());
                saw_update = true;
                break;
            }
        }
    }
    assert!(saw_update, "expected SessionUpdated with new cwd on WS");

    // Repeating with the same directory returns Unchanged over HTTP RPC.
    let noop = http_rpc(
        &endpoint1,
        &DaemonRequest::SessionSetCwd {
            session_id: "sess_cli_cwd".into(),
            cwd: dir_b_canon.clone(),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(
        noop,
        DaemonResponse::SessionCwdSet {
            ref session,
            mode: CwdSwitchMode::Unchanged,
        } if session.cwd == dir_b_canon
    ));

    ws.close().await;
    let _ = http_rpc(&endpoint1, &DaemonRequest::Shutdown, None).await;
    let _ = child1.wait();

    // Restart daemon on the same CANT_DATA_DIR and verify cwd persisted across restart.
    let socket2 = root.path().join("cant2.sock");
    let port2 = free_loopback_port();
    let tcp2 = format!("127.0.0.1:{port2}");
    let url2 = format!("http://{tcp2}");
    let mut child2 = spawn_on(&socket2, &tcp2);
    let endpoint2 = DaemonEndpoint::parse_http(&url2).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if http_health(&endpoint2).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let listed = http_rpc(&endpoint2, &DaemonRequest::ListSessions, None)
        .await
        .unwrap();
    match listed {
        DaemonResponse::Sessions { sessions, .. } => {
            let s = sessions
                .iter()
                .find(|s| s.id == "sess_cli_cwd")
                .expect("persisted session present after restart");
            assert_eq!(s.cwd, dir_b_canon);
            assert!(s.active_checkpoint_id.is_some());
        }
        other => panic!("unexpected ListSessions response: {other:?}"),
    }

    let _ = http_rpc(&endpoint2, &DaemonRequest::Shutdown, None).await;
    let _ = child2.wait();
}

#[tokio::test]
async fn native_mcp_is_control_only_and_tracks_live_adapters() {
    use cant_protocol::daemon::ExternalCapabilitySpec;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    // Even a short-lived or failed guest launch must be observable.
    let sentinel = tempfile::tempdir().unwrap();
    let runner = sentinel.path().join("runner");
    std::fs::write(&runner, "#!/bin/sh\n: > \"$0.started\"\nexit 1\n").unwrap();
    std::fs::set_permissions(&runner, std::fs::Permissions::from_mode(0o700)).unwrap();
    let daemon = V2Daemon::spawn_with(|cmd| {
        cmd.env("CANT_LANGUAGE", "monty")
            .env("CANT_MONTY_RUNNER", &runner);
    });
    let endpoint = DaemonEndpoint::Unix(daemon.socket.clone());
    let mut client = tokio::process::Command::from(daemon.cli())
        .env("CANT_LANGUAGE", "monty")
        .env("CANT_MONTY_RUNNER", &runner)
        .arg("--socket")
        .arg(&daemon.socket)
        .args([
            "mcp",
            "--mode",
            "native",
            "--session",
            "orchard",
            "--driver",
            "codex",
            "--disable",
            "ctx",
        ])
        .env("CANT_MCP_CWD", daemon.dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = client.stdin.take().unwrap();
    let mut lines = BufReader::new(client.stdout.take().unwrap()).lines();
    let mut seq = 0;
    let mut request = async |method: &str, params: Value| {
        seq += 1;
        let msg = json!({"jsonrpc":"2.0","id":seq,"method":method,"params":params});
        stdin
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let reply: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], seq);
        assert!(reply.get("error").is_none(), "{reply}");
        reply["result"].clone()
    };
    let initial = request("initialize", json!({})).await;
    assert!(initial["capabilities"]["resources"].is_object());
    let resource = request("resources/read", json!({"uri":"ui://cant/statusline"})).await;
    assert!(resource["contents"][0]["text"].is_string());
    let names = |result: Value| {
        result["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let initial_list = request("tools/list", json!({})).await;
    assert_eq!(
        initial_list["tools"][0]["_meta"]["openai/ui"]["entrypoints"][0]["resourceUri"],
        "ui://cant/statusline"
    );
    let base = names(initial_list);
    assert_eq!(
        base,
        [
            "cant_channels",
            "cant_room",
            "cant_sessions",
            "cant_skills",
            "cant_workspaces"
        ]
    );
    let mut ws = WsClient::connect(&endpoint).await.unwrap();
    let spec = |ns: &str, op: &str| ExternalCapabilitySpec {
        tool_name: format!("{ns}/{op}"),
        api_path: vec![ns.into(), op.into()],
        description: "Inspect demo".into(),
        params_schema: json!({"type":"object","properties":{"pane":{"type":"integer"}}}),
        result_schema: json!({"type":"object"}),
        positional: None,
    };
    ws.send_frame(&WsClientFrame::Request {
        id: "attach".into(),
        idempotency_key: None,
        request: DaemonRequest::AttachAdapter {
            workbench_skills: vec![
                "---\nname: orchard-guide\ndescription: Orchard guide\n---\nHarvest apples.\n"
                    .into(),
            ],
            adapter_id: "orchard-ui".into(),
            session_id: "desktop".into(),
            scope: AdapterScope::Global,
            private_room_aware: true,
            rotation_policy_v1: false,
            guest_policy_v1: false,
            worker_driver: None,
            capabilities: vec![
                spec("ui", "state"),
                spec("cant", "room"),
                spec("files", "read"),
            ],
        },
    })
    .await
    .unwrap();
    assert!(matches!(
        ws.recv_frame().await.unwrap().unwrap(),
        WsServerFrame::Response {
            response: DaemonResponse::AdapterAttached { .. },
            ..
        }
    ));
    let live = request("tools/list", json!({})).await;
    let ui = live["tools"].as_array().unwrap().last().unwrap();
    assert_eq!(ui["name"], "ui_state");
    assert_eq!(ui["inputSchema"]["properties"]["pane"]["type"], "integer");
    assert_eq!(names(live).len(), base.len() + 1);
    let tool = |name: &str, arguments: Value| json!({"name":name,"arguments":arguments});
    let parse = |result: Value| {
        assert_eq!(result["isError"], false, "{result}");
        serde_json::from_str::<Value>(result["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    let (reply, ()) = tokio::join!(
        request("tools/call", tool("ui_state", json!({"pane":7}))),
        async {
            let Some(WsServerFrame::InvokeCapability {
                call_id,
                caller_session_id,
                tool_name,
                args,
            }) = ws.recv_frame().await.unwrap()
            else {
                panic!("expected adapter call")
            };
            assert_eq!(caller_session_id.as_deref(), Some("orchard"));
            assert_eq!(tool_name, "ui/state");
            assert_eq!(args["pane"], 7);
            ws.send_frame(&WsClientFrame::AdapterResult {
                call_id,
                ok: true,
                value: Some(json!({"ready":true})),
                error: None,
            })
            .await
            .unwrap();
        }
    );
    assert_eq!(parse(reply)["ready"], true);
    for (name, action) in [
        ("cant_ctx", "log"),
        ("cant_room", "setFn"),
        ("cant_room", "files/read"),
        ("cant_files", "read"),
        ("files_read", "read"),
        ("repl", "eval"),
    ] {
        assert_eq!(
            request("tools/call", tool(name, json!({"action":action}))).await["isError"],
            true
        );
    }
    let mut call =
        async |name: &str, args: Value| parse(request("tools/call", tool(name, args)).await);
    let skills = call("cant_skills", json!({"action":"list"})).await;
    assert!(skills
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["name"] == "orchard-guide"));
    assert!(call(
        "cant_skills",
        json!({"action":"read","name":"orchard-guide"})
    )
    .await["markdown"]
        .as_str()
        .unwrap()
        .contains("Harvest apples"));
    let room = call("cant_channels", json!({"action":"open","name":"fruit"})).await["channel"]
        ["id"]
        .clone();
    assert!(room.is_string());
    assert!(call("cant_channels", json!({"action":"list"}))
        .await
        .to_string()
        .contains("fruit"));
    let set = call(
        "cant_room",
        json!({"action":"set","channel":room,"name":"fruit","shared":true,"value":{"apples":3}}),
    )
    .await;
    assert_eq!(
        call(
            "cant_room",
            json!({"action":"get","channel":room,"key":set["key"]})
        )
        .await,
        json!({"apples":3})
    );
    drop(ws);
    tokio::time::timeout(Duration::from_secs(3), async {
        while names(request("tools/list", json!({})).await) != base {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        request("tools/call", tool("ui_state", json!({}))).await["isError"],
        true
    );
    drop(stdin);
    assert!(client.wait().await.unwrap().success());
    assert!(!runner.with_extension("started").exists());
    assert!(
        matches!(http_rpc(&endpoint,&DaemonRequest::ListWorkspaces,None).await.unwrap(),DaemonResponse::Workspaces{workspaces} if workspaces.is_empty())
    );
}
#[test]
fn native_hook_override_allows_coding_and_mcp_rejects_conflicting_launch_selectors() {
    let dir = tempfile::tempdir().unwrap();
    let cli = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cant"));
        cmd.env("CANT_CONFIG", dir.path().join("config.json"))
            .env("CANT_STRICT", "0")
            .env("CANT_REPL_GUEST", "native")
            .env("CANT_MCP_CWD", dir.path())
            .env("TOKIO_WORKER_THREADS", "1");
        cmd
    };
    for (host, names) in [
        (
            "agy",
            &["read_file", "write_file", "edit_file", "run_command"][..],
        ),
        ("codex", &["Bash", "apply_patch"][..]),
    ] {
        for name in names {
            let (input, expected) = if host == "agy" {
                (
                    serde_json::json!({"toolCall":{"name":name,"args":{}}}),
                    serde_json::json!({"decision":"allow"}),
                )
            } else {
                (
                    serde_json::json!({"tool_name":name,"tool_input":{}}),
                    serde_json::json!({}),
                )
            };
            let mut child = cli()
                .args(["hook", "pre-tool", "--strict", "--host", host])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            write!(child.stdin.take().unwrap(), "{input}").unwrap();
            let output = child.wait_with_output().unwrap();
            assert!(output.status.success());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                expected,
                "{name}"
            );
        }
    }
    for args in [&[][..], &["--mode", "repl"], &["--language", "janet"]] {
        let mut cmd = cli();
        if !args.is_empty() {
            cmd.env("CANT_REPL_LAUNCH", "fixture");
        }
        let out = cmd.arg("mcp").args(args).output().unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("Native MCP requires"));
    }
}
