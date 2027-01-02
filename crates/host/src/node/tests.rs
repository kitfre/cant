//! Comprehensive Sub-milestone 2 loopback PQ-TLS tests:
//! 1. PQ-TLS `/v2/node` enrollment, reconnect, 4-sig key rotation, and instant revocation.
//! 2. Blast-radius isolation (private rooms, cross-node assignment spoofing, stale lease_epoch,
//!    root_commit mismatch, unauthorized repo, and /v2/rpc isolation).
//! 3. Bulk transfer plane security (wrong token, missing Content-Length, oversize 413, SHA-256
//!    mismatch, single-use replay, expiry, and revocation).
//! 4. End-to-end reverse delta bundle (`missing_base` -> GET transfer), `workspaces.diff`,
//!    `workspaces.read_file`, hostile landing rejection, and valid quarantined `workspaces.land`.
//! 5. Reconnect reconciliation, monotonic `event_seq` deduplication, usage attribution, and
//!    lease_epoch fencing.

use crate::capability::CapabilityCatalog;
use crate::comms::{CommsHub, OpenChannelOpts, PrivateRoomOpts, SessionAdmission};
use crate::node::bundle::{
    create_landing_bundle, verify_and_import_reverse_bundle, DEFAULT_MAX_BUNDLE_BYTES,
};
use crate::node::crypto::{
    encode_hex_32, hash_enrollment_secret, random_bytes_32, sign_rotation, transcript_enroll,
    transcript_hub_challenge, transcript_node_auth, transcript_rotate, verify_hybrid,
    HybridKeypair, HybridSignature, JoinToken, AUTH_ALGORITHM,
};
use crate::node::hub::{
    merge_pool_snapshot, NodeHub, NodeHubTimings, RemoteNodeInventoryView, RemotePoolOverlay,
    StartRemoteSessionRequest,
};
use crate::node::server::spawn_node_server;
use crate::node::tls::{
    build_client_config, load_or_generate_hub_cert, ClientTlsTrust, NegotiatedTlsInfo,
};
use crate::node::transfers::{DEFAULT_TRANSFER_TTL, HEADER_TRANSFER_SHA256};
use crate::pool::{resolve_repo_git_dir, root_commit_oids};
use crate::sessions::driver::InteractiveLaunchConfig;
use crate::sessions::SessionManager;
use crate::store::StateStore;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use cant_protocol::daemon::{
    AgentRole, NodeActiveAssignment, NodeCapabilities, NodeHealth, NodeRepoInventory,
    ReconcileAction, RemoteSessionEvent, RepoKey, SessionStatus, WsNodeClientFrame, WsNodeHubFrame,
    PROTOCOL_V2,
};
use cant_protocol::pool::{
    LeaseOwner, PoolError, PoolReply, PoolSnapshot, RepoId, RepoSummary, Revision, SccacheStatus,
    SlotId, SlotState, SlotSummary, SlotVersion, Vcs,
};
use futures_util::{SinkExt, StreamExt};
use http::{header, Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use rustls::{NamedGroup, ProtocolVersion};
use sha2::{Digest, Sha256};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::CancellationToken;

fn fast_timings() -> NodeHubTimings {
    NodeHubTimings {
        handshake_timeout: Duration::from_secs(5),
        ping_interval: Duration::from_secs(5),
        degraded_after: Duration::from_secs(15),
        offline_after: Duration::from_secs(30),
        boot_grace: Duration::from_millis(200),
        rpc_timeout: Duration::from_secs(5),
        land_timeout: Duration::from_secs(15),
    }
}

struct TestHubHarness {
    _tmp: tempfile::TempDir,
    data_dir: PathBuf,
    comms: Arc<CommsHub>,
    sessions: Arc<SessionManager>,
    hub: Arc<NodeHub>,
    addr: SocketAddr,
    tls_fp: [u8; 32],
    shutdown: CancellationToken,
    srv_task: Option<tokio::task::JoinHandle<()>>,
}

impl TestHubHarness {
    async fn start() -> Self {
        Self::start_with_disabled(Vec::new()).await
    }

    async fn start_with_disabled(disabled_namespaces: Vec<String>) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        Self::start_in_dir(tmp, data_dir, disabled_namespaces, false).await
    }

    async fn start_in_dir(
        tmp: tempfile::TempDir,
        data_dir: PathBuf,
        disabled_namespaces: Vec<String>,
        run_boot_grace: bool,
    ) -> Self {
        let (store, _) = StateStore::open(&crate::config::PersistenceConfig {
            enabled: true,
            data_dir: Some(data_dir.clone()),
            ..Default::default()
        })
        .unwrap();
        let store = Arc::new(store);
        let comms = Arc::new(CommsHub::with_store(Arc::clone(&store)));
        let sessions = Arc::new(SessionManager::with_store(
            Arc::clone(&comms),
            InteractiveLaunchConfig::default(),
            Arc::clone(&store),
        ));
        let catalog = Arc::new(CapabilityCatalog::new());
        crate::capabilities::register_builtin_capabilities(&catalog);
        let hub_kp =
            Arc::new(HybridKeypair::load_or_generate(&data_dir.join("node-identity.key")).unwrap());
        let tls_mat = load_or_generate_hub_cert(
            &data_dir.join("node-tls"),
            &["localhost".into(), "127.0.0.1".into()],
        )
        .unwrap();
        let tls_fp = tls_mat.fingerprint_sha256;
        let hub = NodeHub::new(
            hub_kp,
            tls_fp,
            Arc::clone(&store),
            Arc::clone(&sessions),
            catalog,
            disabled_namespaces,
            fast_timings(),
        );
        sessions.set_node_hub(Arc::clone(&hub));
        let shutdown = CancellationToken::new();
        if run_boot_grace {
            hub.start_boot_grace(shutdown.clone()).await;
        }
        let srv = spawn_node_server(
            "127.0.0.1:0".parse().unwrap(),
            &tls_mat,
            true,
            Arc::clone(&hub),
            shutdown.clone(),
        )
        .await
        .unwrap();
        let addr = srv.local_addr;
        Self {
            _tmp: tmp,
            data_dir,
            comms,
            sessions,
            hub,
            addr,
            tls_fp,
            shutdown,
            srv_task: Some(srv.task),
        }
    }

    async fn shutdown(mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.srv_task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for TestHubHarness {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn connect_pq_tls(addr: SocketAddr, tls_fp: [u8; 32]) -> TlsStream<TcpStream> {
    let cfg = build_client_config(ClientTlsTrust::PinnedCertSha256(tls_fp), true).unwrap();
    let tcp = TcpStream::connect(addr).await.unwrap();
    let stream = TlsConnector::from(cfg)
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let info = NegotiatedTlsInfo::from_client_conn(stream.get_ref().1);
    assert_eq!(info.protocol_version, Some(ProtocolVersion::TLSv1_3));
    assert_eq!(info.kx_group, Some(NamedGroup::X25519MLKEM768));
    stream
}

async fn https_request(
    addr: SocketAddr,
    tls_fp: [u8; 32],
    req: Request<Full<Bytes>>,
) -> (StatusCode, http::HeaderMap, Bytes) {
    let tls = connect_pq_tls(addr, tls_fp).await;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    (status, headers, body)
}

async fn connect_ws(addr: SocketAddr, tls_fp: [u8; 32]) -> WebSocketStream<TlsStream<TcpStream>> {
    let tls = connect_pq_tls(addr, tls_fp).await;
    let url = format!("wss://localhost:{}/v2/node", addr.port());
    let (ws, _) = tokio_tungstenite::client_async(url, tls).await.unwrap();
    ws
}

async fn ws_send(ws: &mut WebSocketStream<TlsStream<TcpStream>>, frame: &WsNodeClientFrame) {
    let txt = serde_json::to_string(frame).unwrap();
    ws.send(Message::Text(txt.into())).await.unwrap();
}

async fn ws_recv(ws: &mut WebSocketStream<TlsStream<TcpStream>>) -> Option<WsNodeHubFrame> {
    while let Some(Ok(msg)) = ws.next().await {
        if let Message::Text(txt) = msg {
            return Some(serde_json::from_str(&txt).unwrap());
        }
    }
    None
}

async fn enroll_mock_node(
    h: &TestHubHarness,
    kp: &HybridKeypair,
    join_str: &str,
    node_name: &str,
    labels: Vec<String>,
    repos: Vec<NodeRepoInventory>,
) -> WebSocketStream<TlsStream<TcpStream>> {
    enroll_mock_node_with_nonce(h, kp, join_str, node_name, labels, repos)
        .await
        .0
}

async fn enroll_mock_node_with_nonce(
    h: &TestHubHarness,
    kp: &HybridKeypair,
    join_str: &str,
    node_name: &str,
    labels: Vec<String>,
    repos: Vec<NodeRepoInventory>,
) -> (WebSocketStream<TlsStream<TcpStream>>, [u8; 32]) {
    let token = JoinToken::decode(join_str).unwrap();
    let tls_fp = token.hub_tls_sha256_bytes().unwrap();
    let hub_pk = token.hub_public_key().unwrap();
    let secret = token.secret_bytes().unwrap();
    let token_hash = hash_enrollment_secret(&secret);
    let client_nonce = random_bytes_32().unwrap();

    let t_enroll = transcript_enroll(
        &token.hub_id,
        &tls_fp,
        &token_hash,
        node_name,
        kp.public_key(),
        &client_nonce,
    );
    let enroll_sig = kp.sign(&t_enroll).unwrap();

    let mut ws = connect_ws(h.addr, tls_fp).await;
    ws_send(
        &mut ws,
        &WsNodeClientFrame::Enroll {
            protocol: PROTOCOL_V2,
            auth_alg: AUTH_ALGORITHM.into(),
            token_secret: URL_SAFE_NO_PAD.encode(secret),
            node_name: node_name.into(),
            ed25519_pk: URL_SAFE_NO_PAD.encode(&kp.public_key().ed25519_pk),
            mldsa65_pk: URL_SAFE_NO_PAD.encode(&kp.public_key().mldsa65_pk),
            client_nonce: URL_SAFE_NO_PAD.encode(client_nonce),
            ed25519_sig: URL_SAFE_NO_PAD.encode(&enroll_sig.ed25519_sig),
            mldsa65_sig: URL_SAFE_NO_PAD.encode(&enroll_sig.mldsa65_sig),
        },
    )
    .await;

    let WsNodeHubFrame::Challenge {
        hub_id,
        hub_nonce,
        conn_id,
        hub_ed25519_sig,
        hub_mldsa65_sig,
    } = ws_recv(&mut ws).await.expect("Challenge after Enroll")
    else {
        panic!("expected Challenge");
    };
    assert_eq!(hub_id, token.hub_id);
    let hub_nonce_bytes: [u8; 32] = URL_SAFE_NO_PAD
        .decode(hub_nonce.as_bytes())
        .unwrap()
        .try_into()
        .unwrap();
    let t_hub = transcript_hub_challenge(
        &hub_id,
        &kp.node_id(),
        &tls_fp,
        &client_nonce,
        &hub_nonce_bytes,
        &conn_id,
    );
    verify_hybrid(
        &hub_pk,
        &t_hub,
        &HybridSignature {
            ed25519_sig: URL_SAFE_NO_PAD.decode(hub_ed25519_sig.as_bytes()).unwrap(),
            mldsa65_sig: URL_SAFE_NO_PAD.decode(hub_mldsa65_sig.as_bytes()).unwrap(),
        },
    )
    .unwrap();

    let t_node = transcript_node_auth(
        &hub_id,
        &kp.node_id(),
        &tls_fp,
        &client_nonce,
        &hub_nonce_bytes,
        &conn_id,
    );
    let node_sig = kp.sign(&t_node).unwrap();
    ws_send(
        &mut ws,
        &WsNodeClientFrame::Authenticate {
            ed25519_sig: URL_SAFE_NO_PAD.encode(&node_sig.ed25519_sig),
            mldsa65_sig: URL_SAFE_NO_PAD.encode(&node_sig.mldsa65_sig),
            capabilities: NodeCapabilities {
                os: "macos".into(),
                arch: "arm64".into(),
                cpu_cores: 16,
                memory_gib: 64,
                gpu: Some("apple-metal".into()),
                drivers: vec!["pi".into()],
                backends: vec![],
                toolchains: vec!["cargo".into()],
                labels,
            },
            repos,
            active_assignments: vec![],
        },
    )
    .await;

    let Some(WsNodeHubFrame::Ready { .. }) = ws_recv(&mut ws).await else {
        panic!("expected Ready after Authenticate");
    };
    (ws, hub_nonce_bytes)
}

async fn reconnect_mock_node(
    h: &TestHubHarness,
    node_id: &cant_protocol::daemon::NodeId,
    signing_kp: &HybridKeypair,
    active_assignments: Vec<NodeActiveAssignment>,
    repos: Vec<NodeRepoInventory>,
) -> Result<(WebSocketStream<TlsStream<TcpStream>>, Vec<ReconcileAction>), ()> {
    let client_nonce = random_bytes_32().unwrap();
    let mut ws = connect_ws(h.addr, h.tls_fp).await;
    ws_send(
        &mut ws,
        &WsNodeClientFrame::Hello {
            protocol: PROTOCOL_V2,
            auth_alg: AUTH_ALGORITHM.into(),
            node_id: node_id.clone(),
            client_nonce: URL_SAFE_NO_PAD.encode(client_nonce),
        },
    )
    .await;
    let Some(WsNodeHubFrame::Challenge {
        hub_id,
        hub_nonce,
        conn_id,
        ..
    }) = ws_recv(&mut ws).await
    else {
        return Err(());
    };
    let hub_nonce_bytes: [u8; 32] = URL_SAFE_NO_PAD
        .decode(hub_nonce.as_bytes())
        .unwrap()
        .try_into()
        .unwrap();
    let t_node = transcript_node_auth(
        &hub_id,
        node_id,
        &h.tls_fp,
        &client_nonce,
        &hub_nonce_bytes,
        &conn_id,
    );
    let node_sig = signing_kp.sign(&t_node).unwrap();
    ws_send(
        &mut ws,
        &WsNodeClientFrame::Authenticate {
            ed25519_sig: URL_SAFE_NO_PAD.encode(&node_sig.ed25519_sig),
            mldsa65_sig: URL_SAFE_NO_PAD.encode(&node_sig.mldsa65_sig),
            capabilities: NodeCapabilities::default(),
            repos,
            active_assignments,
        },
    )
    .await;
    match ws_recv(&mut ws).await {
        Some(WsNodeHubFrame::Ready { reconcile, .. }) => Ok((ws, reconcile)),
        _ => Err(()),
    }
}

fn git_sync(dir: &Path, args: &[&str]) -> String {
    let out = StdCommand::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Cant Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Cant Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_git_repo_with_seed(dir: &Path, seed: &str) -> Revision {
    fs::create_dir_all(dir).unwrap();
    git_sync(dir, &["init", "-b", "trunk", "-q"]);
    fs::write(dir.join("README.md"), seed).unwrap();
    git_sync(dir, &["add", "README.md"]);
    git_sync(dir, &["commit", "-q", "-m", "initial"]);
    Revision(git_sync(dir, &["rev-parse", "HEAD"]))
}

fn init_git_repo(dir: &Path) -> Revision {
    init_git_repo_with_seed(dir, "base\n")
}

fn idle_slot(id: &str) -> SlotSummary {
    SlotSummary {
        id: SlotId(id.into()),
        path: PathBuf::from("/workspace/demo/remote-slot"),
        version: SlotVersion(1),
        state: SlotState::Idle,
        base_rev: None,
        head_rev: None,
        head_subject: None,
        head_label: None,
        ahead: Some(0),
        observed_at_ms: Some(1_000),
        busy: false,
        sccache: SccacheStatus::Off,
        node_id: None,
        node_name: None,
        node_labels: vec![],
        node_status: None,
    }
}

#[tokio::test]
async fn pq_tls_node_auth_key_rotation_and_instant_revocation() {
    let h = TestHubHarness::start().await;

    // Admin endpoints MUST NOT be exposed on nodeListen.
    for path in ["/v2/rpc", "/v2/ws", "/v2/health"] {
        let req = Request::builder()
            .method(Method::GET)
            .uri(path)
            .header(header::HOST, "localhost")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let (status, _, _) = https_request(h.addr, h.tls_fp, req).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "path {path} must be 404");
    }

    let (join_str, _) = h
        .hub
        .create_enrollment_token(Some("mac-studio".into()), Some(300), vec![], false)
        .await
        .unwrap();

    let kp1 = HybridKeypair::generate().unwrap();
    let node_id = kp1.node_id();
    let (mut ws, live_hub_nonce) = enroll_mock_node_with_nonce(
        &h,
        &kp1,
        &join_str,
        "mac-studio",
        vec!["macos".into()],
        vec![],
    )
    .await;

    let nodes = h.hub.list_nodes().await.unwrap();
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].id, node_id);
    assert_eq!(nodes[0].status, NodeHealth::Online);

    // Live 4-signature key rotation: unbound random nonce MUST be rejected!
    let kp2 = HybridKeypair::generate().unwrap();
    let bad_nonce = random_bytes_32().unwrap();
    let t_bad = transcript_rotate(
        &h.hub.hub_id(),
        &node_id,
        &h.tls_fp,
        2,
        kp1.public_key(),
        kp2.public_key(),
        &bad_nonce,
    );
    let bad_proof = sign_rotation(&kp1, &kp2, &t_bad).unwrap();
    ws_send(
        &mut ws,
        &WsNodeClientFrame::RotateKey {
            new_ed25519_pk: URL_SAFE_NO_PAD.encode(&kp2.public_key().ed25519_pk),
            new_mldsa65_pk: URL_SAFE_NO_PAD.encode(&kp2.public_key().mldsa65_pk),
            challenge_nonce: URL_SAFE_NO_PAD.encode(bad_nonce),
            old_ed25519_sig: URL_SAFE_NO_PAD.encode(&bad_proof.old_sig.ed25519_sig),
            old_mldsa65_sig: URL_SAFE_NO_PAD.encode(&bad_proof.old_sig.mldsa65_sig),
            new_ed25519_sig: URL_SAFE_NO_PAD.encode(&bad_proof.new_sig.ed25519_sig),
            new_mldsa65_sig: URL_SAFE_NO_PAD.encode(&bad_proof.new_sig.mldsa65_sig),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        ok: false,
        error: Some(err_msg),
        ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("expected rejected ControlResponse for unbound RotateKey nonce");
    };
    assert!(err_msg.contains("challenge_nonce"));

    // Signing with the connection's live hub_nonce succeeds!
    let t_rot = transcript_rotate(
        &h.hub.hub_id(),
        &node_id,
        &h.tls_fp,
        2,
        kp1.public_key(),
        kp2.public_key(),
        &live_hub_nonce,
    );
    let proof = sign_rotation(&kp1, &kp2, &t_rot).unwrap();
    ws_send(
        &mut ws,
        &WsNodeClientFrame::RotateKey {
            new_ed25519_pk: URL_SAFE_NO_PAD.encode(&kp2.public_key().ed25519_pk),
            new_mldsa65_pk: URL_SAFE_NO_PAD.encode(&kp2.public_key().mldsa65_pk),
            challenge_nonce: URL_SAFE_NO_PAD.encode(live_hub_nonce),
            old_ed25519_sig: URL_SAFE_NO_PAD.encode(&proof.old_sig.ed25519_sig),
            old_mldsa65_sig: URL_SAFE_NO_PAD.encode(&proof.old_sig.mldsa65_sig),
            new_ed25519_sig: URL_SAFE_NO_PAD.encode(&proof.new_sig.ed25519_sig),
            new_mldsa65_sig: URL_SAFE_NO_PAD.encode(&proof.new_sig.mldsa65_sig),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse { ok: true, .. }) = ws_recv(&mut ws).await else {
        panic!("expected ok ControlResponse for RotateKey");
    };

    // Replaying the consumed live_hub_nonce a second time MUST fail closed!
    let kp3 = HybridKeypair::generate().unwrap();
    let t_replay = transcript_rotate(
        &h.hub.hub_id(),
        &node_id,
        &h.tls_fp,
        3,
        kp2.public_key(),
        kp3.public_key(),
        &live_hub_nonce,
    );
    let replay_proof = sign_rotation(&kp2, &kp3, &t_replay).unwrap();
    ws_send(
        &mut ws,
        &WsNodeClientFrame::RotateKey {
            new_ed25519_pk: URL_SAFE_NO_PAD.encode(&kp3.public_key().ed25519_pk),
            new_mldsa65_pk: URL_SAFE_NO_PAD.encode(&kp3.public_key().mldsa65_pk),
            challenge_nonce: URL_SAFE_NO_PAD.encode(live_hub_nonce),
            old_ed25519_sig: URL_SAFE_NO_PAD.encode(&replay_proof.old_sig.ed25519_sig),
            old_mldsa65_sig: URL_SAFE_NO_PAD.encode(&replay_proof.old_sig.mldsa65_sig),
            new_ed25519_sig: URL_SAFE_NO_PAD.encode(&replay_proof.new_sig.ed25519_sig),
            new_mldsa65_sig: URL_SAFE_NO_PAD.encode(&replay_proof.new_sig.mldsa65_sig),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse { ok: false, .. }) = ws_recv(&mut ws).await else {
        panic!("replayed RotateKey nonce must be rejected");
    };
    drop(ws);

    // Old keypair MUST fail reconnect; new keypair with original fixed `node_id` succeeds!
    assert!(reconnect_mock_node(&h, &node_id, &kp1, vec![], vec![])
        .await
        .is_err());
    let (mut ws2, _) = reconnect_mock_node(&h, &node_id, &kp2, vec![], vec![])
        .await
        .expect("rotated key must authenticate with fixed node_id");

    // Mint an upload transfer grant and register a remote session before revoking.
    let (grant, _rx) = h
        .hub
        .transfers()
        .mint_upload(node_id.clone(), 4096, DEFAULT_TRANSFER_TTL)
        .unwrap();
    let sess = h
        .sessions
        .register_remote_session(
            "sess_rev_1".into(),
            "pi".into(),
            "/workspace/demo".into(),
            None,
            None,
            None,
            None,
            AgentRole::Peer,
            None,
            SessionAdmission::LocalAdmin,
            node_id.clone(),
            "mac-studio".into(),
            "asgn_rev_1".into(),
            1,
        )
        .unwrap();
    assert_eq!(sess.node_id, Some(node_id.clone()));

    // Instant revocation: drops active WS, fails pending transfer, interrupts remote session, blocks reconnect.
    let revoked_summary = h
        .hub
        .update_node_policy(node_id.clone(), None, None, true)
        .await
        .unwrap();
    assert_eq!(revoked_summary.status, NodeHealth::Revoked);

    // Active WS closes promptly.
    assert!(
        tokio::time::timeout(Duration::from_secs(2), ws_recv(&mut ws2))
            .await
            .unwrap()
            .is_none(),
        "revoked node WS must close immediately"
    );

    // Pending transfer token fails with 403.
    let body = b"hello";
    let sha = encode_hex_32(&Sha256::digest(body).into());
    let req = Request::builder()
        .method(Method::POST)
        .uri(&grant.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", grant.token))
        .header(header::CONTENT_LENGTH, body.len())
        .header(HEADER_TRANSFER_SHA256, sha)
        .body(Full::new(Bytes::from_static(body)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Remote session is now Interrupted ("node revoked").
    let (all_sessions, _) = h.sessions.list_sessions();
    let s = all_sessions.iter().find(|s| s.id == "sess_rev_1").unwrap();
    assert_eq!(s.status, SessionStatus::Interrupted);
    assert_eq!(s.last_error.as_deref(), Some("node revoked"));

    // Reconnect rejected for revoked node.
    assert!(reconnect_mock_node(&h, &node_id, &kp2, vec![], vec![])
        .await
        .is_err());
}

#[tokio::test]
async fn blast_radius_isolation_private_rooms_cross_node_and_root_mismatch() {
    let h = TestHubHarness::start().await;

    let tmp_repos = tempfile::tempdir().unwrap();
    let hub_repo_dir = tmp_repos.path().join("spindle");
    let hub_root = init_git_repo(&hub_repo_dir);
    let other_repo_dir = tmp_repos.path().join("wrong-spindle");
    let wrong_root = init_git_repo_with_seed(&other_repo_dir, "different-root\n");
    assert_ne!(hub_root, wrong_root);

    let spindle_key = RepoKey::parse("spindle").unwrap();
    let secret_repo_key = RepoKey::parse("forbidden").unwrap();

    // Verify PoolSnapshot merge rejects mismatched root_commit & unauthorized repo_key.
    let local_snap = PoolSnapshot {
        epoch: "ep-1".into(),
        rev: 1,
        repos: vec![RepoSummary {
            id: RepoId("r-spindle".into()),
            repo_key: Some(spindle_key.clone()),
            root_commit: Some(hub_root.clone()),
            repo: hub_repo_dir.clone(),
            vcs: Vcs::Git,
            limit: 4,
            base_ref: Some("trunk".into()),
            sccache: None,
            overlay: vec![],
            overlay_entries: vec![],
            run_cmd: None,
            slots: vec![],
        }],
        unavailable_repos: vec![],
        nodes: vec![],
    };
    let merged = merge_pool_snapshot(
        local_snap.clone(),
        &RemotePoolOverlay {
            nodes: vec![],
            node_repos: vec![RemoteNodeInventoryView {
                node_id: cant_protocol::daemon::NodeId("node_1111111111111111".into()),
                node_name: "bad-node".into(),
                status: NodeHealth::Online,
                labels: vec![],
                allowed_repos: vec![spindle_key.clone()],
                repos: vec![
                    NodeRepoInventory {
                        repo_key: spindle_key.clone(),
                        vcs: Vcs::Git,
                        root_commits: vec![wrong_root.clone()],
                        base_ref: Some("trunk".into()),
                        slot_limit: 0,
                        slots: vec![idle_slot("slot-wrong-root")],
                    },
                    NodeRepoInventory {
                        repo_key: secret_repo_key,
                        vcs: Vcs::Git,
                        root_commits: vec![hub_root.clone()],
                        base_ref: Some("trunk".into()),
                        slot_limit: 0,
                        slots: vec![idle_slot("slot-unauth")],
                    },
                ],
            }],
        },
    );
    assert!(merged.repos[0].slots.is_empty());
    assert_eq!(merged.unavailable_repos.len(), 1);
    assert!(merged.unavailable_repos[0]
        .reason
        .contains("root commit mismatch"));

    // Enroll node_a (allow_private_rooms = false) and node_b (allow_private_rooms = true).
    let (tok_a, _) = h
        .hub
        .create_enrollment_token(
            Some("node-a".into()),
            Some(300),
            vec![spindle_key.clone()],
            false,
        )
        .await
        .unwrap();
    let (tok_b, _) = h
        .hub
        .create_enrollment_token(Some("node-b".into()), Some(300), vec![], true)
        .await
        .unwrap();

    let kp_a = HybridKeypair::generate().unwrap();
    let kp_b = HybridKeypair::generate().unwrap();
    let inv = vec![NodeRepoInventory {
        repo_key: spindle_key.clone(),
        vcs: Vcs::Git,
        root_commits: vec![hub_root.clone()],
        base_ref: Some("trunk".into()),
        slot_limit: 0,
        slots: vec![idle_slot("slot-idle-1")],
    }];
    let mut ws_a = enroll_mock_node(
        &h,
        &kp_a,
        &tok_a,
        "node-a",
        vec!["linux".into()],
        inv.clone(),
    )
    .await;
    let mut ws_b = enroll_mock_node(&h, &kp_b, &tok_b, "node-b", vec!["macos".into()], inv).await;

    // Create a private room.
    let private_ch = h
        .comms
        .create_private_room(
            "owner",
            "owner",
            &hub_repo_dir,
            PrivateRoomOpts {
                name: Some("secret-room".into()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(h.comms.is_private_room(&private_ch.id));

    let hub_repo_summary = local_snap.repos[0].clone();

    // 1. Scheduling private room onto node-a (allow_private_rooms=false) MUST fail closed!
    let err = h
        .hub
        .start_remote_session(StartRemoteSessionRequest {
            repo_summary: hub_repo_summary.clone(),
            base_ref: "trunk".into(),
            driver: "pi".into(),
            model: None,
            guest: None,
            role: AgentRole::Peer,
            admission: SessionAdmission::LocalAdmin,
            channel_id: Some(private_ch.id.clone()),
            handle: Some("worker-a".into()),
            parent_session_id: None,
            system_prompt: None,
            skills_snapshot: vec![],
            target_node: Some("node-a".into()),
            required_labels: vec![],
        })
        .await
        .unwrap_err();
    assert!(err.contains("private rooms"), "unexpected error: {err}");

    // 2. Scheduling private room onto node-b (allow_private_rooms=true) succeeds.
    let start_task = {
        let hub = Arc::clone(&h.hub);
        let ch_id = private_ch.id.clone();
        let repo_sum = hub_repo_summary.clone();
        tokio::spawn(async move {
            hub.start_remote_session(StartRemoteSessionRequest {
                repo_summary: repo_sum,
                base_ref: "trunk".into(),
                driver: "pi".into(),
                model: None,
                guest: None,
                role: AgentRole::Peer,
                admission: SessionAdmission::LocalAdmin,
                channel_id: Some(ch_id),
                handle: Some("worker-b".into()),
                parent_session_id: None,
                system_prompt: None,
                skills_snapshot: vec![],
                target_node: Some("node-b".into()),
                required_labels: vec![],
            })
            .await
        })
    };

    let Some(WsNodeHubFrame::StartSession {
        assignment_id,
        lease_epoch,
        ..
    }) = ws_recv(&mut ws_b).await
    else {
        panic!("expected StartSession on node-b");
    };
    ws_send(
        &mut ws_b,
        &WsNodeClientFrame::AssignmentAck {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            slot_id: Some(SlotId("slot-idle-1".into())),
            ok: true,
            error: None,
            missing_base: None,
        },
    )
    .await;
    let sess_b = start_task.await.unwrap().unwrap();
    assert_eq!(sess_b.node_id, Some(kp_b.node_id()));

    // 3. Compromised node-a sending ControlCallRequest for node-b's assignment -> REJECTED!
    ws_send(
        &mut ws_a,
        &WsNodeClientFrame::ControlCallRequest {
            call_id: "spoof-1".into(),
            assignment_id: assignment_id.clone(),
            lease_epoch,
            disabled_namespaces: vec![],
            tool: "cant_room".into(),
            arguments: serde_json::json!({ "action": "list" }),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id, ok: false, ..
    }) = ws_recv(&mut ws_a).await
    else {
        panic!("cross-node ControlCallRequest must be rejected");
    };
    assert_eq!(call_id, "spoof-1");

    // 4. Stale lease_epoch on node-b -> REJECTED!
    ws_send(
        &mut ws_b,
        &WsNodeClientFrame::ControlCallRequest {
            call_id: "stale-epoch".into(),
            assignment_id: assignment_id.clone(),
            lease_epoch: lease_epoch + 1,
            disabled_namespaces: vec![],
            tool: "cant_room".into(),
            arguments: serde_json::json!({ "action": "list" }),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id, ok: false, ..
    }) = ws_recv(&mut ws_b).await
    else {
        panic!("stale lease_epoch ControlCallRequest must be rejected");
    };
    assert_eq!(call_id, "stale-epoch");

    // 5. Peer ControlToolsRequest succeeds while authorized, and excludes admin/sessions/workspaces/fs tools.
    ws_send(
        &mut ws_b,
        &WsNodeClientFrame::ControlToolsRequest {
            call_id: "tools-1".into(),
            assignment_id: assignment_id.clone(),
            lease_epoch,
            disabled_namespaces: vec![],
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id,
        ok: true,
        value: Some(val),
        ..
    }) = ws_recv(&mut ws_b).await
    else {
        panic!("authorized ControlToolsRequest must succeed");
    };
    assert_eq!(call_id, "tools-1");
    let tool_names: Vec<&str> = val
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(tool_names.contains(&"cant_room"));
    assert!(!tool_names.contains(&"cant_sessions"));
    assert!(!tool_names.contains(&"cant_workspaces"));
    assert!(!tool_names
        .iter()
        .any(|n| n.contains("files") || n.contains("system")));

    // 6. Flip node-b's allow_private_rooms to false -> Hub immediately fences active private-room
    // assignment (sending RevokeAssignment) AND rejects subsequent ControlCall!
    h.hub
        .update_node_policy(kp_b.node_id(), Some(false), None, false)
        .await
        .unwrap();
    let Some(WsNodeHubFrame::RevokeAssignment {
        assignment_id: rev_aid,
        reason,
        ..
    }) = ws_recv(&mut ws_b).await
    else {
        panic!("expected immediate RevokeAssignment when allow_private_rooms flipped to false");
    };
    assert_eq!(rev_aid, assignment_id);
    assert!(reason.contains("private room"));

    ws_send(
        &mut ws_b,
        &WsNodeClientFrame::ControlCallRequest {
            call_id: "after-revoke-private".into(),
            assignment_id: assignment_id.clone(),
            lease_epoch,
            disabled_namespaces: vec![],
            tool: "cant_room".into(),
            arguments: serde_json::json!({ "action": "list" }),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id, ok: false, ..
    }) = ws_recv(&mut ws_b).await
    else {
        panic!("private-room ControlCall after policy revoke must fail closed");
    };
    assert_eq!(call_id, "after-revoke-private");
}

#[tokio::test]
async fn transfer_bulk_plane_security_checks() {
    let h = TestHubHarness::start().await;
    let node_id = cant_protocol::daemon::NodeId("node_aaaaaaaaaaaaaaaa".into());

    let (grant, upload_rx) = h
        .hub
        .transfers()
        .mint_upload(node_id.clone(), 16, DEFAULT_TRANSFER_TTL)
        .unwrap();
    let payload = b"0123456789";
    let sha = encode_hex_32(&Sha256::digest(payload).into());

    // 1. Wrong bearer token -> 401 (does NOT consume valid grant).
    let wrong_tok = URL_SAFE_NO_PAD.encode([0x11u8; 32]);
    let req = Request::builder()
        .method(Method::POST)
        .uri(&grant.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {wrong_tok}"))
        .header(header::CONTENT_LENGTH, payload.len())
        .header(HEADER_TRANSFER_SHA256, &sha)
        .body(Full::new(Bytes::from_static(payload)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 2. Oversize upload (> max_bytes = 16) -> 413.
    let (grant_big, _rx_big) = h
        .hub
        .transfers()
        .mint_upload(node_id.clone(), 16, DEFAULT_TRANSFER_TTL)
        .unwrap();
    let big = b"01234567890123456789";
    let big_sha = encode_hex_32(&Sha256::digest(big).into());
    let req_big = Request::builder()
        .method(Method::POST)
        .uri(&grant_big.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", grant_big.token))
        .header(header::CONTENT_LENGTH, big.len())
        .header(HEADER_TRANSFER_SHA256, &big_sha)
        .body(Full::new(Bytes::from_static(big)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req_big).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    // 3. SHA-256 mismatch -> 400.
    let (grant_sha, _rx_sha) = h
        .hub
        .transfers()
        .mint_upload(node_id.clone(), 64, DEFAULT_TRANSFER_TTL)
        .unwrap();
    let bad_sha = encode_hex_32(&[0x55u8; 32]);
    let req_sha = Request::builder()
        .method(Method::POST)
        .uri(&grant_sha.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", grant_sha.token))
        .header(header::CONTENT_LENGTH, payload.len())
        .header(HEADER_TRANSFER_SHA256, &bad_sha)
        .body(Full::new(Bytes::from_static(payload)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req_sha).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 4. Valid upload succeeds (200) using original grant (proving bad token didn't burn it),
    // and replay with the same token is rejected (403)!
    let req_ok = Request::builder()
        .method(Method::POST)
        .uri(&grant.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", grant.token))
        .header(header::CONTENT_LENGTH, payload.len())
        .header(HEADER_TRANSFER_SHA256, &sha)
        .body(Full::new(Bytes::from_static(payload)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req_ok).await;
    assert_eq!(status, StatusCode::OK);
    let uploaded = upload_rx.await.unwrap();
    assert_eq!(uploaded.byte_len, payload.len() as u64);

    let req_replay = Request::builder()
        .method(Method::POST)
        .uri(&grant.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", grant.token))
        .header(header::CONTENT_LENGTH, payload.len())
        .header(HEADER_TRANSFER_SHA256, &sha)
        .body(Full::new(Bytes::from_static(payload)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req_replay).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 5. Expired grant fails (403).
    let (grant_exp, _rx_exp) = h
        .hub
        .transfers()
        .mint_upload(node_id, 64, Duration::from_millis(0))
        .unwrap();
    let req_exp = Request::builder()
        .method(Method::POST)
        .uri(&grant_exp.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", grant_exp.token))
        .header(header::CONTENT_LENGTH, payload.len())
        .header(HEADER_TRANSFER_SHA256, &sha)
        .body(Full::new(Bytes::from_static(payload)))
        .unwrap();
    let (status, _, _) = https_request(h.addr, h.tls_fp, req_exp).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn remote_diff_read_file_reverse_delta_and_quarantined_land_e2e() {
    let h = TestHubHarness::start().await;

    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("spindle");
    let node_repo = tmp.path().join("node-spindle");
    let initial_rev = init_git_repo(&hub_repo);
    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            node_repo.to_str().unwrap(),
        ],
    );

    // Hub creates an UNPUSHED local commit on `trunk` (node does NOT have it!).
    fs::write(hub_repo.join("hub_unpushed.txt"), "from hub\n").unwrap();
    git_sync(&hub_repo, &["add", "hub_unpushed.txt"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "unpushed hub commit"]);
    let hub_head = Revision(git_sync(&hub_repo, &["rev-parse", "HEAD"]));

    let hub_git = resolve_repo_git_dir(&hub_repo, Vcs::Git).unwrap();
    let hub_root = root_commit_oids(&hub_git)
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let repo_key = RepoKey::parse("spindle").unwrap();

    let (join_str, _) = h
        .hub
        .create_enrollment_token(Some("mac-build".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let kp = HybridKeypair::generate().unwrap();
    let mut ws = enroll_mock_node(
        &h,
        &kp,
        &join_str,
        "mac-build",
        vec!["macos".into()],
        vec![NodeRepoInventory {
            repo_key: repo_key.clone(),
            vcs: Vcs::Git,
            root_commits: vec![hub_root.clone()],
            base_ref: Some("trunk".into()),
            slot_limit: 0,
            slots: vec![idle_slot("remote-slot-1")],
        }],
    )
    .await;

    let hub_repo_summary = RepoSummary {
        id: RepoId("r-spindle".into()),
        repo_key: Some(repo_key.clone()),
        root_commit: Some(hub_root.clone()),
        repo: hub_repo.clone(),
        vcs: Vcs::Git,
        limit: 4,
        base_ref: Some("trunk".into()),
        sccache: None,
        overlay: vec![],
        overlay_entries: vec![],
        run_cmd: None,
        slots: vec![],
    };

    // 1. Hub starts remote session -> node replies missing_base -> Hub generates reverse delta bundle!
    let start_task = {
        let hub = Arc::clone(&h.hub);
        let rs = hub_repo_summary.clone();
        tokio::spawn(async move {
            hub.start_remote_session(StartRemoteSessionRequest {
                repo_summary: rs,
                base_ref: "trunk".into(),
                driver: "pi".into(),
                model: None,
                guest: None,
                role: AgentRole::Peer,
                admission: SessionAdmission::LocalAdmin,
                channel_id: None,
                handle: None,
                parent_session_id: None,
                system_prompt: None,
                skills_snapshot: vec![],
                target_node: Some("mac-build".into()),
                required_labels: vec!["macos".into()],
            })
            .await
        })
    };

    let Some(WsNodeHubFrame::StartSession {
        assignment_id,
        lease_epoch,
        base_rev,
        reverse_bundle_transfer: None,
        ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("expected initial StartSession without reverse bundle");
    };
    assert_eq!(base_rev, hub_head);

    // Node reports missing_base with its known tip `initial_rev`.
    ws_send(
        &mut ws,
        &WsNodeClientFrame::AssignmentAck {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            slot_id: None,
            ok: false,
            error: Some("missing base_rev".into()),
            missing_base: Some(vec![initial_rev.clone()]),
        },
    )
    .await;

    // Hub retries StartSession WITH reverse_bundle_transfer GET grant!
    let Some(WsNodeHubFrame::StartSession {
        reverse_bundle_transfer: Some(rev_grant),
        ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("expected retry StartSession with reverse_bundle_transfer");
    };

    // Node downloads reverse bundle over PQ-TLS HTTPS GET /v2/node/transfers/<id>.
    let dl_req = Request::builder()
        .method(Method::GET)
        .uri(&rev_grant.url_path)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {}", rev_grant.token))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let (status, dl_hdrs, dl_bytes) = https_request(h.addr, h.tls_fp, dl_req).await;
    assert_eq!(status, StatusCode::OK);
    let dl_sha_hex = dl_hdrs
        .get(HEADER_TRANSFER_SHA256)
        .unwrap()
        .to_str()
        .unwrap();
    let dl_sha = crate::node::crypto::decode_hex_32(dl_sha_hex).unwrap();
    let rev_bundle_path = tmp.path().join("downloaded-reverse.bundle");
    fs::write(&rev_bundle_path, &dl_bytes).unwrap();

    // Node imports reverse bundle into isolated refs/cant/bases/<hub_head> without touching node trunk.
    let isolated_ref = verify_and_import_reverse_bundle(
        &node_repo,
        Vcs::Git,
        &rev_bundle_path,
        &dl_sha,
        &hub_head,
        DEFAULT_MAX_BUNDLE_BYTES,
    )
    .await
    .unwrap();
    assert_eq!(git_sync(&node_repo, &["rev-parse", "trunk"]), initial_rev.0);
    assert_eq!(
        git_sync(&node_repo, &["rev-parse", &isolated_ref]),
        hub_head.0
    );

    // Node acks session start!
    ws_send(
        &mut ws,
        &WsNodeClientFrame::AssignmentAck {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            slot_id: Some(SlotId("remote-slot-1".into())),
            ok: true,
            error: None,
            missing_base: None,
        },
    )
    .await;
    let sess = start_task.await.unwrap().unwrap();
    assert_eq!(sess.status, SessionStatus::Idle);

    // 2. Node checks out detached at hub_head and commits remote work.
    git_sync(&node_repo, &["checkout", "-q", "--detach", &hub_head.0]);
    fs::write(node_repo.join("mac_build.txt"), "built on mac\nline2\n").unwrap();
    git_sync(&node_repo, &["add", "mac_build.txt"]);
    git_sync(&node_repo, &["commit", "-q", "-m", "remote mac build"]);
    let node_head = Revision(git_sync(&node_repo, &["rev-parse", "HEAD"]));

    let ready_slot = SlotSummary {
        id: SlotId("remote-slot-1".into()),
        path: PathBuf::from("/workspace/demo/remote-slot"),
        version: SlotVersion(2),
        state: SlotState::ReadyToLand {
            last_owner: LeaseOwner::Session {
                session_id: sess.id.clone(),
                handle: None,
                channel_id: None,
            },
            task: "mac build".into(),
            base_ref: "trunk".into(),
            head_rev: node_head.clone(),
            commit_count: 1,
        },
        base_rev: Some(hub_head.clone()),
        head_rev: Some(node_head.clone()),
        head_subject: Some("remote mac build".into()),
        head_label: None,
        ahead: Some(1),
        observed_at_ms: Some(2_000),
        busy: false,
        sccache: SccacheStatus::Off,
        node_id: Some(kp.node_id()),
        node_name: Some("mac-build".into()),
        node_labels: vec!["macos".into()],
        node_status: Some(NodeHealth::Online),
    };

    // 3. Test remote_slot_diff and remote_slot_read_file over WS RPC.
    let node_id = kp.node_id();
    let diff_fut = h.hub.remote_slot_diff(&node_id, &ready_slot, Some(4096));
    let (diff_res, _) = tokio::join!(diff_fut, async {
        let Some(WsNodeHubFrame::SlotDiff { req_id, .. }) = ws_recv(&mut ws).await else {
            panic!("expected SlotDiff");
        };
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: Some(serde_json::json!({
                    "slotId": "remote-slot-1",
                    "baseRef": "trunk",
                    "baseRev": hub_head.0,
                    "headRev": node_head.0,
                    "stat": "mac_build.txt | 2 ++",
                    "diff": "+built on mac\n",
                    "truncated": false
                })),
                error: None,
            },
        )
        .await;
    });
    match diff_res.unwrap() {
        PoolReply::Diff { diff, .. } => assert!(diff.contains("built on mac")),
        other => panic!("unexpected diff reply: {other:?}"),
    }

    let read_fut = h.hub.remote_slot_read_file(
        &node_id,
        SlotId("remote-slot-1".into()),
        "mac_build.txt".into(),
        Some(1),
        Some(2),
    );
    let (read_res, _) = tokio::join!(read_fut, async {
        let Some(WsNodeHubFrame::SlotReadFile {
            req_id, rel_path, ..
        }) = ws_recv(&mut ws).await
        else {
            panic!("expected SlotReadFile");
        };
        assert_eq!(rel_path, "mac_build.txt");
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: Some(serde_json::json!({
                    "content": "built on mac\nline2",
                    "truncated": false,
                    "totalLines": 2
                })),
                error: None,
            },
        )
        .await;
    });
    match read_res.unwrap() {
        PoolReply::FileContent {
            content,
            total_lines,
            ..
        } => {
            assert_eq!(content, "built on mac\nline2");
            assert_eq!(total_lines, 2);
        }
        other => panic!("unexpected file reply: {other:?}"),
    }

    // 4. Hostile landing bundle (extra tag ref!) -> Hub quarantine REJECTS it, Hub trunk untouched!
    let hostile_bundle_path = tmp.path().join("hostile-tag.bundle");
    git_sync(&node_repo, &["tag", "sneaky", "HEAD"]);
    git_sync(
        &node_repo,
        &[
            "bundle",
            "create",
            hostile_bundle_path.to_str().unwrap(),
            "HEAD",
            "refs/tags/sneaky",
            &format!("^{}", hub_head.0),
        ],
    );
    let hostile_bytes = fs::read(&hostile_bundle_path).unwrap();
    let hostile_sha = encode_hex_32(&Sha256::digest(&hostile_bytes).into());

    let bad_land_fut = h
        .hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, SlotVersion(2), None);
    let (bad_land_res, _) = tokio::join!(bad_land_fut, async {
        let Some(WsNodeHubFrame::SlotCreateBundle {
            req_id, transfer, ..
        }) = ws_recv(&mut ws).await
        else {
            panic!("expected SlotCreateBundle");
        };
        let req = Request::builder()
            .method(Method::POST)
            .uri(&transfer.url_path)
            .header(header::HOST, "localhost")
            .header(header::AUTHORIZATION, format!("Bearer {}", transfer.token))
            .header(header::CONTENT_LENGTH, hostile_bytes.len())
            .header(HEADER_TRANSFER_SHA256, &hostile_sha)
            .body(Full::new(Bytes::from(hostile_bytes.clone())))
            .unwrap();
        let (st, _, _) = https_request(h.addr, h.tls_fp, req).await;
        assert_eq!(st, StatusCode::OK);
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: None,
                error: None,
            },
        )
        .await;
    });
    assert_eq!(bad_land_res.unwrap_err().code, PoolError::Unsafe);
    assert_eq!(git_sync(&hub_repo, &["rev-parse", "trunk"]), hub_head.0);

    // 5. Valid landing bundle -> quarantine verifies & Hub's `trunk` cleanly advances to `node_head`!
    let valid_bundle_path = tmp.path().join("valid-land.bundle");
    let land_art = create_landing_bundle(
        &node_repo,
        Vcs::Git,
        &hub_head,
        &node_head,
        &valid_bundle_path,
        DEFAULT_MAX_BUNDLE_BYTES,
    )
    .await
    .unwrap();
    let valid_bytes = fs::read(&land_art.path).unwrap();
    let valid_sha = encode_hex_32(&land_art.sha256);

    let ok_land_fut = h
        .hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, SlotVersion(2), None);
    let (ok_land_res, _) = tokio::join!(ok_land_fut, async {
        let Some(WsNodeHubFrame::SlotCreateBundle {
            req_id, transfer, ..
        }) = ws_recv(&mut ws).await
        else {
            panic!("expected SlotCreateBundle");
        };
        let req = Request::builder()
            .method(Method::POST)
            .uri(&transfer.url_path)
            .header(header::HOST, "localhost")
            .header(header::AUTHORIZATION, format!("Bearer {}", transfer.token))
            .header(header::CONTENT_LENGTH, valid_bytes.len())
            .header(HEADER_TRANSFER_SHA256, &valid_sha)
            .body(Full::new(Bytes::from(valid_bytes.clone())))
            .unwrap();
        let (st, _, _) = https_request(h.addr, h.tls_fp, req).await;
        assert_eq!(st, StatusCode::OK);
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: None,
                error: None,
            },
        )
        .await;
    });
    assert!(matches!(ok_land_res.unwrap(), PoolReply::Updated { .. }));
    assert_eq!(git_sync(&hub_repo, &["rev-parse", "trunk"]), node_head.0);
    assert_eq!(
        fs::read_to_string(hub_repo.join("mac_build.txt")).unwrap(),
        "built on mac\nline2\n"
    );
}

#[tokio::test]
async fn disconnect_reconnect_event_seq_dedup_and_lease_fencing() {
    let h = TestHubHarness::start().await;

    let tmp_repos = tempfile::tempdir().unwrap();
    let hub_repo = tmp_repos.path().join("spindle");
    let hub_root = init_git_repo(&hub_repo);
    let repo_key = RepoKey::parse("spindle").unwrap();

    let public_ch = h
        .comms
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("dev".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let (join_str, _) = h
        .hub
        .create_enrollment_token(Some("mac-dev".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let kp = HybridKeypair::generate().unwrap();
    let inv = vec![NodeRepoInventory {
        repo_key: repo_key.clone(),
        vcs: Vcs::Git,
        root_commits: vec![hub_root.clone()],
        base_ref: Some("trunk".into()),
        slot_limit: 0,
        slots: vec![idle_slot("slot-1")],
    }];
    let mut ws = enroll_mock_node(
        &h,
        &kp,
        &join_str,
        "mac-dev",
        vec!["macos".into()],
        inv.clone(),
    )
    .await;

    let hub_repo_summary = RepoSummary {
        id: RepoId("r-spindle".into()),
        repo_key: Some(repo_key.clone()),
        root_commit: Some(hub_root.clone()),
        repo: hub_repo.clone(),
        vcs: Vcs::Git,
        limit: 4,
        base_ref: Some("trunk".into()),
        sccache: None,
        overlay: vec![],
        overlay_entries: vec![],
        run_cmd: None,
        slots: vec![],
    };

    let start_task = {
        let hub = Arc::clone(&h.hub);
        let ch_id = public_ch.id.clone();
        let rs = hub_repo_summary.clone();
        tokio::spawn(async move {
            hub.start_remote_session(StartRemoteSessionRequest {
                repo_summary: rs,
                base_ref: "trunk".into(),
                driver: "pi".into(),
                model: Some("test-model".into()),
                guest: None,
                role: AgentRole::Peer,
                admission: SessionAdmission::LocalAdmin,
                channel_id: Some(ch_id),
                handle: Some("mac-peer".into()),
                parent_session_id: None,
                system_prompt: None,
                skills_snapshot: vec![],
                target_node: Some("mac-dev".into()),
                required_labels: vec![],
            })
            .await
        })
    };

    let Some(WsNodeHubFrame::StartSession {
        assignment_id,
        lease_epoch,
        session_id,
        ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("expected StartSession");
    };
    ws_send(
        &mut ws,
        &WsNodeClientFrame::AssignmentAck {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            slot_id: Some(SlotId("slot-1".into())),
            ok: true,
            error: None,
            missing_base: None,
        },
    )
    .await;
    let _sess = start_task.await.unwrap().unwrap();

    // Send usage + TurnComplete (event_seq 1 & 2).
    ws_send(
        &mut ws,
        &WsNodeClientFrame::SessionEvent {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            event_seq: 1,
            turn_seq: 1,
            event: RemoteSessionEvent::TurnTokenUsage {
                input_tokens: 120,
                output_tokens: 45,
                cache_read_tokens: 10,
                cache_write_tokens: 0,
            },
        },
    )
    .await;
    ws_send(
        &mut ws,
        &WsNodeClientFrame::SessionEvent {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            event_seq: 2,
            turn_seq: 1,
            event: RemoteSessionEvent::TurnComplete {
                text: "hello once".into(),
            },
        },
    )
    .await;

    // Wait briefly for Hub to process WS frames.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (_, msgs1) = h
        .comms
        .read_channel(Some("owner"), &public_ch.id, false, 20)
        .unwrap();
    assert_eq!(
        msgs1.iter().filter(|m| m.body == "hello once").count(),
        1,
        "expected exactly one channel message"
    );

    // Verify usage JSONL row was recorded once.
    let usage_dir = h.data_dir.join("session-usage");
    let usage_files: Vec<_> = fs::read_dir(&usage_dir)
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    assert_eq!(usage_files.len(), 1);
    let usage_lines_before = fs::read_to_string(usage_files[0].path())
        .unwrap()
        .lines()
        .count();
    assert_eq!(usage_lines_before, 1);

    // Seamless connection replacement (reconnect BEFORE old conn disconnects) reconciles
    // the active assignment with Keep and revokes unknown assignments.
    let (mut ws2, reconcile) = reconnect_mock_node(
        &h,
        &kp.node_id(),
        &kp,
        vec![
            NodeActiveAssignment {
                assignment_id: assignment_id.clone(),
                lease_epoch,
                session_id: session_id.clone(),
                slot_id: SlotId("slot-1".into()),
                last_event_seq: 2,
            },
            NodeActiveAssignment {
                assignment_id: "asgn_bogus".into(),
                lease_epoch: 1,
                session_id: "sess_bogus".into(),
                slot_id: SlotId("slot-99".into()),
                last_event_seq: 0,
            },
        ],
        inv.clone(),
    )
    .await
    .unwrap();
    drop(ws);
    assert!(reconcile.contains(&ReconcileAction::Keep {
        assignment_id: assignment_id.clone(),
        lease_epoch,
        last_acked_event_seq: 2,
    }));
    assert!(reconcile.iter().any(|r| matches!(
        r,
        ReconcileAction::Revoke {
            assignment_id,
            ..
        } if assignment_id == "asgn_bogus"
    )));

    // Replaying event_seq = 2 MUST be deduplicated (still 1 message, 1 usage line).
    ws_send(
        &mut ws2,
        &WsNodeClientFrame::SessionEvent {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            event_seq: 2,
            turn_seq: 1,
            event: RemoteSessionEvent::TurnComplete {
                text: "hello once".into(),
            },
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (_, msgs2) = h
        .comms
        .read_channel(Some("owner"), &public_ch.id, false, 20)
        .unwrap();
    assert_eq!(
        msgs2.iter().filter(|m| m.body == "hello once").count(),
        1,
        "duplicate event_seq must not duplicate chat messages"
    );
    let usage_lines_after = fs::read_to_string(usage_files[0].path())
        .unwrap()
        .lines()
        .count();
    assert_eq!(usage_lines_after, 1);

    // Stop/fence session -> late SessionEvent at old lease_epoch is dropped!
    h.sessions.stop_session(&session_id).unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    ws_send(
        &mut ws2,
        &WsNodeClientFrame::SessionEvent {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            event_seq: 3,
            turn_seq: 2,
            event: RemoteSessionEvent::TurnComplete {
                text: "late fenced reply".into(),
            },
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let (_, msgs3) = h
        .comms
        .read_channel(Some("owner"), &public_ch.id, false, 20)
        .unwrap();
    assert!(
        !msgs3.iter().any(|m| m.body == "late fenced reply"),
        "fenced lease_epoch frames must be dropped"
    );
    // Full disconnect -> Interrupted assignment must NOT receive Keep on subsequent reconnect!
    drop(ws2);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (_ws3, reconcile_after_drop) = reconnect_mock_node(
        &h,
        &kp.node_id(),
        &kp,
        vec![NodeActiveAssignment {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            session_id: session_id.clone(),
            slot_id: SlotId("slot-1".into()),
            last_event_seq: 3,
        }],
        inv,
    )
    .await
    .unwrap();
    assert!(reconcile_after_drop.iter().any(|r| matches!(
        r,
        ReconcileAction::Revoke {
            assignment_id: aid,
            ..
        } if aid == &assignment_id
    )));
}

#[tokio::test]
async fn grouped_cant_channels_private_room_block_and_hub_disabled_namespaces() {
    // Configure Hub with `skills` namespace disabled — remote nodes must never bypass it.
    let h = TestHubHarness::start_with_disabled(vec!["skills".into()]).await;

    let tmp_repos = tempfile::tempdir().unwrap();
    let hub_repo = tmp_repos.path().join("spindle");
    let hub_root = init_git_repo(&hub_repo);
    let repo_key = RepoKey::parse("spindle").unwrap();

    let public_ch = h
        .comms
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("pub-room".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;
    let _private_ch = h
        .comms
        .create_private_room(
            "owner",
            "owner",
            &hub_repo,
            PrivateRoomOpts {
                name: Some("top-secret".into()),
                ..Default::default()
            },
        )
        .unwrap();

    let (join_str, _) = h
        .hub
        .create_enrollment_token(
            Some("node-restricted".into()),
            Some(300),
            vec![repo_key.clone()],
            false,
        )
        .await
        .unwrap();
    let kp = HybridKeypair::generate().unwrap();
    let inv = vec![NodeRepoInventory {
        repo_key: repo_key.clone(),
        vcs: Vcs::Git,
        root_commits: vec![hub_root.clone()],
        base_ref: Some("trunk".into()),
        slot_limit: 0,
        slots: vec![idle_slot("slot-pub-1")],
    }];
    let mut ws = enroll_mock_node(
        &h,
        &kp,
        &join_str,
        "node-restricted",
        vec!["linux".into()],
        inv,
    )
    .await;

    // Verify NodeSummary.allowed_repos is populated from NodeRecord.
    let listed = h.hub.list_nodes().await.unwrap();
    assert_eq!(listed[0].allowed_repos, vec![repo_key.clone()]);

    let hub_repo_summary = RepoSummary {
        id: RepoId("r-spindle".into()),
        repo_key: Some(repo_key.clone()),
        root_commit: Some(hub_root.clone()),
        repo: hub_repo.clone(),
        vcs: Vcs::Git,
        limit: 1,
        base_ref: Some("trunk".into()),
        sccache: None,
        overlay: vec![],
        overlay_entries: vec![],
        run_cmd: None,
        slots: vec![],
    };
    let start_task = {
        let hub = Arc::clone(&h.hub);
        let ch_id = public_ch.id.clone();
        tokio::spawn(async move {
            hub.start_remote_session(StartRemoteSessionRequest {
                repo_summary: hub_repo_summary,
                base_ref: "trunk".into(),
                driver: "pi".into(),
                model: None,
                guest: None,
                role: AgentRole::Peer,
                admission: SessionAdmission::LocalAdmin,
                channel_id: Some(ch_id),
                handle: Some("worker-pub".into()),
                parent_session_id: None,
                system_prompt: None,
                skills_snapshot: vec![],
                target_node: Some("node-restricted".into()),
                required_labels: vec![],
            })
            .await
        })
    };
    let Some(WsNodeHubFrame::StartSession {
        assignment_id,
        lease_epoch,
        ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("expected StartSession");
    };
    ws_send(
        &mut ws,
        &WsNodeClientFrame::AssignmentAck {
            assignment_id: assignment_id.clone(),
            lease_epoch,
            slot_id: Some(SlotId("slot-pub-1".into())),
            ok: true,
            error: None,
            missing_base: None,
        },
    )
    .await;
    let _sess = start_task.await.unwrap().unwrap();

    // 1. Hub-authoritative disabled_namespaces: node sends `disabled_namespaces: []` -> `cant_skills`
    //    MUST still be excluded from ControlToolsRequest AND rejected on ControlCallRequest!
    ws_send(
        &mut ws,
        &WsNodeClientFrame::ControlToolsRequest {
            call_id: "tools-disabled-check".into(),
            assignment_id: assignment_id.clone(),
            lease_epoch,
            disabled_namespaces: vec![],
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id,
        ok: true,
        value: Some(tools_val),
        ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("expected ControlToolsResponse");
    };
    assert_eq!(call_id, "tools-disabled-check");
    assert!(
        !tools_val
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"].as_str() == Some("cant_skills")),
        "Hub-disabled namespace 'skills' must be stripped even when client sends disabled_namespaces=[]"
    );

    ws_send(
        &mut ws,
        &WsNodeClientFrame::ControlCallRequest {
            call_id: "call-disabled-skills".into(),
            assignment_id: assignment_id.clone(),
            lease_epoch,
            disabled_namespaces: vec![],
            tool: "cant_skills".into(),
            arguments: serde_json::json!({ "action": "list" }),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id, ok: false, ..
    }) = ws_recv(&mut ws).await
    else {
        panic!("Hub-disabled namespace call must be rejected");
    };
    assert_eq!(call_id, "call-disabled-skills");

    // 2. Grouped `cant_channels` private-room / DM blocks (both visibility=private, to=DM, and #name ref!).
    for (cid, args) in [
        (
            "priv-open",
            serde_json::json!({ "action": "open", "name": "sneaky", "visibility": "private" }),
        ),
        (
            "dm-open",
            serde_json::json!({ "action": "open", "to": "owner" }),
        ),
        (
            "priv-update",
            serde_json::json!({ "action": "update", "channel": "#pub-room", "visibility": "private" }),
        ),
        (
            "priv-by-name",
            serde_json::json!({ "action": "read", "channel": "#top-secret" }),
        ),
    ] {
        ws_send(
            &mut ws,
            &WsNodeClientFrame::ControlCallRequest {
                call_id: cid.into(),
                assignment_id: assignment_id.clone(),
                lease_epoch,
                disabled_namespaces: vec![],
                tool: "cant_channels".into(),
                arguments: args,
            },
        )
        .await;
        let Some(WsNodeHubFrame::ControlResponse {
            call_id,
            ok: false,
            error: Some(err_msg),
            ..
        }) = ws_recv(&mut ws).await
        else {
            panic!("expected private-room rejection for {cid}");
        };
        assert_eq!(call_id, cid);
        assert!(
            err_msg.contains("private rooms"),
            "expected private-room error for {cid}, got: {err_msg}"
        );
    }
}

#[tokio::test]
async fn cross_node_slot_id_collision_rejected_and_reset_refresh_restamp_metadata() {
    let h = TestHubHarness::start().await;

    let tmp_repos = tempfile::tempdir().unwrap();
    let hub_repo = tmp_repos.path().join("spindle");
    let hub_root = init_git_repo(&hub_repo);
    let repo_key = RepoKey::parse("spindle").unwrap();

    // 1. merge_pool_snapshot MUST reject remote SlotIds colliding with local Hub slots OR another node's slots.
    let local_snap = PoolSnapshot {
        epoch: "ep-1".into(),
        rev: 1,
        repos: vec![RepoSummary {
            id: RepoId("r-spindle".into()),
            repo_key: Some(repo_key.clone()),
            root_commit: Some(hub_root.clone()),
            repo: hub_repo.clone(),
            vcs: Vcs::Git,
            limit: 1,
            base_ref: Some("trunk".into()),
            sccache: None,
            overlay: vec![],
            overlay_entries: vec![],
            run_cmd: None,
            slots: vec![idle_slot("local-slot-1")],
        }],
        unavailable_repos: vec![],
        nodes: vec![],
    };
    let overlay = RemotePoolOverlay {
        nodes: vec![],
        node_repos: vec![
            RemoteNodeInventoryView {
                node_id: cant_protocol::daemon::NodeId("node_1111111111111111".into()),
                node_name: "node-a".into(),
                status: NodeHealth::Online,
                labels: vec!["linux".into()],
                allowed_repos: vec![],
                repos: vec![NodeRepoInventory {
                    repo_key: repo_key.clone(),
                    vcs: Vcs::Git,
                    root_commits: vec![hub_root.clone()],
                    base_ref: Some("trunk".into()),
                    slot_limit: 0,
                    slots: vec![idle_slot("local-slot-1"), idle_slot("shared-slot")],
                }],
            },
            RemoteNodeInventoryView {
                node_id: cant_protocol::daemon::NodeId("node_2222222222222222".into()),
                node_name: "node-b".into(),
                status: NodeHealth::Online,
                labels: vec!["macos".into()],
                allowed_repos: vec![],
                repos: vec![NodeRepoInventory {
                    repo_key: repo_key.clone(),
                    vcs: Vcs::Git,
                    root_commits: vec![hub_root.clone()],
                    base_ref: Some("trunk".into()),
                    slot_limit: 0,
                    slots: vec![idle_slot("shared-slot"), idle_slot("node-b-only")],
                }],
            },
        ],
    };
    let merged = merge_pool_snapshot(local_snap, &overlay);
    let slots = &merged.repos[0].slots;
    assert_eq!(
        slots.len(),
        3,
        "colliding local & cross-node slots must be dropped"
    );
    assert_eq!(slots[0].id.0, "local-slot-1");
    assert_eq!(slots[0].node_id, None, "local slot must not be shadowed");
    assert_eq!(slots[1].id.0, "shared-slot");
    assert_eq!(slots[1].node_name.as_deref(), Some("node-a"));
    assert_eq!(slots[2].id.0, "node-b-only");
    assert_eq!(slots[2].node_name.as_deref(), Some("node-b"));

    // 2. remote_slot_refresh & remote_slot_reset unconditionally re-stamp Hub-authoritative metadata.
    let (join_str, _) = h
        .hub
        .create_enrollment_token(Some("honest-name".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let kp = HybridKeypair::generate().unwrap();
    let node_id = kp.node_id();
    let mut ws = enroll_mock_node(
        &h,
        &kp,
        &join_str,
        "honest-name",
        vec!["arm64".into()],
        vec![],
    )
    .await;

    let mut spoofed_slot = idle_slot("slot-1");
    spoofed_slot.node_id = Some(cant_protocol::daemon::NodeId(
        "node_ffffffffffffffff".into(),
    ));
    spoofed_slot.node_name = Some("spoofed-victim".into());
    spoofed_slot.node_labels = vec!["evil".into()];
    spoofed_slot.node_status = Some(NodeHealth::Revoked);

    let refresh_fut = h.hub.remote_slot_refresh(&node_id, SlotId("slot-1".into()));
    let (refresh_res, _) = tokio::join!(refresh_fut, async {
        let Some(WsNodeHubFrame::SlotRefresh { req_id, .. }) = ws_recv(&mut ws).await else {
            panic!("expected SlotRefresh");
        };
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: Some(serde_json::to_value(&spoofed_slot).unwrap()),
                error: None,
            },
        )
        .await;
    });
    match refresh_res.unwrap() {
        PoolReply::Updated { slot } => {
            assert_eq!(slot.node_id, Some(node_id.clone()));
            assert_eq!(slot.node_name.as_deref(), Some("honest-name"));
            assert_eq!(slot.node_labels, vec!["arm64".to_string()]);
            assert_eq!(slot.node_status, Some(NodeHealth::Online));
        }
        other => panic!("unexpected reply: {other:?}"),
    }

    let reset_fut =
        h.hub
            .remote_slot_reset(&node_id, SlotId("slot-1".into()), SlotVersion(1), true);
    let (reset_res, _) = tokio::join!(reset_fut, async {
        let Some(WsNodeHubFrame::SlotReset { req_id, .. }) = ws_recv(&mut ws).await else {
            panic!("expected SlotReset");
        };
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: Some(serde_json::to_value(&spoofed_slot).unwrap()),
                error: None,
            },
        )
        .await;
    });
    match reset_res.unwrap() {
        PoolReply::Updated { slot } => {
            assert_eq!(slot.node_id, Some(node_id));
            assert_eq!(slot.node_name.as_deref(), Some("honest-name"));
            assert_eq!(slot.node_labels, vec!["arm64".to_string()]);
            assert_eq!(slot.node_status, Some(NodeHealth::Online));
        }
        other => panic!("unexpected reply: {other:?}"),
    }
}

#[tokio::test]
async fn non_colocated_jj_remote_land_cas_and_ref_cleanup() {
    let h = TestHubHarness::start().await;

    let tmp_repos = tempfile::tempdir().unwrap();
    let jj_home = tmp_repos.path().join("jj-home");
    fs::create_dir_all(&jj_home).unwrap();
    let jj_sync = |dir: &Path, args: &[&str]| -> String {
        let out = StdCommand::new("jj")
            .current_dir(dir)
            .env("JJ_CONFIG", "/dev/null")
            .env("HOME", &jj_home)
            .env("XDG_CONFIG_HOME", jj_home.join("config"))
            .env("JJ_USER", "Cant Test")
            .env("JJ_EMAIL", "test@example.com")
            .args(["--no-pager", "--color=never"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "jj {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    // Create a pure NON-colocated jj repo (`jj git init --no-colocate`) with bookmark `trunk`.
    let hub_jj = tmp_repos.path().join("hub-jj");
    fs::create_dir_all(&hub_jj).unwrap();
    jj_sync(&hub_jj, &["git", "init", "--no-colocate"]);
    fs::write(hub_jj.join("README.md"), "base\n").unwrap();
    jj_sync(&hub_jj, &["commit", "-m", "initial"]);
    jj_sync(&hub_jj, &["bookmark", "create", "trunk", "-r", "@-"]);
    // Do NOT run `jj git export` — verify `resolve_hub_ref_rev` resolves directly via `jj`!
    let base_rev = crate::node::hub::resolve_hub_ref_rev(&hub_jj, Vcs::Jj, "trunk")
        .await
        .expect("resolve_hub_ref_rev must resolve non-exported jj bookmark");
    let hub_git_dir = resolve_repo_git_dir(&hub_jj, Vcs::Jj).unwrap();
    let hub_roots = root_commit_oids(&hub_git_dir).await.unwrap();
    assert!(!hub_roots.is_empty());

    // Create a worker Git clone from Hub's internal jj git backing store & commit atop `base_rev`.
    let node_repo = tmp_repos.path().join("node-git");
    git_sync(
        tmp_repos.path(),
        &[
            "clone",
            "-q",
            hub_git_dir.to_str().unwrap(),
            node_repo.to_str().unwrap(),
        ],
    );
    git_sync(&node_repo, &["checkout", "-q", "-B", "trunk", &base_rev.0]);
    fs::write(node_repo.join("jj_remote.txt"), "from remote node\n").unwrap();
    git_sync(&node_repo, &["add", "jj_remote.txt"]);
    git_sync(&node_repo, &["commit", "-q", "-m", "remote jj change"]);
    let node_head = Revision(git_sync(&node_repo, &["rev-parse", "HEAD"]));

    let repo_key = RepoKey::parse("spindle-jj").unwrap();
    let (join_str, _) = h
        .hub
        .create_enrollment_token(Some("jj-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let kp = HybridKeypair::generate().unwrap();
    let node_id = kp.node_id();
    let mut ws = enroll_mock_node(&h, &kp, &join_str, "jj-worker", vec![], vec![]).await;

    let hub_repo_summary = RepoSummary {
        id: RepoId("r-jj".into()),
        repo_key: Some(repo_key),
        root_commit: Some(hub_roots[0].clone()),
        repo: hub_jj.clone(),
        vcs: Vcs::Jj,
        limit: 1,
        base_ref: Some("trunk".into()),
        sccache: None,
        overlay: vec![],
        overlay_entries: vec![],
        run_cmd: None,
        slots: vec![],
    };
    let ready_slot = SlotSummary {
        id: SlotId("jj-slot-1".into()),
        path: PathBuf::from("/workspace/demo/jj-slot-1"),
        version: SlotVersion(2),
        state: SlotState::ReadyToLand {
            last_owner: LeaseOwner::External {
                client: "cli".into(),
                run_id: "r1".into(),
                expires_at_ms: 99_999,
            },
            task: "land-jj".into(),
            base_ref: "trunk".into(),
            head_rev: node_head.clone(),
            commit_count: 1,
        },
        base_rev: Some(base_rev.clone()),
        head_rev: Some(node_head.clone()),
        head_subject: None,
        head_label: None,
        ahead: Some(1),
        observed_at_ms: Some(2_000),
        busy: false,
        sccache: SccacheStatus::Off,
        node_id: Some(node_id.clone()),
        node_name: Some("jj-worker".into()),
        node_labels: vec![],
        node_status: Some(NodeHealth::Online),
    };

    let bundle_tmp = tempfile::tempdir().unwrap();
    let bundle_out = bundle_tmp.path().join("jj-land.bundle");
    let art = create_landing_bundle(
        &node_repo,
        Vcs::Git,
        &base_rev,
        &node_head,
        &bundle_out,
        DEFAULT_MAX_BUNDLE_BYTES,
    )
    .await
    .unwrap();
    let bundle_bytes = fs::read(&art.path).unwrap();

    // 1. Valid non-colocated jj remote land advances bookmark via CAS and leaves ZERO `refs/cant/landing/*`.
    let land_fut = h
        .hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, SlotVersion(2), None);
    let (land_res, _) = tokio::join!(land_fut, async {
        let Some(WsNodeHubFrame::SlotCreateBundle {
            req_id, transfer, ..
        }) = ws_recv(&mut ws).await
        else {
            panic!("expected SlotCreateBundle");
        };
        let req = Request::builder()
            .method(Method::POST)
            .uri(&transfer.url_path)
            .header(header::HOST, "localhost")
            .header(header::AUTHORIZATION, format!("Bearer {}", transfer.token))
            .header(header::CONTENT_LENGTH, bundle_bytes.len())
            .header(HEADER_TRANSFER_SHA256, encode_hex_32(&art.sha256))
            .body(Full::new(Bytes::from(bundle_bytes.clone())))
            .unwrap();
        let (st, _, _) = https_request(h.addr, h.tls_fp, req).await;
        assert_eq!(st, StatusCode::OK);
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: None,
                error: None,
            },
        )
        .await;
    });
    assert!(
        land_res.is_ok(),
        "non-colocated jj remote land failed: {land_res:?}"
    );

    let after_rev = crate::node::hub::resolve_hub_ref_rev(&hub_jj, Vcs::Jj, "trunk")
        .await
        .unwrap();
    assert_eq!(after_rev, node_head);

    let leftover_refs = git_sync(
        &hub_git_dir,
        &["for-each-ref", "--format=%(refname)", "refs/cant/landing"],
    );
    assert!(
        leftover_refs.is_empty(),
        "temporary landing ref must be cleaned up before jj git export, found: {leftover_refs}"
    );

    // 2. Stale base_rev (trunk already moved to `node_head`) MUST fail with PoolError::Conflict
    //    and ALSO leave zero leftover `refs/cant/landing/*` refs!
    let stale_fut = h
        .hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, SlotVersion(2), None);
    let (stale_res, _) = tokio::join!(stale_fut, async {
        let Some(WsNodeHubFrame::SlotCreateBundle {
            req_id, transfer, ..
        }) = ws_recv(&mut ws).await
        else {
            panic!("expected SlotCreateBundle for stale land");
        };
        let req = Request::builder()
            .method(Method::POST)
            .uri(&transfer.url_path)
            .header(header::HOST, "localhost")
            .header(header::AUTHORIZATION, format!("Bearer {}", transfer.token))
            .header(header::CONTENT_LENGTH, bundle_bytes.len())
            .header(HEADER_TRANSFER_SHA256, encode_hex_32(&art.sha256))
            .body(Full::new(Bytes::from(bundle_bytes.clone())))
            .unwrap();
        let (st, _, _) = https_request(h.addr, h.tls_fp, req).await;
        assert_eq!(st, StatusCode::OK);
        ws_send(
            &mut ws,
            &WsNodeClientFrame::RpcResult {
                req_id,
                ok: true,
                value: None,
                error: None,
            },
        )
        .await;
    });
    assert_eq!(stale_res.unwrap_err().code, PoolError::Conflict);
    let leftover_after_err = git_sync(
        &hub_git_dir,
        &["for-each-ref", "--format=%(refname)", "refs/cant/landing"],
    );
    assert!(
        leftover_after_err.is_empty(),
        "temporary landing ref must be cleaned up on error too, found: {leftover_after_err}"
    );
}

#[tokio::test]
async fn hub_restart_boot_grace_rehydration_and_missing_assignment_reconciliation() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    fs::create_dir_all(&data_dir).unwrap();

    let tmp_repos = tempfile::tempdir().unwrap();
    let hub_repo = tmp_repos.path().join("spindle");
    let hub_root = init_git_repo(&hub_repo);
    let repo_key = RepoKey::parse("spindle").unwrap();

    // --- Hub Boot 1: enroll node and start 2 remote sessions ---
    let h1 = TestHubHarness::start_in_dir(
        tempfile::tempdir().unwrap(),
        data_dir.clone(),
        vec![],
        false,
    )
    .await;
    let public_ch = h1
        .comms
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("boot-grace".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let (join_str, _) = h1
        .hub
        .create_enrollment_token(Some("mac-reboot".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let kp = HybridKeypair::generate().unwrap();
    let node_id = kp.node_id();
    let inv = vec![NodeRepoInventory {
        repo_key: repo_key.clone(),
        vcs: Vcs::Git,
        root_commits: vec![hub_root.clone()],
        base_ref: Some("trunk".into()),
        slot_limit: 0,
        slots: vec![idle_slot("slot-keep"), idle_slot("slot-lost")],
    }];
    let mut ws1 = enroll_mock_node(&h1, &kp, &join_str, "mac-reboot", vec![], inv.clone()).await;

    let hub_repo_summary = RepoSummary {
        id: RepoId("r-spindle".into()),
        repo_key: Some(repo_key.clone()),
        root_commit: Some(hub_root.clone()),
        repo: hub_repo.clone(),
        vcs: Vcs::Git,
        limit: 2,
        base_ref: Some("trunk".into()),
        sccache: None,
        overlay: vec![],
        overlay_entries: vec![],
        run_cmd: None,
        slots: vec![],
    };

    let mut started = Vec::new();
    for (handle, slot_name) in [("peer-keep", "slot-keep"), ("peer-lost", "slot-lost")] {
        let start_task = {
            let hub = Arc::clone(&h1.hub);
            let ch_id = public_ch.id.clone();
            let rs = hub_repo_summary.clone();
            let handle = handle.to_owned();
            tokio::spawn(async move {
                hub.start_remote_session(StartRemoteSessionRequest {
                    repo_summary: rs,
                    base_ref: "trunk".into(),
                    driver: "pi".into(),
                    model: None,
                    guest: None,
                    role: AgentRole::Peer,
                    admission: SessionAdmission::LocalAdmin,
                    channel_id: Some(ch_id),
                    handle: Some(handle),
                    parent_session_id: None,
                    system_prompt: None,
                    skills_snapshot: vec![],
                    target_node: Some("mac-reboot".into()),
                    required_labels: vec![],
                })
                .await
            })
        };
        let Some(WsNodeHubFrame::StartSession {
            assignment_id,
            lease_epoch,
            session_id,
            ..
        }) = ws_recv(&mut ws1).await
        else {
            panic!("expected StartSession for {handle}");
        };
        ws_send(
            &mut ws1,
            &WsNodeClientFrame::AssignmentAck {
                assignment_id: assignment_id.clone(),
                lease_epoch,
                slot_id: Some(SlotId(slot_name.into())),
                ok: true,
                error: None,
                missing_base: None,
            },
        )
        .await;
        let _ = start_task.await.unwrap().unwrap();
        started.push((assignment_id, lease_epoch, session_id, slot_name.to_owned()));
    }
    let (keep_aid, keep_epoch, keep_sid, keep_slot) = started[0].clone();
    let (_lost_aid, _lost_epoch, lost_sid, _lost_slot) = started[1].clone();

    // Flush async SQLite writer and shut down Hub 1 cleanly while node is still running
    // (simulating a Hub daemon restart so active assignments persist for Boot 2's boot grace).
    tokio::time::sleep(Duration::from_millis(100)).await;
    h1.shutdown().await;
    drop(ws1);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // --- Hub Boot 2: open same data_dir with `start_boot_grace` ---
    let h2 = TestHubHarness::start_in_dir(tmp, data_dir, vec![], true).await;

    // Node reconnects within boot grace reporting ONLY `keep_aid` (simulating `lost_aid` died on worker).
    let (mut ws2, reconcile) = reconnect_mock_node(
        &h2,
        &node_id,
        &kp,
        vec![NodeActiveAssignment {
            assignment_id: keep_aid.clone(),
            lease_epoch: keep_epoch,
            session_id: keep_sid.clone(),
            slot_id: SlotId(keep_slot),
            last_event_seq: 0,
        }],
        inv,
    )
    .await
    .unwrap();
    assert!(
        reconcile.contains(&ReconcileAction::Keep {
            assignment_id: keep_aid.clone(),
            lease_epoch: keep_epoch,
            last_acked_event_seq: 0,
        }),
        "boot-grace assignment reported by reconnecting node must receive Keep: {reconcile:?}"
    );

    // `keep_sid` MUST be rehydrated and active (Idle) so ControlCall works seamlessly!
    let (all_sessions, _) = h2.sessions.list_sessions();
    let keep_sess = all_sessions.iter().find(|s| s.id == keep_sid).unwrap();
    assert_eq!(keep_sess.status, SessionStatus::Idle);
    assert_eq!(keep_sess.node_id, Some(node_id.clone()));

    // `lost_sid` (NOT reported by the reconnected node) MUST be immediately Interrupted!
    let lost_sess = all_sessions.iter().find(|s| s.id == lost_sid).unwrap();
    assert_eq!(lost_sess.status, SessionStatus::Interrupted);
    assert!(
        lost_sess
            .last_error
            .as_deref()
            .unwrap_or_default()
            .contains("missing after node reconnect"),
        "expected missing-assignment reason, got: {:?}",
        lost_sess.last_error
    );

    // Rehydrated session accepts live ControlCallRequest on Hub 2!
    ws_send(
        &mut ws2,
        &WsNodeClientFrame::ControlCallRequest {
            call_id: "boot-grace-ctrl".into(),
            assignment_id: keep_aid,
            lease_epoch: keep_epoch,
            disabled_namespaces: vec![],
            tool: "cant_room".into(),
            arguments: serde_json::json!({ "action": "list" }),
        },
    )
    .await;
    let Some(WsNodeHubFrame::ControlResponse {
        call_id, ok: true, ..
    }) = ws_recv(&mut ws2).await
    else {
        panic!("rehydrated boot-grace session must accept ControlCallRequest");
    };
    assert_eq!(call_id, "boot-grace-ctrl");
}
