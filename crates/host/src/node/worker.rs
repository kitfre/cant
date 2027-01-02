//! Outbound distributed worker runtime (`cant node join`, `cant node run`, `cant node rotate-key`).
//!
//! Security & operational invariants:
//! - Outbound-only PQ-TLS 1.3 (`X25519MLKEM768` required by default + exact `hub_tls_sha256` pin
//!   or explicit `trust_system_ca: true`) to Hub `/v2/node` and `/v2/node/transfers/*`.
//! - Mutual hybrid `Ed25519 + ML-DSA-65` authentication on every connection; Hub `Challenge` is
//!   verified before sending Node `Authenticate`.
//! - Runs a local `WorkspacePoolManager` strictly for explicitly registered repos in `node.json`.
//! - Imports reverse delta bundles into isolated `refs/cant/bases/<base_rev>` without touching
//!   local `trunk`.
//! - Exposes a strictly scoped `0600` per-assignment Unix socket (`CANT_SOCKET`) to child driver
//!   processes that proxies ONLY `ControlTools` and `ControlCall` tagged with that assignment's
//!   `(assignment_id, lease_epoch)` — never exposing Hub credentials or sibling assignments.
//! - Buffers outbound `SessionEvent`s in a bounded 4 MiB per-assignment ring buffer for lossless
//!   `ReconcileAction::Keep` replay on reconnect, and fences revoked assignments to `DirtyReason::Fenced`.

use crate::config::{PersistenceConfig, PoolSettings, SessionGuest};
use crate::node::bundle::{
    create_landing_bundle, verify_and_import_reverse_bundle, DEFAULT_MAX_BUNDLE_BYTES,
};
use crate::node::crypto::{
    decode_hex_32, encode_hex_32, hash_enrollment_secret, random_bytes_32, sign_rotation,
    transcript_enroll, transcript_hub_challenge, transcript_node_auth, transcript_rotate,
    verify_hybrid, HybridKeypair, HybridPublicKey, HybridSignature, JoinToken, AUTH_ALGORITHM,
    NONCE_LEN,
};
use crate::node::probe::probe_host_capabilities;
use crate::node::server::MAX_NODE_FRAME_BYTES;
use crate::node::tls::{build_client_config, cert_sha256, ClientTlsTrust};
use crate::node::transfers::HEADER_TRANSFER_SHA256;
use crate::node::worker_config::{
    ensure_state_dir, hub_http_origin, load_node_config, load_node_identity, node_config_path,
    node_identity_path, save_node_config, save_node_identity, validate_hub_ws_url,
    WorkerNodeConfig,
};
use crate::pool::{
    resolve_repo_git_dir, root_commit_oids, Acquire, Claimant, VcsBackend, WorkspacePoolManager,
    WriterStatus,
};
use crate::sessions::driver::{InteractiveBackend, InteractiveLaunchConfig, InteractiveSpawnEnv};
use crate::sessions::skills::SessionSkillLaunch;
use crate::store::StateStore;
use aws_lc_rs::constant_time;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use cant_protocol::daemon::{
    Backend, DaemonRequest, DaemonResponse, NodeActiveAssignment, NodeCapabilities,
    NodeRepoInventory, PermissionRequest, ReconcileAction, RemoteSessionEvent, ReplLaunchId,
    RepoKey, TransferGrant, WsNodeClientFrame, WsNodeHubFrame, PROTOCOL_V2,
};
use cant_protocol::pool::{
    LeaseId, PoolReply, PoolSnapshot, RepoId, Revision, SlotId, SlotState, SlotSummary,
    SlotVersion, Vcs,
};
use futures_util::{SinkExt, StreamExt};
use http::{header, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, Limited, StreamBody};
use hyper::body::Frame;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, UnixListener};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::CancellationToken;

/// Maximum buffered serialized event bytes per assignment for reconnect replay (4 MiB).
const MAX_ASSIGNMENT_EVENT_RING_BYTES: usize = 4 * 1024 * 1024;

/// Bounded outbound WS queue capacity on the worker node.
const WORKER_OUTBOUND_CAP: usize = 256;

/// Per-frame WS write timeout so a half-open TCP connection triggers reconnect promptly.
const WORKER_WS_WRITE_TIMEOUT: Duration = Duration::from_secs(15);

/// Timeout waiting for Hub `ControlResponse` from a proxied local `ControlTools`/`ControlCall`.
const CONTROL_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Timeout for HTTP bundle upload/download over PQ-TLS.
const TRANSFER_HTTP_TIMEOUT: Duration = Duration::from_secs(120);

/// Timeout for a local `git fetch` fallback before returning `missing_base`.
const GIT_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum Unix domain socket path length we will bind (safely below macOS's 104-byte `sun_path`).
const MAX_UNIX_SOCK_PATH_BYTES: usize = 96;

/// Non-blocking exclusive advisory file lock (`<state_dir>/.node.lock`) preventing concurrent
/// `cant node run`, `cant node rotate-key`, and `cant node join` processes from colliding on the
/// same worker state directory.
struct NodeStateLock {
    _file: fs::File,
}

impl NodeStateLock {
    fn try_acquire(state_dir: &Path) -> Result<Self, String> {
        let lock_path = state_dir.join(".node.lock");
        if let Ok(meta) = fs::symlink_metadata(&lock_path) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(format!(
                    "refusing non-regular node lock path '{}'",
                    lock_path.display()
                ));
            }
        }
        let mut opts = fs::OpenOptions::new();
        opts.create(true).truncate(false).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
        }
        let file = opts
            .open(&lock_path)
            .map_err(|e| format!("opening node state lock '{}': {e}", lock_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))
                .map_err(|e| format!("chmod 0600 '{}': {e}", lock_path.display()))?;
        }
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(fs::TryLockError::WouldBlock) => Err(format!(
                "worker state directory '{}' is locked by another `cant node` process (stop `cant node run` before rotating keys or starting another worker)",
                state_dir.display()
            )),
            Err(fs::TryLockError::Error(e)) => Err(format!(
                "acquiring exclusive lock on '{}': {e}",
                lock_path.display()
            )),
        }
    }
}

fn is_valid_commit_oid(oid: &str) -> bool {
    matches!(oid.len(), 40 | 64)
        && oid
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn validate_assignment_id(assignment_id: &str) -> Result<(), String> {
    if assignment_id.is_empty()
        || assignment_id.len() > 128
        || assignment_id.contains('/')
        || assignment_id.contains('\\')
        || assignment_id.contains("..")
        || assignment_id.chars().any(char::is_control)
    {
        return Err(format!("invalid assignment_id '{assignment_id}'"));
    }
    Ok(())
}

/// Runtime options for `run_worker`.
#[derive(Debug, Clone)]
pub struct WorkerRunOptions {
    pub state_dir: PathBuf,
    pub launch_config: InteractiveLaunchConfig,
    pub reconnect_base: Duration,
    pub reconnect_max: Duration,
    pub delta_coalesce: Duration,
}

impl WorkerRunOptions {
    pub fn new(state_dir: PathBuf) -> Self {
        Self {
            state_dir,
            launch_config: InteractiveLaunchConfig::default(),
            reconnect_base: Duration::from_secs(1),
            reconnect_max: Duration::from_secs(30),
            delta_coalesce: Duration::from_millis(75),
        }
    }
}

/// Enroll this machine with a Hub using a single-use `cant-join-v1:...` token and persist
/// `node-identity.key` (`0600`) + `node.json` (`0600`) in `state_dir`.
pub async fn join_hub(
    state_dir: &Path,
    join_token_raw: &str,
    node_name: String,
    labels: Vec<String>,
    trust_system_ca: bool,
) -> Result<WorkerNodeConfig, String> {
    let token =
        JoinToken::decode(join_token_raw).map_err(|e| format!("invalid join token: {e}"))?;
    let state_dir = ensure_state_dir(state_dir)?;
    let _lock = NodeStateLock::try_acquire(&state_dir)?;

    if fs::symlink_metadata(node_config_path(&state_dir)).is_ok()
        || fs::symlink_metadata(node_identity_path(&state_dir)).is_ok()
    {
        return Err(format!(
            "node state directory '{}' already contains enrollment state (node.json or node-identity.key); refusing to overwrite or reuse identity across Hubs",
            state_dir.display()
        ));
    }

    // Generate keypair purely in memory; persist identity + config ONLY after Hub accepts enrollment.
    let kp = HybridKeypair::generate().map_err(|e| e.to_string())?;
    let cfg = WorkerNodeConfig::from_join_token(
        &token,
        kp.node_id(),
        node_name,
        labels,
        true,
        trust_system_ca,
    )?;
    cfg.validate()?;

    let hub_pk = cfg.hub_public_key()?;
    let secret = token.secret_bytes().map_err(|e| e.to_string())?;
    let token_hash = hash_enrollment_secret(&secret);
    let client_nonce = random_bytes_32().map_err(|e| e.to_string())?;

    let (mut ws, tls_fp) = connect_node_ws(&cfg).await?;
    let t_enroll = transcript_enroll(
        &cfg.hub_id,
        &tls_fp,
        &token_hash,
        &cfg.node_name,
        kp.public_key(),
        &client_nonce,
    );
    let enroll_sig = kp.sign(&t_enroll).map_err(|e| e.to_string())?;

    send_client_frame(
        &mut ws,
        &WsNodeClientFrame::Enroll {
            protocol: PROTOCOL_V2,
            auth_alg: AUTH_ALGORITHM.to_owned(),
            token_secret: URL_SAFE_NO_PAD.encode(secret),
            node_name: cfg.node_name.clone(),
            ed25519_pk: URL_SAFE_NO_PAD.encode(&kp.public_key().ed25519_pk),
            mldsa65_pk: URL_SAFE_NO_PAD.encode(&kp.public_key().mldsa65_pk),
            client_nonce: URL_SAFE_NO_PAD.encode(client_nonce),
            ed25519_sig: URL_SAFE_NO_PAD.encode(&enroll_sig.ed25519_sig),
            mldsa65_sig: URL_SAFE_NO_PAD.encode(&enroll_sig.mldsa65_sig),
        },
    )
    .await?;

    let capabilities = probe_host_capabilities(cfg.labels.clone()).await;
    let (_hub_nonce, _reconcile) = complete_hub_challenge(
        &mut ws,
        &cfg,
        &kp,
        &hub_pk,
        &tls_fp,
        &client_nonce,
        capabilities,
        Vec::new(),
        Vec::new(),
    )
    .await?;
    close_ws_cleanly(&mut ws).await;

    save_node_identity(&state_dir, &kp)?;
    if let Err(err) = save_node_config(&state_dir, &cfg) {
        let _ = fs::remove_file(node_identity_path(&state_dir));
        return Err(err);
    }
    Ok(cfg)
}

/// Perform live 4-signature hybrid key rotation (`Ed25519 + ML-DSA-65` by both old and new keypairs)
/// bound to the live connection's `hub_nonce`, then atomically persist the new keypair and
/// incremented `key_version`.
pub async fn rotate_node_key(state_dir: &Path) -> Result<u64, String> {
    let state_dir = ensure_state_dir(state_dir)?;
    let _lock = NodeStateLock::try_acquire(&state_dir)?;
    let mut cfg = load_node_config(&state_dir)?;
    let old_kp = load_node_identity(&state_dir)?;
    let hub_pk = cfg.hub_public_key()?;

    let client_nonce = random_bytes_32().map_err(|e| e.to_string())?;
    let (mut ws, tls_fp) = connect_node_ws(&cfg).await?;
    send_client_frame(
        &mut ws,
        &WsNodeClientFrame::Hello {
            protocol: PROTOCOL_V2,
            auth_alg: AUTH_ALGORITHM.to_owned(),
            node_id: cfg.node_id.clone(),
            client_nonce: URL_SAFE_NO_PAD.encode(client_nonce),
        },
    )
    .await?;

    let capabilities = probe_host_capabilities(cfg.labels.clone()).await;
    let (hub_nonce, _reconcile) = complete_hub_challenge(
        &mut ws,
        &cfg,
        &old_kp,
        &hub_pk,
        &tls_fp,
        &client_nonce,
        capabilities,
        Vec::new(),
        Vec::new(),
    )
    .await?;

    let new_kp = HybridKeypair::generate().map_err(|e| e.to_string())?;
    let next_version = cfg.key_version.saturating_add(1);
    let t_rot = transcript_rotate(
        &cfg.hub_id,
        &cfg.node_id,
        &tls_fp,
        next_version,
        old_kp.public_key(),
        new_kp.public_key(),
        &hub_nonce,
    );
    let proof = sign_rotation(&old_kp, &new_kp, &t_rot).map_err(|e| e.to_string())?;

    send_client_frame(
        &mut ws,
        &WsNodeClientFrame::RotateKey {
            new_ed25519_pk: URL_SAFE_NO_PAD.encode(&new_kp.public_key().ed25519_pk),
            new_mldsa65_pk: URL_SAFE_NO_PAD.encode(&new_kp.public_key().mldsa65_pk),
            challenge_nonce: URL_SAFE_NO_PAD.encode(hub_nonce),
            old_ed25519_sig: URL_SAFE_NO_PAD.encode(&proof.old_sig.ed25519_sig),
            old_mldsa65_sig: URL_SAFE_NO_PAD.encode(&proof.old_sig.mldsa65_sig),
            new_ed25519_sig: URL_SAFE_NO_PAD.encode(&proof.new_sig.ed25519_sig),
            new_mldsa65_sig: URL_SAFE_NO_PAD.encode(&proof.new_sig.mldsa65_sig),
        },
    )
    .await?;

    // Loop reading Hub frames until the `rotate_key` ack arrives or the bounded deadline expires,
    // servicing any interleaved `Ping` heartbeats and ignoring unrelated control traffic.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for Hub key rotation ack".to_owned());
        }
        let resp = tokio::time::timeout(remaining, recv_hub_frame(&mut ws))
            .await
            .map_err(|_| "timed out waiting for Hub key rotation ack".to_owned())??;
        match resp {
            WsNodeHubFrame::Ping { ts_ms } => {
                send_client_frame(&mut ws, &WsNodeClientFrame::Pong { ts_ms }).await?;
            }
            WsNodeHubFrame::ControlResponse {
                call_id, ok, error, ..
            } if call_id == "rotate_key" => {
                if ok {
                    save_node_identity(&state_dir, &new_kp)?;
                    cfg.key_version = next_version;
                    save_node_config(&state_dir, &cfg)?;
                    close_ws_cleanly(&mut ws).await;
                    return Ok(next_version);
                }
                return Err(error.unwrap_or_else(|| "Hub rejected key rotation".to_owned()));
            }
            _ => continue,
        }
    }
}

/// Run the persistent outbound `cant node` worker loop until `SIGINT` or `SIGTERM`.
pub async fn run_worker_until_signal(opts: WorkerRunOptions) -> Result<(), String> {
    let shutdown = CancellationToken::new();
    let sig_shutdown = shutdown.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm = signal(SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        let _ = s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        sig_shutdown.cancel();
    });
    run_worker(opts, shutdown).await
}

/// Run the persistent outbound `cant node` worker loop until `shutdown` is cancelled.
pub async fn run_worker(opts: WorkerRunOptions, shutdown: CancellationToken) -> Result<(), String> {
    let state_dir = ensure_state_dir(&opts.state_dir)?;
    let _node_lock = NodeStateLock::try_acquire(&state_dir)?;
    let cfg = load_node_config(&state_dir)?;
    let kp = Arc::new(load_node_identity(&state_dir)?);

    // Initialize local worker SQLite store + WorkspacePoolManager for explicitly registered repos.
    let db_dir = state_dir.join("db");
    fs::create_dir_all(&db_dir).map_err(|e| format!("creating worker db dir: {e}"))?;
    let (store, _) = StateStore::open(&PersistenceConfig {
        enabled: true,
        data_dir: Some(db_dir),
        ..Default::default()
    })
    .map_err(|e| format!("opening worker pool store: {e}"))?;
    let store = Arc::new(store);

    let pool_root = state_dir.join("pool");
    fs::create_dir_all(&pool_root).map_err(|e| format!("creating worker pool dir: {e}"))?;
    let pi_sessions_dir = state_dir.join("pi-sessions");
    if let Ok(meta) = fs::symlink_metadata(&pi_sessions_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!(
                "refusing symlinked or non-directory pi-sessions path '{}'",
                pi_sessions_dir.display()
            ));
        }
    } else {
        fs::create_dir_all(&pi_sessions_dir)
            .map_err(|e| format!("creating worker pi-sessions dir: {e}"))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&pi_sessions_dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod 0700 '{}': {e}", pi_sessions_dir.display()))?;
    }
    let default_sockets_dir = state_dir.join("sockets");
    if let Ok(meta) = fs::symlink_metadata(&default_sockets_dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!(
                "refusing symlinked or non-directory sockets path '{}'",
                default_sockets_dir.display()
            ));
        }
    } else {
        fs::create_dir_all(&default_sockets_dir)
            .map_err(|e| format!("creating worker sockets dir: {e}"))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&default_sockets_dir, fs::Permissions::from_mode(0o700))
            .map_err(|e| format!("chmod 0700 '{}': {e}", default_sockets_dir.display()))?;
    }
    // Keep Unix socket paths well under macOS's 104-byte `sun_path` limit: if `<state_dir>/sockets`
    // is too long for `a-<12-hex>.sock`, fall back to a private `0700` temp dir under `/tmp`.
    let sample_sock_len = default_sockets_dir
        .join("a-0123456789ab.sock")
        .as_os_str()
        .as_encoded_bytes()
        .len();
    let (sockets_dir, _sockets_tmp) = if sample_sock_len <= MAX_UNIX_SOCK_PATH_BYTES {
        (default_sockets_dir, None)
    } else {
        let tmp_base = if Path::new("/tmp").is_dir() {
            PathBuf::from("/tmp")
        } else {
            std::env::temp_dir()
        };
        let td = tempfile::Builder::new()
            .prefix("cantn-")
            .tempdir_in(&tmp_base)
            .map_err(|e| format!("creating short worker sockets dir: {e}"))?;
        let p = td.path().to_path_buf();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&p, fs::Permissions::from_mode(0o700))
                .map_err(|e| format!("chmod 0700 '{}': {e}", p.display()))?;
        }
        (p, Some(td))
    };

    let pool_cfg = cfg.to_pool_config();
    let pool = if pool_cfg.repos.is_empty() {
        None
    } else {
        let mgr = WorkspacePoolManager::start(
            Arc::clone(&store),
            PoolSettings {
                root: pool_root,
                config: pool_cfg,
                unavailable_repos: Vec::new(),
                resilient: true,
                config_path: None,
            },
            Arc::new(VcsBackend),
        )
        .await
        .map_err(|e| format!("starting local worker pool: {e}"))?;
        Some(Arc::new(mgr))
    };

    // Resolve root_commit_oids per registered repo once up front (Git + colocated & non-colocated jj).
    let mut repo_meta: HashMap<RepoKey, RegisteredRepoMeta> = HashMap::new();
    if let Some(ref mgr) = pool {
        let snap = mgr.snapshot();
        tracing::debug!(repos = snap.repos.len(), unavailable = ?snap.unavailable_repos, "worker pool snapshot");
        for entry in &cfg.repos {
            if let Some(rs) = snap.repos.iter().find(|r| r.repo == entry.repo) {
                let git_dir = resolve_repo_git_dir(&rs.repo, rs.vcs).map_err(|e| e.to_string())?;
                let roots = root_commit_oids(&git_dir)
                    .await
                    .map_err(|e| e.to_string())?;
                repo_meta.insert(
                    entry.key.clone(),
                    RegisteredRepoMeta {
                        repo_id: rs.id.clone(),
                        repo_path: rs.repo.clone(),
                        vcs: rs.vcs,
                        root_commits: roots,
                        managed_url: entry.managed_url.clone(),
                    },
                );
            }
        }
    }

    let capabilities = probe_host_capabilities(cfg.labels.clone()).await;

    let runtime = Arc::new(WorkerRuntime {
        cfg: Arc::new(cfg),
        kp,
        pool,
        repo_meta,
        capabilities,
        sockets_dir,
        _sockets_tmp,
        pi_sessions_dir,
        launch_config: opts.launch_config,
        delta_coalesce: opts.delta_coalesce,
        state: Mutex::new(WorkerState::default()),
    });

    let mut backoff = opts.reconnect_base;
    let mut attempt: u32 = 0;

    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let connected_at = std::time::Instant::now();
        match runtime.run_one_connection(shutdown.clone()).await {
            Ok(()) => {
                if shutdown.is_cancelled() {
                    break;
                }
            }
            Err(err) => {
                if shutdown.is_cancelled() {
                    break;
                }
                tracing::warn!(error = %err, "worker connection to Hub ended; reconnecting");
            }
        }
        if connected_at.elapsed() >= Duration::from_secs(10) {
            backoff = opts.reconnect_base;
            attempt = 0;
        } else {
            attempt = attempt.saturating_add(1);
        }
        // Deterministic pseudo-jitter (+0..25% of backoff) without pulling in extra RNG crates.
        let jitter_ms = ((attempt as u64).wrapping_mul(2654435761) % 250)
            .saturating_mul(backoff.as_millis() as u64)
            / 1000;
        let sleep_dur = (backoff + Duration::from_millis(jitter_ms)).min(opts.reconnect_max);
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(sleep_dur) => {}
        }
        backoff = (backoff.saturating_mul(2)).min(opts.reconnect_max);
    }

    // Graceful teardown: stop all running local assignments and shut down local pool cleanly.
    runtime.shutdown_all_assignments().await;
    let unwrap_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let mut rt_opt = Some(runtime);
    while let Some(rt_arc) = rt_opt.take() {
        match Arc::try_unwrap(rt_arc) {
            Ok(rt) => {
                if let Some(mgr_arc) = rt.pool {
                    if let Ok(owned) = Arc::try_unwrap(mgr_arc) {
                        let _ = owned.shutdown().await;
                    }
                }
                break;
            }
            Err(rt_arc) => {
                if tokio::time::Instant::now() >= unwrap_deadline {
                    drop(rt_arc);
                    break;
                }
                rt_opt = Some(rt_arc);
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct RegisteredRepoMeta {
    repo_id: RepoId,
    repo_path: PathBuf,
    vcs: Vcs,
    root_commits: Vec<Revision>,
    managed_url: Option<String>,
}

enum AssignmentCmd {
    Prompt {
        turn_seq: u64,
        prompt: String,
        idempotency_key: String,
    },
    Cancel,
    Permission {
        request_id: String,
        allow: bool,
    },
    SkillsUpdated,
    Stop,
    Revoke,
}

struct BufferedEvent {
    event_seq: u64,
    turn_seq: u64,
    event: RemoteSessionEvent,
    approx_bytes: usize,
}

struct LocalAssignment {
    assignment_id: String,
    lease_epoch: u64,
    session_id: String,
    slot_id: SlotId,
    cmd_tx: mpsc::UnboundedSender<AssignmentCmd>,
    stop: CancellationToken,
    proxy_cancel: CancellationToken,
    fenced_flag: Arc<AtomicBool>,
    next_event_seq: u64,
    event_ring: VecDeque<BufferedEvent>,
    event_ring_bytes: usize,
}

impl LocalAssignment {
    fn push_event(&mut self, turn_seq: u64, event: RemoteSessionEvent) -> (u64, WsNodeClientFrame) {
        self.next_event_seq = self.next_event_seq.saturating_add(1);
        let seq = self.next_event_seq;
        let approx_bytes = serde_json::to_vec(&event).map(|v| v.len()).unwrap_or(128);
        self.event_ring.push_back(BufferedEvent {
            event_seq: seq,
            turn_seq,
            event: event.clone(),
            approx_bytes,
        });
        self.event_ring_bytes = self.event_ring_bytes.saturating_add(approx_bytes);
        while self.event_ring_bytes > MAX_ASSIGNMENT_EVENT_RING_BYTES {
            if let Some(dropped) = self.event_ring.pop_front() {
                self.event_ring_bytes = self.event_ring_bytes.saturating_sub(dropped.approx_bytes);
            } else {
                break;
            }
        }
        let frame = WsNodeClientFrame::SessionEvent {
            assignment_id: self.assignment_id.clone(),
            lease_epoch: self.lease_epoch,
            event_seq: seq,
            turn_seq,
            event,
        };
        (seq, frame)
    }

    fn prune_acked(&mut self, last_acked_event_seq: u64) {
        while let Some(front) = self.event_ring.front() {
            if front.event_seq <= last_acked_event_seq {
                if let Some(dropped) = self.event_ring.pop_front() {
                    self.event_ring_bytes =
                        self.event_ring_bytes.saturating_sub(dropped.approx_bytes);
                }
            } else {
                break;
            }
        }
    }
}

#[derive(Default)]
struct WorkerState {
    outbound_tx: Option<mpsc::Sender<WsNodeClientFrame>>,
    conn_cancel: Option<CancellationToken>,
    assignments: HashMap<String, LocalAssignment>,
    slot_hub_base_refs: HashMap<SlotId, String>,
    pending_control_calls:
        HashMap<String, oneshot::Sender<Result<Option<serde_json::Value>, String>>>,
}

struct WorkerRuntime {
    cfg: Arc<WorkerNodeConfig>,
    kp: Arc<HybridKeypair>,
    pool: Option<Arc<WorkspacePoolManager>>,
    repo_meta: HashMap<RepoKey, RegisteredRepoMeta>,
    capabilities: NodeCapabilities,
    sockets_dir: PathBuf,
    _sockets_tmp: Option<tempfile::TempDir>,
    pi_sessions_dir: PathBuf,
    launch_config: InteractiveLaunchConfig,
    delta_coalesce: Duration,
    state: Mutex<WorkerState>,
}

impl WorkerRuntime {
    fn build_inventory(&self) -> Vec<NodeRepoInventory> {
        let Some(ref pool) = self.pool else {
            return Vec::new();
        };
        let snap: Arc<PoolSnapshot> = pool.snapshot();
        let hub_refs = self.state.lock().unwrap().slot_hub_base_refs.clone();
        let mut out = Vec::new();
        for (key, meta) in &self.repo_meta {
            let Some(rs) = snap.repos.iter().find(|r| r.id == meta.repo_id) else {
                continue;
            };
            let slots = rs
                .slots
                .iter()
                .map(|s| rewrite_slot_base_ref(s.clone(), &hub_refs))
                .collect();
            out.push(NodeRepoInventory {
                repo_key: key.clone(),
                vcs: rs.vcs,
                root_commits: meta.root_commits.clone(),
                base_ref: rs.base_ref.clone(),
                slot_limit: rs.limit,
                slots,
            });
        }
        out
    }

    fn active_assignment_reports(&self) -> Vec<NodeActiveAssignment> {
        let st = self.state.lock().unwrap();
        st.assignments
            .values()
            .map(|a| NodeActiveAssignment {
                assignment_id: a.assignment_id.clone(),
                lease_epoch: a.lease_epoch,
                session_id: a.session_id.clone(),
                slot_id: a.slot_id.clone(),
                last_event_seq: a.next_event_seq,
            })
            .collect()
    }

    async fn emit_assignment_event(
        &self,
        assignment_id: &str,
        turn_seq: u64,
        event: RemoteSessionEvent,
    ) {
        let maybe_send = {
            let mut st = self.state.lock().unwrap();
            let frame = st
                .assignments
                .get_mut(assignment_id)
                .map(|a| a.push_event(turn_seq, event).1);
            match (frame, st.outbound_tx.clone(), st.conn_cancel.clone()) {
                (Some(f), Some(tx), Some(cancel)) => Some((tx, cancel, f)),
                _ => None,
            }
        };
        if let Some((tx, cancel, frame)) = maybe_send {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {}
                res = tokio::time::timeout(WORKER_WS_WRITE_TIMEOUT, tx.send(frame)) => {
                    if !matches!(res, Ok(Ok(()))) {
                        // Outbound queue saturated or closed; trigger reconnect so event_ring replays losslessly.
                        cancel.cancel();
                    }
                }
            }
        }
    }

    fn send_frame_best_effort(&self, frame: WsNodeClientFrame) {
        let tx = self.state.lock().unwrap().outbound_tx.clone();
        if let Some(tx) = tx {
            let _ = tx.try_send(frame);
        }
    }

    fn push_inventory_update(&self) {
        let repos = self.build_inventory();
        self.send_frame_best_effort(WsNodeClientFrame::InventoryUpdated { repos });
    }

    async fn run_one_connection(
        self: &Arc<Self>,
        shutdown: CancellationToken,
    ) -> Result<(), String> {
        let hub_pk = self.cfg.hub_public_key()?;
        let client_nonce = random_bytes_32().map_err(|e| e.to_string())?;

        let (mut ws, tls_fp) = connect_node_ws(&self.cfg).await?;
        send_client_frame(
            &mut ws,
            &WsNodeClientFrame::Hello {
                protocol: PROTOCOL_V2,
                auth_alg: AUTH_ALGORITHM.to_owned(),
                node_id: self.cfg.node_id.clone(),
                client_nonce: URL_SAFE_NO_PAD.encode(client_nonce),
            },
        )
        .await?;

        let inventory = self.build_inventory();
        let active_reports = self.active_assignment_reports();
        let (_hub_nonce, reconcile) = complete_hub_challenge(
            &mut ws,
            &self.cfg,
            &self.kp,
            &hub_pk,
            &tls_fp,
            &client_nonce,
            self.capabilities.clone(),
            inventory,
            active_reports,
        )
        .await?;

        let conn_cancel = shutdown.child_token();
        let (out_tx, mut out_rx) = mpsc::channel::<WsNodeClientFrame>(WORKER_OUTBOUND_CAP);

        // Split WS into dedicated writer + reader tasks BEFORE replaying reconciled events so
        // `out_rx` is actively drained and replay bursts (>256 events) never drop frames.
        let (mut ws_sink, mut ws_stream) = ws.split();
        let (pong_tx, mut pong_rx) = mpsc::channel::<Bytes>(16);
        let writer_cancel = conn_cancel.clone();
        let writer_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = writer_cancel.cancelled() => {
                        let _ = tokio::time::timeout(Duration::from_millis(300), ws_sink.close()).await;
                        break;
                    }
                    maybe_pong = pong_rx.recv() => {
                        let Some(payload) = maybe_pong else { break };
                        let ok = tokio::select! {
                            biased;
                            _ = writer_cancel.cancelled() => false,
                            res = tokio::time::timeout(WORKER_WS_WRITE_TIMEOUT, ws_sink.send(Message::Pong(payload))) => {
                                matches!(res, Ok(Ok(())))
                            }
                        };
                        if !ok {
                            writer_cancel.cancel();
                            break;
                        }
                    }
                    maybe_out = out_rx.recv() => {
                        let Some(frame) = maybe_out else { break };
                        let Ok(text) = serde_json::to_string(&frame) else {
                            writer_cancel.cancel();
                            break;
                        };
                        let ok = tokio::select! {
                            biased;
                            _ = writer_cancel.cancelled() => false,
                            res = tokio::time::timeout(WORKER_WS_WRITE_TIMEOUT, ws_sink.send(Message::Text(text.into()))) => {
                                matches!(res, Ok(Ok(())))
                            }
                        };
                        if !ok {
                            writer_cancel.cancel();
                            break;
                        }
                    }
                }
            }
        });

        // Apply Hub reconciliation actions: fence `Revoke`, prune acked events, stream all
        // unacked buffered events monotonically, and atomically publish `outbound_tx` once caught up.
        if !self.apply_reconcile(reconcile, &out_tx, &conn_cancel).await {
            conn_cancel.cancel();
            let _ = writer_task.await;
            return Err("failed replaying reconciled assignment events to Hub".into());
        }

        // Watch local pool snapshot changes and push `InventoryUpdated` to Hub.
        let inv_watcher = self.pool.as_ref().map(|pool| {
            let mut rx = pool.subscribe();
            let rt = Arc::clone(self);
            let cancel = conn_cancel.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => break,
                        res = rx.changed() => {
                            if res.is_err() {
                                break;
                            }
                            rt.push_inventory_update();
                        }
                    }
                }
            })
        });

        let mut read_err: Option<String> = None;
        loop {
            tokio::select! {
                biased;
                _ = conn_cancel.cancelled() => break,
                maybe_msg = ws_stream.next() => {
                    let Some(msg_res) = maybe_msg else {
                        read_err = Some("Hub closed WebSocket".into());
                        break;
                    };
                    let msg = match msg_res {
                        Ok(m) => m,
                        Err(e) => {
                            read_err = Some(format!("WS read error: {e}"));
                            break;
                        }
                    };
                    match msg {
                        Message::Text(text) => {
                            let frame: WsNodeHubFrame = match serde_json::from_str(&text) {
                                Ok(f) => f,
                                Err(e) => {
                                    read_err = Some(format!("invalid Hub frame: {e}"));
                                    break;
                                }
                            };
                            self.handle_hub_frame(frame, &out_tx);
                        }
                        Message::Ping(payload) => {
                            if pong_tx.try_send(payload).is_err() {
                                break;
                            }
                        }
                        Message::Pong(_) => {}
                        Message::Close(_) => {
                            read_err = Some("Hub sent WS Close".into());
                            break;
                        }
                        Message::Binary(_) | Message::Frame(_) => {
                            read_err = Some("unexpected non-text WS frame from Hub".into());
                            break;
                        }
                    }
                }
            }
        }

        conn_cancel.cancel();
        if let Some(w) = inv_watcher {
            let _ = w.await;
        }
        let _ = writer_task.await;

        // Clear outbound handle and fail any in-flight control calls on transport drop.
        {
            let mut st = self.state.lock().unwrap();
            st.outbound_tx = None;
            st.conn_cancel = None;
            for (_, tx) in st.pending_control_calls.drain() {
                let _ = tx.send(Err("disconnected from Hub".into()));
            }
        }

        match read_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn apply_reconcile(
        &self,
        reconcile: Vec<ReconcileAction>,
        out_tx: &mpsc::Sender<WsNodeClientFrame>,
        conn_cancel: &CancellationToken,
    ) -> bool {
        let mut kept: HashMap<String, (u64, u64)> = HashMap::new();
        let mut to_revoke: Vec<(
            mpsc::UnboundedSender<AssignmentCmd>,
            CancellationToken,
            CancellationToken,
            Arc<AtomicBool>,
        )> = Vec::new();

        {
            let mut st = self.state.lock().unwrap();
            for action in reconcile {
                match action {
                    ReconcileAction::Keep {
                        assignment_id,
                        lease_epoch,
                        last_acked_event_seq,
                    } => {
                        if let Some(a) = st.assignments.get_mut(&assignment_id) {
                            if a.lease_epoch == lease_epoch {
                                a.prune_acked(last_acked_event_seq);
                                kept.insert(assignment_id, (lease_epoch, last_acked_event_seq));
                            }
                        }
                    }
                    ReconcileAction::Revoke {
                        assignment_id,
                        lease_epoch,
                        ..
                    } => {
                        if let Some(a) = st.assignments.get(&assignment_id) {
                            if a.lease_epoch <= lease_epoch {
                                to_revoke.push((
                                    a.cmd_tx.clone(),
                                    a.stop.clone(),
                                    a.proxy_cancel.clone(),
                                    Arc::clone(&a.fenced_flag),
                                ));
                            }
                        }
                    }
                }
            }
        }

        for (cmd_tx, stop, proxy_cancel, fenced_flag) in to_revoke {
            fenced_flag.store(true, Ordering::Release);
            proxy_cancel.cancel();
            stop.cancel();
            let _ = cmd_tx.send(AssignmentCmd::Revoke);
        }

        // Drain unacked events in bounded batches while `outbound_tx` is still `None`, then
        // atomically install `outbound_tx` once caught up so live events never overtake replayed ones.
        loop {
            let mut batch: Vec<WsNodeClientFrame> = Vec::new();
            {
                let mut st = self.state.lock().unwrap();
                for (aid, (lease_epoch, sent_up_to)) in kept.iter_mut() {
                    if let Some(a) = st.assignments.get(aid) {
                        if a.lease_epoch == *lease_epoch {
                            for ev in &a.event_ring {
                                if ev.event_seq > *sent_up_to {
                                    batch.push(WsNodeClientFrame::SessionEvent {
                                        assignment_id: a.assignment_id.clone(),
                                        lease_epoch: a.lease_epoch,
                                        event_seq: ev.event_seq,
                                        turn_seq: ev.turn_seq,
                                        event: ev.event.clone(),
                                    });
                                    *sent_up_to = ev.event_seq;
                                }
                            }
                        }
                    }
                }
                if batch.is_empty() {
                    st.outbound_tx = Some(out_tx.clone());
                    st.conn_cancel = Some(conn_cancel.clone());
                    return true;
                }
            }

            for frame in batch {
                let sent = tokio::select! {
                    biased;
                    _ = conn_cancel.cancelled() => false,
                    res = tokio::time::timeout(WORKER_WS_WRITE_TIMEOUT, out_tx.send(frame)) => {
                        matches!(res, Ok(Ok(())))
                    }
                };
                if !sent {
                    return false;
                }
            }
        }
    }

    fn handle_hub_frame(
        self: &Arc<Self>,
        frame: WsNodeHubFrame,
        out_tx: &mpsc::Sender<WsNodeClientFrame>,
    ) {
        match frame {
            WsNodeHubFrame::Challenge { .. } | WsNodeHubFrame::Ready { .. } => {}
            WsNodeHubFrame::Ping { ts_ms } => {
                let _ = out_tx.try_send(WsNodeClientFrame::Pong { ts_ms });
            }
            WsNodeHubFrame::ControlResponse {
                call_id,
                ok,
                value,
                error,
            } => {
                let tx = self
                    .state
                    .lock()
                    .unwrap()
                    .pending_control_calls
                    .remove(&call_id);
                if let Some(tx) = tx {
                    let res = if ok {
                        Ok(value)
                    } else {
                        Err(error.unwrap_or_else(|| "Hub control call failed".into()))
                    };
                    let _ = tx.send(res);
                }
            }
            WsNodeHubFrame::SlotDiff {
                req_id,
                slot_id,
                max_bytes,
                ..
            } => {
                let rt = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let res = rt.handle_slot_diff(slot_id, max_bytes).await;
                    send_rpc_result(&tx, req_id, res).await;
                });
            }
            WsNodeHubFrame::SlotReadFile {
                req_id,
                slot_id,
                rel_path,
                offset,
                limit,
            } => {
                let rt = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let res = rt
                        .handle_slot_read_file(slot_id, rel_path, offset, limit)
                        .await;
                    send_rpc_result(&tx, req_id, res).await;
                });
            }
            WsNodeHubFrame::SlotReset {
                req_id,
                slot_id,
                expected_version,
                confirm,
            } => {
                let rt = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let res = rt
                        .handle_slot_reset(slot_id, expected_version, confirm)
                        .await;
                    send_rpc_result(&tx, req_id, res).await;
                    rt.push_inventory_update();
                });
            }
            WsNodeHubFrame::SlotRefresh { req_id, slot_id } => {
                let rt = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let res = rt.handle_slot_refresh(slot_id).await;
                    send_rpc_result(&tx, req_id, res).await;
                    rt.push_inventory_update();
                });
            }
            WsNodeHubFrame::SlotCreateBundle {
                req_id,
                slot_id,
                base_rev,
                expected_head,
                transfer,
            } => {
                let rt = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    let res = rt
                        .handle_slot_create_bundle(slot_id, base_rev, expected_head, transfer)
                        .await;
                    send_rpc_result(&tx, req_id, res).await;
                });
            }
            WsNodeHubFrame::StartSession {
                assignment_id,
                lease_epoch,
                session_id,
                repo_key,
                base_ref,
                base_rev,
                reverse_bundle_transfer,
                driver,
                model,
                guest,
                role: _,
                channel_id,
                system_prompt,
                skills_snapshot,
                initial_prompt,
            } => {
                let rt = Arc::clone(self);
                let tx = out_tx.clone();
                tokio::spawn(async move {
                    rt.handle_start_session(
                        tx,
                        StartAssignmentArgs {
                            assignment_id,
                            lease_epoch,
                            session_id,
                            repo_key,
                            base_ref,
                            base_rev,
                            reverse_bundle_transfer,
                            driver,
                            model,
                            guest,
                            channel_id,
                            system_prompt,
                            _skills_snapshot: skills_snapshot,
                            initial_prompt,
                        },
                    )
                    .await;
                });
            }
            WsNodeHubFrame::PromptSession {
                assignment_id,
                lease_epoch,
                turn_seq,
                prompt,
                idempotency_key,
            } => {
                let cmd_tx = self
                    .state
                    .lock()
                    .unwrap()
                    .assignments
                    .get(&assignment_id)
                    .filter(|a| a.lease_epoch == lease_epoch)
                    .map(|a| a.cmd_tx.clone());
                if let Some(tx) = cmd_tx {
                    let _ = tx.send(AssignmentCmd::Prompt {
                        turn_seq,
                        prompt,
                        idempotency_key,
                    });
                }
            }
            WsNodeHubFrame::CancelSession {
                assignment_id,
                lease_epoch,
            } => {
                let cmd_tx = self
                    .state
                    .lock()
                    .unwrap()
                    .assignments
                    .get(&assignment_id)
                    .filter(|a| a.lease_epoch == lease_epoch)
                    .map(|a| a.cmd_tx.clone());
                if let Some(tx) = cmd_tx {
                    let _ = tx.send(AssignmentCmd::Cancel);
                }
            }
            WsNodeHubFrame::PermissionDecision {
                assignment_id,
                lease_epoch,
                request_id,
                allow,
            } => {
                let cmd_tx = self
                    .state
                    .lock()
                    .unwrap()
                    .assignments
                    .get(&assignment_id)
                    .filter(|a| a.lease_epoch == lease_epoch)
                    .map(|a| a.cmd_tx.clone());
                if let Some(tx) = cmd_tx {
                    let _ = tx.send(AssignmentCmd::Permission { request_id, allow });
                }
            }
            WsNodeHubFrame::SkillsUpdated {
                assignment_id,
                lease_epoch,
                skills_snapshot: _,
            } => {
                let cmd_tx = self
                    .state
                    .lock()
                    .unwrap()
                    .assignments
                    .get(&assignment_id)
                    .filter(|a| a.lease_epoch == lease_epoch)
                    .map(|a| a.cmd_tx.clone());
                if let Some(tx) = cmd_tx {
                    let _ = tx.send(AssignmentCmd::SkillsUpdated);
                }
            }
            WsNodeHubFrame::StopSession {
                assignment_id,
                lease_epoch,
            } => {
                let found = self
                    .state
                    .lock()
                    .unwrap()
                    .assignments
                    .get(&assignment_id)
                    .filter(|a| a.lease_epoch == lease_epoch)
                    .map(|a| (a.cmd_tx.clone(), a.stop.clone(), a.proxy_cancel.clone()));
                if let Some((cmd_tx, stop, proxy_cancel)) = found {
                    proxy_cancel.cancel();
                    stop.cancel();
                    let _ = cmd_tx.send(AssignmentCmd::Stop);
                }
            }
            WsNodeHubFrame::RevokeAssignment {
                assignment_id,
                lease_epoch,
                ..
            } => {
                let found = self
                    .state
                    .lock()
                    .unwrap()
                    .assignments
                    .get(&assignment_id)
                    .filter(|a| a.lease_epoch <= lease_epoch)
                    .map(|a| {
                        (
                            a.cmd_tx.clone(),
                            a.stop.clone(),
                            a.proxy_cancel.clone(),
                            Arc::clone(&a.fenced_flag),
                        )
                    });
                if let Some((cmd_tx, stop, proxy_cancel, fenced_flag)) = found {
                    fenced_flag.store(true, Ordering::Release);
                    proxy_cancel.cancel();
                    stop.cancel();
                    let _ = cmd_tx.send(AssignmentCmd::Revoke);
                }
            }
        }
    }

    async fn handle_slot_diff(
        &self,
        slot_id: SlotId,
        max_bytes: u32,
    ) -> Result<Option<serde_json::Value>, String> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| "worker has no local pool".to_owned())?;
        let cap = (max_bytes as u64).clamp(1024, 4 * 1024 * 1024);
        let mut diff = pool
            .diff_slot_detailed(slot_id.clone(), Some(cap))
            .await
            .map_err(|e| e.to_string())?;
        if let Some(hub_ref) = self
            .state
            .lock()
            .unwrap()
            .slot_hub_base_refs
            .get(&slot_id)
            .cloned()
        {
            if crate::pool::cant_base_oid(&diff.base_ref).is_some() {
                diff.base_ref = hub_ref;
            }
        }
        let val = serde_json::to_value(PoolReply::Diff {
            slot_id: diff.slot_id,
            base_ref: diff.base_ref,
            base_rev: diff.base_rev,
            head_rev: diff.head_rev,
            stat: diff.stat,
            diff: diff.diff,
            truncated: diff.truncated,
        })
        .map_err(|e| e.to_string())?;
        Ok(Some(val))
    }

    async fn handle_slot_read_file(
        &self,
        slot_id: SlotId,
        rel_path: String,
        offset: Option<u32>,
        limit: Option<u32>,
    ) -> Result<Option<serde_json::Value>, String> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| "worker has no local pool".to_owned())?;
        let content = pool
            .read_file_detailed(slot_id, rel_path, offset, limit)
            .await
            .map_err(|e| e.to_string())?;
        let val = serde_json::json!({
            "content": content.content,
            "truncated": content.truncated,
            "totalLines": content.total_lines,
        });
        Ok(Some(val))
    }

    async fn handle_slot_reset(
        &self,
        slot_id: SlotId,
        expected_version: SlotVersion,
        confirm: bool,
    ) -> Result<Option<serde_json::Value>, String> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| "worker has no local pool".to_owned())?;
        let slot = pool
            .reset_detailed(slot_id.clone(), expected_version, confirm)
            .await
            .map_err(|e| e.to_string())?;
        let hub_refs = {
            let mut st = self.state.lock().unwrap();
            st.slot_hub_base_refs.remove(&slot_id);
            st.slot_hub_base_refs.clone()
        };
        let slot = rewrite_slot_base_ref(slot, &hub_refs);
        Ok(Some(serde_json::to_value(slot).map_err(|e| e.to_string())?))
    }

    async fn handle_slot_refresh(
        &self,
        slot_id: SlotId,
    ) -> Result<Option<serde_json::Value>, String> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| "worker has no local pool".to_owned())?;
        let slot = pool.refresh(slot_id).await.map_err(|e| e.to_string())?;
        let hub_refs = self.state.lock().unwrap().slot_hub_base_refs.clone();
        let slot = rewrite_slot_base_ref(slot, &hub_refs);
        Ok(Some(serde_json::to_value(slot).map_err(|e| e.to_string())?))
    }

    async fn handle_slot_create_bundle(
        &self,
        slot_id: SlotId,
        base_rev: Revision,
        expected_head: Revision,
        transfer: TransferGrant,
    ) -> Result<Option<serde_json::Value>, String> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| "worker has no local pool".to_owned())?;
        let refreshed = pool
            .refresh(slot_id.clone())
            .await
            .map_err(|e| format!("refreshing slot '{}' before bundling: {e}", slot_id.0))?;
        if !matches!(refreshed.state, SlotState::ReadyToLand { .. }) {
            return Err(format!(
                "refusing to bundle slot '{}': expected ReadyToLand state, found {:?}",
                slot_id.0, refreshed.state
            ));
        }
        if refreshed.base_rev.as_ref() != Some(&base_rev) {
            return Err("local slot base_rev does not match Hub request".into());
        }
        if refreshed.head_rev.as_ref() != Some(&expected_head) {
            return Err("local slot head_rev does not match expected_head".into());
        }

        let snap = pool.snapshot();
        let (repo_path, vcs) = snap
            .repos
            .iter()
            .find_map(|r| {
                r.slots
                    .iter()
                    .any(|s| s.id == slot_id)
                    .then(|| (r.repo.clone(), r.vcs))
            })
            .ok_or_else(|| format!("unknown slot '{}'", slot_id.0))?;

        let tmp = tempfile::Builder::new()
            .prefix("cant-worker-land-")
            .tempdir()
            .map_err(|e| format!("creating bundle temp dir: {e}"))?;
        let bundle_path = tmp.path().join("landing.bundle");
        let max_bytes = transfer.max_bytes.min(DEFAULT_MAX_BUNDLE_BYTES);
        let art = create_landing_bundle(
            &repo_path,
            vcs,
            &base_rev,
            &expected_head,
            &bundle_path,
            max_bytes,
        )
        .await
        .map_err(|e| format!("creating landing bundle: {e}"))?;

        upload_bundle_to_hub(&self.cfg, &transfer, &art.path, &art.sha256, art.byte_len).await?;
        Ok(None)
    }

    async fn handle_start_session(
        self: &Arc<Self>,
        out_tx: mpsc::Sender<WsNodeClientFrame>,
        args: StartAssignmentArgs,
    ) {
        let aid = args.assignment_id.clone();
        let epoch = args.lease_epoch;
        match self.start_session_inner(args).await {
            Ok(slot_id) => {
                let _ = out_tx
                    .send(WsNodeClientFrame::AssignmentAck {
                        assignment_id: aid,
                        lease_epoch: epoch,
                        slot_id: Some(slot_id),
                        ok: true,
                        error: None,
                        missing_base: None,
                    })
                    .await;
                self.push_inventory_update();
            }
            Err(StartSessionFailure::MissingBase(tips)) => {
                let _ = out_tx
                    .send(WsNodeClientFrame::AssignmentAck {
                        assignment_id: aid,
                        lease_epoch: epoch,
                        slot_id: None,
                        ok: false,
                        error: Some("base_rev not present locally".into()),
                        missing_base: Some(tips),
                    })
                    .await;
            }
            Err(StartSessionFailure::Error(err)) => {
                let _ = out_tx
                    .send(WsNodeClientFrame::AssignmentAck {
                        assignment_id: aid,
                        lease_epoch: epoch,
                        slot_id: None,
                        ok: false,
                        error: Some(err),
                        missing_base: None,
                    })
                    .await;
            }
        }
    }

    async fn start_session_inner(
        self: &Arc<Self>,
        args: StartAssignmentArgs,
    ) -> Result<SlotId, StartSessionFailure> {
        let pool = self
            .pool
            .as_ref()
            .ok_or_else(|| StartSessionFailure::Error("worker has no local pool".into()))?;
        let meta = self
            .repo_meta
            .get(&args.repo_key)
            .ok_or_else(|| {
                StartSessionFailure::Error(format!(
                    "repo '{}' is not registered on this worker",
                    args.repo_key
                ))
            })?
            .clone();
        validate_assignment_id(&args.assignment_id).map_err(StartSessionFailure::Error)?;
        if !crate::config::valid_base_ref(&args.base_ref) {
            return Err(StartSessionFailure::Error(format!(
                "invalid base_ref '{}'",
                args.base_ref
            )));
        }
        if !is_valid_commit_oid(&args.base_rev.0) {
            return Err(StartSessionFailure::Error(format!(
                "invalid base_rev commit OID '{}'",
                args.base_rev.0
            )));
        }
        let git_dir = resolve_repo_git_dir(&meta.repo_path, meta.vcs)
            .map_err(|e| StartSessionFailure::Error(e.to_string()))?;

        // 1. Ensure `base_rev` exists locally (either already present, imported via reverse delta
        //    bundle into isolated `refs/cant/bases/<base_rev>`, or fetched from origin).
        let mut have_base = git_has_commit(&git_dir, &args.base_rev).await;
        if let Some(ref grant) = args.reverse_bundle_transfer {
            if !have_base {
                let tmp = tempfile::Builder::new()
                    .prefix("cant-worker-rev-")
                    .tempdir()
                    .map_err(|e| StartSessionFailure::Error(format!("tempdir: {e}")))?;
                let dl_path = tmp.path().join("reverse.bundle");
                let actual_sha = download_bundle_from_hub(&self.cfg, grant, &dl_path)
                    .await
                    .map_err(StartSessionFailure::Error)?;
                verify_and_import_reverse_bundle(
                    &meta.repo_path,
                    meta.vcs,
                    &dl_path,
                    &actual_sha,
                    &args.base_rev,
                    grant.max_bytes.min(DEFAULT_MAX_BUNDLE_BYTES),
                )
                .await
                .map_err(|e| {
                    StartSessionFailure::Error(format!("importing reverse delta bundle: {e}"))
                })?;
                have_base = git_has_commit(&git_dir, &args.base_rev).await;
            }
        } else if !have_base && meta.managed_url.is_some() {
            // Optional safe fetch for managed clones before asking Hub for a reverse delta bundle.
            let _ = safe_git_fetch_origin(&git_dir).await;
            have_base = git_has_commit(&git_dir, &args.base_rev).await;
        }

        if !have_base {
            let tips = collect_local_tips(&meta.repo_path, &git_dir, meta.vcs, 16).await;
            return Err(StartSessionFailure::MissingBase(tips));
        }

        // Pin `refs/cant/bases/<base_rev>` for Git (and ensure jj knows the commit) so the local
        // WorkspacePoolManager can check out `base_rev` without touching local `trunk`!
        let cant_base_ref = format!("cant/bases/{}", args.base_rev.0);
        if meta.vcs == Vcs::Git {
            ensure_cant_base_ref(&git_dir, &args.base_rev)
                .await
                .map_err(StartSessionFailure::Error)?;
        }

        // 2. Lease a local slot strictly at `base_rev`!
        let grant = pool
            .acquire(Acquire {
                repo: meta.repo_id.clone(),
                base_ref: Some(cant_base_ref),
                claimant: Claimant::Session {
                    session_id: args.session_id.clone(),
                    handle: None,
                    // Hub owns channel mounts & privacy enforcement; the worker's local SQLite
                    // store does not mirror Hub's channels table.
                    channel_id: None,
                    bind_cwd: false,
                },
                task: format!("remote:{}", args.assignment_id),
            })
            .await
            .map_err(|e| StartSessionFailure::Error(format!("local slot acquire failed: {e}")))?;

        let slot_id = grant.slot_id.clone();
        let lease_id = grant.lease_id.clone();
        let slot_path = grant
            .path
            .canonicalize()
            .unwrap_or_else(|_| grant.path.clone());
        let mut slot_env = grant.env.clone();
        slot_env.retain(|k, _| {
            !k.starts_with("CANT_NODE_") && k != "CANT_DATA_DIR" && k != "CANT_CONFIG"
        });

        // 3. Spawn strictly scoped `0600` per-assignment local Unix control-proxy socket with a
        //    cryptographically random per-assignment `ReplLaunchId` secret token.
        let proxy_cancel = CancellationToken::new();
        let launch_token = ReplLaunchId(uuid::Uuid::new_v4().to_string());
        let short_id = uuid::Uuid::new_v4().simple().to_string();
        let sock_path = self.sockets_dir.join(format!("a-{}.sock", &short_id[..12]));
        if let Err(err) = self
            .spawn_assignment_control_proxy(
                sock_path.clone(),
                args.assignment_id.clone(),
                args.lease_epoch,
                launch_token.clone(),
                proxy_cancel.clone(),
            )
            .await
        {
            let _ = pool
                .release(slot_id, lease_id, WriterStatus::Quiescent)
                .await;
            return Err(StartSessionFailure::Error(err));
        }

        // 4. Spawn & initialize local interactive driver (`pi`, `agy`, `codex`).
        let repl_guest = args
            .guest
            .map(SessionGuest::from)
            .unwrap_or(SessionGuest::Native);
        let spawn_env = InteractiveSpawnEnv {
            repl_guest,
            launch: Some(launch_token),
            daemon_socket: Some(sock_path.clone()),
            slot_env,
            session_id: args.session_id.clone(),
            room_channel: args.channel_id.clone(),
            model: args.model.clone(),
            system_prompt: args.system_prompt.clone(),
            session_skills: SessionSkillLaunch::default(),
            pi_session_file: (args.driver == "pi").then(|| {
                self.pi_sessions_dir
                    .join(format!("{}.jsonl", args.assignment_id))
            }),
            resume_handle: None,
            strict_native: false,
            isolate_node_env: true,
        };
        let stop = CancellationToken::new();
        let mut backend = match InteractiveBackend::spawn(
            &args.driver,
            &self.launch_config,
            &slot_path,
            &spawn_env,
        ) {
            Ok(b) => b,
            Err(e) => {
                proxy_cancel.cancel();
                let _ = fs::remove_file(&sock_path);
                let _ = pool
                    .release(slot_id, lease_id, WriterStatus::Quiescent)
                    .await;
                return Err(StartSessionFailure::Error(e));
            }
        };

        let init_res = backend.initialize(&slot_path, &spawn_env, &stop).await;
        let init_outcome = match init_res {
            Ok(outcome) => outcome,
            Err(e) => {
                let _ = backend.shutdown().await;
                proxy_cancel.cancel();
                let _ = fs::remove_file(&sock_path);
                let _ = pool
                    .release(slot_id, lease_id, WriterStatus::Quiescent)
                    .await;
                return Err(StartSessionFailure::Error(format!(
                    "driver init failed: {e}"
                )));
            }
        };

        let fenced_flag = Arc::new(AtomicBool::new(false));
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<AssignmentCmd>();
        {
            let mut st = self.state.lock().unwrap();
            st.slot_hub_base_refs
                .insert(slot_id.clone(), args.base_ref.clone());
            st.assignments.insert(
                args.assignment_id.clone(),
                LocalAssignment {
                    assignment_id: args.assignment_id.clone(),
                    lease_epoch: args.lease_epoch,
                    session_id: args.session_id.clone(),
                    slot_id: slot_id.clone(),
                    cmd_tx: cmd_tx.clone(),
                    stop: stop.clone(),
                    proxy_cancel: proxy_cancel.clone(),
                    fenced_flag: Arc::clone(&fenced_flag),
                    next_event_seq: 0,
                    event_ring: VecDeque::new(),
                    event_ring_bytes: 0,
                },
            );
        }

        if let Some(model) = init_outcome.observed_model.or(init_outcome.model) {
            self.emit_assignment_event(
                &args.assignment_id,
                0,
                RemoteSessionEvent::ObservedModel { model },
            )
            .await;
        }

        if let Some(prompt) = args.initial_prompt {
            let _ = cmd_tx.send(AssignmentCmd::Prompt {
                turn_seq: 1,
                prompt,
                idempotency_key: format!("init-{}", args.assignment_id),
            });
        }

        // Spawn the per-assignment driver turn loop.
        let rt = Arc::clone(self);
        let pool_arc = Arc::clone(pool);
        let aid = args.assignment_id.clone();
        let sid = args.session_id.clone();
        let slot_id_clone = slot_id.clone();
        tokio::spawn(async move {
            rt.run_assignment_loop(
                aid,
                sid,
                slot_id_clone,
                lease_id,
                sock_path,
                pool_arc,
                backend,
                cmd_rx,
                stop,
                proxy_cancel,
                fenced_flag,
            )
            .await;
        });

        Ok(slot_id)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_assignment_loop(
        self: Arc<Self>,
        assignment_id: String,
        session_id: String,
        slot_id: SlotId,
        lease_id: LeaseId,
        sock_path: PathBuf,
        pool: Arc<WorkspacePoolManager>,
        mut backend: InteractiveBackend,
        mut cmd_rx: mpsc::UnboundedReceiver<AssignmentCmd>,
        stop: CancellationToken,
        proxy_cancel: CancellationToken,
        fenced_flag: Arc<AtomicBool>,
    ) {
        let mut seen_prompts: HashSet<String> = HashSet::new();
        let mut queued_prompts: VecDeque<(u64, String, String)> = VecDeque::new();
        let mut fenced = false;
        let mut exit_reason: Option<String> = None;

        loop {
            let cmd = if let Some((turn_seq, prompt, idempotency_key)) = queued_prompts.pop_front()
            {
                AssignmentCmd::Prompt {
                    turn_seq,
                    prompt,
                    idempotency_key,
                }
            } else {
                let Some(next) = cmd_rx.recv().await else {
                    break;
                };
                next
            };
            match cmd {
                AssignmentCmd::Prompt {
                    turn_seq,
                    prompt,
                    idempotency_key,
                } => {
                    if !seen_prompts.insert(idempotency_key) {
                        continue;
                    }
                    let (perm_tx, mut perm_rx) =
                        mpsc::unbounded_channel::<(serde_json::Value, Option<String>)>();
                    let (cancel_tx, mut cancel_rx) = mpsc::unbounded_channel::<()>();
                    type PendingPermMap = HashMap<String, (serde_json::Value, Option<String>)>;
                    let pending_perms: Arc<Mutex<PendingPermMap>> =
                        Arc::new(Mutex::new(HashMap::new()));

                    // Coalesce `Delta` events over `self.delta_coalesce` (75ms default).
                    let (raw_tx, mut raw_rx) =
                        mpsc::unbounded_channel::<crate::sessions::driver::SessionEvent>();
                    let rt_emit = Arc::clone(&self);
                    let aid_emit = assignment_id.clone();
                    let perms_emit = Arc::clone(&pending_perms);
                    let coalesce = self.delta_coalesce;
                    let emit_task = tokio::spawn(async move {
                        let mut delta_buf = String::new();
                        let mut flush_deadline: Option<tokio::time::Instant> = None;

                        loop {
                            let next_ev = if let Some(deadline) = flush_deadline {
                                tokio::select! {
                                    ev = raw_rx.recv() => ev,
                                    _ = tokio::time::sleep_until(deadline) => {
                                        if !delta_buf.is_empty() {
                                            let text = std::mem::take(&mut delta_buf);
                                            rt_emit
                                                .emit_assignment_event(
                                                    &aid_emit,
                                                    turn_seq,
                                                    RemoteSessionEvent::Delta { text },
                                                )
                                                .await;
                                        }
                                        flush_deadline = None;
                                        continue;
                                    }
                                }
                            } else {
                                raw_rx.recv().await
                            };

                            let Some(ev) = next_ev else {
                                if !delta_buf.is_empty() {
                                    let text = std::mem::take(&mut delta_buf);
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::Delta { text },
                                        )
                                        .await;
                                }
                                break;
                            };

                            if let crate::sessions::driver::SessionEvent::Delta(d) = ev {
                                delta_buf.push_str(&d);
                                if flush_deadline.is_none() {
                                    flush_deadline = Some(tokio::time::Instant::now() + coalesce);
                                }
                                continue;
                            }

                            // Flush pending coalesced deltas before any non-delta event!
                            if !delta_buf.is_empty() {
                                let text = std::mem::take(&mut delta_buf);
                                rt_emit
                                    .emit_assignment_event(
                                        &aid_emit,
                                        turn_seq,
                                        RemoteSessionEvent::Delta { text },
                                    )
                                    .await;
                                flush_deadline = None;
                            }

                            match ev {
                                crate::sessions::driver::SessionEvent::Delta(_) => unreachable!(),
                                crate::sessions::driver::SessionEvent::Progress(text) => {
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::Progress {
                                                status: "progress".into(),
                                                detail: Some(text),
                                            },
                                        )
                                        .await;
                                }
                                crate::sessions::driver::SessionEvent::DiscardPartial => {}
                                crate::sessions::driver::SessionEvent::Activity {
                                    summary,
                                    active,
                                    is_error,
                                    call_id,
                                    tool_name,
                                    code,
                                    language,
                                    output,
                                } => {
                                    let kind = tool_name.unwrap_or_else(|| {
                                        if active { "tool_start" } else { "tool_end" }.into()
                                    });
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::Activity {
                                                call_id,
                                                kind,
                                                summary,
                                                code,
                                                language,
                                                output,
                                                is_error,
                                            },
                                        )
                                        .await;
                                }
                                crate::sessions::driver::SessionEvent::PermissionRequested {
                                    rpc_id,
                                    request,
                                } => {
                                    let allow_opt = choose_allow_option_id(&request);
                                    perms_emit
                                        .lock()
                                        .unwrap()
                                        .insert(request.request_id.clone(), (rpc_id, allow_opt));
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::PermissionRequest { request },
                                        )
                                        .await;
                                }
                                crate::sessions::driver::SessionEvent::ObservedModel(model) => {
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::ObservedModel { model },
                                        )
                                        .await;
                                }
                                crate::sessions::driver::SessionEvent::ContextUsage(Some(
                                    usage,
                                )) => {
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::ContextUsage { usage },
                                        )
                                        .await;
                                }
                                crate::sessions::driver::SessionEvent::ContextUsage(None)
                                | crate::sessions::driver::SessionEvent::HarnessAutoCompacted => {}
                                crate::sessions::driver::SessionEvent::TurnTokenUsage(u) => {
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::TurnTokenUsage {
                                                input_tokens: u.input_tokens,
                                                output_tokens: u.output_tokens,
                                                cache_read_tokens: u.cache_read_tokens,
                                                cache_write_tokens: u.cache_write_tokens,
                                            },
                                        )
                                        .await;
                                }
                                crate::sessions::driver::SessionEvent::TurnComplete {
                                    assistant_text,
                                    ..
                                } => {
                                    rt_emit
                                        .emit_assignment_event(
                                            &aid_emit,
                                            turn_seq,
                                            RemoteSessionEvent::TurnComplete {
                                                text: assistant_text,
                                            },
                                        )
                                        .await;
                                }
                            }
                        }
                    });

                    // Run the driver turn while still servicing Cancel / Permission / Stop / Revoke commands.
                    let mut stop_after_turn = false;
                    let turn_res = {
                        let turn_fut = backend.run_turn(
                            &session_id,
                            None,
                            turn_seq,
                            &prompt,
                            &mut perm_rx,
                            &mut cancel_rx,
                            &stop,
                            |ev| {
                                let _ = raw_tx.send(ev);
                            },
                        );
                        tokio::pin!(turn_fut);

                        loop {
                            tokio::select! {
                                res = &mut turn_fut => break res,
                                maybe_cmd = cmd_rx.recv() => {
                                    match maybe_cmd {
                                        Some(AssignmentCmd::Cancel) => {
                                            let _ = cancel_tx.send(());
                                        }
                                        Some(AssignmentCmd::Permission { request_id, allow }) => {
                                            if let Some((rpc_id, allow_opt)) = pending_perms.lock().unwrap().remove(&request_id) {
                                                let chosen = if allow { allow_opt.or_else(|| Some("allow".into())) } else { None };
                                                let _ = perm_tx.send((rpc_id, chosen));
                                            }
                                        }
                                        Some(AssignmentCmd::Stop) => {
                                            stop.cancel();
                                            stop_after_turn = true;
                                        }
                                        Some(AssignmentCmd::Revoke) => {
                                            fenced = true;
                                            stop.cancel();
                                            stop_after_turn = true;
                                        }
                                        Some(AssignmentCmd::SkillsUpdated) => {}
                                        Some(AssignmentCmd::Prompt {
                                            turn_seq,
                                            prompt,
                                            idempotency_key,
                                        }) => {
                                            queued_prompts.push_back((
                                                turn_seq,
                                                prompt,
                                                idempotency_key,
                                            ));
                                        }
                                        None => {
                                            stop.cancel();
                                            stop_after_turn = true;
                                        }
                                    }
                                }
                            }
                        }
                    };

                    drop(raw_tx);
                    let _ = emit_task.await;

                    if let Err(err) = turn_res {
                        if !stop.is_cancelled() {
                            exit_reason = Some(err);
                            break;
                        }
                    }
                    if stop_after_turn || stop.is_cancelled() {
                        break;
                    }
                }
                AssignmentCmd::Cancel
                | AssignmentCmd::Permission { .. }
                | AssignmentCmd::SkillsUpdated => {}
                AssignmentCmd::Stop => break,
                AssignmentCmd::Revoke => {
                    fenced = true;
                    break;
                }
            }
        }

        // Teardown: shut down driver process, close UDS control proxy, release local slot cleanly
        // (preserving uncommitted work as `DirtyReason::Fenced` on revoke, or `Quiescent` on normal stop!).
        proxy_cancel.cancel();
        let _ = fs::remove_file(&sock_path);
        let _ = backend.shutdown().await;

        let is_fenced = fenced || fenced_flag.load(Ordering::Acquire);
        let writer_status = if is_fenced {
            WriterStatus::Fenced
        } else {
            WriterStatus::Quiescent
        };
        let _ = pool.release(slot_id, lease_id, writer_status).await;

        if !is_fenced {
            self.emit_assignment_event(
                &assignment_id,
                0,
                RemoteSessionEvent::Exited {
                    reason: exit_reason,
                },
            )
            .await;
        }

        self.state
            .lock()
            .unwrap()
            .assignments
            .remove(&assignment_id);
        self.push_inventory_update();
    }

    /// Bind a strictly scoped `0600` local Unix socket that accepts standard Protocol v2
    /// HTTP-over-UDS `POST /v2/rpc` requests and forwards ONLY `ControlTools` & `ControlCall`
    /// over `/v2/node` tagged with THIS `(assignment_id, lease_epoch)`.
    async fn spawn_assignment_control_proxy(
        self: &Arc<Self>,
        sock_path: PathBuf,
        assignment_id: String,
        lease_epoch: u64,
        launch_token: ReplLaunchId,
        cancel: CancellationToken,
    ) -> Result<(), String> {
        if let Some(parent) = sock_path.parent() {
            let meta = fs::symlink_metadata(parent)
                .map_err(|e| format!("stat control proxy dir '{}': {e}", parent.display()))?;
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(format!(
                    "refusing symlinked control proxy dir '{}'",
                    parent.display()
                ));
            }
        }
        let _ = fs::remove_file(&sock_path);
        let listener = UnixListener::bind(&sock_path).map_err(|e| {
            format!(
                "binding assignment control proxy '{}': {e}",
                sock_path.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Err(e) = fs::set_permissions(&sock_path, fs::Permissions::from_mode(0o600)) {
                let _ = fs::remove_file(&sock_path);
                return Err(format!("chmod 0600 '{}': {e}", sock_path.display()));
            }
        }

        let rt = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    res = listener.accept() => {
                        let Ok((stream, _)) = res else { break };
                        let rt_conn = Arc::clone(&rt);
                        let aid = assignment_id.clone();
                        let tok = launch_token.clone();
                        let conn_cancel = cancel.clone();
                        tokio::spawn(async move {
                            let service = service_fn(move |req: Request<Incoming>| {
                                let rt_req = Arc::clone(&rt_conn);
                                let aid_req = aid.clone();
                                let tok_req = tok.clone();
                                async move {
                                    Ok::<_, std::convert::Infallible>(
                                        handle_proxy_http(
                                            rt_req,
                                            aid_req,
                                            lease_epoch,
                                            tok_req,
                                            req,
                                        )
                                        .await,
                                    )
                                }
                            });
                            let conn = hyper::server::conn::http1::Builder::new()
                                .keep_alive(false)
                                .timer(hyper_util::rt::TokioTimer::new())
                                .header_read_timeout(Duration::from_secs(15))
                                .serve_connection(TokioIo::new(stream), service);
                            tokio::pin!(conn);
                            tokio::select! {
                                _ = conn_cancel.cancelled() => {}
                                _ = &mut conn => {}
                            }
                        });
                    }
                }
            }
            let _ = fs::remove_file(&sock_path);
        });
        Ok(())
    }

    async fn forward_control_request(
        &self,
        call_id: String,
        frame: WsNodeClientFrame,
    ) -> Result<Option<serde_json::Value>, String> {
        let (tx, rx) = oneshot::channel();
        let out_tx = {
            let mut st = self.state.lock().unwrap();
            let out = st
                .outbound_tx
                .clone()
                .ok_or_else(|| "worker is offline from Hub".to_owned())?;
            st.pending_control_calls.insert(call_id.clone(), tx);
            out
        };
        if out_tx.send(frame).await.is_err() {
            self.state
                .lock()
                .unwrap()
                .pending_control_calls
                .remove(&call_id);
            return Err("disconnected from Hub".into());
        }
        match tokio::time::timeout(CONTROL_CALL_TIMEOUT, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err("Hub control channel closed".into()),
            Err(_) => {
                self.state
                    .lock()
                    .unwrap()
                    .pending_control_calls
                    .remove(&call_id);
                Err("Hub control call timed out".into())
            }
        }
    }

    async fn shutdown_all_assignments(&self) {
        let items: Vec<(
            mpsc::UnboundedSender<AssignmentCmd>,
            CancellationToken,
            CancellationToken,
        )> = {
            let st = self.state.lock().unwrap();
            st.assignments
                .values()
                .map(|a| (a.cmd_tx.clone(), a.stop.clone(), a.proxy_cancel.clone()))
                .collect()
        };
        for (cmd_tx, stop, proxy_cancel) in items {
            proxy_cancel.cancel();
            stop.cancel();
            let _ = cmd_tx.send(AssignmentCmd::Stop);
        }
        // Wait briefly for assignments to release their slots cleanly.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !self.state.lock().unwrap().assignments.is_empty()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

struct StartAssignmentArgs {
    assignment_id: String,
    lease_epoch: u64,
    session_id: String,
    repo_key: RepoKey,
    base_ref: String,
    base_rev: Revision,
    reverse_bundle_transfer: Option<TransferGrant>,
    driver: String,
    model: Option<String>,
    guest: Option<Backend>,
    channel_id: Option<String>,
    system_prompt: Option<String>,
    _skills_snapshot: Vec<String>,
    initial_prompt: Option<String>,
}

enum StartSessionFailure {
    MissingBase(Vec<Revision>),
    Error(String),
}

fn verify_launch_token(provided: Option<&ReplLaunchId>, expected: &ReplLaunchId) -> bool {
    let Some(provided) = provided else {
        return false;
    };
    constant_time::verify_slices_are_equal(provided.0.as_bytes(), expected.0.as_bytes()).is_ok()
}

async fn handle_proxy_http(
    rt: Arc<WorkerRuntime>,
    assignment_id: String,
    lease_epoch: u64,
    expected_launch: ReplLaunchId,
    req: Request<Incoming>,
) -> Response<Full<Bytes>> {
    if req.method() != Method::POST || req.uri().path() != "/v2/rpc" {
        return json_rpc_response(
            StatusCode::NOT_FOUND,
            &DaemonResponse::Error {
                message: "Not found on worker control proxy".into(),
            },
        );
    }
    let body = match Limited::new(req.into_body(), MAX_NODE_FRAME_BYTES)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            let status = if err
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some()
            {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return json_rpc_response(
                status,
                &DaemonResponse::Error {
                    message: "RPC body unreadable or exceeds worker proxy limit".into(),
                },
            );
        }
    };
    let daemon_req: DaemonRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => {
            return json_rpc_response(
                StatusCode::BAD_REQUEST,
                &DaemonResponse::Error {
                    message: format!("invalid DaemonRequest: {e}"),
                },
            )
        }
    };

    let resp = match daemon_req {
        DaemonRequest::Ping => DaemonResponse::Pong {
            version: env!("CARGO_PKG_VERSION").to_owned(),
            pid: std::process::id(),
            languages: Vec::new(),
            drivers: Vec::new(),
            supervised: false,
        },
        DaemonRequest::ControlTools {
            launch,
            disabled_namespaces,
            ..
        } => {
            if !verify_launch_token(launch.as_ref(), &expected_launch) {
                return json_rpc_response(
                    StatusCode::FORBIDDEN,
                    &DaemonResponse::Error {
                        message: "unauthorized: invalid or missing CANT_REPL_LAUNCH token".into(),
                    },
                );
            }
            let call_id = format!("ctl_{}", uuid::Uuid::new_v4().simple());
            match rt
                .forward_control_request(
                    call_id.clone(),
                    WsNodeClientFrame::ControlToolsRequest {
                        call_id,
                        assignment_id,
                        lease_epoch,
                        disabled_namespaces,
                    },
                )
                .await
            {
                Ok(Some(val)) => match serde_json::from_value(val) {
                    Ok(tools) => DaemonResponse::ControlTools { tools },
                    Err(e) => DaemonResponse::Error {
                        message: format!("invalid ControlTools response: {e}"),
                    },
                },
                Ok(None) => DaemonResponse::ControlTools { tools: Vec::new() },
                Err(message) => DaemonResponse::Error { message },
            }
        }
        DaemonRequest::ControlCall {
            launch,
            disabled_namespaces,
            tool,
            arguments,
            ..
        } => {
            if !verify_launch_token(launch.as_ref(), &expected_launch) {
                return json_rpc_response(
                    StatusCode::FORBIDDEN,
                    &DaemonResponse::Error {
                        message: "unauthorized: invalid or missing CANT_REPL_LAUNCH token".into(),
                    },
                );
            }
            let call_id = format!("ctl_{}", uuid::Uuid::new_v4().simple());
            match rt
                .forward_control_request(
                    call_id.clone(),
                    WsNodeClientFrame::ControlCallRequest {
                        call_id,
                        assignment_id,
                        lease_epoch,
                        disabled_namespaces,
                        tool,
                        arguments,
                    },
                )
                .await
            {
                Ok(value) => DaemonResponse::ControlCall {
                    ok: true,
                    value,
                    error: None,
                },
                Err(error) => DaemonResponse::ControlCall {
                    ok: false,
                    value: None,
                    error: Some(error),
                },
            }
        }
        _ => {
            return json_rpc_response(
                StatusCode::FORBIDDEN,
                &DaemonResponse::Error {
                    message: "Operation is not permitted on worker node control proxy".into(),
                },
            );
        }
    };
    json_rpc_response(StatusCode::OK, &resp)
}

fn json_rpc_response(status: StatusCode, resp: &DaemonResponse) -> Response<Full<Bytes>> {
    let bytes = serde_json::to_vec(resp).unwrap_or_else(|_| b"{}".to_vec());
    let mut http_resp = Response::new(Full::new(Bytes::from(bytes)));
    *http_resp.status_mut() = status;
    http_resp.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    http_resp
}

fn choose_allow_option_id(req: &PermissionRequest) -> Option<String> {
    req.options
        .iter()
        .find(|o| {
            let lower = o.kind.as_deref().unwrap_or_default().to_ascii_lowercase();
            lower.contains("allow") || lower.contains("approve") || lower.contains("accept")
        })
        .or_else(|| req.options.first())
        .map(|o| o.option_id.clone())
}

fn rewrite_slot_base_ref(mut slot: SlotSummary, hub_refs: &HashMap<SlotId, String>) -> SlotSummary {
    let Some(logical) = hub_refs.get(&slot.id) else {
        return slot;
    };
    match &mut slot.state {
        SlotState::Leased { base_ref, .. } | SlotState::ReadyToLand { base_ref, .. }
            if crate::pool::cant_base_oid(base_ref).is_some() =>
        {
            *base_ref = logical.clone();
        }
        _ => {}
    }
    slot
}

async fn connect_tls_to_hub(
    cfg: &WorkerNodeConfig,
) -> Result<(TlsStream<TcpStream>, String, String, [u8; 32]), String> {
    let parsed = validate_hub_ws_url(&cfg.hub_url)?;
    let host = parsed
        .host_str()
        .ok_or_else(|| "hub_url missing host".to_owned())?
        .to_owned();
    let port = parsed
        .port_or_known_default()
        .ok_or_else(|| "hub_url missing port".to_owned())?;
    let trust = if cfg.trust_system_ca {
        ClientTlsTrust::WebPkiRoots
    } else {
        ClientTlsTrust::PinnedCertSha256(cfg.hub_tls_fingerprint()?)
    };
    let tls_cfg = build_client_config(trust, cfg.require_pq_kx)
        .map_err(|e| format!("building PQ-TLS client config: {e}"))?;
    let connector = TlsConnector::from(tls_cfg);
    let tcp = tokio::time::timeout(
        Duration::from_secs(15),
        TcpStream::connect((host.as_str(), port)),
    )
    .await
    .map_err(|_| format!("timed out connecting to {host}:{port}"))?
    .map_err(|e| format!("TCP connect {host}:{port}: {e}"))?;
    let _ = tcp.set_nodelay(true);

    let sni_host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let server_name = ServerName::try_from(sni_host.clone())
        .map_err(|e| format!("invalid TLS server name '{sni_host}': {e}"))?;
    let tls = tokio::time::timeout(Duration::from_secs(15), connector.connect(server_name, tcp))
        .await
        .map_err(|_| "PQ-TLS handshake timed out".to_owned())?
        .map_err(|e| format!("PQ-TLS handshake failed: {e}"))?;

    // Extract the live negotiated peer leaf certificate SHA-256 so both pinned certs AND
    // `trust_system_ca: true` CA-signed certs bind transcripts to the actual TLS peer certificate.
    let peer_tls_fp = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certs| certs.first())
        .map(|leaf| cert_sha256(leaf.as_ref()))
        .ok_or_else(|| "Hub TLS handshake presented no peer certificate".to_owned())?;

    let host_header = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let path = if parsed.path().is_empty() {
        "/v2/node".to_owned()
    } else {
        parsed.path().to_owned()
    };
    Ok((tls, host_header, path, peer_tls_fp))
}

async fn connect_node_ws(
    cfg: &WorkerNodeConfig,
) -> Result<(WebSocketStream<TlsStream<TcpStream>>, [u8; 32]), String> {
    let (tls, _host_header, _path, peer_tls_fp) = connect_tls_to_hub(cfg).await?;
    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_NODE_FRAME_BYTES);
    ws_cfg.max_frame_size = Some(MAX_NODE_FRAME_BYTES);
    let (ws, _) = tokio_tungstenite::client_async_with_config(&cfg.hub_url, tls, Some(ws_cfg))
        .await
        .map_err(|e| format!("WebSocket handshake to {} failed: {e}", cfg.hub_url))?;
    Ok((ws, peer_tls_fp))
}

#[allow(clippy::too_many_arguments)]
async fn complete_hub_challenge(
    ws: &mut WebSocketStream<TlsStream<TcpStream>>,
    cfg: &WorkerNodeConfig,
    kp: &HybridKeypair,
    hub_pk: &HybridPublicKey,
    tls_fp: &[u8; 32],
    client_nonce: &[u8; NONCE_LEN],
    capabilities: NodeCapabilities,
    repos: Vec<NodeRepoInventory>,
    active_assignments: Vec<NodeActiveAssignment>,
) -> Result<([u8; NONCE_LEN], Vec<ReconcileAction>), String> {
    let challenge = tokio::time::timeout(Duration::from_secs(15), recv_hub_frame(ws))
        .await
        .map_err(|_| "timed out waiting for Hub Challenge".to_owned())??;
    let WsNodeHubFrame::Challenge {
        hub_id,
        hub_nonce,
        conn_id,
        hub_ed25519_sig,
        hub_mldsa65_sig,
    } = challenge
    else {
        return Err(format!("expected Hub Challenge, got {challenge:?}"));
    };
    if hub_id != cfg.hub_id {
        return Err(format!(
            "Hub ID mismatch: expected {}, got {}",
            cfg.hub_id, hub_id
        ));
    }
    let hub_nonce_bytes: [u8; NONCE_LEN] = URL_SAFE_NO_PAD
        .decode(hub_nonce.as_bytes())
        .map_err(|e| format!("invalid hub_nonce: {e}"))?
        .try_into()
        .map_err(|_| "invalid hub_nonce length".to_owned())?;
    let hub_sig = HybridSignature {
        ed25519_sig: URL_SAFE_NO_PAD
            .decode(hub_ed25519_sig.as_bytes())
            .map_err(|e| format!("invalid hub_ed25519_sig: {e}"))?,
        mldsa65_sig: URL_SAFE_NO_PAD
            .decode(hub_mldsa65_sig.as_bytes())
            .map_err(|e| format!("invalid hub_mldsa65_sig: {e}"))?,
    };
    let t_hub = transcript_hub_challenge(
        &hub_id,
        &cfg.node_id,
        tls_fp,
        client_nonce,
        &hub_nonce_bytes,
        &conn_id,
    );
    verify_hybrid(hub_pk, &t_hub, &hub_sig)
        .map_err(|e| format!("Hub Challenge hybrid signature verification failed: {e}"))?;

    let t_node = transcript_node_auth(
        &hub_id,
        &cfg.node_id,
        tls_fp,
        client_nonce,
        &hub_nonce_bytes,
        &conn_id,
    );
    let node_sig = kp.sign(&t_node).map_err(|e| e.to_string())?;
    send_client_frame(
        ws,
        &WsNodeClientFrame::Authenticate {
            ed25519_sig: URL_SAFE_NO_PAD.encode(&node_sig.ed25519_sig),
            mldsa65_sig: URL_SAFE_NO_PAD.encode(&node_sig.mldsa65_sig),
            capabilities,
            repos,
            active_assignments,
        },
    )
    .await?;

    let ready = tokio::time::timeout(Duration::from_secs(15), recv_hub_frame(ws))
        .await
        .map_err(|_| "timed out waiting for Hub Ready".to_owned())??;
    match ready {
        WsNodeHubFrame::Ready { reconcile, .. } => Ok((hub_nonce_bytes, reconcile)),
        other => Err(format!("expected Hub Ready, got {other:?}")),
    }
}

async fn close_ws_cleanly(ws: &mut WebSocketStream<TlsStream<TcpStream>>) {
    let _ = ws.close(None).await;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(100), ws.next()).await {
            Ok(Some(Ok(_))) => continue,
            _ => break,
        }
    }
}

async fn send_client_frame(
    ws: &mut WebSocketStream<TlsStream<TcpStream>>,
    frame: &WsNodeClientFrame,
) -> Result<(), String> {
    let text = serde_json::to_string(frame).map_err(|e| e.to_string())?;
    ws.send(Message::Text(text.into()))
        .await
        .map_err(|e| format!("WS send failed: {e}"))
}

async fn recv_hub_frame(
    ws: &mut WebSocketStream<TlsStream<TcpStream>>,
) -> Result<WsNodeHubFrame, String> {
    loop {
        let Some(msg_res) = ws.next().await else {
            return Err("Hub closed WebSocket during handshake".into());
        };
        let msg = msg_res.map_err(|e| format!("WS read failed: {e}"))?;
        match msg {
            Message::Text(t) => {
                return serde_json::from_str(&t)
                    .map_err(|e| format!("invalid Hub WS JSON frame: {e}"));
            }
            Message::Ping(p) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Message::Pong(_) => continue,
            Message::Close(_) => return Err("Hub closed WebSocket".into()),
            _ => return Err("unexpected non-text WS frame".into()),
        }
    }
}

async fn send_rpc_result(
    tx: &mpsc::Sender<WsNodeClientFrame>,
    req_id: String,
    res: Result<Option<serde_json::Value>, String>,
) {
    let frame = match res {
        Ok(value) => WsNodeClientFrame::RpcResult {
            req_id,
            ok: true,
            value,
            error: None,
        },
        Err(error) => WsNodeClientFrame::RpcResult {
            req_id,
            ok: false,
            value: None,
            error: Some(error),
        },
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), tx.send(frame)).await;
}

fn validate_transfer_url_path(path: &str) -> Result<(), String> {
    let Some(rest) = path.strip_prefix("/v2/node/transfers/") else {
        return Err("transfer grant url_path must start with /v2/node/transfers/".into());
    };
    if rest.is_empty()
        || rest.len() > 128
        || !rest
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("transfer grant url_path contains invalid transfer id".into());
    }
    Ok(())
}

/// Stream-upload a landing bundle to Hub `POST /v2/node/transfers/<id>` over PQ-TLS without
/// buffering the entire bundle in memory.
async fn upload_bundle_to_hub(
    cfg: &WorkerNodeConfig,
    grant: &TransferGrant,
    bundle_path: &Path,
    sha256: &[u8; 32],
    byte_len: u64,
) -> Result<(), String> {
    let _ = hub_http_origin(&cfg.hub_url)?;
    validate_transfer_url_path(&grant.url_path)?;
    let file = tokio::fs::File::open(bundle_path)
        .await
        .map_err(|e| format!("opening bundle for upload: {e}"))?;
    let meta = file
        .metadata()
        .await
        .map_err(|e| format!("stat bundle for upload: {e}"))?;
    if !meta.is_file() || meta.len() != byte_len {
        return Err("bundle size changed before upload".into());
    }

    let (tls, host_header, _, _) = connect_tls_to_hub(cfg).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(|e| format!("HTTP/1.1 transfer handshake failed: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let stream = futures_util::stream::try_unfold(
        (file, byte_len),
        |(mut file, mut remaining)| async move {
            use tokio::io::AsyncReadExt;
            if remaining == 0 {
                return Ok::<_, std::io::Error>(None);
            }
            let want = (remaining as usize).min(64 * 1024);
            let mut buf = vec![0u8; want];
            let n = file.read(&mut buf).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "bundle truncated during upload",
                ));
            }
            buf.truncate(n);
            remaining -= n as u64;
            Ok(Some((Frame::data(Bytes::from(buf)), (file, remaining))))
        },
    );

    let req = Request::builder()
        .method(Method::POST)
        .uri(&grant.url_path)
        .header(header::HOST, &host_header)
        .header(header::AUTHORIZATION, format!("Bearer {}", grant.token))
        .header(header::CONTENT_LENGTH, byte_len)
        .header(HEADER_TRANSFER_SHA256, encode_hex_32(sha256))
        .body(StreamBody::new(stream))
        .map_err(|e| e.to_string())?;

    let resp = tokio::time::timeout(TRANSFER_HTTP_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| "bundle upload timed out".to_owned())?
        .map_err(|e| format!("bundle upload failed: {e}"))?;

    let status = resp.status();
    let body = tokio::time::timeout(
        TRANSFER_HTTP_TIMEOUT,
        Limited::new(resp.into_body(), 16 * 1024).collect(),
    )
    .await
    .map_err(|_| "timed out reading Hub bundle upload response".to_owned())?
    .map(|b| b.to_bytes())
    .unwrap_or_default();
    if status != StatusCode::OK {
        return Err(format!(
            "Hub rejected bundle upload ({status}): {}",
            String::from_utf8_lossy(&body).trim()
        ));
    }
    Ok(())
}

/// Stream-download a reverse delta bundle from Hub `GET /v2/node/transfers/<id>` over PQ-TLS,
/// enforcing `grant.max_bytes` and exact constant-time SHA-256 verification.
async fn download_bundle_from_hub(
    cfg: &WorkerNodeConfig,
    grant: &TransferGrant,
    dest_path: &Path,
) -> Result<[u8; 32], String> {
    let _ = hub_http_origin(&cfg.hub_url)?;
    validate_transfer_url_path(&grant.url_path)?;
    let (tls, host_header, _, _) = connect_tls_to_hub(cfg).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(|e| format!("HTTP/1.1 download handshake failed: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(Method::GET)
        .uri(&grant.url_path)
        .header(header::HOST, &host_header)
        .header(header::AUTHORIZATION, format!("Bearer {}", grant.token))
        .body(Full::new(Bytes::new()))
        .map_err(|e| e.to_string())?;

    let resp = tokio::time::timeout(TRANSFER_HTTP_TIMEOUT, sender.send_request(req))
        .await
        .map_err(|_| "reverse bundle download timed out".to_owned())?
        .map_err(|e| format!("reverse bundle download failed: {e}"))?;
    if resp.status() != StatusCode::OK {
        return Err(format!(
            "Hub rejected reverse bundle download ({})",
            resp.status()
        ));
    }

    let expected_sha = grant
        .expected_sha256
        .as_deref()
        .or_else(|| {
            resp.headers()
                .get(HEADER_TRANSFER_SHA256)
                .and_then(|v| v.to_str().ok())
        })
        .ok_or_else(|| "missing expected SHA-256 for reverse bundle".to_owned())
        .and_then(|hex| decode_hex_32(hex.trim()).map_err(|e| e.to_string()))?;

    let max_bytes = grant.max_bytes.min(DEFAULT_MAX_BUNDLE_BYTES);
    let mut opts = tokio::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        opts.mode(0o600);
    }
    let mut file = opts
        .open(dest_path)
        .await
        .map_err(|e| format!("creating download file: {e}"))?;

    let mut body = resp.into_body();
    let mut hasher = Sha256::new();
    let mut total = 0u64;
    while let Some(frame_res) = tokio::time::timeout(Duration::from_secs(30), body.frame())
        .await
        .map_err(|_| "timed out reading reverse bundle stream".to_owned())?
    {
        let frame = frame_res.map_err(|e| format!("reverse bundle stream error: {e}"))?;
        if let Ok(data) = frame.into_data() {
            total = total.saturating_add(data.len() as u64);
            if total > max_bytes {
                return Err("reverse bundle download exceeded max_bytes".into());
            }
            hasher.update(&data);
            file.write_all(&data)
                .await
                .map_err(|e| format!("writing downloaded bundle: {e}"))?;
        }
    }
    file.sync_all()
        .await
        .map_err(|e| format!("syncing downloaded bundle: {e}"))?;
    drop(file);

    let digest = hasher.finalize();
    let mut actual_sha = [0u8; 32];
    actual_sha.copy_from_slice(&digest);
    if constant_time::verify_slices_are_equal(&actual_sha, &expected_sha).is_err() {
        return Err("downloaded reverse bundle SHA-256 mismatch".into());
    }
    Ok(actual_sha)
}

async fn git_has_commit(git_dir: &Path, rev: &Revision) -> bool {
    let out = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .arg("--git-dir")
        .arg(git_dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "cat-file",
            "-e",
            "--end-of-options",
            &format!("{}^{{commit}}", rev.0),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
    matches!(out, Ok(s) if s.success())
}

async fn safe_git_fetch_origin(git_dir: &Path) -> Result<(), String> {
    let mut cmd = Command::new("git");
    cmd.env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .arg("--git-dir")
        .arg(git_dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "protocol.ext.allow=never",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "submodule.recurse=false",
            "fetch",
            "--no-tags",
            "origin",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let _ = tokio::time::timeout(GIT_FETCH_TIMEOUT, cmd.status()).await;
    Ok(())
}

async fn collect_local_tips(
    repo_path: &Path,
    git_dir: &Path,
    vcs: Vcs,
    limit: usize,
) -> Vec<Revision> {
    let mut tips = Vec::new();
    if vcs == Vcs::Jj {
        if let Ok(jj_home) = tempfile::Builder::new().prefix("cant-jj-tips-").tempdir() {
            let out = Command::new("jj")
                .current_dir(repo_path)
                .env("JJ_CONFIG", "/dev/null")
                .env("HOME", jj_home.path())
                .env("XDG_CONFIG_HOME", jj_home.path().join("config"))
                .args([
                    "--no-pager",
                    "--color=never",
                    "--ignore-working-copy",
                    "log",
                    "--no-graph",
                    "--limit",
                    &limit.to_string(),
                    "-r",
                    "heads(all()) & ~root()",
                    "-T",
                    "commit_id ++ \"\n\"",
                ])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .output()
                .await;
            if let Ok(out) = out {
                if out.status.success() {
                    for line in String::from_utf8_lossy(&out.stdout).lines() {
                        let oid = line.trim();
                        if matches!(oid.len(), 40 | 64)
                            && oid.bytes().all(|b| b.is_ascii_hexdigit())
                        {
                            let rev = Revision(oid.to_owned());
                            if !tips.contains(&rev) && tips.len() < limit {
                                tips.push(rev);
                            }
                        }
                    }
                }
            }
        }
    }
    let out = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .arg("--git-dir")
        .arg(git_dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "for-each-ref",
            &format!("--count={limit}"),
            "--sort=-committerdate",
            "--format=%(objectname)",
            "refs/heads",
            "refs/cant/bases",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .await;
    if let Ok(out) = out {
        if out.status.success() {
            for line in String::from_utf8_lossy(&out.stdout).lines() {
                let oid = line.trim();
                if matches!(oid.len(), 40 | 64) && oid.bytes().all(|b| b.is_ascii_hexdigit()) {
                    let rev = Revision(oid.to_owned());
                    if !tips.contains(&rev) && tips.len() < limit {
                        tips.push(rev);
                    }
                }
            }
        }
    }
    tips
}

async fn ensure_cant_base_ref(git_dir: &Path, rev: &Revision) -> Result<(), String> {
    if !is_valid_commit_oid(&rev.0) {
        return Err(format!("invalid base_rev commit OID '{}'", rev.0));
    }
    let full_ref = format!("refs/cant/bases/{}", rev.0);
    let out = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .arg("--git-dir")
        .arg(git_dir)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "update-ref",
            &full_ref,
            &rev.0,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .await
        .map_err(|e| format!("updating {full_ref}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "failed updating {full_ref}: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(())
}
