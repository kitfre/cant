//! Single-use, transfer-bound bulk HTTP plane (`/v2/node/transfers/<transfer_id>`) for
//! Node -> Hub landing bundles (`POST`) and Hub -> Node reverse delta bundles (`GET`).
//!
//! Security invariants:
//! - Every grant carries a fresh 32-byte CSPRNG bearer token compared in constant time.
//! - Grants are strictly single-use, direction-bound (`Upload` vs `Download`), node-bound,
//!   and time-limited (default 5 minutes).
//! - Revoking `node_id` immediately invalidates every pending grant for that node and fails
//!   in-flight waiters.
//! - Uploads require fixed `Content-Length <= max_bytes` (rejecting missing length with 411 and
//!   oversize with 413), a 30s per-chunk idle timeout, private `0700` temp storage, and exact
//!   constant-time `X-Cant-Transfer-Sha256` verification.

use crate::node::crypto::{decode_hex_32, encode_hex_32, random_bytes_32};
use crate::now_ms;
use aws_lc_rs::constant_time;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use bytes::Bytes;
use cant_protocol::daemon::{NodeId, TransferDirection, TransferGrant};
use http::{header, HeaderMap, HeaderName, HeaderValue, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

/// Boxed HTTP response body used by the dedicated PQ-TLS node server (supports both small
/// static responses and chunk-streamed bundle downloads without buffering 64 MiB in RAM).
pub type NodeBody = BoxBody<Bytes, std::io::Error>;

const DOWNLOAD_CHUNK_BYTES: usize = 64 * 1024;

/// Default single-use transfer grant lifetime (5 minutes).
pub const DEFAULT_TRANSFER_TTL: Duration = Duration::from_secs(5 * 60);

/// Per-frame idle timeout while streaming a bundle upload (30 seconds).
pub const TRANSFER_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Header carrying the lowercase 64-char hex SHA-256 of the bundle body.
pub const HEADER_TRANSFER_SHA256: &str = "x-cant-transfer-sha256";

/// Verified bundle uploaded into a private `0700` temporary directory.
pub struct UploadedTransfer {
    pub path: PathBuf,
    pub sha256: [u8; 32],
    pub byte_len: u64,
    pub _temp_dir: tempfile::TempDir,
}

enum StoredGrant {
    Upload {
        node_id: NodeId,
        token: [u8; 32],
        max_bytes: u64,
        expires_at_ms: u64,
        tx: oneshot::Sender<UploadedTransfer>,
    },
    Download {
        node_id: NodeId,
        token: [u8; 32],
        path: PathBuf,
        sha256: [u8; 32],
        byte_len: u64,
        expires_at_ms: u64,
        _temp_dir: tempfile::TempDir,
    },
}

impl StoredGrant {
    fn node_id(&self) -> &NodeId {
        match self {
            Self::Upload { node_id, .. } | Self::Download { node_id, .. } => node_id,
        }
    }

    fn token(&self) -> &[u8; 32] {
        match self {
            Self::Upload { token, .. } | Self::Download { token, .. } => token,
        }
    }

    fn expires_at_ms(&self) -> u64 {
        match self {
            Self::Upload { expires_at_ms, .. } | Self::Download { expires_at_ms, .. } => {
                *expires_at_ms
            }
        }
    }

    fn direction(&self) -> TransferDirection {
        match self {
            Self::Upload { .. } => TransferDirection::Upload,
            Self::Download { .. } => TransferDirection::Download,
        }
    }
}

#[derive(Default)]
pub struct TransferStore {
    grants: Mutex<HashMap<String, StoredGrant>>,
}

impl TransferStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Mint a single-use `Upload` grant (`POST /v2/node/transfers/<id>`).
    pub fn mint_upload(
        &self,
        node_id: NodeId,
        max_bytes: u64,
        ttl: Duration,
    ) -> Result<(TransferGrant, oneshot::Receiver<UploadedTransfer>), String> {
        let token = random_bytes_32().map_err(|e| e.to_string())?;
        let transfer_id = format!("tx_{}", uuid::Uuid::new_v4().simple());
        let now = now_ms();
        let expires_at_ms = now.saturating_add(ttl.as_millis() as u64);
        let (tx, rx) = oneshot::channel();

        {
            let mut guard = self.grants.lock().unwrap();
            prune_expired_locked(&mut guard, now);
            guard.insert(
                transfer_id.clone(),
                StoredGrant::Upload {
                    node_id,
                    token,
                    max_bytes,
                    expires_at_ms,
                    tx,
                },
            );
        }

        Ok((
            TransferGrant {
                url_path: format!("/v2/node/transfers/{transfer_id}"),
                transfer_id,
                direction: TransferDirection::Upload,
                token: URL_SAFE_NO_PAD.encode(token),
                max_bytes,
                expected_sha256: None,
                expires_at_ms,
            },
            rx,
        ))
    }

    /// Mint a single-use `Download` grant (`GET /v2/node/transfers/<id>`).
    pub fn mint_download(
        &self,
        node_id: NodeId,
        path: PathBuf,
        sha256: [u8; 32],
        byte_len: u64,
        temp_dir: tempfile::TempDir,
        ttl: Duration,
    ) -> Result<TransferGrant, String> {
        let token = random_bytes_32().map_err(|e| e.to_string())?;
        let transfer_id = format!("tx_{}", uuid::Uuid::new_v4().simple());
        let now = now_ms();
        let expires_at_ms = now.saturating_add(ttl.as_millis() as u64);

        {
            let mut guard = self.grants.lock().unwrap();
            prune_expired_locked(&mut guard, now);
            guard.insert(
                transfer_id.clone(),
                StoredGrant::Download {
                    node_id,
                    token,
                    path,
                    sha256,
                    byte_len,
                    expires_at_ms,
                    _temp_dir: temp_dir,
                },
            );
        }

        Ok(TransferGrant {
            url_path: format!("/v2/node/transfers/{transfer_id}"),
            transfer_id,
            direction: TransferDirection::Download,
            token: URL_SAFE_NO_PAD.encode(token),
            max_bytes: byte_len,
            expected_sha256: Some(encode_hex_32(&sha256)),
            expires_at_ms,
        })
    }

    /// Immediately invalidate all pending upload/download grants for `node_id`.
    pub fn invalidate_for_node(&self, node_id: &NodeId) {
        let mut guard = self.grants.lock().unwrap();
        guard.retain(|_, g| g.node_id() != node_id);
    }

    /// Remove a single grant by ID (e.g. if the caller timed out waiting for upload).
    pub fn cancel(&self, transfer_id: &str) {
        let mut guard = self.grants.lock().unwrap();
        guard.remove(transfer_id);
    }

    /// Authenticate and atomically consume a grant iff the ID, direction, expiry, and Bearer token
    /// all match. Wrong Bearer tokens return 401/403 WITHOUT consuming a valid unexpired grant.
    fn take_authenticated_grant(
        &self,
        transfer_id: &str,
        expected_dir: TransferDirection,
        headers: &HeaderMap,
    ) -> Result<StoredGrant, (StatusCode, &'static str)> {
        let Some(provided_token) = parse_bearer_token_32(headers) else {
            return Err((
                StatusCode::UNAUTHORIZED,
                "missing or malformed bearer transfer token",
            ));
        };

        let now = now_ms();
        let mut guard = self.grants.lock().unwrap();
        let Some(entry) = guard.get(transfer_id) else {
            return Err((
                StatusCode::FORBIDDEN,
                "unknown, consumed, or revoked transfer grant",
            ));
        };
        if entry.expires_at_ms() <= now {
            guard.remove(transfer_id);
            return Err((StatusCode::FORBIDDEN, "transfer grant expired"));
        }
        if entry.direction() != expected_dir {
            return Err((StatusCode::FORBIDDEN, "transfer direction mismatch"));
        }
        if constant_time::verify_slices_are_equal(&provided_token, entry.token()).is_err() {
            return Err((StatusCode::UNAUTHORIZED, "invalid transfer token"));
        }
        Ok(guard.remove(transfer_id).expect("checked entry exists"))
    }

    /// Handle `POST /v2/node/transfers/<transfer_id>`.
    pub async fn handle_upload(
        &self,
        transfer_id: &str,
        headers: &HeaderMap,
        mut body: Incoming,
    ) -> Response<NodeBody> {
        let grant =
            match self.take_authenticated_grant(transfer_id, TransferDirection::Upload, headers) {
                Ok(g) => g,
                Err((status, msg)) => return text_response(status, msg),
            };
        let StoredGrant::Upload { max_bytes, tx, .. } = grant else {
            unreachable!("direction validated");
        };

        // Require fixed Content-Length (no unbounded chunked uploads).
        let Some(declared_len) = headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        else {
            return text_response(
                StatusCode::LENGTH_REQUIRED,
                "Content-Length header is required",
            );
        };
        if declared_len > max_bytes {
            return text_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "bundle upload exceeds transfer max_bytes",
            );
        }

        // Require exact X-Cant-Transfer-Sha256 header.
        let Some(expected_sha256) = headers
            .get(HEADER_TRANSFER_SHA256)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| decode_hex_32(s.trim()).ok())
        else {
            return text_response(
                StatusCode::BAD_REQUEST,
                "missing or invalid X-Cant-Transfer-Sha256 header",
            );
        };

        // Create private 0700 temp directory + 0600 file.
        let temp_dir = match tempfile::Builder::new().prefix("cant-upload-").tempdir() {
            Ok(d) => d,
            Err(_) => {
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to allocate temp dir",
                )
            }
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(temp_dir.path(), fs::Permissions::from_mode(0o700));
        }
        let bundle_path = temp_dir.path().join("upload.bundle");
        let mut opts = tokio::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            opts.mode(0o600);
        }
        let mut file = match opts.open(&bundle_path).await {
            Ok(f) => f,
            Err(_) => {
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "failed to create upload file",
                )
            }
        };

        let mut hasher = Sha256::new();
        let mut received = 0u64;
        loop {
            let next_frame = match tokio::time::timeout(TRANSFER_IDLE_TIMEOUT, body.frame()).await {
                Ok(frame) => frame,
                Err(_) => {
                    return text_response(
                        StatusCode::REQUEST_TIMEOUT,
                        "bundle upload timed out waiting for data",
                    );
                }
            };
            let Some(frame_res) = next_frame else {
                break;
            };
            let frame = match frame_res {
                Ok(f) => f,
                Err(_) => return text_response(StatusCode::BAD_REQUEST, "truncated upload stream"),
            };
            if let Ok(data) = frame.into_data() {
                received = received.saturating_add(data.len() as u64);
                if received > max_bytes || received > declared_len {
                    return text_response(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "upload exceeded declared or allowed byte limit",
                    );
                }
                hasher.update(&data);
                if file.write_all(&data).await.is_err() {
                    return text_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "failed writing uploaded bundle",
                    );
                }
            }
        }
        if received != declared_len {
            return text_response(
                StatusCode::BAD_REQUEST,
                "upload byte count did not match Content-Length",
            );
        }
        if file.sync_all().await.is_err() {
            return text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "failed flushing uploaded bundle",
            );
        }
        drop(file);

        let digest = hasher.finalize();
        let mut actual_sha256 = [0u8; 32];
        actual_sha256.copy_from_slice(&digest);
        if constant_time::verify_slices_are_equal(&actual_sha256, &expected_sha256).is_err() {
            return text_response(
                StatusCode::BAD_REQUEST,
                "uploaded bundle SHA-256 does not match X-Cant-Transfer-Sha256",
            );
        }

        let uploaded = UploadedTransfer {
            path: bundle_path,
            sha256: actual_sha256,
            byte_len: received,
            _temp_dir: temp_dir,
        };
        if tx.send(uploaded).is_err() {
            return text_response(StatusCode::GONE, "transfer waiter closed");
        }
        text_response(StatusCode::OK, "ok")
    }

    /// Handle `GET /v2/node/transfers/<transfer_id>` by streaming chunks off disk with a
    /// bounded 30s per-chunk backpressure timeout (never buffering 64 MiB into RAM).
    pub async fn handle_download(
        &self,
        transfer_id: &str,
        headers: &HeaderMap,
    ) -> Response<NodeBody> {
        let grant = match self.take_authenticated_grant(
            transfer_id,
            TransferDirection::Download,
            headers,
        ) {
            Ok(g) => g,
            Err((status, msg)) => return text_response(status, msg),
        };
        let StoredGrant::Download {
            path,
            sha256,
            byte_len,
            _temp_dir,
            ..
        } = grant
        else {
            unreachable!("direction validated");
        };

        let mut file = match tokio::fs::File::open(&path).await {
            Ok(f) => f,
            Err(_) => {
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "staged reverse bundle unavailable",
                )
            }
        };
        let meta_len = match file.metadata().await {
            Ok(m) if m.is_file() => m.len(),
            _ => {
                return text_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "staged reverse bundle unavailable",
                )
            }
        };
        if meta_len != byte_len {
            return text_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "staged reverse bundle length mismatch",
            );
        }

        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tokio::spawn(async move {
            // Keep the staged temp directory alive until streaming finishes or aborts.
            let _keep_dir = _temp_dir;
            let mut remaining = byte_len;
            let mut buf = vec![0u8; DOWNLOAD_CHUNK_BYTES];
            while remaining > 0 {
                let to_read = (remaining as usize).min(buf.len());
                match file.read(&mut buf[..to_read]).await {
                    Ok(0) => {
                        let _ = tx
                            .send(Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "staged reverse bundle truncated",
                            )))
                            .await;
                        return;
                    }
                    Ok(n) => {
                        remaining -= n as u64;
                        let chunk = Bytes::copy_from_slice(&buf[..n]);
                        match tokio::time::timeout(
                            TRANSFER_IDLE_TIMEOUT,
                            tx.send(Ok(Frame::data(chunk))),
                        )
                        .await
                        {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) => return,
                            Err(_) => {
                                let _ = tx.try_send(Err(std::io::Error::new(
                                    std::io::ErrorKind::TimedOut,
                                    "bundle download stalled waiting for peer",
                                )));
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                }
            }
        });

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let body: NodeBody = StreamBody::new(stream).boxed();
        let mut resp = Response::new(body);
        *resp.status_mut() = StatusCode::OK;
        let hdrs = resp.headers_mut();
        hdrs.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        hdrs.insert(
            header::CONTENT_LENGTH,
            HeaderValue::from_str(&byte_len.to_string()).unwrap(),
        );
        hdrs.insert(
            HeaderName::from_static(HEADER_TRANSFER_SHA256),
            HeaderValue::from_str(&encode_hex_32(&sha256)).unwrap(),
        );
        hdrs.insert(header::CONNECTION, HeaderValue::from_static("close"));
        resp
    }
}

fn prune_expired_locked(grants: &mut HashMap<String, StoredGrant>, now: u64) {
    grants.retain(|_, g| g.expires_at_ms() > now);
}

fn parse_bearer_token_32(headers: &HeaderMap) -> Option<[u8; 32]> {
    let raw = headers.get(header::AUTHORIZATION)?.to_str().ok()?.trim();
    let token_str = raw.strip_prefix("Bearer ")?.trim();
    let decoded = URL_SAFE_NO_PAD.decode(token_str.as_bytes()).ok()?;
    decoded.try_into().ok()
}

pub(crate) fn empty_body() -> NodeBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed()
}

pub(crate) fn text_response(status: StatusCode, body: &'static str) -> Response<NodeBody> {
    let bytes = Bytes::from_static(body.as_bytes());
    let len = bytes.len();
    let mut resp = Response::new(Full::new(bytes).map_err(|never| match never {}).boxed());
    *resp.status_mut() = status;
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    hdrs.insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&len.to_string()).unwrap(),
    );
    hdrs.insert(header::CONNECTION, HeaderValue::from_static("close"));
    resp
}
