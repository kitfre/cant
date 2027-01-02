//! Dedicated PQ-TLS HTTP/1.1 + WebSocket listener for distributed worker nodes (`nodeListen`).
//!
//! Strictly isolated from local-admin `/v2/rpc`, `/v2/ws`, and `/v2/health`: exposes ONLY
//! - `GET /v2/node` (RFC 6455 WebSocket upgrade, max 256 KiB frame size)
//! - `POST /v2/node/transfers/<transfer_id>` (single-use Node -> Hub landing bundle upload)
//! - `GET /v2/node/transfers/<transfer_id>` (single-use Hub -> Node reverse delta download)
//!
//! Every other path returns `404 Not Found`.

use crate::node::hub::NodeHub;
use crate::node::tls::{build_server_config, HubTlsMaterial};
use crate::node::transfers::{empty_body, text_response, NodeBody, TransferStore};
use base64::Engine as _;
use http::{header, Method, Request, Response, StatusCode};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use sha1::{Digest as _, Sha1};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::CancellationToken;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Maximum concurrent inbound TCP/TLS connections handled by `nodeListen`.
const MAX_CONCURRENT_NODE_CONNS: usize = 128;

/// Pre-auth HTTP/1.1 header read deadline to defeat slowloris connections.
const HTTP_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);

/// Strict control-plane WebSocket frame size cap (256 KiB).
pub const MAX_NODE_FRAME_BYTES: usize = 256 * 1024;

/// Running PQ-TLS node listener handle.
pub struct NodeServerHandle {
    pub local_addr: SocketAddr,
    pub task: tokio::task::JoinHandle<()>,
}

/// Bind and spawn the dedicated PQ-TLS `/v2/node` + `/v2/node/transfers/*` server.
pub async fn spawn_node_server(
    listen_addr: SocketAddr,
    tls_material: &HubTlsMaterial,
    require_pq_kx: bool,
    hub: Arc<NodeHub>,
    shutdown: CancellationToken,
) -> Result<NodeServerHandle, String> {
    let server_cfg = build_server_config(tls_material, require_pq_kx)
        .map_err(|e| format!("Failed building PQ-TLS ServerConfig for nodeListen: {e}"))?;
    let acceptor = TlsAcceptor::from(server_cfg);
    let listener = TcpListener::bind(listen_addr)
        .await
        .map_err(|e| format!("Failed binding nodeListen on {listen_addr}: {e}"))?;
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("Failed querying nodeListen local_addr: {e}"))?;
    hub.set_bound_addr(local_addr);

    let conn_sem = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_NODE_CONNS));
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => break,
                res = listener.accept() => {
                    match res {
                        Ok((tcp, _peer)) => {
                            let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                                drop(tcp);
                                continue;
                            };
                            let _ = tcp.set_nodelay(true);
                            let acc = acceptor.clone();
                            let h = Arc::clone(&hub);
                            let stop = shutdown.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let tls = match tokio::time::timeout(
                                    Duration::from_secs(15),
                                    acc.accept(tcp),
                                ).await {
                                    Ok(Ok(stream)) => stream,
                                    _ => return,
                                };
                                serve_tls_connection(tls, h, stop).await;
                            });
                        }
                        Err(e) => {
                            eprintln!("[cantd] nodeListen accept error: {e}");
                        }
                    }
                }
            }
        }
    });

    Ok(NodeServerHandle { local_addr, task })
}

async fn serve_tls_connection<I>(io: I, hub: Arc<NodeHub>, shutdown: CancellationToken)
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let svc_hub = Arc::clone(&hub);
    let svc_stop = shutdown.clone();
    let service = service_fn(move |req: Request<Incoming>| {
        let h = Arc::clone(&svc_hub);
        let st = svc_stop.clone();
        async move { Ok::<_, std::convert::Infallible>(route_node_http(req, h, st).await) }
    });

    // keep_alive(true) is required by hyper so 101 Switching Protocols preserves
    // `Connection: Upgrade`; non-WS responses explicitly set `Connection: close`.
    let conn = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HTTP_HEADER_READ_TIMEOUT)
        .keep_alive(true)
        .serve_connection(TokioIo::new(io), service)
        .with_upgrades();
    tokio::pin!(conn);
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {
            conn.as_mut().graceful_shutdown();
            let _ = tokio::time::timeout(Duration::from_millis(250), conn).await;
        }
        _ = &mut conn => {}
    }
}

async fn route_node_http(
    req: Request<Incoming>,
    hub: Arc<NodeHub>,
    shutdown: CancellationToken,
) -> Response<NodeBody> {
    let path = req.uri().path().to_owned();
    let method = req.method().clone();

    if path == "/v2/node" {
        if method != Method::GET {
            return text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
        }
        return handle_node_ws_upgrade(req, hub, shutdown);
    }

    if let Some(transfer_id) = path.strip_prefix("/v2/node/transfers/") {
        if transfer_id.is_empty()
            || transfer_id.contains('/')
            || transfer_id.len() > 128
            || !transfer_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return text_response(StatusCode::BAD_REQUEST, "invalid transfer id");
        }
        let transfers: Arc<TransferStore> = hub.transfers();
        return match method {
            Method::POST => {
                let headers = req.headers().clone();
                transfers
                    .handle_upload(transfer_id, &headers, req.into_body())
                    .await
            }
            Method::GET => {
                let headers = req.headers().clone();
                transfers.handle_download(transfer_id, &headers).await
            }
            _ => text_response(StatusCode::METHOD_NOT_ALLOWED, "method not allowed"),
        };
    }

    // Strictly isolated: /v2/rpc, /v2/ws, /v2/health, and all other paths are unreachable here.
    text_response(StatusCode::NOT_FOUND, "not found")
}

fn header_contains_token(req: &Request<Incoming>, name: header::HeaderName, token: &str) -> bool {
    req.headers()
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .any(|part| part.trim().eq_ignore_ascii_case(token))
}

fn ws_accept_key(key: &str) -> String {
    let mut sha1 = Sha1::new();
    sha1.update(key.as_bytes());
    sha1.update(WS_GUID.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(sha1.finalize())
}

fn handle_node_ws_upgrade(
    req: Request<Incoming>,
    hub: Arc<NodeHub>,
    shutdown: CancellationToken,
) -> Response<NodeBody> {
    if !header_contains_token(&req, header::UPGRADE, "websocket")
        || !header_contains_token(&req, header::CONNECTION, "upgrade")
    {
        return text_response(
            StatusCode::UPGRADE_REQUIRED,
            "GET /v2/node requires WebSocket upgrade",
        );
    }
    let version_ok = req
        .headers()
        .get("Sec-WebSocket-Version")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == "13");
    if !version_ok {
        return text_response(
            StatusCode::BAD_REQUEST,
            "Sec-WebSocket-Version: 13 required",
        );
    }
    let Some(ws_key) = req
        .headers()
        .get("Sec-WebSocket-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return text_response(StatusCode::BAD_REQUEST, "missing Sec-WebSocket-Key");
    };

    let accept = ws_accept_key(&ws_key);
    let upgrade_future = hyper::upgrade::on(req);
    tokio::spawn(async move {
        let Ok(upgraded) = upgrade_future.await else {
            return;
        };
        let mut cfg = WebSocketConfig::default();
        cfg.max_message_size = Some(MAX_NODE_FRAME_BYTES);
        cfg.max_frame_size = Some(MAX_NODE_FRAME_BYTES);
        let ws =
            WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(cfg)).await;
        hub.handle_ws_connection(ws, shutdown).await;
    });

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header("Sec-WebSocket-Accept", accept)
        .body(empty_body())
        .expect("valid WS 101 response")
}
