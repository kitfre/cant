//! Protocol v2 unified HTTP/1.1 + RFC 6455 WebSocket server over UDS and loopback TCP.
//!
//! Serves `GET /v2/health`, `POST /v2/rpc`, and `GET /v2/ws` identically on both
//! Unix domain sockets and opt-in loopback TCP listeners. Always emits fixed
//! `Content-Length` responses (never `Transfer-Encoding: chunked`).

use super::event_log::{EventLog, LiveEntry, SyncFilter};
use super::idempotency::{BeginOutcome, IdempotencyStore};
use super::{MAX_MESSAGE_BYTES, WS_PING_INTERVAL};
use crate::daemon::{
    attach_adapter_connection, dispatch_rpc, encode_daemon_response, encode_ws_frame,
    rollback_undelivered_response, unstamped_adapter_frame, AdapterConnection, ReplySocketCleanup,
};
use crate::repl::ReplManager;

use base64::Engine as _;
use bytes::Bytes;
use cant_protocol::daemon::{
    DaemonEvent, DaemonRequest, DaemonResponse, HealthResponse, ResyncReason, WsClientFrame,
    WsServerFrame, PROTOCOL_V2,
};
use futures_util::{SinkExt, StreamExt};
use http::{header, Method, Request, Response, StatusCode};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use sha1::{Digest as _, Sha1};
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tokio_util::sync::CancellationToken;
use tokio_util::task::task_tracker::TaskTrackerToken;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

pub struct ServerState {
    pub manager: Arc<ReplManager>,
    pub notifier: Arc<crate::systemd::Notifier>,
    pub event_log: Arc<EventLog>,
    pub idempotency: Arc<IdempotencyStore>,
    pub shutdown: CancellationToken,
}

impl ServerState {
    pub fn new(
        manager: Arc<ReplManager>,
        notifier: Arc<crate::systemd::Notifier>,
        event_log: Arc<EventLog>,
        idempotency: Arc<IdempotencyStore>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            manager,
            notifier,
            event_log,
            idempotency,
            shutdown,
        }
    }
}

/// Lifecycle guards attached to an outbound RPC reply.
///
/// Must be explicitly `commit()`ted only after the encoded reply bytes flush to the
/// client transport. Dropping uncommitted spawns `rollback_undelivered_response` if
/// present and releases any drain ack / REPL ticket.
struct DeliveryGuards {
    ack: Option<TaskTrackerToken>,
    _repl_ticket: Option<Arc<OnceLock<crate::sessions::DrainTicket>>>,
    rollback: Option<ReplySocketCleanup>,
}

impl DeliveryGuards {
    fn new(
        ack: Option<TaskTrackerToken>,
        repl_ticket: Option<Arc<OnceLock<crate::sessions::DrainTicket>>>,
        rollback: Option<ReplySocketCleanup>,
    ) -> Self {
        Self {
            ack,
            _repl_ticket: repl_ticket,
            rollback,
        }
    }

    fn is_empty(&self) -> bool {
        self.ack.is_none() && self._repl_ticket.is_none() && self.rollback.is_none()
    }

    fn commit(mut self) {
        self.rollback = None;
        drop(self);
    }
}

impl Drop for DeliveryGuards {
    fn drop(&mut self) {
        if let Some(rollback) = self.rollback.take() {
            tokio::spawn(async move {
                rollback_undelivered_response(rollback).await;
            });
        }
    }
}

struct PendingDelivery {
    guards: DeliveryGuards,
    body_yielded: bool,
    wrote_after_yield: bool,
}

type PendingDeliverySlot = Arc<Mutex<Option<PendingDelivery>>>;

/// Wraps the underlying connection stream so HTTP/1.1 `DeliveryGuards` commit ONLY after
/// Hyper writes the yielded body chunk and `poll_flush` returns `Poll::Ready(Ok(()))`.
struct FlushTrackingIo<I> {
    inner: I,
    pending: PendingDeliverySlot,
}

impl<I> FlushTrackingIo<I> {
    fn new(inner: I, pending: PendingDeliverySlot) -> Self {
        Self { inner, pending }
    }

    fn record_write(&self, wrote_bytes: usize) {
        if wrote_bytes == 0 {
            return;
        }
        let mut slot = self.pending.lock().unwrap();
        if let Some(ref mut pending) = *slot {
            if pending.body_yielded {
                pending.wrote_after_yield = true;
            }
        }
    }

    fn fail_pending(&self) {
        let _ = self.pending.lock().unwrap().take();
    }

    fn commit_if_flushed(&self) {
        let mut slot = self.pending.lock().unwrap();
        let ready = slot
            .as_ref()
            .is_some_and(|p| p.body_yielded && p.wrote_after_yield);
        if ready {
            if let Some(pending) = slot.take() {
                drop(slot);
                pending.guards.commit();
            }
        }
    }
}

impl<I> Drop for FlushTrackingIo<I> {
    fn drop(&mut self) {
        // Any still-pending delivery was not flushed before the connection dropped;
        // taking and dropping it uncommitted triggers rollback.
        self.fail_pending();
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for FlushTrackingIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for FlushTrackingIo<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(n)) => {
                self.record_write(n);
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(e)) => {
                self.fail_pending();
                Poll::Ready(Err(e))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        match Pin::new(&mut self.inner).poll_write_vectored(cx, bufs) {
            Poll::Ready(Ok(n)) => {
                self.record_write(n);
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Err(e)) => {
                self.fail_pending();
                Poll::Ready(Err(e))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match Pin::new(&mut self.inner).poll_flush(cx) {
            Poll::Ready(Ok(())) => {
                self.commit_if_flushed();
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => {
                self.fail_pending();
                Poll::Ready(Err(e))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match Pin::new(&mut self.inner).poll_shutdown(cx) {
            Poll::Ready(Ok(())) => {
                self.commit_if_flushed();
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(e)) => {
                self.fail_pending();
                Poll::Ready(Err(e))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Fixed-length response body paired with `FlushTrackingIo` for flush-accurate delivery guards.
struct ResponseBody {
    data: Option<Bytes>,
    total_len: u64,
    yielded: bool,
    pending: Option<PendingDeliverySlot>,
}

impl ResponseBody {
    fn fixed(bytes: Bytes) -> Self {
        let total_len = bytes.len() as u64;
        Self {
            data: if bytes.is_empty() { None } else { Some(bytes) },
            total_len,
            yielded: false,
            pending: None,
        }
    }

    fn with_guards(bytes: Bytes, slot: PendingDeliverySlot, guards: DeliveryGuards) -> Self {
        let total_len = bytes.len() as u64;
        let pending = if guards.is_empty() {
            None
        } else {
            let previous = slot.lock().unwrap().replace(PendingDelivery {
                guards,
                body_yielded: false,
                wrote_after_yield: false,
            });
            drop(previous);
            Some(slot)
        };
        Self {
            data: if bytes.is_empty() { None } else { Some(bytes) },
            total_len,
            yielded: false,
            pending,
        }
    }
}

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(chunk) = self.data.take() {
            self.yielded = true;
            if let Some(ref slot) = self.pending {
                if let Some(ref mut pending) = *slot.lock().unwrap() {
                    pending.body_yielded = true;
                }
            }
            Poll::Ready(Some(Ok(Frame::data(chunk))))
        } else {
            self.yielded = true;
            if let Some(ref slot) = self.pending {
                if let Some(ref mut pending) = *slot.lock().unwrap() {
                    pending.body_yielded = true;
                }
            }
            Poll::Ready(None)
        }
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.total_len)
    }
}

impl Drop for ResponseBody {
    fn drop(&mut self) {
        if !self.yielded {
            if let Some(ref slot) = self.pending {
                let _ = slot.lock().unwrap().take();
            }
        }
    }
}

fn json_response(status: StatusCode, body: Bytes) -> Response<ResponseBody> {
    let len = body.len();
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, len)
        .body(ResponseBody::fixed(body))
        .expect("valid HTTP response")
}

fn error_response(status: StatusCode, message: impl Into<String>) -> Response<ResponseBody> {
    let mut resp = DaemonResponse::Error {
        message: message.into(),
    };
    let encoded = encode_daemon_response(&mut resp)
        .unwrap_or_else(|_| r#"{"type":"error","message":"Failed to encode error"}"#.into());
    json_response(status, Bytes::from(encoded))
}

/// Enforce `Content-Type: application/json` (allowing parameters such as `; charset=utf-8`)
/// to block browser simple-request CSRF (`text/plain`, form-encoded) against loopback TCP.
fn has_json_content_type(headers: &http::HeaderMap) -> bool {
    let mut iter = headers.get_all(header::CONTENT_TYPE).iter();
    let Some(first) = iter.next() else {
        return false;
    };
    if iter.next().is_some() {
        return false;
    }
    let Ok(value) = first.to_str() else {
        return false;
    };
    let media_type = value.split(';').next().unwrap_or("").trim();
    media_type.eq_ignore_ascii_case("application/json")
}

/// Enforce same-origin WebSocket upgrades when `Origin` is present to block Cross-Site
/// WebSocket Hijacking (CSWSH) from malicious browser pages against loopback TCP.
/// Native clients (CLI, Blood Kea, Pi adapter) omit `Origin` and are allowed.
fn validate_ws_origin(headers: &http::HeaderMap) -> Result<(), &'static str> {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let Some(first) = origins.next() else {
        return Ok(());
    };
    if origins.next().is_some() {
        return Err("Cross-origin WebSocket upgrade rejected");
    }
    let Ok(origin_str) = first.to_str() else {
        return Err("Cross-origin WebSocket upgrade rejected");
    };
    let Ok(origin) = url::Url::parse(origin_str.trim()) else {
        return Err("Cross-origin WebSocket upgrade rejected");
    };
    if !matches!(origin.scheme(), "http" | "https")
        || !origin.username().is_empty()
        || origin.password().is_some()
        || origin.query().is_some()
        || origin.fragment().is_some()
        || !matches!(origin.path(), "" | "/")
    {
        return Err("Cross-origin WebSocket upgrade rejected");
    }

    let mut hosts = headers.get_all(header::HOST).iter();
    let Some(host_val) = hosts.next() else {
        return Err("Cross-origin WebSocket upgrade rejected");
    };
    if hosts.next().is_some() {
        return Err("Cross-origin WebSocket upgrade rejected");
    }
    let Ok(host_str) = host_val.to_str() else {
        return Err("Cross-origin WebSocket upgrade rejected");
    };
    let host_trimmed = host_str.trim();
    if host_trimmed.is_empty() || host_trimmed.contains('/') || host_trimmed.contains('@') {
        return Err("Cross-origin WebSocket upgrade rejected");
    }
    let Ok(host_url) = url::Url::parse(&format!("{}://{host_trimmed}", origin.scheme())) else {
        return Err("Cross-origin WebSocket upgrade rejected");
    };
    if !host_url.username().is_empty()
        || host_url.password().is_some()
        || host_url.query().is_some()
        || host_url.fragment().is_some()
        || !matches!(host_url.path(), "" | "/")
    {
        return Err("Cross-origin WebSocket upgrade rejected");
    }

    if origin.host_str().is_some()
        && origin.host_str() == host_url.host_str()
        && origin.port_or_known_default() == host_url.port_or_known_default()
    {
        Ok(())
    } else {
        Err("Cross-origin WebSocket upgrade rejected")
    }
}

/// Serve a single incoming UDS or TCP connection using HTTP/1.1 + WebSocket upgrades.
pub async fn serve_connection<I>(io: I, state: Arc<ServerState>)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let shutdown = state.shutdown.clone();
    let svc_state = Arc::clone(&state);
    let ws_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>> = Arc::new(Mutex::new(None));
    let ws_task_svc = Arc::clone(&ws_task);
    let pending_delivery: PendingDeliverySlot = Arc::new(Mutex::new(None));
    let pending_svc = Arc::clone(&pending_delivery);
    let service = service_fn(move |req: Request<Incoming>| {
        let st = Arc::clone(&svc_state);
        let slot = Arc::clone(&ws_task_svc);
        let delivery = Arc::clone(&pending_svc);
        async move { Ok::<_, std::convert::Infallible>(handle_http(req, st, slot, delivery).await) }
    });
    let tracked_io = FlushTrackingIo::new(io, pending_delivery);
    let conn = hyper::server::conn::http1::Builder::new()
        .keep_alive(true)
        .serve_connection(TokioIo::new(tracked_io), service)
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
    let handle = ws_task.lock().unwrap().take();
    if let Some(handle) = handle {
        let _ = handle.await;
    }
}

async fn handle_http(
    req: Request<Incoming>,
    state: Arc<ServerState>,
    ws_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    pending_delivery: PendingDeliverySlot,
) -> Response<ResponseBody> {
    let path = req.uri().path();
    let method = req.method().clone();
    match (method, path) {
        (Method::GET, "/v2/health") => handle_health(&state),
        (Method::POST, "/v2/rpc") => handle_rpc(req, state, pending_delivery).await,
        (Method::GET, "/v2/ws") => handle_ws_upgrade(req, state, ws_task),
        (_, "/v2/health" | "/v2/rpc" | "/v2/ws") => {
            error_response(StatusCode::METHOD_NOT_ALLOWED, "Method not allowed")
        }
        _ => error_response(
            StatusCode::NOT_FOUND,
            format!(
                "Unknown Protocol v2 endpoint '{path}' (expected /v2/health, /v2/rpc, or /v2/ws)"
            ),
        ),
    }
}

fn handle_health(state: &ServerState) -> Response<ResponseBody> {
    let (epoch, earliest_seq, latest_seq) = state.event_log.frontier();
    let payload = HealthResponse {
        protocol: PROTOCOL_V2,
        version: env!("CARGO_PKG_VERSION").to_string(),
        pid: std::process::id(),
        supervised: state.notifier.is_supervised(),
        languages: vec![state.manager.language().identity().id.into()],
        drivers: state.manager.jobs().drivers.ids(),
        epoch,
        earliest_seq,
        latest_seq,
    };
    let bytes = serde_json::to_vec(&payload).expect("serialize HealthResponse");
    json_response(StatusCode::OK, Bytes::from(bytes))
}

async fn handle_rpc(
    req: Request<Incoming>,
    state: Arc<ServerState>,
    pending_delivery: PendingDeliverySlot,
) -> Response<ResponseBody> {
    if !has_json_content_type(req.headers()) {
        return error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Content-Type must be application/json",
        );
    }

    let idem_key = match req.headers().get("Idempotency-Key") {
        Some(v) => match v.to_str() {
            Ok(s) => Some(s.to_string()),
            Err(_) => {
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "Idempotency-Key header must be valid ASCII",
                );
            }
        },
        None => None,
    };

    let limited = Limited::new(req.into_body(), MAX_MESSAGE_BYTES);
    let body_bytes = match limited.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                "Request body exceeds 16 MiB limit",
            );
        }
    };

    let raw_str = match std::str::from_utf8(&body_bytes) {
        Ok(s) => s,
        Err(_) => {
            return error_response(StatusCode::BAD_REQUEST, "Request body must be valid UTF-8");
        }
    };

    let daemon_req: DaemonRequest = match serde_json::from_str(raw_str) {
        Ok(r) => r,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, format!("Invalid request: {e}"));
        }
    };

    if daemon_req.is_ws_only() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "Connection-bound requests (attach_adapter, reply_capabilities) require GET /v2/ws",
        );
    }

    let idem_guard = if let Some(ref key) = idem_key {
        match state.idempotency.begin(key, &body_bytes) {
            Ok(BeginOutcome::Proceed(guard)) => Some(guard),
            Ok(BeginOutcome::Cached(mut cached)) => {
                return match encode_daemon_response(&mut cached) {
                    Ok(encoded) => json_response(StatusCode::OK, Bytes::from(encoded)),
                    Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, e),
                };
            }
            Ok(BeginOutcome::Conflict(msg)) => {
                return error_response(StatusCode::CONFLICT, msg);
            }
            Err(msg) => {
                return error_response(StatusCode::BAD_REQUEST, msg);
            }
        }
    } else {
        None
    };

    let Some(outcome) = dispatch_rpc(
        daemon_req,
        raw_str,
        &state.manager,
        &state.notifier,
        &state.shutdown,
    )
    .await
    else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE, "Daemon shutting down");
    };

    let mut resp = outcome.response;
    if let Some(guard) = idem_guard {
        guard.finish(&resp);
    }

    let encoded = match encode_daemon_response(&mut resp) {
        Ok(s) => Bytes::from(s),
        Err(e) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, e),
    };

    let rollback = ReplySocketCleanup::from_response(&resp, outcome.pooled_start, &state.manager);
    let guards = DeliveryGuards::new(outcome.ack, outcome.repl_response, rollback);
    let len = encoded.len();
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, len)
        .body(ResponseBody::with_guards(encoded, pending_delivery, guards))
        .expect("valid HTTP response")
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

fn handle_ws_upgrade(
    req: Request<Incoming>,
    state: Arc<ServerState>,
    ws_task: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
) -> Response<ResponseBody> {
    if let Err(msg) = validate_ws_origin(req.headers()) {
        return error_response(StatusCode::FORBIDDEN, msg);
    }
    if !header_contains_token(&req, header::UPGRADE, "websocket")
        || !header_contains_token(&req, header::CONNECTION, "upgrade")
    {
        return error_response(
            StatusCode::UPGRADE_REQUIRED,
            "GET /v2/ws requires a WebSocket upgrade (Upgrade: websocket, Connection: Upgrade)",
        );
    }
    let version_ok = req
        .headers()
        .get("Sec-WebSocket-Version")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == "13");
    if !version_ok {
        return error_response(
            StatusCode::BAD_REQUEST,
            "Sec-WebSocket-Version: 13 is required",
        );
    }
    let Some(ws_key) = req
        .headers()
        .get("Sec-WebSocket-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
    else {
        return error_response(StatusCode::BAD_REQUEST, "Missing Sec-WebSocket-Key header");
    };

    let accept = ws_accept_key(&ws_key);
    let upgrade_future = hyper::upgrade::on(req);
    let handle = tokio::spawn(async move {
        match upgrade_future.await {
            Ok(upgraded) => {
                handle_ws_session(upgraded, state).await;
            }
            Err(e) => {
                eprintln!("[cantd] WebSocket upgrade failed: {e}");
            }
        }
    });
    *ws_task.lock().unwrap() = Some(handle);

    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::UPGRADE, "websocket")
        .header(header::CONNECTION, "Upgrade")
        .header("Sec-WebSocket-Accept", accept)
        .body(ResponseBody::fixed(Bytes::new()))
        .expect("valid 101 response")
}

struct ActiveSync {
    filter: SyncFilter,
    synced_seq: u64,
    live: broadcast::Receiver<Arc<LiveEntry>>,
    _push_guard: Option<crate::comms::PushGuard>,
}

struct ActiveReplyCall {
    call_id: String,
    cancel: CancellationToken,
    reply: tokio::sync::oneshot::Sender<crate::sessions::reply_routes::Reply>,
    deadline: tokio::time::Instant,
}

struct WsRpcReply {
    frame: WsServerFrame,
    guards: DeliveryGuards,
}

async fn send_ws_frame(
    ws: &mut WebSocketStream<TokioIo<Upgraded>>,
    frame: &mut WsServerFrame,
) -> Result<(), ()> {
    let text = encode_ws_frame(frame).map_err(|_| ())?;
    ws.send(Message::Text(text.into())).await.map_err(|_| ())
}

async fn handle_ws_session(upgraded: Upgraded, state: Arc<ServerState>) {
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(MAX_MESSAGE_BYTES);
    cfg.max_frame_size = Some(MAX_MESSAGE_BYTES);
    let mut ws =
        WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Server, Some(cfg)).await;

    let (rpc_tx, mut rpc_rx) = mpsc::channel::<WsRpcReply>(128);
    let mut sync: Option<ActiveSync> = None;
    let mut adapter: Option<AdapterConnection<'_>> = None;
    let mut adapter_rx: Option<mpsc::Receiver<WsServerFrame>> = None;
    let mut adapter_closed: Option<CancellationToken> = None;
    let mut reply_socket: Option<crate::sessions::reply_routes::Socket<'_>> = None;
    let mut reply_turn = CancellationToken::new();
    let mut active_reply: Option<ActiveReplyCall> = None;

    let mut ping_tick = tokio::time::interval(WS_PING_INTERVAL);
    ping_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_tick.tick().await; // consume immediate 0s tick

    loop {
        let reply_deadline = active_reply.as_ref().map(|r| r.deadline);
        tokio::select! {
            biased;
            _ = state.shutdown.cancelled() => {
                let _ = ws.close(None).await;
                break;
            }
            _ = async { adapter_closed.as_ref().unwrap().cancelled().await }, if adapter_closed.is_some() => {
                let _ = ws.close(None).await;
                break;
            }
            _ = ping_tick.tick() => {
                if ws.send(Message::Ping(Bytes::new())).await.is_err() {
                    break;
                }
            }
            // Outbound responses from concurrent multiplexed RPC tasks.
            Some(mut reply) = rpc_rx.recv() => {
                if send_ws_frame(&mut ws, &mut reply.frame).await.is_err() {
                    // Dropping `reply.guards` uncommitted triggers rollback.
                    break;
                }
                reply.guards.commit();
            }
            // Outbound reverse-RPC calls from an attached adapter.
            outbound = async { adapter_rx.as_mut().unwrap().recv().await }, if adapter_rx.is_some() => {
                match outbound {
                    Some(mut frame) => {
                        if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                            break;
                        }
                    }
                    None => {
                        adapter_rx = None;
                    }
                }
            }
            // Active reply_socket turn cancelled or timed out.
            _ = reply_turn.cancelled(), if reply_socket.is_some() => {
                reply_socket = None;
                active_reply = None;
                reply_turn = CancellationToken::new();
            }
            _ = async { tokio::time::sleep_until(reply_deadline.unwrap()).await }, if reply_deadline.is_some() => {
                reply_socket = None;
                active_reply = None;
                reply_turn = CancellationToken::new();
            }
            // Next sequential reply_capabilities call on this connection.
            call = async { (&mut reply_socket.as_mut().unwrap().call).await }, if reply_socket.is_some() && active_reply.is_none() => {
                match call {
                    Ok(call) => {
                        reply_turn = call.cancel.clone();
                        let call_id = uuid::Uuid::new_v4().to_string();
                        let mut frame = WsServerFrame::InvokeCapability {
                            caller_session_id: Some(call.caller),
                            call_id: call_id.clone(),
                            tool_name: call.tool,
                            args: call.args,
                        };
                        if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                            break;
                        }
                        active_reply = Some(ActiveReplyCall {
                            call_id,
                            cancel: call.cancel,
                            reply: call.reply,
                            deadline: tokio::time::Instant::now() + Duration::from_secs(20),
                        });
                    }
                    Err(_) => {
                        reply_socket = None;
                        reply_turn = CancellationToken::new();
                    }
                }
            }
            // Live events from EventLog (only active after client sends WsClientFrame::Sync).
            live = async { sync.as_mut().unwrap().live.recv().await }, if sync.is_some() => {
                match live {
                    Ok(entry) => {
                        let s = sync.as_ref().unwrap();
                        if let Some(seq) = entry.seq {
                            if seq <= s.synced_seq {
                                continue;
                            }
                        }
                        if let Some(event) = entry.item.project(&s.filter, &state.manager) {
                            let mut frame = WsServerFrame::Event {
                                seq: entry.seq,
                                event,
                            };
                            if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let (epoch, earliest_seq, latest_seq) = state.event_log.frontier();
                        if let Some(ref mut s) = sync {
                            s.synced_seq = latest_seq;
                        }
                        let mut resync = WsServerFrame::ResyncRequired {
                            epoch: epoch.clone(),
                            earliest_seq,
                            latest_seq,
                            reason: ResyncReason::CursorEvicted,
                        };
                        if send_ws_frame(&mut ws, &mut resync).await.is_err() {
                            break;
                        }
                        let mut synced = WsServerFrame::Synced {
                            epoch,
                            seq: latest_seq,
                        };
                        if send_ws_frame(&mut ws, &mut synced).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            // Inbound client WebSocket frame.
            incoming = ws.next() => {
                let Some(msg) = incoming else {
                    break;
                };
                let text = match msg {
                    Ok(Message::Text(t)) => t,
                    Ok(Message::Ping(payload)) => {
                        if ws.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    Ok(Message::Pong(_)) => continue,
                    Ok(Message::Close(_)) => {
                        let _ = ws.close(None).await;
                        break;
                    }
                    Ok(Message::Binary(_)) | Ok(Message::Frame(_)) => {
                        let mut err = WsServerFrame::Error {
                            id: None,
                            message: "WebSocket frames must be UTF-8 JSON Text frames".into(),
                        };
                        let _ = send_ws_frame(&mut ws, &mut err).await;
                        break;
                    }
                    Err(_) => break,
                };

                let frame: WsClientFrame = match serde_json::from_str(&text) {
                    Ok(f) => f,
                    Err(e) => {
                        let mut err = WsServerFrame::Error {
                            id: None,
                            message: format!("Invalid WebSocket frame: {e}"),
                        };
                        if send_ws_frame(&mut ws, &mut err).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };

                match frame {
                    WsClientFrame::Sync {
                        epoch,
                        since,
                        session_id,
                        include_channels,
                        include_channel_updates,
                        include_workspace_pool,
                        include_output,
                    } => {
                        let filter = SyncFilter {
                            session_id: session_id.clone(),
                            include_channels,
                            include_channel_updates,
                            include_workspace_pool,
                            include_output,
                        };
                        let push_guard = if include_channels {
                            session_id
                                .as_deref()
                                .map(|sid| state.manager.comms().acquire_push(sid, None))
                        } else {
                            None
                        };
                        let sub = state
                            .event_log
                            .subscribe_since(epoch.as_deref(), since);
                        let mut write_failed = false;

                        if let Some((reason, earliest_seq, latest_seq)) = sub.resync {
                            let mut frame = WsServerFrame::ResyncRequired {
                                epoch: sub.epoch.clone(),
                                earliest_seq,
                                latest_seq,
                                reason,
                            };
                            if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                write_failed = true;
                            }
                        } else {
                            for stored in sub.replay {
                                if let Some(event) = stored.item.project(&filter, &state.manager) {
                                    let mut frame = WsServerFrame::Event {
                                        seq: Some(stored.seq),
                                        event,
                                    };
                                    if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                        write_failed = true;
                                        break;
                                    }
                                }
                            }
                        }

                        // Emit `Synced` strictly before any ephemeral/post-sync initial frames
                        // so cold-connect always observes `Synced` first.
                        if !write_failed {
                            let mut synced = WsServerFrame::Synced {
                                epoch: sub.epoch,
                                seq: sub.synced_seq,
                            };
                            if send_ws_frame(&mut ws, &mut synced).await.is_err() {
                                write_failed = true;
                            }
                        }

                        if !write_failed && include_workspace_pool && session_id.is_none() {
                            if let Ok(pool_rx) = state.manager.sessions().pool().subscribe() {
                                let snapshot = (**pool_rx.borrow()).clone();
                                let mut frame = WsServerFrame::Event {
                                    seq: None,
                                    event: DaemonEvent::WorkspacePoolUpdated { snapshot },
                                };
                                if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                    write_failed = true;
                                }
                            }
                        }

                        if !write_failed && include_channels {
                            if let Some(ref sid) = session_id {
                                for notice in state.manager.comms().drain_notices(sid) {
                                    let mut frame = WsServerFrame::Event {
                                        seq: None,
                                        event: DaemonEvent::ChannelMessage { notice },
                                    };
                                    if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                        write_failed = true;
                                        break;
                                    }
                                }
                            }
                        }

                        if write_failed {
                            break;
                        }
                        sync = Some(ActiveSync {
                            filter,
                            synced_seq: sub.synced_seq,
                            live: sub.live,
                            _push_guard: push_guard,
                        });
                    }
                    WsClientFrame::AdapterResult {
                        call_id,
                        ok,
                        value,
                        error,
                    } => {
                        if let Some(active) = active_reply.take() {
                            if active.call_id == call_id && !active.cancel.is_cancelled() {
                                let result = if ok {
                                    Ok(value.unwrap_or_default())
                                } else {
                                    Err(error.unwrap_or_else(|| "Client request failed".into()))
                                };
                                if let Some(ref mut sock) = reply_socket {
                                    if !sock.complete(active.reply, result) {
                                        reply_socket = None;
                                        reply_turn = CancellationToken::new();
                                    }
                                }
                                continue;
                            } else {
                                // Mismatched call_id or cancelled turn invalidates the reply socket.
                                reply_socket = None;
                                reply_turn = CancellationToken::new();
                            }
                        }
                        if let Some(ref conn) = adapter {
                            conn.resolve_result(&call_id, ok, value, error);
                        }
                    }
                    WsClientFrame::AdapterWorkerProgress { call_id, chunk } => {
                        if let Some(ref conn) = adapter {
                            conn.forward_progress(&call_id, chunk);
                        }
                    }
                    WsClientFrame::Request {
                        id,
                        idempotency_key,
                        request,
                    } => {
                        // Connection-bound adapter attach/update run inline in strict order.
                        match request {
                            DaemonRequest::AttachAdapter { .. }
                            | DaemonRequest::AttachManagedV1 { .. } => {
                                if adapter.is_some() {
                                    let mut frame = WsServerFrame::Response {
                                        id,
                                        response: DaemonResponse::Error {
                                            message: "Adapter already attached on this WebSocket connection".into(),
                                        },
                                    };
                                    if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                                // Check raw nested request object for unstamped launch field.
                                let nested_raw = extract_nested_request_bytes(&text);
                                if matches!(request, DaemonRequest::AttachAdapter { .. })
                                    && !unstamped_adapter_frame(nested_raw.as_slice())
                                {
                                    let mut frame = WsServerFrame::Response {
                                        id,
                                        response: DaemonResponse::Error {
                                            message: "AttachAdapter must not carry a launch field".into(),
                                        },
                                    };
                                    let _ = send_ws_frame(&mut ws, &mut frame).await;
                                    break;
                                }
                                let (tx, rx) = mpsc::channel(64);
                                match attach_adapter_connection(&state.manager, request, tx) {
                                    Some((conn, ack_resp)) => {
                                        adapter_closed = conn.managed_closed();
                                        adapter = Some(conn);
                                        adapter_rx = Some(rx);
                                        let mut frame = WsServerFrame::Response {
                                            id,
                                            response: ack_resp,
                                        };
                                        if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                            break;
                                        }
                                    }
                                    None => {
                                        let mut frame = WsServerFrame::Response {
                                            id,
                                            response: DaemonResponse::Error {
                                                message: "Adapter attach rejected".into(),
                                            },
                                        };
                                        let _ = send_ws_frame(&mut ws, &mut frame).await;
                                        break;
                                    }
                                }
                            }
                            DaemonRequest::UpdateCapabilities { .. }
                            | DaemonRequest::UpdateManagedCapabilitiesV1 { .. } => {
                                let Some(ref mut conn) = adapter else {
                                    let mut frame = WsServerFrame::Response {
                                        id,
                                        response: DaemonResponse::Error {
                                            message: "Adapter update requires an active AttachAdapter connection".into(),
                                        },
                                    };
                                    if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                        break;
                                    }
                                    continue;
                                };
                                match conn.handle_update(request) {
                                    Ok(resp) => {
                                        let mut frame = WsServerFrame::Response {
                                            id,
                                            response: resp,
                                        };
                                        if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                            break;
                                        }
                                    }
                                    Err(()) => {
                                        let mut frame = WsServerFrame::Response {
                                            id,
                                            response: DaemonResponse::Error {
                                                message: "Invalid managed capability update".into(),
                                            },
                                        };
                                        let _ = send_ws_frame(&mut ws, &mut frame).await;
                                        break;
                                    }
                                }
                            }
                            DaemonRequest::ChannelSend {
                                ref reply_capabilities,
                                ..
                            } if !reply_capabilities.is_empty() => {
                                // Run inline so the resulting reply_routes::Socket binds to this WS.
                                let raw_req = String::from_utf8(extract_nested_request_bytes(&text))
                                    .unwrap_or_default();
                                let Some(outcome) = dispatch_rpc(
                                    request,
                                    &raw_req,
                                    &state.manager,
                                    &state.notifier,
                                    &state.shutdown,
                                )
                                .await
                                else {
                                    break;
                                };
                                let mut frame = WsServerFrame::Response {
                                    id,
                                    response: outcome.response,
                                };
                                if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                    break;
                                }
                                drop(outcome.repl_response);
                                active_reply = None;
                                reply_turn = CancellationToken::new();
                                reply_socket = outcome.reply_socket;
                            }
                            other => {
                                // Multiplexed non-blocking RPC dispatch with optional idempotency.
                                let raw_bytes = extract_nested_request_bytes(&text);
                                let idem_guard = if let Some(ref key) = idempotency_key {
                                    match state.idempotency.begin(key, &raw_bytes) {
                                        Ok(BeginOutcome::Proceed(guard)) => Some(guard),
                                        Ok(BeginOutcome::Cached(cached)) => {
                                            let mut frame = WsServerFrame::Response {
                                                id,
                                                response: *cached,
                                            };
                                            if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                                break;
                                            }
                                            continue;
                                        }
                                        Ok(BeginOutcome::Conflict(msg)) | Err(msg) => {
                                            let mut frame = WsServerFrame::Response {
                                                id,
                                                response: DaemonResponse::Error {
                                                    message: msg.into(),
                                                },
                                            };
                                            if send_ws_frame(&mut ws, &mut frame).await.is_err() {
                                                break;
                                            }
                                            continue;
                                        }
                                    }
                                } else {
                                    None
                                };

                                let st = Arc::clone(&state);
                                let tx = rpc_tx.clone();
                                let raw_str = String::from_utf8(raw_bytes).unwrap_or_default();
                                tokio::spawn(async move {
                                    let Some(outcome) = dispatch_rpc(
                                        other,
                                        &raw_str,
                                        &st.manager,
                                        &st.notifier,
                                        &st.shutdown,
                                    )
                                    .await
                                    else {
                                        return;
                                    };
                                    let resp = outcome.response;
                                    if let Some(guard) = idem_guard {
                                        guard.finish(&resp);
                                    }
                                    let rollback = ReplySocketCleanup::from_response(
                                        &resp,
                                        outcome.pooled_start,
                                        &st.manager,
                                    );
                                    let guards = DeliveryGuards::new(
                                        outcome.ack,
                                        outcome.repl_response,
                                        rollback,
                                    );
                                    let frame = WsServerFrame::Response { id, response: resp };
                                    // If `tx.send` fails, `WsRpcReply` (and its uncommitted
                                    // `DeliveryGuards`) drops immediately and runs rollback.
                                    let _ = tx.send(WsRpcReply { frame, guards }).await;
                                });
                            }
                        }
                    }
                }
            }
        }
    }
    let _ = ws.close(None).await;
}

/// Extract the exact `"request"` JSON value bytes from a `WsClientFrame::Request` envelope
/// so `valid_repl_selector` and `unstamped_adapter_frame` inspect the inner request object.
fn extract_nested_request_bytes(envelope: &str) -> Vec<u8> {
    #[derive(serde::Deserialize)]
    struct RawEnvelope<'a> {
        #[serde(borrow)]
        request: &'a serde_json::value::RawValue,
    }
    serde_json::from_str::<RawEnvelope<'_>>(envelope)
        .map(|env| env.request.get().as_bytes().to_vec())
        .unwrap_or_else(|_| envelope.as_bytes().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::header::HeaderValue;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_util::task::TaskTracker;

    #[test]
    fn json_content_type_rejects_csrf_simple_types() {
        let mut h = http::HeaderMap::new();
        assert!(!has_json_content_type(&h));

        h.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        assert!(!has_json_content_type(&h));

        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        assert!(!has_json_content_type(&h));

        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert!(has_json_content_type(&h));

        h.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("APPLICATION/JSON; charset=utf-8"),
        );
        assert!(has_json_content_type(&h));

        h.append(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        assert!(!has_json_content_type(&h));
    }

    #[test]
    fn ws_origin_validation_blocks_cswsh_and_allows_same_origin() {
        let check = |host: Option<&str>, origin: Option<&str>| {
            let mut h = http::HeaderMap::new();
            if let Some(host) = host {
                h.insert(header::HOST, HeaderValue::from_str(host).unwrap());
            }
            if let Some(origin) = origin {
                h.insert(header::ORIGIN, HeaderValue::from_str(origin).unwrap());
            }
            validate_ws_origin(&h).is_ok()
        };

        // Native clients omit Origin -> allowed.
        assert!(check(Some("localhost"), None));
        assert!(check(Some("127.0.0.1:7420"), None));

        // Same-origin HTTP/HTTPS (including Tailscale Serve default ports & IPv6) -> allowed.
        assert!(check(Some("127.0.0.1:7420"), Some("http://127.0.0.1:7420")));
        assert!(check(Some("[::1]:7420"), Some("http://[::1]:7420")));
        assert!(check(Some("mybox.ts.net"), Some("https://mybox.ts.net")));
        assert!(check(
            Some("mybox.ts.net:443"),
            Some("https://mybox.ts.net")
        ));
        assert!(check(Some("127.0.0.1:80"), Some("http://127.0.0.1")));

        // Cross-origin, null, wrong port, wrong scheme, missing Host -> rejected.
        assert!(!check(Some("127.0.0.1:7420"), Some("https://evil.example")));
        assert!(!check(
            Some("127.0.0.1:7420"),
            Some("http://127.0.0.1:8080")
        ));
        assert!(!check(Some("127.0.0.1:7420"), Some("null")));
        assert!(!check(Some("127.0.0.1:7420"), Some("file:///tmp/x.html")));
        assert!(!check(None, Some("http://127.0.0.1:7420")));
    }

    #[tokio::test]
    async fn flush_tracking_io_holds_ack_until_response_flushes() {
        // Use a tiny duplex buffer (64 bytes) with a 4 KiB response so Hyper cannot finish
        // writing until the client actually drains the stream.
        let (mut client, server_io) = tokio::io::duplex(64);
        let tracker = TaskTracker::new();
        let token = tracker.token();
        tracker.close();

        let pending: PendingDeliverySlot = Arc::new(Mutex::new(None));
        let pending_svc = Arc::clone(&pending);
        let token_cell = Arc::new(Mutex::new(Some(token)));
        let service = service_fn(move |_req: Request<Incoming>| {
            let slot = Arc::clone(&pending_svc);
            let tok = token_cell.lock().unwrap().take();
            async move {
                let body = Bytes::from(vec![b'x'; 4096]);
                let len = body.len();
                let guards = DeliveryGuards::new(tok, None, None);
                Ok::<_, std::convert::Infallible>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_LENGTH, len)
                        .body(ResponseBody::with_guards(body, slot, guards))
                        .unwrap(),
                )
            }
        });

        let server = tokio::spawn(async move {
            let tracked = FlushTrackingIo::new(server_io, pending);
            let _ = hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .serve_connection(TokioIo::new(tracked), service)
                .await;
        });

        client
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        // Give the server time to yield the body and fill the 64-byte duplex buffer.
        tokio::time::sleep(Duration::from_millis(25)).await;
        // Ack token must STILL be held because the response has not finished flushing!
        assert!(
            tokio::time::timeout(Duration::from_millis(25), tracker.wait())
                .await
                .is_err(),
            "ack token released before response bytes finished flushing"
        );

        // Drain the full response; once flushed, the ack token must release promptly.
        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        assert!(received.len() >= 4096);
        tokio::time::timeout(Duration::from_secs(2), tracker.wait())
            .await
            .expect("ack token should release once response flushes");
        let _ = server.await;
    }
}
