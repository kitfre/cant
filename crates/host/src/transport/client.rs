//! Protocol v2 HTTP/1.1 + RFC 6455 WebSocket client over UDS and TCP (`http://` / `https://`).

use super::{DaemonEndpoint, MAX_MESSAGE_BYTES};
use bytes::Bytes;
use cant_protocol::daemon::{
    DaemonRequest, DaemonResponse, HealthResponse, WsClientFrame, WsServerFrame,
};
use futures_util::{SinkExt, StreamExt};
use http::{header, Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use std::path::Path;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio_tungstenite::tungstenite::{self, protocol::WebSocketConfig, Message};
use tokio_tungstenite::WebSocketStream;

fn ws_config() -> WebSocketConfig {
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(MAX_MESSAGE_BYTES);
    cfg.max_frame_size = Some(MAX_MESSAGE_BYTES);
    cfg
}

fn host_header_for_url(url: &url::Url) -> String {
    let host = url.host_str().unwrap_or("localhost");
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    }
}

fn url_base_path(url: &url::Url) -> &str {
    url.path().trim_end_matches('/')
}

async fn send_http1<I>(io: I, req: Request<Full<Bytes>>) -> Result<(StatusCode, Bytes), String>
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(io))
        .await
        .map_err(|e| format!("HTTP handshake failed: {e}"))?;
    let conn_task = tokio::spawn(async move {
        let _ = conn.await;
    });
    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| format!("HTTP request failed: {e}"))?;
    let status = resp.status();
    let collected = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| format!("Failed reading HTTP response body: {e}"))?;
    conn_task.abort();
    Ok((status, collected.to_bytes()))
}

/// Low-level HTTP/1.1 `GET /v2/health` against a UDS or HTTP(S) endpoint.
pub async fn http_health(endpoint: &DaemonEndpoint) -> Result<HealthResponse, String> {
    let (status, body) = match endpoint {
        DaemonEndpoint::Unix(path) => {
            let stream = UnixStream::connect(path)
                .await
                .map_err(|e| format!("Cannot connect to {}: {e}", path.display()))?;
            let req = Request::builder()
                .method(Method::GET)
                .uri("/v2/health")
                .header(header::HOST, "localhost")
                .header(header::CONNECTION, "close")
                .body(Full::new(Bytes::new()))
                .map_err(|e| e.to_string())?;
            send_http1(stream, req).await?
        }
        DaemonEndpoint::Http(url) if url.scheme() == "http" => {
            let host = url.host_str().ok_or("Missing host in URL")?;
            let port = url.port_or_known_default().unwrap_or(80);
            let stream = TcpStream::connect((host, port))
                .await
                .map_err(|e| format!("Cannot connect to {host}:{port}: {e}"))?;
            let path = format!("{}/v2/health", url_base_path(url));
            let req = Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(header::HOST, host_header_for_url(url))
                .header(header::CONNECTION, "close")
                .body(Full::new(Bytes::new()))
                .map_err(|e| e.to_string())?;
            send_http1(stream, req).await?
        }
        DaemonEndpoint::Http(url) => {
            let target = format!("{}/v2/health", url.as_str().trim_end_matches('/'));
            let resp = reqwest::Client::new()
                .get(&target)
                .send()
                .await
                .map_err(|e| format!("HTTPS health request to {target} failed: {e}"))?;
            let status = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let body = resp
                .bytes()
                .await
                .map_err(|e| format!("Failed reading HTTPS body: {e}"))?;
            (status, body)
        }
    };
    if status != StatusCode::OK {
        return Err(format!(
            "Health request returned HTTP {}: {}",
            status.as_u16(),
            String::from_utf8_lossy(&body)
        ));
    }
    serde_json::from_slice(&body).map_err(|e| format!("Invalid health JSON: {e}"))
}

/// Low-level HTTP/1.1 `POST /v2/rpc` with raw JSON body and optional `Idempotency-Key`.
pub async fn http_rpc_raw(
    endpoint: &DaemonEndpoint,
    raw_json: Bytes,
    idempotency_key: Option<&str>,
) -> Result<(StatusCode, Bytes), String> {
    match endpoint {
        DaemonEndpoint::Unix(path) => {
            let stream = UnixStream::connect(path)
                .await
                .map_err(|e| format!("Cannot connect to {}: {e}", path.display()))?;
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri("/v2/rpc")
                .header(header::HOST, "localhost")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, raw_json.len())
                .header(header::CONNECTION, "close");
            if let Some(key) = idempotency_key {
                builder = builder.header("Idempotency-Key", key);
            }
            let req = builder
                .body(Full::new(raw_json))
                .map_err(|e| e.to_string())?;
            send_http1(stream, req).await
        }
        DaemonEndpoint::Http(url) if url.scheme() == "http" => {
            let host = url.host_str().ok_or("Missing host in URL")?;
            let port = url.port_or_known_default().unwrap_or(80);
            let stream = TcpStream::connect((host, port))
                .await
                .map_err(|e| format!("Cannot connect to {host}:{port}: {e}"))?;
            let path = format!("{}/v2/rpc", url_base_path(url));
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri(path)
                .header(header::HOST, host_header_for_url(url))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CONTENT_LENGTH, raw_json.len())
                .header(header::CONNECTION, "close");
            if let Some(key) = idempotency_key {
                builder = builder.header("Idempotency-Key", key);
            }
            let req = builder
                .body(Full::new(raw_json))
                .map_err(|e| e.to_string())?;
            send_http1(stream, req).await
        }
        DaemonEndpoint::Http(url) => {
            let target = format!("{}/v2/rpc", url.as_str().trim_end_matches('/'));
            let mut req = reqwest::Client::new()
                .post(&target)
                .header(header::CONTENT_TYPE, "application/json")
                .body(raw_json);
            if let Some(key) = idempotency_key {
                req = req.header("Idempotency-Key", key);
            }
            let resp = req
                .send()
                .await
                .map_err(|e| format!("HTTPS RPC request to {target} failed: {e}"))?;
            let status = StatusCode::from_u16(resp.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let body = resp
                .bytes()
                .await
                .map_err(|e| format!("Failed reading HTTPS RPC body: {e}"))?;
            Ok((status, body))
        }
    }
}

/// Keep-alive HTTP/1.1 `POST /v2/rpc` over a borrowed `UnixStream`, leaving the
/// verified connection open for subsequent RPCs or a `/v2/ws` upgrade without
/// reconnecting by socket path.
pub async fn http_rpc_keepalive_on_unix_stream(
    stream: &mut UnixStream,
    request: &DaemonRequest,
) -> Result<DaemonResponse, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let body = serde_json::to_vec(request).map_err(|e| e.to_string())?;
    if body.len() > MAX_MESSAGE_BYTES {
        return Err("Request exceeds 16 MiB limit".into());
    }
    let header = format!(
        "POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
        body.len()
    );
    stream
        .write_all(header.as_bytes())
        .await
        .map_err(|e| format!("Failed writing HTTP request headers to cant daemon: {e}"))?;
    stream
        .write_all(&body)
        .await
        .map_err(|e| format!("Failed writing HTTP request body to cant daemon: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("Failed flushing HTTP request to cant daemon: {e}"))?;

    // Read HTTP/1.1 response header block byte-by-byte (never over-reading into the body
    // or a subsequent WebSocket frame on this borrowed stream).
    let mut head = Vec::with_capacity(256);
    let mut byte = [0u8; 1];
    loop {
        let n = stream
            .read(&mut byte)
            .await
            .map_err(|e| format!("Failed reading HTTP response header from cant daemon: {e}"))?;
        if n == 0 {
            return Err("Incomplete HTTP response from cant daemon".into());
        }
        head.push(byte[0]);
        if head.len() > 16 * 1024 {
            return Err("Oversized HTTP response header from cant daemon".into());
        }
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }

    let head_str = std::str::from_utf8(&head)
        .map_err(|_| "Non-UTF-8 HTTP response header from cant daemon".to_string())?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("Malformed HTTP status line from cant daemon: {status_line}"))?;
    let status = StatusCode::from_u16(status_code)
        .map_err(|_| format!("Invalid HTTP status code from cant daemon: {status_code}"))?;

    let mut content_length: Option<usize> = None;
    for line in lines {
        if line.is_empty() {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = val.trim().parse::<usize>().ok();
            }
        }
    }
    let len = content_length
        .ok_or_else(|| "Missing Content-Length header in cant daemon HTTP response".to_string())?;
    if len > MAX_MESSAGE_BYTES {
        return Err("Oversized HTTP response body from cant daemon".into());
    }
    let mut resp_body = vec![0u8; len];
    stream
        .read_exact(&mut resp_body)
        .await
        .map_err(|e| format!("Failed reading HTTP response body from cant daemon: {e}"))?;
    decode_rpc_response(status, &resp_body)
}

/// Typed `POST /v2/rpc` over an already-connected `UnixStream` (used after `connect_or_spawn`).
pub async fn http_rpc_on_unix_stream(
    stream: UnixStream,
    request: &DaemonRequest,
    idempotency_key: Option<&str>,
) -> Result<DaemonResponse, String> {
    let raw = Bytes::from(serde_json::to_vec(request).map_err(|e| e.to_string())?);
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/v2/rpc")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CONTENT_LENGTH, raw.len())
        .header(header::CONNECTION, "close");
    if let Some(key) = idempotency_key {
        builder = builder.header("Idempotency-Key", key);
    }
    let req = builder.body(Full::new(raw)).map_err(|e| e.to_string())?;
    let (status, body) = send_http1(stream, req).await?;
    decode_rpc_response(status, &body)
}

/// Typed `POST /v2/rpc` against any `DaemonEndpoint` (UDS or HTTP/HTTPS).
pub async fn http_rpc(
    endpoint: &DaemonEndpoint,
    request: &DaemonRequest,
    idempotency_key: Option<&str>,
) -> Result<DaemonResponse, String> {
    let raw = Bytes::from(serde_json::to_vec(request).map_err(|e| e.to_string())?);
    let (status, body) = http_rpc_raw(endpoint, raw, idempotency_key).await?;
    decode_rpc_response(status, &body)
}

fn decode_rpc_response(status: StatusCode, body: &[u8]) -> Result<DaemonResponse, String> {
    if let Ok(resp) = serde_json::from_slice::<DaemonResponse>(body) {
        if status == StatusCode::OK {
            return Ok(resp);
        }
        if let DaemonResponse::Error { message } = resp {
            return Ok(DaemonResponse::Error { message });
        }
    }
    if status != StatusCode::OK {
        return Err(format!(
            "HTTP {}: {}",
            status.as_u16(),
            String::from_utf8_lossy(body)
        ));
    }
    serde_json::from_slice(body).map_err(|e| format!("Invalid daemon response JSON: {e}"))
}

/// Bidirectional Protocol v2 WebSocket client stream over UDS or TCP.
pub enum WsClient {
    Unix(Box<WebSocketStream<UnixStream>>),
    Tcp(Box<WebSocketStream<TcpStream>>),
}

impl WsClient {
    pub async fn connect(endpoint: &DaemonEndpoint) -> Result<Self, String> {
        match endpoint {
            DaemonEndpoint::Unix(path) => Self::connect_unix(path).await,
            DaemonEndpoint::Http(url) if url.scheme() == "http" => {
                let host = url.host_str().ok_or("Missing host in URL")?;
                let port = url.port_or_known_default().unwrap_or(80);
                let stream = TcpStream::connect((host, port))
                    .await
                    .map_err(|e| format!("Cannot connect to {host}:{port}: {e}"))?;
                let ws_uri = format!(
                    "ws://{}{}/v2/ws",
                    host_header_for_url(url),
                    url_base_path(url)
                );
                let (ws, _) = tokio_tungstenite::client_async_with_config(
                    ws_uri,
                    stream,
                    Some(ws_config()),
                )
                .await
                .map_err(|e| format!("WebSocket handshake failed: {e}"))?;
                Ok(Self::Tcp(Box::new(ws)))
            }
            DaemonEndpoint::Http(url) => Err(format!(
                "Direct wss:// WebSocket client is not configured for '{url}'; use local UDS or http://127.0.0.1"
            )),
        }
    }

    pub async fn connect_unix(path: &Path) -> Result<Self, String> {
        let stream = UnixStream::connect(path)
            .await
            .map_err(|e| format!("Cannot connect to {}: {e}", path.display()))?;
        Self::from_unix_stream(stream).await
    }

    pub async fn from_unix_stream(stream: UnixStream) -> Result<Self, String> {
        let (ws, _) = tokio_tungstenite::client_async_with_config(
            "ws://localhost/v2/ws",
            stream,
            Some(ws_config()),
        )
        .await
        .map_err(|e| format!("WebSocket handshake over UDS failed: {e}"))?;
        Ok(Self::Unix(Box::new(ws)))
    }

    pub async fn send_frame(&mut self, frame: &WsClientFrame) -> Result<(), String> {
        let text = serde_json::to_string(frame).map_err(|e| e.to_string())?;
        let msg = Message::Text(text.into());
        match self {
            Self::Unix(ws) => ws.send(msg).await,
            Self::Tcp(ws) => ws.send(msg).await,
        }
        .map_err(|e| format!("WebSocket send failed: {e}"))
    }

    pub async fn send_raw_text(&mut self, text: String) -> Result<(), String> {
        let msg = Message::Text(text.into());
        match self {
            Self::Unix(ws) => ws.send(msg).await,
            Self::Tcp(ws) => ws.send(msg).await,
        }
        .map_err(|e| format!("WebSocket send failed: {e}"))
    }

    pub async fn recv_frame(&mut self) -> Result<Option<WsServerFrame>, String> {
        loop {
            let next = match self {
                Self::Unix(ws) => ws.next().await,
                Self::Tcp(ws) => ws.next().await,
            };
            let Some(item) = next else {
                return Ok(None);
            };
            match item {
                Ok(Message::Text(text)) => {
                    let frame: WsServerFrame = serde_json::from_str(&text)
                        .map_err(|e| format!("Invalid WS server frame: {e}"))?;
                    return Ok(Some(frame));
                }
                Ok(Message::Ping(payload)) => {
                    let pong = Message::Pong(payload);
                    let _ = match self {
                        Self::Unix(ws) => ws.send(pong).await,
                        Self::Tcp(ws) => ws.send(pong).await,
                    };
                }
                Ok(Message::Pong(_)) => continue,
                Ok(Message::Close(_)) => return Ok(None),
                Ok(Message::Binary(_)) | Ok(Message::Frame(_)) => {
                    return Err("Unexpected non-text WebSocket frame from daemon".into());
                }
                Err(tungstenite::Error::ConnectionClosed | tungstenite::Error::AlreadyClosed) => {
                    return Ok(None);
                }
                Err(e) => return Err(format!("WebSocket read failed: {e}")),
            }
        }
    }

    pub async fn close(&mut self) {
        let _ = match self {
            Self::Unix(ws) => WebSocketStream::close(ws, None).await,
            Self::Tcp(ws) => WebSocketStream::close(ws, None).await,
        };
    }
}

#[cfg(test)]
pub(crate) mod test_http {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Read one HTTP/1.1 `POST /v2/rpc` request body from a synthetic test socket.
    pub async fn read_http_rpc(stream: &mut UnixStream) -> serde_json::Value {
        let mut head = Vec::with_capacity(256);
        let mut b = [0u8; 1];
        loop {
            let n = stream.read(&mut b).await.unwrap();
            assert_ne!(n, 0, "unexpected EOF while reading synthetic HTTP headers");
            head.push(b[0]);
            if head.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let head_str = std::str::from_utf8(&head).unwrap();
        let len: usize = head_str
            .split("\r\n")
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse().ok())
                    .flatten()
            })
            .expect("missing Content-Length in synthetic HTTP request");
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    /// Write one HTTP/1.1 `200 OK` fixed `Content-Length` JSON response to a synthetic socket.
    pub async fn write_http_json(stream: &mut UnixStream, value: &serde_json::Value) {
        let body = serde_json::to_vec(value).unwrap();
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(header.as_bytes()).await.unwrap();
        stream.write_all(&body).await.unwrap();
        stream.flush().await.unwrap();
    }

    pub async fn assert_eof(stream: &mut UnixStream) {
        let mut b = [0u8; 16];
        let n = stream.read(&mut b).await.unwrap();
        assert_eq!(n, 0, "expected EOF, got {:?}", &b[..n]);
    }

    pub async fn accept_ws_sync(
        stream: UnixStream,
    ) -> (WebSocketStream<UnixStream>, serde_json::Value) {
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        let Message::Text(text) = msg else {
            panic!("expected text sync frame, got {msg:?}");
        };
        let sync: serde_json::Value = serde_json::from_str(&text).unwrap();
        ws.send(Message::Text(
            r#"{"kind":"synced","epoch":"test","seq":0}"#.into(),
        ))
        .await
        .unwrap();
        (ws, sync)
    }

    pub async fn ws_send_json(ws: &mut WebSocketStream<UnixStream>, value: &serde_json::Value) {
        let text = serde_json::to_string(value).unwrap();
        ws.send(Message::Text(text.into())).await.unwrap();
    }

    pub async fn assert_ws_closed(ws: &mut WebSocketStream<UnixStream>) {
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                return;
            }
        }
    }
}
