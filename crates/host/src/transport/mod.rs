//! Protocol v2 unified HTTP/1.1 + RFC 6455 WebSocket transport over UDS and loopback TCP.
//!
//! See `docs/protocol-v2.md` for the wire specification.

use std::path::{Path, PathBuf};
use std::time::Duration;

pub mod client;
pub mod event_log;
pub mod idempotency;
pub mod server;

/// Maximum HTTP request body and WebSocket message size (16 MiB).
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

/// Periodic server → client RFC 6455 Ping interval for connection liveness (NAT/Tailscale).
pub const WS_PING_INTERVAL: Duration = Duration::from_secs(30);

/// Target Cant daemon endpoint: local Unix domain socket or HTTP(S) URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonEndpoint {
    Unix(PathBuf),
    Http(url::Url),
}

impl DaemonEndpoint {
    /// Parse an HTTP/HTTPS URL endpoint (e.g. `http://127.0.0.1:7420`).
    pub fn parse_http(raw: &str) -> Result<Self, String> {
        let parsed = url::Url::parse(raw.trim())
            .map_err(|e| format!("Invalid CANT_URL / --url '{raw}': {e}"))?;
        match parsed.scheme() {
            "http" | "https" => {}
            other => {
                return Err(format!(
                    "Unsupported URL scheme '{other}' in '{raw}' (expected http or https)"
                ));
            }
        }
        if parsed.host_str().is_none() {
            return Err(format!("Missing host in URL '{raw}'"));
        }
        Ok(Self::Http(parsed))
    }

    pub fn unix_path(&self) -> Option<&Path> {
        match self {
            Self::Unix(p) => Some(p),
            Self::Http(_) => None,
        }
    }

    pub fn display_target(&self) -> String {
        match self {
            Self::Unix(p) => p.display().to_string(),
            Self::Http(u) => u.to_string(),
        }
    }
}
