//! Protocol v2 HTTP health and RFC 6455 WebSocket frame envelopes.

use super::rpc::default_true;
use super::{DaemonEvent, DaemonRequest, DaemonResponse, ExternalWorkerSpec};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Protocol v2 version constant advertised by `GET /v2/health`.
pub const PROTOCOL_V2: u8 = 2;

impl DaemonRequest {
    /// Requests whose lifecycle is bound to a persistent `/v2/ws` connection and
    /// therefore rejected on stateless `POST /v2/rpc`.
    pub fn is_ws_only(&self) -> bool {
        match self {
            Self::AttachAdapter { .. }
            | Self::AttachManagedV1 { .. }
            | Self::UpdateCapabilities { .. }
            | Self::UpdateManagedCapabilitiesV1 { .. } => true,
            Self::ChannelSend {
                reply_capabilities, ..
            } => !reply_capabilities.is_empty(),
            _ => false,
        }
    }
}

impl DaemonEvent {
    /// Ephemeral high-frequency streaming events omit `seq` and are never stored
    /// in the durable replay ring so token streaming cannot evict state events.
    pub fn is_ephemeral(&self) -> bool {
        matches!(self, Self::SessionDelta { .. } | Self::JobOutput { .. })
    }
}

/// Response body returned by `GET /v2/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    pub protocol: u8,
    pub version: String,
    pub pid: u32,
    #[serde(default)]
    pub supervised: bool,
    pub languages: Vec<String>,
    pub drivers: Vec<String>,
    pub epoch: String,
    pub earliest_seq: u64,
    pub latest_seq: u64,
}

/// Reason a client must re-fetch snapshots before resuming live tailing on `/v2/ws`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResyncReason {
    EpochChanged,
    CursorEvicted,
    CursorAhead,
}

/// Client → Server UTF-8 JSON Text frames on `GET /v2/ws`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum WsClientFrame {
    Sync {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_id: Option<String>,
        #[serde(default = "default_true")]
        include_channels: bool,
        #[serde(default)]
        include_channel_updates: bool,
        #[serde(default)]
        include_workspace_pool: bool,
        #[serde(default = "default_true")]
        include_output: bool,
    },
    Request {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
        request: DaemonRequest,
    },
    AdapterResult {
        call_id: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    AdapterWorkerProgress {
        call_id: String,
        chunk: String,
    },
}

/// Server → Client UTF-8 JSON Text frames on `GET /v2/ws`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum WsServerFrame {
    Response {
        id: String,
        response: DaemonResponse,
    },
    Event {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        event: DaemonEvent,
    },
    ResyncRequired {
        epoch: String,
        earliest_seq: u64,
        latest_seq: u64,
        reason: ResyncReason,
    },
    Synced {
        epoch: String,
        seq: u64,
    },
    InvokeCapability {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller_session_id: Option<String>,
        call_id: String,
        tool_name: String,
        args: Value,
    },
    RunWorker {
        call_id: String,
        spec: ExternalWorkerSpec,
    },
    CancelWorker {
        call_id: String,
    },
    RotationPolicyV1 {
        call_id: String,
        session_id: String,
        channel_id: String,
        driver: String,
        used_tokens: u64,
        effective_window: u64,
        threshold: u8,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        message: String,
    },
}
