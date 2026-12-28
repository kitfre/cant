//! Read-only room history, including attribution from legacy imports.

use crate::daemon::ChannelMessage;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(rename = "ConversationRole")
)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
}

/// Historical messages are never live deliveries. Their authors are not members.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
pub struct HistoricalOrigin {
    pub import_id: String,
    pub role: Role,
    pub timestamp_known: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(rename = "ConversationRequest")
)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// An ascending, read-only page ending before the exclusive sequence cursor.
    HistoryPage {
        channel_id: String,
        before_seq: Option<u64>,
        limit: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(rename = "ConversationResponse")
)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Response {
    HistoryPage {
        messages: Vec<ChannelMessage>,
        next_before_seq: Option<u64>,
    },
}
