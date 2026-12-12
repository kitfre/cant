//! Human-initiated conversation imports. Clients choose a provider's opaque ID,
//! never a local path, a transcript to inject or a driver resume handle.

use crate::daemon::{ChannelMessage, ChannelVisibility, RoomPrompts};
use serde::{Deserialize, Serialize};

/// Only interactive drivers with a conversation source (not CLI or job peers).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Harness {
    Pi,
    Codex,
    Antigravity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Source {
    pub harness: Harness,
    pub id: String,
    pub title: String,
    pub cwd: String,
    pub updated_at_ms: Option<u64>,
    pub model: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourcePage {
    pub sources: Vec<Source>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
}

/// Visible turns on the selected branch, in conversation order, not clock order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub role: Role,
    pub text: String,
    pub at_ms: Option<u64>,
    pub author: Option<String>,
}

/// Historical messages are never live deliveries. Their authors aren't members.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoricalOrigin {
    pub import_id: String,
    pub role: Role,
    pub timestamp_known: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Target {
    NewPrivate {
        name: Option<String>,
        prompts: RoomPrompts,
    },
    /// The audience shown at confirmation must still match at commit time.
    Existing {
        channel_id: String,
        expected_member_ids: Vec<String>,
        expected_visibility: ChannelVisibility,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub import_id: String,
    pub channel_id: String,
    pub session_id: String,
    pub first_seq: u64,
    pub last_seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    List {
        harness: Harness,
        cursor: Option<String>,
    },
    Prepare {
        harness: Harness,
        id: String,
        /// Required opt-in if preview itself creates a persistent provider fork.
        #[serde(default)]
        allow_fork: bool,
    },
    PreviewPage {
        preview_id: String,
        offset: usize,
    },
    /// Fork the prepared conversation. Retries of the same intent reuse request_id.
    Commit {
        request_id: String,
        preview_id: String,
        target: Target,
        agent_handle: String,
    },
    Cancel {
        preview_id: String,
    },
    /// An ascending, read-only page ending before the exclusive sequence cursor.
    HistoryPage {
        channel_id: String,
        before_seq: Option<u64>,
        limit: usize,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Response {
    Sources {
        page: SourcePage,
    },
    Prepared {
        preview_id: String,
        source: Source,
        message_count: usize,
    },
    PreviewPage {
        messages: Vec<Message>,
        next_offset: Option<usize>,
    },
    Committed {
        receipt: Receipt,
    },
    Cancelled,
    HistoryPage {
        messages: Vec<ChannelMessage>,
        next_before_seq: Option<u64>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::DaemonRequest;
    use serde_json::json;

    #[test]
    fn preview_requires_explicit_permission_to_create_a_provider_fork() {
        let raw = json!({
            "type": "conversation", "session_id": "client", "handle": "owner",
            "request": {"op": "prepare", "harness": "antigravity", "id": "demo"}
        });
        let parsed: DaemonRequest = serde_json::from_value(raw).unwrap();
        assert!(matches!(
            parsed,
            DaemonRequest::Conversation {
                request: Request::Prepare {
                    allow_fork: false,
                    ..
                },
                ..
            }
        ));
    }

    #[test]
    fn sharing_requires_an_explicit_audience_and_visibility() {
        let mut target = json!({"kind":"existing", "channel_id":"ch-1"});
        assert!(serde_json::from_value::<Target>(target.clone()).is_err());
        target["expected_member_ids"] = json!(["owner"]);
        assert!(serde_json::from_value::<Target>(target.clone()).is_err());
        target["expected_visibility"] = json!("private");
        let parsed: Target = serde_json::from_value(target.clone()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), target);
    }
}
