//! Process-local agent views. No room publication, activity payload or durable state.

use super::{SessionEntry, SessionManager, SessionStatus, SessionsInner};
use crate::language::{Language, Presentation};
use cant_protocol::daemon::{ChannelKind, ChannelSummary, ReplToolResponse, SessionPreview};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

const MAX_VIEW_BYTES: usize = cant_protocol::runner::RoomComputation::MAX_RESULT_BYTES;
const PER_ROOM: usize = 6;
const GLOBAL: usize = 32;
const REPLY_BUDGET: usize = 3 * MAX_VIEW_BYTES;

// Store compact JSON, not expanded Value trees: at most 16 MiB of documents
// globally and 1.5 MiB in a reply, leaving space for IDs in the 2 MiB frame.
struct Snapshot {
    channel_id: String,
    session_id: String,
    call_id: String,
    revision: u64,
    view: Box<[u8]>,
}

#[derive(Default)]
pub(super) struct Previews {
    recent: VecDeque<Arc<Snapshot>>,
    // At most one counter per managed session, removed with the session.
    revisions: HashMap<String, u64>,
}

impl Previews {
    fn push(&mut self, snapshot: Snapshot) {
        // Keep the newest PER_ROOM - 1 existing views of this room.
        let mut count = 0;
        self.recent.retain(|entry| {
            if entry.channel_id != snapshot.channel_id {
                return true;
            }
            count += 1;
            count < PER_ROOM
        });
        self.recent.push_front(Arc::new(snapshot));
        self.recent.truncate(GLOBAL);
    }

    pub(super) fn remove_session(&mut self, session_id: &str) {
        self.revisions.remove(session_id);
        self.recent.retain(|entry| entry.session_id != session_id);
    }
}

fn encoded_view(
    reply: &ReplToolResponse,
    language: Language,
    accepts: impl FnOnce(&str) -> bool,
) -> Option<Box<[u8]>> {
    // A restricted guest never borrows the primary's registered view kinds.
    if language.integration().presentation == Presentation::Plain
        || reply.is_error
        || reply.status != "ok"
    {
        return None;
    }
    let raw = reply.raw_value.as_ref()?;
    let view = raw.get("view")?;
    if raw.get("kind")? != language.program_format || !accepts(view.get("kind")?.as_str()?) {
        return None;
    }
    // The client owns the full schema and rendering checks.
    let bytes = serde_json::to_vec(view).ok()?;
    (bytes.len() <= MAX_VIEW_BYTES).then(|| bytes.into_boxed_slice())
}

// Match Kea's stable local client ID. The same-user Unix socket is the trust
// boundary; a self-reported ID is not authentication between local processes.
pub(crate) fn local_kea_id() -> String {
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("LOGNAME"))
        .unwrap_or_default();
    let slug: String = user
        .trim()
        .chars()
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '_' => c.to_ascii_lowercase(),
            _ => '-',
        })
        .collect();
    let slug = slug.trim_matches('-');
    format!("kea-{}", if slug.is_empty() { "human" } else { slug })
}

impl SessionEntry {
    pub(super) fn live_in(&self, room: &ChannelSummary) -> bool {
        self.runtime.active() && self.bound_to(room)
    }

    fn bound_to(&self, room: &ChannelSummary) -> bool {
        self.summary.status != SessionStatus::Stopped
            && self.summary.channel_id.as_ref() == Some(&room.id)
            && room.member_ids.contains(&self.summary.id)
    }
}

impl SessionManager {
    pub(super) fn open_room(&self, viewer: &str, channel_id: &str) -> Option<ChannelSummary> {
        // channel_summary checks access by exact ID; never resolve aliases.
        self.comms
            .channel_summary(Some(viewer), channel_id)
            .filter(|room| {
                room.kind == ChannelKind::Room && !room.closed && room.archived_at.is_none()
            })
    }

    pub(super) fn local_kea_room(
        &self,
        inner: &SessionsInner,
        viewer: &str,
        channel_id: &str,
    ) -> Result<ChannelSummary, String> {
        Self::check_local_kea(inner, viewer)?;
        self.open_room(viewer, channel_id)
            .ok_or_else(|| "Unknown or inaccessible room.".into())
    }

    pub(super) fn check_local_kea(inner: &SessionsInner, viewer: &str) -> Result<(), String> {
        if viewer != local_kea_id() || inner.sessions.contains_key(viewer) {
            return Err("Unknown or inaccessible room.".into());
        }
        Ok(())
    }

    pub(super) fn encode_repl_preview(
        &self,
        language: Language,
        reply: &ReplToolResponse,
    ) -> Option<Box<[u8]>> {
        encoded_view(reply, language, |kind| self.preludes.accepts(kind))
    }

    pub(super) fn capture_repl_preview(
        &self,
        inner: &mut SessionsInner,
        session_id: &str,
        call_id: &str,
        view: Box<[u8]>,
    ) {
        let Some(agent) = inner.sessions.get(session_id) else {
            return;
        };
        // Never follow parent_session_id or trust a workspace's room hint.
        let Some(channel_id) = agent.summary.channel_id.as_deref() else {
            return;
        };
        let Some(room) = self.open_room(session_id, channel_id) else {
            return;
        };
        if !agent.live_in(&room) {
            return;
        }
        let last = inner
            .previews
            .revisions
            .entry(session_id.into())
            .or_default();
        let Some(revision) = last.checked_add(1) else {
            return;
        };
        *last = revision;
        inner.previews.push(Snapshot {
            channel_id: room.id,
            session_id: session_id.into(),
            call_id: call_id.into(),
            revision,
            view,
        });
    }

    pub(crate) fn session_previews(
        &self,
        viewer: &str,
        channel_id: &str,
    ) -> Result<Vec<SessionPreview>, String> {
        let inner = self.inner.lock().unwrap();
        let room = self.local_kea_room(&inner, viewer, channel_id)?;
        let entries: Vec<_> = inner
            .previews
            .recent
            .iter()
            .filter(|snapshot| {
                snapshot.channel_id == channel_id
                    && inner
                        .sessions
                        .get(&snapshot.session_id)
                        .is_some_and(|agent| agent.bound_to(&room))
            })
            .cloned()
            .collect();
        drop(inner);

        // Unmount hides rather than evicts retained snapshots. A remount can
        // reveal them again until normal eviction. Use one registry revision
        // for the whole response, decoding outside the sessions lock.
        let kinds = self.preludes.preview_kinds();
        let mut remaining = REPLY_BUDGET;
        let mut previews = Vec::new();
        for snapshot in entries {
            let view: serde_json::Value =
                serde_json::from_slice(&snapshot.view).map_err(|e| e.to_string())?;
            if !view["kind"].as_str().is_some_and(|k| kinds.contains(k)) {
                continue;
            }
            let Some(rest) = remaining.checked_sub(snapshot.view.len()) else {
                break;
            };
            remaining = rest;
            previews.push(SessionPreview {
                session_id: snapshot.session_id.clone(),
                call_id: snapshot.call_id.clone(),
                revision: snapshot.revision,
                view,
            });
        }
        Ok(previews)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::language::{TEST_JANET, TEST_PSYCHOSCRIPT};
    use serde_json::json;

    #[test]
    fn only_successful_structured_views_within_the_encoded_limit() {
        let view = json!({"kind":"demo.card/v1","type":"text","text":""});
        let mut reply = ReplToolResponse {
            text: view.to_string(),
            is_error: false,
            workspace_id: "demo".into(),
            generation: 1,
            submission_id: Some(1),
            status: "ok".into(),
            raw_value: None,
            completion_names: Vec::new(),
        };
        assert!(encoded_view(&reply, TEST_JANET, |kind| kind == "demo.card/v1").is_none());
        for invalid in [
            json!({"kind":"other","view":view}),
            json!({"kind":"janet","preview":view.to_string()}),
            json!({"kind":"janet","view":{"kind":"demo.data/v1"}}),
        ] {
            reply.raw_value = Some(invalid);
            assert!(encoded_view(&reply, TEST_JANET, |kind| kind == "demo.card/v1").is_none());
        }
        reply.raw_value = Some(json!({"kind":"javascript","view":view}));
        assert!(encoded_view(&reply, TEST_PSYCHOSCRIPT, |_| true).is_none());
        let mut exact = view.clone();
        exact["text"] = json!("x".repeat(MAX_VIEW_BYTES - view.to_string().len()));
        reply.raw_value = Some(json!({"kind":"janet","view":exact}));
        reply.is_error = true;
        assert!(encoded_view(&reply, TEST_JANET, |kind| kind == "demo.card/v1").is_none());
        reply.is_error = false;
        assert_eq!(
            encoded_view(&reply, TEST_JANET, |kind| kind == "demo.card/v1")
                .unwrap()
                .len(),
            MAX_VIEW_BYTES
        );
        reply.raw_value.as_mut().unwrap()["view"]["text"] =
            json!(format!("{}!", exact["text"].as_str().unwrap()));
        assert!(encoded_view(&reply, TEST_JANET, |kind| kind == "demo.card/v1").is_none());
    }

    #[test]
    fn snapshots_evict_oldest_across_rooms_too() {
        let mut cache = Previews::default();
        for i in 0..=GLOBAL {
            cache.push(Snapshot {
                channel_id: format!("ch-{i}"),
                session_id: format!("agent-{i}"),
                call_id: "repl-1".into(),
                revision: 1,
                view: Box::default(),
            });
        }
        assert_eq!(cache.recent.len(), GLOBAL);
        assert_eq!(cache.recent.back().unwrap().channel_id, "ch-1");
    }
}
