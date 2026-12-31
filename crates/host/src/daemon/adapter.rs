//! Adapter attachment lifecycle and bounded wire-frame encoding / redaction.

use super::field_present;
use crate::language::Exposure;
use crate::repl::ReplManager;
use crate::sessions::skills::WorkbenchSkills;
use cant_protocol::daemon::{DaemonEvent, DaemonRequest, DaemonResponse, WsServerFrame};
use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) fn truncate_repl_event_output(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}\n… (truncated)", &text[..end])
}

// A launch belongs only on AttachManagedV1. In particular, a legacy attach
// must not silently discard a launch (even null) as an unknown field.
pub(crate) fn unstamped_adapter_frame(frame: &[u8]) -> bool {
    #[derive(serde::Deserialize)]
    struct Envelope {
        #[serde(default, deserialize_with = "field_present")]
        launch: bool,
    }
    serde_json::from_slice::<Envelope>(frame).is_ok_and(|fields| !fields.launch)
}

pub(crate) struct AdapterConnection<'a> {
    manager: &'a ReplManager,
    session: Arc<crate::adapter::AdapterSession>,
    // None is legacy; zero precedes the first managed update.
    revision: Option<u64>,
}

impl Drop for AdapterConnection<'_> {
    fn drop(&mut self) {
        self.manager.adapters().detach(&self.session);
    }
}

impl<'a> AdapterConnection<'a> {
    pub(crate) fn managed_closed(&self) -> Option<CancellationToken> {
        self.session.managed_closed().cloned()
    }

    pub(crate) fn resolve_result(
        &self,
        call_id: &str,
        ok: bool,
        value: Option<serde_json::Value>,
        error: Option<String>,
    ) {
        self.session.resolve_result(call_id, ok, value, error);
    }

    pub(crate) fn forward_progress(&self, call_id: &str, chunk: String) {
        if self.revision.is_none() {
            self.session.forward_progress(call_id, chunk);
        }
    }

    pub(crate) fn handle_update(&mut self, request: DaemonRequest) -> Result<DaemonResponse, ()> {
        match (self.revision, request) {
            (
                Some(last),
                DaemonRequest::UpdateManagedCapabilitiesV1 {
                    revision,
                    capabilities,
                },
            ) if revision > last && (last != 0 || revision == 1) => {
                self.session
                    .update_managed(self.manager.sessions(), capabilities)
                    .map_err(|_| ())?;
                self.revision = Some(revision);
                Ok(DaemonResponse::ManagedCapabilitiesUpdated { revision })
            }
            (
                None,
                DaemonRequest::UpdateCapabilities {
                    capabilities,
                    workbench_skills,
                },
            ) => {
                let skills = match workbench_skills.map(WorkbenchSkills::try_from).transpose() {
                    Ok(skills) => skills,
                    Err(message) => return Ok(DaemonResponse::Error { message }),
                };
                let rejected = self.session.update(capabilities, skills);
                if rejected.is_empty() {
                    Ok(DaemonResponse::Ok)
                } else {
                    let summary = rejected
                        .iter()
                        .map(|r| format!("{} ({:?}): {}", r.tool_name, r.api_path, r.reason))
                        .collect::<Vec<_>>()
                        .join("; ");
                    Ok(DaemonResponse::Error {
                        message: format!(
                            "Rejected {} external capability spec(s): {summary}",
                            rejected.len()
                        ),
                    })
                }
            }
            _ => Err(()),
        }
    }
}

pub(crate) fn attach_adapter_connection<'a>(
    manager: &'a ReplManager,
    request: DaemonRequest,
    outbound: mpsc::Sender<WsServerFrame>,
) -> Result<(AdapterConnection<'a>, DaemonResponse), String> {
    const REJECTED: &str = "Adapter attach rejected";
    if manager.language().identity().integration().exposure != Exposure::SessionId {
        return Err(REJECTED.into());
    }
    let (session, rejected_capabilities, revision, rotation_policy_v1, guest_policy_v1) =
        match request {
            DaemonRequest::AttachAdapter {
                rotation_policy_v1,
                guest_policy_v1,
                private_room_aware,
                adapter_id,
                session_id,
                scope,
                capabilities,
                workbench_skills,
                worker_driver,
            } => {
                {
                    let sessions = manager.sessions();
                    sessions
                        .check_legacy_adapter(&session_id)
                        .map_err(|_| REJECTED)?;
                    if sessions.janet_launches_enabled()
                        && worker_driver.as_deref().map(str::trim) == Some("pi")
                    {
                        return Err(REJECTED.into());
                    }
                }
                let (session, rejected) = manager.adapters().attach_with_skills(
                    adapter_id,
                    session_id,
                    scope,
                    private_room_aware,
                    worker_driver,
                    capabilities,
                    WorkbenchSkills::try_from(workbench_skills)?,
                    outbound,
                );
                let accepted_rotation = rotation_policy_v1
                    && rejected.is_empty()
                    && manager.adapters().claim_rotation_policy(&session);
                let accepted_guest = guest_policy_v1
                    && rejected.is_empty()
                    && manager.adapters().claim_guest_policy(&session);
                (session, rejected, None, accepted_rotation, accepted_guest)
            }
            DaemonRequest::AttachManagedV1 {
                adapter_id,
                session_id,
                launch,
                private_room_aware,
                capabilities,
                scope: cant_protocol::daemon::AdapterScope::Session,
                worker_driver: None,
            } => {
                let attach = crate::adapter::ManagedAttach {
                    adapter_id,
                    session_id,
                    launch,
                    private_room_aware,
                    capabilities,
                };
                let session = manager
                    .adapters()
                    .attach_managed(manager.sessions(), attach, outbound)
                    .map_err(|_| REJECTED)?;
                (session, vec![], Some(0), false, false)
            }
            _ => return Err(REJECTED.into()),
        };
    let ack = DaemonResponse::AdapterAttached {
        rotation_policy_v1,
        guest_policy_v1,
        adapter_id: session.adapter_id.clone(),
        rejected_capabilities,
    };
    Ok((
        AdapterConnection {
            manager,
            session,
            revision,
        },
        ack,
    ))
}

fn encode_bounded_json<T: serde::Serialize>(value: &T, max_bytes: usize) -> Result<String, String> {
    let encoded = serde_json::to_string(value).map_err(|e| e.to_string())?;
    if encoded.len() > max_bytes {
        return Err(format!(
            "Protocol message exceeds byte limit ({} > {max_bytes})",
            encoded.len()
        ));
    }
    Ok(encoded)
}

/// Encode a `DaemonResponse` for `POST /v2/rpc` with oversize `display` stripping and error redaction.
pub(crate) fn encode_daemon_response(resp: &mut DaemonResponse) -> Result<String, String> {
    let encoded = match encode_bounded_json(resp, DEFAULT_MAX_PROTOCOL_BYTES) {
        Ok(s) => s,
        Err(error) => {
            let stripped = match resp {
                DaemonResponse::SessionActivities { activities, .. } => {
                    let mut removed = false;
                    for row in activities {
                        removed |= row.display.take().is_some();
                    }
                    removed
                }
                DaemonResponse::Repl(reply) => reply
                    .raw_value
                    .as_mut()
                    .filter(|raw| raw.get("kind").is_some_and(|kind| kind == "python"))
                    .and_then(serde_json::Value::as_object_mut)
                    .and_then(|raw| raw.remove("display"))
                    .is_some(),
                _ => false,
            };
            if stripped {
                encode_bounded_json(resp, DEFAULT_MAX_PROTOCOL_BYTES)?
            } else {
                return Err(error);
            }
        }
    };
    if matches!(resp, DaemonResponse::Error { .. }) {
        Ok(crate::pool::runtime::redact(encoded))
    } else {
        Ok(encoded)
    }
}

/// Encode a `WsServerFrame` for `/v2/ws` with oversize `display` stripping and event/error redaction.
pub(crate) fn encode_ws_frame(frame: &mut WsServerFrame) -> Result<String, String> {
    let encoded = match encode_bounded_json(frame, DEFAULT_MAX_PROTOCOL_BYTES) {
        Ok(s) => s,
        Err(error) => {
            let stripped = match frame {
                WsServerFrame::Event {
                    event: DaemonEvent::SessionActivity { display, .. },
                    ..
                } => display.take().is_some(),
                WsServerFrame::Response {
                    response: DaemonResponse::SessionActivities { activities, .. },
                    ..
                } => {
                    let mut removed = false;
                    for row in activities {
                        removed |= row.display.take().is_some();
                    }
                    removed
                }
                WsServerFrame::Response {
                    response: DaemonResponse::Repl(reply),
                    ..
                } => reply
                    .raw_value
                    .as_mut()
                    .filter(|raw| raw.get("kind").is_some_and(|kind| kind == "python"))
                    .and_then(serde_json::Value::as_object_mut)
                    .and_then(|raw| raw.remove("display"))
                    .is_some(),
                _ => false,
            };
            if stripped {
                encode_bounded_json(frame, DEFAULT_MAX_PROTOCOL_BYTES)?
            } else {
                return Err(error);
            }
        }
    };
    let should_redact = matches!(
        frame,
        WsServerFrame::Event { .. }
            | WsServerFrame::Error { .. }
            | WsServerFrame::Response {
                response: DaemonResponse::Error { .. },
                ..
            }
    );
    if should_redact {
        Ok(crate::pool::runtime::redact(encoded))
    } else {
        Ok(encoded)
    }
}
