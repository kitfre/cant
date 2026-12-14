//! The local human RPC owns previews. No transcript, native handle, or file
//! path supplied by a client is ever passed to a driver.
#[cfg(all(test, unix))]
mod tests;

use super::*;
use crate::comms::import::{page_len, Destination};
use crate::store::import::Key;
use cant_protocol::conversation::{Harness, Request, Response, Target};
use std::time::Duration;

const INVALID: &str = "Preview expired, consumed or unavailable; prepare again";
const TTL: Duration = Duration::from_secs(15 * 60);
const MAX_PREVIEWS: usize = 4;

struct Preview {
    owner: String,
    created: Instant,
    prepared: sources::Prepared,
}

#[derive(Default)]
pub(super) struct Imports {
    previews: Mutex<HashMap<String, Preview>>,
    // Serialize confirmation through native fork, not just through the database
    // write. A lost reply must not turn a retry into a second provider fork.
    confirming: tokio::sync::Mutex<()>,
}

impl Imports {
    fn cache(&self, owner: &str, prepared: sources::Prepared) -> Result<Response, String> {
        // Keep metadata-only responses (including the source's model and cwd)
        // well inside a frame, independently of the transcript's page size.
        if serde_json::to_vec(&prepared.source)
            .map_err(|e| e.to_string())?
            .len()
            > 64 * 1024
        {
            return Err("Conversation metadata is too large to import".into());
        }
        let preview_id = Uuid::new_v4().to_string();
        let response = Response::Prepared {
            preview_id: preview_id.clone(),
            source: prepared.source.clone(),
            message_count: prepared.messages.len(),
        };
        let mut previews = self.previews.lock().unwrap();
        previews.retain(|_, p| p.created.elapsed() < TTL);
        if previews.len() >= MAX_PREVIEWS {
            return Err("Too many open previews; cancel a preview first".into());
        }
        previews.insert(
            preview_id,
            Preview {
                owner: owner.into(),
                created: Instant::now(),
                prepared,
            },
        );
        Ok(response)
    }

    fn take(&self, owner: &str, id: &str) -> Result<sources::Prepared, String> {
        let mut previews = self.previews.lock().unwrap();
        if !previews.get(id).is_some_and(|p| p.owner == owner) {
            return Err(INVALID.into());
        }
        let p = previews.remove(id).unwrap();
        if p.created.elapsed() >= TTL {
            return Err(INVALID.into());
        }
        Ok(p.prepared)
    }

    fn page(&self, owner: &str, id: &str, offset: usize) -> Result<Response, String> {
        let previews = self.previews.lock().unwrap();
        let p = previews
            .get(id)
            .filter(|p| p.owner == owner && p.created.elapsed() < TTL)
            .ok_or(INVALID)?;
        let messages = &p.prepared.messages;
        let tail = messages.get(offset..).ok_or("Invalid preview offset")?;
        let count = page_len(tail.iter(), 500)?;
        let end = offset + count;
        Ok(Response::PreviewPage {
            messages: tail[..count].to_vec(),
            next_offset: (end < messages.len()).then_some(end),
        })
    }
}

fn digest(value: impl serde::Serialize) -> Result<String, String> {
    Ok(
        blake3::hash(&serde_json::to_vec(&value).map_err(|e| e.to_string())?)
            .to_hex()
            .to_string(),
    )
}

impl SessionManager {
    pub(crate) async fn conversation(
        self: &Arc<Self>,
        owner: &str,
        handle: &str,
        request: Request,
    ) -> Result<Response, String> {
        if owner.trim().is_empty() || handle.trim().is_empty() {
            return Err("Missing human identity".into());
        }
        match request {
            Request::List { harness, cursor } => Ok(Response::Sources {
                page: sources::list(harness, cursor).await?,
            }),
            Request::Prepare {
                harness,
                id,
                allow_fork,
            } => {
                if !self.store.as_ref().is_some_and(|s| s.is_persistent()) {
                    return Err("Import requires durable storage".into());
                }
                let prepared = sources::preview(harness, id, allow_fork).await?;
                self.imports.cache(owner, prepared)
            }
            Request::PreviewPage { preview_id, offset } => {
                self.imports.page(owner, &preview_id, offset)
            }
            Request::Cancel { preview_id } => {
                self.imports.take(owner, &preview_id)?;
                Ok(Response::Cancelled)
            }
            Request::HistoryPage {
                channel_id,
                before_seq,
                limit,
            } => self
                .comms
                .history_page(owner, &channel_id, before_seq, limit),
            Request::Commit {
                request_id,
                preview_id,
                target,
                agent_handle,
            } => {
                if request_id.trim().is_empty() {
                    return Err("Import requires a request ID".into());
                }
                let key = Key {
                    request: digest((owner, request_id))?,
                    intent: digest((&preview_id, &target, &agent_handle, handle))?,
                };
                let _guard = self.imports.confirming.lock().await;
                let store = self
                    .store
                    .as_ref()
                    .filter(|s| s.is_persistent())
                    .ok_or("Import requires durable storage")?;
                if let Some(receipt) = store.import_receipt(&key)? {
                    if !self
                        .comms
                        .can_access_channel(Some(owner), &receipt.channel_id)
                    {
                        return Err("Destination no longer accessible".into());
                    }
                    return Ok(Response::Committed { receipt });
                }
                let prepared = self.imports.take(owner, &preview_id)?;
                let source = &prepared.source;
                let source_key = digest((source.harness, &source.id))?;
                let (channel, role) = match &target {
                    Target::NewPrivate { .. } => (None, AgentRole::Steward),
                    Target::Existing { channel_id, .. } => {
                        (Some(channel_id.as_str()), AgentRole::Peer)
                    }
                };
                store.check_import_source(&source_key, channel)?;
                let cwd = Path::new(&source.cwd);
                if !cwd.is_absolute() || !cwd.is_dir() {
                    return Err("Original conversation working directory is unavailable".into());
                }
                let dest = Destination {
                    owner,
                    handle,
                    cwd,
                    target: &target,
                    agent_handle: &agent_handle,
                };
                self.comms.check_import(&dest, &prepared.messages)?;
                let driver = match source.harness {
                    Harness::Pi => "pi",
                    Harness::Codex => "codex",
                    Harness::Antigravity => "agy",
                };
                let sid = format!("sess_{}", Uuid::new_v4().simple());
                let pi_target = if driver == "pi" {
                    store.pi_session_path(&sid)
                } else {
                    None
                };
                let native = sources::fork(&prepared, pi_target.as_deref()).await?;
                let install = || {
                    let mut inner = self.inner.lock().unwrap();
                    if inner.sessions.values().any(|entry| {
                        entry
                            .driver_handle_json
                            .as_deref()
                            .and_then(|s| serde_json::from_str::<DriverSessionHandle>(s).ok())
                            .as_ref()
                            == Some(&native)
                    }) {
                        return Err(
                            "Another managed agent already owns this native conversation".into(),
                        );
                    }
                    let mut entry = SessionEntry {
                        summary: SessionSummary {
                            id: sid.clone(),
                            driver: driver.into(),
                            cwd: source.cwd.clone(),
                            model: source.model.clone(),
                            available_models: vec![],
                            channel_id: None,
                            handle: Some(agent_handle.clone()),
                            parent_session_id: None,
                            role,
                            status: SessionStatus::Hibernated,
                            last_error: None,
                            resume_mode: None,
                            interrupted_turn_seq: None,
                            last_turn_metrics: None,
                        },
                        imported_through: None,
                        turns: vec![],
                        next_turn_seq: 0,
                        system_prompt: None,
                        driver_handle_json: Some(
                            serde_json::to_string(&native).map_err(|e| e.to_string())?,
                        ),
                        in_flight_turn_seq: None,
                        interrupted: None,
                        resume_mode: None,
                        created_at: now_ms(),
                        runtime_gen: 0,
                        runtime: SessionRuntime::Detached,
                        pending_permissions: HashMap::new(),
                    };
                    let row = entry.to_store_row(Some(store.daemon_epoch_id().into()));
                    let receipt =
                        self.comms
                            .import_history(dest, row, key, source_key, prepared.messages)?;
                    entry.summary.channel_id = Some(receipt.channel_id.clone());
                    entry.imported_through = Some(receipt.last_seq);
                    let session = entry.summary.clone();
                    inner.order.push(sid.clone());
                    inner.sessions.insert(sid.clone(), entry);
                    drop(inner);
                    self.emit(&sid, DaemonEvent::SessionUpdated { session });
                    Ok(Response::Committed { receipt })
                };
                let result = install();
                if result.is_err() {
                    // Only a successful no-clobber fork into this exact managed path
                    // belongs to us. Never unlink a source or provider-reported path.
                    if let Some(path) = pi_target {
                        let _ = std::fs::remove_file(path);
                    }
                }
                result
            }
        }
    }
}
