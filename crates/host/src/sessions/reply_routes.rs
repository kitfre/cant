//! Sequential reverse calls on the original send socket. The route never travels in the
//! message, prompt, shared environment or durable session. Only schemas survive a turn.
use crate::{
    capability::{CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta},
    comms::{CommsHub, SendResult},
};
use async_trait::async_trait;
use cant_protocol::{daemon::ExternalCapabilitySpec, runner::is_valid_api_path};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const MAX_REPLY_NAMES: usize = 64;
const MAX_INPUT_SHAPE_BYTES: usize = 16 * 1024;

type Message = (String, u64);
pub(crate) type Reply = Result<Value, String>;
pub(crate) struct Call {
    pub caller: String,
    pub tool: String,
    pub args: Value,
    pub cancel: CancellationToken,
    pub reply: oneshot::Sender<Reply>,
}
struct Pending {
    sender: String,
    specs: Arc<[CapabilityMeta]>,
    // Multiple turns may see a message. Only the first calling turn may continue.
    owner: Option<Weak<Origin>>,
    // No sender while a call is in flight: refuse overlap, never queue a retry.
    socket: Option<oneshot::Sender<Call>>,
}
#[derive(Default)]
pub(crate) struct Routes {
    pending: Mutex<HashMap<Message, Pending>>,
    sessions: Mutex<HashMap<String, Snapshot>>,
}

pub(crate) struct Socket<'a> {
    routes: &'a Routes,
    message: Message,
    pub call: oneshot::Receiver<Call>,
}
impl Socket<'_> {
    // Deliver and re-arm under the same lock as admission. An immediate next
    // call cannot race re-arming, and a vanished caller never gets a successor.
    pub fn complete(&mut self, reply: oneshot::Sender<Reply>, result: Reply) -> bool {
        let mut pending = self.routes.pending.lock().unwrap();
        let Some(route) = pending.get_mut(&self.message) else {
            return false;
        };
        if reply.send(result).is_err() {
            return false;
        }
        let (socket, call) = oneshot::channel();
        self.call = call;
        route.socket = Some(socket);
        true
    }
}
impl Drop for Socket<'_> {
    fn drop(&mut self) {
        self.routes.pending.lock().unwrap().remove(&self.message);
    }
}

struct Origin {
    message: Message,
    cancel: CancellationToken,
}
pub(super) struct Turn(Arc<Origin>);
impl Drop for Turn {
    fn drop(&mut self) {
        self.0.cancel.cancel();
    }
}

// Stable metadata across disconnect, coordination and reconnect. A submission
// only borrows its own live turn, even if it waits for the workspace mutex.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    specs: Arc<[CapabilityMeta]>,
    source: Weak<Origin>,
}
impl Routes {
    pub(crate) fn send(
        &self,
        specs: Vec<ExternalCapabilitySpec>,
        send: impl FnOnce() -> Result<SendResult, String>,
    ) -> Result<(SendResult, Socket<'_>), String> {
        let mut seen = HashSet::new();
        if specs.len() > 16
            || specs.iter().any(|s| {
                s.tool_name.len() > 1024
                    || !serde_json::to_vec(&(&s.params_schema, &s.steel_positional))
                        .is_ok_and(|shape| shape.len() <= MAX_INPUT_SHAPE_BYTES)
                    || !is_valid_api_path(&s.api_path)
                    || s.api_path.len() < 2
                    || s.tool_name != s.api_path.join("/")
                    || !seen.insert(&s.tool_name)
            })
        {
            return Err("Invalid or duplicate reply capability".into());
        }
        let specs = specs.into_iter().map(CapabilityMeta::from).collect();
        // Dispatch can immediately wake an agent. Install before its turn can
        // bind the sequence number. Never hold this lock over socket I/O.
        let mut pending = self.pending.lock().unwrap();
        let result = send()?;
        let message = (result.channel_id.clone(), result.message.seq);
        let (socket, call) = oneshot::channel();
        pending.insert(
            message.clone(),
            Pending {
                sender: result.message.from.clone(),
                specs,
                owner: None,
                socket: Some(socket),
            },
        );
        Ok((
            result,
            Socket {
                routes: self,
                message,
                call,
            },
        ))
    }

    pub(super) fn activate(&self, session: &str, room: &str, seq: u64) -> Option<Turn> {
        let message = (room.to_owned(), seq);
        let specs = self.pending.lock().unwrap().get(&message)?.specs.clone();
        let origin = Arc::new(Origin {
            message,
            cancel: CancellationToken::new(),
        });
        self.sessions.lock().unwrap().insert(
            session.into(),
            Snapshot {
                specs,
                source: Arc::downgrade(&origin),
            },
        );
        Some(Turn(origin))
    }
    pub(crate) fn snapshot(&self, session: &str) -> Snapshot {
        self.sessions
            .lock()
            .unwrap()
            .get(session)
            .cloned()
            .unwrap_or_default()
    }
    pub(super) fn forget(&self, session: &str) {
        if let Some(origin) = self
            .sessions
            .lock()
            .unwrap()
            .remove(session)
            .and_then(|s| s.source.upgrade())
        {
            origin.cancel.cancel();
        }
    }

    fn request(
        &self,
        comms: &CommsHub,
        caller: &str,
        cap: &ClientCapability,
        args: Value,
    ) -> Option<oneshot::Receiver<Reply>> {
        let source = cap.source.upgrade()?;
        let room = comms.channel_summary(Some(caller), &source.message.0)?;
        if room.closed
            || room.archived_at.is_some()
            || !room.member_ids.iter().any(|id| id == caller)
        {
            return None;
        }
        let mut pending = self.pending.lock().unwrap();
        let route = pending.get_mut(&source.message)?;
        if source.cancel.is_cancelled()
            || !room.member_ids.contains(&route.sender)
            || !route.specs.contains(&cap.meta)
            || route
                .owner
                .as_ref()
                .is_some_and(|owner| !owner.ptr_eq(&cap.source))
        {
            return None;
        }
        let socket = route.socket.take()?;
        route.owner = Some(cap.source.clone());
        let (reply, rx) = oneshot::channel();
        socket
            .send(Call {
                caller: caller.into(),
                tool: cap.meta.tool_name.clone(),
                args,
                cancel: source.cancel.clone(),
                reply,
            })
            .ok()?;
        Some(rx)
    }
}

/// Per runner generation, never per socket. Pin a reply procedure's path and
/// call contract, not its documentation or any live route. Older callbacks
/// must never silently acquire a different meaning when a client changes.
#[derive(Clone, Default)]
pub(crate) struct Contracts {
    shapes: HashMap<String, blake3::Hash>,
    sealed: bool,
}

impl Contracts {
    pub(crate) fn seal(&mut self) {
        self.sealed = true;
    }

    fn accept(
        &mut self,
        meta: &CapabilityMeta,
        fixed: &[CapabilityMeta],
        language: &dyn crate::language::GuestLanguage,
    ) -> bool {
        // Reply specs always use Single, with tool_name equal to the joined path.
        // Only input schemas and argument hints affect the procedure's call shape.
        let Ok(shape) =
            serde_json::to_vec(&(&meta.api_path, &meta.params_schema, &meta.language_hints))
        else {
            return false;
        };
        let digest = blake3::hash(&shape);
        let key = language.binding_key(&meta.api_path);
        if let Some(previous) = self.shapes.get(&key) {
            return *previous == digest;
        }
        // Bound retained native procedures across client churn and never cause
        // an ordinary binding to switch to a fallback spelling.
        if self.sealed
            || self.shapes.len() >= MAX_REPLY_NAMES
            || fixed
                .iter()
                .any(|m| language.binding_key(&m.api_path) == key)
        {
            return false;
        }
        self.shapes.insert(key, digest);
        true
    }
}

struct ClientCapability {
    meta: CapabilityMeta,
    source: Weak<Origin>,
}
impl Snapshot {
    pub(crate) fn extend(
        &self,
        catalog: &CapabilityCatalog,
        caps: &mut Vec<Arc<dyn Capability>>,
        metas: &mut Vec<CapabilityMeta>,
        disabled: &[String],
        language: &dyn crate::language::GuestLanguage,
        contracts: &mut [Contracts],
    ) {
        let fixed = metas.len();
        for meta in self.specs.iter() {
            if catalog.get_by_api_path(&meta.api_path).is_some()
                || catalog.get_by_tool_name(&meta.tool_name).is_some()
                || caps.iter().any(|c| {
                    c.meta().api_path == meta.api_path || c.meta().tool_name == meta.tool_name
                })
                || crate::capability::is_path_disabled(&meta.api_path, disabled)
                || !contracts
                    .iter_mut()
                    .all(|c| c.accept(meta, &metas[..fixed], language))
            {
                continue;
            }
            metas.push(meta.clone());
            caps.push(Arc::new(ClientCapability {
                meta: meta.clone(),
                source: self.source.clone(),
            }));
        }
    }
}
#[async_trait]
impl Capability for ClientCapability {
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        let unavailable = || {
            CapabilityError::exec(
                "ClientUnavailable",
                "No live originating client for this reply, or another call is in progress",
            )
        };
        let rx = ctx
            .sessions
            .reply_routes
            .request(&ctx.comms, &ctx.session_id, self, args)
            .ok_or_else(unavailable)?;
        tokio::time::timeout(Duration::from_secs(20), rx)
            .await
            .map_err(|_| CapabilityError::exec("ClientTimeout", "Client response unconfirmed"))?
            .map_err(|_| unavailable())?
            .map_err(|msg| CapabilityError::exec("ClientError", msg))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comms::SessionAdmission;
    use cant_protocol::daemon::{HarnessKind, RoomPrompts};
    use serde_json::json;
    use std::path::Path;

    fn example() -> ExternalCapabilitySpec {
        ExternalCapabilitySpec {
            tool_name: "demo/select".into(),
            api_path: vec!["demo".into(), "select".into()],
            description: "Select an item".into(),
            params_schema: json!({"type":"object","properties":{"item":{"type":"string"}}}),
            result_schema: json!({"type":"object"}),
            steel_positional: Some(vec!["item".into()]),
        }
    }
    fn capability(snapshot: Snapshot) -> ClientCapability {
        ClientCapability {
            meta: snapshot.specs[0].clone(),
            source: snapshot.source,
        }
    }
    #[tokio::test]
    async fn queued_same_sender_messages_never_borrow_a_later_reply() {
        let routes = Routes::default();
        let comms = CommsHub::new();
        let cwd = Path::new("/workspace/demo");
        let room = comms
            .open_private_room("owner", "editor", cwd, None, RoomPrompts::default())
            .unwrap()
            .id;
        comms
            .bind_new_session(
                "agent",
                cwd,
                HarnessKind::Pi,
                Some("guide"),
                &room,
                SessionAdmission::LocalAdmin,
            )
            .unwrap();
        let send = || {
            routes
                .send(vec![example()], || {
                    comms.send_message("owner", cwd, &room, "select".into())
                })
                .unwrap()
        };
        let (first, mut a) = send();
        let (second, mut b) = send();
        let turn_a = routes.activate("agent", &room, first.message.seq).unwrap();
        let old = capability(routes.snapshot("agent"));
        assert!(routes
            .request(&comms, "stranger", &old, Value::Null)
            .is_none());
        drop(turn_a);
        let between = capability(routes.snapshot("agent"));
        let turn_b = routes.activate("agent", &room, second.message.seq).unwrap();
        let current = capability(routes.snapshot("agent"));
        assert_eq!(old.meta, current.meta);
        for stale in [old, between] {
            assert!(routes
                .request(&comms, "agent", &stale, Value::Null)
                .is_none());
        }
        let reply = routes
            .request(&comms, "agent", &current, json!({"item":"A"}))
            .unwrap();
        assert!(a.call.try_recv().is_err());
        let call = b.call.try_recv().unwrap();
        assert_eq!(call.tool, "demo/select");
        assert_eq!(call.args, json!({"item":"A"}));
        assert!(routes
            .request(&comms, "agent", &current, Value::Null)
            .is_none());
        assert!(b.complete(call.reply, Err("Not available".into())));
        assert_eq!(reply.await.unwrap().unwrap_err(), "Not available");
        // A distinct turn for the very same message can't inherit the route.
        let _other_turn = routes.activate("agent", &room, second.message.seq).unwrap();
        let other = capability(routes.snapshot("agent"));
        assert!(routes
            .request(&comms, "agent", &other, Value::Null)
            .is_none());
        let _next = routes
            .request(&comms, "agent", &current, Value::Null)
            .unwrap();
        let next = b.call.try_recv().unwrap();
        drop(turn_b);
        assert!(next.cancel.is_cancelled());
        let (third, c) = send();
        let _turn = routes.activate("agent", &room, third.message.seq).unwrap();
        let live = capability(routes.snapshot("agent"));
        drop(c);
        assert!(routes
            .request(&comms, "agent", &live, Value::Null)
            .is_none());
    }
    #[test]
    fn invalid_reply_spec_does_not_send() {
        let routes = Routes::default();
        assert!(routes
            .send(vec![example(), example()], || panic!("unexpected send"))
            .is_err());
        let mut huge = example();
        huge.params_schema = json!({"enum":["a".repeat(MAX_INPUT_SHAPE_BYTES)]});
        assert!(routes
            .send(vec![huge], || panic!("unexpected send"))
            .is_err());
    }
}
