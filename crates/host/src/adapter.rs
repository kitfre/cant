//! Reverse-RPC AdapterHub: lets connected harness adapters (like Pi) dynamically register
//! session-scoped external capabilities (e.g. Pi native `mcp/*` tools) and external
//! `WorkerDriver`s (e.g. Pi SDK workers) over a persistent Unix-socket connection.

use crate::capability::{Arguments, CallContext, Capability, CapabilityError, CapabilityMeta};
use crate::jobs::driver::{ProgressCallback, WorkerDriver, WorkerOutcome, WorkerSpec};
use crate::sessions::skills::WorkbenchSkills;
use async_trait::async_trait;
use cant_protocol::daemon::{
    AdapterScope, ExternalCapabilitySpec, ExternalWorkerSpec, RejectedCapability, WsServerFrame,
};
use cant_protocol::runner::is_valid_api_path;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock, Weak};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod guest;
mod managed;
mod rotation;
use cant_protocol::daemon::ReplLaunchId;
pub(crate) use managed::ManagedAttach;

impl From<ExternalCapabilitySpec> for CapabilityMeta {
    fn from(spec: ExternalCapabilitySpec) -> Self {
        CapabilityMeta {
            tool_name: spec.tool_name,
            api_path: spec.api_path,
            description: spec.description,
            params_schema: spec.params_schema,
            result_schema: spec.result_schema,
            arguments: match spec.positional {
                Some(positional) => Arguments::Fields {
                    positional,
                    keywords: Default::default(),
                },
                None => Arguments::Inferred,
            },
        }
    }
}

/// Stable external call identity for adapter and reply generation locks.
/// Preserves omitted vs explicitly empty positional. Help and result schemas aren't inputs.
pub(crate) fn contract_bytes(meta: &CapabilityMeta) -> serde_json::Result<Vec<u8>> {
    use serde_json::json;
    let layout = match &meta.arguments {
        Arguments::Fields {
            positional,
            keywords,
        } => {
            let mut layout = json!({"positional": positional});
            if !keywords.is_empty() {
                layout["keywords"] = json!(keywords);
            }
            layout
        }
        _ => json!({}),
    };
    serde_json::to_vec(&(&meta.tool_name, &meta.api_path, &meta.params_schema, layout))
}

pub struct PendingWorker {
    pub tx: oneshot::Sender<Result<Value, String>>,
    pub on_progress: ProgressCallback,
}

type CapabilityReply = oneshot::Sender<Result<Value, (String, String)>>;

pub struct AdapterSession {
    pub adapter_id: String,
    pub session_id: String,
    private_room_aware: bool,
    pub driver_name: Option<String>,
    pub outbound: mpsc::Sender<WsServerFrame>,
    hub: Weak<RwLock<HubInner>>,
    managed: Option<managed::Binding>,
    pub pending_caps: Mutex<HashMap<String, CapabilityReply>>,
    pub pending_workers: Mutex<HashMap<String, PendingWorker>>,
}

impl AdapterSession {
    /// Validate and replace this adapter's registered capabilities. Specs with invalid or
    /// duplicate `api_path` / `tool_name` are rejected and returned so the daemon can report
    /// them back to the adapter rather than silently dropping them at REPL-build time.
    pub fn set_capabilities(
        self: &Arc<Self>,
        specs: Vec<ExternalCapabilitySpec>,
    ) -> Vec<RejectedCapability> {
        self.update(specs, None)
    }

    pub(crate) fn update(
        self: &Arc<Self>,
        specs: Vec<ExternalCapabilitySpec>,
        workbench_skills: Option<WorkbenchSkills>,
    ) -> Vec<RejectedCapability> {
        let (capabilities, rejected) = self.validate(specs);
        // Publish a combined snapshot only as a unit. Capability-only updates
        // retain their legacy partial-acceptance behavior.
        if workbench_skills.is_some() && !rejected.is_empty() {
            return rejected;
        }
        if let Some(hub) = self.hub.upgrade() {
            let mut guard = hub.write().unwrap();
            if let Some(entry) = guard.by_adapter_id.get_mut(&self.adapter_id) {
                if Arc::ptr_eq(&entry.session, self) {
                    entry.capabilities = capabilities;
                    if let Some(skills) = workbench_skills {
                        entry.workbench_skills = skills;
                    }
                }
            }
        }
        rejected
    }

    fn validate(
        self: &Arc<Self>,
        specs: Vec<ExternalCapabilitySpec>,
    ) -> (Vec<Arc<ExternalAdapterCapability>>, Vec<RejectedCapability>) {
        let mut caps = Vec::with_capacity(specs.len());
        let mut rejected: Vec<RejectedCapability> = Vec::new();
        let mut seen_tools = HashSet::new();
        let mut seen_paths = HashSet::new();

        for spec in specs {
            if !is_valid_api_path(&spec.api_path) {
                let reason = "invalid api_path: each segment must match [A-Za-z_$][A-Za-z0-9_$]* (use camelCase or snake_case, e.g. [\"ui\", \"getState\"])".to_string();
                eprintln!(
                    "[cantd] adapter {:?} rejected capability {:?} ({:?}): {}",
                    self.adapter_id, spec.tool_name, spec.api_path, reason
                );
                rejected.push(RejectedCapability {
                    tool_name: spec.tool_name,
                    api_path: spec.api_path,
                    reason,
                });
                continue;
            }
            // The desktop may retain panes or snapshots from a previous connection, even
            // when the current daemon has no private rooms. Check updates as well as attach.
            if !self.private_room_aware
                && (spec.api_path[0] == "ui" || spec.tool_name.starts_with("ui/"))
            {
                rejected.push(RejectedCapability {
                    tool_name: spec.tool_name,
                    api_path: spec.api_path,
                    reason: "UI adapter must support private room access checks".into(),
                });
                continue;
            }
            if !seen_tools.insert(spec.tool_name.clone()) {
                let reason = format!(
                    "duplicate tool_name {:?} in adapter capability batch",
                    spec.tool_name
                );
                eprintln!(
                    "[cantd] adapter {:?} rejected capability {:?} ({:?}): {}",
                    self.adapter_id, spec.tool_name, spec.api_path, reason
                );
                rejected.push(RejectedCapability {
                    tool_name: spec.tool_name,
                    api_path: spec.api_path,
                    reason,
                });
                continue;
            }
            if !seen_paths.insert(spec.api_path.clone()) {
                let reason = format!(
                    "duplicate api_path {:?} in adapter capability batch",
                    spec.api_path
                );
                eprintln!(
                    "[cantd] adapter {:?} rejected capability {:?} ({:?}): {}",
                    self.adapter_id, spec.tool_name, spec.api_path, reason
                );
                rejected.push(RejectedCapability {
                    tool_name: spec.tool_name,
                    api_path: spec.api_path,
                    reason,
                });
                continue;
            }
            let meta = CapabilityMeta::from(spec);
            caps.push(Arc::new(ExternalAdapterCapability {
                incarnation: crate::capability::next_incarnation(),
                meta,
                adapter: Arc::clone(self),
            }));
        }
        (caps, rejected)
    }

    // Serialize reply acceptance with replacement and detach, including
    // when a managed caller invoked a daemon-wide adapter.
    fn take_reply(&self, call_id: &str) -> Option<CapabilityReply> {
        let hub = self.hub.upgrade()?;
        let guard = hub.read().unwrap();
        let registration = match self {
            Self {
                managed: Some(binding),
                ..
            } => guard.live_managed(&binding.launch)?,
            _ => guard.by_adapter_id.get(&self.adapter_id)?,
        };
        if !std::ptr::eq(registration.session.as_ref(), self) {
            return None;
        }
        self.pending_caps.lock().unwrap().remove(call_id)
    }

    pub fn resolve_result(
        &self,
        call_id: &str,
        ok: bool,
        value: Option<Value>,
        error: Option<String>,
    ) {
        if let Some(tx) = self.take_reply(call_id) {
            // A contradictory policy decision must fall back to native policy.
            if ok
                && (error.is_none()
                    || (!call_id.starts_with(rotation::CALL_PREFIX)
                        && !call_id.starts_with(guest::CALL_PREFIX)))
            {
                let _ = tx.send(Ok(value.unwrap_or(Value::Null)));
            } else {
                let _ = tx.send(Err((
                    "ExternalCapabilityError".into(),
                    error.unwrap_or_else(|| "External capability failed.".into()),
                )));
            }
            return;
        }
        if let Some(pw) = self.pending_workers.lock().unwrap().remove(call_id) {
            if ok {
                let _ = pw.tx.send(Ok(value.unwrap_or(Value::Null)));
            } else {
                let _ = pw.tx.send(Err(
                    error.unwrap_or_else(|| "External worker failed.".into())
                ));
            }
        }
    }

    pub fn forward_progress(&self, call_id: &str, chunk: String) {
        if let Some(pw) = self.pending_workers.lock().unwrap().get(call_id) {
            (pw.on_progress)(chunk);
        }
    }

    pub fn fail_all_pending(&self, reason: &str) {
        for (_, tx) in self.pending_caps.lock().unwrap().drain() {
            let _ = tx.send(Err(("AdapterDisconnectedError".into(), reason.to_string())));
        }
        for (_, pw) in self.pending_workers.lock().unwrap().drain() {
            let _ = pw.tx.send(Err(reason.to_string()));
        }
    }
}

struct ExternalAdapterCapability {
    incarnation: u64,
    meta: CapabilityMeta,
    adapter: Arc<AdapterSession>,
}

#[async_trait]
impl Capability for ExternalAdapterCapability {
    fn incarnation(&self) -> u64 {
        self.incarnation
    }
    fn meta(&self) -> &CapabilityMeta {
        &self.meta
    }

    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        self.call_named(ctx, args, &self.meta.tool_name).await
    }

    async fn call_named(
        &self,
        ctx: &CallContext,
        args: Value,
        name: &str,
    ) -> Result<Value, CapabilityError> {
        use crate::capability::CallOrigin;
        match &ctx.origin {
            CallOrigin::Control { launch, .. } => {
                if let Some(launch) = launch {
                    return self.call_managed(ctx, launch, None, args, name).await;
                }
            }
            CallOrigin::Execution(exec) => {
                if !exec.workspace.allows_session_tools() {
                    return Err(CapabilityError::NotFound(self.meta.public_name()));
                }
                if let Some((launch, scope)) = exec.workspace.managed_caller() {
                    return self
                        .call_managed(ctx, launch, Some(scope), args, name)
                        .await;
                }
            }
        }
        let hub = self
            .adapter
            .hub
            .upgrade()
            .ok_or_else(|| CapabilityError::NotFound(self.meta.public_name()))?;
        // Ephemeral Monty can still use a legacy session provider, but a plain
        // key cannot assert a managed identity to a daemon-wide provider.
        // Check the registry before taking the hub lock, not a SID prefix.
        let managed_sid = ctx.sessions.has_session(&ctx.session_id);
        let pending = self.with_control_privacy(ctx, || {
            let guard = hub.read().unwrap();
            if managed_sid && guard.global_adapters.contains(&self.adapter.adapter_id) {
                return Err(CapabilityError::NotFound(self.meta.public_name()));
            }
            self.enqueue(
                guard.registrations(Some(&ctx.session_id)),
                &ctx.session_id,
                args,
                name,
                || true,
            )
        })?;
        pending.receive().await
    }
}

impl ExternalAdapterCapability {
    // Keep room membership stable through enqueue, never across the reply await.
    // Lock order: managed launch (if any), comms, adapter hub.
    fn with_control_privacy<T>(
        &self,
        ctx: &CallContext,
        send: impl FnOnce() -> Result<T, CapabilityError>,
    ) -> Result<T, CapabilityError> {
        if self.adapter.private_room_aware
            || !matches!(ctx.origin, crate::capability::CallOrigin::Control { .. })
        {
            return send();
        }
        ctx.comms
            .with_private_membership(&ctx.session_id, |private| {
                if private {
                    Err(CapabilityError::NotFound(self.meta.public_name()))
                } else {
                    send()
                }
            })
    }

    // The caller holds the hub read lock through the non-blocking send.
    fn enqueue<'a>(
        &self,
        registrations: impl Iterator<Item = (AdapterScope, &'a Arc<ExternalAdapterCapability>)>,
        sid: &str,
        args: Value,
        name: &str,
        live: impl FnOnce() -> bool,
    ) -> Result<PendingCall, CapabilityError> {
        let unavailable = || CapabilityError::NotFound(self.meta.public_name());
        let adapter = &self.adapter;
        let mut current = false;
        let mut claims = Claims::default();
        for (_, cap) in registrations {
            let winner = claims.register(&cap.meta);
            if std::ptr::eq(cap.as_ref(), self) {
                current = winner;
            }
        }
        if !current
            || claims.fallbacks.contains(&self.meta.api_path)
            || (name != self.meta.tool_name && claims.tools.contains(name))
        {
            return Err(unavailable());
        }
        let permit = adapter.outbound.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                CapabilityError::exec("AdapterBusyError", "Adapter queue is full; call not sent.")
            }
            mpsc::error::TrySendError::Closed(_) => unavailable(),
        })?;
        let (tx, rx) = oneshot::channel();
        let call_id = format!("extc_{}", Uuid::new_v4().simple());
        let mut pending = adapter.pending_caps.lock().unwrap();
        // Revocation can race the claims scan or pending lock. This final
        // check commits the send; queued effects cannot be recalled.
        if !live() {
            return Err(unavailable());
        }
        pending.insert(call_id.clone(), tx);
        permit.send(WsServerFrame::InvokeCapability {
            caller_session_id: Some(sid.into()),
            call_id: call_id.clone(),
            tool_name: self.meta.tool_name.clone(),
            args,
        });
        Ok(PendingCall {
            adapter: Arc::clone(adapter),
            call_id,
            rx,
        })
    }
}

// Also clean up on scope revocation or a dropped caller future.
struct PendingCall {
    adapter: Arc<AdapterSession>,
    call_id: String,
    rx: oneshot::Receiver<Result<Value, (String, String)>>,
}

impl Drop for PendingCall {
    fn drop(&mut self) {
        self.adapter
            .pending_caps
            .lock()
            .unwrap()
            .remove(&self.call_id);
    }
}

impl PendingCall {
    async fn receive(mut self) -> Result<Value, CapabilityError> {
        match (&mut self.rx).await {
            Ok(Ok(val)) => Ok(val),
            Ok(Err((name, msg))) => Err(CapabilityError::exec(name, msg)),
            Err(_) => Err(CapabilityError::exec(
                "AdapterDisconnectedError",
                "Harness adapter disconnected while executing capability.",
            )),
        }
    }
}

struct Registration {
    workbench_skills: WorkbenchSkills,
    session: Arc<AdapterSession>,
    capabilities: Vec<Arc<ExternalAdapterCapability>>,
}

#[derive(Default)]
struct HubInner {
    managed: HashMap<ReplLaunchId, Registration>,
    by_adapter_id: HashMap<String, Registration>,
    /// Maps session_id -> active session-scoped adapter_id
    by_session: HashMap<String, String>,
    /// Ordered list of active daemon-wide (`AdapterScope::Global`) adapter_ids
    global_adapters: Vec<String>,
    rotation_policy: Option<Arc<AdapterSession>>,
    guest_policy: Option<Arc<AdapterSession>>,
    /// Maps driver_name -> latest adapter_id advertising that driver
    by_driver: HashMap<String, String>,
}

impl HubInner {
    fn remove(&mut self, id: &str) -> Option<Arc<AdapterSession>> {
        let session = self.by_adapter_id.remove(id)?.session;
        if self
            .by_session
            .get(&session.session_id)
            .is_some_and(|active| active == id)
        {
            self.by_session.remove(&session.session_id);
        }
        self.global_adapters.retain(|active| active != id);
        if self.owns_rotation_policy(&session) {
            self.rotation_policy = None;
        }
        if self.owns_guest_policy(&session) {
            self.guest_policy = None;
        }
        if let Some(driver) = &session.driver_name {
            if self
                .by_driver
                .get(driver)
                .is_some_and(|active| active == id)
            {
                self.by_driver.remove(driver);
            }
        }
        Some(session)
    }

    fn scoped(
        &self,
        session_id: Option<&str>,
    ) -> impl Iterator<Item = (AdapterScope, &Registration)> {
        let local = session_id.and_then(|sid| self.by_session.get(sid));
        local
            .into_iter()
            .map(|id| (AdapterScope::Session, &self.by_adapter_id[id]))
            .chain(
                self.global_adapters
                    .iter()
                    .map(|id| (AdapterScope::Global, &self.by_adapter_id[id])),
            )
    }

    // Keep losing registrations: their other name still blocks fallback.
    fn registrations(
        &self,
        session_id: Option<&str>,
    ) -> impl Iterator<Item = (AdapterScope, &Arc<ExternalAdapterCapability>)> {
        self.scoped(session_id)
            .flat_map(|(scope, reg)| reg.capabilities.iter().map(move |cap| (scope, cap)))
    }
}

// Claim both names in precedence order, even if one already belongs to a
// higher-priority provider. Shared by projection and the live enqueue check.
#[derive(Default)]
pub(crate) struct Claims<'a> {
    pub(crate) tools: HashSet<&'a str>,
    paths: HashSet<&'a [String]>,
    pub(crate) fallbacks: HashSet<Vec<String>>,
}

impl<'a> Claims<'a> {
    pub(crate) fn register(&mut self, meta: &'a CapabilityMeta) -> bool {
        let fresh_path = self.paths.insert(&meta.api_path);
        let fresh_tool = self.tools.insert(&meta.tool_name);
        if fresh_tool {
            // Only the first claimant can reserve a fallback. A lower-priority
            // duplicate must not hide the exact owner at its own path.
            let fallback = crate::capability::tool_path(&meta.tool_name);
            if fallback != meta.api_path {
                self.fallbacks.insert(fallback);
            }
        }
        fresh_tool && fresh_path
    }
}

#[derive(Default)]
pub struct AdapterHub {
    inner: Arc<RwLock<HubInner>>,
}

impl AdapterHub {
    pub fn new() -> Self {
        Self::default()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn attach(
        &self,
        adapter_id: String,
        session_id: String,
        scope: AdapterScope,
        private_room_aware: bool,
        driver_name: Option<String>,
        capabilities: Vec<ExternalCapabilitySpec>,
        outbound: mpsc::Sender<WsServerFrame>,
    ) -> (Arc<AdapterSession>, Vec<RejectedCapability>) {
        self.attach_with_skills(
            adapter_id,
            session_id,
            scope,
            private_room_aware,
            driver_name,
            capabilities,
            WorkbenchSkills::default(),
            outbound,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn attach_with_skills(
        &self,
        adapter_id: String,
        session_id: String,
        scope: AdapterScope,
        private_room_aware: bool,
        driver_name: Option<String>,
        capabilities: Vec<ExternalCapabilitySpec>,
        workbench_skills: WorkbenchSkills,
        outbound: mpsc::Sender<WsServerFrame>,
    ) -> (Arc<AdapterSession>, Vec<RejectedCapability>) {
        let session = Arc::new(AdapterSession {
            adapter_id: adapter_id.clone(),
            session_id: session_id.clone(),
            private_room_aware,
            driver_name: driver_name.clone(),
            outbound,
            hub: Arc::downgrade(&self.inner),
            managed: None,
            pending_caps: Mutex::new(HashMap::new()),
            pending_workers: Mutex::new(HashMap::new()),
        });
        let (capabilities, rejected) = session.validate(capabilities);

        let replaced = {
            let mut g = self.inner.write().unwrap();
            let old = g.remove(&adapter_id);
            g.by_adapter_id.insert(
                adapter_id.clone(),
                Registration {
                    workbench_skills,
                    session: Arc::clone(&session),
                    capabilities,
                },
            );
            match scope {
                AdapterScope::Session => {
                    g.by_session.insert(session_id, adapter_id.clone());
                }
                AdapterScope::Global => {
                    g.global_adapters.push(adapter_id.clone());
                }
            }
            if let Some(driver) = driver_name {
                g.by_driver.insert(driver, adapter_id);
            }
            old
        };
        if let Some(prev) = replaced {
            prev.fail_all_pending("Harness adapter replaced.");
        }
        (session, rejected)
    }

    pub fn detach(&self, session: &Arc<AdapterSession>) {
        if let Some(binding) = &session.managed {
            self.detach_managed(session, binding);
            return;
        }
        {
            let mut g = self.inner.write().unwrap();
            if !g
                .by_adapter_id
                .get(&session.adapter_id)
                .is_some_and(|entry| Arc::ptr_eq(&entry.session, session))
            {
                return;
            }
            g.remove(&session.adapter_id);
        }
        session.fail_all_pending("Harness adapter disconnected.");
    }

    pub fn workbench_skills_for(
        &self,
        session_id: Option<&str>,
        channel_is_private: bool,
    ) -> Vec<(String, WorkbenchSkills)> {
        self.inner
            .read()
            .unwrap()
            .scoped(session_id)
            .filter(|(scope, reg)| {
                *scope == AdapterScope::Session
                    || !channel_is_private
                    || reg.session.private_room_aware
            })
            .filter(|(_, reg)| reg.workbench_skills.iter().next().is_some())
            .map(|(_, reg)| (reg.session.adapter_id.clone(), reg.workbench_skills.clone()))
            .collect()
    }

    pub fn capabilities_for_session(&self, session_id: &str) -> Vec<Arc<dyn Capability>> {
        self.capabilities_for_optional_session(Some(session_id))
    }

    pub fn capabilities_for_optional_session(
        &self,
        session_id: Option<&str>,
    ) -> Vec<Arc<dyn Capability>> {
        let guard = self.inner.read().unwrap();
        let mut claims = Claims::default();
        guard
            .registrations(session_id)
            .filter(|(_, cap)| claims.register(&cap.meta))
            .map(|(_, cap)| cap.clone() as Arc<dyn Capability>)
            .collect()
    }

    pub(crate) fn scoped_registrations(
        &self,
        session_id: Option<&str>,
    ) -> Vec<(AdapterScope, Arc<dyn Capability>)> {
        self.inner
            .read()
            .unwrap()
            .registrations(session_id)
            .map(|(scope, cap)| (scope, cap.clone() as Arc<dyn Capability>))
            .collect()
    }

    pub fn driver_adapter(&self, driver_name: &str) -> Option<Arc<AdapterSession>> {
        let g = self.inner.read().unwrap();
        g.by_driver
            .get(driver_name)
            .and_then(|id| g.by_adapter_id.get(id))
            .map(|entry| entry.session.clone())
    }
}

/// `WorkerDriver` backed by a connected harness adapter (e.g., Pi SDK workers over reverse-RPC).
pub struct AdapterWorkerDriver {
    driver_id: &'static str,
    hub: Arc<AdapterHub>,
}

impl AdapterWorkerDriver {
    pub fn new(driver_id: &'static str, hub: Arc<AdapterHub>) -> Self {
        Self { driver_id, hub }
    }
}

#[async_trait]
impl WorkerDriver for AdapterWorkerDriver {
    fn id(&self) -> &'static str {
        self.driver_id
    }

    async fn run(
        &self,
        spec: WorkerSpec,
        on_progress: ProgressCallback,
        cancel: CancellationToken,
    ) -> Result<WorkerOutcome, String> {
        let adapter = self.hub.driver_adapter(self.driver_id).ok_or_else(|| {
            format!(
                "No '{}' harness adapter is currently connected to cant daemon.",
                self.driver_id
            )
        })?;

        let call_id = format!("extw_{}", Uuid::new_v4().simple());
        let (tx, rx) = oneshot::channel();
        adapter
            .pending_workers
            .lock()
            .unwrap()
            .insert(call_id.clone(), PendingWorker { tx, on_progress });

        let wire_spec = ExternalWorkerSpec {
            name: spec.name,
            task: spec.task,
            input: spec.input,
            cwd: spec.cwd.to_string_lossy().into_owned(),
            model: spec.model,
            timeout_secs: spec.timeout_secs,
            output_schema: spec.output_schema,
            capabilities: spec.capabilities,
            session_id: spec.session_id,
            channels: spec.channels,
        };

        if adapter
            .outbound
            .send(WsServerFrame::RunWorker {
                call_id: call_id.clone(),
                spec: wire_spec,
            })
            .await
            .is_err()
        {
            adapter.pending_workers.lock().unwrap().remove(&call_id);
            return Err(format!(
                "Failed sending worker request to '{}' adapter.",
                self.driver_id
            ));
        }

        let res = tokio::select! {
            _ = cancel.cancelled() => {
                adapter.pending_workers.lock().unwrap().remove(&call_id);
                let _ = adapter.outbound.send(WsServerFrame::CancelWorker { call_id }).await;
                return Err("Worker cancelled.".into());
            }
            r = rx => r,
        };

        let val = match res {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err("Harness adapter disconnected during worker execution.".into()),
        };

        let text = val
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let data = val.get("data").cloned().filter(|v| !v.is_null());
        let usage = val.get("usage").cloned().filter(|v| !v.is_null());
        Ok(WorkerOutcome { text, data, usage })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    pub(super) fn spec(tool_name: &str, api_path: &[&str], desc: &str) -> ExternalCapabilitySpec {
        ExternalCapabilitySpec {
            tool_name: tool_name.into(),
            api_path: api_path.iter().map(|s| (*s).into()).collect(),
            description: desc.into(),
            params_schema: json!({ "type": "object" }),
            result_schema: json!({ "type": "object" }),
            positional: None,
        }
    }

    #[test]
    fn global_adapter_capabilities_are_visible_across_sessions_and_cleaned_up_on_detach() {
        let hub = AdapterHub::new();
        let (tx_global, _rx_global) = mpsc::channel(8);
        let (tx_sess, _rx_sess) = mpsc::channel(8);

        let (global, _) = hub.attach(
            "global-1".into(),
            "global-owner".into(),
            AdapterScope::Global,
            true,
            None,
            vec![
                spec("ext_shared", &["ext", "shared"], "global shared"),
                spec("ext_override", &["ext", "override"], "global version"),
            ],
            tx_global,
        );
        hub.attach(
            "sess-a-adapter".into(),
            "sess-a".into(),
            AdapterScope::Session,
            false,
            None,
            vec![
                spec("ext_local", &["ext", "local"], "session a only"),
                spec("ext_override", &["ext", "override"], "session a override"),
            ],
            tx_sess,
        );

        // Session A sees its own capabilities (winning collisions) plus global capabilities.
        let caps_a = hub.capabilities_for_session("sess-a");
        let names_a: Vec<(&str, &str)> = caps_a
            .iter()
            .map(|c| (c.meta().tool_name.as_str(), c.meta().description.as_str()))
            .collect();
        assert_eq!(
            names_a,
            vec![
                ("ext_local", "session a only"),
                ("ext_override", "session a override"),
                ("ext_shared", "global shared"),
            ]
        );

        // Session B (unrelated) and sessionless queries see only global capabilities.
        let caps_b = hub.capabilities_for_session("sess-b");
        let names_b: Vec<&str> = caps_b.iter().map(|c| c.meta().tool_name.as_str()).collect();
        assert_eq!(names_b, vec!["ext_shared", "ext_override"]);
        assert_eq!(
            hub.capabilities_for_optional_session(None)
                .iter()
                .map(|c| c.meta().tool_name.as_str())
                .collect::<Vec<_>>(),
            vec!["ext_shared", "ext_override"]
        );

        // Detaching the global adapter removes its capabilities from every session.
        hub.detach(&global);
        assert!(hub.capabilities_for_session("sess-b").is_empty());
        assert!(hub.capabilities_for_optional_session(None).is_empty());
        let caps_remaining_a = hub.capabilities_for_session("sess-a");
        let remaining_a: Vec<&str> = caps_remaining_a
            .iter()
            .map(|c| c.meta().tool_name.as_str())
            .collect();
        assert_eq!(remaining_a, vec!["ext_local", "ext_override"]);
    }

    #[test]
    fn adapter_rejects_invalid_and_duplicate_capabilities_at_registration() {
        let hub = AdapterHub::new();
        let (tx, _rx) = mpsc::channel(8);
        let (_session, rejected) = hub.attach(
            "ui-adapter".into(),
            "emu-user".into(),
            AdapterScope::Global,
            true,
            None,
            vec![
                spec("ui/get-state", &["ui", "get-state"], "invalid hyphen"),
                spec("ui/split", &["ui", "split"], "valid"),
                spec("ui/split-dup", &["ui", "split"], "duplicate path"),
                spec("ui/split", &["ui", "other"], "duplicate tool"),
            ],
            tx,
        );

        let caps = hub.capabilities_for_session("any");
        let stored: Vec<&str> = caps.iter().map(|c| c.meta().tool_name.as_str()).collect();
        assert_eq!(stored, vec!["ui/split"]);
        assert_eq!(rejected.len(), 3);
        assert_eq!(rejected[0].tool_name, "ui/get-state");
        assert!(rejected[0].reason.contains("invalid api_path"));
        assert_eq!(rejected[1].tool_name, "ui/split-dup");
        assert!(rejected[1].reason.contains("duplicate api_path"));
        assert_eq!(rejected[2].tool_name, "ui/split");
        assert!(rejected[2].reason.contains("duplicate tool_name"));
    }
}
