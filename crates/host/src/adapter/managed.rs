//! Launch-scoped capability connections. The adapter label is only an echo;
//! neither the legacy session index nor the driver index owns this connection.
use super::*;
use crate::sessions::SessionManager;
use crate::store::checkpoints::ScopeGuard;

pub(crate) struct ManagedAttach {
    pub adapter_id: String,
    pub session_id: String,
    pub launch: ReplLaunchId,
    pub private_room_aware: bool,
    pub capabilities: Vec<ExternalCapabilitySpec>,
}

pub(super) struct Binding {
    pub(super) launch: ReplLaunchId,
    closed: CancellationToken,
}

const STALE: &str = "Managed adapter no longer active";

impl AdapterHub {
    pub(crate) fn attach_managed(
        &self,
        sessions: &SessionManager,
        attach: ManagedAttach,
        outbound: mpsc::Sender<WsServerFrame>,
    ) -> Result<Arc<AdapterSession>, String> {
        // Validate outside admission and hub locks. A connection only owns
        // a child token; replacing it must not cancel its parent launch.
        let closed = sessions.with_pi(
            &attach.session_id,
            &attach.launch,
            CancellationToken::child_token,
        )?;
        let registration = self.prepare_managed(attach, outbound, closed)?;
        let session = registration.session.clone();
        let binding = session.managed.as_ref().unwrap();
        let old = sessions.with_pi(&session.session_id, &binding.launch, |_| {
            self.inner.write().unwrap().publish_managed(registration)
        })??;
        if let Some(old) = old {
            old.fail_all_pending("Harness adapter replaced.");
        }
        Ok(session)
    }

    fn prepare_managed(
        &self,
        attach: ManagedAttach,
        outbound: mpsc::Sender<WsServerFrame>,
        closed: CancellationToken,
    ) -> Result<Registration, String> {
        let session = Arc::new(AdapterSession {
            adapter_id: attach.adapter_id,
            session_id: attach.session_id,
            private_room_aware: attach.private_room_aware,
            driver_name: None,
            outbound,
            hub: Arc::downgrade(&self.inner),
            managed: Some(Binding {
                launch: attach.launch,
                closed,
            }),
            pending_caps: Mutex::default(),
            pending_workers: Mutex::default(),
        });
        let capabilities = session.validate_managed(attach.capabilities)?;
        Ok(Registration {
            workbench_skills: Default::default(),
            session,
            capabilities,
        })
    }

    pub(super) fn detach_managed(&self, session: &Arc<AdapterSession>, binding: &Binding) {
        {
            let mut hub = self.inner.write().unwrap();
            if !hub
                .managed
                .get(&binding.launch)
                .is_some_and(|r| Arc::ptr_eq(&r.session, session))
            {
                return;
            }
            binding.closed.cancel();
            hub.managed.remove(&binding.launch);
        }
        session.fail_all_pending("Harness adapter disconnected.");
    }

    pub(crate) fn control_capabilities(
        &self,
        sid: &str,
        launch: Option<&ReplLaunchId>,
        private: bool,
    ) -> Vec<Arc<dyn Capability>> {
        let guard = self.inner.read().unwrap();
        let registrations: Vec<_> = match launch {
            Some(id) => guard.managed_registrations(id).collect(),
            None => guard.registrations(Some(sid)).collect(),
        };
        let mut claims = Claims::default();
        let winners: Vec<_> = registrations
            .into_iter()
            .filter(|(_, cap)| claims.register(&cap.meta))
            .collect();
        winners
            .into_iter()
            .filter(|(_, cap)| {
                (!private || cap.adapter.private_room_aware)
                    && !claims.fallbacks.contains(&cap.meta.api_path)
            })
            .map(|(_, cap)| cap.clone() as Arc<dyn Capability>)
            .collect()
    }

    pub(crate) fn managed_registrations(
        &self,
        id: &ReplLaunchId,
    ) -> Vec<(AdapterScope, Arc<dyn Capability>)> {
        self.inner
            .read()
            .unwrap()
            .managed_registrations(id)
            .map(|(scope, cap)| (scope, cap.clone() as Arc<dyn Capability>))
            .collect()
    }
}

impl HubInner {
    fn publish_managed(
        &mut self,
        registration: Registration,
    ) -> Result<Option<Arc<AdapterSession>>, String> {
        let binding = registration.session.managed.as_ref().unwrap();
        if binding.closed.is_cancelled() || registration.session.outbound.is_closed() {
            return Err(STALE.into());
        }
        let old = self.managed.insert(binding.launch.clone(), registration);
        Ok(old.map(|old| {
            old.session.managed_closed().unwrap().cancel();
            old.session
        }))
    }

    pub(super) fn live_managed(&self, id: &ReplLaunchId) -> Option<&Registration> {
        self.managed
            .get(id)
            .filter(|r| !r.session.managed_closed().unwrap().is_cancelled())
    }

    // Keep all losing claims, in exactly the same order for the catalog and enqueue.
    fn managed_registrations(
        &self,
        id: &ReplLaunchId,
    ) -> impl Iterator<Item = (AdapterScope, &Arc<ExternalAdapterCapability>)> {
        self.live_managed(id)
            .into_iter()
            .flat_map(|r| &r.capabilities)
            .map(|cap| (AdapterScope::Session, cap))
            .chain(self.registrations(None))
    }
}

impl AdapterSession {
    pub(crate) fn managed_closed(&self) -> Option<&CancellationToken> {
        self.managed.as_ref().map(|binding| &binding.closed)
    }

    fn validate_managed(
        self: &Arc<Self>,
        specs: Vec<ExternalCapabilitySpec>,
    ) -> Result<Vec<Arc<ExternalAdapterCapability>>, String> {
        let (capabilities, rejected) = self.validate(specs);
        if !rejected.is_empty() {
            return Err("Invalid managed capability batch".into());
        }
        Ok(capabilities)
    }

    pub(crate) fn update_managed(
        self: &Arc<Self>,
        sessions: &SessionManager,
        specs: Vec<ExternalCapabilitySpec>,
    ) -> Result<(), String> {
        let binding = self.managed.as_ref().ok_or(STALE)?;
        let capabilities = self.validate_managed(specs)?;
        let hub = self.hub.upgrade().ok_or(STALE)?;
        sessions.with_pi(&self.session_id, &binding.launch, |_| {
            let mut guard = hub.write().unwrap();
            let current = guard.managed.get_mut(&binding.launch).ok_or(STALE)?;
            if !Arc::ptr_eq(&current.session, self)
                || binding.closed.is_cancelled()
                || self.outbound.is_closed()
            {
                return Err(STALE.into());
            }
            current.capabilities = capabilities;
            Ok(())
        })?
    }
}

impl ExternalAdapterCapability {
    pub(super) async fn call_managed(
        &self,
        ctx: &CallContext,
        launch: &ReplLaunchId,
        scope: Option<&ScopeGuard>,
        args: Value,
        name: &str,
    ) -> Result<Value, CapabilityError> {
        let unavailable = || CapabilityError::NotFound(self.meta.public_name());
        let guest = ctx.language();
        if scope.is_some_and(|scope| {
            scope.language() != guest.id
                || scope.sid() != ctx.session_id
                || scope.scope().owner.as_deref() != Some(ctx.session_id.as_str())
        }) {
            return Err(unavailable());
        }
        let hub = self.adapter.hub.upgrade().ok_or_else(unavailable)?;
        let target = if self.adapter.managed.is_some() {
            AdapterScope::Session
        } else {
            AdapterScope::Global
        };
        let (pending, closed) = ctx
            .sessions
            .with_adapter_caller(&ctx.session_id, launch, guest, target, |stop| {
                self.with_control_privacy(ctx, || {
                    let guard = hub.read().unwrap();
                    let closed = self.adapter.managed_closed().unwrap_or(stop);
                    let pending = self.enqueue(
                        guard.managed_registrations(launch),
                        &ctx.session_id,
                        args,
                        name,
                        || scope.is_none_or(|s| !s.is_revoked()) && !closed.is_cancelled(),
                    )?;
                    Ok((pending, closed.clone()))
                })
            })
            .map_err(|_| unavailable())??;
        tokio::select! {
            biased;
            _ = closed.cancelled() => Err(CapabilityError::exec("AdapterDisconnectedError", STALE)),
            _ = async { if let Some(s) = scope { s.revoked().await } else { std::future::pending().await } } => Err(unavailable()),
            reply = pending.receive() => {
                if scope.is_some_and(|s| s.is_revoked()) || closed.is_cancelled() {
                    return Err(unavailable());
                }
                reply
            },
        }
    }
}

#[cfg(test)]
mod tests;
