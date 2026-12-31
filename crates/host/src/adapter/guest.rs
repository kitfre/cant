//! Optional daemon-wide guest policy callback (`guest_policy_v1`),
//! mirroring `rotation_policy_v1`. Not a capability available to guest code.

use super::*;
use cant_protocol::daemon::{AgentRole, Backend};
use std::future::Future;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

pub(super) const CALL_PREFIX: &str = "gst_";
const BUDGET: Duration = Duration::from_millis(500);

impl HubInner {
    pub(super) fn owns_guest_policy(&self, session: &Arc<AdapterSession>) -> bool {
        self.guest_policy
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(owner, session))
    }
}

impl AdapterHub {
    /// Called only on opt-in with a clean attach. Exclusive to one live global
    /// non-worker adapter connection.
    pub(crate) fn claim_guest_policy(&self, session: &Arc<AdapterSession>) -> bool {
        let mut hub = self.inner.write().unwrap();
        if hub.guest_policy.is_some()
            || session.driver_name.is_some()
            || !hub.global_adapters.contains(&session.adapter_id)
            || !Arc::ptr_eq(&hub.by_adapter_id[&session.adapter_id].session, session)
        {
            return false;
        }
        hub.guest_policy = Some(session.clone());
        true
    }

    /// Ask the owning `guest_policy_v1` adapter to choose a guest backend for a
    /// new session or clean context rotation. Returns `None` immediately when no adapter owns the policy,
    /// `available.len() <= 1`, or the target channel is private and the adapter
    /// did not opt into `private_room_aware`.
    pub(crate) fn request_guest_policy(
        &self,
        channel_id: Option<&str>,
        channel_is_private: bool,
        role: AgentRole,
        driver: &str,
        available: &[Backend],
    ) -> Option<impl Future<Output = Option<Backend>> + Send + 'static> {
        if available.len() <= 1 {
            return None;
        }
        let hub = self.inner.read().unwrap();
        let adapter = hub.guest_policy.as_ref()?;
        if channel_is_private && !adapter.private_room_aware {
            return None;
        }
        let deadline = Instant::now() + BUDGET;
        let (tx, rx) = oneshot::channel();
        let mut pending = PendingCall {
            adapter: Arc::clone(adapter),
            call_id: format!("{CALL_PREFIX}{}", Uuid::new_v4().simple()),
            rx,
        };
        adapter
            .pending_caps
            .lock()
            .unwrap()
            .insert(pending.call_id.clone(), tx);
        adapter
            .outbound
            .try_send(WsServerFrame::GuestPolicyV1 {
                call_id: pending.call_id.clone(),
                channel_id: channel_id.map(ToOwned::to_owned),
                role,
                driver: driver.into(),
                available: available.to_vec(),
            })
            .ok()?;

        let allowed = available.to_vec();
        Some(async move {
            let Ok(Ok(Ok(value))) = timeout_at(deadline, &mut pending.rx).await else {
                return None;
            };
            if Instant::now() >= deadline
                || !pending
                    .adapter
                    .hub
                    .upgrade()
                    .is_some_and(|hub| hub.read().unwrap().owns_guest_policy(&pending.adapter))
            {
                return None;
            }
            let obj = value.as_object()?;
            let guest_val = obj.get("guest")?;
            if guest_val.is_null() {
                return None;
            }
            let chosen: Backend = serde_json::from_value(guest_val.clone()).ok()?;
            allowed.contains(&chosen).then_some(chosen)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn attach(
        hub: &AdapterHub,
        id: &str,
        scope: AdapterScope,
        private_room_aware: bool,
        driver: Option<String>,
    ) -> (Arc<AdapterSession>, mpsc::Receiver<WsServerFrame>) {
        let (tx, rx) = mpsc::channel(2);
        let (session, _) = hub.attach(
            id.into(),
            "bridge".into(),
            scope,
            private_room_aware,
            driver,
            vec![],
            tx,
        );
        (session, rx)
    }

    fn call_id(rx: &mut mpsc::Receiver<WsServerFrame>) -> String {
        let WsServerFrame::GuestPolicyV1 { call_id, .. } = rx.try_recv().unwrap() else {
            panic!("expected guest_policy_v1 frame");
        };
        call_id
    }

    #[tokio::test]
    async fn guest_policy_is_exclusive_validates_vote_and_respects_private_rooms() {
        let hub = AdapterHub::new();
        let (local, _) = attach(&hub, "local", AdapterScope::Session, true, None);
        assert!(!hub.claim_guest_policy(&local));
        let (worker, _) = attach(
            &hub,
            "worker",
            AdapterScope::Global,
            true,
            Some("pi".into()),
        );
        assert!(!hub.claim_guest_policy(&worker));

        let (owner, mut rx) = attach(&hub, "kea", AdapterScope::Global, false, None);
        assert!(hub.claim_guest_policy(&owner));
        let (other, _) = attach(&hub, "other", AdapterScope::Global, true, None);
        assert!(!hub.claim_guest_policy(&other));

        let both = [Backend::Janet, Backend::PsychoScript];
        // Single available guest never invokes callback.
        assert!(hub
            .request_guest_policy(
                Some("ch-1"),
                false,
                AgentRole::Peer,
                "pi",
                &[Backend::Janet]
            )
            .is_none());
        // Private room skipped when adapter is not private_room_aware.
        assert!(hub
            .request_guest_policy(Some("ch-priv"), true, AgentRole::Peer, "pi", &both)
            .is_none());

        // Valid vote succeeds.
        let fut = hub
            .request_guest_policy(Some("ch-1"), false, AgentRole::Peer, "pi", &both)
            .unwrap();
        let cid = call_id(&mut rx);
        owner.resolve_result(&cid, true, Some(json!({"guest": "psychoscript"})), None);
        assert_eq!(fut.await, Some(Backend::PsychoScript));

        // Null / invalid / contradictory replies fall back to None.
        let fut = hub
            .request_guest_policy(Some("ch-1"), false, AgentRole::Peer, "pi", &both)
            .unwrap();
        let cid = call_id(&mut rx);
        owner.resolve_result(&cid, true, Some(json!({"guest": null})), None);
        assert_eq!(fut.await, None);

        let fut = hub
            .request_guest_policy(Some("ch-1"), false, AgentRole::Peer, "pi", &both)
            .unwrap();
        let cid = call_id(&mut rx);
        owner.resolve_result(&cid, true, Some(json!({"guest": "invalid"})), None);
        assert_eq!(fut.await, None);

        let fut = hub
            .request_guest_policy(Some("ch-1"), false, AgentRole::Peer, "pi", &both)
            .unwrap();
        let cid = call_id(&mut rx);
        owner.resolve_result(
            &cid,
            true,
            Some(json!({"guest": "psychoscript"})),
            Some("contradictory".into()),
        );
        assert_eq!(fut.await, None);

        // Detach releases ownership so another global adapter can claim it.
        hub.detach(&owner);
        assert!(hub.claim_guest_policy(&other));
    }
}
