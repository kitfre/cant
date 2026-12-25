//! Optional daemon-wide callback, not a capability available to guest code.

use super::*;
use std::future::Future;
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

pub(super) const CALL_PREFIX: &str = "rot_";
const BUDGET: Duration = Duration::from_millis(250);

impl HubInner {
    pub(super) fn owns_rotation_policy(&self, session: &Arc<AdapterSession>) -> bool {
        self.rotation_policy
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(owner, session))
    }
}

impl AdapterHub {
    /// Called only on opt-in with a clean attach. Another connection can have
    /// replaced the registration between attach and this claim.
    pub(crate) fn claim_rotation_policy(&self, session: &Arc<AdapterSession>) -> bool {
        let mut hub = self.inner.write().unwrap();
        if hub.rotation_policy.is_some()
            || session.driver_name.is_some()
            || !hub.global_adapters.contains(&session.adapter_id)
            || !Arc::ptr_eq(&hub.by_adapter_id[&session.adapter_id].session, session)
        {
            return false;
        }
        hub.rotation_policy = Some(session.clone());
        true
    }

    /// Commit the send before the caller releases the room lock. The returned
    /// future owns cleanup even if dropped without ever being polled.
    pub(crate) fn request_rotation(
        &self,
        session_id: &str,
        channel_id: &str,
        driver: &str,
        used_tokens: u64,
        effective_window: u64,
        threshold: u8,
    ) -> Option<impl Future<Output = bool> + Send + 'static> {
        let hub = self.inner.read().unwrap();
        let adapter = hub.rotation_policy.as_ref()?;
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
            .try_send(DaemonResponse::RotationPolicyV1 {
                call_id: pending.call_id.clone(),
                session_id: session_id.into(),
                channel_id: channel_id.into(),
                driver: driver.into(),
                used_tokens,
                effective_window,
                threshold,
            })
            .ok()?;

        Some(async move {
            let Ok(Ok(Ok(value))) = timeout_at(deadline, &mut pending.rx).await else {
                return false;
            };
            // A ready reply can win timeout_at even on a late first poll. It
            // can also have sat in the oneshot across an adapter replacement.
            value == serde_json::json!({"rotate": true})
                && pending
                    .adapter
                    .hub
                    .upgrade()
                    .is_some_and(|hub| hub.read().unwrap().owns_rotation_policy(&pending.adapter))
                && Instant::now() < deadline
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
        driver: Option<String>,
    ) -> (Arc<AdapterSession>, mpsc::Receiver<DaemonResponse>) {
        let (tx, rx) = mpsc::channel(1);
        let (session, _) = hub.attach(id.into(), "bridge".into(), scope, false, driver, vec![], tx);
        (session, rx)
    }

    fn request(hub: &AdapterHub) -> Option<impl Future<Output = bool> + Send + 'static> {
        hub.request_rotation("demo", "ch-1", "pi", 72_000, 100_000, 80)
    }

    fn call_id(rx: &mut mpsc::Receiver<DaemonResponse>) -> String {
        let DaemonResponse::RotationPolicyV1 { call_id, .. } = rx.try_recv().unwrap() else {
            panic!("expected rotation request")
        };
        call_id
    }

    #[tokio::test]
    async fn rotation_policy_is_exclusive_to_the_live_global_non_worker_connection() {
        let hub = AdapterHub::new();
        let (local, _local_rx) = attach(&hub, "local", AdapterScope::Session, None);
        let (worker, _worker_rx) =
            attach(&hub, "worker", AdapterScope::Global, Some("demo".into()));
        assert!(!hub.claim_rotation_policy(&local));
        assert!(!hub.claim_rotation_policy(&worker));
        let (old, mut rx) = attach(&hub, "a", AdapterScope::Global, None);
        let (other, _other_rx) = attach(&hub, "b", AdapterScope::Global, None);
        assert!(request(&hub).is_none());
        assert!(hub.claim_rotation_policy(&old));
        assert!(!hub.claim_rotation_policy(&other));

        let ready = request(&hub).unwrap();
        old.resolve_result(&call_id(&mut rx), true, Some(json!({"rotate":true})), None);
        let waiting = request(&hub).unwrap();
        let stale = call_id(&mut rx);
        let (new, mut current) = attach(&hub, "a", AdapterScope::Global, None);
        assert!(request(&hub).is_none());
        assert!(!hub.claim_rotation_policy(&old));
        assert!(hub.claim_rotation_policy(&new));
        hub.detach(&old);
        let next = request(&hub).unwrap();
        let id = call_id(&mut current);
        old.resolve_result(&id, true, Some(json!({"rotate":true})), None);
        new.resolve_result(&stale, true, Some(json!({"rotate":true})), None);
        assert!(!ready.await);
        assert!(!waiting.await);
        hub.detach(&new);
        assert!(!next.await);
        assert!(request(&hub).is_none());
    }

    #[tokio::test]
    async fn rotation_policy_cleans_up_on_backpressure_timeout_cancellation_and_late_replies() {
        let hub = AdapterHub::new();
        let (owner, mut rx) = attach(&hub, "a", AdapterScope::Global, None);
        assert!(hub.claim_rotation_policy(&owner));
        let delayed = request(&hub).unwrap();
        assert!(request(&hub).is_none()); // full, never await capacity
        let delayed_id = call_id(&mut rx);
        let cancelled = request(&hub).unwrap();
        call_id(&mut rx);
        drop(cancelled);
        assert_eq!(owner.pending_caps.lock().unwrap().len(), 1);

        let timeout = request(&hub).unwrap();
        let expired = call_id(&mut rx);
        assert!(!timeout.await);
        owner.resolve_result(&delayed_id, true, Some(json!({"rotate":true})), None);
        assert!(!delayed.await); // first poll after the shared time budget
        assert!(owner.pending_caps.lock().unwrap().is_empty());

        for (ok, value) in [
            (false, json!({"rotate":true})),
            (true, json!({"rotate":false})),
            (true, json!({"rotate":"true"})),
            (true, json!(true)),
        ] {
            let next = request(&hub).unwrap();
            owner.resolve_result(&expired, true, Some(json!({"rotate":true})), None);
            owner.resolve_result(&call_id(&mut rx), ok, Some(value), None);
            assert!(!next.await);
        }
        drop(rx);
        assert!(request(&hub).is_none());
        assert!(owner.pending_caps.lock().unwrap().is_empty());
    }
}
