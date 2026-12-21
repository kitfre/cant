use super::*;
use crate::adapter::tests::spec;

fn prepare(
    hub: &AdapterHub,
    id: &ReplLaunchId,
    stop: &CancellationToken,
    outbound: mpsc::Sender<DaemonResponse>,
) -> Registration {
    hub.prepare_managed(
        ManagedAttach {
            adapter_id: "shared".into(),
            session_id: "session".into(),
            launch: id.clone(),
            private_room_aware: false,
            capabilities: vec![spec("local", &["demo", "local"], "")],
        },
        outbound,
        stop.child_token(),
    )
    .unwrap()
}

fn send<'a>(
    hub: &AdapterHub,
    id: &ReplLaunchId,
    cap: &'a ExternalAdapterCapability,
) -> Result<PendingCall<'a>, CapabilityError> {
    let guard = hub.inner.read().unwrap();
    cap.enqueue(
        guard.managed_registrations(id),
        "session",
        Value::Null,
        &cap.meta.tool_name,
        || true,
    )
}

#[tokio::test]
async fn replacement_rejects_old_results_and_releases_waiters_even_with_full_queue() {
    let hub = AdapterHub::new();
    let id = ReplLaunchId("first".into());
    let stop = CancellationToken::new();
    let (tx, mut rx) = mpsc::channel(1);
    let first = prepare(&hub, &id, &stop, tx);
    let cap = first.capabilities[0].clone();
    let old = first.session.clone();
    assert!(hub
        .inner
        .write()
        .unwrap()
        .publish_managed(first)
        .unwrap()
        .is_none());
    let waiting = send(&hub, &id, &cap).unwrap();
    assert_eq!(
        send(&hub, &id, &cap).err().unwrap().name(),
        "AdapterBusyError"
    );
    assert_eq!(old.pending_caps.lock().unwrap().len(), 1);

    let (tx, mut current_rx) = mpsc::channel(1);
    let next = prepare(&hub, &id, &stop, tx);
    let current = next.capabilities[0].clone();
    let replaced = hub
        .inner
        .write()
        .unwrap()
        .publish_managed(next)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&old, &replaced));
    assert!(old.managed_closed().unwrap().is_cancelled());
    assert!(!stop.is_cancelled());
    // Between replacement and the out-of-lock drain, a late result cannot win.
    let DaemonResponse::InvokeCapability { call_id, .. } = rx.try_recv().unwrap() else {
        panic!()
    };
    old.resolve_result(&call_id, true, None, None);
    replaced.fail_all_pending("replaced");
    assert_eq!(
        waiting.receive().await.unwrap_err().name(),
        "AdapterDisconnectedError"
    );
    hub.detach(&old);
    assert!(send(&hub, &id, &cap).is_err());
    let cancelled = send(&hub, &id, &current).unwrap();
    drop(cancelled);
    assert!(current.adapter.pending_caps.lock().unwrap().is_empty());
    assert!(current_rx.try_recv().is_ok());
    let active = send(&hub, &id, &current).unwrap();
    stop.cancel();
    current
        .adapter
        .resolve_result(&active.call_id, true, None, None);
    assert!(hub.managed_registrations(&id).is_empty());
    hub.detach(&current.adapter);
    assert!(active.receive().await.is_err());
}

#[test]
fn stale_first_publication_and_invalid_batches_cannot_shadow_the_live_launch() {
    let hub = AdapterHub::new();
    let old_id = ReplLaunchId("old".into());
    let id = ReplLaunchId("current".into());
    let old_stop = CancellationToken::new();
    let (tx, _rx) = mpsc::channel(1);
    let delayed = prepare(&hub, &old_id, &old_stop, tx.clone());
    old_stop.cancel();
    let current = prepare(&hub, &id, &Default::default(), tx);
    let session = current.session.clone();
    hub.inner.write().unwrap().publish_managed(current).unwrap();
    assert!(hub.inner.write().unwrap().publish_managed(delayed).is_err());
    assert!(hub.managed_registrations(&old_id).is_empty());
    let (closed, rx) = mpsc::channel(1);
    drop(rx);
    let stale = prepare(&hub, &id, &Default::default(), closed);
    assert!(hub.inner.write().unwrap().publish_managed(stale).is_err());
    let ok = spec("first", &["first"], "");
    for invalid in [ok.clone(), spec("ui/open", &["ui", "open"], "")] {
        assert!(session.validate_managed(vec![ok.clone(), invalid]).is_err());
    }
    assert_eq!(
        hub.managed_registrations(&id)[0].1.meta().tool_name,
        "local"
    );
    assert!(hub.scoped_registrations(Some("session")).is_empty());
    // A retained adapter session never holds its own hub alive.
    drop(hub);
    assert!(session.hub.upgrade().is_none());
}

#[tokio::test]
async fn managed_claims_keep_global_losers_but_never_use_legacy_session_indexes() {
    let hub = AdapterHub::new();
    let id = ReplLaunchId("launch".into());
    let (tx, mut rx) = mpsc::channel(1);
    let (global, _) = hub.attach(
        "shared".into(),
        "owner".into(),
        AdapterScope::Global,
        false,
        Some("provider".into()),
        vec![
            spec(
                "demo.read",
                &["demo", "local"],
                "loses path, reserves fallback",
            ),
            spec("other", &["demo", "read"], "hidden by fallback"),
            spec("visible", &["visible"], "global winner"),
        ],
        tx.clone(),
    );
    hub.attach(
        "legacy".into(),
        "session".into(),
        AdapterScope::Session,
        false,
        None,
        vec![spec("visible", &["visible"], "legacy")],
        tx,
    );
    let (local_tx, _local_rx) = mpsc::channel(1);
    let local = prepare(&hub, &id, &Default::default(), local_tx);
    let session = local.session.clone();
    hub.inner.write().unwrap().publish_managed(local).unwrap();
    assert!(Arc::ptr_eq(
        &hub.driver_adapter("provider").unwrap(),
        &global
    ));
    let projected = hub.managed_registrations(&id);
    assert_eq!(
        projected
            .iter()
            .map(|(_, c)| c.meta().tool_name.as_str())
            .collect::<Vec<_>>(),
        ["local", "demo.read", "other", "visible"]
    );
    let targets = hub.inner.read().unwrap().by_adapter_id["shared"]
        .capabilities
        .clone();
    assert!(send(&hub, &id, &targets[0]).is_err());
    assert!(send(&hub, &id, &targets[1]).is_err());
    let pending = send(&hub, &id, &targets[2]).unwrap();
    let DaemonResponse::InvokeCapability {
        call_id,
        caller_session_id,
        ..
    } = rx.try_recv().unwrap()
    else {
        panic!()
    };
    assert_eq!(caller_session_id.as_deref(), Some("session"));
    hub.detach(&session);
    global.resolve_result(&call_id, true, Some(Value::Bool(true)), None);
    assert_eq!(pending.receive().await.unwrap(), Value::Bool(true));
    assert_eq!(hub.managed_registrations(&id).len(), 3);
}
