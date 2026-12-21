use super::*;
use crate::{
    comms::CommsHub,
    config::PersistenceConfig,
    jobs::JobManager,
    language::{MountPolicy, StubLang, STEEL, TEST_MONTY},
};
use cant_protocol::runner::PreludeExport;
use std::sync::Arc;

const JANET: Language = Language {
    id: "janet",
    name: "Janet",
    program_format: "janet",
    mounts: MountPolicy::Frozen,
};

fn module(language: Language, name: &str) -> MountedPrelude {
    let (binding, source) = match language.id {
        "monty" => (
            format!("demo.{name}"),
            format!("def _demo__{name}(): return 1"),
        ),
        "steel" => (format!("demo/{name}"), format!("(define demo/{name} 1)")),
        _ => (format!("demo/{name}"), format!("(defn demo/{name} [] 1)")),
    };
    let mut p = MountedPrelude {
        name: name.into(),
        language: language.id.into(),
        source,
        preview_kinds: vec![format!("demo/{name}")],
        exports: vec![PreludeExport {
            name: binding.clone(),
            signature: binding,
            doc: None,
        }],
        sha256: String::new(),
    };
    p.sha256 = validate(&p, language).unwrap();
    p
}

fn unavailable(registry: &Registry) {
    assert_eq!(
        registry.snapshot().unwrap_err(),
        registry.ready().unwrap_err()
    );
    assert!(!registry.accepts("demo/alpha"));
    assert!(registry.preview_kinds().is_empty());
    #[cfg(all(feature = "janet-images", target_os = "linux"))]
    {
        assert!(!registry.matches(&[]));
        assert!(!registry.matches(&[module(JANET, "alpha")]));
    }
}

#[test]
fn janet_requires_the_entire_ordered_snapshot_even_when_empty() {
    let store = StateStore::in_memory();
    let load = || Registry::new(Some(&store), JANET);
    let empty = load();
    empty.ready().unwrap();
    assert_eq!(empty.snapshot(), Ok(vec![]));
    #[cfg(all(feature = "janet-images", target_os = "linux"))]
    assert!(empty.matches(&[]));

    let a = module(JANET, "alpha");
    let b = module(JANET, "beta");
    for p in [&b, &a] {
        store.commit(StoreOp::MountPrelude(p.clone())).unwrap();
    }
    let loaded = load();
    loaded.ready().unwrap();
    assert_eq!(loaded.snapshot().unwrap(), [a.clone(), b.clone()]);
    assert!(loaded.accepts("demo/alpha"));
    let mut stale = b.clone();
    stale.exports[0].doc = Some("Changed".into());
    #[cfg(all(feature = "janet-images", target_os = "linux"))]
    {
        assert!(loaded.matches(&[a.clone(), b.clone()]));
        assert!(!loaded.matches(&[b.clone(), a.clone()]));
        assert!(!loaded.matches(&[a, stale.clone()]));
    }
    store.commit(StoreOp::MountPrelude(stale)).unwrap();
    unavailable(&load());
    store.shutdown();
    unavailable(&load());
}

#[tokio::test]
async fn conflicting_janet_exports_latch_failure_and_prevent_writes() {
    let store = Arc::new(StateStore::in_memory());
    let a = module(JANET, "alpha");
    let mut conflict = a.clone();
    conflict.name = "beta".into(); // Name is not part of the individual content hash.
    for p in [&a, &conflict] {
        store.commit(StoreOp::MountPrelude(p.clone())).unwrap();
    }
    let mgr = SessionManager::build(
        Arc::new(CommsHub::new()),
        Default::default(),
        Some(store.clone()),
        Arc::new(JobManager::new(Default::default())),
        JANET,
    );
    unavailable(&mgr.preludes);
    // Even repairing the underlying rows cannot unstick this registry.
    store
        .commit(StoreOp::UnmountPrelude {
            language: JANET.id,
            name: conflict.name,
        })
        .unwrap();
    Registry::new(Some(&store), JANET).ready().unwrap();
    let reason = mgr.preludes.ready().unwrap_err();
    assert_eq!(
        mgr.mount_prelude(&StubLang, &CapabilityCatalog::new(), a.clone())
            .await
            .unwrap_err(),
        reason
    );
    assert_eq!(
        mgr.unmount_prelude(a.name.clone()).await.unwrap_err(),
        reason
    );
    assert_eq!(store.load_preludes(JANET.id).unwrap(), [a]);
    unavailable(&mgr.preludes);
}

#[test]
fn malformed_json_rejects_janet_but_other_guests_keep_good_neighbors() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir().as_deref(), Some(dir.path()));
        let (store, recovery) = StateStore::open(&cfg).unwrap();
        assert!(store.is_persistent() && recovery.is_none());
        assert_eq!(store.data_dir(), Some(dir.path()));
        store
    };
    let store = open();
    for language in [JANET, STEEL, TEST_MONTY] {
        for name in ["alpha", "beta"] {
            store
                .commit(StoreOp::MountPrelude(module(language, name)))
                .unwrap();
        }
    }
    store.shutdown();
    for column in ["exports_json", "preview_kinds_json"] {
        let conn = rusqlite::Connection::open(dir.path().join("cant.db")).unwrap();
        let update = format!("UPDATE mounted_preludes SET {column} = '{{' WHERE name = 'beta'");
        assert_eq!(conn.execute(&update, []).unwrap(), 3);
        drop(conn);
        let store = open();
        assert!(store.load_preludes(JANET.id).is_err());
        unavailable(&Registry::new(Some(&store), JANET));
        for language in [STEEL, TEST_MONTY] {
            let registry = Registry::new(Some(&store), language);
            registry.ready().unwrap();
            assert_eq!(registry.snapshot().unwrap(), [module(language, "alpha")]);
        }
        for language in [JANET, STEEL, TEST_MONTY] {
            store
                .commit(StoreOp::MountPrelude(module(language, "beta")))
                .unwrap();
        }
        store.shutdown();
    }
}
