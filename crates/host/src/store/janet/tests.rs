//! Opaque store fixtures only. These synthetic bytes never enter a VM.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt};

const OFFER: Offer = Offer {
    version: 1,
    executable: [1; 32],
    stamp: [2; 32],
};
const CWD: &str = "/workspace/demo";

struct Disk {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}
impl Disk {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().canonicalize().unwrap();
        Self { _dir: dir, path }
    }
    fn path(&self) -> &std::path::Path {
        &self.path
    }
    fn open(&self) -> StateStore {
        let cfg = PersistenceConfig {
            data_dir: Some(self.path().into()),
            max_total_mb: 1,
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        StateStore::open(&cfg).unwrap().0
    }
    fn db(&self) -> Connection {
        Connection::open(self.path().join("cant.db")).unwrap()
    }
}
fn scope(store: &StateStore, sid: &str) -> ScopeGuard {
    partition(store, sid, None)
}
fn partition(store: &StateStore, sid: &str, channel: Option<&str>) -> ScopeGuard {
    store
        .janet_guard(
            Scope {
                sid: sid.into(),
                cwd: CWD.into(),
                owner: None,
                partition: channel.map_or(Partition::Unbound, |id| Partition::Channel(id.into())),
                lease: None,
            },
            Default::default(),
            None,
        )
        .unwrap()
}
async fn first(store: &StateStore, g: &ScopeGuard) -> Flight {
    let Load::Empty(c) = store.load(g, OFFER).await.unwrap() else {
        panic!("not fresh")
    };
    store.begin(g, &c, 1).await.unwrap()
}
fn image(attempt: u64, len: usize) -> Save {
    Save::Image {
        offer: OFFER,
        frontier: Frontier {
            attempt,
            submission: 1,
            serial: 33,
        },
        meta: ResumeMeta {
            generation: 2,
            usage: None,
            reservations: vec![3],
        },
        body: vec![4; len],
    }
}
async fn saved(store: &StateStore, g: &ScopeGuard) -> Cursor {
    let flight = first(store, g).await;
    let Outcome::Clean(cursor) = store.finish(g, flight, image(1, 8)).await.unwrap() else {
        panic!("not saved")
    };
    cursor
}

#[tokio::test]
async fn same_locator_partitions_reopen_retire_and_authenticate_independently() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    disk.db()
        .execute_batch(
            "INSERT INTO channels(id,kind,private,members_json,created_at,updated_at) VALUES
        ('a','room',0,'[]',1,1), ('b','room',1,json_array('guest'),1,1),
        ('d','direct',0,json_array('guest'),1,1);",
        )
        .unwrap();
    let guards = |store: &StateStore| {
        [None, Some("a"), Some("b"), Some("d")].map(|home| partition(store, "guest", home))
    };
    let live = guards(&store);
    for (i, g) in live.iter().enumerate() {
        let flight = first(&store, g).await;
        store.finish(g, flight, image(1, i + 1)).await.unwrap();
    }
    store.shutdown();
    assert!(live.iter().all(ScopeGuard::is_revoked));
    let store = disk.open();
    store.enable_janet().unwrap();
    let current = guards(&store);
    for (i, g) in current.iter().enumerate() {
        let Load::Clean(_, verified) = store.load(g, OFFER).await.unwrap() else {
            panic!()
        };
        assert_eq!(verified.into_parts().2.len(), i + 1);
    }
    let [unbound, a, b, direct] = current;
    store.forget(&b).await.unwrap();
    assert!(b.is_revoked());
    for g in [&unbound, &a, &direct] {
        assert!(matches!(
            store.load(g, OFFER).await.unwrap(),
            Load::Clean(..)
        ));
    }
    disk.db()
        .execute("UPDATE janet_checkpoints SET home='b' WHERE home='a'", [])
        .unwrap();
    let replacement = partition(&store, "guest", Some("b"));
    assert!(matches!(
        store.load(&replacement, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
}

#[tokio::test]
async fn route_changes_retire_empty_and_live_but_only_access_loss_purges_cold() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    disk.db()
        .execute_batch(
            "INSERT INTO channels(id,kind,members_json,created_at,updated_at)
        VALUES ('d','direct',json_array('guest'),1,1)",
        )
        .unwrap();
    let capture = || partition(&store, "guest", Some("d"));
    let g = capture();
    let mut row = store.load_comms_snapshot().unwrap().channels.remove(0).row;
    let archive = |archived_at| StoreOp::SetChannelArchived {
        channel_id: "d".into(),
        archived_at,
        updated_at: 2,
        hub: false,
    };
    let mount = || StoreOp::SetChannelWorkspaces {
        channel_id: "d".into(),
        workspaces: vec![],
        detached: vec![],
        rev: 1,
        updated_at: 3,
    };
    store.commit(StoreOp::UpsertChannel(row.clone())).unwrap();
    assert!(!g.is_revoked());
    saved(&store, &g).await;
    store.commit(archive(Some(2))).unwrap();
    assert!(g.is_revoked());
    let archived = capture();
    assert!(matches!(
        store.load(&archived, OFFER).await,
        Err(Fault::Stale)
    ));
    store.commit(archive(None)).unwrap();
    assert!(archived.is_revoked());
    let resumed = capture();
    assert!(matches!(
        store.load(&resumed, OFFER).await.unwrap(),
        Load::Clean(..)
    ));
    store.commit(mount()).unwrap();
    assert!(resumed.is_revoked());
    let mounted = capture();
    assert!(store.commit(mount()).is_err());
    assert!(matches!(
        store.load(&mounted, OFFER).await.unwrap(),
        Load::Clean(..)
    ));
    row.members.clear();
    row.workspaces_rev = 1;
    store
        .commit(StoreOp::LeaveRoom(row.clone(), "guest".into()))
        .unwrap();
    assert!(mounted.is_revoked());
    assert!(matches!(
        store.load(&capture(), OFFER).await,
        Err(Fault::Stale)
    ));
    row.members.insert("guest".into());
    store.commit(StoreOp::UpsertChannel(row)).unwrap();
    assert!(matches!(
        store.load(&capture(), OFFER).await.unwrap(),
        Load::Empty(_)
    ));
}

#[tokio::test]
async fn private_opt_in_and_authenticated_reopen_reject_swaps_tamper_and_lost_key() {
    let disk = Disk::new();
    let key = disk.path().join("janet.key");
    assert!(StateStore::in_memory().enable_janet().is_err());
    let store = disk.open();
    fs::set_permissions(disk.path(), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(store.enable_janet().is_err());
    assert!(!key.exists());
    fs::set_permissions(disk.path(), fs::Permissions::from_mode(0o700)).unwrap();
    store.enable_janet().unwrap();
    assert_eq!(key.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    saved(&store, &scope(&store, "a")).await;
    store.shutdown();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
    let store = disk.open();
    assert!(store.enable_janet().is_err());
    store.shutdown();
    fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();

    let store = disk.open();
    store.enable_janet().unwrap();
    let a = scope(&store, "a");
    let Load::Clean(_, verified) = store.load(&a, OFFER).await.unwrap() else {
        panic!("not restored")
    };
    let (f, m, b) = verified.into_parts();
    assert_eq!((f.attempt, f.serial, m.generation), (1, 33, 2));
    assert!(b == [4; 8] && m.reservations == [3]);
    assert!(matches!(
        store
            .load(
                &a,
                Offer {
                    stamp: [7; 32],
                    ..OFFER
                }
            )
            .await
            .unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    let db = disk.db();
    db.execute("UPDATE janet_checkpoints SET sid='b'", [])
        .unwrap();
    assert!(matches!(
        store.load(&scope(&store, "b"), OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    db.execute("UPDATE janet_checkpoints SET sid='a', body=zeroblob(8)", [])
        .unwrap();
    assert!(matches!(
        store.load(&a, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    db.execute_batch(
        "INSERT INTO meta VALUES ('marker', 'retained'); UPDATE janet_checkpoints SET body=zeroblob(1048577);",
    )
    .unwrap();
    assert!(matches!(
        store.load(&a, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    drop(db);
    store.shutdown();
    let store = disk.open();
    store.enable_janet().unwrap();
    assert!(matches!(
        store.load(&scope(&store, "a"), OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    assert_eq!(
        disk.db()
            .query_row("SELECT value FROM meta WHERE key='marker'", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "retained"
    );
    store.shutdown();
    fs::remove_file(&key).unwrap();
    let store = disk.open();
    assert!(store.enable_janet().is_err());
    assert!(!key.exists());
}

#[tokio::test]
async fn malformed_storage_classes_and_oversize_fields_block_restore_cas_and_quota() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let db = disk.db();
    let g = scope(&store, "a");
    for damage in [
        "phase=CAST(zeroblob(1048577) AS TEXT)",
        "slot=CAST(zeroblob(1048577) AS TEXT)",
        "lease=zeroblob(1048577)",
        "revision=NULL",
        "reservations=CAST(zeroblob(1048577) AS TEXT)",
    ] {
        let guard = scope(&store, "b");
        let c = saved(&store, &guard).await;
        db.execute(
            &format!("UPDATE janet_checkpoints SET {damage} WHERE sid='b'"),
            [],
        )
        .unwrap();
        assert!(matches!(
            store.load(&guard, OFFER).await.unwrap(),
            Load::Lost(Reason::Invalid)
        ));
        assert!(store.begin(&guard, &c, 2).await.is_err());
        if damage.starts_with("reservations") {
            let flight = first(&store, &g).await;
            assert!(matches!(
                store.finish(&g, flight, image(1, 1)).await.unwrap(),
                Outcome::LiveOnly { .. }
            ));
        }
        store.forget(&guard).await.unwrap();
    }
}

#[tokio::test]
async fn fences_commit_before_dispatch_and_retire_queued_or_late_saves() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let g = scope(&store, "a");
    let sync = store
        .checkpoint(&g, |tx, _, _| {
            Ok(tx.pragma_query_value(None, "synchronous", |r| r.get::<_, i32>(0))?)
        })
        .await
        .unwrap();
    assert_eq!(sync, 2);
    let c = saved(&store, &g).await;
    let db = disk.db();
    db.execute_batch("CREATE TRIGGER reject_begin BEFORE UPDATE ON janet_checkpoints BEGIN SELECT RAISE(IGNORE); END;").unwrap();
    assert!(store.begin(&g, &c, 2).await.is_err());
    assert!(matches!(
        store.load(&g, OFFER).await.unwrap(),
        Load::Clean(..)
    ));
    db.execute_batch("DROP TRIGGER reject_begin").unwrap();
    let late = store.begin(&g, &c, 2).await.unwrap();
    assert!(store.begin(&g, &c, 2).await.is_err());
    assert!(matches!(
        store.load(&g, OFFER).await.unwrap(),
        Load::Lost(Reason::InFlight)
    ));
    assert_eq!(
        db.query_row("SELECT length(body) FROM janet_checkpoints", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        0
    );
    store.forget(&g).await.unwrap();
    let fresh = scope(&store, "a");
    assert!(!fresh.same_epoch(&g) && g.is_revoked());
    let Load::Empty(queued) = store.load(&fresh, OFFER).await.unwrap() else {
        panic!()
    };
    store.forget(&fresh).await.unwrap();
    assert!(store.begin(&fresh, &queued, 1).await.is_err());
    let replacement = scope(&store, "a");
    let current = first(&store, &replacement).await;
    assert!(store.finish(&replacement, late, image(2, 8)).await.is_err());
    let Outcome::Clean(c) = store
        .finish(&replacement, current, image(1, 8))
        .await
        .unwrap()
    else {
        panic!("replacement save failed")
    };
    // The phase alone is not a dispatch receipt. A different flight cannot
    // accept the completed effect, even if the revision and tag were retained.
    let flight = store.begin(&replacement, &c, 2).await.unwrap();
    db.execute("UPDATE janet_checkpoints SET attempt=3", [])
        .unwrap();
    assert!(matches!(
        store.finish(&replacement, flight, image(2, 8)).await,
        Err(Fault::Stale)
    ));
    assert!(matches!(
        store.load(&replacement, OFFER).await.unwrap(),
        Load::Lost(_)
    ));
}

#[tokio::test]
async fn quota_and_refusal_fence_cold_recovery_but_permit_next_live_save() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let g = scope(&store, "a");
    let mut flight = first(&store, &g).await;
    for (n, save, expect_quota) in [(1, image(1, 2 << 20), true), (2, Save::Unavailable, false)] {
        let Outcome::LiveOnly { cursor: c, quota } = store.finish(&g, flight, save).await.unwrap()
        else {
            panic!()
        };
        assert_eq!(quota.is_some(), expect_quota);
        assert!(matches!(
            store.load(&g, OFFER).await.unwrap(),
            Load::Lost(Reason::Unavailable)
        ));
        flight = store.begin(&g, &c, n + 1).await.unwrap();
    }
    assert!(matches!(
        store.finish(&g, flight, image(3, 16)).await.unwrap(),
        Outcome::Clean(_)
    ));
    for n in 1..MAX_ROWS {
        first(&store, &scope(&store, &n.to_string())).await;
    }
    let full = scope(&store, "full");
    let Load::Empty(c) = store.load(&full, OFFER).await.unwrap() else {
        panic!()
    };
    assert!(matches!(store.begin(&full, &c, 1).await, Err(Fault::Full)));
    store.shutdown();
    let store = disk.open();
    store.enable_janet().unwrap();
    assert!(matches!(
        store.load(&scope(&store, "1"), OFFER).await.unwrap(),
        Load::Lost(Reason::InFlight)
    ));
}

#[tokio::test]
async fn delete_close_and_gc_remove_cold_rows_and_revoke_warm_epochs() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let db = disk.db();
    let count = || {
        db.query_row("SELECT count(*) FROM janet_checkpoints", [], |r| {
            r.get::<_, usize>(0)
        })
        .unwrap()
    };
    let mut live = Vec::new();
    for id in ["remove", "close", "archive", "expire", "unrelated"] {
        db.execute(
            "INSERT INTO channels(id,kind,members_json,created_at,updated_at) VALUES (?1,'room',json_array(?1),1,1)",
            [id],
        )
        .unwrap();
        db.execute("INSERT INTO sessions(id,driver,cwd,channel_id,created_at,updated_at) VALUES (?1,'demo',?2,?1,1,1)",params![id,CWD]).unwrap();
        let g = store
            .janet_guard(
                Scope {
                    sid: id.into(),
                    cwd: CWD.into(),
                    owner: Some(id.into()),
                    partition: Partition::Channel(id.into()),
                    lease: None,
                },
                Default::default(),
                None,
            )
            .unwrap();
        saved(&store, &g).await;
        live.push(g);
    }
    store
        .commit(StoreOp::DeleteSession("remove".into()))
        .unwrap();
    let mut row = store
        .load_comms_snapshot()
        .unwrap()
        .channels
        .into_iter()
        .find(|c| c.row.id == "close")
        .unwrap()
        .row;
    row.closed = true;
    store
        .commit(StoreOp::Atomic(vec![StoreOp::UpsertChannel(row)]))
        .unwrap();
    store.delete_channel("archive").unwrap();
    assert_eq!(count(), 2);
    assert!(live[..3].iter().all(ScopeGuard::is_revoked));
    // Simulate a closed legacy row that predates the close-time purge.
    db.execute("UPDATE channels SET closed=1 WHERE id='expire'", [])
        .unwrap();
    store.run_gc(true).unwrap();
    assert!(!live[3].is_revoked());
    assert_eq!(count(), 2);
    store.run_gc(false).unwrap();
    assert!(live[3].is_revoked());
    assert_eq!(count(), 1);
    assert!(matches!(
        store.load(&live[4], OFFER).await.unwrap(),
        Load::Clean(..)
    ));
}

#[tokio::test]
async fn same_cwd_new_lease_revokes_old_scope_and_cold_image_in_slot_cas() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let db = disk.db();
    db.execute(
        "INSERT INTO sessions(id,driver,cwd,created_at,updated_at) VALUES ('demo','demo',?1,1,1)",
        [CWD],
    )
    .unwrap();
    let mut slot: crate::pool::SlotRecord=serde_json::from_value(serde_json::json!({
        "id":"orchard","repo":"demo","index":1,"path":CWD,"version":0,
        "state":{"kind":"leased","owner":{"kind":"session","session_id":"demo"},"task":"demo","base_ref":"main","base_rev":"base","leased_at_ms":1},
        "overlay_manifest":{},"sccache":"off"
    })).unwrap();
    let granted = |v| {
        store
            .janet_guard(
                Scope {
                    sid: "demo".into(),
                    cwd: CWD.into(),
                    owner: Some("demo".into()),
                    partition: Partition::Unbound,
                    lease: Some(("orchard".into(), v)),
                },
                Default::default(),
                None,
            )
            .unwrap()
    };
    store
        .pool_cas(&mut slot, Some("demo".into()))
        .await
        .unwrap();
    let old = granted(slot.version.0);
    saved(&store, &old).await;
    assert!(store
        .pool_rebind(&mut slot, "someone-else".into())
        .await
        .is_err());
    assert!(!old.is_revoked());
    db.execute("UPDATE pool_slots SET record_json=json_set(record_json,'$.state.owner.session_id','another')", []).unwrap();
    assert!(matches!(store.load(&old, OFFER).await, Err(Fault::Stale)));
    store.pool_rebind(&mut slot, "demo".into()).await.unwrap();
    assert!(old.is_revoked());
    assert!(store.load(&old, OFFER).await.is_err());
    assert!(matches!(
        store.load(&granted(slot.version.0), OFFER).await.unwrap(),
        Load::Empty(_)
    ));
}
