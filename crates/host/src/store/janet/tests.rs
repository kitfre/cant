//! Opaque store fixtures only. These synthetic bytes never enter a VM.
use super::*;
use std::{
    fs,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
};

const OFFER: Offer = Offer {
    version: 1,
    executable: [1; 32],
    stamp: [2; 32],
};
const CWD: &str = "/workspace/demo";

pub(super) struct Disk {
    _dir: tempfile::TempDir,
    path: std::path::PathBuf,
}
impl Disk {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().canonicalize().unwrap();
        Self { _dir: dir, path }
    }
    fn path(&self) -> &std::path::Path {
        &self.path
    }
    fn open_with(&self, mut cfg: PersistenceConfig) -> StateStore {
        cfg.data_dir = Some(self.path().into());
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        StateStore::open(&cfg).unwrap().0
    }
    pub(super) fn open(&self) -> StateStore {
        self.open_with(PersistenceConfig {
            max_total_mb: 1,
            repl_snapshots_max_mb: 1,
            ..Default::default()
        })
    }
    pub(super) fn db(&self) -> Connection {
        Connection::open(self.path().join("cant.db")).unwrap()
    }
}
pub(super) fn scope(store: &StateStore, sid: &str) -> ScopeGuard {
    partition(store, sid, None)
}
pub(super) fn partition(store: &StateStore, sid: &str, channel: Option<&str>) -> ScopeGuard {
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

const PRIMARY: Offer = Offer {
    executable: [7; 32],
    ..OFFER
};

fn switch_home(disk: &Disk) {
    disk.db()
        .execute_batch(
            "INSERT INTO channels(id,kind,members_json,created_at,updated_at)
         VALUES ('room','room',json_array('demo'),1,1);
         INSERT INTO sessions(id,driver,cwd,channel_id,status,repl_guest,created_at,updated_at)
         VALUES ('demo','demo','/workspace/demo','room','hibernated','janet',1,1);",
        )
        .unwrap();
}

fn switch_scope() -> Scope {
    Scope {
        sid: "demo".into(),
        owner: Some("demo".into()),
        cwd: CWD.into(),
        partition: Partition::Channel("room".into()),
        lease: None,
    }
}

async fn switch_image(store: &StateStore, offer: Offer) -> ScopeGuard {
    let guard = store
        .janet_guard(switch_scope(), Default::default(), None)
        .unwrap();
    let Load::Empty(cursor) = store.load(&guard, offer).await.unwrap() else {
        panic!("not empty")
    };
    let flight = store.begin(&guard, &cursor, 1).await.unwrap();
    let mut save = image_bytes(1, incompressible(offer.executable[0].into(), 384 * 1024));
    let Save::Image {
        offer: target,
        meta,
        ..
    } = &mut save
    else {
        unreachable!()
    };
    *target = offer;
    meta.reservations = crate::capability::CapabilityCatalog::new().empty_checkpoint_reservations();
    assert!(matches!(
        store.finish(&guard, flight, save).await.unwrap(),
        Outcome::Clean(_)
    ));
    guard
}

async fn inspect(store: &StateStore) -> Result<SwitchProof> {
    store
        .inspect_switch("demo", CWD, "room", vec![PRIMARY, OFFER])
        .await
}

#[tokio::test]
async fn switch_authenticates_parked_only_and_both_across_restart() {
    let disk = Disk::new();
    let catalog = crate::capability::CapabilityCatalog::new();
    let check = |offers: Vec<Offer>| {
        StateStore::check_checkpoint_snapshot(disk.path(), &catalog, move |guest| {
            assert_eq!(guest, GuestId::Janet);
            std::future::ready(Ok(offers.clone()))
        })
    };
    let store = disk.open();
    store.enable_janet().unwrap();
    switch_home(&disk);
    for key in [BEFORE, AFTER] {
        assert!(store
            .checkpoint_guard(key, switch_scope(), Default::default(), None)
            .is_err());
    }
    let other = store
        .checkpoint_guard("monty", switch_scope(), Default::default(), None)
        .unwrap();
    let original = switch_image(&store, OFFER).await;
    let first = inspect(&store).await.unwrap();
    assert_eq!(first.action, ReplUpgradeAction::Upgrade);
    assert_eq!(first.stamp, inspect(&store).await.unwrap().stamp);
    assert!(first.parked.is_none());
    assert!(!original.is_revoked());
    store.commit_switch(first.commit).unwrap();
    assert!(original.is_revoked());
    assert!(!other.is_revoked());
    store.shutdown();
    assert_eq!(check(vec![PRIMARY, OFFER]).await.unwrap()["verified"], 1);
    assert!(check(vec![PRIMARY]).await.is_err());

    let store = disk.open();
    store.enable_janet().unwrap();
    assert!(store
        .inspect_switch("demo", CWD, "room", vec![OFFER])
        .await
        .is_err());
    let empty = inspect(&store).await.unwrap();
    assert!(empty.active.is_none());
    assert_eq!(empty.action, ReplUpgradeAction::Restore);
    assert!(empty.parked.unwrap().1.offer() == OFFER);
    store.commit_switch(empty.commit).unwrap();
    let again = inspect(&store).await.unwrap();
    assert_eq!(first.stamp, again.stamp);
    store.commit_switch(again.commit).unwrap();
    let stale = inspect(&store).await.unwrap();
    let fresh = switch_image(&store, PRIMARY).await;
    assert!(store.commit_switch(stale.commit).is_err());
    assert!(!fresh.is_revoked());
    // The next release prepends a new primary; it never becomes a third side.
    let third = Offer {
        executable: [8; 32],
        ..PRIMARY
    };
    let later = || store.inspect_switch("demo", CWD, "room", vec![third, PRIMARY, OFFER]);
    let restore = later().await.unwrap();
    assert_eq!(restore.action, ReplUpgradeAction::Restore);
    assert!(restore.parked.unwrap().0 == OFFER);
    assert!(restore.active.unwrap().0 == PRIMARY);
    store.commit_switch(restore.commit).unwrap();
    assert!(fresh.is_revoked());
    assert!(store
        .inspect_switch("demo", CWD, "room", vec![third, OFFER, PRIMARY])
        .await
        .is_err());
    let redo = later().await.unwrap();
    assert_eq!(redo.action, ReplUpgradeAction::Upgrade);
    assert!(redo.active.unwrap().1.offer() == OFFER);
    assert!(redo.parked.unwrap().1.offer() == PRIMARY);
    store.commit_switch(redo.commit).unwrap();
    let reopened = later().await.unwrap();
    assert_eq!(restore.stamp, reopened.stamp);
    assert!(reopened.active.unwrap().0 == PRIMARY);
    assert!(reopened.parked.unwrap().0 == OFFER);
    store.shutdown();
    assert_eq!(
        check(vec![third, PRIMARY, OFFER]).await.unwrap()["verified"],
        2
    );
    assert!(check(vec![OFFER, PRIMARY]).await.is_err());
    assert!(check(vec![PRIMARY]).await.is_err());
}

#[tokio::test]
async fn switch_rolls_back_both_keys_on_stale_authority_or_partial_write() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    switch_home(&disk);
    let db = disk.db();
    assert!(inspect(&store).await.is_err());
    let old = switch_image(&store, OFFER).await;
    let current = store
        .inspect_switch("demo", CWD, "room", vec![OFFER])
        .await
        .unwrap();
    assert!(store.commit_switch(current.commit).is_err());
    let first = inspect(&store).await.unwrap();
    db.execute("UPDATE channels SET members_json='[]'", [])
        .unwrap();
    assert!(store.commit_switch(first.commit).is_err());
    assert!(!old.is_revoked());
    db.execute("UPDATE channels SET members_json=json_array('demo')", [])
        .unwrap();
    store
        .commit_switch(inspect(&store).await.unwrap().commit)
        .unwrap();
    let fresh = switch_image(&store, PRIMARY).await;
    let third = Offer {
        executable: [8; 32],
        ..PRIMARY
    };
    assert!(store
        .inspect_switch("demo", CWD, "room", vec![third, OFFER, PRIMARY])
        .await
        .is_err());
    db.execute(
        "UPDATE repl_checkpoints SET language=?1 WHERE language=?2",
        [AFTER, BEFORE],
    )
    .unwrap();
    assert!(inspect(&store).await.is_err());
    db.execute(
        "UPDATE repl_checkpoints SET language=?1 WHERE language=?2",
        [BEFORE, AFTER],
    )
    .unwrap();
    let proof = inspect(&store).await.unwrap();
    db.execute_batch(
        "CREATE TRIGGER refuse BEFORE UPDATE OF language ON repl_checkpoints
        WHEN NEW.language='janet' BEGIN SELECT RAISE(IGNORE); END;",
    )
    .unwrap();
    assert!(store.commit_switch(proof.commit).is_err());
    assert_eq!(proof.stamp, inspect(&store).await.unwrap().stamp);
    assert!(!fresh.is_revoked());
    db.execute_batch("DROP TRIGGER refuse").unwrap();
    let stale = inspect(&store).await.unwrap();
    db.execute(
        "UPDATE repl_checkpoints SET header=x'00' WHERE language=?1",
        [BEFORE],
    )
    .unwrap();
    assert!(store.commit_switch(stale.commit).is_err());
    assert!(inspect(&store).await.is_err());
    assert!(!fresh.is_revoked());
    assert!(matches!(
        store.load(&fresh, PRIMARY).await.unwrap(),
        Load::Clean(..)
    ));
    store.forget(&fresh).await.unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM repl_checkpoints", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn switch_pair_counts_against_quota_but_survives_lru_and_ttl_until_owner_removal() {
    let disk = Disk::new();
    let store = disk.open_with(PersistenceConfig {
        max_total_mb: 16,
        repl_snapshots_max_mb: 1,
        hibernated_checkpoint_ttl_days: 1,
        ..Default::default()
    });
    store.enable_janet().unwrap();
    switch_home(&disk);
    drop(switch_image(&store, OFFER).await);
    store
        .commit_switch(inspect(&store).await.unwrap().commit)
        .unwrap();
    drop(switch_image(&store, PRIMARY).await);
    disk.db()
        .execute("UPDATE repl_checkpoints SET last_used_at_ms=1", [])
        .unwrap();
    let writer = scope(&store, "writer");
    let flight = first(&store, &writer).await;
    assert!(matches!(
        store
            .finish(
                &writer,
                flight,
                image_bytes(1, incompressible(42, 384 * 1024))
            )
            .await
            .unwrap(),
        Outcome::LiveOnly { quota: Some(_), .. }
    ));
    assert_eq!(store.run_gc(false).unwrap().pruned_checkpoints, 0);
    let stats = store.storage_stats().unwrap().repl_checkpoints;
    assert_eq!(stats.active_count, 2);
    assert!(stats
        .top_largest
        .iter()
        .all(|c| c.language == JANET_LANGUAGE));
    assert!(inspect(&store).await.is_ok());
    store.commit(StoreOp::DeleteSession("demo".into())).unwrap();
    assert_eq!(
        store.storage_stats().unwrap().repl_checkpoints.active_count,
        0
    );
}

#[tokio::test]
async fn checkpoint_check_authenticates_without_replaying_or_touching_the_snapshot() {
    use crate::capability::CapabilityCatalog;
    let catalog = CapabilityCatalog::new();
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let g = scope(&store, "clean");
    let mut save = image(1, 8);
    let Save::Image { meta, .. } = &mut save else {
        unreachable!()
    };
    meta.reservations = catalog.empty_checkpoint_reservations();
    let flight = first(&store, &g).await;
    store.finish(&g, flight, save).await.unwrap();
    let live = scope(&store, "live");
    let flight = first(&store, &live).await;
    store
        .finish(&live, flight, Save::Unavailable)
        .await
        .unwrap();
    first(&store, &scope(&store, "pending")).await;
    store.shutdown();

    let wrong = Offer {
        stamp: [9; 32],
        ..OFFER
    };
    let offers = |guest| {
        assert_eq!(guest, GuestId::Janet);
        std::future::ready(Ok(vec![wrong, OFFER]))
    };
    let check = || StateStore::check_checkpoint_snapshot(disk.path(), &catalog, offers);
    let path = disk.path().join("cant.db");
    let before = fs::read(&path).unwrap();
    assert_eq!(
        check().await.unwrap(),
        serde_json::json!({
            "verified": 1, "inFlight": 1, "unavailable": 1, "evicted": 0
        })
    );
    assert!(
        StateStore::check_checkpoint_snapshot(disk.path(), &catalog, |_| {
            std::future::ready(Ok(vec![wrong]))
        })
        .await
        .is_err()
    );
    let changed = CapabilityCatalog::new();
    crate::capabilities::register_builtin_capabilities(&changed);
    assert!(
        StateStore::check_checkpoint_snapshot(disk.path(), &changed, offers)
            .await
            .is_err()
    );
    assert!(fs::read(&path).unwrap() == before);
    for name in ["cant.db-wal", "cant.db-shm", "cant.db-journal"] {
        assert!(!disk.path().join(name).exists());
    }
    let id: String = disk
        .db()
        .query_row(
            "SELECT blob_id FROM repl_checkpoints WHERE phase='clean'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    sidecar::write_sidecar(&disk.path().join("checkpoints"), &id, &[0; 8]).unwrap();
    assert!(check().await.is_err());
    sidecar::write_sidecar(&disk.path().join("checkpoints"), &id, &[4; 8]).unwrap();
    assert!(check().await.is_ok());
    let key = disk.path().join("janet.key");
    fs::remove_file(&key).unwrap();
    assert!(check().await.is_err());
    assert!(!key.exists());
}

#[tokio::test]
async fn checkpoint_check_requires_an_authenticated_tombstone_and_closed_v29_db() {
    let catalog = crate::capability::CapabilityCatalog::new();
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    saved(&store, &scope(&store, "cold")).await;
    store.shutdown();
    {
        let mut db = disk.db();
        let tx = db.transaction().unwrap();
        let candidates =
            collect_evictable_candidates(&tx, &Registry::default(), i64::MAX as u64).unwrap();
        let seal = Seal::try_open_existing(disk.path()).unwrap();
        mark_hibernated_evicted(&tx, &seal, &candidates[0], "expired").unwrap();
        tx.commit().unwrap();
    }
    let check = || {
        StateStore::check_checkpoint_snapshot(disk.path(), &catalog, |_| {
            std::future::ready(Err("unexpected runner probe".into()))
        })
    };
    assert_eq!(check().await.unwrap()["evicted"], 1);
    let shm = disk.path().join("cant.db-shm");
    fs::write(&shm, b"index").unwrap();
    for name in ["cant.db-wal", "cant.db-journal"] {
        let path = disk.path().join(name);
        fs::write(&path, b"").unwrap();
        assert_eq!(check().await.unwrap()["evicted"], 1);
        assert_eq!(fs::read(&shm).unwrap(), b"index");
        fs::write(&path, b"pending").unwrap();
        assert!(check().await.is_err());
        fs::remove_file(path).unwrap();
    }
    fs::remove_file(shm).unwrap();
    for damage in [
        "evicted_reason='changed'",
        "phase='unknown', evicted_reason=NULL",
        "phase='flight', language='unknown'",
    ] {
        disk.db()
            .execute(&format!("UPDATE repl_checkpoints SET {damage}"), [])
            .unwrap();
        assert!(check().await.is_err());
    }
    disk.db()
        .execute_batch("DELETE FROM repl_checkpoints; PRAGMA user_version=28")
        .unwrap();
    assert!(check().await.is_err());
    assert_eq!(
        disk.db()
            .pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
            .unwrap(),
        28
    );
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
        .execute("UPDATE repl_checkpoints SET home='b' WHERE home='a'", [])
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
    let draft = store.module_save(&g, "demo", "private", 0).await.unwrap();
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
    assert_eq!(store.module_list(&resumed).await.unwrap(), vec![draft]);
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
    assert!(store.module_list(&capture()).await.unwrap().is_empty());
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
    db.execute("UPDATE repl_checkpoints SET sid='b'", [])
        .unwrap();
    assert!(matches!(
        store.load(&scope(&store, "b"), OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    db.execute("UPDATE repl_checkpoints SET sid='a', raw_bytes=9", [])
        .unwrap();
    assert!(matches!(
        store.load(&a, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    db.execute_batch(
        "INSERT INTO meta VALUES ('marker', 'retained'); UPDATE repl_checkpoints SET blob_id='not-a-valid-blob-id';",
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
            &format!("UPDATE repl_checkpoints SET {damage} WHERE sid='b'"),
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
        .checkpoint(&g, |tx, _, _, _| {
            Ok(tx.pragma_query_value(None, "synchronous", |r| r.get::<_, i32>(0))?)
        })
        .await
        .unwrap();
    assert_eq!(sync, 2);
    let c = saved(&store, &g).await;
    let db = disk.db();
    let old_blob: String = db
        .query_row(
            "SELECT blob_id FROM repl_checkpoints WHERE sid='a'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let old_path = sidecar::blob_path(&disk.path().join("checkpoints"), &old_blob).unwrap();
    assert!(old_path.exists());
    db.execute_batch("CREATE TRIGGER reject_begin BEFORE UPDATE ON repl_checkpoints BEGIN SELECT RAISE(IGNORE); END;").unwrap();
    assert!(store.begin(&g, &c, 2).await.is_err());
    assert!(matches!(
        store.load(&g, OFFER).await.unwrap(),
        Load::Clean(..)
    ));
    assert!(old_path.exists());
    db.execute_batch("DROP TRIGGER reject_begin").unwrap();
    let late = store.begin(&g, &c, 2).await.unwrap();
    assert!(store.begin(&g, &c, 2).await.is_err());
    assert!(matches!(
        store.load(&g, OFFER).await.unwrap(),
        Load::Lost(Reason::InFlight)
    ));
    let (blob_after_begin, raw_after_begin): (Option<String>, u64) = db
        .query_row(
            "SELECT blob_id, raw_bytes FROM repl_checkpoints WHERE sid='a'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert!(blob_after_begin.is_none());
    assert_eq!(raw_after_begin, 0);
    assert!(
        !old_path.exists(),
        "superseded sidecar must be unlinked on begin()"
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
    db.execute("UPDATE repl_checkpoints SET attempt=3", [])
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

fn incompressible(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.extend_from_slice(&x.to_le_bytes());
    }
    out.truncate(len);
    out
}

fn image_bytes(attempt: u64, body: Vec<u8>) -> Save {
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
        body,
    }
}

#[tokio::test]
async fn quota_and_refusal_fence_cold_recovery_but_permit_next_live_save() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let g = scope(&store, "a");
    let mut flight = first(&store, &g).await;
    // Incompressible >1 MiB payload exceeds the 1 MiB compressed checkpoint cap.
    let oversize = incompressible(1, 1300 * 1024);
    for (n, save, expect_quota) in [
        (1, image_bytes(1, oversize), true),
        (2, Save::Unavailable, false),
    ] {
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
    // Verify no hardcoded MAX_ROWS cliff blocks opening a fresh workspace in-flight.
    let second = scope(&store, "second");
    first(&store, &second).await;
    store.shutdown();
    let store = disk.open();
    store.enable_janet().unwrap();
    assert!(matches!(
        store.load(&scope(&store, "second"), OFFER).await.unwrap(),
        Load::Lost(Reason::InFlight)
    ));
}

fn admissions(db: &Connection) -> usize {
    db.query_row(
        "SELECT count(*) FROM meta WHERE key GLOB 'admission:*'",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn cold_alias_survives_rollback_but_not_managed_session_reset() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    switch_home(&disk);
    let alias = |store: &StateStore| {
        store
            .janet_guard(
                Scope {
                    sid: "viewer".into(),
                    ..switch_scope()
                },
                Default::default(),
                None,
            )
            .unwrap()
    };
    let g = alias(&store);
    assert!(store.module_list(&g).await.unwrap().is_empty());
    assert!(store.module_read(&g, "demo").await.unwrap().is_none());
    assert_eq!(admissions(&disk.db()), 0);
    let draft = store.module_save(&g, "demo", "private", 0).await.unwrap();
    // The second operation fails after the first revoked the owner's grant.
    assert!(store
        .commit(StoreOp::Atomic(vec![
            StoreOp::DeleteSession("demo".into()),
            StoreOp::StopSession("demo".into()),
        ]))
        .is_err());
    store.shutdown();

    let store = disk.open();
    store.enable_janet().unwrap();
    assert_eq!(
        store.module_list(&alias(&store)).await.unwrap(),
        vec![draft]
    );
    store
        .reset_session("demo", cant_protocol::daemon::SessionStatus::Hibernated, 2)
        .unwrap();
    assert!(store.module_list(&alias(&store)).await.unwrap().is_empty());
    assert_eq!(admissions(&disk.db()), 0);
}

#[tokio::test]
async fn delete_close_and_gc_remove_cold_rows_and_revoke_warm_epochs() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_janet().unwrap();
    let db = disk.db();
    let count = || {
        db.query_row("SELECT count(*) FROM repl_checkpoints", [], |r| {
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
        store.module_directory(&g).await.unwrap();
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
    assert_eq!(admissions(&db), 2);
    store.run_gc(false).unwrap();
    assert!(live[3].is_revoked());
    assert_eq!(count(), 1);
    assert_eq!(admissions(&db), 1);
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
    store.module_save(&old, "demo", "private", 0).await.unwrap();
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
    assert_eq!(admissions(&db), 0);
    assert!(store
        .module_list(&granted(slot.version.0))
        .await
        .unwrap()
        .is_empty());
    assert!(matches!(
        store.load(&granted(slot.version.0), OFFER).await.unwrap(),
        Load::Empty(_)
    ));
}

#[tokio::test]
async fn sidecar_tampering_cross_workspace_swap_and_zstd_bomb_fail_closed() {
    let disk = Disk::new();
    let store = disk.open_with(PersistenceConfig {
        max_total_mb: 16,
        repl_snapshots_max_mb: 16,
        ..Default::default()
    });
    store.enable_janet().unwrap();
    let ckpt_dir = disk.path().join("checkpoints");

    // Save two valid distinct workspaces A and B.
    let ga = scope(&store, "ws-a");
    let fa = first(&store, &ga).await;
    let Outcome::Clean(_) = store
        .finish(&ga, fa, image_bytes(1, b"workspace-a-payload".to_vec()))
        .await
        .unwrap()
    else {
        panic!("ws-a save failed");
    };
    let gb = scope(&store, "ws-b");
    let fb = first(&store, &gb).await;
    let Outcome::Clean(_) = store
        .finish(&gb, fb, image_bytes(1, b"workspace-b-payload".to_vec()))
        .await
        .unwrap()
    else {
        panic!("ws-b save failed");
    };

    let db = disk.db();
    let blob_a: String = db
        .query_row(
            "SELECT blob_id FROM repl_checkpoints WHERE sid='ws-a'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let blob_b: String = db
        .query_row(
            "SELECT blob_id FROM repl_checkpoints WHERE sid='ws-b'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let path_a = sidecar::blob_path(&ckpt_dir, &blob_a).unwrap();
    let path_b = sidecar::blob_path(&ckpt_dir, &blob_b).unwrap();
    let orig_a = fs::read(&path_a).unwrap();
    let orig_b = fs::read(&path_b).unwrap();

    // 1) 1-byte tamper of `.ckpt.zst` fails closed.
    let mut tampered = orig_a.clone();
    let mid = tampered.len() / 2;
    tampered[mid] ^= 0xff;
    fs::write(&path_a, &tampered).unwrap();
    fs::set_permissions(&path_a, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        store.load(&ga, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));

    // 2) Cross-workspace `.ckpt.zst` file swap (B's bytes placed at A's path) fails closed.
    fs::write(&path_a, &orig_b).unwrap();
    fs::set_permissions(&path_a, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        store.load(&ga, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));

    // 2b) Swapping SQLite `blob_id` from B into A fails closed (blob_id is MAC-bound).
    fs::write(&path_a, &orig_a).unwrap();
    fs::set_permissions(&path_a, fs::Permissions::from_mode(0o600)).unwrap();
    db.execute(
        "UPDATE repl_checkpoints SET blob_id=?1 WHERE sid='ws-a'",
        [&blob_b],
    )
    .unwrap();
    assert!(matches!(
        store.load(&ga, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    db.execute(
        "UPDATE repl_checkpoints SET blob_id=?1 WHERE sid='ws-a'",
        [&blob_a],
    )
    .unwrap();
    // Sanity: restoring original A still loads cleanly.
    assert!(matches!(
        store.load(&ga, OFFER).await.unwrap(),
        Load::Clean(..)
    ));

    // 3) Zstd decompression bomb: replace A's sidecar with a highly-compressed stream
    // decompressing to 8 MiB (far past declared raw_bytes = 19) -> aborts immediately!
    let bomb_raw = vec![0u8; 8 << 20];
    let bomb_zst = zstd::bulk::compress(&bomb_raw, 3).unwrap();
    assert!(bomb_zst.len() < 4096, "bomb should compress tightly");
    fs::write(&path_a, &bomb_zst).unwrap();
    fs::set_permissions(&path_a, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(matches!(
        store.load(&ga, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));

    // 3b) Direct streaming bound check against MAX_BODY (70 MiB bomb > 64 MiB MAX_BODY)
    // aborts without OOM.
    let huge_id = sidecar::fresh_blob_id();
    let huge_path = sidecar::blob_path(&ckpt_dir, &huge_id).unwrap();
    fs::create_dir_all(huge_path.parent().unwrap()).unwrap();
    {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&huge_path)
            .unwrap();
        let mut enc = zstd::stream::write::Encoder::new(&mut f, 3).unwrap();
        let zeros = vec![0u8; 1 << 20];
        for _ in 0..70 {
            std::io::Write::write_all(&mut enc, &zeros).unwrap();
        }
        enc.finish().unwrap();
    }
    let err = sidecar::read_sidecar_bounded(&ckpt_dir, &huge_id, MAX_BODY as u64, None, MAX_BODY)
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);

    // 4) Skippable-frame compressed padding DoS & compressed_bytes tampering fail closed.
    let gc = scope(&store, "ws-c");
    let fc = first(&store, &gc).await;
    let Outcome::Clean(_) = store
        .finish(&gc, fc, image_bytes(1, b"workspace-c-payload".to_vec()))
        .await
        .unwrap()
    else {
        panic!("ws-c save failed");
    };
    let blob_c: String = db
        .query_row(
            "SELECT blob_id FROM repl_checkpoints WHERE sid='ws-c'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let path_c = sidecar::blob_path(&ckpt_dir, &blob_c).unwrap();
    let mut padded = fs::read(&path_c).unwrap();
    // Append a valid zstd skippable frame (magic 0x184D2A50 LE, 4 KiB payload).
    padded.extend_from_slice(&0x184D_2A50u32.to_le_bytes());
    padded.extend_from_slice(&4096u32.to_le_bytes());
    padded.extend_from_slice(&vec![0u8; 4096]);
    fs::write(&path_c, &padded).unwrap();
    fs::set_permissions(&path_c, fs::Permissions::from_mode(0o600)).unwrap();
    // Fails because on-disk compressed length != authenticated compressed_bytes.
    assert!(matches!(
        store.load(&gc, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    // Even if attacker edits SQLite `compressed_bytes` to match padded length, v3 HMAC rejects!
    db.execute(
        "UPDATE repl_checkpoints SET compressed_bytes=?1 WHERE sid='ws-c'",
        [padded.len() as i64],
    )
    .unwrap();
    assert!(matches!(
        store.load(&gc, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    // Direct bound check: compressed file larger than max_compressed_bytes(small_max) is rejected.
    let err_comp = sidecar::read_sidecar_bounded(&ckpt_dir, &blob_c, 19, None, 1024).unwrap_err();
    assert_eq!(err_comp.kind(), std::io::ErrorKind::InvalidData);
}

#[tokio::test]
async fn four_tier_eviction_protects_tier0_and_resumes_evicted_hibernated_cleanly() {
    let disk = Disk::new();
    // 1 MiB compressed checkpoint pool cap.
    let store = disk.open_with(PersistenceConfig {
        max_total_mb: 16,
        repl_snapshots_max_mb: 1,
        ..Default::default()
    });
    store.enable_janet().unwrap();
    let db = disk.db();

    // Channels: ch-open (unpinned), ch-pinned (pinned=1).
    db.execute_batch(
        "INSERT INTO channels(id,kind,pinned,members_json,created_at,updated_at) VALUES
         ('ch-open','room',0,json_array('active-s','hib-s','stop-s','new-s'),1,1),
         ('ch-pinned','room',1,json_array('pin-s'),1,1);
         INSERT INTO sessions(id,driver,cwd,channel_id,status,created_at,updated_at) VALUES
         ('active-s','demo','/workspace/demo','ch-open','running',1,1),
         ('pin-s','demo','/workspace/demo','ch-pinned','hibernated',1,1),
         ('hib-s','demo','/workspace/demo','ch-open','hibernated',1,1),
         ('stop-s','demo','/workspace/demo','ch-open','stopped',1,1),
         ('new-s','demo','/workspace/demo','ch-open','running',1,1);",
    )
    .unwrap();

    let owned_guard = |sid: &str, ch: &str| {
        store
            .janet_guard(
                Scope {
                    sid: sid.into(),
                    cwd: CWD.into(),
                    owner: Some(sid.into()),
                    partition: Partition::Channel(ch.into()),
                    lease: None,
                },
                Default::default(),
                None,
            )
            .unwrap()
    };

    // Each chunk is 260 KiB incompressible (~260 KiB compressed). 4 * 260 KiB > 1024 KiB cap!
    let save_chunk = |g: ScopeGuard, seed: u64, size: usize| {
        let store = &store;
        async move {
            let f = first(store, &g).await;
            store
                .finish(&g, f, image_bytes(1, incompressible(seed, size)))
                .await
                .unwrap()
        }
    };

    // Tier 0a: active running session (220 KiB)
    let g_active = owned_guard("active-s", "ch-open");
    assert!(matches!(
        save_chunk(g_active.clone(), 1, 220 * 1024).await,
        Outcome::Clean(_)
    ));
    // Tier 0b: pinned channel hibernated session (220 KiB)
    let g_pin = owned_guard("pin-s", "ch-pinned");
    assert!(matches!(
        save_chunk(g_pin.clone(), 2, 220 * 1024).await,
        Outcome::Clean(_)
    ));
    // Tier 1: unpinned hibernated session (200 KiB) — drop guard so it is cold/evictable.
    {
        let g_hib = owned_guard("hib-s", "ch-open");
        assert!(matches!(
            save_chunk(g_hib, 3, 200 * 1024).await,
            Outcome::Clean(_)
        ));
    }
    // Tier 2: unpinned stopped session (180 KiB) — drop guard so it is cold/evictable.
    {
        let g_stop = owned_guard("stop-s", "ch-open");
        assert!(matches!(
            save_chunk(g_stop, 4, 180 * 1024).await,
            Outcome::Clean(_)
        ));
    }
    // Tier 3: unowned standalone checkpoint (180 KiB) — drop guard & backdate past 5m grace.
    {
        let g_unowned = scope(&store, "unowned-s");
        assert!(matches!(
            save_chunk(g_unowned, 5, 180 * 1024).await,
            Outcome::Clean(_)
        ));
    }
    db.execute(
        "UPDATE repl_checkpoints SET last_used_at_ms = 1000 WHERE sid = 'unowned-s'",
        [],
    )
    .unwrap();
    // Total currently = 220 + 220 + 200 + 180 + 180 = 1000 KiB (<= 1024 KiB).

    // Commit a new 160 KiB active checkpoint -> needs ~136 KiB -> must evict Tier 3 ONLY!
    let g_new = owned_guard("new-s", "ch-open");
    let f1 = first(&store, &g_new).await;
    let Outcome::Clean(c_new) = store
        .finish(&g_new, f1, image_bytes(1, incompressible(6, 160 * 1024)))
        .await
        .unwrap()
    else {
        panic!("expected Tier 3 eviction to make room");
    };
    let phase_of = |sid: &str| -> Option<String> {
        db.query_row(
            "SELECT phase FROM repl_checkpoints WHERE sid=?1",
            [sid],
            |r| r.get(0),
        )
        .optional()
        .unwrap()
    };
    assert_eq!(phase_of("unowned-s"), None, "Tier 3 evicted first");
    assert_eq!(phase_of("stop-s").as_deref(), Some("clean"), "Tier 2 kept");
    assert_eq!(phase_of("hib-s").as_deref(), Some("clean"), "Tier 1 kept");
    assert_eq!(
        phase_of("active-s").as_deref(),
        Some("clean"),
        "Tier 0a kept"
    );
    assert_eq!(phase_of("pin-s").as_deref(), Some("clean"), "Tier 0b kept");

    // Grow `new-s` to 340 KiB -> needs >180 KiB -> must evict Tier 2 next, keeping Tier 1 & Tier 0!
    let f2 = store.begin(&g_new, &c_new, 2).await.unwrap();
    let Outcome::Clean(c_new) = store
        .finish(&g_new, f2, image_bytes(2, incompressible(7, 340 * 1024)))
        .await
        .unwrap()
    else {
        panic!("expected Tier 2 eviction to make room");
    };
    assert_eq!(phase_of("stop-s"), None, "Tier 2 evicted second");
    assert_eq!(
        phase_of("hib-s").as_deref(),
        Some("clean"),
        "Tier 1 still kept"
    );
    assert_eq!(
        phase_of("active-s").as_deref(),
        Some("clean"),
        "Tier 0a kept"
    );
    assert_eq!(phase_of("pin-s").as_deref(), Some("clean"), "Tier 0b kept");

    // Grow `new-s` to 540 KiB -> now 220 + 220 + 200 + 540 = 1180 > 1024 -> must evict Tier 1!
    let f3 = store.begin(&g_new, &c_new, 3).await.unwrap();
    let Outcome::Clean(c_new) = store
        .finish(&g_new, f3, image_bytes(3, incompressible(8, 540 * 1024)))
        .await
        .unwrap()
    else {
        panic!("expected Tier 1 eviction to make room");
    };
    assert_eq!(
        phase_of("hib-s").as_deref(),
        Some("evicted"),
        "Tier 1 marked phase='evicted'"
    );
    assert_eq!(
        phase_of("active-s").as_deref(),
        Some("clean"),
        "Tier 0a protected"
    );
    assert_eq!(
        phase_of("pin-s").as_deref(),
        Some("clean"),
        "Tier 0b protected"
    );

    // Resuming Tier-1 evicted hibernated workspace returns Load::Evicted cleanly (not corruption!),
    // AND preserves the `phase='evicted'` row across retries until `begin()` transitions it via CAS!
    let g_hib = owned_guard("hib-s", "ch-open");
    for _ in 0..2 {
        match store.load(&g_hib, OFFER).await.unwrap() {
            Load::Evicted { reason, .. } => {
                assert!(
                    reason.contains("checkpoint pruned"),
                    "unexpected evicted reason: {reason}"
                );
            }
            _ => panic!("expected Load::Evicted to persist until begin()"),
        }
        assert_eq!(phase_of("hib-s").as_deref(), Some("evicted"));
    }
    let Load::Evicted { cursor, .. } = store.load(&g_hib, OFFER).await.unwrap() else {
        panic!("expected Load::Evicted");
    };
    let f = store.begin(&g_hib, &cursor, 1).await.unwrap();
    assert_eq!(phase_of("hib-s").as_deref(), Some("flight"));
    assert!(matches!(
        store.finish(&g_hib, f, image(1, 32)).await.unwrap(),
        Outcome::Clean(_)
    ));
    drop(g_hib);

    // Forging phase='evicted' on an in-flight row without Seal fails closed to Lost(Invalid)!
    let f_active = store
        .begin(
            &g_active,
            &{
                let Load::Clean(c, _) = store.load(&g_active, OFFER).await.unwrap() else {
                    panic!()
                };
                c
            },
            2,
        )
        .await
        .unwrap();
    drop(f_active);
    db.execute(
        "UPDATE repl_checkpoints SET phase='evicted', attempt=0, evicted_reason='forged' WHERE sid='active-s'",
        [],
    )
    .unwrap();
    assert!(matches!(
        store.load(&g_active, OFFER).await.unwrap(),
        Load::Lost(Reason::Invalid)
    ));
    store.forget(&g_active).await.unwrap();
    let f_a_fresh = first(&store, &owned_guard("active-s", "ch-open")).await;
    assert!(matches!(
        store
            .finish(
                &owned_guard("active-s", "ch-open"),
                f_a_fresh,
                image_bytes(1, incompressible(11, 220 * 1024))
            )
            .await
            .unwrap(),
        Outcome::Clean(_)
    ));

    // When Tier 0 alone + new checkpoint exceeds 1 MiB cap, NEVER evict Tier 0 -> degrade to LiveOnly(GlobalQuota)!
    // Currently Tier 0 holds active-s (220 KiB) + pin-s (220 KiB) = 440 KiB; growing new-s to 700 KiB = 1140 > 1024 KiB.
    let f4 = store.begin(&g_new, &c_new, 4).await.unwrap();
    let Outcome::LiveOnly { quota, .. } = store
        .finish(&g_new, f4, image_bytes(4, incompressible(9, 700 * 1024)))
        .await
        .unwrap()
    else {
        panic!("expected LiveOnly(GlobalQuota) when Tier 0 alone fills cap");
    };
    assert!(quota.is_some());
    assert_eq!(
        phase_of("active-s").as_deref(),
        Some("clean"),
        "Tier 0a still intact"
    );
    assert_eq!(
        phase_of("pin-s").as_deref(),
        Some("clean"),
        "Tier 0b still intact"
    );
}

#[tokio::test]
async fn active_pool_lease_and_live_scope_are_tier0_protected_and_gc_uses_authenticated_eviction() {
    let disk = Disk::new();
    let store = disk.open_with(PersistenceConfig {
        max_total_mb: 16,
        repl_snapshots_max_mb: 1,
        hibernated_checkpoint_ttl_days: 7,
        ..Default::default()
    });
    store.enable_janet().unwrap();
    let db = disk.db();
    db.execute_batch(
        "INSERT INTO channels(id,kind,pinned,members_json,created_at,updated_at) VALUES
         ('ch-open','room',0,json_array('leased-hib','live-hib','cold-hib','writer'),1,1);
         INSERT INTO sessions(id,driver,cwd,channel_id,status,created_at,updated_at) VALUES
         ('leased-hib','demo','/workspace/demo','ch-open','hibernated',1,1),
         ('live-hib','demo','/workspace/demo','ch-open','hibernated',1,1),
         ('cold-hib','demo','/workspace/demo','ch-open','hibernated',1,1),
         ('writer','demo','/workspace/demo','ch-open','running',1,1);",
    )
    .unwrap();

    // 1) Give `leased-hib` an active leased pool slot.
    let mut slot: crate::pool::SlotRecord = serde_json::from_value(serde_json::json!({
        "id": "slot-1",
        "repo": "demo",
        "index": 1,
        "path": CWD,
        "version": 0,
        "state": {
            "kind": "leased",
            "owner": {"kind": "session", "session_id": "leased-hib"},
            "task": "demo",
            "base_ref": "main",
            "base_rev": "base",
            "leased_at_ms": 1
        },
        "overlay_manifest": {},
        "sccache": "off"
    }))
    .unwrap();
    store
        .pool_cas(&mut slot, Some("leased-hib".into()))
        .await
        .unwrap();

    let leased_guard = store
        .janet_guard(
            Scope {
                sid: "leased-hib".into(),
                cwd: CWD.into(),
                owner: Some("leased-hib".into()),
                partition: Partition::Channel("ch-open".into()),
                lease: Some(("slot-1".into(), slot.version.0)),
            },
            Default::default(),
            None,
        )
        .unwrap();
    let f = first(&store, &leased_guard).await;
    assert!(matches!(
        store
            .finish(
                &leased_guard,
                f,
                image_bytes(1, incompressible(101, 400 * 1024))
            )
            .await
            .unwrap(),
        Outcome::Clean(_)
    ));
    drop(leased_guard); // Even when detached, active pool lease keeps it Tier 0!

    // 2) Keep `live-hib` attached via a live ScopeGuard in Registry.
    let live_hib_guard = store
        .janet_guard(
            Scope {
                sid: "live-hib".into(),
                cwd: CWD.into(),
                owner: Some("live-hib".into()),
                partition: Partition::Channel("ch-open".into()),
                lease: None,
            },
            Default::default(),
            None,
        )
        .unwrap();
    let f = first(&store, &live_hib_guard).await;
    assert!(matches!(
        store
            .finish(
                &live_hib_guard,
                f,
                image_bytes(1, incompressible(102, 400 * 1024))
            )
            .await
            .unwrap(),
        Outcome::Clean(_)
    ));

    // 3) Save `cold-hib` and detach it so it is genuinely cold Tier 1.
    {
        let cold_guard = store
            .janet_guard(
                Scope {
                    sid: "cold-hib".into(),
                    cwd: CWD.into(),
                    owner: Some("cold-hib".into()),
                    partition: Partition::Channel("ch-open".into()),
                    lease: None,
                },
                Default::default(),
                None,
            )
            .unwrap();
        let f = first(&store, &cold_guard).await;
        assert!(matches!(
            store
                .finish(
                    &cold_guard,
                    f,
                    image_bytes(1, incompressible(103, 64 * 1024))
                )
                .await
                .unwrap(),
            Outcome::Clean(_)
        ));
    }

    // Backdate all three past 7d TTL.
    let old_10d = crate::now_ms().saturating_sub(10 * 24 * 60 * 60 * 1000) as i64;
    db.execute(
        "UPDATE repl_checkpoints SET last_used_at_ms = ?1",
        [old_10d],
    )
    .unwrap();

    // `storage_stats` must classify both leased-hib and live-hib as `active`, and cold-hib as `hibernated`.
    let stats = store.storage_stats().unwrap();
    assert_eq!(stats.repl_checkpoints.active_count, 2);
    assert_eq!(stats.repl_checkpoints.hibernated_count, 1);

    // Commit-time quota pressure (400 + 400 + 64 + 350 > 1024 KiB):
    // Neither `leased-hib` nor `live-hib` may be evicted, so `writer` degrades cleanly to LiveOnly!
    let writer_guard = store
        .janet_guard(
            Scope {
                sid: "writer".into(),
                cwd: CWD.into(),
                owner: Some("writer".into()),
                partition: Partition::Channel("ch-open".into()),
                lease: None,
            },
            Default::default(),
            None,
        )
        .unwrap();
    let fw = first(&store, &writer_guard).await;
    assert!(matches!(
        store
            .finish(
                &writer_guard,
                fw,
                image_bytes(1, incompressible(104, 350 * 1024))
            )
            .await
            .unwrap(),
        Outcome::LiveOnly { quota: Some(_), .. }
    ));

    // Close store and reopen WITHOUT calling `enable_janet()`, then run GC:
    // - `leased-hib` is STILL Tier-0 protected by its active `pool_slots` lease!
    // - `cold-hib` (detached, expired >7d) is evicted using lazily opened `Seal` with a valid non-zero tag!
    drop(live_hib_guard);
    drop(writer_guard);
    store.shutdown();

    let non_janet_store = disk.open_with(PersistenceConfig {
        max_total_mb: 16,
        repl_snapshots_max_mb: 1,
        hibernated_checkpoint_ttl_days: 7,
        ..Default::default()
    });
    let report = non_janet_store.run_gc(false).unwrap();
    assert_eq!(report.pruned_checkpoints, 2); // cold-hib + detached live-hib, NOT leased-hib!
    non_janet_store.shutdown();

    let phase_and_tag = |sid: &str| -> (String, Vec<u8>) {
        db.query_row(
            "SELECT phase, tag FROM repl_checkpoints WHERE sid=?1",
            [sid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    assert_eq!(phase_and_tag("leased-hib").0, "clean");
    let (cold_phase, cold_tag) = phase_and_tag("cold-hib");
    assert_eq!(cold_phase, "evicted");
    assert_ne!(
        cold_tag,
        vec![0u8; 32],
        "evicted tag must be authenticated, never all-zero"
    );

    // Reopen WITH `enable_janet()`: `cold-hib` loads cleanly as `Load::Evicted` (not Invalid)!
    let reopened = disk.open();
    reopened.enable_janet().unwrap();
    let cold_guard = reopened
        .janet_guard(
            Scope {
                sid: "cold-hib".into(),
                cwd: CWD.into(),
                owner: Some("cold-hib".into()),
                partition: Partition::Channel("ch-open".into()),
                lease: None,
            },
            Default::default(),
            None,
        )
        .unwrap();
    assert!(matches!(
        reopened.load(&cold_guard, OFFER).await.unwrap(),
        Load::Evicted { .. }
    ));
    reopened.shutdown();
}

#[tokio::test]
async fn unbounded_cap_with_multiple_malformed_rows_closes_budget_without_overflow() {
    let disk = Disk::new();
    // Both caps = 0 => effective_checkpoint_cap == u64::MAX.
    let store = disk.open_with(PersistenceConfig {
        max_total_mb: 0,
        repl_snapshots_max_mb: 0,
        ..Default::default()
    });
    store.enable_janet().unwrap();
    let db = disk.db();

    // Seed two rows and damage both so a naive `sum(cap as i64)` would cast to -1 or overflow i64.
    let b1 = scope(&store, "bad-1");
    saved(&store, &b1).await;
    let b2 = scope(&store, "bad-2");
    saved(&store, &b2).await;
    db.execute_batch(
        "UPDATE repl_checkpoints SET reservations = CAST(zeroblob(1048577) AS TEXT) WHERE sid IN ('bad-1','bad-2');",
    )
    .unwrap();

    let g = scope(&store, "good");
    let f = first(&store, &g).await;
    assert!(matches!(
        store.finish(&g, f, image(1, 32)).await.unwrap(),
        Outcome::LiveOnly { quota: Some(_), .. }
    ));
    store.shutdown();
}

#[tokio::test]
async fn language_keyed_checkpoints_isolate_janet_and_monty_scopes_on_same_key() {
    let disk = Disk::new();
    let store = disk.open();
    store.enable_checkpoints().unwrap();

    let make_scope = || Scope {
        sid: "shared-sid".into(),
        cwd: "/workspace/demo".into(),
        owner: None,
        partition: Partition::Unbound,
        lease: None,
    };
    let janet = store
        .checkpoint_guard("janet", make_scope(), Default::default(), None)
        .unwrap();
    let monty = store
        .checkpoint_guard("monty", make_scope(), Default::default(), None)
        .unwrap();
    assert!(!janet.same_epoch(&monty));

    let jf = first(&store, &janet).await;
    assert!(matches!(
        store.finish(&janet, jf, image(1, 24)).await.unwrap(),
        Outcome::Clean(_)
    ));
    // Monty row on the same (sid, cwd, home) starts Empty and commits independently.
    let mf = first(&store, &monty).await;
    assert!(matches!(
        store.finish(&monty, mf, image(1, 48)).await.unwrap(),
        Outcome::Clean(_)
    ));

    // Forgetting Monty leaves Janet's authenticated checkpoint intact.
    store.forget(&monty).await.unwrap();
    assert!(matches!(
        store.load(&janet, OFFER).await.unwrap(),
        Load::Clean(_, _)
    ));
    store.shutdown();
}
