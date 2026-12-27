//! Acknowledged pool operations on the store thread. Never batch these with lossy writes.
use super::{StateStore, StoreCmd};
use crate::pool::SlotRecord;
use cant_protocol::pool::{LeaseOwner, PoolError, SlotId, SlotVersion};
use rusqlite::{params, Connection, OptionalExtension};
use tokio::sync::oneshot;

pub(super) struct Command(Box<dyn FnOnce(&mut Connection) + Send>);

impl Command {
    pub(super) fn execute(self, conn: &mut Connection) {
        (self.0)(conn);
    }
}

fn unavailable(_: rusqlite::Error) -> PoolError {
    PoolError::PersistenceUnavailable
}

/// The store thread is the connection's sole owner. Change synchronous outside
/// the transaction and restore it even after a failed CAS or constraint error.
fn durable<T>(
    conn: &mut Connection,
    op: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T, PoolError>,
) -> Result<T, PoolError> {
    let previous: i64 = conn
        .pragma_query_value(None, "synchronous", |r| r.get(0))
        .map_err(unavailable)?;
    let local_db = "local";
    let local_previous: Option<i64> = conn
        .pragma_query_value(Some(local_db), "synchronous", |r| r.get(0))
        .ok();
    conn.pragma_update(None, "synchronous", "FULL")
        .map_err(unavailable)?;
    if local_previous.is_some() {
        conn.pragma_update(Some(local_db), "synchronous", "FULL")
            .map_err(unavailable)?;
    }
    let result = (|| {
        let tx = conn.transaction().map_err(unavailable)?;
        let value = op(&tx)?;
        tx.commit().map_err(unavailable)?;
        Ok(value)
    })();
    conn.pragma_update(None, "synchronous", previous)
        .map_err(unavailable)?;
    if let Some(prev) = local_previous {
        conn.pragma_update(Some(local_db), "synchronous", prev)
            .map_err(unavailable)?;
    }
    result
}

/// Run inside the mount edit transaction. The actor snapshot can lag a
/// reservation, and slots survive even when the pool is disabled on restart.
pub(super) fn check_detach(
    conn: &Connection,
    channel: &str,
    detached: &[String],
) -> Result<(), String> {
    let mut stmt = conn
        .prepare(
            "SELECT s.record_json, m.value FROM local.pool_slots s
             LEFT JOIN main.meta m ON m.key='pool_source:' || s.repo_key",
        )
        .map_err(|e| e.to_string())?;
    let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let source: Option<String> = row.get(1).map_err(|e| e.to_string())?;
        // Without a source mapping (e.g. a disabled legacy pool), fail closed for this room.
        if source.is_some_and(|path| !detached.contains(&path)) {
            continue;
        }
        let json: String = row.get(0).map_err(|e| e.to_string())?;
        let slot: SlotRecord = serde_json::from_str(&json)
            .map_err(|e| format!("Cannot verify pooled workspace: {e}"))?;
        if matches!(slot.state.owner(), Some(LeaseOwner::Session { channel_id: Some(id), .. }) if id == channel)
            || slot
                .pending
                .as_ref()
                .and_then(|i| i.acquiring_channel.as_deref())
                == Some(channel)
        {
            return Err(
                "Cannot detach a workspace with active or unreconciled pooled slots in this room."
                    .into(),
            );
        }
    }
    Ok(())
}

enum BindingChange {
    RequireMount(String),
    Bind(String),
    Rebind(String),
    Retract(String),
}

impl StateStore {
    async fn pool<T: Send + 'static>(
        &self,
        op: impl FnOnce(&mut Connection) -> Result<T, PoolError> + Send + 'static,
    ) -> Result<T, PoolError> {
        if !self.is_persistent() {
            return Err(PoolError::PersistenceUnavailable);
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(StoreCmd::Pool(Command(Box::new(move |conn| {
                let _ = tx.send(op(conn));
            }))))
            .map_err(|_| PoolError::PersistenceUnavailable)?;
        rx.await.map_err(|_| PoolError::PersistenceUnavailable)?
    }

    // Repository keys identify VCS stores, not source paths. Remember the
    // configured roots even if a later daemon starts with the pool disabled.
    pub(crate) async fn pool_sources(
        &self,
        sources: Vec<(String, String)>,
    ) -> Result<(), PoolError> {
        self.pool(move |conn| {
            durable(conn, |tx| {
                for (id, path) in sources {
                    tx.execute(
                        "INSERT OR REPLACE INTO meta(key,value) VALUES ('pool_source:' || ?1, ?2)",
                        params![id, path],
                    )
                    .map_err(unavailable)?;
                }
                Ok(())
            })
        })
        .await
    }

    pub(crate) async fn pool_load(
        &self,
        root_identity: crate::pool::RootIdentity,
        fresh: bool,
    ) -> Result<Vec<SlotRecord>, PoolError> {
        self.pool(move |conn| {
            durable(conn, |tx| {
                let known: Option<String> = tx
                    .query_row("SELECT value FROM meta WHERE key='pool_root'", [], |r| {
                        r.get(0)
                    })
                    .optional()
                    .map_err(unavailable)?;
                match known {
                    Some(id) if !fresh => match root_identity.match_stored(&id) {
                        Some(crate::pool::RootMatch::Current) => (),
                        Some(crate::pool::RootMatch::LegacyNeedsUpgrade) => {
                            tx.execute(
                                "UPDATE meta SET value=?1 WHERE key='pool_root'",
                                [root_identity.encode()],
                            )
                            .map_err(unavailable)?;
                        }
                        None => return Err(PoolError::RecoveryRequired),
                    },
                    None if fresh => {
                        tx.execute(
                            "INSERT INTO meta(key,value) VALUES ('pool_root', ?1)",
                            [root_identity.encode()],
                        )
                        .map_err(unavailable)?;
                    }
                    _ => return Err(PoolError::RecoveryRequired),
                }
                let mut slots = Vec::new();
                let mut stmt = tx
                    .prepare(
                        "SELECT slot_id, repo_key, slot_no, version, record_json
                 FROM local.pool_slots ORDER BY repo_key, slot_no",
                    )
                    .map_err(unavailable)?;
                let mut rows = stmt.query([]).map_err(unavailable)?;
                while let Some(row) = rows.next().map_err(unavailable)? {
                    let json: String = row.get(4).map_err(unavailable)?;
                    let slot: SlotRecord =
                        serde_json::from_str(&json).map_err(|_| PoolError::RecoveryRequired)?;
                    if fresh
                        || slot.id.0 != row.get::<_, String>(0).map_err(unavailable)?
                        || slot.repo.0 != row.get::<_, String>(1).map_err(unavailable)?
                        || slot.index != row.get::<_, u32>(2).map_err(unavailable)?
                        || slot.version.0 != row.get::<_, u64>(3).map_err(unavailable)?
                    {
                        return Err(PoolError::RecoveryRequired);
                    }
                    slots.push(slot);
                }
                Ok(slots)
            })
        })
        .await
    }

    pub(crate) async fn pool_reserve(&self, slot: &mut SlotRecord) -> Result<(), PoolError> {
        let channel = slot
            .pending
            .as_ref()
            .and_then(|i| i.acquiring_channel.clone());
        self.pool_update(slot, channel.map(BindingChange::RequireMount))
            .await
    }

    /// Version zero denotes an unallocated slot. A session binding becomes visible
    /// in the very same commit as its grant; a failed binding rolls back both.
    pub(crate) async fn pool_cas(
        &self,
        slot: &mut SlotRecord,
        bind: Option<String>,
    ) -> Result<(), PoolError> {
        self.pool_update(slot, bind.map(BindingChange::Bind)).await
    }

    /// Re-lease a session's own bound slot, proving existing provenance for the
    /// exact slot and advancing the bound generation atomically.
    pub(crate) async fn pool_rebind(
        &self,
        slot: &mut SlotRecord,
        session: String,
    ) -> Result<(), PoolError> {
        self.pool_update(slot, Some(BindingChange::Rebind(session)))
            .await
    }

    /// A delivery failed after commit. Retract only this grant's binding, never
    /// the provenance of a session that actually received its credential.
    pub(crate) async fn pool_retract(
        &self,
        slot: &mut SlotRecord,
        session: Option<String>,
    ) -> Result<(), PoolError> {
        self.pool_update(slot, session.map(BindingChange::Retract))
            .await
    }

    async fn pool_update(
        &self,
        slot: &mut SlotRecord,
        binding: Option<BindingChange>,
    ) -> Result<(), PoolError> {
        let registry = self.janet.clone();
        let objects = self.objects();
        let old = slot.version;
        let mut next = slot.clone();
        next.version = SlotVersion(old.0.checked_add(1).ok_or(PoolError::RecoveryRequired)?);
        *slot = self.pool(move |conn| {
            let json = serde_json::to_string(&next).map_err(|_| PoolError::Unsafe)?;
            if json.len() > 1024 * 1024 { return Err(PoolError::Unsafe); }
            let (saved, revoked_blobs) = durable(conn, |tx| {
                let changed = if old.0 == 0 {
                    tx.execute(
                        "INSERT INTO local.pool_slots(slot_id,repo_key,slot_no,version,record_json)
                         VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
                        params![next.id.0, next.repo.0, next.index, next.version.0, json])
                } else {
                    tx.execute(
                        "UPDATE local.pool_slots SET version=?1, record_json=?2
                         WHERE slot_id=?3 AND version=?4 AND repo_key=?5 AND slot_no=?6",
                        params![next.version.0, json, next.id.0, old.0, next.repo.0, next.index])
                }.map_err(unavailable)?;
                if changed != 1 { return Err(PoolError::Changed); }
                // No workspace state may cross a lease/version transition, even on a
                // host with the opt-in feature disabled. Historical bindings remain.
                let revoked_blobs = super::revoke_workspaces(tx, "slot=?1", params![next.id.0])
                    .map_err(|_| PoolError::PersistenceUnavailable)?;
                match binding {
                    // Fence a detach that won the race during VCS preflight.
                    Some(BindingChange::RequireMount(channel)) => {
                        let mounted: bool = tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM channels c, json_each(c.workspaces_json) ws
                             JOIN meta m ON m.key='pool_source:' || ?2
                             WHERE c.id=?1 AND c.closed=0 AND c.archived_at IS NULL
                               AND json_extract(ws.value, '$.path')=m.value)",
                            params![channel, next.repo.0], |row| row.get(0),
                        ).map_err(unavailable)?;
                        if !mounted { return Err(PoolError::Changed); }
                    }
                    Some(BindingChange::Bind(sid)) => {
                        let bound = tx.execute(
                            "INSERT INTO local.pool_bindings(session_id,slot_id,generation)
                             VALUES (?1,?2,?3) ON CONFLICT DO NOTHING",
                            params![sid, next.id.0, next.version.0]).map_err(unavailable)?;
                        if bound != 1 { return Err(PoolError::StaleLease); }
                    }
                    Some(BindingChange::Rebind(sid)) => {
                        let updated = tx.execute(
                            "UPDATE local.pool_bindings SET generation=?3
                             WHERE session_id=?1 AND slot_id=?2",
                            params![sid, next.id.0, next.version.0]).map_err(unavailable)?;
                        if updated != 1 { return Err(PoolError::StaleLease); }
                    }
                    Some(BindingChange::Retract(sid)) => {
                        let removed = tx.execute(
                            "DELETE FROM local.pool_bindings WHERE session_id=?1 AND slot_id=?2 AND generation=?3",
                            params![sid, next.id.0, old.0]).map_err(unavailable)?;
                        if removed != 1 { return Err(PoolError::Changed); }
                    }
                    None => (),
                }
                Ok((next, revoked_blobs))
            })?;
            super::checkpoints::sidecar::delete_sidecars_from(objects.as_deref(), &revoked_blobs);
            registry.revoke_slot(&saved.id.0);
            Ok(saved)
        }).await?;
        Ok(())
    }

    // Bindings are immutable for a published session. Load provenance even
    // with a disabled/moved pool so wake can never fall back to a mount.
    pub(crate) async fn pool_provenance(
        &self,
    ) -> Result<
        (
            std::collections::HashMap<String, (SlotId, SlotVersion)>,
            Vec<std::path::PathBuf>,
        ),
        PoolError,
    > {
        self.pool(|conn| {
            // Boot only, before admission: expired sessions, failed spawns and
            // removed rows no longer need provenance. Never delete slot history.
            conn.execute("DELETE FROM local.pool_bindings WHERE NOT EXISTS (SELECT 1 FROM main.sessions WHERE id=local.pool_bindings.session_id)",[]).map_err(unavailable)?;
            let bindings = conn
                .prepare("SELECT session_id,slot_id,generation FROM local.pool_bindings")
                .map_err(unavailable)?
                .query_map([], |r| {
                    Ok((r.get(0)?, (SlotId(r.get(1)?), SlotVersion(r.get(2)?))))
                })
                .map_err(unavailable)?
                .collect::<rusqlite::Result<_>>()
                .map_err(unavailable)?;
            let paths = conn
                .prepare("SELECT json_extract(record_json, '$.path') FROM local.pool_slots")
                .map_err(unavailable)?
                .query_map([], |r| r.get::<_, String>(0).map(Into::into))
                .map_err(unavailable)?
                .collect::<rusqlite::Result<_>>()
                .map_err(unavailable)?;
            Ok((bindings, paths))
        })
        .await
    }

    pub async fn pool_binding(
        &self,
        session_id: String,
    ) -> Result<Option<(SlotId, SlotVersion)>, PoolError> {
        self.pool(move |conn| {
            conn.query_row(
                "SELECT slot_id,generation FROM local.pool_bindings WHERE session_id=?1",
                [session_id],
                |r| Ok((SlotId(r.get(0)?), SlotVersion(r.get(1)?))),
            )
            .optional()
            .map_err(unavailable)
        })
        .await
    }

    pub(crate) async fn pool_delete_slot(&self, slot_id: SlotId) -> Result<(), PoolError> {
        self.pool(move |conn| {
            durable(conn, |tx| {
                tx.execute(
                    "DELETE FROM local.pool_bindings WHERE slot_id = ?1",
                    [&slot_id.0],
                )
                .map_err(unavailable)?;
                tx.execute(
                    "DELETE FROM local.pool_slots WHERE slot_id = ?1",
                    [&slot_id.0],
                )
                .map_err(unavailable)?;
                Ok(())
            })
        })
        .await
    }

    pub(crate) async fn pool_delete_repo(&self, repo_id: String) -> Result<(), PoolError> {
        self.pool(move |conn| {
            durable(conn, |tx| {
                tx.execute(
                    "DELETE FROM local.pool_bindings
                     WHERE slot_id IN (SELECT slot_id FROM local.pool_slots WHERE repo_key = ?1)",
                    [&repo_id],
                )
                .map_err(unavailable)?;
                tx.execute(
                    "DELETE FROM local.pool_slots WHERE repo_key = ?1",
                    [&repo_id],
                )
                .map_err(unavailable)?;
                tx.execute(
                    "DELETE FROM meta WHERE key = 'pool_source:' || ?1",
                    [&repo_id],
                )
                .map_err(unavailable)?;
                Ok(())
            })
        })
        .await
    }

    pub(crate) async fn pool_source_lookup(
        &self,
        repo_id: String,
    ) -> Result<Option<String>, PoolError> {
        self.pool(move |conn| {
            conn.query_row(
                "SELECT value FROM meta WHERE key = 'pool_source:' || ?1",
                [repo_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(unavailable)
        })
        .await
    }

    pub(crate) async fn pool_load_repo(
        &self,
        repo_id: String,
    ) -> Result<Vec<SlotRecord>, PoolError> {
        self.pool(move |conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT slot_id, repo_key, slot_no, version, record_json
                     FROM local.pool_slots WHERE repo_key = ?1 ORDER BY slot_no",
                )
                .map_err(unavailable)?;
            let mut rows = stmt.query([&repo_id]).map_err(unavailable)?;
            let mut slots = Vec::new();
            while let Some(row) = rows.next().map_err(unavailable)? {
                let json: String = row.get(4).map_err(unavailable)?;
                let slot: SlotRecord =
                    serde_json::from_str(&json).map_err(|_| PoolError::RecoveryRequired)?;
                if slot.id.0 != row.get::<_, String>(0).map_err(unavailable)?
                    || slot.repo.0 != row.get::<_, String>(1).map_err(unavailable)?
                    || slot.index != row.get::<_, u32>(2).map_err(unavailable)?
                    || slot.version.0 != row.get::<_, u64>(3).map_err(unavailable)?
                {
                    return Err(PoolError::RecoveryRequired);
                }
                slots.push(slot);
            }
            Ok(slots)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_writes_sync_wal_before_ack_and_restore_normal_even_on_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open(dir.path().join("test.db")).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
        let level = |c: &Connection| {
            c.pragma_query_value(None, "synchronous", |r| r.get::<_, u32>(0))
                .unwrap()
        };
        for result in [Ok(()), Err(PoolError::Changed)] {
            assert_eq!(
                durable(&mut conn, |tx| {
                    assert_eq!(level(tx), 2);
                    tx.execute_batch(
                        "CREATE TABLE IF NOT EXISTS demo(i); INSERT INTO demo VALUES(1)",
                    )
                    .unwrap();
                    result
                }),
                result
            );
            assert_eq!(level(&conn), 1);
        }
        assert_eq!(
            conn.query_row("SELECT count(*) FROM demo", [], |r| r.get::<_, u32>(0))
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn pool_load_migrates_legacy_pool_root_and_rejects_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = StateStore::open(&crate::config::PersistenceConfig {
            data_dir: Some(dir.path().to_path_buf()),
            ..Default::default()
        })
        .unwrap();
        let nonce = "11111111-2222-3333-4444-555555555555";
        let path = "/workspace/demo/workspaces";
        let ino = 424242;
        let legacy = format!("{nonce}:12:{ino}:{path}");
        let expected = format!("{nonce}:{ino}:{path}");

        // Seed legacy 4-part pool_root row directly in SQLite.
        let db_path = dir.path().join("cant.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute(
                "INSERT INTO meta(key,value) VALUES ('pool_root', ?1)",
                [&legacy],
            )
            .unwrap();
        }

        let current = crate::pool::RootIdentity::for_test(nonce, ino, path);
        assert!(store
            .pool_load(current.clone(), false)
            .await
            .unwrap()
            .is_empty());

        // Legacy row must be atomically upgraded to the 3-part format.
        let stored: String = Connection::open(&db_path)
            .unwrap()
            .query_row("SELECT value FROM meta WHERE key='pool_root'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(stored, expected);

        // Subsequent loads with the upgraded format succeed.
        assert!(store.pool_load(current, false).await.unwrap().is_empty());

        // Real changes to uuid, ino, or path still fail with RecoveryRequired.
        for bad in [
            crate::pool::RootIdentity::for_test("99999999-2222-3333-4444-555555555555", ino, path),
            crate::pool::RootIdentity::for_test(nonce, ino + 1, path),
            crate::pool::RootIdentity::for_test(nonce, ino, "/workspace/other/workspaces"),
        ] {
            assert!(matches!(
                store.pool_load(bad, false).await,
                Err(PoolError::RecoveryRequired)
            ));
        }
    }
}
