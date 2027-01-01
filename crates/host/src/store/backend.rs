//! Mixed-host preferences live outside ChannelRow: routine upserts must not write them.
use super::{require_one, revoke_all, StateStore, StoreCmd, StoreOp};
use cant_protocol::daemon::{Backend, BackendChange};
use rusqlite::{params, Connection};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BackendPolicy {
    pub default: Backend,
    pub overrides: BTreeMap<String, Backend>,
}

impl StateStore {
    pub(crate) fn backend_policy(&self) -> Result<BackendPolicy, String> {
        self.ask(StoreCmd::LoadBackendPolicy)
    }

    pub(crate) fn set_backend(
        &self,
        channel_id: Option<&str>,
        change: BackendChange,
    ) -> Result<(), String> {
        self.commit(match change {
            BackendChange::Default { guest } => StoreOp::SetDefaultBackend(guest),
            BackendChange::Channel { guest } => StoreOp::SetChannelBackend {
                channel_id: channel_id
                    .ok_or("Backend override requires a room ID")?
                    .into(),
                guest,
            },
        })
    }
}

fn db_error(e: rusqlite::Error) -> String {
    format!("Backend policy: {e}")
}

pub(super) fn load(conn: &Connection) -> Result<BackendPolicy, String> {
    let mut stmt = conn
        .prepare(
            "SELECT p.channel_id, p.guest, c.kind IS 'room' FROM backend_policy p
             LEFT JOIN channels c ON c.id = p.channel_id",
        )
        .map_err(db_error)?;
    let mut rows = stmt.query([]).map_err(db_error)?;
    let mut default = None;
    let mut overrides = BTreeMap::new();
    while let Some(row) = rows.next().map_err(db_error)? {
        let guest = match row.get::<_, String>(1).map_err(db_error)?.as_str() {
            "janet" => Backend::Janet,
            "psychoscript" => Backend::PsychoScript,
            "monty" => Backend::Monty,
            "lua" => Backend::Lua,
            "native" => Backend::Native,
            _ => return Err("Unknown guest in backend policy".into()),
        };
        if let Some(id) = row.get::<_, Option<String>>(0).map_err(db_error)? {
            if !row.get::<_, bool>(2).map_err(db_error)? {
                return Err("Backend override must belong to a room".into());
            }
            overrides.insert(id, guest);
        } else {
            default = Some(guest);
        }
    }
    Ok(BackendPolicy {
        default: default.ok_or("Missing default backend")?,
        overrides,
    })
}

pub(super) fn set_default(conn: &Connection, guest: Backend) -> Result<(), String> {
    let n = conn
        .execute(
            "UPDATE backend_policy SET guest = ?1 WHERE channel_id IS NULL",
            [guest.as_str()],
        )
        .map_err(db_error)?;
    require_one(n, "set default backend")
}

pub(super) fn set_channel(
    conn: &Connection,
    id: &str,
    guest: Option<Backend>,
) -> Result<(), String> {
    let open: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM channels WHERE id = ?1 AND kind = 'room'
                       AND closed = 0 AND archived_at IS NULL)",
            [id],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if !open {
        return Err("Backend override requires the exact ID of an open room".into());
    }
    let Some(guest) = guest else {
        return revoke_all(conn, "backend_policy WHERE channel_id = ?1", params![id]);
    };
    let n = conn
        .execute(
            "INSERT INTO backend_policy(channel_id, guest) VALUES (?1, ?2)
             ON CONFLICT(channel_id) DO UPDATE SET guest = excluded.guest",
            params![id, guest.as_str()],
        )
        .map_err(db_error)?;
    require_one(n, "set room backend")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PersistenceConfig;
    use crate::store::schema::open_in_memory;
    use Backend::{Janet, PsychoScript};
    use BackendChange::Channel;

    #[test]
    fn v29_migrates_and_retains_policy_across_channel_updates_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..PersistenceConfig::default()
        };
        let path = dir.path().join("cant.db");
        let open = || {
            let (store, notice) = StateStore::open(&cfg).unwrap();
            assert!(notice.is_none());
            store
        };
        drop(open());
        Connection::open(&path).unwrap().execute_batch(
            "DROP TABLE backend_policy; PRAGMA user_version = 28;
             INSERT INTO channels(id,kind,name,created_at,updated_at) VALUES ('ch-1','room','demo',1,1);",
        ).unwrap();
        let store = open();
        assert_eq!(store.backend_policy().unwrap().default, Janet);
        let id = Some("ch-1");
        let pin = Channel { guest: Some(Janet) };
        assert!(store.set_backend(None, pin).is_err());
        assert!(store.set_backend(Some("demo"), pin).is_err());
        store.set_backend(id, pin).unwrap();
        let change = BackendChange::Default {
            guest: PsychoScript,
        };
        store.set_backend(id, change).unwrap();
        let mut row = store.load_comms_snapshot().unwrap().channels.remove(0).row;
        row.name = Some("renamed".into());
        store.commit(StoreOp::UpsertChannel(row)).unwrap();
        drop(store);

        // Replaying the migration must not overwrite the operator's default.
        Connection::open(&path)
            .unwrap()
            .pragma_update(None, "user_version", 28u32)
            .unwrap();
        let store = open();
        let policy = store.backend_policy().unwrap();
        assert_eq!(policy.default, PsychoScript);
        assert_eq!(policy.overrides["ch-1"], Janet);
        store.set_backend(id, Channel { guest: None }).unwrap();
        assert!(store.backend_policy().unwrap().overrides.is_empty());
        store.set_backend(id, pin).unwrap();
        store.delete_channel("ch-1").unwrap();
        assert!(store.backend_policy().unwrap().overrides.is_empty());
    }

    #[test]
    fn only_open_rooms_can_set_or_clear_and_invalid_policy_never_falls_back() {
        let db = open_in_memory().unwrap();
        db.execute_batch(
            "INSERT INTO channels(id,kind,closed,archived_at,created_at,updated_at) VALUES
             ('dm','direct',0,NULL,1,1), ('closed','room',1,NULL,1,1), ('archived','room',0,2,1,1);
             INSERT INTO backend_policy VALUES ('archived','psychoscript');",
        )
        .unwrap();
        for id in ["dm", "closed", "archived", "missing"] {
            assert!(set_channel(&db, id, Some(Janet)).is_err());
            assert!(set_channel(&db, id, None).is_err());
        }
        assert_eq!(load(&db).unwrap().overrides["archived"], PsychoScript);
        db.execute(
            "UPDATE backend_policy SET guest='unknown' WHERE channel_id='archived'",
            [],
        )
        .unwrap();
        assert!(load(&db).is_err());
        db.execute("DELETE FROM backend_policy", []).unwrap();
        assert!(load(&db).is_err());
        assert!(set_default(&db, Janet).is_err());
    }
}
