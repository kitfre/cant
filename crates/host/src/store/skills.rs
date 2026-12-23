//! Explicitly installed skills and non-destructive overrides are independent of
//! workbench snapshots. Only the requested scopes are read; no skill bodies enter
//! channel or session summaries.
use super::{mpsc, Connection, Sender, StateStore, StoreCmd};
use crate::sessions::skills::{MAX_BYTES, MAX_SKILLS};
use cant_protocol::daemon::SkillScope;
use rusqlite::{params, OptionalExtension};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

type Documents = (Vec<String>, Vec<String>);
#[cfg(test)]
pub(crate) type SkillOverrides = (BTreeMap<String, bool>, BTreeMap<String, bool>);
#[cfg(not(test))]
type SkillOverrides = (BTreeMap<String, bool>, BTreeMap<String, bool>);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct SkillScopeSnapshot {
    pub room_docs: Vec<String>,
    pub workspace_docs: Vec<String>,
    pub room_overrides: BTreeMap<String, bool>,
    pub workspace_overrides: BTreeMap<String, bool>,
}

type Reply<T> = Sender<Result<T, String>>;

pub(super) enum Command {
    Add(SkillScope, String, String, Reply<()>),
    Remove(SkillScope, String, Reply<()>),
    Read(SkillScope, String, Reply<Option<String>>),
    #[cfg(test)]
    Load(Option<String>, Option<String>, Reply<Documents>),
    SetEnabled(SkillScope, String, Option<bool>, Reply<()>),
    #[cfg(test)]
    LoadOverrides(Option<String>, Option<String>, Reply<SkillOverrides>),
    Snapshot(Option<String>, Option<String>, Reply<SkillScopeSnapshot>),
}

impl StateStore {
    fn skill_command<T>(&self, build: impl FnOnce(Reply<T>) -> Command) -> Result<T, String> {
        let (reply, rx) = mpsc::channel();
        self.tx
            .send(StoreCmd::Skills(build(reply)))
            .map_err(|_| "Store unavailable")?;
        rx.recv().map_err(|_| "Skill result unavailable")?
    }

    pub(crate) fn add_skill(
        &self,
        scope: SkillScope,
        name: String,
        markdown: String,
    ) -> Result<(), String> {
        self.skill_command(|reply| Command::Add(scope, name, markdown, reply))
    }

    pub(crate) fn remove_skill(&self, scope: SkillScope, name: String) -> Result<(), String> {
        self.skill_command(|reply| Command::Remove(scope, name, reply))
    }

    pub(crate) fn read_skill(
        &self,
        scope: SkillScope,
        name: String,
    ) -> Result<Option<String>, String> {
        self.skill_command(|reply| Command::Read(scope, name, reply))
    }

    #[cfg(test)]
    pub(crate) fn scoped_skills(
        &self,
        room: Option<&str>,
        workspace: Option<&str>,
    ) -> Result<Documents, String> {
        if room.is_none() && workspace.is_none() {
            return Ok(Documents::default());
        }
        self.skill_command(|reply| {
            Command::Load(room.map(str::to_owned), workspace.map(str::to_owned), reply)
        })
    }

    pub(crate) fn set_skill_enabled(
        &self,
        scope: SkillScope,
        name: String,
        enabled: Option<bool>,
    ) -> Result<(), String> {
        self.skill_command(|reply| Command::SetEnabled(scope, name, enabled, reply))
    }

    #[cfg(test)]
    pub(crate) fn load_skill_overrides(
        &self,
        room: Option<&str>,
        workspace: Option<&str>,
    ) -> Result<SkillOverrides, String> {
        if room.is_none() && workspace.is_none() {
            return Ok(SkillOverrides::default());
        }
        self.skill_command(|reply| {
            Command::LoadOverrides(room.map(str::to_owned), workspace.map(str::to_owned), reply)
        })
    }

    /// Atomically load both scoped skill documents and overrides in one serialized transaction.
    pub(crate) fn skill_scope_snapshot(
        &self,
        room: Option<&str>,
        workspace: Option<&str>,
    ) -> Result<SkillScopeSnapshot, String> {
        if room.is_none() && workspace.is_none() {
            return Ok(SkillScopeSnapshot::default());
        }
        self.skill_command(|reply| {
            Command::Snapshot(room.map(str::to_owned), workspace.map(str::to_owned), reply)
        })
    }
}

impl Command {
    pub(super) fn execute(self, conn: &mut Connection) {
        match self {
            Self::Add(scope, name, markdown, reply) => {
                let _ = reply.send(add(conn, scope, &name, &markdown));
            }
            Self::Remove(scope, name, reply) => {
                let _ = reply.send(remove(conn, scope, &name));
            }
            Self::Read(scope, name, reply) => {
                let _ = reply.send(read(conn, scope, &name));
            }
            #[cfg(test)]
            Self::Load(room, workspace, reply) => {
                let result = load(conn, room, workspace).map_err(|e| format!("load skills: {e}"));
                let _ = reply.send(result);
            }
            Self::SetEnabled(scope, name, enabled, reply) => {
                let _ = reply.send(set_enabled(conn, scope, &name, enabled));
            }
            #[cfg(test)]
            Self::LoadOverrides(room, workspace, reply) => {
                let result = load_overrides(conn, room, workspace)
                    .map_err(|e| format!("load skill overrides: {e}"));
                let _ = reply.send(result);
            }
            Self::Snapshot(room, workspace, reply) => {
                let result = load_snapshot(conn, room, workspace)
                    .map_err(|e| format!("load skill snapshot: {e}"));
                let _ = reply.send(result);
            }
        }
    }
}

fn keys(scope: SkillScope) -> (Option<String>, Option<String>) {
    match scope {
        SkillScope::Room(id) => (Some(id), None),
        SkillScope::Workspace(path) => (None, Some(path)),
    }
}

fn add(conn: &mut Connection, scope: SkillScope, name: &str, markdown: &str) -> Result<(), String> {
    let (room, workspace) = keys(scope);
    let tx = conn
        .transaction()
        .map_err(|e| format!("begin skill add: {e}"))?;
    // At most one row matches the name. NULL means absent, not a collision.
    let (count, bytes, identical): (usize, usize, Option<bool>) = tx
        .query_row(
            "SELECT count(*), coalesce(sum(octet_length(markdown)), 0),
                    max(markdown = ?4) FILTER (WHERE name = ?3)
             FROM scoped_skills WHERE channel_id = ?1 OR workspace = ?2",
            params![room, workspace, name, markdown],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|e| format!("check skill scope: {e}"))?;
    match identical {
        Some(true) => return Ok(()),
        Some(false) => return Err(format!("Skill '{name}' already exists; remove it first")),
        None => {}
    }
    if count >= MAX_SKILLS || bytes + markdown.len() > MAX_BYTES {
        return Err(format!(
            "Skill scope exceeds {MAX_SKILLS} skills or {MAX_BYTES} bytes"
        ));
    }
    tx.execute(
        "INSERT INTO scoped_skills(channel_id, workspace, name, markdown) VALUES (?1, ?2, ?3, ?4)",
        params![room, workspace, name, markdown],
    )
    .map_err(|e| format!("add skill: {e}"))?;
    tx.commit().map_err(|e| format!("commit skill add: {e}"))
}

fn remove(conn: &Connection, scope: SkillScope, name: &str) -> Result<(), String> {
    let (room, workspace) = keys(scope);
    let deleted = conn
        .execute(
            "DELETE FROM scoped_skills WHERE (channel_id = ?1 OR workspace = ?2) AND name = ?3",
            params![room, workspace, name],
        )
        .map_err(|e| format!("remove skill: {e}"))?;
    if deleted == 0 {
        return Err(format!("Skill '{name}' not found in this scope"));
    }
    Ok(())
}

fn read(conn: &Connection, scope: SkillScope, name: &str) -> Result<Option<String>, String> {
    let (room, workspace) = keys(scope);
    let row: Option<(usize, Option<String>)> = conn
        .query_row(
            "SELECT octet_length(markdown),
                    CASE WHEN octet_length(markdown) <= ?4 THEN markdown END
             FROM scoped_skills
             WHERE (channel_id = ?1 OR workspace = ?2) AND name = ?3",
            params![room, workspace, name, MAX_BYTES],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|e| format!("read skill: {e}"))?;
    match row {
        None => Ok(None),
        Some((len, None)) if len > MAX_BYTES => Err(format!(
            "Skill '{name}' exceeds maximum size of {MAX_BYTES} bytes"
        )),
        Some((_, Some(markdown))) => {
            if markdown.len() > MAX_BYTES {
                return Err(format!(
                    "Skill '{name}' exceeds maximum size of {MAX_BYTES} bytes"
                ));
            }
            Ok(Some(markdown))
        }
        Some((_, None)) => Err(format!("read skill '{name}': unexpected NULL markdown")),
    }
}

fn load(
    conn: &Connection,
    room: Option<String>,
    workspace: Option<String>,
) -> rusqlite::Result<Documents> {
    let mut stmt = conn.prepare(
        "SELECT channel_id IS NOT NULL, markdown FROM scoped_skills
         WHERE channel_id = ?1 OR workspace = ?2 ORDER BY name",
    )?;
    let mut rows = stmt.query(params![room, workspace])?;
    let (mut rooms, mut workspaces) = Documents::default();
    while let Some(row) = rows.next()? {
        if row.get(0)? {
            rooms.push(row.get(1)?);
        } else {
            workspaces.push(row.get(1)?);
        }
    }
    Ok((rooms, workspaces))
}

fn override_key(scope: SkillScope) -> (&'static str, String) {
    match scope {
        SkillScope::Room(id) => ("room", id),
        SkillScope::Workspace(path) => ("workspace", path),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn set_enabled(
    conn: &Connection,
    scope: SkillScope,
    name: &str,
    enabled: Option<bool>,
) -> Result<(), String> {
    let (scope_kind, scope_key) = override_key(scope);
    match enabled {
        Some(flag) => {
            if scope_kind == "room" {
                let exists: bool = conn
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM channels WHERE id = ?1)",
                        params![scope_key],
                        |row| row.get(0),
                    )
                    .map_err(|e| format!("check room for skill override: {e}"))?;
                if !exists {
                    return Err(format!("Room '{scope_key}' not found"));
                }
            }
            conn.execute(
                "INSERT INTO skill_overrides(scope_kind, scope_key, name, enabled, updated_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(scope_kind, scope_key, name)
                 DO UPDATE SET enabled = excluded.enabled, updated_ms = excluded.updated_ms",
                params![scope_kind, scope_key, name, i64::from(flag), now_ms()],
            )
            .map_err(|e| format!("set skill override: {e}"))?;
        }
        None => {
            conn.execute(
                "DELETE FROM skill_overrides WHERE scope_kind = ?1 AND scope_key = ?2 AND name = ?3",
                params![scope_kind, scope_key, name],
            )
            .map_err(|e| format!("clear skill override: {e}"))?;
        }
    }
    Ok(())
}

fn load_overrides(
    conn: &Connection,
    room: Option<String>,
    workspace: Option<String>,
) -> rusqlite::Result<SkillOverrides> {
    let mut stmt = conn.prepare(
        "SELECT scope_kind, name, enabled FROM skill_overrides
         WHERE (scope_kind = 'room' AND scope_key = ?1)
            OR (scope_kind = 'workspace' AND scope_key = ?2)
         ORDER BY name",
    )?;
    let mut rows = stmt.query(params![room, workspace])?;
    let (mut rooms, mut workspaces) = SkillOverrides::default();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let name: String = row.get(1)?;
        let enabled: i64 = row.get(2)?;
        if kind == "room" {
            rooms.insert(name, enabled != 0);
        } else {
            workspaces.insert(name, enabled != 0);
        }
    }
    Ok((rooms, workspaces))
}

fn load_snapshot(
    conn: &mut Connection,
    room: Option<String>,
    workspace: Option<String>,
) -> rusqlite::Result<SkillScopeSnapshot> {
    let tx = conn.transaction()?;
    let (room_docs, workspace_docs) = load(&tx, room.clone(), workspace.clone())?;
    let (room_overrides, workspace_overrides) = load_overrides(&tx, room, workspace)?;
    Ok(SkillScopeSnapshot {
        room_docs,
        workspace_docs,
        room_overrides,
        workspace_overrides,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comms::{CommsHub, OpenChannelOpts};
    use crate::config::PersistenceConfig;
    use std::sync::Arc;

    const PATH: &str = "/workspace/demo";

    #[test]
    fn scoped_skills_survive_restart_and_cascade_only_with_their_room() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let workspace = SkillScope::Workspace(PATH.into());
        let id = {
            let store = Arc::new(StateStore::open(&cfg).unwrap().0);
            let hub = CommsHub::with_store(store.clone());
            let id = hub
                .open_channel(
                    "human",
                    dir.path(),
                    OpenChannelOpts {
                        name: Some("demo".into()),
                        ..Default::default()
                    },
                )
                .unwrap()
                .channel
                .id;
            let room = SkillScope::Room(id.clone());
            store
                .add_skill(room.clone(), "z".into(), "first".into())
                .unwrap();
            store.add_skill(room, "a".into(), "second".into()).unwrap();
            store
                .add_skill(workspace.clone(), "a".into(), "local".into())
                .unwrap();
            id
        };
        let (store, _) = StateStore::open(&cfg).unwrap();
        let (room, local) = store.scoped_skills(Some(&id), Some(PATH)).unwrap();
        assert_eq!(room, ["second", "first"]);
        assert_eq!(local, ["local"]);
        assert_eq!(
            store.scoped_skills(None, Some("/workspace/other")).unwrap(),
            Documents::default()
        );
        store.delete_channel(&id).unwrap();
        let (room, local) = store.scoped_skills(Some(&id), Some(PATH)).unwrap();
        assert!(room.is_empty());
        assert_eq!(local, ["local"]);
        assert!(store
            .add_skill(SkillScope::Room(id), "a".into(), "orphan".into())
            .is_err());
        store.remove_skill(workspace.clone(), "a".into()).unwrap();
        assert!(store.remove_skill(workspace, "a".into()).is_err());
        assert_eq!(
            store.scoped_skills(None, Some(PATH)).unwrap(),
            Documents::default()
        );
    }

    #[test]
    fn scope_limits_count_utf8_bytes_and_allow_identical_retries_only() {
        let store = StateStore::in_memory();
        let scope = SkillScope::Workspace(PATH.into());
        let add = |name: &str, text: &str| store.add_skill(scope.clone(), name.into(), text.into());
        add("large", &"é".repeat(MAX_BYTES / 2 - 1)).unwrap();
        add("end", "xy").unwrap();
        add("end", "xy").unwrap();
        assert!(add("end", "xz").unwrap_err().contains("remove"));
        assert!(add("excess", "z").is_err());
        store.remove_skill(scope.clone(), "large".into()).unwrap();
        assert_eq!(store.scoped_skills(None, Some(PATH)).unwrap().1, ["xy"]);

        for i in 1..MAX_SKILLS {
            add(&format!("test-{i}"), "ok").unwrap();
        }
        add("end", "xy").unwrap();
        assert!(add("excess", "z").is_err());
        assert_eq!(
            store.scoped_skills(None, Some(PATH)).unwrap().1.len(),
            MAX_SKILLS
        );
        store
            .add_skill(
                SkillScope::Workspace("/workspace/other".into()),
                "excess".into(),
                "z".into(),
            )
            .unwrap();
    }

    #[test]
    fn skill_overrides_persist_clear_and_cascade_on_room_delete() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let workspace = SkillScope::Workspace(PATH.into());
        let id = {
            let store = Arc::new(StateStore::open(&cfg).unwrap().0);
            let hub = CommsHub::with_store(store.clone());
            let id = hub
                .open_channel(
                    "human",
                    dir.path(),
                    OpenChannelOpts {
                        name: Some("demo".into()),
                        ..Default::default()
                    },
                )
                .unwrap()
                .channel
                .id;
            let room = SkillScope::Room(id.clone());
            store
                .set_skill_enabled(room.clone(), "demo-guide".into(), Some(false))
                .unwrap();
            store
                .set_skill_enabled(room.clone(), "local-only".into(), Some(true))
                .unwrap();
            store
                .set_skill_enabled(workspace.clone(), "demo-guide".into(), Some(true))
                .unwrap();
            store
                .set_skill_enabled(workspace.clone(), "shared-tool".into(), Some(false))
                .unwrap();
            // Update in place and verify idempotent clear.
            store
                .set_skill_enabled(room.clone(), "local-only".into(), Some(false))
                .unwrap();
            store
                .set_skill_enabled(room, "nonexistent".into(), None)
                .unwrap();
            id
        };
        let (store, _) = StateStore::open(&cfg).unwrap();
        let (room_ov, ws_ov) = store.load_skill_overrides(Some(&id), Some(PATH)).unwrap();
        assert_eq!(room_ov.get("demo-guide"), Some(&false));
        assert_eq!(room_ov.get("local-only"), Some(&false));
        assert_eq!(ws_ov.get("demo-guide"), Some(&true));
        assert_eq!(ws_ov.get("shared-tool"), Some(&false));

        // Clear a single override back to default.
        store
            .set_skill_enabled(workspace.clone(), "shared-tool".into(), None)
            .unwrap();
        let (_, ws_ov) = store.load_skill_overrides(None, Some(PATH)).unwrap();
        assert_eq!(ws_ov.get("shared-tool"), None);
        assert_eq!(ws_ov.get("demo-guide"), Some(&true));

        // Deleting the room cascades room overrides without touching workspace overrides.
        store.delete_channel(&id).unwrap();
        let (room_ov, ws_ov) = store.load_skill_overrides(Some(&id), Some(PATH)).unwrap();
        assert!(room_ov.is_empty());
        assert_eq!(ws_ov.get("demo-guide"), Some(&true));

        // Setting an override on a missing room is rejected.
        assert!(store
            .set_skill_enabled(SkillScope::Room(id), "demo-guide".into(), Some(true))
            .is_err());
    }

    #[test]
    fn read_skill_isolates_scopes_and_rejects_oversized_rows() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let (store, _) = StateStore::open(&cfg).unwrap();
        let store = Arc::new(store);
        let hub = CommsHub::with_store(store.clone());
        let room_a = hub
            .open_channel(
                "human",
                dir.path(),
                OpenChannelOpts {
                    name: Some("room-a".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let room_b = hub
            .open_channel(
                "human",
                dir.path(),
                OpenChannelOpts {
                    name: Some("room-b".into()),
                    ..Default::default()
                },
            )
            .unwrap()
            .channel
            .id;
        let ws_a = SkillScope::Workspace(PATH.into());
        let ws_b = SkillScope::Workspace("/workspace/other".into());

        store
            .add_skill(
                SkillScope::Room(room_a.clone()),
                "shared-name".into(),
                "room-a body".into(),
            )
            .unwrap();
        store
            .add_skill(ws_a.clone(), "shared-name".into(), "ws-a body".into())
            .unwrap();

        assert_eq!(
            store
                .read_skill(SkillScope::Room(room_a.clone()), "shared-name".into())
                .unwrap()
                .as_deref(),
            Some("room-a body")
        );
        assert_eq!(
            store
                .read_skill(SkillScope::Room(room_b), "shared-name".into())
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .read_skill(ws_a.clone(), "shared-name".into())
                .unwrap()
                .as_deref(),
            Some("ws-a body")
        );
        assert_eq!(store.read_skill(ws_b, "shared-name".into()).unwrap(), None);
        assert_eq!(
            store
                .read_skill(SkillScope::Room(room_a), "missing".into())
                .unwrap(),
            None
        );

        // Even if an oversized row exists directly in SQLite, read_skill enforces MAX_BYTES.
        store.shutdown();
        let conn = Connection::open(dir.path().join("cant.db")).unwrap();
        let huge = "x".repeat(MAX_BYTES + 1);
        conn.execute(
            "INSERT INTO scoped_skills(channel_id, workspace, name, markdown) VALUES (NULL, ?1, 'huge-db', ?2)",
            params![PATH, huge],
        )
        .unwrap();
        drop(conn);

        let (reopened, _) = StateStore::open(&cfg).unwrap();
        let err = reopened.read_skill(ws_a, "huge-db".into()).unwrap_err();
        assert!(
            err.contains("exceeds maximum size"),
            "unexpected err: {err}"
        );
        reopened.shutdown();
    }
}
