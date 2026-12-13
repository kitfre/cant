//! Explicitly installed skills are independent of workbench snapshots. Only the
//! requested scopes are read; no skill bodies enter channel or session summaries.
use super::{mpsc, Connection, Sender, StateStore, StoreCmd};
use crate::sessions::skills::{MAX_BYTES, MAX_SKILLS};
use cant_protocol::daemon::SkillScope;
use rusqlite::params;

type Documents = (Vec<String>, Vec<String>);
type Reply<T> = Sender<Result<T, String>>;

pub(super) enum Command {
    Add(SkillScope, String, String, Reply<()>),
    Remove(SkillScope, String, Reply<()>),
    Load(Option<String>, Option<String>, Reply<Documents>),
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
            Self::Load(room, workspace, reply) => {
                let result = load(conn, room, workspace).map_err(|e| format!("load skills: {e}"));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::comms::{CommsHub, OpenChannelOpts};
    use crate::config::PersistenceConfig;
    use crate::store::StoreOp;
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
        store.send(StoreOp::DeleteChannel(id.clone()));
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
}
