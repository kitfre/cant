//! Resolve explicitly registered workbench, workspace and room documents.
//! The native launch snapshot and the CLI catalog use the same rules.

use super::SessionManager;
use cant_protocol::daemon::{SkillCatalogEntry, SkillRequest, SkillScope};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

pub(crate) const MAX_SKILLS: usize = 32;
pub(crate) const MAX_BYTES: usize = 256 * 1024;

/// The name is also a single directory component when staging a native skill.
/// Keep raw strings private so even restored snapshots go through validation.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct WorkbenchSkills {
    documents: Arc<[(String, String)]>,
    pub(super) notice: Option<String>,
}

impl std::fmt::Debug for WorkbenchSkills {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.iter().map(|(name, _)| name))
            .finish()
    }
}

impl WorkbenchSkills {
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.documents
            .iter()
            .map(|(name, text)| (name.as_str(), text.as_str()))
    }
}

impl TryFrom<Vec<String>> for WorkbenchSkills {
    type Error = String;

    fn try_from(documents: Vec<String>) -> Result<Self, Self::Error> {
        if documents.len() > MAX_SKILLS
            || documents.iter().map(String::len).sum::<usize>() > MAX_BYTES
        {
            return Err("Workbench skill catalog exceeds 32 skills or 256 KiB".into());
        }
        let mut skills = Vec::with_capacity(documents.len());
        for text in documents {
            let name = skill_name(&text).ok_or("Invalid workbench SKILL.md")?;
            if skills.iter().any(|(other, _)| other == name) {
                return Err(format!("Duplicate workbench skill '{name}'"));
            }
            skills.push((name.to_owned(), text));
        }
        Ok(Self {
            documents: skills.into(),
            notice: None,
        })
    }
}

// The workbench wire format deliberately accepts only a plain two-field header,
// not general YAML, paths, scripts or additional files supplied by clients.
// A YAML parser may otherwise read a boolean, mapping or comment instead of
// the advertised text. Require a word first and leave quotes out of the format.
fn plain_text(value: &str) -> bool {
    value.starts_with(char::is_alphabetic)
        && !["true", "false", "null"]
            .iter()
            .any(|word| value.trim_end().eq_ignore_ascii_case(word))
        && !value.ends_with(':')
        && !value.contains(": ")
        && !value.contains(" #")
        && !value.contains(char::is_control)
}

fn skill_name(text: &str) -> Option<&str> {
    let mut lines = text.lines();
    if lines.next()? != "---" || text.contains('\0') {
        return None;
    }
    let name = lines.next()?.strip_prefix("name: ")?;
    let description = lines.next()?.strip_prefix("description: ")?;
    (plain_text(name)
        && name.len() <= 64
        && name.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
        && plain_text(description)
        && description.chars().count() <= 1024
        && lines.next()? == "---"
        && lines.any(|line| !line.trim().is_empty()))
    .then_some(name)
}

// Group by the actual reviewed bytes; digests are for display, not equality.
// Listing and launch must agree on both deduplication and conflicts.
#[derive(Default)]
struct Catalog(BTreeMap<String, BTreeMap<String, Vec<String>>>);

impl Catalog {
    fn include(&mut self, source: String, docs: &WorkbenchSkills) {
        for (name, text) in docs.iter() {
            self.0
                .entry(name.into())
                .or_default()
                .entry(text.into())
                .or_default()
                .push(source.clone());
        }
    }

    fn entries(self) -> Vec<SkillCatalogEntry> {
        let mut entries = Vec::new();
        for (name, variants) in self.0 {
            let conflict = variants.len() > 1;
            for (text, sources) in variants {
                entries.push(SkillCatalogEntry {
                    name: name.clone(),
                    digest: blake3::hash(text.as_bytes()).to_hex().to_string(),
                    sources,
                    conflict,
                });
            }
        }
        entries
    }

    fn snapshot(self) -> WorkbenchSkills {
        let mut documents = vec![];
        let mut conflicts = vec![];
        for (name, mut variants) in self.0 {
            if variants.len() > 1 {
                conflicts.push(name);
            } else if let Some((text, _)) = variants.pop_first() {
                documents.push((name, text));
            }
        }
        WorkbenchSkills {
            documents: documents.into(),
            notice: (!conflicts.is_empty()).then(|| {
                format!(
                    "Conflicting skills withheld: {}. Ask the user to resolve them before use.",
                    conflicts.join(", ")
                )
            }),
        }
    }
}

fn workspace_root(path: &Path) -> Option<String> {
    if !path.is_absolute() {
        return None;
    }
    let root = path.canonicalize().ok()?;
    if !root.is_dir() {
        return None;
    }
    root.into_os_string()
        .into_string()
        .ok()
        .filter(|s| !s.contains(char::is_control))
}

// Resolve the most specific mounted workspace *before* looking up any skills.
// A nested mount with no registrations doesn't inherit the outer project's rules.
fn active_workspace(cwd: &Path, mounts: &[String]) -> Option<String> {
    let cwd = cwd.canonicalize().ok()?;
    if !cwd.is_dir() {
        return None;
    }
    mounts
        .iter()
        .filter_map(|m| workspace_root(Path::new(m)))
        .filter(|root| cwd.starts_with(root))
        .max_by_key(|root| root.len())
}

impl SessionManager {
    fn catalog(
        &self,
        room: Option<&str>,
        workspace: Option<&str>,
        builtins: &WorkbenchSkills,
    ) -> Result<Catalog, String> {
        let mut catalog = Catalog::default();
        catalog.include("workbench".into(), builtins);
        if let Some(store) = &self.store {
            let (local, project) = store.scoped_skills(room, workspace)?;
            if let Some(id) = room {
                catalog.include(format!("room:{id}"), &WorkbenchSkills::try_from(local)?);
            }
            if let Some(root) = workspace {
                catalog.include(
                    format!("workspace:{root}"),
                    &WorkbenchSkills::try_from(project)?,
                );
            }
        }
        Ok(catalog)
    }

    fn room_catalog(
        &self,
        session: &str,
        room: &str,
        cwd: &Path,
        registration: Option<&WorkbenchSkills>,
    ) -> Result<Catalog, String> {
        let (current, mounts) = self
            .comms
            .skill_context(session, room)
            .ok_or("Expected an open room ID with explicit membership")?;
        let root = active_workspace(cwd, &mounts);
        self.catalog(
            Some(room),
            root.as_deref(),
            registration.unwrap_or(&current),
        )
    }

    pub(super) fn launch_skills(
        &self,
        session: &str,
        room: Option<&str>,
        cwd: &Path,
        registration: Option<&WorkbenchSkills>,
    ) -> WorkbenchSkills {
        let Some(room) = room else {
            return WorkbenchSkills::default();
        };
        match self.room_catalog(session, room, cwd, registration) {
            Ok(catalog) => catalog.snapshot(),
            // Don't quietly promote a different document when another scope
            // cannot be validated. A skill failure must not strand a session.
            Err(error) => {
                eprintln!("cant: skill discovery failed: {error}");
                WorkbenchSkills {
                    notice: Some("Skill discovery failed; no registered skills loaded.".into()),
                    ..Default::default()
                }
            }
        }
    }

    /// Local administrative socket only; not exported as an agent capability.
    pub(crate) fn manage_skills(
        &self,
        session: &str,
        request: SkillRequest,
    ) -> Result<Option<Vec<SkillCatalogEntry>>, String> {
        let store = self.store.as_ref().ok_or("Skill store unavailable")?;
        let check_scope = |scope| match scope {
            SkillScope::Room(id) => {
                self.comms
                    .skill_context(session, &id)
                    .ok_or("Expected an open room ID with explicit membership")?;
                Ok(SkillScope::Room(id))
            }
            SkillScope::Workspace(path) => workspace_root(Path::new(&path))
                .map(SkillScope::Workspace)
                .ok_or("Expected an absolute workspace directory"),
        };
        match request {
            SkillRequest::Add { scope, markdown } => {
                let scope = check_scope(scope)?;
                let name = skill_name(&markdown)
                    .ok_or("Invalid SKILL.md: expected name, plain description and nonempty body")?
                    .to_owned();
                store.add_skill(scope, name, markdown)?;
            }
            SkillRequest::Remove { scope, name } => {
                store.remove_skill(check_scope(scope)?, name)?
            }
            SkillRequest::List { scope, cwd } => {
                let catalog = match scope {
                    SkillScope::Room(id) => {
                        self.room_catalog(session, &id, Path::new(&cwd), None)?
                    }
                    SkillScope::Workspace(path) => {
                        let root = workspace_root(Path::new(&path))
                            .ok_or("Expected an absolute workspace directory")?;
                        self.catalog(None, Some(&root), &WorkbenchSkills::default())?
                    }
                };
                return Ok(Some(catalog.entries()));
            }
        }
        Ok(None)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::comms::{CommsHub, SessionAdmission};
    use crate::config::PersistenceConfig;
    use crate::sessions::{
        driver::InteractiveLaunchConfig, pi_rpc::PiLaunchConfig, tests::wait_for_status,
        StartSessionOpts,
    };
    use crate::store::StateStore;
    use cant_protocol::daemon::SessionStatus;
    use std::fs;

    const DOC: &str =
        "---\nname: demo-guide\ndescription: Explain the example.\n---\nExample guidance.\n";

    #[test]
    fn validates_the_whole_snapshot_before_staging() {
        for invalid in [
            "",
            "../demo",
            "foo/bar",
            "a--b",
            "-a",
            "a-",
            "foo.bar",
            "A",
            &"x".repeat(65),
        ] {
            let doc = DOC.replace("demo-guide", invalid);
            assert!(
                WorkbenchSkills::try_from(vec![DOC.into(), doc]).is_err(),
                "{invalid}"
            );
        }
        for invalid in [
            vec![DOC.into(), DOC.into()],
            vec![DOC.into(); MAX_SKILLS + 1],
            vec![format!("{DOC}{}", "x".repeat(MAX_BYTES))],
            vec![DOC.replace("Explain the example.", "")],
            vec![DOC.replace("Explain the example.", "Example: notes")],
            vec![DOC.replace("Explain the example.", "true")],
            vec![DOC.replace("Example guidance.", "")],
        ] {
            assert!(WorkbenchSkills::try_from(invalid).is_err());
        }
        assert_eq!(
            WorkbenchSkills::try_from(vec![]).unwrap(),
            WorkbenchSkills::default()
        );
    }

    #[test]
    fn only_the_innermost_active_mount_contributes_skills() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let project = root.join("project");
        let nested = project.join("nested");
        let other = root.join("project-two");
        fs::create_dir_all(nested.join("src")).unwrap();
        fs::create_dir(&other).unwrap();
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&nested, &alias).unwrap();
        let mounts = [alias.display().to_string(), project.display().to_string()];
        assert_eq!(active_workspace(&other, &mounts), None);
        assert_eq!(
            active_workspace(&project, &mounts).as_deref(),
            project.to_str()
        );
        assert_eq!(
            active_workspace(&nested.join("src"), &mounts).as_deref(),
            nested.to_str()
        );
    }

    #[test]
    fn listing_and_launch_agree_on_membership_provenance_and_withheld_conflicts() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().canonicalize().unwrap();
        let store = Arc::new(StateStore::in_memory());
        let comms = Arc::new(CommsHub::with_store(store.clone()));
        let id = comms
            .open_private_room("owner", "owner", &cwd, None, Default::default())
            .unwrap()
            .id;
        let mgr =
            SessionManager::with_store(comms.clone(), InteractiveLaunchConfig::default(), store);
        let room = SkillScope::Room(id.clone());
        let workspace = SkillScope::Workspace(cwd.display().to_string());
        let add = |scope, markdown| SkillRequest::Add { scope, markdown };
        let list = || SkillRequest::List {
            scope: room.clone(),
            cwd: cwd.display().to_string(),
        };
        let remove = || SkillRequest::Remove {
            scope: room.clone(),
            name: "demo-guide".into(),
        };
        for request in [add(room.clone(), DOC.into()), list(), remove()] {
            assert!(mgr.manage_skills("outsider", request).is_err());
        }
        assert!(mgr
            .manage_skills("owner", add(room.clone(), "not markdown".into()))
            .is_err());
        let builtin = WorkbenchSkills::try_from(vec![DOC.into()]).unwrap();
        comms.register_workbench_skills("owner", &id, builtin.clone());
        mgr.manage_skills("owner", add(workspace.clone(), DOC.into()))
            .unwrap();
        let entries = || mgr.manage_skills("owner", list()).unwrap().unwrap();
        let launch = || mgr.launch_skills("owner", Some(&id), &cwd, None);
        let rows = entries();
        assert_eq!(rows.len(), 1);
        assert!(!rows[0].conflict);
        assert_eq!(
            rows[0].sources,
            [
                "workbench".to_string(),
                format!("workspace:{}", cwd.display())
            ]
        );
        assert_eq!(
            rows[0].digest,
            blake3::hash(DOC.as_bytes()).to_hex().to_string()
        );
        assert_eq!(launch(), builtin);
        mgr.manage_skills("owner", add(room.clone(), format!("{DOC}different")))
            .unwrap();
        mgr.manage_skills(
            "owner",
            add(room.clone(), DOC.replace("demo-guide", "another")),
        )
        .unwrap();
        let rows = entries();
        assert_eq!(rows.iter().filter(|row| row.conflict).count(), 2);
        assert!(!serde_json::to_string(&rows)
            .unwrap()
            .contains("Example guidance"));
        let active = launch();
        assert!(active.notice.as_deref().unwrap().contains("demo-guide"));
        assert_eq!(
            active.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            ["another"]
        );
        mgr.manage_skills("owner", remove()).unwrap();
        assert_eq!(launch().iter().count(), 2);
        assert_eq!(
            mgr.launch_skills("owner", None, &cwd, None).iter().count(),
            0
        );
        comms
            .remove_workspace(Some("owner"), &id, cwd.to_str().unwrap())
            .unwrap();
        assert!(entries().iter().all(|row| row.sources.len() == 1));
    }

    #[tokio::test]
    async fn registration_requires_a_local_room_start_and_a_successful_spawn() {
        let dir = tempfile::tempdir().unwrap();
        let comms = Arc::new(CommsHub::new());
        let room = comms
            .open_private_room("creator", "owner", dir.path(), None, Default::default())
            .unwrap();
        let mut launch = InteractiveLaunchConfig::default();
        launch.pi.program = dir.path().join("absent").into();
        let mgr = Arc::new(SessionManager::with_launch_config(comms.clone(), launch));
        let mut opts = StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().display().to_string(),
            workbench_skills: Some(vec![DOC.into()]),
            ..Default::default()
        };
        assert!(mgr
            .start_session(opts.clone())
            .await
            .unwrap_err()
            .contains("local workbench"));
        opts.channel = Some(room.id.clone());
        assert!(mgr
            .start_with_admission(opts.clone(), SessionAdmission::Agent)
            .unwrap_err()
            .contains("local workbench"));
        assert!(mgr
            .start_session(opts)
            .await
            .unwrap_err()
            .contains("starting interactive pi"));
        assert_eq!(
            comms.skill_context("creator", &room.id).unwrap().0,
            WorkbenchSkills::default()
        );
    }

    #[tokio::test]
    async fn registered_skills_reach_room_members_and_wake_but_not_other_rooms_or_asides() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().to_owned()),
            ..Default::default()
        };
        let script = dir.path().join("mock.sh");
        fs::write(
            &script,
            r#"set -eu
out=$CANT_WORKER_SESSION_ID
: > "$out"
while [ "$#" -gt 0 ]; do
  if [ "$1" = --skill ]; then cat "$2"/*/SKILL.md > "$out"; fi
  shift
done
read -r init
echo '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{}}'
exec sleep 30
"#,
        )
        .unwrap();
        let boot = || {
            let store = Arc::new(StateStore::open(&cfg).unwrap().0);
            let comms = Arc::new(CommsHub::with_store(store.clone()));
            let launch = InteractiveLaunchConfig {
                pi: PiLaunchConfig {
                    program: "/bin/sh".into(),
                    prefix_args: vec![script.clone().into()],
                },
                ..Default::default()
            };
            let mgr = Arc::new(SessionManager::with_store(comms, launch, store.clone()));
            (store, mgr)
        };
        let (store, mgr) = boot();
        let mut events = mgr.subscribe_events();
        let start = |room: Option<&str>| StartSessionOpts {
            driver: "pi".into(),
            cwd: dir.path().display().to_string(),
            channel: room.map(String::from),
            ..Default::default()
        };
        let owner = mgr
            .start_session(StartSessionOpts {
                workbench_skills: Some(vec![DOC.into()]),
                ..start(Some("#one"))
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &owner.id, SessionStatus::Idle).await;
        let staged = |id: &str| fs::read_to_string(dir.path().join(id)).unwrap();
        assert_eq!(staged(&owner.id), DOC);
        let channel = owner.channel_id.as_deref().unwrap();
        let summary = mgr.comms.channel_summary(Some(&owner.id), channel).unwrap();
        assert!(!serde_json::to_string(&summary)
            .unwrap()
            .contains("Example guidance"));
        let extra = DOC.replace("demo-guide", "extra-guide");
        mgr.manage_skills(
            &owner.id,
            SkillRequest::Add {
                scope: SkillScope::Room(channel.into()),
                markdown: extra.clone(),
            },
        )
        .unwrap();
        let combined = format!("{DOC}{extra}");
        for (room, expected) in [
            (Some(channel), combined.as_str()),
            (Some("#two"), ""),
            (None, ""),
        ] {
            let peer = mgr
                .start_with_admission(
                    StartSessionOpts {
                        parent_session_id: Some(owner.id.clone()),
                        ..start(room)
                    },
                    SessionAdmission::Agent,
                )
                .unwrap();
            wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;
            assert_eq!(staged(&peer.id), expected);
        }
        mgr.shutdown_all();
        store.flush();
        store.shutdown();
        fs::remove_file(dir.path().join(&owner.id)).unwrap();
        let (store, mgr) = boot();
        let mut events = mgr.subscribe_events();
        mgr.wake_session(&owner.id, false).await.unwrap();
        wait_for_status(&mut events, &owner.id, SessionStatus::Idle).await;
        assert_eq!(staged(&owner.id), combined);
        mgr.shutdown_all();
        store.shutdown();
    }
}
