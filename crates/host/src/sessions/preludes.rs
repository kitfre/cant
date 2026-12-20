//! One ordered, durable snapshot per daemon. Readers never wait on validation.
use super::{compute, SessionManager, StateStore, StoreOp};
use crate::{
    capability::CapabilityCatalog,
    language::{GuestLanguage, Language, MountNames},
};
use cant_protocol::runner::{MountedPrelude, PreludeCheck, MAX_PRELUDE_SOURCE_BYTES};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::RwLock,
    time::Duration,
};
use tokio::{sync::Mutex, time::timeout};

pub(crate) struct Registry {
    active: RwLock<Vec<MountedPrelude>>,
    writer: Mutex<()>,
}

impl Registry {
    pub(super) fn new(store: Option<&StateStore>, language: Language) -> Self {
        let mut active = Vec::new();
        if let Some(store) = store {
            match store.load_preludes(language.id) {
                Ok(rows) => {
                    for row in rows {
                        if validate(&row, language).is_ok_and(|hash| hash == row.sha256) {
                            active.push(row);
                            if validate_set(&active, language.mount_names()).is_ok() {
                                continue;
                            }
                            active.pop();
                        }
                        eprintln!("cant: ignoring invalid or conflicting stored prelude");
                    }
                }
                Err(e) => eprintln!("cant prelude hydrate error: {e}"),
            }
        }
        Self {
            active: RwLock::new(active),
            writer: Mutex::default(),
        }
    }

    pub(crate) fn snapshot(&self) -> Vec<MountedPrelude> {
        self.active.read().unwrap().clone()
    }

    #[cfg(test)]
    pub(super) fn register_test_kind(&self, kind: &str) {
        self.active.write().unwrap().push(MountedPrelude {
            name: "demo".into(),
            language: "steel".into(),
            preview_kinds: vec![kind.into()],
            source: "(define demo/value 1)".into(),
            exports: vec![],
            sha256: String::new(),
        });
    }

    pub(super) fn preview_kinds(&self) -> HashSet<String> {
        self.active
            .read()
            .unwrap()
            .iter()
            .flat_map(|p| p.preview_kinds.iter().cloned())
            .collect()
    }

    pub(super) fn accepts(&self, kind: &str) -> bool {
        self.active
            .read()
            .unwrap()
            .iter()
            .any(|p| p.preview_kinds.iter().any(|k| k == kind))
    }
}

fn slug(s: &str, limit: usize, slash: bool) -> bool {
    s.len() <= limit
        && s.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        && s.bytes().all(|b| {
            b.is_ascii_lowercase()
                || b.is_ascii_digit()
                || b"._-".contains(&b)
                || (slash && b == b'/')
        })
}

fn validate(p: &MountedPrelude, language: Language) -> Result<String, String> {
    if !slug(&p.name, 64, false) || p.language != language.id {
        return Err("Invalid prelude name or language.".into());
    }
    if p.source.len() > MAX_PRELUDE_SOURCE_BYTES || p.source.trim().is_empty() {
        return Err(format!(
            "Expected nonempty {} source of at most 64 KiB.",
            language.name
        ));
    }
    if p.preview_kinds.len() > 8 || p.preview_kinds.iter().any(|k| !slug(k, 128, true)) {
        return Err("Invalid prelude preview kinds.".into());
    }
    let mut names = HashSet::new();
    if p.exports.len() > 128
        || p.exports.iter().any(|e| {
            e.name.is_empty()
                || e.name.len() > 128
                || !names.insert(&e.name)
                || !e
                    .name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"!$%&*+-./:<=>?@^_~".contains(&b))
                || e.signature.trim().is_empty()
                || e.signature.len() > 512
                || e.doc.as_ref().is_some_and(|d| d.len() > 4096)
        })
    {
        return Err("Invalid prelude exports.".into());
    }
    let bytes = serde_json::to_vec(&(&p.language, &p.preview_kinds, &p.source, &p.exports))
        .map_err(|e| e.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn validate_set(next: &[MountedPrelude], policy: MountNames) -> Result<(), String> {
    let mut names = HashSet::new();
    if next
        .iter()
        .flat_map(|p| &p.exports)
        .any(|e| !names.insert(e.name.as_str()))
    {
        return Err("Prelude export already mounted.".into());
    }
    if policy == MountNames::Qualified {
        let mut owners = HashMap::new();
        for name in &names {
            let namespace = name.rsplit_once('.').map(|(prefix, _)| prefix);
            if namespace.is_some_and(|prefix| names.contains(prefix)) {
                return Err("A prelude export cannot also be a namespace.".into());
            }
            // Siblings may extend the same module. A prebound child cannot
            // displace another module or an alias from a different module.
            for (index, global) in policy.globals(name).enumerate() {
                let owner = if index == 0 {
                    global
                } else {
                    namespace.unwrap()
                };
                if owners
                    .insert(global, owner)
                    .is_some_and(|prior| prior != owner)
                {
                    return Err(format!("Conflicting prelude global: {global}"));
                }
            }
        }
    }

    // Leave room for program, inputs and bindings in the 2 MiB Execute frame.
    if next.len() > 32 || serde_json::to_vec(next).map_err(|e| e.to_string())?.len() > 512 * 1024 {
        return Err("Expected at most 32 mounted preludes and 512 KiB combined.".into());
    }
    Ok(())
}

impl SessionManager {
    pub(crate) async fn mount_prelude(
        &self,
        provider: &dyn GuestLanguage,
        catalog: &CapabilityCatalog,
        mut p: MountedPrelude,
    ) -> Result<(String, bool), String> {
        p.sha256 = validate(&p, self.language)?;
        let mut reserved = BTreeSet::new();
        for m in catalog.metas() {
            reserved.insert(
                provider
                    .binding_root(&provider.binding_key(&m.api_path))
                    .to_owned(),
            );
            if provider.live_namespaces() {
                reserved.insert(
                    provider
                        .binding_root(&provider.raw_binding_key(&m.api_path))
                        .to_owned(),
                );
            }
        }
        let policy = self.language.mount_names();
        if p.exports
            .iter()
            .flat_map(|e| policy.globals(&e.name))
            .any(|n| reserved.contains(n))
        {
            return Err("Prelude failed validation.".into());
        }
        let _guard = self.preludes.writer.lock().await;
        let mut next = self.preludes.snapshot();
        match next.binary_search_by(|old| old.name.cmp(&p.name)) {
            Ok(i) if next[i].sha256 == p.sha256 => return Ok((p.sha256, false)),
            Ok(i) => next[i] = p.clone(),
            Err(i) => next.insert(i, p.clone()),
        }
        validate_set(&next, self.language.mount_names())?;
        let request = PreludeCheck {
            candidate: p.clone(),
            siblings: next
                .iter()
                .filter(|other| other.name != p.name)
                .cloned()
                .collect(),
            reserved: reserved.into_iter().collect(),
        };
        let checked = timeout(
            Duration::from_secs(5),
            compute::run(
                provider.runner_command()?,
                MountedPrelude::CHECK_FLAG,
                request,
                16,
            ),
        )
        .await;
        if !matches!(checked, Ok(Ok(serde_json::Value::Bool(true)))) {
            return Err("Prelude failed validation.".into());
        }
        if let Some(store) = &self.store {
            store.commit(StoreOp::MountPrelude(p.clone()))?;
        }
        *self.preludes.active.write().unwrap() = next;
        Ok((p.sha256, true))
    }

    pub(crate) async fn unmount_prelude(&self, name: String) -> Result<(), String> {
        if !slug(&name, 64, false) {
            return Err("Invalid prelude name.".into());
        }
        let _guard = self.preludes.writer.lock().await;
        if let Some(store) = &self.store {
            store.commit(StoreOp::UnmountPrelude {
                language: self.language.id,
                name: name.clone(),
            })?;
        }
        self.preludes
            .active
            .write()
            .unwrap()
            .retain(|p| p.name != name);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PersistenceConfig;
    use cant_protocol::runner::PreludeExport;

    #[test]
    fn qualified_mounts_share_modules_but_not_competing_aliases() {
        let mount = |name: &str| MountedPrelude {
            name: name.into(),
            language: "monty".into(),
            source: String::new(),
            exports: vec![PreludeExport {
                name: name.into(),
                signature: name.into(),
                doc: None,
            }],
            preview_kinds: vec![],
            sha256: String::new(),
        };
        for other in [
            "demo.panel.draw",
            "demo.open",
            "other.panel.draw",
            "panel.open",
            "demo.panel",
        ] {
            let mut pair = [mount("demo.panel.show"), mount(other)];
            for _ in 0..2 {
                assert_eq!(
                    validate_set(&pair, MountNames::Qualified).is_ok(),
                    matches!(other, "demo.panel.draw" | "demo.open"),
                    "{other}"
                );
                assert!(validate_set(&pair, MountNames::Exact).is_ok());
                pair.reverse();
            }
        }
    }

    #[tokio::test]
    async fn mounted_names_survive_guest_switch_and_unmount_independently() {
        use crate::language::{STEEL, TEST_MONTY};
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        for (lang, source) in [(STEEL, "(define n 1)"), (TEST_MONTY, "def n(): return 2")] {
            let store = StateStore::open(&cfg).unwrap().0;
            let mut p = MountedPrelude {
                name: "common".into(),
                language: lang.id.into(),
                source: source.into(),
                preview_kinds: vec![],
                exports: vec![],
                sha256: String::new(),
            };
            p.sha256 = validate(&p, lang).unwrap();
            store.commit(StoreOp::MountPrelude(p)).unwrap();
            store.shutdown();
        }
        let store = std::sync::Arc::new(StateStore::open(&cfg).unwrap().0);
        let mgr = SessionManager::build(
            std::sync::Arc::new(crate::comms::CommsHub::new()),
            Default::default(),
            Some(store.clone()),
            std::sync::Arc::new(crate::jobs::JobManager::new(Default::default())),
            TEST_MONTY,
        );
        assert_eq!(mgr.preludes.snapshot()[0].source, "def n(): return 2");
        mgr.unmount_prelude("common".into()).await.unwrap();
        assert!(Registry::new(Some(&store), TEST_MONTY)
            .snapshot()
            .is_empty());
        assert_eq!(
            Registry::new(Some(&store), STEEL).snapshot()[0].source,
            "(define n 1)"
        );
        store.shutdown();
    }

    #[tokio::test]
    async fn runner_checks_format_and_freezes_monty_mounts_before_submission() {
        use crate::executor::{PrepareError, RunnerExecutor};
        use cant_protocol::runner::Bindings;
        use cant_protocol::runner::{Program, RunnerExecution, RunnerReplOp};
        let mut mgr = SessionManager::new(std::sync::Arc::new(crate::comms::CommsHub::new()));
        mgr.language = crate::language::TEST_MONTY;
        let runner = |format: &str, supported: bool| {
            let ready = serde_json::json!({"type":"ready", "protocolVersion":1, "runner":{"id":"demo", "programFormat":format,"mountedPreludes":supported}});
            RunnerExecutor::new(crate::runner_process::RunnerCommand {
                executable: "/bin/sh".into(),
                args: vec!["-c".into(), format!("echo '{ready}'; read -r frame").into()],
            })
        };
        let op = || RunnerExecution {
            program: Program {
                format: "python".into(),
                source: "pass".into(),
                repl: Some(RunnerReplOp::Eval {
                    submission_id: Some(1),
                }),
            },
            inputs: Default::default(),
            bindings: Bindings {
                api_paths: vec![],
                spread_api_paths: vec![],
                language_bindings: serde_json::Value::Null,
            },
        };
        assert!(matches!(
            runner("scheme", true)
                .prepare(op(), mgr.language, mgr.preludes.snapshot())
                .await,
            Err(PrepareError::Frame(_))
        ));
        let mut empty = runner("python", true);
        assert!(empty
            .prepare(op(), mgr.language, mgr.preludes.snapshot())
            .await
            .is_ok());
        mgr.preludes.active.write().unwrap().push(MountedPrelude {
            name: "demo".into(),
            language: "monty".into(),
            source: "def n(): return 1".into(),
            preview_kinds: vec![],
            exports: vec![],
            sha256: "first".into(),
        });
        assert!(matches!(
            empty
                .prepare(op(), mgr.language, mgr.preludes.snapshot())
                .await,
            Err(PrepareError::MountsChanged)
        ));
        assert!(matches!(
            runner("python", false)
                .prepare(op(), mgr.language, mgr.preludes.snapshot())
                .await,
            Err(PrepareError::Frame(_))
        ));
        let mut active = runner("python", true);
        for _ in 0..2 {
            assert!(active
                .prepare(op(), mgr.language, mgr.preludes.snapshot())
                .await
                .is_ok());
        }
        mgr.preludes.active.write().unwrap()[0].sha256 = "next".into();
        assert!(matches!(
            active
                .prepare(op(), mgr.language, mgr.preludes.snapshot())
                .await,
            Err(PrepareError::MountsChanged)
        ));
        mgr.unmount_prelude("demo".into()).await.unwrap();
        assert!(matches!(
            active
                .prepare(op(), mgr.language, mgr.preludes.snapshot())
                .await,
            Err(PrepareError::MountsChanged)
        ));
    }

    #[test]
    fn hydration_skips_malformed_rows_and_export_conflicts_without_losing_neighbors() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let store = StateStore::open(&cfg).unwrap().0;
        for (name, binding) in [
            ("a", "demo/a"),
            ("b", "demo/b"),
            ("c", "demo/a"),
            ("d", "demo/d"),
        ] {
            let mut p = MountedPrelude {
                name: name.into(),
                language: "steel".into(),
                preview_kinds: vec![],
                source: format!("(define {binding} 1)"),
                exports: vec![PreludeExport {
                    name: binding.into(),
                    signature: binding.into(),
                    doc: None,
                }],
                sha256: String::new(),
            };
            p.sha256 = validate(&p, crate::language::STEEL).unwrap();
            store.commit(StoreOp::MountPrelude(p)).unwrap();
        }
        store.shutdown();
        rusqlite::Connection::open(dir.path().join("cant.db"))
            .unwrap()
            .execute(
                "UPDATE mounted_preludes SET exports_json = '{' WHERE name = 'b'",
                [],
            )
            .unwrap();
        let store = StateStore::open(&cfg).unwrap().0;
        let other = Language {
            id: "other",
            ..crate::language::STEEL
        };
        assert!(Registry::new(Some(&store), other).snapshot().is_empty());
        let loaded = Registry::new(Some(&store), crate::language::STEEL).snapshot();
        assert_eq!(
            loaded.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            ["a", "d"]
        );
    }
}
