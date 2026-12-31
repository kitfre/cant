//! One ordered, durable snapshot for the primary guest. Readers never wait on validation.
use super::{compute, SessionManager, StateStore, StoreOp};
use crate::{
    capability::CapabilityCatalog,
    language::{GuestLanguage, Language, MountNames, MAX_MOUNT_GLOBALS},
};
use cant_protocol::runner::checkpoint::{MountId, MAX_MOUNTS};
use cant_protocol::runner::{MountedPrelude, PreludeCheck, MAX_PRELUDE_SOURCE_BYTES};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::RwLock,
    time::Duration,
};
use tokio::{sync::Mutex, time::timeout};

pub(crate) struct Registry {
    language: Language,
    // Secondary guests on a mixed host (e.g. PsychoScript, or Monty on a Janet
    // primary) use a fixed empty prelude set independent of primary preludes.
    secondary: Vec<&'static str>,
    // None is latched for the lifetime of the registry, not a valid empty set.
    active: Option<RwLock<Vec<MountedPrelude>>>,
    writer: Mutex<()>,
}

impl Registry {
    #[cfg(test)]
    pub(super) fn new(store: Option<&StateStore>, language: Language) -> Self {
        Self::with_secondary(store, language, &[])
    }

    pub(super) fn with_secondary(
        store: Option<&StateStore>,
        language: Language,
        additional_guests: &[Language],
    ) -> Self {
        let secondary: Vec<&'static str> = additional_guests
            .iter()
            .filter(|g| g.id != language.id)
            .map(|g| g.id)
            .collect();
        let active = if let Some(names) = language.mounts() {
            let rows = store.map_or_else(|| Ok(Vec::new()), |s| s.load_preludes(language.id));
            // A durable checkpoint may depend on any row, including a private helper.
            // Never publish a subset or let a failed load match an empty image.
            // Valid-hash pre-upgrade flat Monty rows stay inert until republished.
            let checked = rows.and_then(|mut rows| {
                if names == MountNames::Qualified && language.id == "monty" {
                    rows.retain(|row| !is_historical_flat_monty_row(row, language));
                }
                validate_mounts(language, &rows).map(|()| rows)
            });
            match checked {
                Ok(rows) => Some(rows),
                Err(e) => {
                    eprintln!("cant: {} preludes unavailable: {e}", language.name);
                    None
                }
            }
        } else {
            Some(Vec::new())
        };
        Self {
            language,
            secondary,
            active: active.map(RwLock::new),
            writer: Mutex::default(),
        }
    }

    fn active(&self) -> Result<&RwLock<Vec<MountedPrelude>>, String> {
        self.active.as_ref().ok_or_else(|| {
            format!(
                "Stored {} preludes are unavailable. Repair the stored set and restart Cant.",
                self.language.name
            )
        })
    }

    pub(crate) fn ready(&self) -> Result<(), String> {
        self.active().map(|_| ())
    }

    fn matches(&self, rows: &[MountedPrelude]) -> bool {
        self.active
            .as_ref()
            .is_some_and(|active| active.read().unwrap().as_slice() == rows)
    }

    pub(crate) fn snapshot(&self) -> Result<Vec<MountedPrelude>, String> {
        Ok(self.active()?.read().unwrap().clone())
    }

    // Isolated or mixed-host secondary workspaces have a fixed empty set,
    // independent of the primary registry's contents or availability, including
    // during admission rechecks.
    pub(crate) fn snapshot_for(&self, language: Language) -> Result<Vec<MountedPrelude>, String> {
        if language.mounts().is_none() || self.secondary.contains(&language.id) {
            return Ok(Vec::new());
        }
        if language.id != self.language.id {
            return Err(format!("No prelude registry for {}.", language.name));
        }
        self.snapshot()
    }

    pub(crate) fn matches_for(&self, language: Language, rows: &[MountedPrelude]) -> bool {
        if language.mounts().is_none() || self.secondary.contains(&language.id) {
            rows.is_empty()
        } else {
            language.id == self.language.id && self.matches(rows)
        }
    }

    #[cfg(test)]
    pub(crate) fn register_test_kind(&self, kind: &str) {
        self.active()
            .unwrap()
            .write()
            .unwrap()
            .push(MountedPrelude {
                name: "demo".into(),
                language: "janet".into(),
                preview_kinds: vec![kind.into()],
                source: "(def demo/value 1)".into(),
                exports: vec![],
                sha256: String::new(),
            });
    }

    pub(super) fn preview_kinds(&self) -> HashSet<String> {
        let Some(active) = &self.active else {
            return HashSet::new();
        };
        active
            .read()
            .unwrap()
            .iter()
            .flat_map(|p| p.preview_kinds.iter().cloned())
            .collect()
    }

    pub(super) fn accepts(&self, kind: &str) -> bool {
        self.active.as_ref().is_some_and(|active| {
            active
                .read()
                .unwrap()
                .iter()
                .any(|p| p.preview_kinds.iter().any(|k| k == kind))
        })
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
    let policy = language.mount_names();
    if policy == MountNames::Qualified {
        // A historical flat mount (including one with only private defs) must
        // never enter the active set, even if its stored hash still matches.
        let root = p
            .exports
            .first()
            .and_then(|e| policy.globals(&e.name).next());
        if language.id == "lua"
            && (root.is_none()
                || p.exports.iter().any(|e| {
                    !policy.valid_export(&e.name)
                        || e.name
                            .split_once('.')
                            .is_none_or(|(r, k)| Some(r) != root || k.contains('.'))
                }))
        {
            return Err(
                "Lua preludes require namespace.function exports under one namespace".into(),
            );
        }
        if root.is_none()
            || p.exports
                .iter()
                .any(|e| !policy.valid_export(&e.name) || policy.globals(&e.name).next() != root)
        {
            return Err(format!(
                "Republish Monty prelude '{}' with qualified exports under one module, \
                 e.g. demo.card (def _demo__card) or demo.panel.draw (def _demo__panel__draw). \
                 Flat exports are no longer supported.",
                p.name
            ));
        }
    }
    content_hash(p)
}

fn is_historical_flat_monty_row(p: &MountedPrelude, language: Language) -> bool {
    if language.mount_names() != MountNames::Qualified {
        return false;
    }
    if !slug(&p.name, 64, false)
        || p.language != language.id
        || p.source.len() > MAX_PRELUDE_SOURCE_BYTES
        || p.source.trim().is_empty()
        || p.preview_kinds.len() > 8
        || p.preview_kinds.iter().any(|k| !slug(k, 128, true))
    {
        return false;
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
        return false;
    }
    let policy = MountNames::Qualified;
    let root = p
        .exports
        .first()
        .and_then(|e| policy.globals(&e.name).next());
    let flat = root.is_none()
        || p.exports
            .iter()
            .any(|e| !policy.valid_export(&e.name) || policy.globals(&e.name).next() != root);
    flat && content_hash(p).is_ok_and(|h| h == p.sha256)
}

/// Validate a complete, ordered runner snapshot, including its content hashes.
/// Catalog reservations and guest-specific compilation are separate checks.
pub fn validate_mounts(language: Language, mounts: &[MountedPrelude]) -> Result<(), String> {
    if mounts.windows(2).any(|w| w[0].name >= w[1].name) {
        return Err("Expected unique prelude names in ascending order.".into());
    }
    if !mounts.is_empty() {
        validate_set(mounts, language.require_mounts()?)?;
    }
    for mount in mounts {
        if validate(mount, language)? != mount.sha256 {
            return Err("Invalid prelude content hash.".into());
        }
    }
    Ok(())
}

/// Encode an already validated snapshot for the private Janet image socket.
/// Hash the exact ordered bytes sent to the worker, including an empty array.
pub fn encode_janet_mounts(rows: &[MountedPrelude]) -> Result<(MountId, Vec<u8>), String> {
    let mut bytes = vec![0; MAX_MOUNTS];
    let mut out = std::io::Cursor::new(&mut bytes[..]);
    serde_json::to_writer(&mut out, rows).map_err(|e| e.to_string())?;
    let len = out.position() as usize;
    bytes.truncate(len);
    bytes.shrink_to_fit();
    let mut hash = Sha256::new();
    hash.update(b"cant/janet/mounts/v1\0");
    hash.update(&bytes);
    Ok((MountId(hash.finalize().into()), bytes))
}

fn content_hash(p: &MountedPrelude) -> Result<String, String> {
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
        // An export can occupy two slots. Never publish a snapshot that
        // would fail the reservation check even in a fresh generation.
        if owners.len() > MAX_MOUNT_GLOBALS {
            return Err(format!(
                "Expected at most {MAX_MOUNT_GLOBALS} mounted globals."
            ));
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
        let policy = self.language.require_mounts()?;
        let active = self.preludes.active()?;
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
        if p.exports
            .iter()
            .flat_map(|e| policy.globals(&e.name))
            .any(|n| reserved.contains(n))
        {
            return Err("Prelude failed validation.".into());
        }
        let _guard = self.preludes.writer.lock().await;
        let mut next = active.read().unwrap().clone();
        match next.binary_search_by(|old| old.name.cmp(&p.name)) {
            Ok(i) if next[i].sha256 == p.sha256 => return Ok((p.sha256, false)),
            Ok(i) => next[i] = p.clone(),
            Err(i) => next.insert(i, p.clone()),
        }
        validate_set(&next, policy)?;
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
        *active.write().unwrap() = next;
        Ok((p.sha256, true))
    }

    pub(crate) async fn unmount_prelude(&self, name: String) -> Result<(), String> {
        self.language.require_mounts()?;
        let active = self.preludes.active()?;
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
        active.write().unwrap().retain(|p| p.name != name);
        Ok(())
    }
}

#[cfg(test)]
mod hydration;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PersistenceConfig;
    use cant_protocol::runner::PreludeExport;

    fn export(name: &str) -> PreludeExport {
        PreludeExport {
            name: name.into(),
            signature: format!("{name}()"),
            doc: None,
        }
    }

    #[test]
    fn janet_mount_bytes_are_domain_bound_and_bounded() {
        let (empty, bytes) = encode_janet_mounts(&[]).unwrap();
        assert_eq!(bytes, b"[]");
        assert_eq!(
            empty.0,
            <[u8; 32]>::from(Sha256::digest(b"cant/janet/mounts/v1\0[]"))
        );
        let mut rows = [MountedPrelude {
            name: "demo".into(),
            language: "janet".into(),
            preview_kinds: vec![],
            source: String::new(),
            exports: vec![export("demo/card")],
            sha256: String::new(),
        }];
        // Exercise the wire boundary independently of single-source policy.
        let overhead = serde_json::to_vec(&rows).unwrap().len();
        rows[0].source = "a".repeat(MAX_MOUNTS - overhead);
        let (id, bytes) = encode_janet_mounts(&rows).unwrap();
        assert_eq!(bytes.len(), MAX_MOUNTS);
        assert_eq!(bytes, serde_json::to_vec(&rows).unwrap());
        assert!(id != empty);
        rows[0].source.push('a');
        assert!(encode_janet_mounts(&rows).is_err());
    }

    #[test]
    fn runner_snapshot_binds_metadata_order_and_unique_names() {
        use crate::language::TEST_JANET;
        let mount = |name: &str| {
            let mut p = MountedPrelude {
                name: name.into(),
                language: TEST_JANET.id.into(),
                source: format!("(def {name} 1)"),
                preview_kinds: vec![],
                exports: vec![export(name)],
                sha256: String::new(),
            };
            p.sha256 = content_hash(&p).unwrap();
            p
        };
        let mut pair = [mount("alpha"), mount("beta")];
        validate_mounts(TEST_JANET, &[]).unwrap();
        validate_mounts(TEST_JANET, &pair).unwrap();
        pair.reverse();
        assert!(validate_mounts(TEST_JANET, &pair).is_err());
        pair.reverse();
        pair[1].name = "alpha".into();
        assert!(validate_mounts(TEST_JANET, &pair).is_err());
        pair[1].name = "beta".into();
        pair[1].exports[0].doc = Some("Changed".into());
        assert!(validate_mounts(TEST_JANET, &pair).is_err());
    }

    #[tokio::test]
    async fn legacy_monty_hash_cannot_authorize_hydration_or_an_unchanged_mount() {
        use crate::language::{StubLang, TEST_MONTY};
        let store = StateStore::in_memory();
        let mut old = MountedPrelude {
            name: "demo".into(),
            language: "monty".into(),
            source: "def demo_card(): return 1".into(),
            exports: vec![export("demo_card")],
            preview_kinds: vec!["demo.card/v1".into()],
            sha256: String::new(),
        };
        old.sha256 = content_hash(&old).unwrap();
        store.commit(StoreOp::MountPrelude(old.clone())).unwrap();
        let loaded = Registry::new(Some(&store), TEST_MONTY);
        assert!(loaded.snapshot().unwrap().is_empty());
        assert!(!loaded.accepts("demo.card/v1"));
        assert_eq!(store.load_preludes("monty").unwrap(), [old.clone()]);

        // Even a matching in-memory entry must not trigger the no-op fast path.
        let mut mgr = SessionManager::new(std::sync::Arc::new(crate::comms::CommsHub::new()));
        mgr.language = TEST_MONTY;
        mgr.preludes
            .active()
            .unwrap()
            .write()
            .unwrap()
            .push(old.clone());
        let err = mgr
            .mount_prelude(&StubLang, &CapabilityCatalog::new(), old.clone())
            .await
            .unwrap_err();
        assert!(
            err.contains("Republish") && err.contains("demo.card"),
            "{err}"
        );

        for names in [
            vec![],
            vec!["demo.card", "flat"],
            vec!["demo.card", "other.name"],
            vec!["demo.a.b.c"],
            vec!["demo.__card"],
            vec!["demo.c__d"],
            vec!["demo..card"],
            vec!["demo.0"],
            vec!["demo.card-label"],
        ] {
            old.exports = names.iter().map(|n| export(n)).collect();
            assert!(validate(&old, TEST_MONTY).is_err(), "{names:?}");
        }
    }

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

    #[test]
    fn qualified_globals_must_fit_the_generation_ledger() {
        // 32 roots with 127 distinct child aliases each, and one direct
        // export per root. Changing only one alias exceeds the slot budget.
        let mounts = |extra: bool| {
            (0..32)
                .map(|i| {
                    let root = format!("r{i}");
                    let mut row = MountedPrelude {
                        name: root.clone(),
                        language: "monty".into(),
                        source: String::new(),
                        exports: vec![],
                        preview_kinds: vec![],
                        sha256: String::new(),
                    };
                    for j in 0..128 {
                        let path = if j == 0 && !(extra && i == 0) {
                            format!("{root}.f")
                        } else {
                            format!("{root}.c{i}_{j}.f")
                        };
                        row.source
                            .push_str(&format!("def _{}(): pass\n", path.replace('.', "__")));
                        row.exports.push(export(&path));
                    }
                    row.sha256 = validate(&row, crate::language::TEST_MONTY).unwrap();
                    row
                })
                .collect::<Vec<_>>()
        };
        validate_set(&mounts(false), MountNames::Qualified).unwrap();
        let err = validate_set(&mounts(true), MountNames::Qualified).unwrap_err();
        assert!(err.contains("4096 mounted globals"), "{err}");
    }

    #[tokio::test]
    async fn mounted_names_survive_guest_switch_and_unmount_independently() {
        use crate::language::{TEST_JANET, TEST_MONTY};
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        for (lang, source, exports) in [
            (TEST_JANET, "(def n 1)", vec![]),
            (
                TEST_MONTY,
                "def _demo__n(): return 2",
                vec![export("demo.n")],
            ),
        ] {
            let store = StateStore::open(&cfg).unwrap().0;
            let mut p = MountedPrelude {
                name: "common".into(),
                language: lang.id.into(),
                source: source.into(),
                preview_kinds: vec![],
                exports,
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
        assert_eq!(
            mgr.preludes.snapshot().unwrap()[0].source,
            "def _demo__n(): return 2"
        );
        mgr.unmount_prelude("common".into()).await.unwrap();
        assert!(Registry::new(Some(&store), TEST_MONTY)
            .snapshot()
            .unwrap()
            .is_empty());
        assert_eq!(
            Registry::new(Some(&store), TEST_JANET).snapshot().unwrap()[0].source,
            "(def n 1)"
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
                    return_json: false,
                }),
            },
            inputs: Default::default(),
            script_bindings: vec![],
            bindings: Bindings {
                api_paths: vec![],
                spread_api_paths: vec![],
                language_bindings: serde_json::Value::Null,
            },
        };
        assert!(matches!(
            runner("scheme", true)
                .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
                .await,
            Err(PrepareError::Frame(_))
        ));
        let mut empty = runner("python", true);
        assert!(empty
            .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
            .await
            .is_ok());
        mgr.preludes
            .active()
            .unwrap()
            .write()
            .unwrap()
            .push(MountedPrelude {
                name: "demo".into(),
                language: "monty".into(),
                source: "def _demo__n(): return 1".into(),
                preview_kinds: vec![],
                exports: vec![export("demo.n")],
                sha256: "first".into(),
            });
        assert!(matches!(
            empty
                .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
                .await,
            Err(PrepareError::MountsChanged)
        ));
        assert!(matches!(
            runner("python", false)
                .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
                .await,
            Err(PrepareError::Frame(_))
        ));
        let mut active = runner("python", true);
        for _ in 0..2 {
            assert!(active
                .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
                .await
                .is_ok());
        }
        mgr.preludes.active().unwrap().write().unwrap()[0].sha256 = "next".into();
        assert!(matches!(
            active
                .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
                .await,
            Err(PrepareError::MountsChanged)
        ));
        mgr.unmount_prelude("demo".into()).await.unwrap();
        assert!(matches!(
            active
                .prepare(op(), mgr.language, mgr.preludes.snapshot().unwrap())
                .await,
            Err(PrepareError::MountsChanged)
        ));
    }

    #[test]
    fn hydration_fails_closed_for_monty_and_ignores_unregistered_guests() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.path().into()),
            ..Default::default()
        };
        assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
        let store = StateStore::open(&cfg).unwrap().0;
        let other = Language {
            id: "other",
            name: "Other",
            program_format: "other",
        };
        for lang in [crate::language::TEST_MONTY, other] {
            for (name, binding) in [
                ("a", "demo.a"),
                ("b", "demo.b"),
                ("c", "demo.a"),
                ("d", "demo.d"),
            ] {
                let mut p = MountedPrelude {
                    name: name.into(),
                    language: lang.id.into(),
                    preview_kinds: vec![],
                    source: format!("def _{name}(): return 1"),
                    exports: vec![PreludeExport {
                        name: binding.into(),
                        signature: binding.into(),
                        doc: None,
                    }],
                    sha256: String::new(),
                };
                p.sha256 = validate(&p, lang).unwrap();
                store.commit(StoreOp::MountPrelude(p)).unwrap();
            }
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
        // Durable Monty fails closed on malformed JSON and export conflicts.
        assert!(Registry::new(Some(&store), crate::language::TEST_MONTY)
            .snapshot()
            .is_err());
        assert!(Registry::new(Some(&store), other)
            .snapshot()
            .unwrap()
            .is_empty());
    }
}
