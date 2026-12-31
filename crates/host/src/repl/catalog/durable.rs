//! Non-authorizing generation locks. No callable, projection, route,
//! incarnation, documentation or schema is part of the durable record.
use super::*;
use crate::executor::checkpoint::RestoreError::{self, Invalid, Mismatch};
use crate::store::checkpoints::MAX_RESERVATIONS;
use cant_protocol::runner::{checkpoint::MountId, MountedPrelude};
use serde::{Deserialize, Serialize};

const VERSION: u8 = 2;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reservations {
    version: u8,
    mounts: MountId,
    builtins: [u8; 32],
    entries: Vec<Entry>,
}
#[derive(Serialize, Deserialize)]
struct Entry(String, String, Owner, bool, String, String, usize);

fn fingerprint(catalog: &CapabilityCatalog, set: Builtins) -> Option<([u8; 32], usize)> {
    let mut shapes = catalog
        .metas()
        .into_iter()
        .filter(|m| !set.excludes(&m.api_path))
        .map(|m| {
            let mut bytes = crate::adapter::contract_bytes(&m).ok()?;
            bytes.push(u8::from(m.arguments == Arguments::Spread));
            Some(bytes)
        })
        .collect::<Option<Vec<_>>>()?;
    shapes.sort_unstable();
    let mut hash = blake3::Hasher::new();
    for b in &shapes {
        hash.update(&(b.len() as u64).to_be_bytes());
        hash.update(b);
    }
    Some((*hash.finalize().as_bytes(), shapes.len()))
}

impl Reservations {
    fn parse(bytes: &[u8]) -> Result<Self, RestoreError> {
        if bytes.len() > MAX_RESERVATIONS || bytes.first() != Some(&b'{') {
            return Err(Invalid);
        }
        let r: Reservations = serde_json::from_slice(bytes).map_err(|_| Invalid)?;
        if r.version != VERSION || r.entries.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return Err(Invalid);
        }
        let mut total_bytes = 0usize;
        let mut replies = 0usize;
        for Entry(_, _, owner, _, shape, _, cost) in &r.entries {
            total_bytes = total_bytes.checked_add(*cost).ok_or(Invalid)?;
            replies += usize::from(*owner == Owner::Reply);
            if *cost == 0
                || total_bytes > MAX_CONTRACT_BYTES
                || replies > MAX_REPLY_NAMES
                || blake3::Hash::from_hex(shape).is_err()
            {
                return Err(Invalid);
            }
        }
        Ok(r)
    }

    fn decode(
        bytes: &[u8],
        catalog: &CapabilityCatalog,
        expected_mounts: Option<MountId>,
    ) -> Result<(Self, Builtins), RestoreError> {
        let r = Self::parse(bytes)?;
        // Enforce MountId after structural checks and before builtin-catalog
        // compatibility so a prelude mismatch never silently degrades into an
        // upgrade reset, while malformed blobs still fail as Invalid.
        if let Some(id) = expected_mounts {
            if r.mounts != id {
                return Err(Mismatch);
            }
        }
        // Match an entire known catalog, never a client-supplied subset. Replay
        // neither old declarations nor new capabilities into a retained worker.
        for set in [
            Builtins::Current,
            Builtins::BeforeModules,
            Builtins::BeforeUnix,
            Builtins::BeforeReadUntil,
            Builtins::BeforeDataTools,
        ] {
            let (digest, count) = fingerprint(catalog, set).ok_or(Invalid)?;
            if digest == r.builtins {
                if count + r.entries.len() > MAX_BINDINGS {
                    return Err(Invalid);
                }
                // Retired adapters still own their spellings. Reject conflicts
                // in offline preflight, not only during a live restore.
                if set != Builtins::Current {
                    let mut added: HashSet<_> = catalog
                        .list()
                        .iter()
                        .map(|c| c.meta())
                        .filter(|m| set.excludes(&m.api_path))
                        .flat_map(|m| [m.api_path.join("/"), m.public_name(), m.tool_name.clone()])
                        .collect();
                    // Offline preflight has no provider to project the Janet symbol.
                    if added.contains("pty/readUntil") {
                        added.insert("pty/read-until".to_owned());
                    }
                    if r.entries
                        .iter()
                        .any(|Entry(path, binding, _, _, _, tool, _)| {
                            added.contains(path)
                                || added.contains(binding)
                                || added.contains(tool)
                                || added.contains(&crate::capability::tool_path(tool).join("/"))
                        })
                    {
                        return Err(Invalid);
                    }
                }
                return Ok((r, set));
            }
        }
        Err(RestoreError::Upgraded)
    }
}

impl CapabilityCatalog {
    /// Offline preflight covers the builtin contract, not a live mount projection.
    pub(crate) fn accepts_checkpoint_reservations(&self, bytes: &[u8]) -> bool {
        Reservations::decode(bytes, self, None).is_ok()
    }

    #[cfg(test)]
    pub(crate) fn empty_checkpoint_reservations(&self) -> Vec<u8> {
        GenerationContracts::default()
            .pack(self, MountId([0; 32]))
            .unwrap()
    }
}

impl GenerationContracts {
    #[cfg(test)]
    pub(in crate::repl) fn uses_current_builtins(&self) -> bool {
        self.builtins == Builtins::Current
    }

    // Include disabled builtins: re-enabling one cannot change the meaning
    // of an already compiled export. Never project only a subset of a mount.
    pub(in crate::repl) fn check_builtins(
        catalog: &CapabilityCatalog,
        language: &dyn GuestLanguage,
        rows: &[MountedPrelude],
    ) -> Result<(), String> {
        let exports: HashSet<_> = export_globals(language, rows).collect();
        if !exports.is_empty()
            && catalog.metas().iter().any(|m| {
                let key = language.binding_key(&m.api_path);
                let raw = language.raw_binding_key(&m.api_path);
                exports.contains(key.as_str())
                    || exports.contains(raw.as_str())
                    || exports.contains(language.binding_root(&key))
                    || exports.contains(language.binding_root(&raw))
            })
        {
            return Err(format!(
                "{} prelude conflicts with a builtin binding",
                language.identity().name
            ));
        }
        Ok(())
    }

    pub(in crate::repl) fn pack(
        &self,
        catalog: &CapabilityCatalog,
        mounts: MountId,
    ) -> Option<Vec<u8>> {
        let (builtins, count) = fingerprint(catalog, self.builtins)?;
        if self.sealed || count + self.paths.len() > MAX_BINDINGS {
            return None;
        }
        let mut entries = self
            .paths
            .iter()
            .map(|(path, c)| {
                Entry(
                    path.clone(),
                    c.binding.clone(),
                    c.owner,
                    c.spread,
                    c.shape.to_hex().to_string(),
                    c.reservation.0.clone(),
                    c.reservation.1,
                )
            })
            .collect::<Vec<_>>();
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut bytes = vec![0; MAX_RESERVATIONS];
        let mut out = std::io::Cursor::new(&mut bytes[..]);
        serde_json::to_writer(
            &mut out,
            &Reservations {
                version: VERSION,
                mounts,
                builtins,
                entries,
            },
        )
        .ok()?;
        let len = out.position() as usize;
        bytes.truncate(len);
        bytes.shrink_to_fit();
        Some(bytes)
    }

    /// Validate structural integrity and `MountId` on a clean, HMAC-verified
    /// checkpoint whose runner ABI changed, without requiring the old builtin
    /// catalog fingerprint to still match.
    pub(in crate::repl) fn check_mounts_only(
        bytes: &[u8],
        id: MountId,
    ) -> Result<(), RestoreError> {
        let r = Reservations::parse(bytes)?;
        if r.mounts != id {
            return Err(Mismatch);
        }
        Ok(())
    }

    pub(in crate::repl) fn unpack(
        bytes: &[u8],
        catalog: &CapabilityCatalog,
        language: &dyn GuestLanguage,
        id: MountId,
        rows: &[MountedPrelude],
    ) -> Result<Self, RestoreError> {
        let (r, builtins) = Reservations::decode(bytes, catalog, Some(id))?;
        let mut locks = Self {
            builtins,
            ..Self::default()
        };
        for Entry(path, binding, owner, spread, shape, tool, cost) in r.entries {
            let api_path = path.split('/').map(str::to_owned).collect::<Vec<_>>();
            let fallback = crate::capability::tool_path(&tool).join("/");
            locks.bytes = locks.bytes.checked_add(cost).ok_or(Invalid)?;
            locks.replies += usize::from(owner == Owner::Reply);
            if cost == 0
                || locks.bytes > MAX_CONTRACT_BYTES
                || locks.replies > MAX_REPLY_NAMES
                || !language.admits_path(&api_path)
                || (api_path.len() > 1 && api_path[0] == "tools")
                || (owner == Owner::Reply && (tool != path || api_path.len() < 2))
                || language.binding_key(&api_path) != binding
                || [&path, &binding, &fallback, &tool]
                    .iter()
                    .any(|n| locks.names.contains(*n))
            {
                return Err(Invalid);
            }
            locks
                .names
                .extend([path.clone(), binding.clone(), fallback, tool.clone()]);
            locks.paths.insert(
                path,
                Contract {
                    binding,
                    owner,
                    spread,
                    shape: blake3::Hash::from_hex(shape).map_err(|_| Invalid)?,
                    reservation: (tool, cost),
                },
            );
        }
        // A different current snapshot may itself collide with dormant names.
        // Do not compare its exports with this generation until IDs agree.
        if r.mounts != id {
            return Err(Mismatch);
        }
        Self::check_builtins(catalog, language, rows).map_err(|_| Invalid)?;
        if !locks.reserve_exports(rows, language) {
            return Err(Invalid);
        }
        Ok(locks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::language::{Language, StubLang};
    use crate::sessions::encode_janet_mounts;
    use cant_protocol::runner::PreludeExport;
    use sha2::{Digest, Sha256};

    // The real provider depends on this crate. Model displaced builtins
    // and the two distinct names of every external registration.
    struct Janet;
    impl GuestLanguage for Janet {
        fn identity(&self) -> Language {
            Language {
                id: "janet",
                name: "Janet",
                program_format: "janet",
            }
        }
        fn runner_command(&self) -> Result<crate::runner_process::RunnerCommand, String> {
            unreachable!()
        }
        fn live_namespaces(&self) -> bool {
            true
        }
        fn binding_key(&self, path: &[String]) -> String {
            if path == ["room", "set"] {
                "room/put".into()
            } else if path == ["unix", "request"] || Builtins::BeforeModules.excludes(path) {
                path.join("/")
            } else if path == ["pty", "readUntil"] {
                "pty/read-until".into()
            } else {
                format!("tools/{}", path.join("/"))
            }
        }
        fn raw_binding_key(&self, path: &[String]) -> String {
            path.join("/")
        }
        fn admits_path(&self, path: &[String]) -> bool {
            cant_protocol::runner::is_valid_api_path(path) && path != ["room", "set"]
        }
        fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
            StubLang.project(metas)
        }
        fn source_description(&self) -> &'static str {
            unreachable!()
        }
        fn inputs_description(&self) -> &'static str {
            unreachable!()
        }
        fn format_metadata(&self, _: &Value) -> String {
            unreachable!()
        }
    }

    fn rows(name: &str) -> Vec<MountedPrelude> {
        let mut row = MountedPrelude {
            name: "demo".into(),
            language: "janet".into(),
            preview_kinds: vec![],
            source: format!("(defn {name} [] 1)"),
            sha256: String::new(),
            exports: vec![PreludeExport {
                name: name.into(),
                signature: format!("({name})"),
                doc: None,
            }],
        };
        let content =
            serde_json::to_vec(&(&row.language, &row.preview_kinds, &row.source, &row.exports))
                .unwrap();
        row.sha256 = format!("{:x}", Sha256::digest(content));
        vec![row]
    }
    fn id(rows: &[MountedPrelude]) -> MountId {
        crate::sessions::validate_mounts(Janet.identity(), rows).unwrap();
        encode_janet_mounts(rows).unwrap().0
    }
    fn cap(path: &str, tool: &str) -> Arc<dyn Capability> {
        struct Meta(CapabilityMeta);
        #[async_trait::async_trait]
        impl Capability for Meta {
            fn meta(&self) -> &CapabilityMeta {
                &self.0
            }
            async fn call(
                &self,
                _: &CallContext,
                _: Value,
            ) -> Result<Value, crate::capability::CapabilityError> {
                unreachable!()
            }
        }
        Arc::new(Meta(CapabilityMeta {
            tool_name: tool.into(),
            api_path: path.split('/').map(str::to_owned).collect(),
            description: String::new(),
            params_schema: Value::Null,
            result_schema: Value::Null,
            arguments: Arguments::Inferred,
        }))
    }

    #[test]
    fn exact_set_including_empty_rebuilds_exports_and_dormant_claims() {
        let catalog = CapabilityCatalog::new();
        for original in [vec![], rows("demo/card")] {
            let mut locks = GenerationContracts::default();
            let reply = cap("demo/read", "demo/read");
            assert!(locks.admit(Owner::Reply, reply.meta(), &names(reply.meta(), &Janet), 0));
            assert!(locks.reserve_exports(&original, &Janet));
            let bytes = locks.pack(&catalog, id(&original)).unwrap();
            let restore = |bytes: &[u8], current: &[MountedPrelude]| {
                GenerationContracts::unpack(bytes, &catalog, &Janet, id(current), current)
            };
            let mut restored = restore(&bytes, &original).unwrap();
            assert_eq!(restored.exports, locks.exports);
            assert_eq!(restored.names, locks.names);
            assert_eq!(restored.pack(&catalog, id(&original)).unwrap(), bytes);
            assert!(!restored.admit(
                Owner::Adapter(AdapterScope::Session),
                reply.meta(),
                &names(reply.meta(), &Janet),
                0
            ));
            let other = if original.is_empty() {
                rows("demo/card")
            } else {
                vec![]
            };
            assert!(matches!(restore(&bytes, &other), Err(Mismatch)));
            for name in ["demo/read", "tools/demo/read"] {
                let conflict = rows(name);
                assert!(matches!(restore(&bytes, &conflict), Err(Mismatch)));
                // An authenticated record claiming both meanings is invalid,
                // not a temporary drift in the currently mounted set.
                let conflicting = locks.pack(&catalog, id(&conflict)).unwrap();
                assert!(matches!(restore(&conflicting, &conflict), Err(Invalid)));
            }
        }
    }

    #[test]
    fn previous_worker_keeps_its_exact_catalog_across_repeated_saves() {
        let catalog = CapabilityCatalog::new();
        catalog.register(cap("files/read", "read"));
        let save = |g: &GenerationContracts| g.pack(&catalog, id(&[])).unwrap();
        let previous = save(&GenerationContracts::default());
        let mut claimed = GenerationContracts::default();
        let reply = cap("json/encode", "json/encode");
        assert!(claimed.admit(Owner::Reply, reply.meta(), &names(reply.meta(), &Janet), 1));
        let conflict = save(&claimed);
        for path in ["json/encode", "sqlite/query", "pty/start", "pty/readUntil"] {
            catalog.register(cap(path, path));
        }
        let plan = |mut g| {
            CallCatalog::plan(
                &catalog,
                &StubLang,
                vec![],
                vec![],
                &Snapshot::default(),
                &[],
                std::slice::from_mut(&mut g),
            )
        };
        assert!(catalog.accepts_checkpoint_reservations(&previous));
        assert!(!catalog.accepts_checkpoint_reservations(&conflict));
        let restored =
            GenerationContracts::unpack(&previous, &catalog, &StubLang, id(&[]), &[]).unwrap();
        assert_eq!(save(&restored), previous);
        let old = plan(restored);
        assert_eq!(old.bindings().api_paths, [["files", "read"]]);
        assert!(is_path_disabled(
            &["sqlite".into(), "query".into()],
            &old.disabled_namespaces
        ));
        assert_eq!(
            plan(GenerationContracts::default())
                .bindings()
                .api_paths
                .len(),
            5
        );
        assert_eq!(
            plan(GenerationContracts::unscoped_janet())
                .bindings()
                .api_paths,
            old.bindings().api_paths
        );

        // Not an additive wildcard, even within one of the new namespaces.
        catalog.register(cap("sqlite/other", "other"));
        assert!(!catalog.accepts_checkpoint_reservations(&previous));
    }

    #[test]
    fn data_worker_keeps_read_but_cannot_acquire_read_until() {
        let catalog = CapabilityCatalog::new();
        catalog.register(cap("pty/read", "__cant_pty_read"));
        let save = |g: &GenerationContracts| g.pack(&catalog, id(&[])).unwrap();
        let data = save(&GenerationContracts::default());
        let mut claimed = GenerationContracts::default();
        let alias = cap("demo/read", "pty/read-until");
        assert!(claimed.admit(
            Owner::Adapter(AdapterScope::Session),
            alias.meta(),
            &names(alias.meta(), &Janet),
            1
        ));
        let conflict = save(&claimed);
        catalog.register(cap("pty/readUntil", "__cant_pty_read_until"));
        assert!(!catalog.accepts_checkpoint_reservations(&conflict));
        let current = save(&GenerationContracts::default());
        for (bytes, count) in [(&data, 1), (&current, 2)] {
            assert!(catalog.accepts_checkpoint_reservations(bytes));
            let mut restored =
                GenerationContracts::unpack(bytes, &catalog, &Janet, id(&[]), &[]).unwrap();
            let plan = CallCatalog::plan(
                &catalog,
                &Janet,
                vec![
                    (AdapterScope::Session, alias.clone()),
                    (AdapterScope::Session, cap("demo/other", "pty.readUntil")),
                ],
                vec![],
                &Snapshot::default(),
                &[],
                std::slice::from_mut(&mut restored),
            );
            assert!(plan.extra.is_empty());
            assert_eq!(plan.bindings().api_paths.len(), count);
            assert_eq!(plan.bindings().api_paths[0], ["pty", "read"]);
            assert_eq!(
                is_path_disabled(
                    &["pty".into(), "readUntil".into()],
                    &plan.disabled_namespaces
                ),
                count == 1
            );
            assert_eq!(&save(&restored), bytes);
        }
        catalog.register(cap("pty/other", "other"));
        assert!(!catalog.accepts_checkpoint_reservations(&data));
    }

    #[test]
    fn unix_request_only_appears_in_current_generations() {
        let catalog = CapabilityCatalog::new();
        catalog.register(cap("system/exec", "__cant_system_exec"));
        catalog.register(cap("http/request", "__cant_http_request"));
        let save = |g: &GenerationContracts| g.pack(&catalog, id(&[])).unwrap();
        let base = save(&GenerationContracts::default());
        catalog.register(cap("pty/read", "__cant_pty_read"));
        let data = save(&GenerationContracts::default());
        catalog.register(cap("pty/readUntil", "__cant_pty_read_until"));
        let until = save(&GenerationContracts::default());
        catalog.register(cap("unix/request", "__cant_unix_request"));
        let current = save(&GenerationContracts::default());

        let plan = |locks: &mut GenerationContracts| {
            CallCatalog::plan(
                &catalog,
                &Janet,
                vec![],
                vec![],
                &Snapshot::default(),
                &[],
                std::slice::from_mut(locks),
            )
        };
        let all: Vec<_> = catalog.metas().into_iter().map(|m| m.api_path).collect();
        let unix = all.last().unwrap();
        let unscoped = plan(&mut GenerationContracts::unscoped_janet());
        assert_eq!(unscoped.bindings().api_paths, all[..2]);
        assert!(is_path_disabled(unix, &unscoped.disabled_namespaces));
        for (bytes, count) in [(base, 2), (data, 3), (until, 4), (current, 5)] {
            let mut restored =
                GenerationContracts::unpack(&bytes, &catalog, &Janet, id(&[]), &[]).unwrap();
            let call = plan(&mut restored);
            assert_eq!(call.bindings().api_paths, all[..count]);
            assert_eq!(
                is_path_disabled(unix, &call.disabled_namespaces),
                count < all.len()
            );
            assert_eq!(restored.uses_current_builtins(), count == all.len());
            assert_eq!(save(&restored), bytes);
        }
    }

    #[test]
    fn modules_require_current_builtins_and_their_underlying_permissions() {
        let catalog = CapabilityCatalog::new();
        crate::capabilities::register_builtin_capabilities(&catalog);
        let previous = CapabilityCatalog::new();
        for cap in catalog.list() {
            if cap.meta().api_path[0] != "modules" {
                previous.register(cap);
            }
        }
        let id = id(&[]);
        // A noncolliding older adapter under the same root keeps its claim.
        let mut saved = GenerationContracts::default();
        let external = cap("modules/custom", "modules/custom");
        let m = external.meta();
        assert!(saved.admit(Owner::Reply, m, &names(m, &Janet), previous.list().len()));
        let bytes = saved.pack(&previous, id).unwrap();
        let mut old = GenerationContracts::unpack(&bytes, &catalog, &Janet, id, &[]).unwrap();
        assert!(old.builtins == Builtins::BeforeModules);
        let check = |locks: &mut GenerationContracts, disabled: &[String], visible: &[&str]| {
            let call = CallCatalog::plan(
                &catalog,
                &Janet,
                vec![],
                vec![],
                &Snapshot::default(),
                disabled,
                std::slice::from_mut(locks),
            );
            let paths = call.bindings().api_paths;
            assert!(paths.iter().any(|p| p.as_slice() == ["unix", "request"]));
            for op in MODULE_OPS {
                let path = vec!["modules".into(), op.into()];
                let enabled = visible.contains(&op);
                assert_eq!(paths.contains(&path), enabled, "{disabled:?}: {op}");
                assert_eq!(!is_path_disabled(&path, &call.disabled_namespaces), enabled);
            }
        };
        check(&mut old, &[], &[]);
        assert_eq!(old.pack(&catalog, id).unwrap(), bytes);
        let mut current = GenerationContracts::default();
        check(&mut current, &[], &MODULE_OPS);
        check(
            &mut current,
            &["modules.directory".into()],
            &["save", "read", "list", "discard", "promote"],
        );
        for denied in ["modules", "modules/read", "files.read", "files/list"] {
            check(&mut current, &[denied.into()], &[]);
        }
        check(&mut current, &["files.write".into()], &["read", "list"]);
        check(
            &mut current,
            &["modules.discard".into()],
            &["save", "read", "list", "directory"],
        );
        check(
            &mut current,
            &["modules.save".into()],
            &["read", "list", "directory", "discard", "promote"],
        );
        // A future addition in this namespace is not part of this exception.
        catalog.register(cap("modules/other", "other"));
        assert!(!catalog.accepts_checkpoint_reservations(&bytes));
    }

    #[test]
    fn retired_builtin_spellings_conflict_even_in_offline_preflight() {
        let catalog = CapabilityCatalog::new();
        let aliases = [
            cap("unix/request", "demo"),
            cap("demo/read", "unix/request"),
            cap("demo/read", "unix.request"),
            cap("demo/read", "tools.unix.request"),
            cap("demo/read", "__cant_unix_request"),
            cap("modules/save", "demo"),
            cap("demo/read", "tools.modules.save"),
            cap("demo/read", "__cant_modules_save"),
        ];
        catalog.register(cap("modules/save", "__cant_modules_save"));
        catalog.register(cap("unix/request", "__cant_unix_request"));
        for alias in aliases {
            let mut locks = GenerationContracts::default();
            let m = alias.meta();
            assert!(locks.admit(
                Owner::Adapter(AdapterScope::Session),
                m,
                &names(m, &Janet),
                0
            ));
            let bytes = locks.pack(&CapabilityCatalog::new(), id(&[])).unwrap();
            assert!(!catalog.accepts_checkpoint_reservations(&bytes));
            assert!(matches!(
                GenerationContracts::unpack(&bytes, &catalog, &Janet, id(&[]), &[]),
                Err(Invalid)
            ));
            let plan = CallCatalog::plan(
                &catalog,
                &Janet,
                vec![(AdapterScope::Session, alias)],
                vec![],
                &Snapshot::default(),
                &[],
                &mut [GenerationContracts::unscoped_janet()],
            );
            assert!(plan.extra.is_empty());
        }
    }

    #[test]
    fn unix_request_requires_both_builtin_permissions_for_discovery_and_dispatch() {
        let catalog = CapabilityCatalog::new();
        catalog.register(cap("unix/request", "__cant_unix_request"));
        let unix = catalog.get_by_tool_name("__cant_unix_request").unwrap();
        let path = &unix.meta().api_path;
        let check = |disabled: &[String], visible: bool| {
            for guest in [
                &Janet as &dyn GuestLanguage,
                &crate::language::StubMontyLang,
            ] {
                let call = CallCatalog::plan(
                    &catalog,
                    guest,
                    vec![],
                    vec![],
                    &Snapshot::default(),
                    disabled,
                    &mut [GenerationContracts::default()],
                );
                assert_eq!(
                    call.projection
                        .discovery()
                        .iter()
                        .any(|b| b.meta.api_path == *path),
                    visible
                );
                assert_eq!(!is_path_disabled(path, &call.disabled_namespaces), visible);
            }
        };
        check(&[], false);
        catalog.register(cap("system/exec", "__cant_system_exec"));
        check(&[], false);
        catalog.register(cap("http/request", "__cant_http_request"));
        check(&[], true);
        check(&["system.pipeline".into(), "http.other".into()], true);
        for denied in [
            "system",
            "system.exec",
            "system/exec",
            "http",
            "http.request",
            "http/request",
            "unix",
            "unix.request",
        ] {
            check(&[denied.into()], false);
        }
    }

    #[test]
    fn malformed_record_or_changed_builtins_precede_mount_mismatch() {
        let catalog = CapabilityCatalog::new();
        let mut locks = GenerationContracts::default();
        let reply = cap("demo/read", "demo/read");
        assert!(locks.admit(Owner::Reply, reply.meta(), &names(reply.meta(), &Janet), 0));
        let bytes = locks.pack(&catalog, id(&[])).unwrap();
        let current = rows("demo/card");
        let invalid = |b: &[u8]| {
            matches!(
                GenerationContracts::unpack(b, &catalog, &Janet, id(&current), &current),
                Err(Invalid)
            )
        };
        assert!(invalid(&bytes[1..]));
        assert!(invalid(&vec![0; MAX_RESERVATIONS + 1]));
        for field in ["version", "mounts", "entries", "unexpected"] {
            let mut record: Value = serde_json::from_slice(&bytes).unwrap();
            match field {
                "version" => record[field] = json!(1),
                "mounts" => {
                    record.as_object_mut().unwrap().remove(field);
                }
                "entries" => record[field][0][4] = json!("bad-shape"),
                _ => record[field] = json!(true),
            }
            assert!(invalid(&serde_json::to_vec(&record).unwrap()), "{field}");
        }
        catalog.register(cap("room/set", "room/set"));
        // Mount mismatch still takes precedence over a builtin catalog upgrade so
        // prelude mismatches never auto-reset.
        assert!(matches!(
            GenerationContracts::unpack(&bytes, &catalog, &Janet, id(&current), &current),
            Err(Mismatch)
        ));
        // When mounts match and only the builtin catalog changed, report Upgraded.
        assert!(matches!(
            GenerationContracts::unpack(&bytes, &catalog, &Janet, id(&[]), &[]),
            Err(RestoreError::Upgraded)
        ));
        assert!(GenerationContracts::check_mounts_only(&bytes, id(&[])).is_ok());
        assert!(matches!(
            GenerationContracts::check_mounts_only(&bytes, id(&current)),
            Err(Mismatch)
        ));
        let disabled = CallCatalog::plan(
            &catalog,
            &Janet,
            vec![],
            vec![],
            &Snapshot::default(),
            &["room".into()],
            &mut [GenerationContracts::default()],
        );
        assert!(disabled.bindings().api_paths.is_empty());
        for name in ["room/set", "room/put"] {
            assert!(GenerationContracts::check_builtins(&catalog, &Janet, &rows(name)).is_err());
        }
        assert!(GenerationContracts::check_builtins(&catalog, &Janet, &current).is_ok());
    }

    #[test]
    fn hidden_adapter_still_claims_the_losing_reply() {
        let plan = |claims, mounts, locks: &mut GenerationContracts| {
            CallCatalog::from_registrations(
                &CapabilityCatalog::new(),
                &Janet,
                claims,
                mounts,
                &[],
                std::slice::from_mut(locks),
            )
        };
        let reply = || (Owner::Reply, cap("other/read", "other/read"));
        assert_eq!(
            plan(vec![reply()], vec![], &mut GenerationContracts::default())
                .extra
                .len(),
            1
        );
        for name in ["demo/read", "tools/demo/read"] {
            let mut locks = GenerationContracts::default();
            let claims = || {
                vec![
                    (
                        Owner::Adapter(AdapterScope::Session),
                        cap("demo/read", "other/read"),
                    ),
                    reply(),
                ]
            };
            let live = plan(claims(), vec![], &mut GenerationContracts::default());
            assert_eq!(live.extra.len(), 1);
            assert_eq!(live.extra[0].meta().api_path, ["demo", "read"]);
            let hidden = plan(claims(), rows(name), &mut locks);
            assert!(hidden.extra.is_empty() && hidden.bindings().api_paths.is_empty());
            assert!(hidden.projection.discovery().is_empty());
            assert!(hidden.exact_tools.contains("other/read"));
            assert!(locks.paths.is_empty());
            assert!(locks.reserve_exports(&rows(name), &Janet));
            assert!(plan(claims(), vec![], &mut locks).extra.is_empty());
        }
    }

    #[test]
    fn bounded_pack_does_not_truncate_dormant_contracts() {
        let mut locks = GenerationContracts::default();
        let catalog = CapabilityCatalog::new();
        let id = id(&[]);
        for i in 0..300 {
            let path = format!("demo/f{i}{}", "x".repeat(900));
            let c = cap(&path, &path);
            assert!(locks.admit(
                Owner::Adapter(AdapterScope::Session),
                c.meta(),
                &names(c.meta(), &Janet),
                0
            ));
            if i == 0 {
                assert!(locks.pack(&catalog, id).is_some());
            }
        }
        assert!(locks.pack(&catalog, id).is_none());
        assert_eq!(locks.paths.len(), 300);
    }
}
