//! A guest procedure retains its path and argument encoder for the whole
//! generation. Reserve their meaning, never a socket or a capability object.
mod durable;
use super::*;
use crate::capability::is_path_disabled;
use crate::language::MountNames;
use crate::sessions::reply_routes::Snapshot;
use cant_protocol::daemon::AdapterScope;
use std::collections::HashSet;

const MODULE_OPS: [&str; 6] = ["save", "read", "list", "directory", "discard", "promote"];
const MAX_BINDINGS: usize = 4096;
const MAX_REPLY_NAMES: usize = 64;
const MAX_CONTRACT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
enum Owner {
    Adapter(AdapterScope),
    Reply,
}

#[derive(Clone, PartialEq, Eq)]
struct Contract {
    binding: String,
    owner: Owner,
    spread: bool,
    shape: blake3::Hash,
    reservation: (String, usize),
}

// A saved image runs on its exact worker. Older workers validate descriptors
// against the builtins compiled into them, even for calls the user never makes.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Builtins {
    #[default]
    Current,
    BeforeModules,
    BeforeUnix,
    BeforeReadUntil,
    BeforeDataTools,
}

impl Builtins {
    fn excludes(self, path: &[String]) -> bool {
        let [ns, op] = path else { return false };
        match (ns.as_str(), op.as_str()) {
            ("modules", op) if MODULE_OPS.contains(&op) => self != Self::Current,
            ("unix", "request") => !matches!(self, Self::Current | Self::BeforeModules),
            ("pty", "readUntil") => matches!(self, Self::BeforeReadUntil | Self::BeforeDataTools),
            ("json", "encode" | "decode")
            | ("sqlite", "query" | "backup")
            | ("pty", "start" | "send" | "read" | "resize" | "close") => {
                self == Self::BeforeDataTools
            }
            _ => false,
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct GenerationContracts {
    builtins: Builtins,
    paths: HashMap<String, Contract>,
    exports: HashSet<String>,
    names: HashSet<String>,
    bytes: usize,
    replies: usize,
    pub(super) sealed: bool,
}

// Tool/raw try an exact tool first, then interpret its spelling as a path.
// Reserve both directions, including tools.foo.bar, so an absent tool can't
// silently fall through to a different procedure (or vice versa).
fn names(meta: &CapabilityMeta, language: &dyn GuestLanguage) -> [String; 3] {
    [
        meta.api_path.join("/"),
        language.binding_key(&meta.api_path),
        crate::capability::tool_path(&meta.tool_name).join("/"),
    ]
}

fn export_globals<'a>(
    language: &dyn GuestLanguage,
    mounts: &'a [cant_protocol::runner::MountedPrelude],
) -> impl Iterator<Item = &'a str> {
    let names = language.identity().mount_names();
    mounts
        .iter()
        .flat_map(|p| &p.exports)
        .flat_map(move |e| names.globals(&e.name))
}

impl GenerationContracts {
    // ToolInfo has no authenticated workspace. Advertise the intersection of
    // supported Janet generations, never assume a saved image is current.
    pub(super) fn unscoped_janet() -> Self {
        Self {
            builtins: Builtins::BeforeDataTools,
            ..Self::default()
        }
    }

    // Legacy runners may add host procedures before synchronizing mounts, and can keep old
    // slots after unmount. Never reuse a native name in either direction within
    // a generation. Ordinary mount refreshes don't invalidate host procedures.
    pub(super) fn reserve_exports(
        &mut self,
        mounts: &[cant_protocol::runner::MountedPrelude],
        language: &dyn GuestLanguage,
    ) -> bool {
        self.exports
            .extend(export_globals(language, mounts).map(str::to_owned));
        let exact = language.identity().mounts() == Some(MountNames::Exact);
        self.exports.len() <= crate::language::MAX_MOUNT_GLOBALS
            && self.paths.iter().all(|(path, c)| {
                !self.exports.contains(language.binding_root(&c.binding))
                    && !(exact && self.exports.contains(path))
            })
    }

    fn admit(
        &mut self,
        owner: Owner,
        meta: &CapabilityMeta,
        names: &[String; 3],
        builtins: usize,
    ) -> bool {
        let Ok(shape) = crate::adapter::contract_bytes(meta) else {
            return false;
        };
        let contract = Contract {
            binding: names[1].clone(),
            owner,
            spread: meta.arguments == Arguments::Spread,
            shape: blake3::hash(&shape),
            reservation: (meta.tool_name.clone(), shape.len()),
        };
        if let Some(previous) = self.paths.get(&names[0]) {
            return *previous == contract;
        }
        // Only one path can ever occupy a normalized name. Thus additions and
        // removals can't flip an installed native binding to/from dotted fallback.
        if self.sealed
            || self.paths.len() + builtins >= MAX_BINDINGS
            || self.bytes + shape.len() > MAX_CONTRACT_BYTES
            || (owner == Owner::Reply && self.replies >= MAX_REPLY_NAMES)
            || names.iter().any(|n| self.names.contains(n))
        {
            return false;
        }
        self.bytes += shape.len();
        self.replies += usize::from(owner == Owner::Reply);
        self.names.extend(names.iter().cloned());
        self.paths.insert(names[0].clone(), contract);
        true
    }
}

#[derive(PartialEq, Eq)]
pub(super) struct WorkspaceCatalog {
    version: u64,
    visible: Vec<Vec<String>>,
}

impl WorkspaceCatalog {
    pub(super) fn requires_reset(&self, next: &Self, refresh: bool) -> bool {
        self.version != next.version || (!refresh && self.visible != next.visible)
    }
}

// A dotted leaf cannot also be a namespace. Look in both directions without
// expanding every namespace into a separate set of owned strings.
fn prefix_conflict(names: &BTreeMap<String, usize>, leaf: &str) -> bool {
    let prefix = format!("{leaf}.");
    leaf.match_indices('.')
        .any(|(i, _)| names.contains_key(&leaf[..i]))
        || names
            .range(prefix.clone()..)
            .next()
            .is_some_and(|(key, _)| key.starts_with(&prefix))
}

pub(super) struct CallCatalog {
    pub(super) installed: WorkspaceCatalog,
    pub(super) preludes: Vec<cant_protocol::runner::MountedPrelude>,
    pub(super) extra: Vec<Arc<dyn Capability>>,
    pub(super) exact_tools: HashSet<String>,
    pub(super) projection: Arc<dyn BindingPlan>,
    pub(super) disabled_namespaces: Vec<String>,
}

// Only the visible builtin copies, before adapters and reply routes join them.
// Native doc and capability discovery must describe the same launch constraints.
fn describe_launch_builtin(meta: &mut CapabilityMeta, language: Language) {
    let [namespace, method] = meta.api_path.as_slice() else {
        return;
    };
    let Some((channel, drivers)) = language.launch_help() else {
        return;
    };
    let mut field = |name: &str, text: &str| {
        if let Some(Value::String(description)) = meta
            .params_schema
            .get_mut("properties")
            .and_then(|p| p.get_mut(name))
            .and_then(|p| p.get_mut("description"))
        {
            *description = text.into();
        }
    };
    match (namespace.as_str(), method.as_str()) {
        ("sessions", "start") => {
            meta.description = format!("Start a managed interactive session. {drivers} Supply an accessible, absolute, canonical cwd. Child sessions require an explicit room via {channel}.");
            field("driver", drivers);
            field("cwd", "Accessible, absolute, canonical working directory.");
            field(
                "channel",
                "Room ID or #room name. Required for a child session.",
            );
        }
        ("ctx", "branch") => {
            meta.description = format!("Start a managed child from your context checkpoint. {drivers} Pass {channel} unless inheriting the current session's room.");
            field(
                "driver",
                &format!("{drivers} Defaults to the current session or worker driver."),
            );
            field(
                "cwd",
                "Accessible, absolute, canonical working directory. Defaults to the current cwd.",
            );
            field(
                "channel",
                "Required room. Defaults to the current room if present.",
            );
        }
        ("sessions", "setModel") if language.integration().managed == Managed::Primary => {
            meta.description =
                "Switch the model of a managed Pi or Antigravity session. A live session resumes with the new model; a detached session changes on wake.".into();
            field("sessionId", "Session ID whose model to switch.");
            field("driver", "Omit or use \"pi\" or \"agy\".");
        }
        ("agents", "start" | "run") => {
            meta.description.push_str(" Requires a one-shot worker driver. Pi workers are unavailable with durable REPL checkpoints.");
            field(
                "driver",
                "One-shot worker driver ID. Defaults to the workspace driver. Pi is not available.",
            );
        }
        _ => (),
    }
}

impl CallCatalog {
    pub(super) fn bindings(&self) -> Bindings {
        let metas = self.projection.metas();
        Bindings {
            api_paths: metas.iter().map(|m| m.api_path.clone()).collect(),
            spread_api_paths: metas
                .iter()
                .filter(|m| m.arguments == Arguments::Spread)
                .map(|m| m.api_path.clone())
                .collect(),
            language_bindings: self.projection.descriptors(),
        }
    }

    // Plan on private copies. Session-only discovery intersects the plans for
    // every cwd; only bind_catalog commits a plan to a live generation.
    pub(super) fn plan(
        catalog: &CapabilityCatalog,
        language: &dyn GuestLanguage,
        adapters: Vec<(AdapterScope, Arc<dyn Capability>)>,
        preludes: Vec<cant_protocol::runner::MountedPrelude>,
        reply: &Snapshot,
        disabled: &[String],
        generations: &mut [GenerationContracts],
    ) -> Self {
        let registrations: Vec<_> = adapters
            .into_iter()
            .map(|(scope, cap)| (Owner::Adapter(scope), cap))
            .chain(reply.capabilities().map(|cap| (Owner::Reply, cap)))
            .collect();
        Self::from_registrations(
            catalog,
            language,
            registrations,
            preludes,
            disabled,
            generations,
        )
    }

    fn from_registrations(
        catalog: &CapabilityCatalog,
        language: &dyn GuestLanguage,
        registrations: Vec<(Owner, Arc<dyn Capability>)>,
        preludes: Vec<cant_protocol::runner::MountedPrelude>,
        disabled: &[String],
        generations: &mut [GenerationContracts],
    ) -> Self {
        let version = catalog.version();
        let mut metas = catalog.metas();
        let live = language.live_namespaces();
        let total_builtins = metas.len();
        let mut fixed: HashSet<_> = metas.iter().flat_map(|m| names(m, language)).collect();
        // A re-enabled builtin must still fit and own its entire spelling. Count
        // fresh candidates, and reserve prefixes even for dormant leaves.
        let mut spellings = BTreeMap::new();
        if live {
            for m in &metas {
                let raw = language.raw_binding_key(&m.api_path);
                fixed.insert(raw.clone());
                fixed.insert(m.tool_name.clone());
                spellings.insert(raw, 0);
                spellings.insert(language.binding_key(&m.api_path), 0);
            }
            for generation in generations.iter() {
                for contract in generation.paths.values() {
                    spellings.insert(contract.binding.clone(), 0);
                }
            }
        }
        // Keep all fixed spellings reserved. Use the same restrictions for
        // discovery and host dispatch, including raw/exact tool calls.
        let mut disabled_namespaces = disabled.to_vec();
        disabled_namespaces.extend(
            metas
                .iter()
                .filter(|m| generations.iter().any(|g| g.builtins.excludes(&m.api_path)))
                .map(CapabilityMeta::public_name),
        );
        // Resolve prerequisites against builtins only, before adapters join.
        // Apply them to dispatch as well as the visible guest bindings.
        let guest = language.identity();
        let enabled = |path: [&str; 2]| {
            metas
                .iter()
                .any(|m| m.api_path == path && !is_path_disabled(&m.api_path, &disabled_namespaces))
        };
        let drafts = modules::extension(guest).is_some()
            && enabled(["modules", "read"])
            && enabled(["files", "read"])
            && enabled(["files", "list"]);
        let write = enabled(["files", "write"]);
        let discard = enabled(["modules", "discard"]);
        if enabled(["unix", "request"])
            && !(enabled(["system", "exec"]) && enabled(["http", "request"]))
        {
            disabled_namespaces.push("unix.request".into());
        }
        for op in MODULE_OPS {
            if !drafts
                || (!write && !matches!(op, "read" | "list"))
                || (op == "promote" && !discard)
            {
                disabled_namespaces.push(format!("modules.{op}"));
            }
        }
        let disabled = &disabled_namespaces;
        metas.retain(|m| !is_path_disabled(&m.api_path, disabled));
        let exact = guest.mounts() == Some(MountNames::Exact);
        for meta in &mut metas {
            describe_launch_builtin(meta, guest);
        }
        let installed = WorkspaceCatalog {
            version,
            visible: metas.iter().map(|m| m.api_path.clone()).collect(),
        };
        let builtins = if live { total_builtins } else { metas.len() };
        let mut incarnations = HashMap::new();
        let mut extra = Vec::new();
        // Janet's exact symbols reserve both the raw slash path and the
        // projected name (e.g. demo/read and tools/demo/read).
        // Reserve them before admitting dynamic adapters or reply routes, using
        // exactly the snapshot sent with Execute (also for tool discovery).
        let reserved: HashSet<_> = export_globals(language, &preludes).collect();
        // Don't promote a losing reply when the winning adapter is hidden.
        // Count normalized names before filtering by policy, so two new names
        // cannot change meaning as their visibility or ordering changes.
        let mut claims = crate::adapter::Claims::default();
        let candidates: Vec<_> = registrations
            .iter()
            .filter_map(|(owner, cap)| {
                let m = cap.meta();
                if !claims.register(m) || !language.admits_path(&m.api_path) {
                    return None;
                }
                let keys = names(m, language);
                if live || *owner != Owner::Reply {
                    *spellings.entry(keys[1].clone()).or_default() += 1;
                }
                Some((*owner, cap, keys))
            })
            .collect();
        for (owner, cap, keys) in candidates {
            let m = cap.meta();
            let [path, binding, _] = &keys;
            if claims.fallbacks.contains(&m.api_path)
                || (m.api_path.len() > 1 && m.api_path[0] == "tools")
                || reserved.contains(language.binding_root(binding))
                || (exact
                    && (reserved.contains(path.as_str())
                        || generations
                            .iter()
                            .any(|g| g.exports.contains(path) || g.exports.contains(binding))))
                || is_path_disabled(&m.api_path, disabled)
                || keys.iter().any(|k| fixed.contains(k))
            {
                continue;
            }
            // Discovery accepts exact tool names as well as SDK names. A
            // disabled or retired SDK spelling must not fall through to a
            // different tool, even if its wire path has a different spelling.
            let ambiguous = spellings.get(binding).is_some_and(|n| *n > 1)
                || (live
                    && (prefix_conflict(&spellings, binding)
                        || (m.tool_name != *binding
                            && (spellings.contains_key(&m.tool_name)
                                || claims.tools.contains(binding.as_str())))));
            let mut accepted = true;
            for generation in &mut *generations {
                accepted &= (!ambiguous || generation.paths.contains_key(path))
                    && generation.admit(owner, m, &keys, builtins);
            }
            if accepted {
                if live {
                    // Reserve the inverse direction too: a future SDK leaf
                    // cannot take over an exact tool spelling.
                    for generation in &mut *generations {
                        generation.names.insert(m.tool_name.clone());
                    }
                    incarnations.insert(m.api_path.clone(), cap.incarnation());
                }
                metas.push(m.clone());
                extra.push(Arc::clone(cap));
            }
        }
        Self {
            installed,
            preludes,
            extra,
            exact_tools: claims.tools.into_iter().map(str::to_owned).collect(),
            projection: language.project_live(metas, &incarnations),
            disabled_namespaces,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::language::StubLang;

    const LOCAL: Owner = Owner::Adapter(AdapterScope::Session);

    fn reserve(g: &mut GenerationContracts, owner: Owner, path: &str, tool: &str) -> bool {
        let meta = CapabilityMeta {
            tool_name: tool.into(),
            api_path: vec!["demo".into(), path.into()],
            description: String::new(),
            params_schema: Value::Null,
            result_schema: Value::Null,
            arguments: Arguments::Inferred,
        };
        g.admit(owner, &meta, &names(&meta, &StubLang), 1)
    }

    #[test]
    fn janet_launch_help_changes_only_builtin_description_text() {
        let catalog = CapabilityCatalog::new();
        crate::capabilities::register_builtin_capabilities(&catalog);
        let mut changed = Vec::new();
        for mut meta in catalog.metas() {
            let mut expected = meta.clone();
            describe_launch_builtin(&mut meta, crate::language::TEST_JANET);
            if meta == expected {
                continue;
            }
            let name = meta.public_name();
            let prose = format!("{} {}", meta.description, meta.params_schema);
            for stale in ["codex", "headless"] {
                assert!(!prose.contains(stale), "{name}: {prose}");
            }
            let fields = &meta.params_schema["properties"];
            let help = |field: &str| fields[field]["description"].as_str().unwrap();
            match name.as_str() {
                "sessions.start" | "ctx.branch" => {
                    assert!(
                        help("driver").contains("\"pi\"") && help("driver").contains("\"agy\"")
                    );
                    assert!(help("cwd").contains("canonical"));
                    assert!(help("channel").contains("Required"));
                }
                "agents.start" | "agents.run" => {
                    assert!(meta.description.contains("Pi workers are unavailable"));
                    assert!(help("driver").contains("Pi is not available"));
                }
                _ => (),
            }
            // Allow only existing prose to differ, not a new schema field.
            expected.description.clone_from(&meta.description);
            for (key, field) in expected.params_schema["properties"]
                .as_object_mut()
                .unwrap()
            {
                if let Some(Value::String(description)) = field.get_mut("description") {
                    *description = help(key).into();
                }
            }
            assert_eq!(meta, expected);
            changed.push(name);
        }
        changed.sort();
        assert_eq!(
            changed,
            [
                "agents.run",
                "agents.start",
                "ctx.branch",
                "sessions.setModel",
                "sessions.start"
            ]
        );
    }

    #[test]
    fn live_visibility_never_masks_a_builtin_version_change() {
        let mut catalog = WorkspaceCatalog {
            version: 1,
            visible: vec![vec!["demo".into()]],
        };
        let hidden = WorkspaceCatalog {
            version: 1,
            visible: vec![],
        };
        assert!(catalog.requires_reset(&hidden, false));
        assert!(!catalog.requires_reset(&hidden, true));
        catalog.version += 1;
        assert!(hidden.requires_reset(&catalog, true));
    }

    #[test]
    fn frozen_mount_exports_withhold_dynamic_routes_from_discovery_and_execution() {
        use cant_protocol::runner::{MountedPrelude, PreludeExport};
        let hub = AdapterHub::new();
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let spec = cant_protocol::daemon::ExternalCapabilitySpec {
            tool_name: "demo_save".into(),
            api_path: vec!["demo_save".into()],
            description: "Save".into(),
            params_schema: json!({}),
            result_schema: json!({}),
            positional: None,
        };
        let (_adapter, rejected) = hub.attach(
            "client".into(),
            "demo".into(),
            AdapterScope::Session,
            false,
            None,
            vec![spec],
            tx,
        );
        assert!(rejected.is_empty());
        let plan = |mounts| {
            CallCatalog::plan(
                &CapabilityCatalog::new(),
                &StubLang,
                hub.scoped_registrations(Some("demo")),
                mounts,
                &Snapshot::default(),
                &[],
                &mut [GenerationContracts::default()],
            )
        };
        assert_eq!(plan(vec![]).extra.len(), 1);
        let mounted = plan(vec![MountedPrelude {
            name: "demo".into(),
            language: "monty".into(),
            source: "def demo_save(): return 42".into(),
            preview_kinds: vec![],
            sha256: "first".into(),
            exports: vec![PreludeExport {
                name: "demo_save".into(),
                signature: "demo_save()".into(),
                doc: None,
            }],
        }]);
        assert!(mounted.extra.is_empty());
        assert!(mounted.projection.discovery().is_empty());
        assert!(mounted.bindings().api_paths.is_empty());
    }

    #[test]
    fn equivalent_renderings_do_not_erase_external_owner_or_input_identity() {
        let mut g = GenerationContracts::default();
        let mut meta = CapabilityMeta::from(cant_protocol::daemon::ExternalCapabilitySpec {
            tool_name: "demo/run".into(),
            api_path: vec!["demo".into(), "run".into()],
            description: String::new(),
            params_schema: json!({"type":"object", "properties":{}}),
            result_schema: Value::Null,
            positional: None,
        });
        let names = names(&meta, &StubLang);
        assert!(g.admit(Owner::Reply, &meta, &names, 0));
        assert_eq!(
            g.bytes,
            br#"["demo/run",["demo","run"],{"properties":{},"type":"object"},{}]"#.len()
        );
        assert!(!g.admit(LOCAL, &meta, &names, 0));
        meta.arguments = Arguments::positional(&[]);
        assert!(!g.admit(Owner::Reply, &meta, &names, 0));
        let mut fresh = GenerationContracts::default();
        assert!(fresh.admit(LOCAL, &meta, &names, 0));
        assert_eq!(fresh.bytes - g.bytes, br#""positional":[]"#.len());
    }

    #[test]
    fn sealed_or_full_generations_only_revive_exact_contracts() {
        let mut g = GenerationContracts::default();
        assert!(reserve(&mut g, LOCAL, "one", "demo/two"));
        assert!(!reserve(&mut g, LOCAL, "two", "new"));
        assert!(!reserve(&mut g, LOCAL, "new", "tools.demo.one"));
        assert!(!reserve(
            &mut g,
            Owner::Adapter(AdapterScope::Global),
            "one",
            "demo/two"
        ));
        let mut sealed = g.clone();
        sealed.sealed = true;
        assert!(!reserve(&mut sealed, LOCAL, "new", "new"));
        assert!(reserve(&mut sealed, LOCAL, "one", "demo/two"));
        g.bytes = MAX_CONTRACT_BYTES;
        assert!(!reserve(&mut g, LOCAL, "new", "new"));
        assert!(reserve(&mut g, LOCAL, "one", "demo/two"));
    }

    #[test]
    fn churn_counts_retired_paths_and_builtins_without_eviction() {
        let mut g = GenerationContracts::default();
        for i in 0..MAX_BINDINGS - 1 {
            let owner = if i < MAX_REPLY_NAMES {
                Owner::Reply
            } else {
                LOCAL
            };
            assert!(reserve(
                &mut g,
                owner,
                &format!("op{i}"),
                &format!("demo/op{i}")
            ));
            if i == MAX_REPLY_NAMES {
                assert!(!reserve(&mut g, Owner::Reply, "more", "demo/more"));
            }
        }
        assert!(!reserve(&mut g, LOCAL, "more", "demo/more"));
        assert!(reserve(&mut g, Owner::Reply, "op0", "demo/op0"));
    }
}
