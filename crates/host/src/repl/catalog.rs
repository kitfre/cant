//! A guest procedure retains its path and argument encoder for the whole
//! generation. Reserve their meaning, never a socket or a capability object.
use super::*;
use crate::capability::is_path_disabled;
use crate::sessions::reply_routes::Snapshot;
use cant_protocol::daemon::AdapterScope;
use std::collections::HashSet;

const MAX_BINDINGS: usize = 4096;
const MAX_REPLY_NAMES: usize = 64;
const MAX_CONTRACT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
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
}

#[derive(Clone, Default)]
pub(super) struct GenerationContracts {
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

impl GenerationContracts {
    // Steel adds host procedures before synchronizing mounts, and can keep old
    // slots after unmount. Never reuse a native name in either direction within
    // a generation. Ordinary mount refreshes don't invalidate host procedures.
    pub(super) fn reserve_exports(
        &mut self,
        mounts: &[cant_protocol::runner::MountedPrelude],
    ) -> bool {
        self.exports.extend(
            mounts
                .iter()
                .flat_map(|p| p.exports.iter().map(|e| e.name.clone())),
        );
        self.exports.len() <= MAX_BINDINGS
            && self
                .paths
                .values()
                .all(|c| !self.exports.contains(&c.binding))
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

pub(super) struct CallCatalog {
    pub(super) installed: WorkspaceCatalog,
    pub(super) preludes: Vec<cant_protocol::runner::MountedPrelude>,
    pub(super) extra: Vec<Arc<dyn Capability>>,
    pub(super) exact_tools: HashSet<String>,
    pub(super) projection: Arc<dyn BindingPlan>,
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
        let version = catalog.version();
        let mut metas = catalog.metas();
        let fixed: HashSet<_> = metas.iter().flat_map(|m| names(m, language)).collect();
        metas.retain(|m| !is_path_disabled(&m.api_path, disabled));
        let installed = WorkspaceCatalog {
            version,
            visible: metas.iter().map(|m| m.api_path.clone()).collect(),
        };
        let builtins = metas.len();
        let mut extra = Vec::new();
        // A mounted export owns its name for both guests.
        // Reserve them before admitting dynamic adapters or reply routes, using
        // exactly the snapshot sent with Execute (also for tool discovery).
        let reserved: HashSet<_> = preludes
            .iter()
            .flat_map(|p| p.exports.iter().map(|e| e.name.as_str()))
            .collect();
        // Two fresh paths that normalize alike would both project as dotted.
        // Don't let their ordering choose a native winner. A previously
        // reserved path can still return without changing its spelling.
        let mut spellings = HashMap::new();
        let mut claimed = HashSet::new();
        for (_, cap) in &adapters {
            // Exact tools precede path fallback, even when policy, the ledger
            // or a later filter withholds that tool. Replies name their own path.
            let fallback = crate::capability::tool_path(&cap.meta().tool_name);
            if fallback != cap.meta().api_path {
                claimed.insert(fallback);
            }
            *spellings
                .entry(language.binding_key(&cap.meta().api_path))
                .or_insert(0) += 1;
        }
        let candidates = adapters
            .into_iter()
            .map(|(scope, cap)| (Owner::Adapter(scope), cap))
            .chain(reply.capabilities().map(|cap| (Owner::Reply, cap)));
        let mut paths = HashSet::new();
        let mut tools = HashSet::new();
        for (owner, cap) in candidates {
            let m = cap.meta();
            let keys = names(m, language);
            let [path, binding, _] = &keys;
            // Don't promote a losing reply when the winning adapter is hidden.
            if !paths.insert(path.clone())
                || !tools.insert(m.tool_name.clone())
                || claimed.contains(&m.api_path)
                || (m.api_path.len() > 1 && m.api_path[0] == "tools")
                || reserved.contains(binding.as_str())
                || is_path_disabled(&m.api_path, disabled)
                || keys.iter().any(|k| fixed.contains(k))
            {
                continue;
            }
            let ambiguous = spellings.get(binding).is_some_and(|n| *n > 1);
            let mut accepted = true;
            for generation in &mut *generations {
                accepted &= (!ambiguous || generation.paths.contains_key(path))
                    && generation.admit(owner, m, &keys, builtins);
            }
            if accepted {
                metas.push(m.clone());
                extra.push(cap);
            }
        }
        Self {
            installed,
            preludes,
            extra,
            exact_tools: tools,
            projection: language.project(metas),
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
            steel_positional: None,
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
                hub.scoped_capabilities(Some("demo")),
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
            steel_positional: None,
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
        assert_eq!(fresh.bytes - g.bytes, br#""steel":{"positional":[]}"#.len());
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
