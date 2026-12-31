//! Never dispatch by a bare Python name: Monty also suspends for calls to
//! unknown globals. Only injected callables carry a non-identifier route.
use crate::{
    image::CheckpointMeta,
    mounts::{self, MountedRoleMeta},
    records::Records,
    sdk,
    vm::Vm,
};
use cant_host::language::MountNames;
use cant_lang_monty::{validate_sdk_paths, MontyBinding, BUILTINS};
use cant_protocol::runner::RunnerUsage;
use cant_protocol::runner::{Bindings, MountedPrelude, DEFAULT_MAX_PROTOCOL_BYTES};
use monty_types::{BuiltinsFunctions, MontyObject, NamedValues};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

const PRIVATE: &[&str] = &[
    "__cant_id",
    "__cant_locals",
    "__cant_names",
    "__cant_state",
    "_cant_sdk",
    "_cant_bank",
    "_cant_pin",
    "_cant_check",
    "_cant_calls",
    "_cant_types",
    "_cant_literal",
    "_cant_root",
    "_cant_make",
    "_cant_helpers",
    "_cant_restore",
    "_cant_to_wire",
    "_cant_inputs",
    "_cant_empty",
    "_cant_getattr",
];

pub fn reserved() -> BTreeSet<String> {
    BUILTINS
        .iter()
        .copied()
        .chain(PRIVATE.iter().copied())
        .chain(["cant", "inputs", "results"])
        .map(String::from)
        .collect()
}

// Inject the actual builtins each time: the guest can shadow id/locals. Only
// names and identities cross this boundary, not an unbounded copy of globals.
pub fn globals(vm: &mut Vm, mut inject: NamedValues) -> io::Result<BTreeMap<String, String>> {
    inject.push(
        "__cant_locals",
        MontyObject::builtin_function(BuiltinsFunctions::Locals),
    );
    inject.push(
        "__cant_id",
        MontyObject::builtin_function(BuiltinsFunctions::Id),
    );
    let map = vm.isolated(
        "{k: __cant_id(v) for k, v in __cant_locals().items()}",
        inject,
    )?;
    let mut globals = BTreeMap::new();
    for (key, id) in map
        .as_ref()
        .pairs()
        .ok_or_else(|| io::Error::other("Invalid namespace"))?
    {
        let name = key
            .as_str()
            .ok_or_else(|| io::Error::other("Invalid name"))?;
        if !PRIVATE.contains(&name) {
            globals.insert(name.into(), id.to_string());
        }
    }
    Ok(globals)
}

fn descriptors(bindings: Bindings) -> io::Result<BTreeMap<String, MontyBinding>> {
    let paths: BTreeSet<_> = bindings.api_paths.iter().collect();
    let spread: BTreeSet<_> = bindings.spread_api_paths.iter().collect();
    let mut seen = BTreeSet::new();
    let mut names = BTreeMap::new();
    let descriptors: Option<Vec<MontyBinding>> =
        serde_json::from_value(bindings.language_bindings)?;
    let descriptors = descriptors.unwrap_or_default();
    validate_sdk_paths(&descriptors).map_err(io::Error::other)?;
    for binding in descriptors {
        binding
            .validate(spread.contains(&binding.path))
            .map_err(io::Error::other)?;
        if !seen.insert(binding.path.clone())
            || names.insert(binding.name.clone(), binding).is_some()
        {
            return Err(io::Error::other("Reserved or duplicate Monty binding"));
        }
    }
    if paths.len() > 4096
        || paths.len() != bindings.api_paths.len()
        || !spread.is_subset(&paths)
        || !paths.iter().copied().eq(seen.iter())
    {
        return Err(io::Error::other("Invalid Monty binding snapshot"));
    }
    Ok(names)
}

// Checked descriptors always have at least two safe identifier components.
fn root(name: &str) -> &str {
    name.split_once('.').expect("validated SDK name").0
}

#[derive(Default)]
pub struct Registry {
    pub mounts: Vec<MountedPrelude>,
    pub routes: BTreeMap<String, MontyBinding>,
    pub baseline: BTreeMap<String, String>,
    mounted_roles: Vec<MountedRoleMeta>,
    pub(super) sdk: sdk::Sdk,
    pub modules: crate::modules::Modules,
    serial: u64,
    // A refused refresh still revokes methods. Republish their roots on retry.
    dirty: BTreeSet<String>,
    active_bytes: BTreeMap<String, usize>,
}

impl Registry {
    pub fn records(&self) -> &Records {
        &self.sdk.records
    }

    pub fn records_mut(&mut self) -> &mut Records {
        &mut self.sdk.records
    }

    pub fn owns(&self, name: &str, globals: &BTreeMap<String, String>) -> bool {
        self.baseline
            .get(name)
            .is_some_and(|id| globals.get(name) == Some(id))
    }

    pub fn mounted_members(&self, vm: &mut Vm) -> io::Result<BTreeSet<String>> {
        if self.mounts.is_empty() {
            return Ok(BTreeSet::new());
        }
        mounts::owned(vm, &self.sdk.pin)
    }

    pub fn owns_to_wire(&self, vm: &mut Vm) -> io::Result<bool> {
        self.sdk.owns_to_wire(vm)
    }

    /// Fresh durable admission: install SDK and mounted preludes once on a pristine VM.
    pub fn init_fresh(&mut self, vm: &mut Vm, mounts: Vec<MountedPrelude>) -> io::Result<()> {
        self.sdk = sdk::install(vm)?;
        self.mounted_roles = mounts::install(
            vm,
            &mounts,
            BTreeSet::new(),
            &mut self.sdk.records,
            Some(&self.sdk.pin),
        )?;
        self.mounts = mounts;
        self.baseline = globals(vm, NamedValues::new())?;
        Ok(())
    }

    /// Durable cold-restore: rebuild host registry state from an already-restored
    /// `MontyRepl` without re-executing SDK or mounted prelude source.
    pub fn restore_from_checkpoint(
        &mut self,
        vm: &mut Vm,
        mounts: Vec<MountedPrelude>,
        meta: CheckpointMeta,
        serial: u32,
    ) -> io::Result<()> {
        self.sdk = sdk::restore(vm, meta.pin, &meta.mounted_roles)?;
        self.mounts = mounts;
        self.mounted_roles = meta.mounted_roles;
        self.baseline = meta.baseline;
        self.modules = meta.modules;
        self.serial = serial as u64;
        self.routes.clear();
        self.active_bytes.clear();
        // Force refresh of previously published SDK namespace roots on first sync
        // so any newly disabled capabilities are withdrawn cleanly.
        self.dirty = meta.active_roots.into_iter().collect();
        Ok(())
    }

    pub fn checkpoint_meta(&self, usage: RunnerUsage) -> CheckpointMeta {
        let active_roots: BTreeSet<String> = self
            .active_bytes
            .keys()
            .chain(self.dirty.iter())
            .cloned()
            .collect();
        CheckpointMeta {
            pin: self.sdk.pin.clone(),
            baseline: self.baseline.clone(),
            modules: self.modules.clone(),
            mounted_roles: self.mounted_roles.clone(),
            active_roots: active_roots.into_iter().collect(),
            usage,
        }
    }

    pub fn high_water(&self) -> io::Result<u32> {
        u32::try_from(self.serial)
            .ok()
            .filter(|&n| n <= i32::MAX as u32)
            .ok_or_else(|| io::Error::other("Monty binding serial exhausted"))
    }

    pub fn user_global_names(&self, vm: &mut Vm) -> io::Result<Vec<String>> {
        let current = globals(vm, NamedValues::new())?;
        Ok(current
            .into_iter()
            .filter(|(name, id)| {
                self.baseline.get(name) != Some(id) && !self.modules.owns(name, id)
            })
            .map(|(name, _)| name)
            .collect())
    }

    /// Some(message) refuses this submission without executing it or losing the VM.
    pub fn sync(
        &mut self,
        vm: &mut Vm,
        bindings: Bindings,
        mounts: Vec<MountedPrelude>,
    ) -> io::Result<Option<String>> {
        let mut next = descriptors(bindings)?;
        if self.baseline.is_empty() {
            self.init_fresh(vm, mounts)?;
        } else if self.mounts != mounts {
            return Err(io::Error::other("Monty mounts changed; reset workspace"));
        }
        // A frozen mount wins even if an older parent sends a conflicting root.
        let mounted: BTreeSet<_> = self
            .mounts
            .iter()
            .flat_map(|m| {
                m.exports
                    .iter()
                    .flat_map(|e| MountNames::Qualified.globals(&e.name))
            })
            .collect();
        next.retain(|name, _| !mounted.contains(root(name)));

        self.refresh(vm, next, DEFAULT_MAX_PROTOCOL_BYTES)
    }

    fn refresh(
        &mut self,
        vm: &mut Vm,
        mut next: BTreeMap<String, MontyBinding>,
        limit: usize,
    ) -> io::Result<Option<String>> {
        // Revoke before testing for additions. An alias retains only its
        // original serial, including across otherwise identical reattaches.
        self.routes.retain(|_, b| {
            if next.get(&b.name) == Some(b) {
                next.remove(&b.name);
                true
            } else {
                self.dirty.insert(root(&b.name).to_owned());
                false
            }
        });
        // An adapter can appear after an import, including across a cold
        // restore. Refuse the submission before installing a conflicting SDK
        // root; prior routes have already been revoked above.
        if let Some(method) = next.keys().find(|name| self.modules.contains(root(name))) {
            let name = root(method);
            return Ok(Some(format!(
                "Capability {method} conflicts with loaded module {name}; disable the conflicting adapter before continuing."
            )));
        }
        if next.is_empty() && self.dirty.is_empty() {
            return Ok(None);
        }
        let current = globals(vm, NamedValues::new())?;
        let mut groups = BTreeMap::<String, Vec<(&str, &MontyBinding)>>::new();
        for name in &self.dirty {
            groups.insert(name.clone(), Vec::new());
        }
        let mut added = BTreeMap::new();
        for (name, binding) in next {
            if self.serial >= i32::MAX as u64 {
                return Err(io::Error::other("Monty binding serial exhausted"));
            }
            self.serial += 1;
            groups.entry(root(&name).to_owned()).or_default();
            added.insert(format!("cant:{}:{name}", self.serial), binding);
        }
        // Rebuild affected roots with unchanged sibling routes. Retiring the
        // last leaf publishes an empty namespace (Monty has no del statement).
        for (route, binding) in self.routes.iter().chain(&added) {
            if let Some(methods) = groups.get_mut(root(&binding.name)) {
                methods.push((route, binding));
            }
        }
        // A compact descriptor can expand into much larger declarations. Check
        // the whole refresh before publishing a single namespace or new route.
        // Charge untouched roots as well. Otherwise incremental growth could
        // exceed the cost of publishing an empty namespace for every root,
        // leaving no way to withdraw all methods on a subsequent refresh.
        let mut total = self
            .active_bytes
            .iter()
            .filter(|(name, _)| !groups.contains_key(*name))
            .map(|(_, size)| size)
            .sum::<usize>();
        let mut prepared = Vec::new();
        for (name, methods) in groups {
            let prebind = !current.contains_key(&name) || self.owns(&name, &current);
            let (source, charge) = match self.sdk.prepare(&name, &methods, prebind) {
                Ok(prepared) => prepared,
                Err(reason) => return Ok(Some(reason)),
            };
            total += charge;
            if total > limit {
                return Ok(Some(format!(
                    "Monty namespace refresh exceeds {limit} bytes"
                )));
            }
            prepared.push((name, methods, source, charge));
        }
        for (name, methods, source, charge) in prepared {
            let id = self.sdk.publish(vm, &source, &methods)?;
            if methods.is_empty() {
                self.active_bytes.remove(&name);
            } else {
                self.active_bytes.insert(name.clone(), charge);
            }
            self.baseline.insert(name, id);
        }
        self.routes.append(&mut added);
        self.dirty.clear();
        Ok(None)
    }
}

#[test]
fn incremental_catalog_growth_cannot_prevent_complete_withdrawal() {
    use cant_host::{
        capability::{Arguments, CapabilityMeta},
        language::GuestLanguage,
    };
    use cant_lang_monty::MontyLanguage;
    use serde_json::Value;

    let catalog = |count| {
        let metas = (0..count)
            .map(|i| CapabilityMeta {
                tool_name: format!("demo{i}.save"),
                api_path: vec![format!("demo{i}"), "save".into()],
                description: String::new(),
                params_schema: Value::Null,
                result_schema: Value::Null,
                arguments: Arguments::Inferred,
            })
            .collect();
        let methods: Vec<MontyBinding> =
            serde_json::from_value(MontyLanguage::default().project(metas).descriptors()).unwrap();
        assert_eq!(methods.len(), count);
        methods.into_iter().map(|b| (b.name.clone(), b)).collect()
    };
    let mut vm = Vm::new();
    let mut registry = Registry {
        sdk: sdk::install(&mut vm).unwrap(),
        ..Registry::default()
    };
    assert_eq!(
        registry
            .refresh(&mut vm, catalog(1), DEFAULT_MAX_PROTOCOL_BYTES)
            .unwrap(),
        None
    );
    let limit = 2 * registry.active_bytes["demo0"];
    assert_eq!(registry.refresh(&mut vm, catalog(2), limit).unwrap(), None);
    vm.isolated("keep = 42", NamedValues::new()).unwrap();
    assert!(registry
        .refresh(&mut vm, catalog(3), limit)
        .unwrap()
        .is_some());
    assert_eq!(registry.routes.len(), 2);
    assert_eq!(
        registry.refresh(&mut vm, BTreeMap::new(), limit).unwrap(),
        None
    );
    assert!(registry.routes.is_empty() && registry.active_bytes.is_empty());
    vm.isolated("assert not hasattr(demo0, 'save') and not hasattr(demo1, 'save')\nassert 'demo2' not in locals() and keep == 42", NamedValues::new()).unwrap();
}
