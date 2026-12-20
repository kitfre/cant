//! Never dispatch by a bare Python name: Monty also suspends for calls to
//! unknown globals. Only injected callables carry a non-identifier route.
use crate::{bridge::HELPERS, mounts, sdk, values, vm::Vm};
use cant_lang_monty::{MontyBinding, BUILTINS};
use cant_protocol::runner::{Bindings, MountedPrelude};
use monty_types::{BuiltinsFunctions, MontyObject, NamedValues};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

const PRIVATE: [&str; 8] = [
    "__cant_id",
    "__cant_locals",
    "__cant_names",
    "__cant_state",
    "_cant_sdk",
    "_cant_read",
    "_cant_dataclass",
    "_cant_Files",
];

pub fn reserved() -> BTreeSet<String> {
    BUILTINS
        .iter()
        .copied()
        .chain(PRIVATE)
        .chain(HELPERS.map(|(name, _)| name))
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
    let reserved = reserved();
    let descriptors: Option<Vec<MontyBinding>> =
        serde_json::from_value(bindings.language_bindings)?;
    for binding in descriptors.unwrap_or_default() {
        binding
            .validate(spread.contains(&binding.path))
            .map_err(io::Error::other)?;
        if !seen.insert(binding.path.clone())
            || reserved.contains(&binding.name)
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

#[derive(Default)]
pub struct Registry {
    pub mounts: Vec<MountedPrelude>,
    pub routes: BTreeMap<String, MontyBinding>,
    pub baseline: BTreeMap<String, String>,
    // Includes retired names, so re-adding does not resurrect the old route.
    installed: BTreeSet<String>,
    serial: u64,
}

impl Registry {
    pub fn sync(
        &mut self,
        vm: &mut Vm,
        bindings: Bindings,
        mounts: Vec<MountedPrelude>,
    ) -> io::Result<()> {
        let mut next = descriptors(bindings)?;
        let mut inject = NamedValues::new();
        if self.baseline.is_empty() {
            values::register_file_read(&sdk::install(vm)?)?;
            // Mounts win even if an older parent sends a colliding adapter.
            mounts::install(vm, &mounts, BTreeSet::new())?;
            self.mounts = mounts;
            for (name, _) in HELPERS {
                inject.push(name, MontyObject::function(format!("local:{name}"), None));
            }
            vm.isolated(values::RESULT_HELPERS, inject)?;
            self.baseline = globals(vm, NamedValues::new())?;
            inject = NamedValues::new();
        } else if self.mounts != mounts {
            return Err(io::Error::other("Monty mounts changed; reset workspace"));
        }
        self.routes.retain(|_, b| {
            if next.get(&b.name) == Some(b) {
                next.remove(&b.name);
                true
            } else {
                false
            }
        });
        if next.is_empty() {
            return Ok(());
        }
        let current = globals(vm, NamedValues::new())?;
        let can_bind = |name: &str| {
            !current.contains_key(name)
                || (self.installed.contains(name) && current.get(name) == self.baseline.get(name))
        };
        let prebind = can_bind("files")
            && !next.contains_key("files")
            && !self.routes.values().any(|b| b.name == "files");
        let mut added = Vec::new();
        for (name, binding) in next {
            let read = binding.path == ["files", "read"];
            if !read && !can_bind(&name) {
                // Additions must never overwrite an existing user binding.
                continue;
            }
            self.serial += 1;
            let route = format!("cant:{}:{name}", self.serial);
            if read {
                sdk::bind(vm, &route, prebind)?;
                if prebind {
                    added.push("files".to_owned());
                }
            }
            if can_bind(&name) {
                inject.push(&name, MontyObject::function(&route, None));
                added.push(name);
            }
            self.routes.insert(route, binding);
        }
        // A removed external object can remain in aliases; its route is dead.
        let current = globals(vm, inject)?;
        for name in added {
            self.baseline.insert(name.clone(), current[&name].clone());
            self.installed.insert(name);
        }
        Ok(())
    }
}
