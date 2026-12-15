//! Synchronize source on the existing VM without replaying user submissions.
use super::*;
use cant_protocol::runner::{MountedPrelude, PreludeExport};
use std::collections::{HashMap, HashSet};
use steel::{
    parser::{expander::SteelMacro, interner::InternedString},
    steel_vm::engine::GlobalCheckpoint,
};

#[derive(Default, Clone)]
pub(super) struct Mounts {
    loaded_preludes: BTreeMap<String, String>,
    bindings: BTreeMap<String, Owned>,
    pub(super) preview_kinds: HashSet<String>,
    pub(super) exports: BTreeMap<String, PreludeExport>,
}

#[derive(Default, Clone)]
struct Owned {
    globals: HashSet<String>,
    macros: HashSet<String>,
}

impl Owned {
    fn contains(&self, name: &str) -> bool {
        self.globals.contains(name) || self.macros.contains(name)
    }
}

// Engine::clone shares the compiler. Capture the actual symbol table, including
// hidden helpers, recycled slots and names reserved by failed submissions.
struct Checkpoint {
    offset: GlobalCheckpoint,
    globals: HashMap<InternedString, (usize, Option<SteelVal>)>,
    macros: HashMap<InternedString, SteelMacro>,
}

impl Checkpoint {
    fn capture(engine: &Engine) -> Self {
        let symbols = engine.symbol_map().map().clone();
        Self {
            offset: engine.environment_offset(),
            globals: symbols
                .into_iter()
                .map(|(id, slot)| (id, (slot, engine.extract_value(id.resolve()).ok())))
                .collect(),
            macros: engine
                .in_scope_macros()
                .iter()
                .map(|(id, m)| (*id, m.clone()))
                .collect(),
        }
    }

    fn occupied(&self, id: &InternedString) -> bool {
        self.macros.contains_key(id) || matches!(self.globals.get(id), Some((_, Some(_))))
    }

    fn restore(self, workspace: &mut Workspace) -> SteelResult<()> {
        let engine = &mut workspace.engine;
        engine.rollback_to_checkpoint(self.offset)?;
        // Steel's rollback only truncates appended slots. Recycled slots and
        // shadowed names require explicit cleanup and re-registration.
        let symbols = engine.symbol_map().map().clone();
        for (id, slot) in &symbols {
            match self.globals.get(id) {
                None => unbind(engine, id.resolve())?,
                Some((old, None)) if old != slot => unbind(engine, id.resolve())?,
                _ => (),
            }
        }
        for (id, (slot, old)) in self.globals {
            let Some(value) = old else { continue };
            let name = id.resolve();
            if symbols.get(&id) == Some(&slot) {
                if engine
                    .extract_value(name)
                    .is_ok_and(|v| !same_identity(&v, &value))
                {
                    engine.update_value(name, value);
                }
            } else {
                engine.register_value(name, value);
                if workspace.baseline_slots.get(name) == Some(&slot) {
                    workspace
                        .baseline_slots
                        .insert(name.into(), engine.symbol_map().get(&id)?);
                }
            }
        }
        let mut macros = engine.in_scope_macros_mut();
        macros.clear();
        macros.extend(self.macros);
        Ok(())
    }
}

// Steel 0.8 has no single-name remove. Shadow then roll back just that
// symbol, leaving prior slots captured by closures intact. Recycled slots
// precede appends; only an append can be removed with rollback.
fn unbind(engine: &mut Engine, name: &str) -> SteelResult<()> {
    let checkpoint = engine.environment_offset();
    let len = engine.globals().len();
    while engine.globals().len() == len {
        engine.register_value(name, SteelVal::Void);
    }
    engine.rollback_to_checkpoint(checkpoint)
}

/// The same definition delta drives sandbox validation, computation and
/// live ownership. A reservation set makes collisions errors; only live
/// workspaces omit it, because they can have additional user shadows.
fn install_source(
    engine: &mut Engine,
    source: String,
    reserved: Option<&HashSet<String>>,
) -> SteelResult<Owned> {
    let before = Checkpoint::capture(engine);
    engine.compile_and_run_raw_program(source)?;
    let mut owned = Owned::default();
    let collision = |id: &InternedString| -> SteelResult<bool> {
        let occupied = before.occupied(id);
        if let Some(reserved) = reserved {
            let name = id.resolve();
            if occupied || reserved.contains(name) || name.starts_with("tools.") {
                return Err(json::error("Reserved or duplicate prelude definition"));
            }
        }
        Ok(occupied)
    };
    let symbols = engine.symbol_map().map().clone();
    for (id, slot) in symbols {
        let name = id.resolve();
        let old = before.globals.get(&id);
        if let Some((previous, Some(value))) = old {
            if *previous == slot {
                // A prelude may introduce bindings, not mutate existing ones.
                if compare_identity(value, &engine.extract_value(name)?) == Some(false) {
                    return Err(json::error("Prelude changed an existing binding"));
                }
                continue;
            }
        }
        let Ok(value) = engine.extract_value(name) else {
            continue;
        };
        if collision(&id)? {
            if let Some((_, Some(previous))) = old {
                engine.register_value(name, previous.clone());
            } else {
                unbind(engine, name)?;
            }
        } else {
            if compare_identity(&value, &value).is_none() {
                return Err(json::error("Cannot track opaque prelude binding"));
            }
            owned.globals.insert(name.into());
        }
    }
    let mut macros = engine.in_scope_macros_mut();
    let ids: Vec<_> = macros.keys().copied().collect();
    for id in ids {
        let old = before.macros.get(&id);
        if old.is_some_and(|m| m.span() == macros[&id].span()) {
            continue;
        }
        if collision(&id)? {
            macros.remove(&id);
        } else {
            owned.macros.insert(id.resolve().into());
        }
    }
    // Restore overridden syntax-rules, including entries removed by a
    // same-named value definition. Captured spans include their source IDs.
    macros.extend(before.macros);
    Ok(owned)
}

#[cfg(target_os = "linux")]
pub(crate) fn install_checked(
    engine: &mut Engine,
    p: MountedPrelude,
    reserved: &HashSet<String>,
) -> SteelResult<()> {
    if p.source.len() > cant_protocol::runner::MAX_PRELUDE_SOURCE_BYTES || p.language != "steel" {
        return Err(json::error("Invalid prelude"));
    }
    let owned = install_source(engine, p.source, Some(reserved))?;
    if p.exports.iter().any(|e| !owned.contains(&e.name)) {
        return Err(json::error("Missing prelude export"));
    }
    Ok(())
}

impl Workspace {
    pub(super) fn synchronize(&mut self, preludes: Vec<MountedPrelude>) -> SteelResult<()> {
        let next: BTreeMap<_, _> = preludes
            .iter()
            .map(|p| (p.name.clone(), p.sha256.clone()))
            .collect();
        if next == self.mounts.loaded_preludes {
            return Ok(());
        }
        let checkpoint = Checkpoint::capture(&self.engine);
        let previous = (
            self.mounts.clone(),
            self.baseline.clone(),
            self.baseline_slots.clone(),
            self.baseline_macros.clone(),
        );
        if let Err(error) = self.apply_mounts(preludes, next) {
            (
                self.mounts,
                self.baseline,
                self.baseline_slots,
                self.baseline_macros,
            ) = previous;
            checkpoint.restore(self)?;
            return Err(error);
        }
        Ok(())
    }

    fn apply_mounts(
        &mut self,
        preludes: Vec<MountedPrelude>,
        next: BTreeMap<String, String>,
    ) -> SteelResult<()> {
        for (name, owned) in std::mem::take(&mut self.mounts.bindings) {
            if self.mounts.loaded_preludes.get(&name) == next.get(&name) {
                self.mounts.bindings.insert(name, owned);
            } else {
                self.retire(owned)?;
            }
        }
        self.mounts.preview_kinds.clear();
        self.mounts.exports.clear();
        for p in preludes {
            if !self.mounts.bindings.contains_key(&p.name) {
                let owned = install_source(&mut self.engine, p.source, None)?;
                for name in &owned.globals {
                    self.baseline_slots.insert(
                        name.clone(),
                        self.engine.symbol_map().get(&name.as_str().into())?,
                    );
                    self.baseline
                        .insert(name.clone(), self.engine.extract_value(name)?);
                }
                let macros = self.engine.in_scope_macros();
                for name in &owned.macros {
                    self.baseline_macros
                        .insert(name.clone(), macros[&name.as_str().into()].span());
                }
                self.mounts.bindings.insert(p.name.clone(), owned);
            }
            let owned = &self.mounts.bindings[&p.name];
            self.mounts.preview_kinds.extend(p.preview_kinds);
            self.mounts.exports.extend(
                p.exports
                    .into_iter()
                    .filter(|e| owned.contains(&e.name))
                    .map(|e| (e.name.clone(), e)),
            );
        }
        self.mounts.loaded_preludes = next;
        Ok(())
    }

    fn retire(&mut self, owned: Owned) -> SteelResult<()> {
        for name in owned.globals {
            let value = self.engine.extract_value(&name).ok();
            if self.runtime_origin(&name, value.as_ref()).0 == "builtin" {
                unbind(&mut self.engine, &name)?;
            }
            self.baseline.remove(&name);
            self.baseline_slots.remove(&name);
        }
        let mut macros = self.engine.in_scope_macros_mut();
        for name in owned.macros {
            let id = name.as_str().into();
            let span = self.baseline_macros.remove(&name);
            if macros.get(&id).is_some_and(|m| span == Some(m.span())) {
                macros.remove(&id);
            }
        }
        Ok(())
    }
}
