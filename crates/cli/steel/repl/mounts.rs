//! Synchronize source on the existing VM, without replaying user submissions.
use super::*;
use cant_protocol::runner::{MountedPrelude, PreludeExport};
use std::collections::HashSet;

#[derive(Default)]
pub(super) struct Mounts {
    loaded_preludes: BTreeMap<String, String>,
    bindings: BTreeMap<String, Owned>,
    pub(super) preview_kinds: HashSet<String>,
    pub(super) exports: BTreeMap<String, PreludeExport>,
}

#[derive(Default)]
struct Owned {
    globals: Vec<String>,
    macros: Vec<String>,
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
                let owned = self.install_source(p.source)?;
                self.mounts.bindings.insert(p.name, owned);
            }
            self.mounts.preview_kinds.extend(p.preview_kinds);
            self.mounts
                .exports
                .extend(p.exports.into_iter().map(|e| (e.name.clone(), e)));
        }
        self.mounts.loaded_preludes = next;
        Ok(())
    }

    fn install_source(&mut self, source: String) -> SteelResult<Owned> {
        // Keep earlier user definitions authoritative on collisions. Steel's
        // compiled closures continue referring to their lexical global slots.
        let before: BTreeMap<_, _> = self
            .engine
            .readable_globals(0)
            .iter()
            .filter_map(|id| {
                let name = id.resolve();
                Some((
                    name.to_string(),
                    (
                        self.current_slot(name)?,
                        self.engine.extract_value(name).ok(),
                    ),
                ))
            })
            .collect();
        let macros = self.engine.in_scope_macros().clone();
        self.engine.compile_and_run_raw_program(source)?;
        let mut owned = Owned::default();
        for id in self.engine.readable_globals(0) {
            let name = id.resolve();
            let Some(slot) = self.current_slot(name) else {
                continue;
            };
            if let Some((previous, value)) = before.get(name) {
                if slot != *previous {
                    let Some(value) = value else { continue };
                    let builtin = self.baseline_slots.get(name) == Some(previous);
                    self.engine.register_value(name, value.clone());
                    if builtin {
                        self.baseline_slots
                            .insert(name.into(), self.current_slot(name).unwrap());
                    }
                }
                continue;
            }
            let value = self.engine.extract_value(name)?;
            self.baseline_slots.insert(name.into(), slot);
            self.baseline.insert(name.into(), value);
            owned.globals.push(name.into());
        }
        for (id, m) in self.engine.in_scope_macros_mut().iter_mut() {
            if let Some(previous) = macros.get(id) {
                if previous.span() != m.span() {
                    *m = previous.clone();
                }
            } else {
                let name = id.resolve().to_string();
                self.baseline_macros
                    .insert(name.clone(), format!("{:?}", m.span()));
                owned.macros.push(name);
            }
        }
        Ok(owned)
    }

    fn retire(&mut self, owned: Owned) -> SteelResult<()> {
        for name in owned.globals {
            let value = self.engine.extract_value(&name).ok();
            if self.runtime_origin(&name, value.as_ref()).0 == "builtin" {
                // Steel 0.8 has no single-name remove. Shadow then roll back
                // just that symbol: rollback drops the name, not prior slots
                // captured by existing closures. Recycled slots precede appends.
                let checkpoint = self.engine.environment_offset();
                let len = self.engine.globals().len();
                while self.engine.globals().len() == len {
                    self.engine.register_value(&name, SteelVal::Void);
                }
                self.engine.rollback_to_checkpoint(checkpoint)?;
            }
            self.baseline.remove(&name);
            self.baseline_slots.remove(&name);
        }
        let mut macros = self.engine.in_scope_macros_mut();
        for name in owned.macros {
            let id = name.as_str().into();
            let span = self.baseline_macros.remove(&name);
            if macros
                .get(&id)
                .is_some_and(|m| span == Some(format!("{:?}", m.span())))
            {
                macros.remove(&id);
            }
        }
        Ok(())
    }
}
