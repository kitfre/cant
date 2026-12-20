//! Authority lives here, not in Janet globals or the public spelling of a
//! function. Captured functions may outlive the registration that created them.
use crate::{error, Reply};
use cant_janet_vm::{Binding, Lookup, Vm};
use cant_lang_janet::{validate_snapshot, CheckedBinding};
use cant_protocol::runner::{Bindings, ReplOrigin, RunnerReplOp};
use serde_json::json;
use std::{collections::BTreeMap, io};

#[derive(Default)]
pub struct Registry {
    last: u32,
    live: BTreeMap<u32, CheckedBinding>,
}

impl Registry {
    pub fn sync(&mut self, vm: &mut Vm, snapshot: &Bindings) -> io::Result<()> {
        let checked = validate_snapshot(snapshot).map_err(io::Error::other)?;
        let old: BTreeMap<_, _> = self
            .live
            .iter()
            .map(|(&id, b)| (b.name(), (id, b)))
            .collect();
        let mut next = BTreeMap::new();
        for binding in checked {
            // Equality covers the complete descriptor, including host incarnation.
            // Never recycle a slot after a gap, even for identical metadata.
            let serial = match old.get(binding.name()) {
                Some(&(id, previous)) if previous == &binding => id,
                _ => {
                    if self.last == i32::MAX as u32 {
                        return Err(io::Error::other("Janet binding serial exhausted"));
                    }
                    self.last += 1;
                    self.last
                }
            };
            next.insert(serial, binding);
        }
        if next != self.live {
            let bindings: Vec<_> = next
                .iter()
                .map(|(&serial, b)| Binding {
                    serial,
                    name: b.name(),
                    doc: b.doc(),
                })
                .collect();
            // A failed install discards the worker; never evaluate a partial plan.
            vm.install(&bindings).map_err(io::Error::other)?;
            self.live = next;
        }
        Ok(())
    }

    pub fn get(&self, serial: u32) -> Option<&CheckedBinding> {
        self.live.get(&serial)
    }

    pub fn metadata(&self, vm: &mut Vm, op: RunnerReplOp) -> io::Result<Reply> {
        let (query, offset, limit) = match op {
            RunnerReplOp::Describe { name } => {
                return Ok(match vm.lookup(&name).map_err(io::Error::other)? {
                    Lookup::Host(id) => self
                        .get(id)
                        .filter(|b| b.name() == name)
                        .map(CheckedBinding::describe)
                        .ok_or_else(|| error("JanetError", "Unknown binding")),
                    Lookup::User { doc } => {
                        Ok(json!({"name":name, "origin":"user", "kind":"binding", "doc":doc}))
                    }
                    Lookup::Core { doc } => {
                        Ok(json!({"name":name, "origin":"builtin", "kind":"binding", "doc":doc}))
                    }
                    Lookup::Missing => Err(error("JanetError", "Unknown binding")),
                });
            }
            RunnerReplOp::Search {
                query,
                origin: None | Some(ReplOrigin::All),
                offset,
                limit,
            } => (
                query.unwrap_or_default().to_lowercase(),
                offset.unwrap_or(0),
                limit.unwrap_or(20).clamp(1, 50),
            ),
            _ => {
                return Ok(Err(error(
                    "JanetError",
                    "Only catalog search and exact describe are supported",
                )))
            }
        };
        let mut matches = Vec::new();
        for (&id, b) in &self.live {
            if (b.name().to_lowercase().contains(&query) || b.doc().to_lowercase().contains(&query))
                && matches!(vm.lookup(b.name()).map_err(io::Error::other)?, Lookup::Host(serial) if serial == id)
            {
                matches.push(b);
            }
        }
        matches.sort_unstable_by_key(|b| b.name());
        let total = matches.len();
        let items: Vec<_> = matches
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(CheckedBinding::describe)
            .collect();
        let next = offset + items.len();
        Ok(Ok(
            json!({"items":items,"total":total,"hasMore":next<total,"nextOffset":(next<total).then_some(next)}),
        ))
    }
}
