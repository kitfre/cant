//! Authority lives here, not in Janet globals or the public spelling of a
//! function. Captured functions may outlive the registration that created them.
use crate::{
    error,
    modules::{Export, Project},
    mounts::Frozen,
    Reply,
};
use cant_host::capabilities::discovery::{Rank, SearchQuery};
use cant_janet_vm::{Binding, Discovery, Origin, Sample, Visible, Vm};
use cant_lang_janet::CheckedBinding;
use cant_protocol::runner::{PreludeExport, ReplOrigin, RunnerReplOp};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io};

enum Owner<'a> {
    Host(&'a CheckedBinding),
    Mounted(&'a str, &'a PreludeExport),
    Native,
}

enum Entry<'a> {
    Binding(&'a Visible, Owner<'a>),
    Module(Export<'a>),
}

impl Entry<'_> {
    fn name(&self) -> &str {
        match self {
            Entry::Binding(item, _) => &item.name,
            Entry::Module(export) => &export.name,
        }
    }
}

#[derive(Default)]
pub struct Registry {
    last: u32,
    live: BTreeMap<u32, CheckedBinding>,
}

impl Registry {
    pub fn reseed(&mut self, vm: &mut Vm, last: u32) -> io::Result<()> {
        // Even an empty first projection must replace the prototype. Only the
        // high-water mark travels; no descriptor is live across workers.
        vm.install(&[]).map_err(io::Error::other)?;
        *self = Self {
            last,
            live: BTreeMap::new(),
        };
        Ok(())
    }

    pub fn high_water(&self) -> u32 {
        self.last
    }

    pub fn sync(&mut self, vm: &mut Vm, checked: Vec<CheckedBinding>) -> io::Result<()> {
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

    pub fn metadata(
        &self,
        vm: &mut Vm,
        mounts: &Frozen,
        project: &Project<'_>,
        op: RunnerReplOp,
    ) -> io::Result<Reply> {
        let inspect = matches!(op, RunnerReplOp::Inspect { .. });
        let (name, query, origin, offset, limit) = match op {
            RunnerReplOp::Describe { name } => (Some(name), None, None, None, None),
            RunnerReplOp::Inspect {
                name,
                origin,
                offset,
                limit,
            } => (name, None, origin, offset, limit),
            RunnerReplOp::Search {
                query,
                origin,
                offset,
                limit,
            } => (None, query, origin, offset, limit),
            RunnerReplOp::Eval { .. } => unreachable!(),
        };
        if name
            .as_deref()
            .is_some_and(|n| n.is_empty() || n.chars().count() > 1024)
            || query.as_deref().is_some_and(|q| q.chars().count() > 4096)
        {
            return Ok(Err(error("JanetError", "Invalid binding name or query")));
        }
        let user_only = origin.map_or(inspect && name.is_none(), |o| o == ReplOrigin::User);
        let show_hint = !inspect
            && !user_only
            && offset.unwrap_or_default() == 0
            && query.as_deref().unwrap_or_default().is_empty();
        let query = SearchQuery::new(query.as_deref().unwrap_or_default());
        let Discovery::Rows(rows) = vm.discover(name.as_deref()).map_err(io::Error::other)? else {
            return Ok(Err(error(
                "JanetError",
                "Discovery limit exceeded; try an exact name",
            )));
        };
        // The VM supplies sorted visible winners, never separate rows for a
        // shadow and its hidden prototype. Check ownership before filtering.
        if rows.windows(2).any(|w| w[0].name >= w[1].name) {
            return Err(io::Error::other("Inconsistent Janet discovery order"));
        }
        let mut matches = Vec::new();
        let mut docs_truncated = false;
        for item in &rows {
            if name.as_ref().is_some_and(|n| n != &item.name) {
                return Err(io::Error::other("Unexpected Janet discovery name"));
            }
            if item.name.chars().count() > 1024 {
                return Ok(Err(error(
                    "JanetError",
                    "Binding name exceeds discovery limit",
                )));
            }
            if let Some(export) = &item.project {
                if !user_only {
                    let export = project.loaded(&item.name, export);
                    if let Some(rank) =
                        query.rank([&item.name], export.doc, &export.signature(), None)
                    {
                        matches.push((rank, Entry::Module(export)));
                    }
                }
                continue;
            }
            let owner = match item.origin {
                Origin::Host(id) => Owner::Host(
                    self.get(id)
                        .filter(|b| b.name() == item.name)
                        .ok_or_else(|| io::Error::other("Inconsistent Janet binding serial"))?,
                ),
                Origin::Mounted => {
                    let (name, export) = mounts.lookup(&item.name)?;
                    Owner::Mounted(name, export)
                }
                Origin::Core | Origin::User { .. } => Owner::Native,
            };
            if user_only && !matches!(item.origin, Origin::User { .. }) {
                continue;
            }
            // This flag covers the entire eligible search space, including
            // nonmatches. Display clipping below never affects matching.
            let (signature, doc, path) = match &owner {
                Owner::Host(b) => (b.signature(), b.doc(), Some(b.path())),
                Owner::Mounted(_, e) => (
                    e.signature.as_str(),
                    e.doc.as_deref().unwrap_or_default(),
                    None,
                ),
                Owner::Native => {
                    let doc = item.doc.as_ref().map_or("", |d| {
                        docs_truncated |= d.truncated || d.invalid;
                        if d.invalid {
                            ""
                        } else {
                            &d.text
                        }
                    });
                    ("", doc, None)
                }
            };
            if let Some(rank) = query.rank([&item.name], doc, signature, path) {
                matches.push((rank, Entry::Binding(item, owner)));
            }
        }
        // Unloaded exports are searchable declarations, not inspectable bindings.
        if !user_only && !inspect {
            for export in project.pending() {
                if name.as_ref().is_some_and(|n| n != &export.name) {
                    continue;
                }
                if let Some(rank) =
                    query.rank([&export.name], export.doc, &export.signature(), None)
                {
                    matches.push((rank, Entry::Module(export)));
                }
            }
        }
        if let Some(name) = name {
            return Ok(match matches.pop() {
                Some((_, entry)) => Ok(row(entry, inspect)),
                None if inspect => {
                    Ok(json!({"name":name,"kind":"missing","type":"unknown","initialized":false}))
                }
                None => Err(error("JanetError", "Unknown binding")),
            });
        }
        // Rank *and* break ties across both sources before applying the offset.
        matches.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.name().cmp(b.1.name())));
        page(
            matches,
            inspect,
            docs_truncated,
            offset.unwrap_or(0),
            limit.unwrap_or(20).clamp(1, 50),
            show_hint.then_some(project),
        )
    }
}

fn page(
    matches: Vec<(Rank, Entry<'_>)>,
    inspect: bool,
    docs_truncated: bool,
    offset: usize,
    limit: usize,
    hint: Option<&Project<'_>>,
) -> io::Result<Reply> {
    let total = matches.len();
    // Reserve the envelope including two usize counts. Charge each escaped
    // JSON row plus its separator; never advance past an omitted row.
    let mut page = json!({});
    let mut remaining = 32 * 1024 - 128;
    if let Some(project) = hint {
        project.hint(&mut page);
        remaining -= serde_json::to_vec(&page)?.len();
    }
    let mut items = Vec::new();
    for (_, entry) in matches.into_iter().skip(offset).take(limit) {
        let value = row(entry, inspect);
        let size = serde_json::to_vec(&value)?.len() + 1;
        if size > remaining {
            if items.is_empty() {
                return Ok(Err(error("JanetError", "Binding exceeds page limit")));
            }
            break;
        }
        remaining -= size;
        items.push(value);
    }
    let next = offset.saturating_add(items.len());
    page["items"] = Value::Array(items);
    page["total"] = total.into();
    page["hasMore"] = (next < total).into();
    page["nextOffset"] = json!((next < total).then_some(next));
    if !inspect && docs_truncated {
        page["docsTruncated"] = true.into();
    }
    Ok(Ok(page))
}

fn row(entry: Entry<'_>, inspect: bool) -> Value {
    let mut row = match entry {
        Entry::Module(export) => export.describe(),
        Entry::Binding(item, owner) => binding(item, owner, inspect),
    };
    clip(&mut row, "signature", 2048);
    clip(&mut row, "doc", 2048);
    row
}

fn binding(item: &Visible, owner: Owner<'_>, inspect: bool) -> Value {
    let mut row = match owner {
        Owner::Host(binding) => binding.describe(),
        Owner::Mounted(mount, export) => {
            let mut row = json!({
                "name":item.name,"kind":"binding","origin":"builtin","initialized":true,
                "provenance":"mounted-prelude","mount":mount,"signature":export.signature,
            });
            if let Some(doc) = &export.doc {
                row["doc"] = json!(doc);
            }
            row
        }
        Owner::Native => {
            let user = matches!(item.origin, Origin::User { .. });
            let mut row = json!({
                "name":item.name,"kind":"binding","initialized":true,
                "origin": if user { "user" } else { "builtin" },
            });
            if let Some(doc) = &item.doc {
                if doc.invalid {
                    row["docInvalid"] = true.into();
                } else {
                    row["doc"] = json!(doc.text);
                }
                if doc.truncated {
                    row["docTruncated"] = true.into();
                }
            }
            if user && inspect {
                preview(&mut row, &item.sample);
                if let Some(bytes) = item.approx_bytes {
                    row["approxBytes"] = json!(bytes);
                }
            }
            row
        }
    };
    row["type"] = item.sample.type_name().into();
    row["shadowsBuiltin"] = matches!(
        item.origin,
        Origin::User {
            shadows_builtin: true
        }
    )
    .into();
    row
}

fn clip(row: &mut Value, field: &str, limit: usize) {
    if let Some(Value::String(text)) = row.get_mut(field) {
        if text.len() > limit {
            text.truncate(text.floor_char_boundary(limit));
            row[format!("{field}Truncated")] = true.into();
        }
    }
}

// Only copied scalars and VM-provided type labels, never arbitrary graphs or
// user-defined printers. This is a preview, not a value for host dispatch.
fn preview(row: &mut Value, sample: &Sample) {
    let text = match sample {
        Sample::Nil => "nil".into(),
        Sample::Null => "cant/null".into(),
        Sample::Bool(x) => x.to_string(),
        Sample::Number(x) => x.to_string(),
        Sample::I64(x) => x.to_string(),
        Sample::U64(x) => x.to_string(),
        Sample::String(p) | Sample::Keyword(p) | Sample::Symbol(p) => {
            if p.truncated {
                row["previewTruncated"] = true.into();
            }
            if p.invalid {
                row["previewInvalid"] = true.into();
                return;
            }
            match sample {
                Sample::String(_) => format!("{:?}", p.text),
                Sample::Keyword(_) => format!(":{}", p.text.escape_debug()),
                _ => p.text.escape_debug().to_string(),
            }
        }
        Sample::Other(ty) => format!("<{ty}>"),
    };
    row["preview"] = text.into();
    clip(row, "preview", 256);
}
