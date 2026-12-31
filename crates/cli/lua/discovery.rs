//! Catalog metadata is per Execute. Loaded module provenance comes only
//! from the image, never from a newer file on disk.
use crate::{error, Reply};
use cant_host::capabilities::discovery::SearchQuery;
use cant_lang_lua::{reserved, Call};
use cant_lua_vm::{Module, Vm};
use cant_protocol::runner::{
    is_valid_module_name, ModuleOrigin, ModuleSource, MountedPrelude, ReplOrigin, RunnerReplOp,
    MAX_MODULES, MAX_MODULES_BYTES, MAX_MODULE_SOURCE_BYTES,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::LazyLock,
};

struct Candidate<'a> {
    record: &'a ModuleSource,
    provenance: String,
}
#[derive(Default)]
pub struct Project<'a>(BTreeMap<&'a str, Candidate<'a>>);
impl<'a> Project<'a> {
    pub fn install(
        vm: &mut Vm,
        records: &'a [ModuleSource],
        calls: &[Call],
        mounts: &[MountedPrelude],
    ) -> io::Result<Self> {
        let mut project = Self::default();
        for origin in [
            ModuleOrigin::Repo,
            ModuleOrigin::Global,
            ModuleOrigin::Workspace,
        ] {
            let group = records.iter().filter(|r| r.origin == origin);
            if group.clone().count() > MAX_MODULES
                || group.map(|r| r.source.len()).sum::<usize>() > MAX_MODULES_BYTES
            {
                return Err(io::Error::other("Lua module budget"));
            }
        }
        if !records.is_empty() {
            let globals: BTreeMap<_, _> = vm
                .inspect()
                .map_err(io::Error::other)?
                .into_iter()
                .map(|r| (r.name, r.module.is_some()))
                .collect();
            for record in records {
                let name = record.name.as_str();
                if !is_valid_module_name(name)
                    || reserved(name)
                    || matches!(name, "tools" | "modules" | "host_json")
                    || globals.get(name) == Some(&false)
                    || record.source.len() > MAX_MODULE_SOURCE_BYTES
                    || records.iter().filter(|r| r.name == name).count() != 1
                    || (!globals.contains_key(name)
                        && calls.iter().any(|c| c.name.split('.').next() == Some(name)))
                    || mounts
                        .iter()
                        .flat_map(|m| &m.exports)
                        .any(|e| e.name.split('.').next() == Some(name))
                {
                    continue;
                }
                let origin = match record.origin {
                    ModuleOrigin::Repo => "repo",
                    ModuleOrigin::Global => "global",
                    ModuleOrigin::Workspace => "workspace",
                };
                project.0.insert(
                    name,
                    Candidate {
                        record,
                        provenance: format!("{origin}:{:x}", Sha256::digest(&record.source)),
                    },
                );
            }
        }
        vm.set_modules(
            &project
                .0
                .values()
                .map(|c| Module {
                    name: &c.record.name,
                    source: &c.record.source,
                    provenance: &c.provenance,
                })
                .collect::<Vec<_>>(),
        )
        .map_err(io::Error::other)?;
        Ok(project)
    }
    pub fn hint(&self, value: &mut Value) {
        for (origin, key) in [
            (ModuleOrigin::Repo, "projectNames"),
            (ModuleOrigin::Global, "globalNames"),
            (ModuleOrigin::Workspace, "workspaceNames"),
        ] {
            let names: Vec<_> = self
                .0
                .values()
                .filter(|c| c.record.origin == origin)
                .map(|c| &c.record.name)
                .collect();
            if !names.is_empty() {
                value[key] = json!(names)
            }
        }
    }
    fn module_row(&self, module: &str, export: &str, provenance: &str, loaded: bool) -> Value {
        let (origin, hash) = provenance.split_once(':').unwrap_or_default();
        let path = match origin {
            "repo" => format!(".agents/modules/lua/{module}.lua"),
            "global" => format!("~/.agents/modules/lua/{module}.lua"),
            _ => format!("workspace:{module}"),
        };
        let mut row = json!({
            "name":format!("{module}.{export}"),
            "signature":format!("{module}.{export}(...)"),
            "module":module,
            "origin":origin,
            "provenance":"module",
            "type":"function",
            "kind":"binding",
            "initialized":loaded,
            "loaded":loaded,
            "path":path,
            "sha256":hash,
            "import":format!("cant.import('{module}')")
        });
        if loaded
            && self
                .0
                .get(module)
                .is_none_or(|c| c.provenance != provenance)
        {
            row["stale"] = true.into();
            if let Some(c) = self.0.get(module) {
                let (o, h) = c.provenance.split_once(':').unwrap();
                row["availableOrigin"] = o.into();
                row["availableSha256"] = h.into();
            }
        }
        row
    }
    pub fn metadata(
        &self,
        vm: &mut Vm,
        calls: &[Call],
        mounts: &[MountedPrelude],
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
            _ => unreachable!(),
        };
        let user = origin.map_or(inspect && name.is_none(), |o| o == ReplOrigin::User);
        let query = query.unwrap_or_default();
        let rank = SearchQuery::new(&query);
        let mut rows = vec![];
        let mut add = |mut row: Value, path: Option<&[String]>| {
            let key = row["name"].as_str().unwrap();
            if name.as_deref().is_some_and(|s| s != key) {
                return;
            }
            if let Some(score) = rank.rank(
                [key],
                row["doc"].as_str().unwrap_or_default(),
                row["signature"].as_str().unwrap_or_default(),
                path,
            ) {
                for field in ["doc", "signature"] {
                    if let Some(text) = row[field].as_str() {
                        if text.len() > 2048 {
                            row[field] = text[..text.floor_char_boundary(2048)].into();
                        }
                    }
                }
                rows.push((score, row));
            }
        };
        let mut occupied = BTreeSet::new();
        let visible = vm.inspect().map_err(io::Error::other)?;
        for v in &visible {
            occupied.insert(v.name.as_str());
            if let Some(m) = &v.module {
                if !user {
                    for export in &m.exports {
                        add(self.module_row(&v.name, export, &m.provenance, true), None);
                    }
                }
                continue;
            }
            add(
                json!({
                    "name":v.name,
                    "kind":"binding",
                    "origin":"user",
                    "initialized":true,
                    "type":v.ty,
                    "approxBytes":v.approx_bytes
                }),
                None,
            );
        }
        if !user {
            for c in calls {
                // Mirror the VM: roots shadowed by USER are not callable this turn.
                if occupied.contains(c.name.split('.').next().unwrap()) {
                    continue;
                }
                add(
                    json!({
                        "name":c.name,
                        "kind":"binding",
                        "origin":"builtin",
                        "type":"function",
                        "provenance":"capability-catalog",
                        "initialized":true,
                        "signature":c.signature,
                        "doc":c.doc
                    }),
                    Some(&c.path),
                )
            }
            for mount in mounts {
                for e in &mount.exports {
                    add(
                        json!({
                            "name":e.name,
                            "kind":"binding",
                            "origin":"builtin",
                            "type":"function",
                            "provenance":"mounted-prelude",
                            "mount":mount.name,
                            "initialized":true,
                            "signature":e.signature,
                            "doc":e.doc
                        }),
                        None,
                    )
                }
            }
            if !inspect {
                // Declaration hints only. Never run project code for discovery. The VM
                // validates the actual export set on explicit import or reload.
                static DECL: LazyLock<regex::Regex> = LazyLock::new(|| {
                    regex::Regex::new(r"(?m)(?:^|[,;{])\s*(?:function\s+([A-Za-z_]\w*)\s*\(|([A-Za-z_]\w*)\s*=\s*function\s*\()").unwrap()
                });
                for (root, c) in &self.0 {
                    if occupied.contains(*root) {
                        continue;
                    }
                    let mut seen = BTreeSet::new();
                    for caps in DECL.captures_iter(&c.record.source).take(128) {
                        let key = caps.get(1).or_else(|| caps.get(2)).unwrap().as_str();
                        if key.len() <= 128 && seen.insert(key) {
                            add(self.module_row(root, key, &c.provenance, false), None);
                        }
                    }
                }
            }
        }
        if let Some(name) = name {
            return Ok(match rows.pop() {
                Some((_, v)) => Ok(v),
                None if inspect => Ok(json!({"name":name,"kind":"missing","initialized":false})),
                None => Err(error("LuaError", "Unknown binding")),
            });
        }
        rows.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1["name"].as_str().cmp(&b.1["name"].as_str()))
        });
        let total = rows.len();
        let offset = offset.unwrap_or(0);
        let mut items = vec![];
        let mut bytes = 0;
        for (_, row) in rows
            .into_iter()
            .skip(offset)
            .take(limit.unwrap_or(20).clamp(1, 50))
        {
            bytes += serde_json::to_vec(&row)?.len() + 1;
            if bytes > 30 * 1024 {
                if items.is_empty() {
                    return Ok(Err(error("LuaError", "binding exceeds page limit")));
                }
                break;
            }
            items.push(row);
        }
        let next = offset.saturating_add(items.len());
        let mut value = json!({"items":items,"total":total,"hasMore":next<total,"nextOffset":(next<total).then_some(next)});
        if !user && !inspect && query.is_empty() && offset == 0 {
            self.hint(&mut value)
        }
        Ok(Ok(value))
    }
}
