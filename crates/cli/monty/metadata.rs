//! Introspection uses fixed, callback-free probes, never interpolated names
//! or user code. Fetch values only for the requested page.
use crate::{
    bindings::{globals, Registry},
    bridge::HELPERS,
    modules::{Catalog, Row},
    size,
    values::{bounded, PreviewBudget},
    vm::Vm,
};
use cant_host::language::MountNames;
use cant_lang_monty::BUILTINS;
use cant_protocol::runner::{ReplOrigin, RunnerReplOp};
use monty_types::{MontyObject, MontyType, NamedValues};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io};

#[derive(Default)]
struct Item<'a> {
    user: bool,
    capability: bool,
    shadows: bool,
    namespace: bool,
    // Only exact alias lookups have a key different from their public name.
    canonical: Option<&'a str>,
    signature: Option<&'a str>,
    doc: Option<&'a str>,
    module: Option<Row<'a>>,
}

impl Registry {
    fn items(&self, vm: &mut Vm, describe: Option<&str>) -> io::Result<BTreeMap<String, Item<'_>>> {
        let mut items = BTreeMap::<String, Item>::new();
        for name in BUILTINS {
            items.insert(name.to_string(), Item::default());
        }
        let current = globals(vm, NamedValues::new())?;
        // Derive intermediate namespace rows from live leaves, never from
        // getattr or the repr of a guest object. Shadows hide a whole subtree.
        let helpers = HELPERS.into_iter().map(|(name, sig)| (name, sig, false));
        let routes = self
            .routes
            .values()
            .map(|b| (b.name.as_str(), b.signature.as_str(), true));
        for (name, signature, capability) in helpers.chain(routes) {
            let root = name.split('.').next().unwrap();
            if !self.owns(root, &current) {
                continue;
            }
            for (dot, _) in name.match_indices('.') {
                items.entry(name[..dot].into()).or_default().namespace = true;
            }
            if name == "cant.to_wire" && !self.owns_to_wire(vm)? {
                continue;
            }
            let item = items.entry(name.into()).or_default();
            item.capability = capability;
            item.signature = Some(signature);
        }
        let members = self.mounted_members(vm)?;
        for e in self.mounts.iter().flat_map(|m| &m.exports) {
            let mut slots = MountNames::Qualified.globals(&e.name);
            let root = slots.next().unwrap();
            let mut visible = self.owns(root, &current);
            if visible {
                items.entry(root.into()).or_default().namespace = true;
            }
            let mut key = e.name.as_str();
            if let Some(child) = slots.next() {
                // A prebound child and the module slot can be shadowed
                // independently. Only resolve the alias for exact help;
                // enumeration never returns a duplicate or a stale path.
                let (namespace, _) = e.name.rsplit_once('.').unwrap();
                visible &= members.contains(namespace);
                let alias = describe.filter(|_| self.owns(child, &current));
                if alias == Some(child) {
                    let item = items.entry(child.into()).or_default();
                    item.namespace = true;
                    item.canonical = Some(namespace);
                } else if visible {
                    items.entry(namespace.into()).or_default().namespace = true;
                }
                let short = &e.name[root.len() + 1..];
                if alias == Some(short) {
                    key = short;
                    visible = true;
                }
            }
            // The checked leaf is on the original, pinned child, not on a
            // possibly replaced module attribute or a guest-supplied path.
            if visible && members.contains(&e.name) {
                let item = items.entry(key.into()).or_default();
                item.canonical = Some(&e.name);
                item.signature = Some(&e.signature);
                item.doc = e.doc.as_deref();
            }
        }
        for (name, id) in current {
            if self.baseline.get(&name) != Some(&id) && !self.modules.owns(&name, &id) {
                let shadows = items.contains_key(&name) || self.baseline.contains_key(&name);
                items.insert(
                    name,
                    Item {
                        user: true,
                        shadows,
                        ..Item::default()
                    },
                );
            }
        }
        Ok(items)
    }
}

pub fn inspect(
    vm: &mut Vm,
    registry: &Registry,
    catalog: &Catalog<'_>,
    op: RunnerReplOp,
) -> io::Result<Value> {
    let describe = matches!(op, RunnerReplOp::Describe { .. });
    let is_inspect = matches!(op, RunnerReplOp::Inspect { .. });
    let (name, query, origin, offset, limit) = match op {
        RunnerReplOp::Describe { name } => (Some(name), None, ReplOrigin::All, None, None),
        RunnerReplOp::Inspect {
            name,
            origin,
            offset,
            limit,
        } => (
            name,
            None,
            origin.unwrap_or(ReplOrigin::User),
            offset,
            limit,
        ),
        RunnerReplOp::Search {
            query,
            origin,
            offset,
            limit,
        } => (
            None,
            query,
            origin.unwrap_or(ReplOrigin::All),
            offset,
            limit,
        ),
        RunnerReplOp::Eval { .. } => unreachable!(),
    };
    if name
        .as_ref()
        .is_some_and(|n| n.is_empty() || n.len() > 4096)
        || query.as_ref().is_some_and(|q| q.len() > 4096)
    {
        return Err(io::Error::other("Invalid name/query (4096-byte limit)"));
    }
    let query = query.unwrap_or_default().to_lowercase();
    let mut matched = registry.items(vm, name.as_deref().filter(|_| describe))?;
    if !is_inspect && origin == ReplOrigin::All {
        for row in catalog.rows(&registry.modules) {
            let export = row.export;
            matched.entry(row.name.clone()).or_insert(Item {
                signature: Some(&export.signature),
                doc: Some(&export.doc),
                module: Some(row),
                ..Item::default()
            });
        }
    }
    matched.retain(|key, item| {
        if let Some(target) = &name {
            return target == key;
        }
        (origin == ReplOrigin::All || item.user)
            && [Some(key.as_str()), item.signature, item.doc]
                .into_iter()
                .flatten()
                .any(|s| s.to_lowercase().contains(&query))
    });
    let total = matched.len();
    let offset = if name.is_some() {
        0
    } else {
        offset.unwrap_or(0)
    };
    let page = matched
        .into_iter()
        .skip(offset)
        .take(limit.unwrap_or(20).clamp(1, 50));
    let mut items = Vec::new();
    let mut keys = Vec::new();
    for (key, item) in page {
        if let Some(row) = item.module {
            items.push(row.describe());
            continue;
        }
        let kind = if item.namespace {
            "namespace"
        } else if !item.user && key == "inputs" {
            "mapping"
        } else if !item.user
            && BUILTINS.contains(&key.as_str())
            && MontyObject::builtin_function_from_name(&key).is_none()
        {
            "type"
        } else {
            "function"
        };
        let public = item.canonical.unwrap_or(&key);
        let mut row = json!({
            "name": bounded(public,256).0, "nameTruncated":public.len()>256,
            "kind":"binding", "type":kind, "initialized":true,
            "origin":if item.user {"user"} else {"builtin"}, "shadowsBuiltin":item.shadows,
        });
        if item.user {
            keys.push((
                items.len(),
                vm.has_function(&key),
                key.clone(),
                MontyObject::string(key),
            ));
        }
        if item.capability {
            row["provenance"] = json!("capability-catalog");
        }
        if let Some(signature) = item.signature {
            row["signature"] = json!(bounded(signature, 1024).0);
        }
        if let Some(doc) = item.doc {
            row["documentation"] = json!({"text":bounded(doc,8192).0,"provenance":"mounted-prelude","truncated":doc.len()>8192});
        }
        items.push(row);
    }
    if !keys.is_empty() {
        let size_map = if is_inspect {
            let names: Vec<String> = keys.iter().map(|(_, _, name, _)| name.clone()).collect();
            Some(size::estimate_user_globals(vm, &names)?.per_binding)
        } else {
            None
        };
        let mut input = NamedValues::new();
        input.push(
            "__cant_names",
            MontyObject::tuple([
                MontyObject::list(keys.iter().map(|(_, _, _, k)| k.clone())),
                MontyObject::type_object(MontyType::Type),
            ]),
        );
        // Exporting even a plain list can invoke a nested object's __repr__
        // (e.g. a bound functools.partial). Only exact scalars may cross the
        // VM boundary. Use the injected type, never a shadowable guest name.
        let values = vm.isolated(
            r#"(lambda d, keys, kind: [
                (t.__name__, v) if v is None or t is kind(0) or t is kind(0.0)
                    or t is kind(True) or t is kind('') or t is kind(b'')
                else (t.__name__,)
                for k in keys for v in (d[k],) for t in (kind(v),)
            ])(__cant_locals(), *__cant_names)"#,
            input,
        )?;
        let values = values
            .as_ref()
            .items()
            .ok_or_else(|| io::Error::other("Invalid binding values"))?;
        let mut work = PreviewBudget::default();
        for ((index, is_function, key_name, _), value) in keys.into_iter().zip(values) {
            let parts = value
                .items()
                .ok_or_else(|| io::Error::other("Invalid binding preview"))?;
            let ty = parts.first().and_then(|t| t.as_str()).unwrap_or("unknown");
            let limit = if name.is_some() { 8192 } else { 256 };
            let (text, truncated) = match parts.get(1) {
                Some(scalar) => {
                    let (text, cutoff, _) = work.render(*scalar, limit, None);
                    (text, cutoff.is_some())
                }
                None => bounded(format_args!("<{ty}>"), limit),
            };
            let row = &mut items[index];
            if !is_function {
                row["type"] = json!(bounded(ty, 256).0);
            }
            row["preview"] = json!(text);
            row["previewTruncated"] = json!(truncated);
            if let Some(bytes) = size_map.as_ref().and_then(|m| m.get(&key_name)) {
                row["approxBytes"] = json!(bytes);
            }
        }
    }
    if let Some(name) = name {
        return Ok(items.pop().unwrap_or_else(
            || json!({"name":name,"kind":"missing","type":"unknown","initialized":false}),
        ));
    }
    let next = offset.saturating_add(items.len());
    let mut page = json!({"items":items, "total":total,"nextOffset":(next<total).then_some(next),"hasMore":next<total});
    if !is_inspect && query.trim().is_empty() && origin == ReplOrigin::All {
        catalog.hints(&mut page);
    }
    Ok(page)
}

#[test]
fn completion_uses_only_live_owned_roots_and_never_evaluates_names() {
    use cant_host::{
        capabilities::register_builtin_capabilities, capability::CapabilityCatalog,
        language::GuestLanguage,
    };
    use cant_lang_monty::MontyLanguage;
    use cant_protocol::runner::Bindings;

    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    let plan = MontyLanguage::default().project(
        ["read", "llm_ask"]
            .map(|tool| catalog.get_by_tool_name(tool).unwrap().meta().clone())
            .into(),
    );
    let bindings = Bindings {
        api_paths: plan.metas().iter().map(|m| m.api_path.clone()).collect(),
        spread_api_paths: vec![],
        language_bindings: plan.descriptors(),
    };
    let mut vm = Vm::new();
    let mut registry = Registry::default();
    assert_eq!(registry.sync(&mut vm, bindings, vec![]).unwrap(), None);
    let users = inspect(
        &mut vm,
        &registry,
        &Catalog::default(),
        RunnerReplOp::Inspect {
            name: None,
            origin: None,
            offset: None,
            limit: None,
        },
    )
    .unwrap();
    assert_eq!(users["items"], json!([]));
    let describe = |vm: &mut Vm, name: &str| {
        inspect(
            vm,
            &registry,
            &Catalog::default(),
            RunnerReplOp::Describe { name: name.into() },
        )
        .unwrap()
    };
    // A wire tool ID is not a guest alias. Retired globals must be absent
    // both in the search index and in exact-name lookups.
    let index = registry.items(&mut vm, None).unwrap();
    for old in [
        "files_read",
        "llm_ask",
        "input_text",
        "result",
        "last_result",
        "to_wire",
    ] {
        assert!(!index.contains_key(old));
        assert_eq!(describe(&mut vm, old)["kind"], "missing");
    }
    assert_eq!(describe(&mut vm, "llm.ask")["type"], "function");
    assert_eq!(describe(&mut vm, "results")["type"], "namespace");
    assert_eq!(describe(&mut vm, "files")["type"], "namespace");
    assert_eq!(
        describe(&mut vm, "files.read")["provenance"],
        "capability-catalog"
    );
    assert_eq!(describe(&mut vm, "files.read('demo')")["kind"], "missing");
    assert_eq!(
        describe(&mut vm, "cant.to_wire")["signature"],
        "cant.to_wire(value)"
    );
    let page = inspect(
        &mut vm,
        &registry,
        &Catalog::default(),
        RunnerReplOp::Search {
            query: Some("results.".into()),
            origin: None,
            offset: None,
            limit: Some(1),
        },
    )
    .unwrap();
    assert_eq!(page["items"][0]["name"], "results.get");
    assert_eq!(page["total"], 3);
    assert_eq!(page["nextOffset"], 1);
    vm.isolated(
        "files = 42\nresults = None\ncant.to_wire = 7",
        NamedValues::new(),
    )
    .unwrap();
    assert_eq!(describe(&mut vm, "files")["shadowsBuiltin"], true);
    for hidden in ["files.read", "results.last", "cant.to_wire"] {
        assert_eq!(describe(&mut vm, hidden)["kind"], "missing");
    }
    vm.isolated("from cant import files", NamedValues::new())
        .unwrap();
    assert_eq!(
        describe(&mut vm, "files.read")["provenance"],
        "capability-catalog"
    );
    let empty = Bindings {
        api_paths: vec![],
        spread_api_paths: vec![],
        language_bindings: json!([]),
    };
    assert_eq!(registry.sync(&mut vm, empty, vec![]).unwrap(), None);
    assert!(!registry
        .items(&mut vm, None)
        .unwrap()
        .keys()
        .any(|name| name == "files" || name.starts_with("files.")));
}

#[test]
fn mounted_help_checks_each_slot_without_following_guest_replacements() {
    use cant_protocol::runner::{Bindings, MountedPrelude};
    let mount: MountedPrelude = serde_json::from_value(json!({
        "name":"demo", "language":"monty", "sha256":"fixture",
        "source":"def _demo__card(): return 42\ndef _demo__panel__draw(x): return x\n",
        "exports":[
            {"name":"demo.card", "signature":"demo.card()"},
            {"name":"demo.panel.draw", "signature":"demo.panel.draw(x)", "doc":"Draw a sample"},
        ],
    }))
    .unwrap();
    let bindings = Bindings {
        api_paths: vec![],
        spread_api_paths: vec![],
        language_bindings: json!([]),
    };
    let mut registry = Registry::default();
    let mut vm = Vm::new();
    assert_eq!(registry.sync(&mut vm, bindings, vec![mount]).unwrap(), None);
    let describe = |vm: &mut Vm, name: &str| {
        inspect(
            vm,
            &registry,
            &Catalog::default(),
            RunnerReplOp::Describe { name: name.into() },
        )
        .unwrap()
    };
    let search = |vm: &mut Vm| {
        inspect(
            vm,
            &registry,
            &Catalog::default(),
            RunnerReplOp::Search {
                query: Some("panel.draw".into()),
                origin: None,
                offset: None,
                limit: None,
            },
        )
        .unwrap()
    };
    vm.isolated(
        r#"import demo
from demo import panel
assert panel is demo.panel and panel.draw(9) == 9 and demo.card() == 42
seen = []
class Replacement:
    def __getattr__(self, name):
        seen.append(name)
    def __repr__(self):
        seen.append('repr')
        return 'replacement'"#,
        NamedValues::new(),
    )
    .unwrap();
    let draw = describe(&mut vm, "demo.panel.draw");
    assert_eq!(draw["name"], "demo.panel.draw");
    assert_eq!(draw["signature"], "demo.panel.draw(x)");
    assert_eq!(draw["documentation"]["text"], "Draw a sample");
    assert_eq!(describe(&mut vm, "panel.draw"), draw);
    assert_eq!(describe(&mut vm, "panel")["name"], "demo.panel");
    assert_eq!(search(&mut vm)["items"], json!([draw]));
    for hidden in ["_demo__panel__draw", "panel.draw(seen.append(1))", "draw"] {
        assert_eq!(describe(&mut vm, hidden)["kind"], "missing");
    }
    vm.isolated("panel = Replacement()", NamedValues::new())
        .unwrap();
    assert_eq!(describe(&mut vm, "panel")["shadowsBuiltin"], true);
    assert_eq!(describe(&mut vm, "panel.draw")["kind"], "missing");
    assert_eq!(describe(&mut vm, "demo.panel.draw"), draw);
    vm.isolated(
        "from demo import panel\ndemo = Replacement()",
        NamedValues::new(),
    )
    .unwrap();
    assert_eq!(describe(&mut vm, "demo")["shadowsBuiltin"], true);
    assert_eq!(describe(&mut vm, "demo.panel.draw")["kind"], "missing");
    assert_eq!(search(&mut vm)["total"], 0);
    assert_eq!(describe(&mut vm, "panel.draw"), draw);
    vm.isolated(
        "import demo\ndemo.card = demo.panel = Replacement()",
        NamedValues::new(),
    )
    .unwrap();
    for stale in ["demo.card", "demo.panel", "demo.panel.draw"] {
        assert_eq!(describe(&mut vm, stale)["kind"], "missing");
    }
    assert_eq!(describe(&mut vm, "panel.draw"), draw);
    vm.isolated(
        "demo.panel = panel\nobject.__setattr__(panel, 'draw', 7)",
        NamedValues::new(),
    )
    .unwrap();
    assert_eq!(describe(&mut vm, "panel.draw")["kind"], "missing");
    assert_eq!(search(&mut vm)["total"], 0);
    vm.isolated("assert not seen", NamedValues::new()).unwrap();
}

#[test]
fn previews_never_export_values_that_can_run_guest_repr() {
    let mut vm = Vm::new();
    let registry = Registry::default();
    let describe = |vm: &mut Vm, name: &str| {
        inspect(
            vm,
            &registry,
            &Catalog::default(),
            RunnerReplOp::Describe { name: name.into() },
        )
        .unwrap()
    };
    vm.isolated(
        r#"from functools import partial
seen = []
class Sample:
    def __repr__(self):
        seen.append(1)
        return 'not for inspection'
item = Sample()
callback = partial(len, item)
nested = [callback]
type = 17"#,
        NamedValues::new(),
    )
    .unwrap();
    assert_eq!(describe(&mut vm, "type")["preview"], "17");
    assert_eq!(describe(&mut vm, "item")["type"], "Sample");
    assert_eq!(describe(&mut vm, "nested")["preview"], "<list>");
    assert_eq!(describe(&mut vm, "callback")["preview"], "<partial>");
    for request in [
        json!({"op":"inspect"}),
        json!({"op":"search", "origin":"user", "query":"callback"}),
    ] {
        let page = inspect(
            &mut vm,
            &registry,
            &Catalog::default(),
            serde_json::from_value(request).unwrap(),
        )
        .unwrap();
        let rows = page["items"].as_array().unwrap();
        assert!(rows
            .iter()
            .any(|row| row["name"] == "callback" && row["preview"] == "<partial>"));
    }
    vm.isolated("assert not seen", NamedValues::new()).unwrap();
}
