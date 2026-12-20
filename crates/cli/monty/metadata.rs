//! Introspection uses fixed, callback-free probes, never interpolated names
//! or user code. Fetch values only for the requested page.
use crate::{
    bindings::{globals, Registry},
    bridge::HELPERS,
    values::bounded,
    vm::Vm,
};
use cant_lang_monty::BUILTINS;
use cant_protocol::runner::{ReplOrigin, RunnerReplOp};
use monty_types::{MontyObject, NamedValues};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io};

#[derive(Default)]
struct Item<'a> {
    user: bool,
    capability: bool,
    shadows: bool,
    signature: Option<&'a str>,
    doc: Option<&'a str>,
}

impl Registry {
    fn items(&self, vm: &mut Vm) -> io::Result<BTreeMap<String, Item<'_>>> {
        let mut items = BTreeMap::<String, Item>::new();
        for name in BUILTINS {
            items.insert(name.to_string(), Item::default());
        }
        for (name, signature) in HELPERS {
            items.entry(name.into()).or_default().signature = Some(signature);
        }
        for binding in self.routes.values() {
            let item = items.entry(binding.name.clone()).or_default();
            item.capability = true;
            item.signature = Some(&binding.signature);
        }
        for e in self.mounts.iter().flat_map(|m| &m.exports) {
            let item = items.entry(e.name.clone()).or_default();
            item.signature = Some(&e.signature);
            item.doc = e.doc.as_deref();
        }
        for (name, id) in globals(vm, NamedValues::new())? {
            if self.baseline.get(&name) != Some(&id) {
                let shadows = items.contains_key(&name);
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

pub fn inspect(vm: &mut Vm, registry: &Registry, op: RunnerReplOp) -> io::Result<Value> {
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
    let mut matched = registry.items(vm)?;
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
        let kind = if !item.user
            && BUILTINS.contains(&key.as_str())
            && MontyObject::builtin_function_from_name(&key).is_none()
        {
            "type"
        } else {
            "function"
        };
        let mut row = json!({
            "name": bounded(&key,256).0, "nameTruncated":key.len()>256,
            "kind":"binding", "type":kind, "initialized":true,
            "origin":if item.user {"user"} else {"builtin"}, "shadowsBuiltin":item.shadows,
        });
        if item.user {
            keys.push((items.len(), vm.has_function(&key), MontyObject::string(key)));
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
        let mut input = NamedValues::new();
        input.push(
            "__cant_names",
            MontyObject::list(keys.iter().map(|(_, _, k)| k.clone())),
        );
        let values = vm.isolated(
            "(lambda d: [d[k] for k in __cant_names])(__cant_locals())",
            input,
        )?;
        let values = values
            .as_ref()
            .items()
            .ok_or_else(|| io::Error::other("Invalid binding values"))?;
        for ((index, is_function, _), value) in keys.into_iter().zip(values) {
            let (text, truncated) = bounded(value, if name.is_some() { 8192 } else { 256 });
            let row = &mut items[index];
            if !is_function {
                row["type"] = json!(value.type_name());
            }
            row["preview"] = json!(text);
            row["previewTruncated"] = json!(truncated);
        }
    }
    if let Some(name) = name {
        return Ok(items.pop().unwrap_or_else(
            || json!({"name":name,"kind":"missing","type":"unknown","initialized":false}),
        ));
    }
    let next = offset.saturating_add(items.len());
    Ok(
        json!({"items":items, "total":total,"nextOffset":(next<total).then_some(next),"hasMore":next<total}),
    )
}
