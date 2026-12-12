//! Convenience views of existing file capabilities. Never register a shortcut
//! unless the corresponding native binding is in this workspace's catalog.
pub mod preview;
use crate::{
    bindings,
    bridge::{Bridge, Call},
    json, parallel,
};
use cant_lang_steel::bindings::{SourceView as View, SteelBinding};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use steel::{rvals::Result, steel_vm::engine::Engine, SteelVal};

pub fn install(
    engine: &mut Engine,
    bridge: &Arc<Mutex<Bridge>>,
    registry: &mut Vec<parallel::Capability>,
    binding: &SteelBinding,
) -> Result<()> {
    let Some(view) = binding.source_view() else {
        return Ok(());
    };
    let name = view.name();
    if engine.global_exists(name) {
        return Err(json::error(format!("Source shortcut would shadow {name}")));
    }
    let mut binding = binding.clone();
    binding.name = name.into();
    parallel::register_capability(engine, bridge, registry, name, move |args| {
        let args = arguments(view, &binding, args)?;
        Ok(Call {
            request: json!({"kind":"path", "path":binding.path, "args":args}),
            view: Some(view),
        })
    });
    Ok(())
}

fn arguments(view: View, binding: &SteelBinding, args: &[SteelVal]) -> Result<Value> {
    match view {
        View::Excerpt => {
            let [SteelVal::StringV(path), SteelVal::IntV(start), SteelVal::IntV(end)] = args else {
                return Err(json::argument_error(
                    "excerpt: expected (excerpt path start end), inclusive line numbers",
                ));
            };
            if *start < 1 || end < start || end - start >= 2000 {
                return Err(json::argument_error(
                    "excerpt: expected 1 <= start <= end, at most 2000 lines",
                ));
            }
            Ok(json!({"path":path.as_str(), "offset":start, "limit":end-start+1}))
        }
        View::Grep => {
            let Some((pattern, rest)) = args.split_first() else {
                return Err(json::argument_error("grep: expected a pattern"));
            };
            let paths = rest
                .iter()
                .take_while(|v| matches!(v, SteelVal::StringV(_)))
                .count();
            let mut opts = vec![pattern.clone()];
            opts.extend_from_slice(&rest[paths..]);
            let mut params = bindings::arguments(binding, &opts, &Default::default())?;
            if paths > 0 {
                if params.get("path").is_some() || params.get("paths").is_some() {
                    return Err(json::argument_error(
                        "grep: paths already supplied positionally",
                    ));
                }
                params["paths"] = Value::Array(
                    rest[..paths]
                        .iter()
                        .map(json::to_json)
                        .collect::<Result<_>>()?,
                );
            }
            Ok(params)
        }
        View::List => bindings::arguments(binding, args, &Default::default()),
    }
}

pub fn decode(view: View, args: &Value, mut reply: Value) -> Result<SteelVal> {
    let Some(record) = reply.as_object_mut() else {
        return Err(json::error("Expected a file result record"));
    };
    match view {
        View::Grep => {
            let limited = record.get("limitReached") == Some(&Value::Bool(true));
            let Some(Value::Array(mut hits)) = record.remove("matches") else {
                return Err(json::error("grep: expected matches"));
            };
            for hit in &mut hits {
                let Some(row) = hit.as_object_mut() else {
                    return Err(json::error("grep: expected a match record"));
                };
                row.insert("limitReached".into(), Value::Bool(limited));
            }
            json::from_json(&Value::Array(hits))
        }
        View::Excerpt | View::List => {
            record.insert("path".into(), json!(args["path"].as_str().unwrap_or(".")));
            if matches!(view, View::Excerpt) {
                record.insert(
                    "requestedEnd".into(),
                    json!(args["offset"].as_u64().unwrap() + args["limit"].as_u64().unwrap() - 1),
                );
            }
            json::from_json(&reply)
        }
    }
}
