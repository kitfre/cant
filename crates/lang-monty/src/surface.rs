//! Help is a projection of the admitted catalog, never an evaluation or a
//! second catalog lookup. The VM alone knows whether a root was shadowed.
use crate::{identifier, sdk, Call, MontyBinding, Type};
use cant_host::capability::{format_result_shape, CapabilityMeta};
use serde_json::{json, Value};

pub(super) fn tool_description(bindings: &[MontyBinding]) -> String {
    let has = |name: &str| bindings.iter().any(|b| b.name == name);
    let mut text = String::from(
        "Persistent local Monty REPL (Python subset). Operations: eval, inspect, search, describe, history, reset, close. \
         Put Python in code. Read literal inputs with inputs['key']. Variables persist; the last expression is returned. \
         Recent bounded results: results.get(n) by submission ID, results.last() for the latest, results.list() for inventory.\n\n\
         SDK namespaces are prebound. Use op=search or op=describe with dotted names. \
         After * use keyword arguments; =... marks optional arguments. Python keywords take a trailing underscore. \
         Read frozen records by snake_case attribute. Open dictionaries keep exact keys. cant.to_wire(value) returns wire data.",
    );
    if has("files.read") {
        text.push_str(" Example: `from cant import files; files.read('README.md', limit=5).text`.");
    }
    if has("system.run") || has("jobs.start") {
        text.push_str(" Pass argv as a nonempty list of literal strings, not a shell command.");
    }
    if has("capabilities.search") {
        text.push_str(" Discover live calls with capabilities.search().");
    }
    // Large adapters remain searchable without crowding out the prompt.
    let mut signatures = bindings
        .iter()
        .filter(|b| b.path.first().is_none_or(|s| s != "mcp"))
        .map(|b| (b.incarnation != 0, b.signature.as_str()))
        .collect::<Vec<_>>();
    signatures.sort_unstable(); // Builtins first, then dynamic providers.
    for (_, sig) in signatures {
        if text.len() + sig.len() > 16 * 1024 {
            text.push_str("\nMore calls available via op=search.");
            break;
        }
        text.push_str("\n- ");
        text.push_str(sig);
    }
    text
}

pub(super) fn post_describe(
    metas: &[CapabilityMeta],
    bindings: &[MontyBinding],
    name: &str,
    mut value: Value,
) -> Value {
    if value["origin"] != "builtin"
        || value["kind"] != "binding"
        || value["initialized"] != true
        || value["provenance"] != "capability-catalog"
    {
        return value;
    }
    let Some((meta, binding)) = metas.iter().zip(bindings).find(|(_, b)| b.name == name) else {
        return value;
    };
    // Parameter names and record attributes need not match the wire schemas
    // (argv, keyword escapes, camelCase). Keep the latter exact for to_wire.
    let args = match &binding.call {
        Call::Single { ty } => json!({"value": sdk::hint(ty)}),
        Call::Spread {} => json!({"*args": sdk::hint(&Type::Json)}),
        Call::Object { fields, .. } | Call::Argv { fields } => fields
            .iter()
            .map(|p| (p.keyword.clone(), Value::String(sdk::hint(&p.ty))))
            .collect(),
    };
    let mut detail = json!({
        "apiPath": meta.public_name(),
        "binding": name,
        "signature": binding.signature,
        "argumentTypes": args,
        "description": meta.description,
        "parameters": meta.params_schema,
        "resultShape": format_result_shape(&meta.result_schema),
        "resultSchema": meta.result_schema,
        "provenance": "capability-catalog",
    });
    if let Type::Record { fields, .. } = &binding.result {
        detail["attributes"] = fields
            .iter()
            .filter_map(|f| identifier(&f.wire))
            .map(Value::String)
            .collect();
    }
    value["capability"] = detail;
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MontyLanguage;
    use cant_host::{
        capabilities::register_builtin_capabilities, capability::CapabilityCatalog,
        language::GuestLanguage,
    };

    #[test]
    fn oversized_provider_cannot_displace_builtin_help() {
        let catalog = CapabilityCatalog::new();
        register_builtin_capabilities(&catalog);
        let mut bindings = crate::binding::project(&catalog.metas());
        let mut extra = bindings[0].clone();
        extra.incarnation = 1;
        extra.signature = format!("aaa.run({})", "x".repeat(16 * 1024));
        bindings.push(extra);
        let help = tool_description(&bindings);
        assert!(help.contains("files.read(path") && help.contains("op=search"));
        assert!(!help.contains("aaa.run("));
    }

    #[test]
    fn describe_distinguishes_projected_python_from_exact_wire_data() {
        let catalog = CapabilityCatalog::new();
        register_builtin_capabilities(&catalog);
        let plan = MontyLanguage::default().project(catalog.metas());
        let row = json!({"origin":"builtin","kind":"binding","initialized":true,"provenance":"capability-catalog"});
        let run = plan.post_describe("system.run", row.clone());
        let cap = &run["capability"];
        assert_eq!(cap["apiPath"], "system.exec");
        assert_eq!(cap["argumentTypes"]["argv"], "list[str]");
        assert!(cap["argumentTypes"].get("command").is_none());
        assert_eq!(cap["parameters"]["properties"]["command"]["type"], "string");
        let read = plan.post_describe("files.read", row.clone());
        assert!(read["capability"]["attributes"]
            .as_array()
            .unwrap()
            .contains(&json!("next_offset")));
        assert_eq!(plan.post_describe("system.exec", row.clone()), row);
        let mut shadow = row;
        shadow["origin"] = json!("user");
        assert_eq!(plan.post_describe("files.read", shadow.clone()), shadow);
        let filtered = MontyLanguage::default().project(vec![]).tool_description();
        assert!(filtered.contains("inputs['key']") && filtered.contains("results.get(n)"));
        assert!(!filtered.contains("files.read") && !filtered.contains("capabilities.search"));
    }
}
