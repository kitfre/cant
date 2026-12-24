use super::*;
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::{Arguments, CapabilityCatalog};
use std::collections::HashSet;

fn language() -> PsychoScriptLanguage {
    PsychoScriptLanguage::with_runner("cant-psychoscript-runner".into())
}

fn builtins() -> Arc<dyn BindingPlan> {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    language().project(catalog.metas())
}

#[test]
fn builtins_share_one_exact_spelling_across_calls_discovery_and_help() {
    let plan = builtins();
    let descriptors = plan.descriptors();
    let rows = descriptors.as_array().unwrap();
    let entries = plan.discovery();
    let help = plan.tool_description();
    let mut names = HashSet::new();
    assert_eq!(rows.len(), plan.metas().len());
    assert_eq!(rows.len(), entries.len());
    for (row, entry) in rows.iter().zip(entries) {
        assert!(names.insert(entry.name));
        assert_eq!(entry.name, language().binding_key(&entry.meta.api_path));
        assert_eq!(row["path"], json!(entry.meta.api_path));
        assert_eq!(row["name"], entry.name);
        assert_eq!(row["signature"], entry.signature);
        assert_eq!(row["doc"], entry.meta.description);
        assert!(help.contains(&entry.signature));
    }
    let find = |name: &str| rows.iter().find(|r| r["name"] == name).unwrap();
    let read = find("files.read");
    assert_eq!(read["kind"], "object");
    assert_eq!(
        read["signature"],
        "cant().files.read({path, limit?, offset?})"
    );
    assert_eq!(find("capabilities.list")["kind"], "object");
    assert_eq!(find("workspace.pins")["kind"], "none");
    assert_eq!(
        find("workspace.pins")["signature"],
        "cant().workspace.pins()"
    );
    let exec = find("system.exec")["signature"].as_str().unwrap();
    assert!(exec.contains("command, args?") && exec.contains("timeoutSeconds?"));
}

#[test]
fn an_array_value_is_not_a_spread_call() {
    let mut meta = CapabilityMeta {
        tool_name: "demo".into(),
        api_path: vec!["demo".into(), "run".into()],
        description: String::new(),
        params_schema: json!({"type":"array"}),
        result_schema: Value::Null,
        arguments: Arguments::Inferred,
    };
    assert_eq!(Call::new(&meta).kind, "value");
    meta.arguments = Arguments::Spread;
    assert_eq!(Call::new(&meta).kind, "spread");
}

#[test]
fn describe_enriches_only_current_catalog_entries() {
    let row = json!({"origin":"builtin", "kind":"binding", "initialized":true, "provenance":"capability-catalog"});
    let plan = builtins();
    let result = plan.post_describe("files.read", row.clone());
    assert_eq!(
        result["capability"]["parameters"]["required"],
        json!(["path"])
    );
    assert_eq!(
        result["capability"]["resultSchema"]["properties"]["text"]["type"],
        "string"
    );
    let empty = language().project(vec![]);
    assert!(!empty.tool_description().contains("files.read"));
    assert_eq!(empty.post_describe("files.read", row.clone()), row);
    let user = json!({"origin":"user", "kind":"binding", "initialized":true});
    assert_eq!(plan.post_describe("files.read", user.clone()), user);
}
