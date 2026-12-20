use super::*;
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::{Arguments, CapabilityCatalog};
use std::collections::HashSet;

fn builtins() -> Vec<CapabilityMeta> {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    catalog.metas()
}

fn demo(path: &[&str]) -> CapabilityMeta {
    CapabilityMeta {
        tool_name: "unrelated-id".into(),
        api_path: path.iter().map(|s| s.to_string()).collect(),
        description: "Demo operation".into(),
        result_schema: json!({}),
        params_schema: json!({"type":"object","properties":{}}),
        arguments: Arguments::Inferred,
    }
}

fn kw(k: &str, v: Value) -> (String, Value) {
    (k.into(), v)
}

#[test]
fn one_projection_for_real_calls_help_and_lookup() {
    let plan = MontyLanguage.project(builtins());
    let descriptors: Vec<MontyBinding> = serde_json::from_value(plan.descriptors()).unwrap();
    let help = plan.tool_description();
    let entries = plan.discovery();
    assert_eq!(descriptors.len(), plan.metas().len());
    assert_eq!(descriptors.len(), entries.len());
    let mut names = HashSet::new();
    for (b, entry) in descriptors.iter().zip(entries) {
        b.validate(entry.meta.arguments == Arguments::Spread)
            .unwrap();
        assert!(names.insert(&b.name));
        assert_eq!(b.name, MontyLanguage.binding_key(&b.path));
        assert_eq!(b.name, entry.name);
        assert_eq!(b.signature, entry.signature);
        assert_eq!(entry.language, "Python");
        assert!(help.contains(&b.signature));
    }
    let find = |name: &str| descriptors.iter().find(|b| b.name == name).unwrap();
    for name in [
        "files_grep",
        "ctx_checkpoint",
        "sessions_start",
        "room_set_fn",
    ] {
        find(name);
    }
    let read = find("files_read");
    assert_eq!(
        read.encode(vec![json!("demo.txt")], vec![kw("limit", json!(4))])
            .unwrap(),
        json!({"path":"demo.txt", "limit":4})
    );
    assert!(read.encode(vec![], vec![]).is_err());
    assert!(read
        .encode(vec![json!("demo.txt")], vec![kw("limit", json!(true))])
        .is_err());
    let run = find("agents_run");
    assert_eq!(
        run.encode(vec![json!("Review")], vec![kw("timeout_seconds", json!(5))])
            .unwrap(),
        json!({"task":"Review","timeoutSec":5})
    );
    let env = find("room_set");
    assert_eq!(
        env.encode(
            vec![json!("row"), json!({"aKey":true})],
            vec![kw("based_on", json!(0))]
        )
        .unwrap(),
        json!({"name":"row","value":{"aKey":true},"basedOn":0})
    );
}

#[test]
fn describe_only_enriches_current_builtin_bindings() {
    let plan = MontyLanguage.project(builtins());
    let mounted = json!({"origin":"builtin","kind":"binding","initialized":true});
    assert_eq!(plan.post_describe("files_read", mounted.clone()), mounted);
    let value = json!({"origin":"builtin","kind":"binding","initialized":true,"provenance":"capability-catalog"});
    let description = plan.post_describe("files_read", value.clone());
    let cap = &description["capability"];
    assert_eq!(cap["apiPath"], "files.read");
    assert_eq!(cap["parameters"]["properties"]["path"]["type"], "string");
    assert!(cap["resultShape"].as_str().unwrap().contains("text"));
    assert_eq!(cap["resultSchema"]["type"], "object");
    let shadow = json!({"origin":"user","kind":"binding","initialized":true});
    assert_eq!(plan.post_describe("files_read", shadow.clone()), shadow);
    let filtered = MontyLanguage.project(
        builtins()
            .into_iter()
            .filter(|m| m.api_path[0] != "files")
            .collect(),
    );
    assert_eq!(filtered.post_describe("files_read", value.clone()), value);
    assert!(!filtered.tool_description().contains("files_"));
    assert!(!filtered
        .discovery()
        .iter()
        .any(|b| b.name.starts_with("files_")));
    assert_eq!(
        MontyLanguage.format_metadata(&json!({"raw":[true,null,false,"true\n"]})),
        "{\"raw\": [True, None, False, \"true\\n\"]}"
    );
}

#[test]
fn collisions_do_not_pick_a_winner_or_shadow_helpers() {
    let mut ops: Vec<_> = [
        "lastResult",
        "input_text",
        "result",
        "results",
        "print",
        "__import__",
        "class",
        "class_",
        "read$URL",
        "readUrl",
        "read_url",
    ]
    .iter()
    .map(|s| demo(&[s]))
    .collect();
    ops.push(demo(&["read", "URL"]));
    let before = binding::project(&ops);
    ops.reverse();
    let mut after = binding::project(&ops);
    after.reverse();
    assert_eq!(before, after);
    let mut names = HashSet::new();
    for b in &before {
        b.validate(false).unwrap();
        assert!(names.insert(&b.name));
        assert!(!b.name.contains("__"));
        assert!(!matches!(
            b.name.as_str(),
            "last_result"
                | "result"
                | "results"
                | "input_text"
                | "print"
                | "class"
                | "class_"
                | "read_url"
        ));
    }
}

#[test]
fn malformed_descriptors_cannot_change_call_shape_or_shadow_a_builtin() {
    let mut op = demo(&["demo", "read"]);
    op.params_schema = json!({"type":"object","properties":{"name":{},"size":{}}});
    let wire = MontyLanguage.project(vec![op]).descriptors()[0].clone();
    for (pointer, bad) in [
        ("/name", json!("len")),
        ("/signature", json!("demo_read()")),
        ("/call/positional", json!(3)),
        ("/call/fields/1/keyword", json!("name")),
        ("/call/fields/1/field", json!("name")),
    ] {
        let mut row = wire.clone();
        *row.pointer_mut(pointer).unwrap() = bad;
        let b: MontyBinding = serde_json::from_value(row).unwrap();
        assert!(b.validate(false).is_err());
    }
    let mut wrong = wire;
    wrong["call"]["mode"] = json!("spread");
    assert!(serde_json::from_value::<MontyBinding>(wrong).is_err());
}

#[test]
fn native_arguments_are_exact_and_unambiguous() {
    let mut meta = demo(&["client$X", "sendHTTPData"]);
    meta.params_schema = json!({"type":"object","required":["from"],"properties":{
        "from":{"type":"string"},"fallbackID":{"type":["integer","null"]},"api-token":{"type":"string"}
    }});
    meta.arguments = Arguments::positional(&["from", "fallbackID"]);
    let b = &binding::project(&[meta])[0];
    assert_eq!(
        b.signature,
        "client_x_send_http_data(from_, fallback_id=..., *, api_token=...)"
    );
    assert_eq!(
        b.encode(
            vec![],
            vec![kw("from_", json!("demo")), kw("fallback_id", Value::Null)]
        )
        .unwrap(),
        json!({"from":"demo","fallbackID":null})
    );
    for (args, kwargs) in [
        (vec![json!("a")], vec![kw("from_", json!("b"))]),
        (
            vec![json!("a")],
            vec![kw("api_token", json!("b")), kw("api_token", json!("c"))],
        ),
        (vec![json!("a")], vec![kw("fallbackID", json!(1))]),
        (vec![json!("a"), json!(false)], vec![]),
        (vec![json!("a"), json!(1), json!("x")], vec![]),
    ] {
        assert!(b.encode(args, kwargs).is_err());
    }
}

#[test]
fn ambiguous_field_sets_keep_a_single_value_call_and_spread_stays_positional() {
    let mut op = demo(&["demo", "select"]);
    op.params_schema = json!({"type":"object","properties":{"in":{},"in_":{}}});
    let b = &binding::project(&[op.clone()])[0];
    let raw = json!({"in":1,"in_":2});
    assert_eq!(b.encode(vec![raw.clone()], vec![]).unwrap(), raw);
    assert!(b.encode(vec![], vec![kw("in_", json!(1))]).is_err());
    assert!(b.encode(vec![json!("a")], vec![]).is_err());
    op.arguments = Arguments::Spread;
    let spread = &binding::project(&[op])[0];
    assert_eq!(
        spread.encode(vec![json!([1]), json!(2)], vec![]).unwrap(),
        json!([[1], 2])
    );
    assert!(spread.encode(vec![], vec![kw("x", Value::Null)]).is_err());
    assert!(spread.validate(false).is_err());
    spread.validate(true).unwrap();
}
