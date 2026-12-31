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
    let plan = MontyLanguage::default().project(builtins());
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
        assert_eq!(b.name, MontyLanguage::default().binding_key(&b.path));
        assert_eq!(b.name, entry.name);
        // Only the binding is callable; a wire tool ID can itself contain underscores.
        assert!(entry.name.contains('.'), "flat binding: {}", entry.name);
        assert_eq!(entry.signature.split_once('(').unwrap().0, entry.name);
        assert_eq!(b.signature, entry.signature);
        assert_eq!(entry.language, "Python");
        assert!(help.contains(&b.signature));
    }
    let find = |name: &str| descriptors.iter().find(|b| b.name == name).unwrap();
    for name in [
        "files.grep",
        "ctx.checkpoint",
        "sessions.start",
        "room.set_fn",
    ] {
        find(name);
    }
    let read = find("files.read");
    assert_eq!(
        read.encode(vec![json!("demo.txt")], vec![kw("limit", json!(4))])
            .unwrap(),
        json!({"path":"demo.txt", "limit":4})
    );
    assert!(read.encode(vec![], vec![]).is_err());
    assert!(read
        .encode(vec![json!("demo.txt")], vec![kw("limit", json!(true))])
        .is_err());
    let run = find("agents.run");
    assert_eq!(
        run.encode(vec![json!("Review")], vec![kw("timeout_seconds", json!(5))])
            .unwrap(),
        json!({"task":"Review","timeoutSec":5})
    );
    let env = find("room.set");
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
    let plan = MontyLanguage::default().project(builtins());
    let mounted = json!({"origin":"builtin","kind":"binding","initialized":true});
    assert_eq!(plan.post_describe("files.read", mounted.clone()), mounted);
    let value = json!({"origin":"builtin","kind":"binding","initialized":true,"provenance":"capability-catalog"});
    let description = plan.post_describe("files.read", value.clone());
    let cap = &description["capability"];
    assert_eq!(cap["apiPath"], "files.read");
    assert_eq!(cap["parameters"]["properties"]["path"]["type"], "string");
    assert!(cap["resultShape"].as_str().unwrap().contains("text"));
    assert_eq!(cap["resultSchema"]["type"], "object");
    let shadow = json!({"origin":"user","kind":"binding","initialized":true});
    assert_eq!(plan.post_describe("files.read", shadow.clone()), shadow);
    let filtered = MontyLanguage::default().project(
        builtins()
            .into_iter()
            .filter(|m| m.api_path[0] != "files")
            .collect(),
    );
    assert_eq!(filtered.post_describe("files.read", value.clone()), value);
    assert!(!filtered.tool_description().contains("files."));
    assert!(!filtered
        .discovery()
        .iter()
        .any(|b| b.name.starts_with("files.")));
    assert_eq!(
        MontyLanguage::default().format_metadata(&json!({"raw":[true,null,false,"true\n"]})),
        "{\"raw\": [True, None, False, \"true\\n\"]}"
    );
}

#[test]
fn projected_names_reserve_both_sides_of_exact_wire_remaps() {
    for (wire, public) in [
        ("system.exec", "system.run"),
        ("background.start", "jobs.start"),
        ("background.status", "jobs.status"),
        ("background.output", "jobs.output"),
        ("background.list", "jobs.list_scripts"),
        ("background.cancel", "jobs.cancel_script"),
    ] {
        let b = binding(wire);
        assert_eq!(b.name, public);
        assert_eq!(b.path.join("."), wire);
        assert_eq!(MontyLanguage::default().raw_binding_key(&b.path), wire);
        assert!(MontyLanguage::default().admits_path(&b.path));
        for impostor in [
            public.to_owned(),
            wire.to_ascii_uppercase(),
            format!("{wire}.sub"),
            format!("{public}.sub"),
        ] {
            let path: Vec<_> = impostor.split('.').map(str::to_owned).collect();
            assert!(!MontyLanguage::default().admits_path(&path), "{impostor}");
        }
    }
    for path in ["jobs.cancel", "jobs.list", "jobs.tail", "scripts.run"] {
        let b = binding(path);
        assert_eq!(b.name, path);
        assert!(!matches!(b.call, Call::Argv { .. }));
    }
}

#[test]
fn inherited_adapter_identity_rotates_without_mutating_the_wire_path() {
    let op = demo(&["saveHTTPData"]);
    let live = |incarnation| {
        let map = HashMap::from([(op.api_path.clone(), incarnation)]);
        let plan = MontyLanguage::default().project_live(vec![op.clone()], &map);
        serde_json::from_value::<Vec<MontyBinding>>(plan.descriptors())
            .unwrap()
            .remove(0)
    };
    let first = live(1);
    first.validate(false).unwrap();
    assert_eq!(first.name, "tools.save_http_data");
    assert_eq!(first.path, ["saveHTTPData"]);
    assert_eq!(first, live(1));
    assert_ne!(first, live(2));
    assert_eq!(first.call, live(2).call);
    assert_eq!(first.incarnation, 1);
    assert!(MontyLanguage::default().live_namespaces());
}

#[test]
fn argv_expands_one_literal_list_only_for_direct_executables() {
    for (path, head) in [("system.exec", "command"), ("background.start", "script")] {
        let b = binding(path);
        b.validate(false).unwrap();
        let argv = json!(["demo program", "", "$var", "*", "a b"]);
        assert_eq!(
            b.try_encode(vec![argv], vec![kw("cwd", json!("dir"))])
                .unwrap(),
            json!({(head):"demo program","args":["","$var","*","a b"],"cwd":"dir"})
        );
        assert_eq!(
            b.try_encode(vec![], vec![kw("argv", json!(["demo"]))])
                .unwrap(),
            json!({(head):"demo", "args":[]})
        );
        for bad in [json!([]), json!([" "]), json!(["demo", "nul\u{0}"])] {
            assert!(matches!(
                b.try_encode(vec![bad], vec![]),
                Err(ArgumentError::Value(_))
            ));
        }
        for bad in [
            Value::Null,
            json!("demo"),
            json!([1]),
            json!(["demo", false]),
        ] {
            assert!(matches!(
                b.try_encode(vec![bad], vec![]),
                Err(ArgumentError::Type(_))
            ));
        }
        for key in ["argv", "args", head] {
            assert!(b
                .try_encode(vec![json!(["demo"])], vec![kw(key, json!(["other"]))])
                .is_err());
        }
        assert!(b.try_encode(vec![], vec![]).is_err());
        assert!(b
            .try_encode(vec![json!(["demo"]), json!([])], vec![])
            .is_err());
        let mut forged = b.clone();
        let Call::Argv { fields } = &mut forged.call else {
            panic!()
        };
        fields[1].field = head.into();
        assert!(forged.validate(false).is_err());
    }
    let mut forged = binding("scripts.run");
    forged.call = binding("system.exec").call;
    forged.signature = sdk::signature(&forged.name, &forged.call, &forged.result);
    assert!(forged.validate(false).is_err());
}

#[test]
fn collisions_do_not_pick_a_winner_or_shadow_helpers() {
    for (a, b) in [
        ("class", "class_"),
        ("read$URL", "readUrl"),
        ("readUrl", "read_url"),
    ] {
        let mut set = binding::project(&[demo(&[a]), demo(&[b])]);
        let err = validate_sdk_paths(&set).unwrap_err();
        set.reverse();
        assert_eq!(validate_sdk_paths(&set).unwrap_err(), err);
    }
    for bad in [
        vec!["_cant"],
        vec!["demo", "__init__"],
        vec!["$"],
        vec!["deep"; 9],
    ] {
        let b = &binding::project(&[demo(&bad)])[0];
        assert!(b.validate(false).is_err());
    }
}

#[test]
fn malformed_descriptors_cannot_change_call_shape_or_shadow_a_builtin() {
    let mut op = demo(&["demo", "read"]);
    op.params_schema = json!({"type":"object","properties":{"name":{},"size":{}}});
    let wire = MontyLanguage::default().project(vec![op]).descriptors()[0].clone();
    for (pointer, bad) in [
        ("/name", json!("len")),
        ("/signature", json!("demo.read()")),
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
        "client_x.send_http_data(from_, fallback_id=..., *, api_token=...) -> JsonValue"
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

fn binding(path: &str) -> MontyBinding {
    let meta = builtins()
        .into_iter()
        .find(|m| m.public_name() == path)
        .unwrap();
    binding::project(&[meta]).pop().unwrap()
}

fn field<'a>(ty: &'a Type, wire: &str) -> &'a RecordField {
    let Type::Record { fields, .. } = ty else {
        panic!("expected record")
    };
    fields.iter().find(|f| f.wire == wire).unwrap()
}

#[test]
fn sdk_catalog_is_bounded_and_nominal_names_are_unambiguous() {
    fn collect<'a>(ty: &'a Type, names: &mut std::collections::HashMap<&'a str, &'a Type>) {
        let name = match ty {
            Type::Record { name, fields } => {
                let mut keys = HashSet::new();
                for f in fields {
                    assert!(
                        keys.insert(identifier(&f.wire).unwrap()),
                        "{name}.{}",
                        f.wire
                    );
                    collect(&f.ty, names);
                }
                name.as_str()
            }
            Type::Choice {
                name: Some(name), ..
            } => name,
            Type::Id(id) => id.name(),
            Type::List { item, .. } | Type::Map(item) => return collect(item, names),
            Type::Union(ts) => return ts.iter().for_each(|t| collect(t, names)),
            _ => return,
        };
        assert!(
            name.as_bytes()[0].is_ascii_uppercase()
                && name.bytes().all(|b| b.is_ascii_alphanumeric())
        );
        if let Some(previous) = names.insert(name, ty) {
            assert_eq!(previous, ty, "inconsistent {name}");
        }
    }
    let bindings = binding::project(&builtins());
    validate_sdk_paths(&bindings).unwrap();
    let bytes = serde_json::to_vec(&bindings).unwrap();
    let roundtrip: Vec<MontyBinding> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(roundtrip, bindings);
    let mut names = std::collections::HashMap::new();
    for b in &bindings {
        b.validate(false).unwrap();
        collect(&b.result, &mut names);
        if b.result == Type::Json {
            assert!(
                matches!(
                    b.name.as_str(),
                    "json.decode" | "room.get" | "room.document" | "unix.request"
                ),
                "{}",
                b.name
            );
        }
    }
    eprintln!(
        "{} bindings, {} nominal types, {} bytes",
        bindings.len(),
        names.len(),
        bytes.len()
    );
    assert!(bytes.len() < 256 * 1024);
}

#[test]
fn typed_returns_preserve_metadata_and_validate_before_conversion() {
    let read = binding("files.read");
    assert!(matches!(&read.result,Type::Record{name,..} if name=="FileRead"));
    let page = json!({"text":"abc","complete":true,"coverageComplete":true,"startLine":1,"endLine":1,"totalLines":1,"totalBytes":3,"sha256":"sample"});
    read.result.check(&page).unwrap();
    let next = field(&read.result, "nextOffset");
    assert!(!next.required && next.ty.check(&Value::Null).is_err());
    for key in ["text", "unexpected", "nextOffset"] {
        let mut bad = page.clone();
        bad[key] = Value::Null;
        assert!(read.result.check(&bad).unwrap_err().contains(key));
    }
    let grep = binding("files.grep").result;
    assert!(field(&grep, "limitReached").required);
    assert!(
        matches!(&field(&grep,"matches").ty,Type::List{item,..} if matches!(&**item,Type::Record{name,..} if name=="GrepMatch"))
    );
    let sessions = binding("sessions.list").result;
    assert!(field(&sessions, "pendingPermissions").required);
    let Type::List { item, .. } = &field(&sessions, "sessions").ty else {
        panic!()
    };
    assert_eq!(field(item, "id").ty, Type::Id(Id::Session));
    assert!(
        matches!(&field(item,"status").ty,Type::Choice{name:Some(name),values} if name=="SessionStatus" && values.contains(&"running".to_string()))
    );
    assert_eq!(
        field(&binding("background.start").result, "id").ty,
        Type::Id(Id::Job)
    );
    let process = binding("system.exec");
    let exit = field(&process.result, "exitCode");
    assert!(exit.required && exit.ty.check(&Value::Null).is_ok());
    let describe = binding("capabilities.describe");
    assert!(matches!(&describe.result,Type::Union(ts) if ts.len()==3));
    for value in [Value::Null, json!([null, null])] {
        describe.result.check(&value).unwrap();
    }
}

#[test]
fn omission_open_json_and_value_errors_are_distinct() {
    let get = binding("room.get");
    let key = vec![json!("demo")];
    assert_eq!(
        get.encode(key.clone(), vec![]).unwrap(),
        json!({"key":"demo"})
    );
    assert_eq!(ErrorKind::classify("FileTooLargeError"), ErrorKind::File);
    let raw = json!({"kind":"FileRead","type":"object","properties":{"aKey":true},"nextOffset":1,"next_offset":2});
    for v in [raw, Value::Null] {
        get.result.check(&v).unwrap();
        assert_eq!(
            get.encode(key.clone(), vec![kw("default", v.clone())])
                .unwrap(),
            json!({"key":"demo","default":v})
        );
    }
    let read = binding("files.read");
    for value in [json!(-1), json!(0), json!(2001)] {
        assert!(matches!(
            read.try_encode(key.clone(), vec![kw("limit", value)]),
            Err(ArgumentError::Value(_))
        ));
    }
    for value in [Value::Null, json!(true), json!(1.0)] {
        assert!(matches!(
            read.try_encode(key.clone(), vec![kw("limit", value)]),
            Err(ArgumentError::Type(_))
        ));
    }
    assert!(binding("files.readMany")
        .encode(vec![json!([])], vec![])
        .is_err());
    assert!(binding("channels.update")
        .encode(key, vec![kw("group", Value::Null)])
        .is_ok());
}

#[test]
fn sdk_paths_reject_normalized_duplicates_and_prefixes_in_either_order() {
    for path in [
        vec!["demo", "api"],
        vec!["demo", "api", "read_url"],
        vec!["demo", "api", "readURL", "sub"],
    ] {
        let mut bindings = binding::project(&[demo(&["demo", "api", "readURL"]), demo(&path)]);
        let err = validate_sdk_paths(&bindings).unwrap_err();
        bindings.reverse();
        assert_eq!(validate_sdk_paths(&bindings), Err(err));
    }
    for reserved in [
        ["print", "x"],
        ["cant", "toWire"],
        ["inputs", "key"],
        ["results", "get"],
        ["Results", "last"],
        ["results", "list"],
        ["toWire", "x"],
        ["_cant_calls", "x"],
        ["tools", "x"],
    ] {
        let op = demo(&reserved);
        assert!(!MontyLanguage::default().admits_path(&op.api_path));
        let bindings = binding::project(&[op]);
        assert!(validate_sdk_paths(&bindings).is_err());
        assert!(bindings[0].validate(false).is_err());
    }
    assert_eq!(identifier("from").as_deref(), Some("from_"));
    assert_eq!(identifier("123"), None);
    let op = demo(&["files", "readMany"]);
    assert_eq!(sdk_path(&op.api_path), ["files", "read_many"]);
}

#[test]
fn descriptor_equality_retires_output_drift_and_rejects_forged_classes() {
    let mut op = demo(&["adapter", "read"]);
    let original = binding::project(&[op.clone()]);
    op.result_schema =
        json!({"type":"object","title":"FileRead","properties":{"someKey":{},"some_key":{}}});
    let changed = binding::project(&[op]);
    assert_ne!(original, changed);
    assert_eq!(changed[0].result, Type::Json);
    let mut forged = changed[0].clone();
    forged.result = binding("files.read").result;
    assert!(forged.validate(false).is_err());
    let mut forged = binding("files.read");
    let Type::Record { fields, .. } = &mut forged.result else {
        panic!()
    };
    fields[0].wire = fields[1].wire.clone();
    assert!(forged.validate(false).is_err());
}

#[test]
fn hostile_shapes_keep_a_bounded_raw_call() {
    let mut op = demo(&["adapter", "write"]);
    let props = (0..1025)
        .map(|i| (format!("field{i}"), json!({})))
        .collect::<serde_json::Map<_, _>>();
    op.params_schema = json!({"type":"object","properties":props});
    let single = binding::project(&[op.clone()]).remove(0);
    assert_eq!(single.signature, "adapter.write(value, /) -> JsonValue");
    let mut nested = json!({"type":"string","enum":["not code()"]});
    for _ in 0..35 {
        nested = json!({"type":["array","null"],"items":nested});
    }
    op.params_schema = json!({"type":"object","properties":{"items":nested,"field":{"type":"string","enum":["x".repeat(12000)]}}});
    let projected = binding::project(&[op]);
    let bytes = serde_json::to_vec(&projected).unwrap();
    assert!(bytes.len() < 2048);
    serde_json::from_slice::<Vec<MontyBinding>>(&bytes).unwrap()[0]
        .validate(false)
        .unwrap();
}

#[test]
fn heterogeneous_external_containers_preserve_exact_payloads() {
    let map = json!({"type":"object","patternProperties":{"^count":{"type":"integer"}},"additionalProperties":{"type":"string"}});
    let array = json!({"type":"array","prefixItems":[{"type":"integer"}],"items":{"type":"string"},"minItems":1});
    for (schema, value) in [
        (map, json!({"count":2,"note":"ok"})),
        (array, json!([2, "ok"])),
    ] {
        let mut op = demo(&["adapter", "save"]);
        op.params_schema = schema.clone();
        let b = &binding::project(&[op.clone()])[0];
        assert_eq!(b.encode(vec![value.clone()], vec![]).unwrap(), value);
        op.params_schema = json!({"type":"object","properties":{"rawPayload":schema}});
        let b = &binding::project(&[op])[0];
        assert_eq!(
            b.encode(vec![], vec![kw("raw_payload", value.clone())])
                .unwrap(),
            json!({"rawPayload":value})
        );
    }
}

#[test]
fn unrelated_adapters_never_change_a_positional_object_encoder() {
    let mut op = demo(&["adapter", "submit"]);
    let values: Vec<_> = (0..64).map(|i| format!("{i:064}")).collect();
    op.params_schema = json!({"type":"object","properties":{
        "options":{"type":"object"}, "mode":{"type":"string","enum":values}
    }});
    op.arguments = Arguments::positional(&["options"]);
    let mut metas = vec![op];
    metas.extend((0..115).map(|i| demo(&["adapter", &format!("extra{i}")])));
    // A previous 512 KiB / count budget switched this call from Object to
    // Single between 116 and 117 adapters. Both encodings are valid JSON.
    let before = binding::project(&metas).remove(0);
    metas.push(demo(&["adapter", "unrelated"]));
    let grown = binding::project(&metas).remove(0);
    metas.truncate(1);
    let alone = binding::project(&metas).remove(0);
    for b in [&before, &grown, &alone] {
        let wire = b.encode(vec![json!({"options":{"x":1}})], vec![]).unwrap();
        assert_eq!(wire, json!({"options":{"options":{"x":1}}}));
        assert_eq!(
            b.signature,
            "adapter.submit(options=..., *, mode=...) -> JsonValue"
        );
        assert_eq!(b, &before);
    }
}

#[test]
fn wide_single_and_aggregate_external_plans_fall_back_before_the_frame_limit() {
    let values: Vec<_> = (0..64).map(|i| format!("{i:0128}")).collect();
    let mut schema = json!({"type":"string","enum":values});
    for _ in 0..4 {
        schema = json!({"type":["object","array"],"additionalProperties":schema,"items":schema});
    }
    let mut op = demo(&["adapter", "wide"]);
    op.params_schema = schema;
    let b = &binding::project(&[op])[0];
    b.validate(false).unwrap();
    assert!(serde_json::to_vec(b).unwrap().len() < 1024);
    let mut metas = builtins();
    let builtin_count = metas.len();
    for i in 0..256 {
        let mut m = demo(&["adapter", &format!("select{i}")]);
        m.params_schema = json!({"type":"array","items":{"type":"string","enum":values}});
        metas.push(m);
    }
    let bindings = binding::project(&metas);
    // Without per-operation compaction the 256 enum bodies alone exceed 2 MiB.
    use cant_protocol::runner::{
        encode_frame, Bindings, ParentMessage, Program, DEFAULT_MAX_PROTOCOL_BYTES,
        MAX_INPUTS_BYTES, MAX_SOURCE_BYTES,
    };
    let frame = ParentMessage::Execute {
        run_id: "demo".into(),
        program: Program {
            format: "python".into(),
            source: "x".repeat(MAX_SOURCE_BYTES),
            repl: None,
        },
        inputs: [("payload".into(), "v".repeat(MAX_INPUTS_BYTES - 32))].into(),
        script_bindings: vec![],
        bindings: Bindings {
            api_paths: metas.iter().map(|m| m.api_path.clone()).collect(),
            spread_api_paths: vec![],
            language_bindings: serde_json::to_value(&bindings).unwrap(),
        },
        preludes: vec![],
        modules: vec![],
        checkpoint: Default::default(),
    };
    let wire = encode_frame(&frame, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
    assert!(wire.len() < DEFAULT_MAX_PROTOCOL_BYTES / 2);

    assert_eq!(
        bindings[..builtin_count],
        binding::project(&metas[..builtin_count])
    );
    for b in &bindings[builtin_count..] {
        b.validate(false).unwrap();
        assert!(b.encode(vec![json!(123)], vec![]).is_err());
    }
}

#[test]
fn dynamic_numeric_and_path_limits_do_not_round_or_echo_unbounded_keys() {
    let mut op = demo(&["adapter", "data"]);
    op.params_schema = json!({"type":"integer","minimum":9007199254740993u64});
    assert_eq!(op.single_type(), Type::Integer(Bounds::default()));
    op.params_schema =
        json!({"type":"object","additionalProperties":{"type":"array","items":{"type":"string"}}});
    let bad = json!({("x".repeat(64000)):[1]});
    let err = op.single_type().check(&bad).unwrap_err();
    assert!(err.len() < 256 && err.ends_with("[0]"));
}
