use super::*;
use crate::plan::Call;
use cant_host::capabilities::register_builtin_capabilities;
use cant_host::capability::{Arguments, CapabilityCatalog};
use cant_protocol::runner::{
    encode_frame, Bindings, HostCallRequest, ParentMessage, Program, DEFAULT_MAX_PROTOCOL_BYTES,
};
use serde_json::json;
use std::collections::HashSet;
use Arg::{Json, Nil};

fn language() -> JanetLanguage {
    JanetLanguage::new("/workspace/demo/cant-janet-runner".into())
}

fn metas() -> Vec<CapabilityMeta> {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    catalog.metas()
}

fn snapshot(plan: &dyn BindingPlan) -> Bindings {
    Bindings {
        api_paths: plan.metas().iter().map(|m| m.api_path.clone()).collect(),
        spread_api_paths: plan
            .metas()
            .iter()
            .filter(|m| m.arguments == Arguments::Spread)
            .map(|m| m.api_path.clone())
            .collect(),
        language_bindings: plan.descriptors(),
    }
}

fn route(name: &str) -> CheckedBinding {
    let meta = metas()
        .into_iter()
        .find(|m| language().binding_key(&m.api_path) == name)
        .unwrap();
    validate_snapshot(&snapshot(language().project(vec![meta]).as_ref()))
        .unwrap()
        .pop()
        .unwrap()
}

fn kw(word: &str) -> Arg {
    Arg::Keyword(word.into())
}

fn wire(binding: &CheckedBinding, args: &[Arg]) -> Value {
    let HostCallRequest::Path { path, args } = binding.encode(args).unwrap() else {
        panic!("expected path")
    };
    assert_eq!(path, binding.path());
    args
}

fn check_fields(ty: &Type) {
    match ty {
        Type::Record { fields, .. } => {
            let mut keys = HashSet::new();
            for field in fields {
                let key = field_keyword(&field.wire);
                assert!(!key.is_empty() && keys.insert(key), "{}", field.wire);
                check_fields(&field.ty);
            }
        }
        Type::List { item, .. } | Type::Map(item) => check_fields(item),
        Type::Union(variants) => variants.iter().for_each(check_fields),
        _ => (),
    }
}

#[test]
fn entire_catalog_has_reviewed_names_lossless_keys_and_one_help_source() {
    let plan = language().project(metas());
    let mut expected: HashSet<_> = vocabulary::REVIEWED
        .iter()
        .flat_map(|(root, words)| {
            words
                .split_ascii_whitespace()
                .map(move |word| format!("{root}.{word}"))
        })
        .collect();
    let request = ParentMessage::Execute {
        run_id: "demo".into(),
        program: Program {
            format: JANET.program_format.into(),
            source: "nil".into(),
            repl: None,
        },
        bindings: snapshot(plan.as_ref()),
        inputs: Default::default(),
        script_bindings: vec![],
        preludes: vec![],
        modules: vec![],
        checkpoint: Default::default(),
    };
    let frame = encode_frame(&request, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
    let ParentMessage::Execute { bindings, .. } = serde_json::from_str(&frame).unwrap() else {
        unreachable!()
    };
    let checked = validate_snapshot(&bindings).unwrap();
    assert_eq!(checked.len(), expected.len());
    let reset = checked
        .iter()
        .find(|b| b.name() == "workspaces/reset")
        .expect("workspaces/reset registered in Janet catalog");
    assert!(reset.signature().contains(":confirm boolean"));
    assert!(reset.signature().contains(":expected-version integer"));
    let land = checked
        .iter()
        .find(|b| b.name() == "workspaces/land")
        .expect("workspaces/land registered in Janet catalog");
    assert!(land.signature().contains(":target-ref string"));
    assert_eq!(checked.len(), plan.discovery().len());
    // vm.install: serial and two u32-prefixed strings per binding. Docs are
    // rendered after Execute is decoded, not included in its wire budget.
    let install_bytes: usize = checked
        .iter()
        .map(|b| 12 + b.name().len() + b.doc().len())
        .sum();
    assert!(install_bytes <= 2 * 1024 * 1024, "{install_bytes} bytes");
    assert!(plan.tool_description().len() <= 16 * 1024);

    // Module discovery reserves raw roots, so even aliases (background → jobs)
    // must install under one of those roots, never a new project namespace.
    let raw_roots: HashSet<_> = plan
        .metas()
        .iter()
        .map(|m| m.api_path[0].as_str())
        .collect();
    for (b, discovered) in checked.iter().zip(plan.discovery()) {
        let (root, _) = b.name().split_once('/').unwrap();
        assert!(raw_roots.contains(root), "unreserved root: {}", b.name());
        assert!(expected.remove(&discovered.meta.public_name()));
        assert_eq!(b.incarnation(), 0);
        assert_eq!(b.name(), discovered.name);
        assert_eq!(b.signature(), discovered.signature);
        assert!(b.signature().len() <= 2048, "search clips {}", b.name());
        assert!(b.doc().starts_with(b.signature()));
        assert_eq!(b.describe()["doc"], b.doc());
        assert!(!matches!(
            b.name(),
            "file/read" | "cant/null" | "int/s64" | "int/u64"
        ));
        let slots = match &b.descriptor.call {
            Call::Fields { fields, .. } => fields.as_slice(),
            Call::Argv { options, .. } => options.as_slice(),
            Call::Single(Type::Json) if b.name() == "json/encode" => &[],
            Call::Single(Type::String) if b.name() == "json/decode" => &[],
            _ => panic!("unexpected fallback for {}", b.name()),
        };
        let mut keys = HashSet::new();
        for s in slots {
            assert!(
                keys.insert(&s.keyword) && !s.keyword.is_empty() && s.ty.valid_parameter(),
                "{}: {s:?}",
                b.name()
            );
        }
        check_fields(b.result_type());
    }
    assert!(expected.is_empty());
    let read = route("files/read");
    assert!(checked.contains(&read));
    assert!(!language().admits_path(read.path()));
    let filtered = language().project(vec![]);
    assert!(!filtered.tool_description().contains("files/read"));
    assert!(validate_snapshot(&snapshot(filtered.as_ref()))
        .unwrap()
        .is_empty());
    assert!(read.signature().contains("FileRead"));
    assert!(read.doc().contains(":next-offset"));
    assert!(plan.tool_description().contains(read.signature()));
    let user = json!({"name":"files/read", "origin":"user"});
    assert_eq!(plan.post_describe(read.name(), user.clone()), user);
}

#[test]
fn intent_map_only_advertises_available_operations() {
    let lang = language();
    assert!(lang.project(vec![]).intent_map().is_empty());
    let plan = lang.project(
        metas()
            .into_iter()
            .filter(|m| {
                matches!(
                    m.public_name().as_str(),
                    "json.encode" | "sqlite.backup" | "pty.close"
                )
            })
            .collect(),
    );
    assert_eq!(
        plan.intent_map(),
        "Here: encode JSON → json/; back up database → sqlite/"
    );
    let overview = plan.tool_description();
    assert!(overview.contains("op=search") && !overview.contains("Here:"));
}

#[test]
fn workflow_help_tracks_the_active_subset() {
    let lang = language();
    let empty = lang.project(vec![]).tool_description();
    assert!(empty.contains(lang.source_description()) && empty.contains("last value"));
    assert!(empty.contains(lang.inputs_description()) && empty.contains(r#"(get inputs "key")"#));
    assert!(empty.contains("Native get returns nil") && empty.contains("cant/null"));
    assert!(empty.contains("(protect expr)") && empty.contains(":binding"));
    assert!(!empty.contains("room/get") && !empty.contains("jobs/start"));

    let plan = lang.project(
        metas()
            .into_iter()
            .filter(|m| {
                matches!(
                    m.public_name().as_str(),
                    "room.get" | "room.set" | "room.setFn" | "background.start" | "jobs.tail"
                )
            })
            .collect(),
    );
    let overview = plan.tool_description();
    let bindings = validate_snapshot(&snapshot(plan.as_ref())).unwrap();
    assert_eq!(bindings.len(), 5);
    for b in bindings {
        assert!(overview.contains(b.signature()));
        let doc = b.doc();
        match b.name() {
            "room/get" => {
                assert!(b.signature().contains("[:public-only boolean]"));
                assert!(doc.contains("RoomEnvError unless you pass :default"));
                assert!(doc.contains("exact ID") && doc.contains("even with :default"));
                assert!(doc.contains(r#":channel "ch-demo" :public-only true"#));
            }
            "room/put" | "room/publish-fn" => {
                assert!(doc.contains(":based-on 0") && doc.contains("unconditional"));
                assert!(doc.contains("RoomRevisionConflict before writing"));
                assert!(doc.contains("RoomEnvError") && doc.contains("ambiguous failure"));
                assert!(doc.contains(&format!("Example: ({} ", b.name())));
            }
            "jobs/start" => {
                assert!(b.signature().contains(":notify :active|:passive|:off"));
                assert!(
                    doc.contains(":notify is a string") && doc.contains("explicit cancellation")
                );
            }
            "jobs/tail" => assert!(doc.contains(":output") && doc.contains("cursor")),
            other => panic!("unexpected workflow {other}"),
        }
    }
}

#[test]
fn raw_tail_keeps_omission_nil_and_duplicates_distinct() {
    let read = route("files/read");
    let path = || Json(json!("README.md"));
    let one = || Json(json!(1));
    assert_eq!(wire(&read, &[path()]), json!({"path":"README.md"}));
    assert_eq!(
        wire(&read, &[path(), kw("limit"), Nil]),
        json!({"path":"README.md"})
    );
    assert_eq!(
        wire(&read, &[path(), kw("limit"), one()]),
        json!({"path":"README.md", "limit":1})
    );
    for args in [
        vec![],
        vec![path(), kw("limit")],
        vec![path(), kw("limit"), one(), kw("limit"), Nil],
        vec![path(), kw("limit"), Nil, kw("limit"), one()],
        vec![path(), kw("limit"), Nil, kw("limit"), Nil],
        vec![path(), kw("limit"), one(), kw("limit"), one()],
        vec![path(), Json(json!("limit")), one()],
        vec![path(), kw("path"), path()],
        vec![path(), kw("unknown"), one()],
        vec![path(), kw("limit"), Json(json!(0))],
        vec![path(), kw("limit"), Json(json!(2001))],
        vec![kw("limit"), one()],
    ] {
        assert!(read.encode(&args).is_err(), "{args:?}");
    }
    assert_eq!(
        wire(
            &route("files/list"),
            &[kw("include-hidden"), Json(json!(false))]
        ),
        json!({"includeHidden":false})
    );
    assert_eq!(
        wire(
            &route("agents/start"),
            &[Json(json!("task")), kw("timeout-seconds"), Json(json!(60))]
        ),
        json!({"task":"task", "timeoutSec":60})
    );
}

#[test]
fn unix_request_preserves_open_json_and_requires_a_value() {
    let request = route("unix/request");
    let path = || Json(json!("demo.sock"));
    assert!(request.encode(&[path()]).is_err());
    assert!(request.encode(&[path(), Nil]).is_err());
    for value in [
        Value::Null,
        json!(false),
        json!({"nextOffset": null, "next-offset": false}),
    ] {
        assert_eq!(
            wire(
                &request,
                &[
                    path(),
                    Json(value.clone()),
                    kw("timeout-ms"),
                    Json(json!(25)),
                    kw("max-bytes"),
                    Json(json!(100))
                ]
            ),
            json!({"path":"demo.sock", "value":value, "timeoutMs":25, "maxBytes":100})
        );
        let result = request.checked_result(value.clone()).unwrap();
        assert_eq!(result.ty, &Type::Json);
        assert_eq!(result.value, value);
    }
}

#[test]
fn open_room_json_is_not_a_record_and_cas_is_never_defaulted() {
    let put = route("room/put");
    let name = || Json(json!("room/report"));
    let data = json!({"buildID": "A7", "details":{"basedOn":false, "note":null}, "nextOffset":u64::MAX, "next-offset":9007199254740993_i64});
    let value = || Json(data.clone());
    assert_eq!(
        wire(&put, &[name(), value(), kw("based-on"), Json(json!(0))]),
        json!({"name":"room/report", "value":data, "basedOn":0})
    );
    assert_eq!(
        wire(&put, &[name(), Json(Value::Null)]),
        json!({"name":"room/report", "value":null})
    );
    assert_eq!(
        wire(&put, &[name(), value(), kw("based-on"), Nil]),
        json!({"name":"room/report", "value":data})
    );
    assert!(put.encode(&[name(), Nil]).is_err());
    for bad in [Json(Value::Null), Json(json!(-1))] {
        assert!(put.encode(&[name(), value(), kw("based-on"), bad]).is_err());
    }
    let get = route("room/get");
    let result = get.checked_result(data.clone()).unwrap();
    assert_eq!(result.ty, &Type::Json);
    assert_eq!(result.value, data);
    assert!(get.checked_result(Value::Null).is_ok());
    assert!(put.checked_result(data).is_err());
    let receipt = json!({"channelId":"ch-demo","key":"room/report","rev":1,"shape":"hash","op":"added","diff":null});
    assert!(matches!(
        put.checked_result(receipt).unwrap().ty,
        Type::Record { .. }
    ));
    let source = "(fn [s] (get s \"buildID\"))";
    assert_eq!(
        wire(&route("room/publish-fn"), &[name(), Json(json!(source))]),
        json!({"name":"room/report","source":source})
    );
}

#[test]
fn room_get_preserves_explicit_fallback_and_open_metadata() {
    let get = route("room/get");
    let key = || Json(json!("room/report"));
    assert_eq!(wire(&get, &[key()]), json!({"key":"room/report"}));
    assert_eq!(
        wire(&get, &[key(), kw("default"), Nil]),
        json!({"key":"room/report"})
    );
    assert_eq!(
        wire(&get, &[key(), kw("channel"), Nil, kw("public-only"), Nil]),
        json!({"key":"room/report"})
    );
    for flag in [true, false] {
        assert_eq!(
            wire(
                &get,
                &[
                    key(),
                    kw("channel"),
                    Json(json!("ch-demo")),
                    kw("public-only"),
                    Json(json!(flag))
                ]
            ),
            json!({"key":"room/report","channel":"ch-demo","publicOnly":flag})
        );
    }
    for bad in [Json(Value::Null), Json(json!("true")), Json(json!(1))] {
        assert!(get.encode(&[key(), kw("public-only"), bad]).is_err());
    }
    for default in [json!(false), Value::Null] {
        assert_eq!(
            wire(&get, &[key(), kw("default"), Json(default.clone())]),
            json!({"key":"room/report", "default":default})
        );
    }
    assert_eq!(
        wire(&get, &[key(), kw("meta"), Json(json!(true))]),
        json!({"key":"room/report","meta":true})
    );
    let meta = json!({
        "key":"room/report", "kind":"value", "value":{"buildID":"A7"},
        "ownerHandle":"demo", "ownerSessionId":"s-demo", "shape":"hash", "rev":1, "updatedMs":10
    });
    let result = get.checked_result(meta.clone()).unwrap();
    assert_eq!(result.ty, &Type::Json);
    assert_eq!(result.value, meta);
}

#[test]
fn argv_and_choice_lower_once() {
    let start = route("jobs/start");
    assert_eq!(start.path(), ["background", "start"]);
    let argv = || Json(json!(["cargo", "test", "-q"]));
    assert_eq!(
        wire(&start, &[argv(), kw("notify"), kw("active")]),
        json!({"script":"cargo","args":["test","-q"],"notify":"active"})
    );
    assert!(start.encode(&[argv(), kw("notify"), kw("later")]).is_err());
    assert!(start.encode(&[argv(), kw("args"), argv()]).is_err());
    for bad in [json!([]), json!([1]), json!("cargo test")] {
        assert!(start.encode(&[Json(bad)]).is_err());
    }
    let receipt = start
        .checked_result(json!({
            "id":"job1", "status":"running", "pid":null, "notify":"active"
        }))
        .unwrap();
    assert!(matches!(receipt.ty, Type::Record { .. }));
    assert_eq!(receipt.value["notify"], "active");
    assert_eq!(receipt.value.get("pid"), Some(&Value::Null));
    let tail = route("jobs/tail");
    assert_eq!(
        wire(
            &tail,
            &[
                Json(receipt.value["id"].clone()),
                kw("max-bytes"),
                Json(json!(4096))
            ]
        ),
        json!({"id":"job1","maxBytes":4096})
    );
    let result = tail
        .checked_result(json!({
            "id":"job1", "kind":"script", "name":"cargo", "status":"succeeded", "elapsedMs":10,
            "startedAtMs":1, "finishedAtMs":11, "summary":"done", "output":"ok"
        }))
        .unwrap();
    assert!(matches!(result.ty, Type::Record { .. }));
    assert_eq!(result.value["output"], "ok");
}

fn external(incarnation: u64, arguments: Arguments) -> Bindings {
    let meta = CapabilityMeta {
        api_path: vec!["demo".into(), "read".into()],
        tool_name: "demo/read".into(),
        params_schema: json!({"type":"object", "properties":{}, "additionalProperties":false}),
        result_schema: json!({"type":"object", "properties":{"buildID":{"type":"string"}}}),
        description: "Read fixture data.".into(),
        arguments,
    };
    let ids = HashMap::from([(meta.api_path.clone(), incarnation)]);
    snapshot(language().project_live(vec![meta], &ids).as_ref())
}

#[test]
fn external_names_fit_the_describe_limit_including_namespace() {
    for (length, admitted) in [(1018, true), (1019, false)] {
        let path = vec!["a".repeat(length)];
        assert_eq!(language().binding_key(&path).len() <= 1024, admitted);
        assert_eq!(language().admits_path(&path), admitted);

        let mut snap = external(1, Arguments::Inferred);
        snap.language_bindings[0]["path"] = json!(path);
        snap.api_paths[0] = path;
        let checked = validate_snapshot(&snap);
        assert_eq!(checked.is_ok(), admitted);
        if let Ok(bindings) = checked {
            assert!(bindings[0].name().starts_with("tools/"));
        }
    }
}

#[test]
fn registry_checks_contract_membership_and_identical_path_replacement() {
    let snap = external(1, Arguments::Inferred);
    let first = validate_snapshot(&snap).unwrap().remove(0);
    let next = validate_snapshot(&external(2, Arguments::Inferred))
        .unwrap()
        .remove(0);
    assert_eq!(first.name(), "tools/demo/read");
    assert!(language().admits_path(first.path()));
    assert_ne!(
        language().binding_key(&["demo".into(), "doThing".into()]),
        language().binding_key(&["demo".into(), "do_thing".into()])
    );
    assert_eq!(language().binding_root(first.name()), "tools/demo/read");
    assert_eq!(first.describe(), next.describe());
    assert_ne!(first, next);
    assert_eq!(wire(&first, &[Json(json!({}))]), json!({}));
    assert!(first.encode(&[]).is_err());
    assert_eq!(first.result_type(), &Type::Json);
    assert!(validate_snapshot(&external(0, Arguments::Inferred)).is_err());
    let mut spread = external(3, Arguments::Spread);
    let b = &validate_snapshot(&spread).unwrap()[0];
    assert_eq!(b.name(), "tools/demo/read");
    assert_eq!(
        wire(b, &[Json(json!(false)), Json(Value::Null)]),
        json!([false, null])
    );
    spread.spread_api_paths.clear();
    assert!(validate_snapshot(&spread).is_err());
    let mut duplicate = snap.clone();
    duplicate.api_paths.extend(snap.api_paths.clone());
    duplicate.language_bindings = json!([snap.language_bindings[0], snap.language_bindings[0]]);
    assert!(validate_snapshot(&duplicate).is_err());
    let mut bad = snap.clone();
    bad.api_paths[0][1] = "other".into();
    assert!(validate_snapshot(&bad).is_err());
    let mut bad = snap.clone();
    bad.language_bindings[0]["name"] = json!("file/read");
    assert!(validate_snapshot(&bad).is_err());
    let mut bad = snap.clone();
    bad.language_bindings[0]["call"] = json!({"single":{"record":{"name":"FileRead","fields":[]}}});
    assert!(validate_snapshot(&bad).is_err());
    let mut bad = snapshot(language().project(metas()).as_ref());
    bad.language_bindings[0]["call"] = json!({"single":"json"});
    assert!(validate_snapshot(&bad).is_err());
}

#[test]
fn files_grep_count_only_and_files_stats_project_losslessly() {
    let grep = route("files/grep");
    assert_eq!(
        wire(
            &grep,
            &[Json(json!("TODO")), kw("count-only"), Json(json!(true))]
        ),
        json!({"pattern": "TODO", "countOnly": true})
    );
    grep.checked_result(json!({
        "counts": [{"path": "src/lib.rs", "count": 3}],
        "totalMatches": 3,
        "limitReached": false
    }))
    .unwrap();
    grep.checked_result(json!({
        "matches": [{"path": "src/lib.rs", "line": 1, "column": 1, "text": "TODO"}],
        "limitReached": false
    }))
    .unwrap();

    let stats = route("files/stats");
    assert_eq!(
        wire(
            &stats,
            &[
                kw("paths"),
                Json(json!(["crates/host", "crates/cli"])),
                kw("respect-gitignore"),
                Json(json!(false)),
                kw("include-hidden"),
                Json(json!(true)),
                kw("max-files"),
                Json(json!(500))
            ]
        ),
        json!({
            "paths": ["crates/host", "crates/cli"],
            "respectGitignore": false,
            "includeHidden": true,
            "maxFiles": 500
        })
    );
    stats
        .checked_result(json!({
            "entries": [{
                "path": "crates/host",
                "files": 2,
                "lines": 40,
                "bytes": 1024,
                "binaryFiles": 1,
                "limitReached": false
            }],
            "totals": {
                "files": 2,
                "lines": 40,
                "bytes": 1024,
                "binaryFiles": 1
            },
            "limitReached": false
        }))
        .unwrap();
}

#[test]
fn files_edit_doc_explains_json_string_key_edit_shape() {
    let edit = route("files/edit");
    let doc = edit.doc();
    assert!(doc.contains("oldText"), "missing oldText in doc: {doc}");
    assert!(doc.contains("newText"), "missing newText in doc: {doc}");
    assert!(doc.contains("startText"), "missing startText in doc: {doc}");
    assert!(doc.contains("endText"), "missing endText in doc: {doc}");
    assert!(
        doc.contains(r#"(files/edit "README.md" [{"oldText" "old" "newText" "new"}])"#),
        "missing files/edit example in doc: {doc}"
    );
}

#[test]
fn optional_keyword_nil_is_omitted_while_required_nil_fails() {
    let put = route("room/put");
    assert_eq!(
        wire(
            &put,
            &[
                Json(json!("room/demo")),
                Json(json!({"ok": true})),
                kw("channel"),
                Nil,
                kw("based-on"),
                Nil,
            ]
        ),
        json!({"name": "room/demo", "value": {"ok": true}})
    );
    assert!(put.encode(&[Json(json!("room/demo")), Nil]).is_err());

    let discard = route("workspaces/discard");
    assert!(discard
        .encode(&[
            Json(json!("slot-1")),
            kw("confirm"),
            Nil,
            kw("expected-version"),
            Json(json!(1)),
        ])
        .is_err());
}

#[test]
fn overview_includes_janet_gotchas_and_key_rules() {
    let overview = language().project(vec![]).tool_description();
    assert!(overview.contains("string or keyword keys"));
    assert!(overview.contains("baseRef"));
    assert!(overview.contains("cant/null"));
    assert!(overview.contains("long-strings"));
    assert!(overview.contains("(all pred xs)"));
    assert!(overview.contains("take-last"));
    assert!(overview.contains("second"));
    assert!(overview.contains("select-keys"));
    assert!(overview.contains("dissoc"));
    assert!(
        overview.len() < 1200,
        "overview bloated to {} bytes",
        overview.len()
    );
}

#[test]
fn error_hint_matches_common_janet_traps_without_false_positives() {
    for (msg, needle) in [
        ("unknown symbol select-keys", "from-pairs"),
        ("unknown symbol take-last", "slice xs"),
        ("unknown symbol second", "(get xs 1)"),
        ("unknown symbol member?", "index-of"),
        ("unknown symbol dissoc", "table/clone"),
        ("unknown symbol assoc", "(merge m {k v})"),
        ("unknown symbol conj", "array/push"),
        ("unknown symbol into", "array/concat"),
        (
            "<function every?> expects at most 1 argument, got 2",
            "(all pred xs)",
        ),
        (
            "<function every?> expects at most 1 argument, got at least 2",
            "(all pred xs)",
        ),
        ("every? expects 1 argument, got 2", "(all pred xs)"),
        ("invalid string escape sequence", "long-strings `...`"),
        ("invalid hex digit in hex escape", "long-strings `...`"),
        ("invalid hex digit in unicode escape", "long-strings `...`"),
    ] {
        let hint = crate::error_hint(msg).unwrap_or_else(|| panic!("expected hint for {msg:?}"));
        assert!(hint.starts_with("Hint: "), "{hint}");
        assert!(hint.contains(needle), "{msg:?} -> {hint:?}");
    }

    for msg in [
        "unknown symbol select-keys-extra",
        "unknown symbol foo/second",
        "unknown symbol my-helper",
        "<function every?> expects at least 1 argument, got 0",
        "<function map> expects at least 2 arguments, got 1",
        "unexpected closing delimiter",
    ] {
        assert_eq!(crate::error_hint(msg), None, "unexpected hint for {msg:?}");
    }
}
