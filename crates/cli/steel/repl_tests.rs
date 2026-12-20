//! REPL regression tests: metadata requests must never enter the evaluator.
use super::*;
use crate::wire::{Bindings, ReplRequest};

fn bridge() -> Arc<Mutex<Bridge>> {
    let input = File::open("/dev/null").unwrap();
    let output = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/null")
        .unwrap();
    Arc::new(Mutex::new(Bridge::new(input, output)))
}

fn fixture() -> Workspace {
    Workspace::new(
        crate::test_engine(),
        bridge(),
        json!({"text":"first"}),
        serde_json::from_value::<Bindings>(json!({"apiPaths":[]})).unwrap(),
    )
    .unwrap()
}
fn submit(w: &mut Workspace, request: Value, source: &str, inputs: Value) -> SteelResult<Value> {
    w.execute(
        &serde_json::from_value::<ReplRequest>(request).unwrap(),
        source,
        inputs,
    )
    .unwrap()
}
fn eval(w: &mut Workspace, source: &str) -> SteelResult<Value> {
    submit(w, json!({"op":"eval"}), source, json!({"text":"first"}))
}
fn metadata(w: &mut Workspace, name: &str) -> Value {
    submit(
        w,
        json!({"op":"inspect","name":name}),
        "(error \"must not run\")",
        json!({}),
    )
    .unwrap()
}

fn mounted() -> cant_protocol::runner::MountedPrelude {
    serde_json::from_value(json!({
        "name":"demo.card", "sha256":"v1", "preview_kinds":["demo.card/v1"],
        "source":r#"(define demo/tag "demo.card/v1")
          (define (demo/text label) (obj (kind demo/tag) (type "text") (text label)))
          (define-syntax demo/one (syntax-rules () ((_) 1)))"#,
        "exports":[{"name":"demo/text", "signature":"(demo/text label)", "doc":"Display a quokka."}]
    }))
    .unwrap()
}

#[test]
fn reservations_cover_repl_only_globals_and_macros() {
    let w = fixture();
    let mut pure = crate::test_engine();
    pure.register_value("inputs", SteelVal::empty_hashmap());
    crate::prelude::install(&mut pure).unwrap();
    let reserved = cant_lang_steel::catalog::native_reservations();
    for name in w.baseline_slots.keys().chain(w.baseline_macros.keys()) {
        // Compiler-generated lifted function names vary by engine.
        if name.starts_with("##") {
            continue;
        }
        if !pure.global_exists(name) && !pure.in_scope_macros().contains_key(&name.as_str().into())
        {
            assert!(reserved.contains(name), "unreserved REPL binding: {name}");
        }
    }
}

#[test]
fn mounted_failed_sync_restores_previous_version_symbols_macros_and_docs() {
    let mut w = fixture();
    w.synchronize(vec![mounted()]).unwrap();
    eval(
        &mut w,
        "(define user/value 42) (define (get x y) (error \"shadowed\"))",
    )
    .unwrap();
    let mut update = mounted();
    update.sha256 = "v2".into();
    update.source = r#"
        (define demo/text 1)
        (define user/value 0)
        (define-syntax demo/one (syntax-rules () ((_) 2)))
        (define-syntax demo/extra (syntax-rules () ((_) 3)))
        (define #%demo/hidden 9)
        (define demo/fail (get (obj (x 1)) 'x))"#
        .into();
    assert!(w.synchronize(vec![update]).is_err());
    w.synchronize(vec![mounted()]).unwrap();
    assert_eq!(
        eval(&mut w, "(+ user/value (demo/one))").unwrap()["preview"],
        "43"
    );
    assert_eq!(eval(&mut w, "(demo/text 1)").unwrap()["view"]["text"], 1);
    assert_eq!(
        metadata(&mut w, "demo/text")["signature"],
        "(demo/text label)"
    );
    for name in ["#%demo/hidden", "demo/fail", "demo/extra"] {
        assert_eq!(metadata(&mut w, name)["kind"], "missing", "{name}");
    }
    w.synchronize(vec![]).unwrap();
    assert_eq!(metadata(&mut w, "demo/text")["kind"], "missing");
}

#[test]
fn mounted_hidden_and_previously_uninitialized_names_are_retired() {
    let mut w = fixture();
    assert!(eval(&mut w, "(error \"stop\") (define demo/pending 1)").is_err());
    assert_eq!(metadata(&mut w, "demo/pending")["initialized"], false);
    let mut p = mounted();
    p.source = "(define demo/pending 2) (define #%demo/hidden 3)".into();
    p.exports.clear();
    w.synchronize(vec![p]).unwrap();
    assert_eq!(
        eval(&mut w, "(+ demo/pending #%demo/hidden)").unwrap()["preview"],
        "5"
    );
    for name in ["demo/pending", "#%demo/hidden"] {
        assert_eq!(metadata(&mut w, name)["origin"], "builtin");
    }
    w.synchronize(vec![]).unwrap();
    for name in ["demo/pending", "#%demo/hidden"] {
        assert_eq!(metadata(&mut w, name)["kind"], "missing", "{name}");
        assert!(eval(&mut w, name).is_err());
    }
    let search = submit(
        &mut w,
        json!({"op":"search", "query":"demo/"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(search["total"], 0, "{search}");
}

#[test]
fn mounted_ownership_respects_set_and_both_user_namespaces() {
    let mut w = fixture();
    eval(
        &mut w,
        "(define (demo/proc) 7) (define-syntax demo/macro (syntax-rules () ((_) 11)))",
    )
    .unwrap();
    let p = serde_json::from_value(json!({
        "name":"demo", "sha256":"v1",
        "source":"(define demo/list (list 1)) (define demo/hash (obj (n 1))) (define-syntax demo/proc (syntax-rules () ((_) 99))) (define demo/macro 0)",
        "exports":(["demo/list", "demo/hash", "demo/proc", "demo/macro"].map(|name| json!({"name":name,"signature":name,"doc":"mounted"})))
    })).unwrap();
    w.synchronize(vec![p]).unwrap();
    for name in ["demo/list", "demo/hash"] {
        assert_eq!(metadata(&mut w, name)["documentation"]["text"], "mounted");
    }
    eval(
        &mut w,
        "(set! demo/list (list 2)) (set! demo/hash (obj (n 3)))",
    )
    .unwrap();
    for name in ["demo/list", "demo/hash", "demo/proc", "demo/macro"] {
        let item = metadata(&mut w, name);
        assert_eq!(item["origin"], "user", "{item}");
        assert_ne!(item["kind"], "missing", "{item}");
        assert!(item.get("signature").is_none());
    }
    let source = "(+ (demo/proc) (demo/macro) (car demo/list) (get demo/hash 'n))";
    assert_eq!(eval(&mut w, source).unwrap()["preview"], "23");
    w.synchronize(vec![]).unwrap();
    assert_eq!(eval(&mut w, source).unwrap()["preview"], "23");
}

#[test]
fn mounted_baseline_docs_update_and_retirement_preserve_user_bindings() {
    let mut w = fixture();
    eval(&mut w, "(define unrelated 12)").unwrap();
    w.synchronize(vec![mounted()]).unwrap();
    assert_eq!(eval(&mut w, "(demo/one)").unwrap()["preview"], "1");
    let inspect = submit(
        &mut w,
        json!({"op":"inspect", "origin":"user"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(inspect["total"], 1, "{inspect}");
    let desc = submit(
        &mut w,
        json!({"op":"describe", "name":"demo/text"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(desc["origin"], "builtin");
    assert_eq!(desc["signature"], "(demo/text label)");
    assert_eq!(desc["documentation"]["text"], "Display a quokka.");
    let found = submit(
        &mut w,
        json!({"op":"search", "query":"quokka"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(found["items"][0]["name"], "demo/text");
    eval(&mut w, "(define demo/tag 42) (define saved demo/text)").unwrap();
    let mut next = mounted();
    next.source = "(define (demo/text label) (+ label 2))".into();
    next.sha256 = "v2".into();
    w.synchronize(vec![next]).unwrap();
    assert_eq!(eval(&mut w, "(demo/text 5)").unwrap()["preview"], "7");
    assert_eq!(metadata(&mut w, "demo/one")["kind"], "missing");
    w.synchronize(vec![]).unwrap();
    assert_eq!(metadata(&mut w, "demo/text")["kind"], "missing");
    assert!(eval(&mut w, "(demo/text 5)").is_err());
    assert_eq!(
        eval(&mut w, "(+ unrelated demo/tag)").unwrap()["preview"],
        "54"
    );
    assert!(eval(&mut w, "(saved 1)").unwrap().get("view").is_none());
}

#[test]
fn mounted_updates_leave_earlier_definitions_and_failed_slots_alone() {
    let mut w = fixture();
    eval(&mut w, "(define (demo/text x) (+ x 1))").unwrap();
    assert!(eval(&mut w, "(error \"stop\") (define pending 1)").is_err());
    w.synchronize(vec![mounted()]).unwrap();
    assert_eq!(metadata(&mut w, "demo/text")["origin"], "user");
    assert_eq!(eval(&mut w, "(demo/text 3)").unwrap()["preview"], "4");
    w.synchronize(vec![]).unwrap();
    assert_eq!(eval(&mut w, "(demo/text 4)").unwrap()["preview"], "5");
}

#[test]
fn mounted_preview_survives_truncation_but_never_promotes_text_or_nested_results() {
    let mut w = fixture();
    w.synchronize(vec![mounted()]).unwrap();
    let result = eval(
        &mut w,
        "(define label (make-string 40000 #\\x)) (demo/text label)",
    )
    .unwrap();
    assert_eq!(result["truncated"], true);
    assert_eq!(
        result["view"],
        json!({"kind":"demo.card/v1", "type":"text", "text":"x".repeat(40000)})
    );
    for code in [
        r#""demo.card/v1""#,
        r#"(obj (kind "other.card/v1"))"#,
        "(obj (nested (demo/text label)))",
        "(demo/text (let ((b (box 1))) (set-box! b b) b))",
        "(print (demo/text label))",
        "(demo/text (let loop ((n 70) (v 1)) (if (= n 0) v (loop (- n 1) (list v)))))",
        "(demo/text (let loop ((n 30) (v 1)) (if (= n 0) v (loop (- n 1) (list v v)))))",
        "(list (demo/text label))",
        "(obj (kind \"demo.card/v1\") (callback (lambda () 1)))",
        "(obj (kind \"demo.card/v1\") (text (make-string 530000 #\\a)))",
    ] {
        assert!(eval(&mut w, code).unwrap().get("view").is_none(), "{code}");
    }
}

#[test]
fn repl_string_escape_hint_preserves_errors_and_literal_input_recovery() {
    let mut w = fixture();
    let error = eval(&mut w, r#""\s""#).unwrap_err();
    let message = crate::diagnostics::render(&w.engine, error, &[]).message;
    assert!(message.contains("invalid escape 's'"));
    assert!(message.contains("(grep (input 'pattern) \"src\")"));
    let recovered = submit(
        &mut w,
        json!({"op":"eval"}),
        "(input 'pattern)",
        json!({"pattern":r"\s"}),
    )
    .unwrap();
    assert_eq!(recovered["preview"], r"\s");
    let unrelated = eval(&mut w, "missing-diagnostic-binding").unwrap_err();
    assert!(!crate::diagnostics::render(&w.engine, unrelated, &[])
        .message
        .contains("Hint:"));
}

#[test]
fn late_bindings_preserve_guest_names_and_use_fresh_slots_after_failures() {
    let mut w = fixture();
    let bridge = bridge();
    eval(
        &mut w,
        "(define demo/value 41) (define (read-demo) demo/value)
        (define-syntax demo/macro (syntax-rules () ((_) 7)))
        (define tools.demo.value 11)",
    )
    .unwrap();
    assert!(eval(&mut w, "(define demo/broken no-such-variable)").is_err());
    assert!(eval(&mut w, "(error \"stop\") (define demo/pending 9)").is_err());
    assert_eq!(metadata(&mut w, "demo/pending")["initialized"], false);
    let snapshot = |names: &[&str]| {
        serde_json::from_value(json!({
            "apiPaths": names.iter().map(|name| ["demo", *name]).collect::<Vec<_>>(),
            "languageBindings": names.iter().map(|name| json!({
                "name":format!("demo/{name}"), "path":["demo", name],
                "mode":"object", "positional":[], "keywords":[]
            })).collect::<Vec<_>>()
        }))
        .unwrap()
    };
    w.extend(&bridge, snapshot(&["value", "macro", "pending", "fresh"]))
        .unwrap();
    assert_eq!(metadata(&mut w, "demo/fresh")["origin"], "builtin");
    assert_eq!(metadata(&mut w, "tools.demo.fresh")["origin"], "builtin");
    assert_eq!(
        eval(
            &mut w,
            "(and (procedure? demo/fresh) (not (procedure? demo/pending))
        (+ (read-demo) (demo/macro) tools.demo.value))"
        )
        .unwrap()["preview"],
        "59"
    );
    eval(&mut w, "(define saved demo/fresh)").unwrap();
    eval(&mut w, "(define demo/fresh 42)").unwrap();
    w.extend(&bridge, snapshot(&[])).unwrap();
    w.extend(
        &bridge,
        snapshot(&["more", "fresh", "value", "macro", "pending"]),
    )
    .unwrap();
    assert_eq!(metadata(&mut w, "demo/fresh")["shadowsBuiltin"], true);
    assert_eq!(
        eval(
            &mut w,
            "(and (procedure? saved) (= (demo/macro) 7) (= tools.demo.value 11)
            (not (procedure? demo/pending)) demo/fresh)"
        )
        .unwrap()["preview"],
        "42"
    );
}

#[test]
fn persistence_native_redefinition_and_error_recovery() {
    let mut w = fixture();
    eval(&mut w, "(define repl_x 10) (define (repl_read) repl_x) (define repl_b (box 1)) (define-syntax repl_twice (syntax-rules () ((_ x) (+ x x))))").unwrap();
    assert_eq!(
        eval(
            &mut w,
            "(define repl_x 20) (list repl_x (repl_read) (repl_twice 3))"
        )
        .unwrap(),
        json!({"kind":"scheme","preview":"(20 10 6)","type":"list","truncated":false})
    );
    assert!(eval(
        &mut w,
        "(set-box! repl_b 9) (error \"failed\") (define repl_uninitialized 5)"
    )
    .is_err());
    assert_eq!(eval(&mut w, "(unbox repl_b)").unwrap()["preview"], "9");
    assert_eq!(metadata(&mut w, "repl_uninitialized")["initialized"], false);
    assert!(eval(
        &mut w,
        "(define-syntax repl_partial (syntax-rules () ((_ x) x))) repl_missing"
    )
    .is_err());
    assert_eq!(eval(&mut w, "(repl_partial 42)").unwrap()["preview"], "42");
}

#[test]
fn saved_input_helpers_consult_current_host_slot_even_after_global_shadowing() {
    let mut w = fixture();
    eval(&mut w, "(define repl_saved_input input) (define (repl_reader) (input 'text)) (define inputs (obj (text \"fake\")))").unwrap();
    let result = submit(
        &mut w,
        json!({"op":"eval"}),
        "(list (input 'text) (repl_saved_input 'text) (repl_reader) (get inputs 'text))",
        json!({"text":"second"}),
    )
    .unwrap();
    assert_eq!(
        result["preview"],
        "(\"second\" \"second\" \"second\" \"second\")"
    );
    assert!(submit(&mut w, json!({"op":"eval"}), "(repl_reader)", json!({})).is_err());
}

#[test]
fn non_json_and_oversized_results_are_successful_bounded_scheme_values() {
    let mut w = fixture();
    for (source, kind) in [
        ("(lambda (x) x)", "procedure"),
        ("void", "void"),
        ("'hello", "symbol"),
        ("(list void)", "list"),
        ("+inf.0", "number"),
    ] {
        let value = eval(&mut w, source).unwrap();
        assert_eq!(value["kind"], "scheme", "{source}");
        assert_eq!(value["type"], kind);
        assert!(value["preview"].as_str().unwrap().len() <= 32768);
    }
    let value = eval(&mut w, "(make-string 300000 #\\x)").unwrap();
    assert_eq!(value["kind"], "scheme");
    assert!(value["preview"].as_str().unwrap().len() <= 32768);
    assert_eq!(
        eval(&mut w, "json-null").unwrap(),
        json!({"kind":"scheme","preview":"json-null","type":"custom","truncated":false})
    );
}

#[test]
fn passive_metadata_reports_arity_sources_docs_and_shadows() {
    let mut w = fixture();
    eval(&mut w, "(define repl_f (let ((b (box 1))) (lambda (x . rest) (list b x rest)))) (define (value->string x) (error \"printer ran\")) (define-syntax repl_macro (syntax-rules () ((_ x) x)))").unwrap();
    let value = metadata(&mut w, "repl_f");
    assert_eq!(value["arity"], json!({"minimum":1,"variadic":true}));
    assert_eq!(value["captureCount"], 1);
    let source = submit(
        &mut w,
        json!({"op":"describe","name":"repl_macro"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(source["source"]["text"]
        .as_str()
        .unwrap()
        .contains("define-syntax repl_macro"));
    let docs = submit(
        &mut w,
        json!({"op":"describe","name":"split-many"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(docs["documentation"]["text"]
        .as_str()
        .is_some_and(|text| !text.is_empty()));
    eval(&mut w, "(define split-many (lambda (x) x))").unwrap();
    let shadow = submit(
        &mut w,
        json!({"op":"describe","name":"split-many"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(shadow["origin"], "user");
    assert_eq!(shadow["shadowsBuiltin"], true);
    assert!(shadow["documentation"].is_null());
    assert_eq!(metadata(&mut w, "unknown-name")["initialized"], false);
}

#[test]
fn inventory_is_sorted_paginated_bounded_and_user_default() {
    let mut w = fixture();
    eval(&mut w, "(define repl_z 1) (define repl_a 2)").unwrap();
    let inventory = submit(&mut w, json!({"op":"inspect"}), "", json!({})).unwrap();
    let names: Vec<_> = inventory["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"repl_a") && names.contains(&"repl_z"));
    assert!(!names.contains(&"map"));
    assert!(names.windows(2).all(|pair| pair[0] <= pair[1]));
    let page = submit(&mut w, json!({"op":"search","limit":999}), "", json!({})).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 50);
    assert_eq!(page["nextOffset"], 50);
    assert_eq!(page["hasMore"], true);
    let empty = submit(
        &mut w,
        json!({"op":"search","offset":999999}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(empty["items"], json!([]));
    assert_eq!(empty["nextOffset"], Value::Null);
    let found = submit(
        &mut w,
        json!({"op":"search","query":"repl_a"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(found["total"], 1);
}

#[test]
fn lifetime_budgets_are_typed_fatal_errors_not_scheme_errors() {
    assert_eq!((MAX_EVALUATIONS, MAX_SOURCES), (10_000, 1 << 30));
    let mut w = fixture();
    let request: ReplRequest = serde_json::from_value(json!({"op":"eval"})).unwrap();
    let exhausted = |w: &mut Workspace| {
        let error = w.execute(&request, "42", json!({})).unwrap_err();
        *error
            .get_ref()
            .and_then(|e| e.downcast_ref::<BudgetExceeded>())
            .expect("typed budget error")
    };
    w.evaluations = MAX_EVALUATIONS;
    let evaluations = exhausted(&mut w);
    assert_eq!(evaluations.kind, BudgetKind::Evaluations);
    assert_eq!(evaluations.usage.evaluations, MAX_EVALUATIONS as u64);
    assert_eq!(evaluations.usage.max_evaluations, MAX_EVALUATIONS as u64);
    w.evaluations = 0;
    w.submitted_bytes = MAX_SOURCES;
    let sources = exhausted(&mut w);
    assert_eq!(sources.kind, BudgetKind::Sources);
    assert_eq!(sources.usage.source_bytes, MAX_SOURCES as u64);
    assert_eq!(sources.usage.max_sources, MAX_SOURCES as u64);
}

#[test]
fn usage_counts_evaluations_and_the_larger_source_measure() {
    let mut w = fixture();
    let bootstrap = w.usage();
    assert_eq!(bootstrap.evaluations, 0);
    // Retained bootstrap sources already count before the first submission.
    assert!(bootstrap.source_bytes > 0);
    eval(&mut w, "(define x 1)").unwrap();
    // Metadata never counts as an evaluation.
    metadata(&mut w, "x");
    assert!(eval(&mut w, "(car '())").is_err());
    let usage = w.usage();
    assert_eq!(usage.evaluations, 2);
    assert!(usage.source_bytes >= bootstrap.source_bytes);
    assert!(usage.source_bytes >= w.submitted_bytes as u64);
}

#[test]
fn initial_inventory_is_empty_and_equal_valued_redefinitions_are_user_bindings() {
    let mut w = fixture();
    let initial = submit(&mut w, json!({"op":"inspect"}), "", json!({})).unwrap();
    assert_eq!(initial["total"], 0, "{initial}");
    eval(&mut w, "(define code-mode-interface-version 3)").unwrap();
    let value = metadata(&mut w, "code-mode-interface-version");
    assert_eq!(value["origin"], "user");
    assert_eq!(value["shadowsBuiltin"], true);
}

#[test]
fn saved_host_callbacks_route_current_submission_and_error_table_is_fresh() {
    use std::{
        io::{BufRead, BufReader, Write},
        os::unix::net::UnixStream,
    };
    let (guest, mut host) = UnixStream::pair().unwrap();
    let input = File::from(std::os::fd::OwnedFd::from(guest.try_clone().unwrap()));
    let output = File::from(std::os::fd::OwnedFd::from(guest));
    let bridge = Arc::new(Mutex::new(Bridge::new(input, output)));
    bridge.lock().unwrap().begin_submission("first".into());
    let mut w = Workspace::new(
        crate::test_engine(),
        bridge.clone(),
        json!({}),
        serde_json::from_value(json!({"apiPaths":[["probe","call"]]})).unwrap(),
    )
    .unwrap();
    let worker = std::thread::spawn(move || {
        let mut reader = BufReader::new(host.try_clone().unwrap());
        for run in ["first", "second"] {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let message: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(message["runId"], run);
            assert_eq!(message["callId"], "call_1");
            let reply = json!({"type":"tool_result","runId":run,"callId":"call_1","ok":false,"error":{"name":"ProbeError","message":run}});
            writeln!(host, "{reply}").unwrap();
        }
    });
    let value = eval(&mut w, "(define repl_host tools.probe.call) (define (repl_caller) (repl_host (obj))) (with-handler error-info (repl_caller))").unwrap();
    assert!(value["preview"]
        .as_str()
        .unwrap()
        .contains("\"message\" \"first\""));
    bridge.lock().unwrap().begin_submission("second".into());
    assert!(bridge.lock().unwrap().host_errors.is_empty());
    let value = eval(&mut w, "(with-handler error-info (repl_caller))").unwrap();
    assert!(value["preview"]
        .as_str()
        .unwrap()
        .contains("\"message\" \"second\""));
    worker.join().unwrap();
}

#[test]
fn runtime_documentation_fills_module_gaps_and_tracks_alias_identity() {
    let mut w = fixture();
    let docs = submit(&mut w, json!({"op":"describe","name":"map"}), "", json!({})).unwrap();
    assert!(docs["documentation"]["text"]
        .as_str()
        .is_some_and(|text| text.contains("map")));
    eval(&mut w, "(define saved-map map)").unwrap();
    eval(&mut w, "(define map (lambda (x) x))").unwrap();
    let alias = submit(
        &mut w,
        json!({"op":"describe","name":"saved-map"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(alias["documentation"]["text"]
        .as_str()
        .is_some_and(|text| text.contains("map")));
    let shadow = submit(&mut w, json!({"op":"describe","name":"map"}), "", json!({})).unwrap();
    assert!(shadow["documentation"].is_null());
}

#[test]
fn native_function_metadata_describes_arity_and_alias_docs_without_execution() {
    let mut w = fixture();
    let native = submit(
        &mut w,
        json!({"op":"describe","name":"split-many"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(
        native["arity"],
        json!({"minimum":2,"maximum":2,"variadic":false})
    );
    eval(&mut w, "(define saved-split split-many)").unwrap();
    let alias = submit(
        &mut w,
        json!({"op":"describe","name":"saved-split"}),
        "",
        json!({}),
    )
    .unwrap();
    assert_eq!(alias["arity"], native["arity"]);
    assert!(alias["documentation"]["text"]
        .as_str()
        .is_some_and(|text| text.contains("split-many")));
}

#[test]
fn eval_output_is_native_for_json_values_too_and_reports_real_truncation() {
    let mut w = fixture();
    for (source, expected) in [
        ("42", "42"),
        ("#t", "#t"),
        ("'()", "()"),
        ("(immutable-vector 1 2)", "#(1 2)"),
        (
            "(list 1 #f 'hello json-null void)",
            "(1 #f hello json-null #<void>)",
        ),
        ("\"hello...\"", "hello..."),
        ("(hash \"a\" #t)", "(hash \"a\" #t)"),
    ] {
        let result = eval(&mut w, source).unwrap();
        assert_eq!(result["kind"], "scheme", "{source}");
        assert_eq!(result["preview"], expected, "{source}");
        assert_eq!(result["truncated"], false);
        assert!(result.get("value").is_none(), "no duplicate JSON result");
    }
    let full = eval(&mut w, "(make-string 10000 #\\x)").unwrap();
    assert_eq!(
        full["truncated"], false,
        "REPL output should exceed tiny inspection budget"
    );
    let large = eval(&mut w, "(make-string 100000 #\\λ)").unwrap();
    assert_eq!(large["truncated"], true);
    assert!(large["preview"].as_str().unwrap().len() <= 32768);
    let wide = eval(&mut w, "(range 10000)").unwrap();
    assert_eq!(wide["truncated"], true);
    eval(&mut w,"(define (value->string x) (error \"printer ran\")) (define (display x) (error \"display ran\"))").unwrap();
    assert_eq!(
        eval(&mut w, "(list 'still 'native)").unwrap()["preview"],
        "(still native)"
    );
}

#[test]
fn top_level_text_is_displayed_but_nested_and_inspected_strings_stay_quoted() {
    let mut w = fixture();
    let text = "first line\n\tsecond \"quoted\" \\ path λ";
    let inputs = json!({"text":text});
    let displayed = submit(
        &mut w,
        json!({"op":"eval"}),
        "(input 'text)",
        inputs.clone(),
    )
    .unwrap();
    assert_eq!(displayed["preview"], text);
    assert_eq!(displayed["type"], "string");
    assert_eq!(displayed["truncated"], false);
    let nested = submit(&mut w, json!({"op":"eval"}), "(list (input 'text))", inputs).unwrap();
    assert_eq!(
        nested["preview"],
        "(\"first line\\n\\tsecond \\\"quoted\\\" \\\\ path λ\")"
    );
    assert_eq!(
        json::inspect(&SteelVal::StringV(text.into())),
        "\"first line\\n\\tsecond \\\"quoted\\\" \\\\ path λ\""
    );
    let controls = json::repl_display(&SteelVal::StringV("a\u{1b}[2J\u{0}\tb\n".into()));
    assert_eq!(controls.text, "a\\u{1b}[2J\\u{0}\tb\n");
    let large = json::repl_display(&SteelVal::StringV("λ\n".repeat(20000).into()));
    assert!(large.truncated && large.text.len() <= 32768);
    assert!(!large.text.starts_with('"'));
    assert_eq!(eval(&mut w, "\"\"").unwrap()["preview"], "");
}

#[test]
fn result_helpers_do_not_override_steel_builtins() {
    let engine = crate::test_engine();
    for name in [
        "result",
        "last-result",
        "results",
        "shape",
        "table",
        "page",
        "lines",
        "sample",
    ] {
        assert!(!engine.global_exists(name), "{name}");
    }
}

fn numbered(w: &mut Workspace, id: u64, source: &str) -> SteelResult<Value> {
    submit(
        w,
        json!({"op":"eval", "submissionId":id}),
        source,
        json!({}),
    )
}

#[test]
fn retained_results_are_per_workspace_passive_snapshots_by_host_id() {
    let mut w = fixture();
    assert!(numbered(&mut w, 40, "(last-result)").is_err());
    let first = numbered(
        &mut w,
        42,
        r#"
        (define saved-result result)
        (define (value->string x) (error "printer ran"))
        (list 'symbol (immutable-vector #f (cons 1 2)) (obj (a json-null)) void #\x 1.5)"#,
    )
    .unwrap();
    assert_eq!(first["retained"], true);
    assert_eq!(
        numbered(&mut w, 43, "(define result #f)").unwrap()["retained"],
        false
    );
    assert!(numbered(&mut w, 44, "(error \"stop\")").is_err());
    for (id, source) in [
        (45, "(lambda (x) x)"),
        (
            46,
            "(define loop-box (box #f)) (set-box! loop-box loop-box) (list loop-box)",
        ),
        (
            47,
            "(let loop ([n 70] [xs '()]) (if (= n 0) xs (loop (- n 1) (list xs))))",
        ),
        (48, "(range 65536)"),
    ] {
        let skipped = numbered(&mut w, id, source).unwrap();
        assert_eq!(skipped["retained"], false, "{source}");
        assert!(skipped["resultHint"]
            .as_str()
            .unwrap()
            .contains("not retained"));
    }
    for (id, source) in [(49, "(last-result)"), (50, "(saved-result 42)")] {
        assert_eq!(
            numbered(&mut w, id, source).unwrap()["preview"],
            first["preview"]
        );
    }
    assert_eq!(
        numbered(&mut w, 51, "(map (lambda (r) (get r 'id)) (results))").unwrap()["preview"],
        "(50 49 42)"
    );
    let missing = numbered(&mut fixture(), 52, "(result 42)").unwrap_err();
    assert!(missing
        .to_string()
        .contains("not retained in this workspace"));
}

#[test]
fn documented_grouping_preserves_null_keys_through_retrieval() {
    let mut w = fixture();
    let info = submit(
        &mut w,
        json!({"op":"describe","name":"group-by"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(info["documentation"]["text"]
        .as_str()
        .unwrap()
        .contains("(group-by key rows)"));
    numbered(
        &mut w,
        1,
        r#"(frequencies (json-parse "[null,false,null]"))"#,
    )
    .unwrap();
    let counts = numbered(
        &mut w,
        2,
        "(list (hash-ref (result 1) json-null) (hash-ref (result 1) #f))",
    )
    .unwrap();
    assert_eq!(counts["preview"], "(2 1)");
}

#[test]
fn truncation_is_independent_of_retention_and_eviction() {
    let mut w = fixture();
    for id in 1..=16 {
        numbered(&mut w, id, "99").unwrap();
    }
    let large = numbered(&mut w, 17, "(make-string 1100000 #\\λ)").unwrap();
    assert_eq!(large["truncated"], true);
    assert_eq!(large["evicted"], json!([1]));
    assert!(large["resultHint"]
        .as_str()
        .unwrap()
        .contains("(result 17)"));
    let skipped = numbered(&mut w, 18, "(make-string 2200000 #\\λ)").unwrap();
    assert_eq!(skipped["truncated"], true);
    assert_eq!(skipped["retained"], false);
    assert!(skipped["resultHint"].as_str().unwrap().contains("4 MiB"));
    let length = numbered(&mut w, 19, "(string-length (last-result))").unwrap();
    assert_eq!(length["preview"], "1100000");
    let next = numbered(&mut w, 20, "(make-string 2200000 #\\x)").unwrap();
    assert_eq!(next["evicted"], json!((3..=17).collect::<Vec<_>>()));
    assert!(numbered(&mut w, 21, "(result 17)")
        .unwrap_err()
        .to_string()
        .contains("evicted"));
    assert_eq!(
        numbered(&mut w, 22, "(result 19)").unwrap()["preview"],
        "1100000"
    );
}

#[test]
fn exploration_is_bounded_composable_and_deterministic() {
    let mut w = fixture();
    let rows = numbered(
        &mut w,
        42,
        r#"
        (define rows (list (obj (id 1) (name "α")) (obj (id 2)) (obj (id 3)) (obj (id 4))))
        rows"#,
    )
    .unwrap();
    assert_eq!(rows["retained"], true);
    for (source, expected) in [
        (
            r#"(define s (shape (result 42) #:depth 2))
            (define fields (get (car (get s 'sample)) 'fields))
            (list (get s 'truncated) (length (get s 'sample)) (get (get fields 'name) 'type))"#,
            "(#t 3 \"string\")",
        ),
        (
            "(table rows #:columns '(id name) #:limit 2)",
            "id | name\n1 | \"α\"\n2 | —\n… 2 more rows",
        ),
        ("(table (page rows #:limit 1))", "id | name\n1 | \"α\""),
        (
            "(page (immutable-vector 1 2 3 4) #:limit 2 #:offset 1)",
            "(2 3)",
        ),
        ("(page '(1) #:offset 2)", "()"),
        (r#"(lines "x\r\nλ\n\nz" #:start 2 #:count 2)"#, "λ\n"),
        ("(sample (range 10) 4)", "(0 3 6 9)"),
        (
            "(list (sample '(a b) 0) (sample '(a b) 1) (sample '(a b) 5))",
            "(() (a) (a b))",
        ),
        (
            "(list (get (shape (box 1)) 'type) (get (shape json-null) 'type))",
            "(\"box\" \"null\")",
        ),
    ] {
        assert_eq!(
            eval(&mut w, source).unwrap()["preview"],
            expected,
            "{source}"
        );
    }
    for source in [
        "(shape rows #:depth 9)",
        "(page rows #:offset -1)",
        "(lines \"x\" #:start 0)",
        "(sample rows 4097)",
        "(page rows #:limit 1 #:limit 2)",
        "(table rows #:bad 1)",
        "(table '(1))",
    ] {
        assert!(eval(&mut w, source).is_err(), "{source}");
    }
}

#[test]
fn prelude_docs_cover_all_cant_builtins_and_respect_shadowing() {
    let mut w = fixture();
    // Every Cant-installed helper & macro (not pure Steel kernel) must have non-null docs.
    let bare = crate::test_engine();
    let kernel_globals: std::collections::HashSet<String> = bare
        .globals()
        .iter()
        .map(|s| s.resolve().to_string())
        .collect();
    let kernel_macros: std::collections::HashSet<String> = bare
        .in_scope_macros()
        .keys()
        .map(|s| s.resolve().to_string())
        .collect();

    let names: Vec<String> = w
        .baseline_slots
        .keys()
        .chain(w.baseline_macros.keys())
        .cloned()
        .collect();
    for name in &names {
        if name.starts_with('#')
            || name.starts_with("tools.")
            || name.ends_with("__doc__")
            || name == "fixture/echo"
            || kernel_globals.contains(name)
            || kernel_macros.contains(name)
        {
            continue;
        }
        let desc = submit(&mut w, json!({"op":"describe","name":name}), "", json!({})).unwrap();
        assert!(
            desc["documentation"]["text"]
                .as_str()
                .is_some_and(|t| !t.is_empty()),
            "missing op=describe documentation for Cant prelude binding/macro `{name}`: {desc}"
        );
    }

    // `get` docs mention optional default and track aliases / shadowing cleanly.
    let get_doc = submit(&mut w, json!({"op":"describe","name":"get"}), "", json!({})).unwrap();
    let get_text = get_doc["documentation"]["text"].as_str().unwrap();
    assert!(get_text.contains("[default]"), "get doc: {get_text}");

    eval(&mut w, "(define saved-get get)").unwrap();
    eval(&mut w, "(define get (lambda (a b) b))").unwrap();
    let alias = submit(
        &mut w,
        json!({"op":"describe","name":"saved-get"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(alias["documentation"]["text"]
        .as_str()
        .is_some_and(|t| t.contains("[default]")));
    let shadowed = submit(&mut w, json!({"op":"describe","name":"get"}), "", json!({})).unwrap();
    assert!(shadowed["documentation"].is_null());

    // Macro docs are searchable and clear on shadow.
    let search = submit(
        &mut w,
        json!({"op":"search","query":"Room Living Brief"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(search["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|i| i["name"] == "steward/digest!"));

    eval(&mut w, "(define-syntax obj (syntax-rules () ((_ x) x)))").unwrap();
    let shadowed_macro =
        submit(&mut w, json!({"op":"describe","name":"obj"}), "", json!({})).unwrap();
    assert!(shadowed_macro["documentation"].is_null());
}

#[test]
fn repl_bound_tracks_user_macros_and_input_hints_available_keys() {
    let mut w = fixture();
    eval(
        &mut w,
        "(define-syntax my-helper (syntax-rules () ((_ x) x)))",
    )
    .unwrap();
    let check = eval(&mut w, "(list (bound? 'my-helper) (bound? 'no-such-thing))").unwrap();
    assert_eq!(check["preview"], "(#t #f)");

    let err = submit(
        &mut w,
        json!({"op":"eval"}),
        "(input 'typo)",
        json!({"alpha": "1", "beta": "2"}),
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains(r#"missing record field "typo" (available keys: alpha, beta)"#),
        "unexpected input error: {err}"
    );
}

#[test]
fn ctx_checkpoint_bang_macro_forwards_keywords_and_is_documented() {
    let mut w = fixture();
    let desc = submit(
        &mut w,
        json!({"op":"describe","name":"ctx/checkpoint!"}),
        "",
        json!({}),
    )
    .unwrap();
    assert!(
        desc["documentation"]["text"]
            .as_str()
            .unwrap_or("")
            .contains("ctx/checkpoint!"),
        "expected documentation for ctx/checkpoint!: {desc}"
    );
    // Stub ctx/checkpoint to capture forwarded keyword args cleanly.
    eval(&mut w, "(define (ctx/checkpoint . args) args)").unwrap();
    let res = eval(&mut w, r#"(ctx/checkpoint! #:brief "handoff" #:rotate #f)"#).unwrap();
    let preview = res["preview"].as_str().unwrap();
    assert!(
        preview.contains("handoff") && preview.contains("#f"),
        "expected keyword forwarding from ctx/checkpoint!: {preview}"
    );
}
