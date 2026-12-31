//! Real isolated interpreter, scripted parent. Never invoke a provider or daemon.
use cant_host::{
    capabilities::register_builtin_capabilities,
    capability::{Arguments, CapabilityCatalog, CapabilityMeta},
    language::GuestLanguage,
};
use cant_lang_monty::MontyLanguage;
use serde_json::{json, Value};
use std::{
    io::Write,
    process::{Command, Output, Stdio},
};

fn run(flags: &[&str], bytes: &[u8]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_cant-monty-runner"))
        .args(flags)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(bytes).unwrap();
    child.wait_with_output().unwrap()
}
fn stream(frames: Vec<Value>, success: bool) -> Vec<Value> {
    let mut bytes = Vec::new();
    for frame in frames {
        writeln!(bytes, "{frame}").unwrap();
    }
    writeln!(bytes, "{}", json!({"type":"shutdown"})).unwrap();
    let output = run(&[], &bytes);
    let mut replies: Vec<Value> = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(output.status.success(), success, "{replies:?}");
    assert_eq!(
        replies.remove(0),
        json!({"type":"ready","protocolVersion":1,"runner":{"id":"monty-repl","programFormat":"python","submissionIds":true,"additiveBindings":true,"mountedPreludes":true,"projectModules":true}})
    );
    replies
}
fn eval(id: u64, source: &str) -> Value {
    json!({"type":"execute", "runId":"demo", "program":{"format":"python","source":source,"repl":{"op":"eval","submissionId":id}},"inputs":{},"bindings":{"apiPaths":[]}})
}
fn metadata(request: Value) -> Value {
    let mut frame = eval(0, "");
    frame["program"]["repl"] = request;
    frame
}
fn native(mut frame: Value) -> Value {
    let meta = CapabilityMeta {
        tool_name: "demo.save".into(),
        api_path: vec!["demo".into(), "save".into()],
        description: "Save a fictional record.".into(),
        params_schema: json!({"type":"object","required":["record"],"properties":{"record":{},"someFlag":{"type":"boolean"}}}),
        result_schema: Value::Null,
        arguments: Arguments::positional(&["record"]),
    };
    frame["bindings"] = json!({"apiPaths":[meta.api_path],"languageBindings":MontyLanguage::default().project(vec![meta]).descriptors()});
    frame
}
fn answer(value: Value) -> Value {
    json!({"type":"tool_result","runId":"demo","callId":"call_0","ok":true,"value":value})
}

fn read_meta() -> CapabilityMeta {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    catalog.get_by_tool_name("read").unwrap().meta().clone()
}

fn sdk(frame: Value) -> Value {
    bind_read(frame, read_meta())
}

fn bind_read(mut frame: Value, meta: CapabilityMeta) -> Value {
    frame["bindings"] = json!({"apiPaths":[meta.api_path],"languageBindings":MontyLanguage::default().project(vec![meta]).descriptors()});
    frame
}

fn page() -> Value {
    json!({"text":"one\ntwo", "complete":false, "coverageComplete":false, "startLine":1, "endLine":2,
           "totalLines":3, "totalBytes":13, "sha256":"sample", "nextOffset":3})
}

fn full_catalog(mut frame: Value) -> Value {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    let metas = catalog.metas();
    let paths: Vec<_> = metas.iter().map(|meta| &meta.api_path).collect();
    let spread: Vec<_> = metas
        .iter()
        .filter(|meta| meta.arguments == Arguments::Spread)
        .map(|meta| &meta.api_path)
        .collect();
    frame["bindings"] = json!({"apiPaths":paths,"spreadApiPaths":spread,"languageBindings":MontyLanguage::default().project(metas.clone()).descriptors()});
    frame
}

#[test]
fn full_catalog_bootstrap_supports_imports_and_only_dotted_calls() {
    let frames = stream(
        vec![
            full_catalog(eval(
                1,
                r#"from cant import files, FileRead, SessionStatus
assert SessionStatus.RUNNING == 'running'
scope = locals()
for old in ['files_read', 'sessions_list', 'system_exec', 'background_start', 'input_text', 'result', 'last_result', 'to_wire']:
    assert old not in scope
    if old != 'to_wire':
        assert not hasattr(cant, old)
assert hasattr(system, 'run') and not hasattr(system, 'exec')
assert hasattr(jobs, 'start') and 'background' not in scope
assert files is cant.files
assert cant.results is results and cant.inputs is inputs
assert files.read.__annotations__['return'] is FileRead
p = files.read('sample.txt', limit=2)
assert type(p) is FileRead and p.next_offset == 3
assert cant.to_wire(p)['coverageComplete'] is False
p"#,
            )),
            answer(page()),
        ],
        true,
    );
    assert_eq!(frames.len(), 2, "{frames:?}");
    assert_eq!(frames[0]["request"]["path"], json!(["files", "read"]));
    assert_eq!(frames[1]["value"]["type"], "FileRead", "{}", frames[1]);
    assert_eq!(frames[1]["value"]["retained"], true);
}

#[test]
fn sdk_pins_survive_rebinding_the_declaration_bank_and_private_globals() {
    let mut changed = native(eval(
        3,
        r#"assert old is not cant.demo and demo is cant.demo
assert _cant_pin is None and keep == 43
results.get(1).text"#,
    ));
    changed["bindings"]["languageBindings"][0]["incarnation"] = json!(2);
    let frames = stream(
        vec![
            native(eval(
                1,
                r#"cant.FileRead(text='demo', complete=True, coverage_complete=True, start_line=1, end_line=1, total_lines=1, total_bytes=4, sha256='sample', next_offset=None)"#,
            )),
            native(eval(
                2,
                r#"import _cant_records as bank
cant.FileRead = bank.FileRead = None
bank._roots = ()
bank._ns_demo = bank._wire = None
_cant_types.clear()
_cant_types = _cant_restore = _cant_root = _cant_pin = None
old = demo
keep = 43
results.get(1).text"#,
            )),
            changed,
            native(eval(
                4,
                r#"inputs = results = cant.inputs = cant.results = cant.to_wire = None
_cant_types = _cant_restore = _cant_root = _cant_to_wire = None"#,
            )),
            sdk(eval(5, "assert keep == 43\nfiles.read('demo').text")),
            answer(page()),
        ],
        true,
    );
    assert_eq!(frames.len(), 6, "{frames:?}");
    assert_eq!(frames[1]["value"]["preview"], "demo", "{frames:?}");
    assert_eq!(frames[2]["value"]["preview"], "demo", "{frames:?}");
    assert_eq!(frames[3]["ok"], true);
    assert_eq!(frames[5]["value"]["preview"], "one\ntwo");
}

#[test]
fn sdk_helpers_are_frozen_and_argv_rejects_tuples_before_dispatch() {
    let cases = [
        "results.last = 7",
        "inputs.key = 7",
        "system.run(('demo',))",
        "system.run(argv=('demo',))",
        "jobs.start(('demo',))",
        "jobs.start(argv=('demo',))",
    ];
    let frames = stream(
        cases
            .iter()
            .enumerate()
            .map(|(i, source)| full_catalog(eval(i as u64 + 1, source)))
            .collect(),
        true,
    );
    assert_eq!(frames.len(), cases.len());
    for (index, frame) in frames.iter().enumerate() {
        assert_eq!(
            frame["error"]["name"],
            if index < 2 {
                "FrozenInstanceError"
            } else {
                "TypeError"
            },
            "{frame}"
        );
    }
}

#[test]
fn oversized_refresh_skips_eval_and_publication_but_still_retires_old_aliases() {
    let mut oversized = eval(2, "keep = 0");
    let template = native(eval(2, ""))["bindings"]["languageBindings"][0].clone();
    let mut paths = Vec::new();
    let mut bindings = Vec::new();
    for i in 0..2400 {
        let root = format!("demo{i}");
        let mut binding = template.clone();
        binding["name"] = json!(format!("{root}.save"));
        binding["path"] = json!([root, "save"]);
        binding["signature"] = json!(template["signature"]
            .as_str()
            .unwrap()
            .replace("demo.save", &format!("{root}.save")));
        paths.push(binding["path"].clone());
        bindings.push(binding);
    }
    oversized["bindings"] = json!({"apiPaths": paths, "languageBindings": bindings});
    let frames = stream(
        vec![
            native(eval(1, "old = demo.save; keep = 43")),
            oversized,
            native(eval(3, "old(7)")),
            native(eval(
                4,
                "assert 'demo0' not in locals() and not hasattr(cant, 'demo0')\ndemo.save(keep)",
            )),
            answer(json!(43)),
        ],
        true,
    );
    assert_eq!(frames.len(), 5, "{frames:?}");
    assert!(frames[1]["error"]["message"]
        .as_str()
        .unwrap()
        .contains("namespace refresh exceeds"));
    assert_eq!(frames[1]["usage"]["evaluations"], 1);
    assert_eq!(frames[2]["error"]["name"], "NameError");
    assert_eq!(frames[3]["request"]["args"], json!({"record":43}));
}

#[test]
fn sdk_public_class_and_module_shadows_are_never_trusted_during_refresh_or_recall() {
    let frames = stream(vec![
        sdk(eval(1, r#"class_id = id(cant.FileRead)
def unexpected(*args): return files.read('unexpected')
cant.FileRead.__init__ = unexpected
cant.FileRead = unexpected
cant.to_wire = unexpected
cant.files = 42
getattr = object = list = tuple = str = unexpected
[files.read('demo')]"#)),
        answer(page()),
        eval(2, "assert not hasattr(files, 'read')\nassert cant.files == 42\nassert id(type(results.get(1)[0])) == class_id"),
        sdk(metadata(json!({"op":"describe", "name":"cant.to_wire"}))),
        sdk(eval(3, r#"assert cant.FileRead is unexpected and cant.files == 42
p = files.read('demo')
assert files.read.__annotations__['return'] is type(results.get(1)[0])
assert id(type(p)) == class_id
p.text"#)),
        answer(page()),
    ], true);
    assert_eq!(frames.len(), 6, "{frames:?}");
    assert_eq!(frames[1]["value"]["retained"], true);
    assert_eq!(frames[2]["ok"], true, "{}", frames[2]);
    assert_eq!(frames[3]["value"]["kind"], "missing");
    assert_eq!(frames[5]["value"]["preview"], "one\ntwo");
}

#[test]
fn sdk_incarnation_retires_only_the_replaced_leaf_and_rejects_prefix_collisions() {
    let pair = |frame, incarnation, sibling: &str| {
        let mut frame = native(frame);
        let bindings = &mut frame["bindings"];
        let mut other = bindings["languageBindings"][0].clone();
        bindings["languageBindings"][0]["incarnation"] = json!(incarnation);
        other["path"] = json!(sibling.split('.').collect::<Vec<_>>());
        other["name"] = json!(sibling);
        other["signature"] = json!(other["signature"]
            .as_str()
            .unwrap()
            .replace("demo.save", sibling));
        bindings["apiPaths"]
            .as_array_mut()
            .unwrap()
            .push(other["path"].clone());
        bindings["languageBindings"]
            .as_array_mut()
            .unwrap()
            .push(other);
        frame
    };
    let frames = stream(
        vec![
            pair(
                eval(1, "stale = demo.save; other = demo.backup"),
                1,
                "demo.backup",
            ),
            pair(eval(2, "stale(1)"), 2, "demo.backup"),
            pair(eval(3, "other(2)"), 2, "demo.backup"),
            answer(json!(2)),
            pair(eval(4, "demo.save(3)"), 2, "demo.backup"),
            answer(json!(3)),
        ],
        true,
    );
    assert_eq!(frames[1]["error"]["name"], "NameError");
    assert_eq!(frames[2]["request"]["path"], json!(["demo", "backup"]));
    assert_eq!(frames[4]["request"]["path"], json!(["demo", "save"]));
    let invalid = pair(eval(5, "demo.save(1)"), 1, "demo.save.more");
    assert_eq!(stream(vec![invalid], false)[0]["type"], "fatal");
}

#[test]
fn display_ranges_follow_rendered_order_and_detached_results_without_replay() {
    use cant_protocol::display::{Display, Kind};
    let frames = stream(
        vec![
            sdk(eval(
                1,
                r#"p = files.read('demo.txt')
([p, p], ('π\n',))"#,
            )),
            answer(page()),
            sdk(eval(
                2,
                r#"def trap(*args): return files.read('unexpected')
object.__setattr__(p, 'text', 'changed')
cant.FileRead.__init__ = cant.FileRead.__repr__ = trap
cant.FileRead = None
results.get(1)"#,
            )),
            sdk(eval(3, r#"'π\nQ'"#)),
            sdk(metadata(json!({"op":"describe", "name":"p"}))),
        ],
        true,
    );
    assert_eq!(frames.len(), 5);
    assert_eq!(frames[0]["type"], "tool_call");
    let value = &frames[1]["value"];
    assert_eq!(value, &frames[2]["value"]);
    let preview = value["preview"].as_str().unwrap();
    let display = Display::decode(preview, &value["display"]).unwrap();
    assert_eq!((display.start, display.end), (0, preview.len()));
    let slice = |[lo, hi]: [usize; 2]| &preview[lo..hi];
    let nodes = display.nodes;
    assert_eq!(nodes.len(), 24);
    assert_eq!((nodes[0].kind, nodes[1].kind), (Kind::Tuple, Kind::List));
    for row in [2, 12] {
        assert_eq!((nodes[row].kind, nodes[row].count), (Kind::Record, Some(9)));
        assert_eq!(slice(nodes[row].name.unwrap()), "FileRead");
        let field = nodes[row + 1..row + 10]
            .iter()
            .find(|n| slice(n.label.unwrap()) == "text")
            .unwrap();
        assert_eq!(slice(field.span), r#"'one\ntwo'"#);
    }
    assert_eq!((nodes[22].kind, nodes[22].count), (Kind::Tuple, Some(1)));
    assert_eq!(slice(nodes[22].span), r#"('π\n')"#);
    assert_eq!(slice(nodes[23].span), r#"'π\n'"#);
    assert_eq!(frames[3]["value"]["preview"], "π\nQ");
    assert_eq!(
        frames[3]["value"]["display"],
        json!({"format":"display/v1", "start":0, "end":4, "nodes":[{"kind":"text", "span":[0,4]}]})
    );
    assert_eq!(frames[4]["value"]["preview"], "<FileRead>");
    assert!(frames[4]["value"].get("display").is_none());
}

#[test]
fn display_hides_only_sdk_absence_markers_and_keeps_wire_nulls_distinct() {
    let reply =
        json!({"id":"demo", "name":"review", "durationMs":1,"status":"completed", "usage":null});
    let frames = stream(
        vec![
            full_catalog(eval(1, "a = agents.result('demo'); a")),
            answer(reply),
            full_catalog(eval(
                2,
                r#"data = cant.to_wire(results.get(1))
assert data['usage'] is None and 'data' not in data
from dataclasses import dataclass
@dataclass(frozen=True)
class Other:
    _cant_missing: int
Other(5)"#,
            )),
            full_catalog(eval(3, "object.__setattr__(a, '_cant_missing', (-1,))\na")),
        ],
        true,
    );
    assert_eq!(frames.len(), 4);
    let value = &frames[1]["value"];
    assert!(!value["preview"].as_str().unwrap().contains("_cant_missing"));
    assert_eq!(value["display"]["nodes"][0]["count"], 13);
    assert_eq!(frames[2]["value"]["preview"], "Other(_cant_missing=5)");
    for frame in &frames[2..] {
        assert_eq!(frame["value"]["retained"], false);
        assert!(frame["value"].get("display").is_none());
    }
}

#[test]
fn display_falls_back_without_poisoning_metadata_or_later_submissions() {
    let mut unnumbered = eval(1, "[1, 2]");
    unnumbered["program"]["repl"]["submissionId"] = Value::Null;
    let frames = stream(
        vec![
            unnumbered,
            eval(2, "x=[]; x.append(x); x"),
            eval(3, "[1] * 33"),
            eval(4, "[[[[[1]]]]]"),
            eval(5, "huge = 1 << 131072; huge"),
            metadata(json!({"op":"describe","name":"huge"})),
            eval(6, "'é' * 16385"),
            eval(7, "[huge]"),
            eval(8, "['x' * 4194305]"),
            eval(0, "42"),
            eval(9, "42"),
        ],
        true,
    );
    for frame in &frames[..10] {
        assert_eq!(frame["ok"], true, "{frame}");
        assert!(frame["value"].get("display").is_none());
    }
    assert_eq!(frames[1]["value"]["preview"], "[[...]]");
    assert_eq!(frames[2]["value"]["retained"], true);
    assert_eq!(frames[3]["value"]["truncated"], false);
    assert_eq!(frames[4]["value"]["truncated"], true);
    assert_eq!(frames[5]["value"]["previewTruncated"], true);
    assert_eq!(frames[6]["value"]["preview"], "é".repeat(16384));
    for frame in &frames[7..9] {
        let value = &frame["value"];
        assert_eq!(value["preview"], "[");
        assert_eq!(value["truncated"], true);
        assert!(value["resultHint"].as_str().unwrap().contains("work limit"));
    }
    assert_eq!(frames[9]["value"]["retained"], true);
    assert_eq!(frames[10]["value"]["display"]["nodes"][0]["kind"], "scalar");
}

#[test]
fn sdk_import_and_prebound_method_share_a_live_route_and_preserve_records() {
    let mut last = page();
    last.as_object_mut().unwrap().remove("nextOffset");
    last["text"] = json!("three");
    last["coverageComplete"] = json!(true);
    last["startLine"] = json!(3);
    last["endLine"] = json!(3);
    let frames = stream(
        vec![
            sdk(eval(
                1,
                r#"import cant
assert cant.files is files
from cant import FileRead, files
assert files.read.__annotations__['return'] is FileRead
assert FileRead.__annotations__['next_offset'] == (int | None)
p = files.read('sample.txt', limit=2)
assert type(p) is FileRead and p.text == 'one\ntwo'
assert not p.complete and not p.coverage_complete
assert (p.start_line, p.end_line, p.total_lines, p.total_bytes, p.sha256, p.next_offset) == (1, 2, 3, 13, 'sample', 3)
(p, {'pages':[p], 'user':{'next_offset':3}})"#,
            )),
            answer(page()),
            sdk(eval(
                2,
                "files.read(path='sample.txt', offset=p.next_offset)",
            )),
            answer(last),
            sdk(eval(
                3,
                r#"def unexpected(*args): return files.read('unexpected')
FileRead.__init__ = unexpected
FileRead.__repr__ = unexpected
a, b = results.get(1)
assert a is b['pages'][0] and a is not p and type(a) is FileRead
assert results.get(2).coverage_complete and results.get(2).next_offset is None
assert type(b['user']) is dict
p.text = 'changed'"#,
            )),
            sdk(metadata(json!({"op":"describe","name":"p"}))),
            sdk(eval(
                4,
                "cant.to_wire(files.read('sample.txt', limit=2))['nextOffset']",
            )),
            answer(page()),
            native(eval(5, "demo.save(b)")),
            answer(Value::Null),
        ],
        true,
    );
    assert_eq!(frames.len(), 10);
    assert_eq!(
        frames[0]["request"],
        json!({"kind":"path","path":["files","read"],"args":{"path":"sample.txt","limit":2}})
    );
    assert_eq!(frames[1]["value"]["retained"], true);
    assert_eq!(
        frames[2]["request"]["args"],
        json!({"path":"sample.txt", "offset":3})
    );
    assert_eq!(frames[3]["value"]["type"], "FileRead");
    assert_eq!(
        frames[4]["error"]["name"], "FrozenInstanceError",
        "{}",
        frames[4]
    );
    assert_eq!(frames[5]["value"]["type"], "FileRead");
    assert_eq!(frames[6]["request"], frames[0]["request"]);
    assert_eq!(frames[7]["value"]["preview"], "3");
    assert_eq!(
        frames[8]["request"]["args"]["record"],
        json!({"pages":[page()],"user":{"next_offset":3}})
    );
}

#[test]
fn sdk_rejects_explicitly_supplied_ellipsis_and_none_before_dispatch() {
    let frames = stream(
        vec![
            sdk(eval(1, "files.read('demo', limit=...)")),
            sdk(eval(2, "files.read('demo', offset=...)")),
            sdk(eval(3, "files.read('demo', limit=None)")),
            sdk(eval(4, "files.read('demo', offset=None)")),
            sdk(eval(5, "files.read('demo')")),
            answer(page()),
        ],
        true,
    );
    for frame in &frames[..4] {
        assert_eq!(frame["error"]["name"], "TypeError");
    }
    assert_eq!(frames[4]["request"]["args"], json!({"path":"demo"}));
    assert_eq!(frames[5]["ok"], true);
}

#[test]
fn sdk_rejects_bad_options_before_dispatch_and_reports_file_errors() {
    let frames = stream(
        vec![
            sdk(eval(1, "files.read('demo', 2)")),
            sdk(eval(2, "files.read('demo', unknown=True)")),
            sdk(eval(3, "files.read('demo', limit=False)")),
            sdk(eval(4, "files.read('demo', limit=-1)")),
            sdk(eval(5, "files.read('demo', offset=0)")),
            sdk(eval(6, "files.read('demo', limit=2001)")),
            sdk(eval(7, "import unknown_package")),
            sdk(eval(8, "files.read('missing.txt')")),
            json!({"type":"tool_result","runId":"demo","callId":"call_0","ok":false,"error":{"name":"FileReadError","message":"missing.txt: no such file"}}),
        ],
        true,
    );
    for (i, frame) in frames[..6].iter().enumerate() {
        assert_eq!(
            frame["error"]["name"],
            if i < 3 { "TypeError" } else { "ValueError" }
        );
    }
    assert_eq!(frames[6]["error"]["name"], "ModuleNotFoundError");
    assert_eq!(frames[7]["request"]["args"], json!({"path":"missing.txt"}));
    assert_eq!(frames[8]["error"]["name"], "OSError");
    assert!(frames[8]["error"]["message"]
        .as_str()
        .unwrap()
        .contains("FileReadError: missing.txt"));
}

#[test]
fn sdk_rejects_malformed_success_before_guest_assignment_without_retry() {
    for (field, bad) in [
        ("coverageComplete", Some(json!(1))),
        ("sha256", None),
        ("extra", Some(json!("unexpected"))),
        ("nextOffset", Some(Value::Null)),
        ("nextOffset", Some(json!(-1))),
        ("startLine", Some(json!(0))),
        ("totalBytes", Some(json!(-1))),
    ] {
        let mut wire = page();
        if let Some(value) = bad {
            wire[field] = value;
        } else {
            wire.as_object_mut().unwrap().remove(field);
        }
        let frames = stream(
            vec![
                sdk(eval(1, "p = 'unchanged'; p = files.read('demo')")),
                answer(wire),
                sdk(eval(2, "p")),
            ],
            true,
        );
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0]["type"], "tool_call");
        assert_eq!(frames[1]["error"]["name"], "RuntimeError");
        let message = frames[1]["error"]["message"].as_str().unwrap();
        assert!(message.contains(&format!("result.{field}")), "{message}");
        assert_eq!(frames[2]["value"]["preview"], "unchanged");
    }
}

#[test]
fn sdk_output_change_revokes_alias_and_preserves_unknown_results_as_plain_data() {
    let mut changed = read_meta();
    changed.result_schema["properties"]["newField"] = json!({"type":"integer"});
    let frames = stream(
        vec![
            sdk(eval(1, "saved = files.read; keep = 42")),
            bind_read(eval(2, "saved('demo')"), changed.clone()),
            bind_read(eval(3, "files.read('demo')['newField']"), changed),
            answer(json!({"newField": 11})),
            sdk(eval(4, "keep")),
        ],
        true,
    );
    assert_eq!(frames[1]["error"]["name"], "NameError");
    assert_eq!(frames[3]["value"]["preview"], "11");
    assert_eq!(frames[4]["value"]["preview"], "42");
}

#[test]
fn sdk_stale_methods_never_retarget_or_clobber_user_names() {
    let replaced = |frame| {
        let mut meta = read_meta();
        meta.params_schema["properties"]["path"] = json!({});
        bind_read(frame, meta)
    };
    let frames = stream(vec![
        sdk(eval(1, "saved = files.read; custom = 17; keep = 23")),
        replaced(eval(2, "saved('demo')")),
        replaced(eval(3, "new = files.read; new('demo').text")),
        answer(page()),
        eval(4, "files = 42; new('demo')"),
        replaced(eval(5, "new('demo')")),
        replaced(eval(6, "from cant import files as live\n(files, custom, keep, live.read('demo').next_offset)")),
        answer(page()),
    ], true);
    for i in [1, 4, 5] {
        assert_eq!(frames[i]["error"]["name"], "NameError", "{:?}", frames[i]);
    }
    assert_eq!(frames[3]["value"]["preview"], "one\ntwo");
    assert_eq!(frames[7]["value"]["preview"], "(42, 17, 23, 3)");
    let frames = stream(
        vec![
            eval(1, "files = 42; custom = 17"),
            sdk(eval(
                2,
                "import cant; (files, custom, cant.files.read('demo').next_offset)",
            )),
            answer(page()),
        ],
        true,
    );
    assert_eq!(frames[2]["value"]["preview"], "(42, 17, 3)");
}

#[test]
fn host_calls_are_typed_once_and_partial_state_survives_errors() {
    let frames = stream(vec![
        native(eval(1,"x = demo.save({'count': 2}, some_flag=True)\nprint(x['savedId'])\nraise ValueError('stop')")),
        answer(json!({"savedId":42})),
        native(eval(2,"x['savedId']")),
        native(eval(3,"demo.save(2, some_flag='yes')")),
        native(eval(4,"demo.save(2)")),
        json!({"type":"tool_result","runId":"demo","callId":"call_0","ok":false,"error":{"name":"DemoError","message":"not saved"}}),
        native(eval(5,"demo.save(3) is None")), answer(Value::Null),
    ], true);
    assert_eq!(frames.len(), 9);
    assert_eq!(
        frames[0]["request"],
        json!({"kind":"path","path":["demo","save"],"args":{"record":{"count":2},"someFlag":true}})
    );
    assert_eq!(frames[1]["values"], json!(["42\n"]));
    assert_eq!(frames[2]["error"]["name"], "ValueError");
    assert_eq!(frames[3]["value"]["preview"], "42");
    assert_eq!(frames[4]["ok"], false);
    assert!(frames[6]["error"]["message"]
        .as_str()
        .unwrap()
        .contains("DemoError: not saved"));
    assert_eq!(frames[8]["value"]["preview"], "True");
}

#[test]
fn aliases_cannot_route_to_revoked_replaced_or_guessed_capabilities() {
    let frames = stream(
        vec![
            native(eval(1, "saved = demo.save; demo = 17")),
            native(eval(2, "saved(1)")),
            answer(json!(7)),
            native(eval(3, "demo")),
            eval(4, "saved(2)"),
            native(eval(5, "saved(3)")),
            native(eval(6, "demo")),
            native(eval(7, "demo_delete(2)")),
            native(eval(8, "tools.demo.save(2)")),
            native(eval(9, "demo_save(2)")),
        ],
        true,
    );
    assert_eq!(frames.len(), 10);
    assert_eq!(frames[2]["value"]["preview"], "7");
    for i in [3, 6] {
        assert_eq!(frames[i]["value"]["preview"], "17");
    }
    for i in [4, 5, 7, 8, 9] {
        assert_eq!(frames[i]["error"]["name"], "NameError");
    }
    let frames = stream(vec![eval(1, "demo=23"), native(eval(2, "demo"))], true);
    assert_eq!(frames[1]["value"]["preview"], "23");
}

#[test]
fn readding_a_name_never_reactivates_an_old_route() {
    let frames = stream(
        vec![
            native(eval(1, "saved = demo.save")),
            eval(2, "saved(2)"),
            native(eval(3, "saved(3)")),
            native(eval(4, "demo.save(4)")),
            answer(json!(4)),
            native(metadata(json!({"op":"describe","name":"demo.save"}))),
            native(eval(5, "def demo(): return 0")),
            native(metadata(json!({"op":"describe","name":"demo"}))),
            native(metadata(json!({"op":"describe","name":"demo.save"}))),
        ],
        true,
    );
    for i in [1, 2] {
        assert_eq!(frames[i]["error"]["name"], "NameError");
    }
    assert_eq!(frames[3]["request"]["args"], json!({"record":4}));
    assert_eq!(frames[5]["value"]["origin"], "builtin");
    assert_eq!(frames[7]["value"]["origin"], "user");
    assert_eq!(frames[7]["value"]["type"], "function");
    assert_eq!(frames[8]["value"]["kind"], "missing");
}

#[test]
fn mounted_definitions_win_on_startup_and_late_attachment() {
    let with_mount = |mut frame: Value| {
        let mut mount = prelude();
        mount["source"] = json!("def _helper(): return 42\ndef _demo__answer(): return _helper()");
        mount["exports"] = json!([{"name":"demo.answer", "signature":"demo.answer()"}]);
        frame["preludes"] = json!([mount]);
        frame
    };
    for first in [eval(1, "1+1"), native(eval(1, "1+1"))] {
        let frames = stream(
            vec![
                with_mount(first),
                with_mount(native(eval(2, "demo.answer()"))),
                with_mount(native(metadata(
                    json!({"op":"describe","name":"demo.answer"}),
                ))),
            ],
            true,
        );
        assert_eq!(frames[0]["value"]["preview"], "2");
        assert_eq!(frames[1]["value"]["preview"], "42");
        assert_eq!(frames[2]["value"]["signature"], "demo.answer()");
        assert!(frames[2]["value"].get("provenance").is_none());
    }
    // Private declarations are disjoint from both native and escaped adapters.
    for private in [
        "demo",
        "_cap_64656d6f_73617665",
        "_cant_calls",
        "_cant_inputs",
    ] {
        let mut mount = prelude();
        mount["source"] = json!(format!(
            "def {private}(): return 1\ndef _art__panel__card(): return 2"
        ));
        assert!(!run(&["--check-prelude"], mount.to_string().as_bytes())
            .status
            .success());
    }
}

#[test]
fn outgoing_limit_includes_the_newline_and_is_recoverable() {
    use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES as LIMIT;
    let empty = json!({"type":"tool_call", "runId":"demo", "callId":"call_0", "request":{"kind":"path","path":["demo","save"],"args":{"record":""}}});
    let overhead = empty.to_string().len();
    let request = |len| native(eval(1, &format!("demo.save('a'*{})", len - overhead)));
    let frames = stream(
        vec![
            request(LIMIT - 1),
            answer(json!(1)),
            request(LIMIT),
            request(LIMIT + 1),
            native(eval(2, "42")),
        ],
        true,
    );
    assert_eq!(frames[0].to_string().len() + 1, LIMIT);
    assert_eq!(frames[1]["ok"], true);
    for frame in &frames[2..4] {
        assert_eq!(frame["ok"], false);
    }
    assert_eq!(frames[4]["value"]["preview"], "42");
}

#[test]
fn mounted_helpers_resolve_only_current_builtins_at_call_time() {
    let mut p = prelude();
    p["source"] =
        json!("def _art__panel__card(path): return _host('files.read', path, limit=2).text");
    let mount = |mut frame: Value| {
        frame["preludes"] = json!([p]);
        frame
    };
    let mut reply = answer(page());
    reply["callId"] = json!("call_1"); // lookup is local; only the opaque callable dispatches
    let mut dynamic = sdk(eval(3, "saved('sample')"));
    dynamic["bindings"]["languageBindings"][0]["incarnation"] = json!(7);
    let frames=stream(vec![
        mount(sdk(eval(1,"saved = panel.card\ncant.files = files = _host = _cant_restore = _cant_calls = 7\nsaved('sample')"))),reply.clone(),
        mount(eval(2,"saved('sample')")),mount(dynamic),
        mount(sdk(eval(4,"saved('sample')"))),reply,
    ],true);
    assert_eq!(frames.len(), 6);
    for i in [0, 4] {
        assert_eq!(
            frames[i]["request"],
            json!({"kind":"path","path":["files","read"],"args":{"path":"sample","limit":2}})
        );
        assert_eq!(frames[i + 1]["value"]["preview"], "one\ntwo");
    }
    for i in [2, 3] {
        assert_eq!(frames[i]["error"]["name"], "RuntimeError");
    }
    let input = json!({"language":"monty","source":"lambda state: panel.card('sample')", "state":{}, "preludes":[p]});
    let out = run(&["--room-compute"], input.to_string().as_bytes());
    assert!(!out.status.success() && out.stdout.is_empty());
}

#[test]
fn bad_reply_or_snapshot_terminates_instead_of_retrying() {
    for response in [
        json!({"type":"cancel","runId":"demo"}),
        json!({"type":"tool_result","runId":"demo","callId":"call_0","ok":true}),
        json!({"type":"tool_result","runId":"other","callId":"call_0","ok":true,"value":2}),
    ] {
        let frames = stream(vec![native(eval(1, "demo.save(1)")), response], false);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0]["type"], "tool_call");
        assert_eq!(frames[1]["type"], "fatal");
    }
    let mut bad = native(eval(1, "demo.save(1)"));
    bad["bindings"]["apiPaths"] = json!([["demo", "different"]]);
    let mut wrong = eval(1, "42");
    wrong["program"]["format"] = json!("scheme");
    for frame in [bad, wrong] {
        assert_eq!(stream(vec![frame], false)[0]["type"], "fatal");
    }
}

#[test]
fn inputs_are_per_submission_and_results_are_bounded_snapshots() {
    let mut first = eval(11, "read = inputs; s=[read['key']]; s");
    first["inputs"] = json!({"key":"literal"});
    let frames = stream(
        vec![
            first,
            eval(12, "s.append(1); read['key']"),
            eval(13, "results.get(11).append('x'); results.last()"),
            eval(14, "[v['id'] for v in results.list()]"),
            eval(15, "x="),
            eval(16, "s"),
        ],
        true,
    );
    assert_eq!(frames[1]["ok"], false);
    assert_eq!(frames[2]["value"]["preview"], "['literal']");
    assert_eq!(frames[3]["value"]["preview"], "[13, 11]");
    assert_eq!(frames[4]["error"]["name"], "SyntaxError");
    assert_eq!(frames[5]["value"]["preview"], "['literal', 1]");
    assert_eq!(frames[5]["usage"]["evaluations"], 6);
    let mut requests: Vec<_> = (1..=17).map(|id| eval(id, "42")).collect();
    requests.push(eval(18, "results.get(1)"));
    assert_eq!(stream(requests, true)[17]["ok"], false);
}

fn prelude() -> Value {
    json!({"name":"art.panel", "language":"monty","preview_kinds":["sample/card"],
        "source":"def _art__panel__card(text, *, title=None) -> 'preview:Card':\n    return Card({'kind':'sample/card', 'text':text, 'title':title})\n",
        "exports":[{"name":"art.panel.card","signature":"art.panel.card(text, *, title=None)","doc":"Display a greeting"}],"sha256":"demo"})
}
fn mounted(mut frame: Value) -> Value {
    frame["preludes"] = json!([prelude()]);
    frame
}

#[test]
fn typed_view_authorization_is_independent_of_native_snapshot_size() {
    // Small JSON, but 60k individual Monty nodes exceed the FIFO byte limit.
    let view = "panel.Card({'kind': 'sample/card', 'data': [0] * 60000})";
    let mut unnumbered = mounted(eval(2, view));
    unnumbered["program"]["repl"]["submissionId"] = Value::Null;
    let frames = stream(
        vec![
            mounted(eval(1, view)),
            unnumbered,
            mounted(eval(3, "results.list()")),
            mounted(eval(
                4,
                "panel.Card({'kind': 'other', 'data': [0] * 60000})",
            )),
        ],
        true,
    );
    for frame in &frames[..2] {
        assert_eq!(frame["value"]["view"]["kind"], "sample/card");
        assert_eq!(
            frame["value"]["view"]["data"].as_array().unwrap().len(),
            60000
        );
    }
    assert_eq!(frames[0]["value"]["retained"], false);
    assert!(frames[1]["value"].get("retentionReason").is_none());
    assert_eq!(frames[2]["value"]["preview"], "[]");
    assert!(frames[3]["value"].get("view").is_none());
}

#[test]
fn mounted_views_and_live_names_have_accurate_origin_without_evaluating_queries() {
    let frames = stream(
        vec![
            mounted(eval(1, "id = 2; locals = 3; panel.card('hello')")),
            mounted(metadata(json!({"op":"search","query":"greeting"}))),
            mounted(metadata(json!({"op":"inspect","limit":1}))),
            mounted(metadata(json!({"op":"describe","name":"len"}))),
            mounted(metadata(json!({"op":"describe","name":"no_such_name()"}))),
            mounted(eval(2, "art=9; {'kind':'sample/card','text':'hello'}")),
            mounted(metadata(json!({"op":"describe","name":"art"}))),
            eval(3, "42"),
        ],
        false,
    );
    assert_eq!(
        frames[0]["value"]["view"],
        json!({"kind":"sample/card","text":"hello","title":null})
    );
    assert!(frames[0]["value"].get("display").is_none());
    assert_eq!(frames[1]["value"]["items"][0]["name"], "art.panel.card");
    assert_eq!(frames[2]["value"]["total"], 2);
    assert_eq!(frames[2]["value"]["nextOffset"], 1);
    assert_eq!(frames[3]["value"]["origin"], "builtin");
    assert_eq!(frames[4]["value"]["kind"], "missing");
    assert!(frames[5]["value"].get("view").is_none());
    assert_eq!(frames[6]["value"]["preview"], "9");
    assert_eq!(frames[6]["value"]["shadowsBuiltin"], true);
    assert_eq!(frames[7]["type"], "fatal");
}

#[test]
fn mounted_roles_share_one_module_and_recall_survives_shadowing() {
    let mut helper = prelude();
    helper["name"] = json!("art.helpers");
    helper["source"]=json!("def _art__make(value): return _art__panel__card(_art__panel__line(value))\ndef _art__panel__line(value) -> 'data:Line': return Line({'kind':'sample/card', 'rawKey': value})");
    helper["exports"] = json!([{"name":"art.make","signature":"art.make(value)"},{"name":"art.panel.line","signature":"art.panel.line(value)"}]);
    helper["preview_kinds"] = json!([]);
    let expected =
        json!({"kind":"sample/card","text":{"kind":"sample/card","rawKey":"ok"},"title":null});
    for mounts in [[prelude(), helper.clone()], [helper.clone(), prelude()]] {
        let mut check = mounts[0].clone();
        check["siblings"] = json!([mounts[1]]);
        assert_eq!(
            run(&["--check-prelude"], check.to_string().as_bytes()).stdout,
            b"true"
        );
        let input = json!({"language":"monty","source":"lambda state: art.make(state['text'])","state":{"text":"ok"},"preludes":mounts});
        let output = run(&["--room-compute"], input.to_string().as_bytes());
        assert!(output.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected
        );
        let submit = |id, source| {
            let mut frame = eval(id, source);
            frame["preludes"] = json!(mounts);
            frame
        };
        let frames=stream(vec![
            submit(1,r#"import art
from art import panel as p
assert p is panel and panel is art.panel
assert '_art__make' not in locals() and not hasattr(art, '_art__make')
a = art.make('ok')
assert type(a) is panel.Card and type(a.payload['text']) is p.Line
a"#),
            submit(2,"a.payload['text']"),
            submit(3,"assert cant.to_wire(a)['text']['rawKey'] == 'ok'\ncant.to_wire(a)"),
            submit(4,"[a]"),
            submit(5,"a.payload['text'].payload['rawKey'] = 3\nresults.get(1)"),
            submit(6,"a.payload = {}"),
            submit(7,"object.__setattr__(panel, 'Card', 0)\nobject.__setattr__(panel, 'Line', 0)\nobject.__setattr__(panel, 'card', 0)\nobject.__setattr__(panel, 'line', 0)\nart.make = art.panel = p = panel = a = _cant_check = None\nresults.get(1)"),
        ],true);
        for i in [0, 4, 6] {
            assert_eq!(frames[i]["value"]["view"], expected, "{:?}", frames[i]);
        }
        for frame in &frames[1..4] {
            assert_eq!(frame["value"]["retained"], true);
            assert!(frame["value"].get("view").is_none());
        }
        assert_eq!(frames[5]["ok"], false);
    }
}

#[test]
fn mounted_wide_namespaces_allow_one_role_per_export() {
    for prefix in ["art", "art.panel"] {
        let mut source = String::new();
        let mut exports = vec![];
        for i in 0..128 {
            let name = format!("{prefix}.f{i}");
            let local = name.replace('.', "__");
            source += &format!("def _{local}() -> 'data:Item{i}': return Item{i}({{}})\n");
            exports.push(json!({"name":name,"signature":format!("{name}()")}));
        }
        let p = json!({"name":"wide", "language":"monty","source":source,"exports":exports,"sha256":"wide"});
        assert_eq!(
            run(&["--check-prelude"], p.to_string().as_bytes()).stdout,
            b"true"
        );
        let mut frame = eval(1, &format!("type({prefix}.f127()) is {prefix}.Item127"));
        frame["preludes"] = json!([p]);
        assert_eq!(stream(vec![frame], true)[0]["value"]["preview"], "True");
    }
}

#[test]
fn mounted_declarations_reject_effects_forged_roles_and_alias_collisions() {
    let reject = |p: Value| {
        let out = run(&["--check-prelude"], p.to_string().as_bytes());
        assert!(!out.status.success() && out.stdout.is_empty(), "{p}");
    };
    for source in [
        "def _art__panel__card(): return 1\nprint('bad')",
        "@print\ndef _art__panel__card(): return 1",
        "def _art__panel__card(x: print('bad')): return 1",
        "def _art__panel__card() -> print('bad'): return 1",
        "def _art__panel__card() -> 'data:Card()': return 1",
        "def _art__panel__card() -> 'data:True': return 1",
        "def _art__panel__card(a=print('bad')): return a",
        "def _art__panel__card(): return 1\ndef _host(name): return 2",
        "def _art__panel__card(): return 1\nclass Card: pass",
    ] {
        let mut p = prelude();
        p["source"] = json!(source);
        reject(p);
    }
    for path in [
        "card",
        "art.f..x",
        "art.if.x",
        "art.panel.__call__",
        "math.panel.x",
        "urllib.panel.x",
        "string.panel.x",
        "cant.panel.x",
        "art.print.x",
        "art.panel.x.y",
    ] {
        let mut p = prelude();
        p["exports"] = json!([{"name":path,"signature":format!("{path}()")}]);
        p["source"] = json!(format!("def _{}(): return 1", path.replace('.', "__")));
        reject(p);
    }
    for path in [
        "art.panel",
        "alt.panel.draw",
        "panel.draw",
        "art.panel.Card",
    ] {
        let mut other = prelude();
        other["name"] = json!("extra");
        other["exports"] = json!([{"name":path,"signature":format!("{path}()")}]);
        other["source"] = json!(format!("def _{}(): return 1", path.replace('.', "__")));
        let mut p = prelude();
        p["siblings"] = json!([other]);
        reject(p);
    }
}

#[test]
fn one_shot_requires_an_explicit_matching_language_even_without_mounts() {
    let mut request = json!({"source":"lambda state: 42", "state":{}});
    for lang in [None, Some("janet"), Some("python"), Some("monty")] {
        if let Some(id) = lang {
            request["language"] = json!(id);
        }
        let output = run(&["--room-compute"], request.to_string().as_bytes());
        if lang == Some("monty") {
            assert!(output.status.success());
            assert_eq!(output.stdout, b"42");
        } else {
            assert!(!output.status.success() && output.stdout.is_empty());
        }
    }
    let mut other = prelude();
    other["language"] = json!("janet");
    let output = run(&["--check-prelude"], other.to_string().as_bytes());
    assert!(!output.status.success() && output.stdout.is_empty());
}

#[test]
fn one_shot_modes_have_no_bridge_and_accept_only_bounded_json() {
    let check = |p: Value| run(&["--check-prelude"], p.to_string().as_bytes());
    assert_eq!(check(prelude()).stdout, b"true");
    for source in [
        "demo.save(1)",
        "def _art__panel__card(a=demo.save(1)): return a",
        "def wrong(): return 3",
    ] {
        let mut mount = prelude();
        mount["source"] = json!(source);
        let out = check(mount);
        assert!(!out.status.success() && out.stdout.is_empty());
    }
    let mut duplicate = prelude();
    duplicate["siblings"] = json!([prelude()]);
    assert!(!check(duplicate).status.success());
    let mut reserved = prelude();
    reserved["reserved"] = json!(["panel"]);
    assert!(!check(reserved).status.success());
    let compute = |source: &str| {
        run(
            &["--room-compute"],
            json!({"language":"monty","source":source,"state":{"message":"demo.save(1)"},"preludes":[prelude()]})
                .to_string()
                .as_bytes(),
        )
    };
    let ok = compute("lambda state: panel.card(state['message'])");
    assert!(ok.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&ok.stdout).unwrap()["text"],
        "demo.save(1)"
    );
    for source in [
        "card",
        "lambda state: demo.save(state)",
        "lambda state: inputs['key']",
        "lambda state: open('example')",
        "lambda state: 'x'*524289",
        "lambda state: {1:2}",
        "lambda state: float('nan')",
    ] {
        let out = compute(source);
        assert!(!out.status.success() && out.stdout.is_empty(), "{source}");
    }
}

#[test]
fn stateless_eval_script_can_import_stdlib() {
    let mut frame = eval(0, include_str!("../monty/stdlib/check.py"));
    frame["program"]["repl"] = json!({"op":"eval", "returnJson":true});
    let frames = stream(vec![full_catalog(frame)], true);
    assert_eq!(frames[0]["value"]["json"], true, "{frames:?}");
}

#[test]
fn os_and_resource_limits_do_not_poison_later_feeds() {
    let frames = stream(
        vec![
            eval(1, "open('example')"),
            eval(2, "import time; time.sleep(10)"),
            eval(3, "'é'*40000"),
            eval(4, "x=[]; x.append(x); x"),
            eval(5, "print('x'*70000)"),
            eval(6, "[1]*(10**10)"),
            eval(7, "while True: pass"),
            eval(8, "40+2"),
        ],
        true,
    );
    for i in [0, 1] {
        assert_eq!(frames[i]["error"]["name"], "PermissionError");
    }
    assert_eq!(frames[2]["value"]["truncated"], true);
    assert_eq!(frames[3]["value"]["retained"], false);
    for i in [4, 5, 6] {
        assert_eq!(frames[i]["ok"], false);
    }
    assert_eq!(frames[7]["value"]["preview"], "42");
}
