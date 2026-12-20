use super::*;

fn tool(serial: u32) -> Binding<'static> {
    Binding {
        serial,
        name: "demo/read",
        doc: "(demo/read path)\n\nRead a fixture.",
    }
}
fn vm() -> Vm {
    let mut vm = Vm::new().unwrap();
    vm.install(&[tool(1)]).unwrap();
    vm
}
fn rows(vm: &mut Vm, name: Option<&str>) -> Vec<Visible> {
    let Discovery::Rows(items) = vm.discover(name).unwrap() else {
        panic!("discovery limit")
    };
    items
}
fn exact(vm: &mut Vm, name: &str) -> Option<Visible> {
    let mut items = rows(vm, Some(name));
    assert!(items.len() <= 1);
    assert!(items.iter().all(|row| row.name == name));
    items.pop()
}
fn eval(vm: &mut Vm, code: &str) -> Value {
    match vm.eval(code, &BTreeMap::new()).unwrap().event {
        Event::Complete(v) => v,
        other => panic!("{code}: {other:?}"),
    }
}
fn call(vm: &mut Vm, code: &str) -> (u32, Vec<Value>) {
    match vm.eval(code, &BTreeMap::new()).unwrap().event {
        Event::Call { serial, args } => (serial, args),
        other => panic!("{code}: {other:?}"),
    }
}
fn reply(vm: &mut Vm, value: &Value) -> Value {
    match vm.resume(Ok(value)).unwrap().event {
        Event::Complete(v) => v,
        other => panic!("{other:?}"),
    }
}
// Exercise the release image on every native target, including Linux ARM64,
// before installing any host bindings.
#[test]
fn native_startup() {
    let mut vm = Vm::new().unwrap();
    assert_eq!(
        eval(&mut vm, r#"(get ["ready"] 0)"#),
        Value::String("ready".into())
    );
}
#[test]
fn lifecycle() {
    let mut first = vm();
    assert!(Vm::new().is_err());
    assert_eq!(eval(&mut first, "(+ 40 2)"), Value::I64(42));
    drop(first);
    let mut next = Vm::new().unwrap();
    assert_eq!(exact(&mut next, "demo/read"), None);
}
#[test]
fn native_help_and_shadow() {
    let mut vm = vm();
    assert_eq!(exact(&mut vm, "demo/read").unwrap().origin, Origin::Host(1));
    assert!(matches!(
        exact(&mut vm, "print"),
        Some(Visible {
            origin: Origin::Core,
            doc: Some(_),
            ..
        })
    ));
    let doc = vm.eval("(doc demo/read)", &BTreeMap::new()).unwrap();
    assert!(doc.console.contains("Read a fixture."), "{doc:?}");
    assert!(
        vm.eval("(doc \"demo/\")", &BTreeMap::new())
            .unwrap()
            .console
            .contains("demo/read")
    );
    eval(&mut vm, "(def demo/read \"My own doc.\" demo/read)");
    let user = exact(&mut vm, "demo/read").unwrap();
    assert_eq!(
        user.origin,
        Origin::User {
            shadows_builtin: true
        }
    );
    assert_eq!(user.doc.unwrap().text, "My own doc.");
    vm.install(&[tool(2)]).unwrap();
    assert!(
        vm.eval("(doc demo/read)", &BTreeMap::new())
            .unwrap()
            .console
            .contains("My own doc.")
    );
    assert_eq!(call(&mut vm, "(demo/read)").0, 1);
}
#[test]
fn native_help_after_retirement() {
    let mut vm = vm();
    assert!(
        vm.eval("(doc demo/read)", &BTreeMap::new())
            .unwrap()
            .console
            .contains("Read a fixture.")
    );
    vm.install(&[]).unwrap();
    assert_eq!(exact(&mut vm, "demo/read"), None);
    let miss = vm.eval("(doc demo/read)", &BTreeMap::new()).unwrap();
    assert_eq!(miss.event, Event::Complete(Value::Nil));
    assert_eq!(miss.console, "symbol demo/read not found.\n");
}
#[test]
fn raw_yield_and_resumption() {
    let mut vm = vm();
    let (id, args) = call(&mut vm, "(demo/read :k nil :k false :tail)");
    assert_eq!(id, 1);
    assert_eq!(
        args,
        [
            Value::Keyword("k".into()),
            Value::Nil,
            Value::Keyword("k".into()),
            Value::Bool(false),
            Value::Keyword("tail".into())
        ]
    );
    assert_eq!(reply(&mut vm, &Value::Null), Value::Null);
    eval(&mut vm, "(def alias demo/read)");
    vm.install(&[tool(2)]).unwrap();
    assert_eq!(call(&mut vm, "(demo/read (alias))").0, 1);
    assert_eq!(
        vm.resume(Ok(&Value::I64(7))).unwrap().event,
        Event::Call {
            serial: 2,
            args: vec![Value::I64(7)]
        }
    );
    assert_eq!(reply(&mut vm, &Value::I64(9)), Value::I64(9));
    vm.install(&[]).unwrap();
    assert_eq!(exact(&mut vm, "demo/read"), None);
    assert_eq!(call(&mut vm, "(alias)").0, 1);
}
#[test]
fn catchable_error() {
    let mut vm = vm();
    let error = Value::Struct(vec![(
        Key::Keyword("name".into()),
        Value::String("ReadError".into()),
    )]);
    call(&mut vm, "(protect (demo/read))");
    assert_eq!(
        vm.resume(Err(&error)).unwrap().event,
        Event::Complete(Value::Tuple(vec![Value::Bool(false), error.clone()]))
    );
    call(&mut vm, "(demo/read)");
    assert_eq!(vm.resume(Err(&error)).unwrap().event, Event::Failed(error));
    assert_eq!(eval(&mut vm, "1"), Value::I64(1));
}

#[test]
fn distinct_null_and_exact_keys() {
    let mut vm = vm();
    assert_eq!(
        vm.eval("(print cant/null)", &BTreeMap::new())
            .unwrap()
            .console,
        "cant/null\n"
    );
    let nested = Value::Tuple(vec![
        Value::Null,
        Value::Bool(false),
        Value::I64(0),
        Value::String("été\0".into()),
    ]);
    let record = Value::Struct(vec![
        (Key::String("buildID".into()), nested.clone()),
        (Key::Keyword("buildID".into()), Value::Bool(true)),
        (Key::String("present".into()), Value::Null),
    ]);
    call(&mut vm, "(def result (demo/read))");
    reply(&mut vm, &record);
    assert_eq!(eval(&mut vm, "(get result \"buildID\")"), nested);
    assert_eq!(eval(&mut vm, "(get result :buildID)"), Value::Bool(true));
    assert_eq!(
        eval(&mut vm, "(= cant/null (get result \"present\" false))"),
        Value::Bool(true)
    );
    assert_eq!(eval(&mut vm, "(get result \"missing\")"), Value::Nil);
    assert!(matches!(
        vm.eval("(put result :x 1)", &BTreeMap::new())
            .unwrap()
            .event,
        Event::Failed(_)
    ));
    assert_eq!(
        call(&mut vm, "(demo/read {\"aA\" [cant/null false]})").1,
        vec![Value::Struct(vec![(
            Key::String("aA".into()),
            Value::Tuple(vec![Value::Null, Value::Bool(false)])
        )])]
    );
}
#[test]
fn exact_numbers() {
    let mut vm = vm();
    for x in [
        Value::I64(-1),
        Value::I64(i64::MIN),
        Value::I64(i64::MAX),
        Value::I64((1 << 53) + 1),
        Value::U64(u64::MAX),
        Value::F64(-0.0),
        Value::F64(1.5),
    ] {
        call(&mut vm, "(demo/read)");
        assert_eq!(reply(&mut vm, &x), x);
    }
    assert_eq!(
        eval(&mut vm, "(int/u64 \"18446744073709551615\")"),
        Value::U64(u64::MAX)
    );
    assert_eq!(
        eval(&mut vm, "(int/s64 \"-9007199254740993\")"),
        Value::I64(-9007199254740993)
    );
    assert!(matches!(
        vm.eval("(demo/read 9007199254740993)", &BTreeMap::new())
            .unwrap()
            .event,
        Event::Failed(_)
    ));
    for f in [f64::NAN, f64::INFINITY, 9007199254740992.0] {
        assert!(Encoder::default().value(&Value::F64(f), 0).is_err());
    }
}
#[test]
fn definitions_are_data_not_source() {
    let mut vm = vm();
    let doc = "\") (def injected 42) #";
    vm.install(&[Binding { doc, ..tool(2) }]).unwrap();
    assert_eq!(exact(&mut vm, "injected"), None);
    assert!(
        vm.eval("(doc demo/read)", &BTreeMap::new())
            .unwrap()
            .console
            .contains("injected")
    );
    for invalid in [
        vec![tool(0)],
        vec![tool(u32::MAX)],
        vec![tool(3), tool(4)],
        vec![
            tool(3),
            Binding {
                name: "other",
                ..tool(3)
            },
        ],
        vec![Binding {
            name: "bad name",
            ..tool(3)
        }],
        vec![Binding {
            doc: "\0",
            ..tool(3)
        }],
        vec![Binding {
            name: "cant/null",
            ..tool(3)
        }],
        vec![Binding {
            name: "inputs",
            ..tool(3)
        }],
    ] {
        assert!(vm.install(&invalid).is_err());
        assert_eq!(exact(&mut vm, "demo/read").unwrap().origin, Origin::Host(2));
    }
}
#[test]
fn restricted_core_and_invalid_forms() {
    let mut vm = vm();
    for name in [
        "file/open",
        "os/execute",
        "ffi/call",
        "native",
        "yield",
        "eval",
        "fiber/current",
        "emit",
        "unmarshal",
        "marshal",
        "ffi/native",
        "file/read",
        "os/spawn",
        "net/connect",
        "dyn",
        "fiber/new",
        "resume",
        "require",
        "import",
        "compile",
        "asm",
        "macex",
        "macex1",
        "defmacro",
        "eval-string",
        "curenv",
        "root-env",
        "module/find",
        "--",
    ] {
        assert_eq!(exact(&mut vm, name), None);
    }
    for source in [
        "",
        "# only a comment",
        "(",
        "(def never 1) (",
        "(demo/read (fn [] 42))",
    ] {
        assert!(
            matches!(
                vm.eval(source, &BTreeMap::new()).unwrap().event,
                Event::Failed(_)
            ),
            "{source}"
        );
    }
    assert_eq!(exact(&mut vm, "never"), None);
    assert!(matches!(
        eval(&mut vm, "(defn identity [x] x)"),
        Value::Opaque(_)
    ));
    assert_eq!(eval(&mut vm, "(identity 8)"), Value::I64(8));
}
#[test]
fn output_and_pending_lifecycle() {
    let mut vm = vm();
    let step = vm
        .eval(
            "(do (print \"before\") (demo/read) (print \"after\"))",
            &BTreeMap::new(),
        )
        .unwrap();
    assert_eq!(step.console, "before\n");
    assert!(matches!(step.event, Event::Call { .. }));
    assert!(vm.eval("1", &BTreeMap::new()).is_err());
    assert!(vm.discover(Some("get")).is_err());
    assert!(vm.discover(None).is_err());
    assert_eq!(
        vm.discover(Some(&"x".repeat(1025))).unwrap(),
        Discovery::Limit
    );
    assert!(vm.install(&[]).is_err());
    assert_eq!(vm.resume(Ok(&Value::Nil)).unwrap().console, "after\n");
    assert!(vm.resume(Ok(&Value::Nil)).is_err());
    let step = vm
        .eval(
            &format!("(print \"{}\")", "x".repeat(CONSOLE)),
            &BTreeMap::new(),
        )
        .unwrap();
    assert!(matches!(step.event, Event::Failed(_)));
    assert!(step.console.is_empty());
    assert_eq!(
        vm.eval("(print \"ok\")", &BTreeMap::new()).unwrap().console,
        "ok\n"
    );
}
#[test]
fn limits_and_bad_values() {
    let mut vm = vm();
    eval(&mut vm, "(def cycle @[0])");
    assert!(matches!(
        vm.eval(
            "(do (put cycle 0 cycle) (demo/read cycle))",
            &BTreeMap::new()
        )
        .unwrap()
        .event,
        Event::Failed(_)
    ));
    assert_eq!(eval(&mut vm, "2"), Value::I64(2));
    assert!(vm.eval(&"x".repeat(CAP + 1), &BTreeMap::new()).is_err());
    let key = Key::String("a".into());
    for v in [
        Value::Struct(vec![(key.clone(), Value::Nil)]),
        Value::Struct(vec![(key.clone(), Value::Null), (key, Value::Null)]),
        Value::Opaque("function".into()),
        Value::Tuple(vec![Value::Null; NODES]),
    ] {
        assert!(Encoder::default().value(&v, 0).is_err());
    }
    for bytes in [&b"?"[..], b"s\x01\0\0\0\xff", b"[\x01\0\0\0"] {
        assert!(Reader::new(bytes).value(0).is_err());
    }
}

#[test]
fn malformed_or_oversized_payloads_do_not_silently_truncate() {
    let mut vm = vm();
    let mut value = Value::String("payload".into());
    for _ in 0..=DEPTH {
        value = Value::Tuple(vec![value]);
    }
    assert!(Encoder::default().value(&value, 0).is_err());
    assert!(
        Encoder::default()
            .value(&Value::String("x".repeat(CAP)), 0)
            .is_err()
    );
    assert!(Reader::new(b"s\xfe\xff\xff\xff").value(0).is_err());
    let mut input = Reader::new(b"nn");
    assert_eq!(input.value(0).unwrap(), Value::Nil);
    assert!(input.finish().is_err());
    // A cyclic tree is not the only way to exceed the traversal budget.
    eval(&mut vm, "(def grow (fn [x] [x x]))");
    let shared = format!("{}0{}", "(grow ".repeat(17), ")".repeat(17));
    assert!(matches!(
        vm.eval(&shared, &BTreeMap::new()).unwrap().event,
        Event::Failed(_)
    ));
}

#[test]
fn parse_all_before_effects() {
    let mut vm = vm();
    for tail in ["(", "] trailing", "\"unfinished", &"0 ".repeat(4094)] {
        let code = format!(
            "(def unseen 1) (print 2) (loop [i :range [2] :when true] (demo/read i)) {tail}"
        );
        let step = vm.eval(&code, &BTreeMap::new()).unwrap();
        assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
        assert!(step.console.is_empty());
        assert_eq!(exact(&mut vm, "unseen"), None);
    }
    assert_eq!(
        eval(&mut vm, &format!("{}nil", "1 ".repeat(4095))),
        Value::Nil
    );
    // Intermediate results need not be representable at the boundary.
    assert_eq!(
        eval(&mut vm, "(def a @[0]) (put a 0 a) (def x 3) (+ x 4)"),
        Value::I64(7)
    );
}

#[test]
fn later_errors_stop_without_rollback() {
    let mut vm = vm();
    for failure in ["unbound", "(error :stop)", "(demo/read (fn [] 1))"] {
        let code = format!(r#"(def saved (demo/read 7)) (print saved) {failure} (demo/read 8)"#);
        assert_eq!(call(&mut vm, &code), (1, vec![Value::I64(7)]));
        let step = vm.resume(Ok(&Value::I64(42))).unwrap();
        assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
        assert_eq!(step.console, "42\n");
        assert_eq!(eval(&mut vm, "saved"), Value::I64(42));
    }
    // A yielding macro is a compile error, never a host call.
    let step = vm
        .eval("(def m :macro (fn [] (demo/read))) (m)", &BTreeMap::new())
        .unwrap();
    assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
    // Console cap is shared across the forms in one step.
    let code = format!(r#"(print 1) (print "{}")"#, "x".repeat(CONSOLE - 1));
    let step = vm.eval(&code, &BTreeMap::new()).unwrap();
    assert!(matches!(step.event, Event::Failed(_)));
    assert_eq!(step.console, "1\n");
}

#[test]
fn literal_inputs_are_fresh_but_explicit_copies_persist() {
    let mut vm = vm();
    let literal = "\"; (demo/read)\nλ\0";
    let first = BTreeMap::from([
        ("x".into(), literal.into()),
        (literal.into(), String::new()),
    ]);
    let code = r#"
        (defn read-x [] (get inputs "x"))
        (def saved inputs)
        (demo/read (read-x))
        [(get inputs (read-x)) (read-x)]"#;
    let step = vm.eval(code, &first).unwrap();
    let text = Value::String(literal.into());
    assert_eq!(
        step.event,
        Event::Call {
            serial: 1,
            args: vec![text.clone()]
        }
    );
    assert_eq!(
        reply(&mut vm, &Value::Nil),
        Value::Tuple(vec![Value::String(String::new()), text.clone()])
    );
    assert_eq!(eval(&mut vm, "(read-x)"), Value::Nil);
    assert_eq!(eval(&mut vm, r#"(get saved "x")"#), text);
    let second = BTreeMap::from([("x".into(), "two".into())]);
    assert_eq!(
        vm.eval("(read-x)", &second).unwrap().event,
        Event::Complete(Value::String("two".into()))
    );
    let doc = vm.eval("(doc inputs)", &first).unwrap();
    assert!(doc.console.contains("Immutable literal strings"));
    assert!(!doc.console.contains("demo/read"));
    for bad in [
        "(",
        "(set inputs {})",
        "(def inputs (demo/read))",
        "(var inputs {})",
        "(def [inputs] [1])",
        "(def inputs missing)",
        r#"(put inputs "x" 1)"#,
        "(error inputs)",
    ] {
        let step = vm.eval(bad, &first).unwrap();
        assert!(matches!(step.event, Event::Failed(_)), "{bad}: {step:?}");
        assert_eq!(exact(&mut vm, "inputs").unwrap().origin, Origin::Core);
        assert_eq!(
            eval(&mut vm, "[(empty? inputs) (read-x)]"),
            Value::Tuple(vec![Value::Bool(true), Value::Nil])
        );
    }
    assert_eq!(eval(&mut vm, "(let [inputs 5] inputs)"), Value::I64(5));
}

#[test]
fn repeated_suspension_keeps_forms_and_inputs_alive() {
    let mut vm = vm();
    let inputs = BTreeMap::from([("suffix".into(), "done".into())]);
    let mut step = vm
        .eval(
            r#"
        (defn read-one [i] (demo/read i))
        (def numbers (map read-one (range 32)))
        (print (get inputs "suffix"))
        (demo/read (last numbers))
        (reduce + 0 numbers)"#,
            &inputs,
        )
        .unwrap();
    for i in 0..32 {
        assert_eq!(
            step.event,
            Event::Call {
                serial: 1,
                args: vec![Value::I64(i)]
            }
        );
        assert!(step.console.is_empty());
        step = vm.resume(Ok(&Value::I64(i + 1))).unwrap();
    }
    assert_eq!(step.console, "done\n");
    assert_eq!(
        step.event,
        Event::Call {
            serial: 1,
            args: vec![Value::I64(32)]
        }
    );
    assert_eq!(reply(&mut vm, &Value::Nil), Value::I64(528));
    call(&mut vm, "(demo/read) (demo/read)");
    drop(vm);
    let mut next = Vm::new().unwrap();
    assert_eq!(eval(&mut next, "(empty? inputs)"), Value::Bool(true));
    assert_eq!(exact(&mut next, "numbers"), None);
}

#[test]
fn loop_modifiers_expand_without_general_eval() {
    let mut vm = vm();
    let code = r#"
        (def seen @[])
        (loop [i :range [1 5] :when (> i 1) :unless (= i 3)
               :let [n (* i 10)] :repeat 2]
          (array/push seen n))
        seen"#;
    assert_eq!(
        eval(&mut vm, code),
        Value::Tuple(vec![
            Value::I64(20),
            Value::I64(20),
            Value::I64(40),
            Value::I64(40)
        ])
    );

    // Even a macro supplying an actual wrapper literal cannot suspend the
    // compiler and cause a host call. Only runtime fibers may do that.
    let code = "(def expand :macro (fn [] ~(as-macro ,demo/read 1))) (expand)";
    let step = vm.eval(code, &BTreeMap::new()).unwrap();
    assert!(
        matches!(step.event, Event::Failed(Value::String(ref msg)) if msg.contains("(macro)")),
        "{step:?}"
    );
    let filtered = "(loop [x :in [1 2] :when (= x 2)] (demo/read x))";
    assert_eq!(call(&mut vm, filtered), (1, vec![Value::I64(2)]));
    assert_eq!(reply(&mut vm, &Value::Nil), Value::Nil);
    vm.install(&[]).unwrap();
    let denied = vm.eval(filtered, &BTreeMap::new()).unwrap();
    assert!(
        matches!(denied.event, Event::Failed(Value::String(ref msg)) if msg.contains("unknown symbol demo/read")),
        "{denied:?}"
    );
}

#[test]
fn restricted_library_supports_data_pipelines() {
    let mut vm = vm();
    let code = r#"
        (def data (thaw-keep-keys {"labels" [" one " "two"]}))
        (def names (get data "labels"))
        (array/push names "three")
        (def labels (map string/trim (get (freeze data) "labels")))
        (defn suffix [s] (fn [x] (string/has-suffix? s x)))
        (def ends-e (suffix "e"))
        (def seen @[])
        (each x labels (when (ends-e x) (array/push seen x)))
        (eachp [k v] {:tag 4} (array/push seen (case k :tag v)))
        (for i 0 2 (array/push seen (* 2 i)))
        (loop [i :range [2 4]] (unless (< i 3) (array/push seen i)))
        [(string/replace-all "-" "/" (string/join (slice labels 0 2) "-"))
         seen (apply + (range 4))
         (cond (and (has-key? data "labels") (not (nil? names))) (type labels))]"#;
    assert_eq!(
        eval(&mut vm, code),
        Value::Tuple(vec![
            Value::String("one/two".into()),
            Value::Tuple(vec![
                Value::String("one".into()),
                Value::String("three".into()),
                Value::I64(4),
                Value::I64(0),
                Value::I64(2),
                Value::I64(3)
            ]),
            Value::I64(6),
            Value::Keyword("array".into())
        ])
    );
}

// Only the VM seam: synthetic bindings and literal replies. The runner tests
// own wire validation, dispatch counts and actual file reads.
#[test]
fn documented_workflows() {
    let mut vm = Vm::new().unwrap();
    let names = [
        "files/read",
        "jobs/start",
        "jobs/tail",
        "room/put",
        "room/get",
    ];
    let bindings = names
        .into_iter()
        .enumerate()
        .map(|(i, name)| Binding {
            serial: i as u32 + 1,
            name,
            doc: "Fixture help.",
        })
        .collect::<Vec<_>>();
    vm.install(&bindings).unwrap();
    let field = |name: &str, value: &str| {
        Value::Struct(vec![(
            Key::Keyword(name.into()),
            Value::String(value.into()),
        )])
    };
    let source = r##"(doc "files/")
        (doc files/read)
        (def headings
          (->> (get (files/read "README.md" :limit 80) :text)
               (string/split "\n")
               (filter (partial string/has-prefix? "# "))))
        (first headings)"##;
    let step = vm.eval(source, &BTreeMap::new()).unwrap();
    assert!(step.console.contains("files/read") && step.console.contains("Fixture help."));
    assert!(
        matches!(step.event, Event::Call { serial: 1, .. }),
        "{step:?}"
    );
    assert_eq!(
        reply(&mut vm, &field("text", "# Build\nParagraph")),
        Value::String("# Build".into())
    );

    assert_eq!(
        call(
            &mut vm,
            r#"(def test-run (jobs/start ["cargo" "test" "-q"] :notify :active))"#
        )
        .0,
        2
    );
    let job = field("id", "task");
    assert_eq!(reply(&mut vm, &job), job);
    assert_eq!(
        call(
            &mut vm,
            "(-> test-run (get :id) (jobs/tail :max-bytes 4096) (get :output))"
        )
        .0,
        3
    );
    assert_eq!(
        reply(&mut vm, &field("output", "ok")),
        Value::String("ok".into())
    );

    let report = r#"
        (def report (room/put "room/report"
          {"buildID" "A7" "details" {"basedOn" false "note" cant/null}}
          :based-on 0))
        (-> report (get :key) (room/get) (get-in ["details" "basedOn"]))"#;
    let (id, args) = call(&mut vm, report);
    assert_eq!(id, 4);
    let next = vm.resume(Ok(&field("key", "room/report"))).unwrap();
    assert_eq!(
        next.event,
        Event::Call {
            serial: 5,
            args: vec![Value::String("room/report".into())]
        }
    );
    assert_eq!(reply(&mut vm, &args[1]), Value::Bool(false));
    let conflict = r#"(def [ok result] (protect (room/put "room/report" {} :based-on 0)))
        [ok (get result :name)]"#;
    assert_eq!(call(&mut vm, conflict).0, 4);
    let failure = field("name", "RoomEnvError");
    let step = vm.resume(Err(&failure)).unwrap();
    assert_eq!(
        step.event,
        Event::Complete(Value::Tuple(vec![
            Value::Bool(false),
            Value::String("RoomEnvError".into())
        ]))
    );
    assert_eq!(
        call(
            &mut vm,
            r#"(protect (room/get "missing")) (def later 9) (room/get "existing") later"#
        )
        .0,
        5
    );
    assert!(matches!(
        vm.resume(Err(&failure)).unwrap().event,
        Event::Call { serial: 5, .. }
    ));
    assert_eq!(reply(&mut vm, &Value::Null), Value::I64(9));
    assert_eq!(eval(&mut vm, "later"), Value::I64(9));
}

#[test]
fn discovery_resolves_owners_before_filtering() {
    let mut vm = vm();
    let host = exact(&mut vm, "demo/read").unwrap();
    assert_eq!(host.origin, Origin::Host(1));
    assert!(host.doc.is_none());
    eval(
        &mut vm,
        r#"
        (def alias demo/read)
        (def demo/read {:serial 2} alias)
        (def print nil)
        (def λ false)"#,
    );
    for (id, shadow) in [(1, true), (0, false), (2, true)] {
        if id == 0 {
            vm.install(&[]).unwrap();
        } else {
            vm.install(&[tool(id)]).unwrap();
        }
        let all = rows(&mut vm, None);
        assert!(all.windows(2).all(|w| w[0].name < w[1].name));
        assert!(
            !all.iter()
                .any(|r| matches!(r.name.as_str(), "out" | "err" | "module-paths"))
        );
        for (name, shadows_builtin) in [
            ("demo/read", shadow),
            ("alias", false),
            ("print", true),
            ("λ", false),
        ] {
            let row = all.iter().find(|r| r.name == name).unwrap();
            assert_eq!(exact(&mut vm, name).as_ref(), Some(row));
            assert_eq!(row.origin, Origin::User { shadows_builtin });
            assert_eq!(row.doc, None);
        }
    }
    assert_eq!(call(&mut vm, "(demo/read)").0, 1);
    reply(&mut vm, &Value::Nil);
}

#[test]
fn discovery_never_calls_shadowed_helpers_or_walks_graphs() {
    let mut vm = vm();
    let code = r#"
        (var count 0)
        (defn touch [] (set count (+ count 1)) (print 1) (demo/read))
        (def bad :macro touch)
        (def doc touch) (def type touch) (def string touch) (def get touch)
        (def cycle @[0]) (put cycle 0 cycle)
        (def big (range 100000))
        (var flag true) (set flag false)
        (def absent nil) (def present cant/null)
        (def hi (int/u64 "18446744073709551615"))
        (def lo (int/s64 "-9223372036854775808"))
        (def sym 'word) (def key :word) (def text "word") nil"#;
    let input = BTreeMap::from([("x".into(), "private".into())]);
    assert_eq!(
        vm.eval(code, &input).unwrap().event,
        Event::Complete(Value::Nil)
    );
    let all = rows(&mut vm, None);
    let sample = |name: &str| &all.iter().find(|r| r.name == name).unwrap().sample;
    assert_eq!(sample("inputs"), &Sample::Other("struct"));
    assert_eq!(sample("bad"), &Sample::Other("function"));
    assert_eq!(sample("cycle"), &Sample::Other("array"));
    assert_eq!(sample("big"), &Sample::Other("array"));
    assert_eq!(sample("flag"), &Sample::Bool(false));
    assert_eq!(sample("absent"), &Sample::Nil);
    assert_eq!(sample("present"), &Sample::Null);
    assert_eq!(sample("lo"), &Sample::I64(i64::MIN));
    assert_eq!(sample("hi"), &Sample::U64(u64::MAX));
    assert_eq!(sample("sym").type_name(), "symbol");
    assert_eq!(sample("key").type_name(), "keyword");
    assert_eq!(sample("text").type_name(), "string");
    assert_eq!(exact(&mut vm, "(touch)"), None);
    assert_eq!(exact(&mut vm, "touch\0suffix"), None);
    assert_eq!(eval(&mut vm, "count"), Value::I64(0));
}

#[test]
fn discovery_marks_invalid_and_clipped_prefixes() {
    let mut vm = vm();
    let code = format!(
        r#"
        (def bad :doc "\xff")
        (def malformed "\xff" 1)
        (def embedded "text\0body" "a\0b")
        (def odd-ref {{:ref @[1 2]}} 1)
        (def clipped "{}λ" "{}λ{}λ") nil"#,
        "d".repeat(8191),
        "x".repeat(127),
        "y".repeat(382)
    );
    eval(&mut vm, &code);
    let all = rows(&mut vm, None);
    let find = |name: &str| all.iter().find(|row| row.name == name).unwrap();
    for name in ["bad", "malformed"] {
        let doc = find(name).doc.as_ref().unwrap();
        assert!(doc.invalid && doc.text.is_empty());
    }
    assert!(matches!(&find("bad").sample, Sample::String(p) if p.invalid && p.text.is_empty()));
    let clipped = find("clipped");
    let doc = clipped.doc.as_ref().unwrap();
    assert!(doc.truncated && !doc.invalid && doc.text.len() == 8191);
    assert!(
        matches!(&clipped.sample, Sample::String(p) if p.truncated && !p.invalid && p.text.len() == 127)
    );
    assert_eq!(
        exact(&mut vm, "odd-ref").unwrap().sample,
        Sample::Other("unknown")
    );
    let embedded = exact(&mut vm, "embedded").unwrap();
    assert_eq!(embedded.doc.unwrap().text, "text\0body");
    assert!(matches!(embedded.sample, Sample::String(p) if p.text == "a\0b"));
    let row = exact(&mut vm, "clipped").unwrap();
    assert!(
        matches!(row.sample, Sample::String(p) if p.truncated && !p.invalid && p.text.len() == 511)
    );
}

#[test]
fn discovery_limits_are_recoverable_and_exact_is_independent() {
    // Clone the same metadata over many bindings. One case exceeds the
    // copied-byte cap, the other exceeds the metadata table probe budget.
    let names = (0..270)
        .map(|i| format!("x{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    let attrs = (0..1024)
        .map(|i| format!(":k{i} 1"))
        .collect::<Vec<_>>()
        .join(" ");
    for metadata in [format!("\"{}\"", "x".repeat(8192)), format!("{{{attrs}}}")] {
        let mut vm = vm();
        let code = format!("(def [{names}] {metadata} (range 270)) (def small 42)");
        eval(&mut vm, &code);
        assert_eq!(vm.discover(None).unwrap(), Discovery::Limit);
        assert_eq!(
            exact(&mut vm, "small").unwrap().sample,
            Sample::Number(42.0)
        );
        assert_eq!(exact(&mut vm, "unknown"), None);
        assert_eq!(eval(&mut vm, "(+ small 1)"), Value::I64(43));
    }
}

#[test]
fn discovery_bounds_exact_probes_not_layer_size() {
    // In pinned Janet's base-33 hash, aZ and b9 contribute equally. All
    // these symbols start 17 slots from the end, forcing wraparound.
    let name = |i: u32| {
        let mut s = String::from("q");
        for bit in 0..11 {
            s.push_str(if i & (1 << bit) == 0 { "aZ" } else { "b9" });
        }
        s
    };
    let mut vm = vm();
    let code = (0..1024)
        .map(|i| format!("(def {} {i})\n", name(i)))
        .collect::<String>();
    eval(&mut vm, &code);
    assert_eq!(
        exact(&mut vm, &name(1023)).unwrap().sample,
        Sample::Number(1023.0)
    );
    eval(&mut vm, &format!("(def {} 1024)", name(1024)));
    // Neither an existing name just beyond the cap nor an inconclusive
    // miss may be reported as absent. Unrelated lookups still work.
    for i in [1024, 1025] {
        assert_eq!(vm.discover(Some(&name(i))).unwrap(), Discovery::Limit);
    }
    assert_eq!(exact(&mut vm, "+").unwrap().origin, Origin::Core);
    assert_eq!(exact(&mut vm, "missing"), None);
}

#[test]
fn discovery_never_clips_distinct_names_to_the_same_key() {
    let mut vm = vm();
    let name = "λ".repeat(1024);
    eval(&mut vm, &format!("(def {name} 1) (def {name}x 2)"));
    assert_eq!(vm.discover(None).unwrap(), Discovery::Limit);
    assert_eq!(
        vm.discover(Some(&format!("{name}x"))).unwrap(),
        Discovery::Limit
    );
    assert_eq!(exact(&mut vm, &name).unwrap().sample, Sample::Number(1.0));
}
