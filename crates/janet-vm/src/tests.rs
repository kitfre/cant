use super::*;

mod compute;
mod modules;
mod mounts;
mod views;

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
fn complete(step: Step) -> Presentation {
    match step.event {
        Event::Complete(result) => result,
        other => panic!("{other:?}"),
    }
}
fn submit(vm: &mut Vm, code: &str, id: u64) -> Presentation {
    complete(
        vm.eval(code, &BTreeMap::new(), NonZeroU64::new(id))
            .unwrap(),
    )
}
fn eval(vm: &mut Vm, code: &str) -> String {
    submit(vm, code, 0).preview
}
fn call(vm: &mut Vm, code: &str) -> (u32, Vec<Value>) {
    match vm.eval(code, &BTreeMap::new(), None).unwrap().event {
        Event::Call { serial, args } => (serial, args),
        other => panic!("{code}: {other:?}"),
    }
}
fn reply(vm: &mut Vm, value: &Value) -> String {
    complete(vm.resume(Ok(value)).unwrap()).preview
}
// Exercise the release image on every native target, including Linux ARM64,
// before installing any host bindings.
#[test]
fn native_startup() {
    let mut vm = Vm::new().unwrap();
    assert_eq!(eval(&mut vm, r#"(get ["ready"] 0)"#), r#""ready""#);
}
#[test]
fn lifecycle() {
    let mut first = vm();
    assert!(Vm::new().is_err());
    assert_eq!(eval(&mut first, "(+ 40 2)"), "42");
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
    let doc = vm.eval("(doc demo/read)", &BTreeMap::new(), None).unwrap();
    assert!(doc.console.contains("Read a fixture."), "{doc:?}");
    assert!(
        vm.eval("(doc \"demo/\")", &BTreeMap::new(), None)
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
        vm.eval("(doc demo/read)", &BTreeMap::new(), None)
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
        vm.eval("(doc demo/read)", &BTreeMap::new(), None)
            .unwrap()
            .console
            .contains("Read a fixture.")
    );
    vm.install(&[]).unwrap();
    assert_eq!(exact(&mut vm, "demo/read"), None);
    let miss = vm.eval("(doc demo/read)", &BTreeMap::new(), None).unwrap();
    assert_eq!(miss.console, "symbol demo/read not found.\n");
    assert_eq!(complete(miss).preview, "nil");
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
    assert_eq!(reply(&mut vm, &Value::Null), "cant/null");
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
    assert_eq!(reply(&mut vm, &Value::I64(9)), "9");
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
        complete(vm.resume(Err(&error)).unwrap()).preview,
        r#"(false {:name "ReadError"})"#
    );
    call(&mut vm, "(demo/read)");
    assert_eq!(vm.resume(Err(&error)).unwrap().event, Event::Failed(error));
    assert_eq!(eval(&mut vm, "1"), "1");
}

#[test]
fn distinct_null_and_exact_keys() {
    let mut vm = vm();
    assert_eq!(
        vm.eval("(print cant/null)", &BTreeMap::new(), None)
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
    assert_eq!(
        call(&mut vm, r#"(demo/read (get result "buildID"))"#).1,
        vec![nested]
    );
    reply(&mut vm, &Value::Nil);
    assert_eq!(eval(&mut vm, "(get result :buildID)"), "true");
    assert_eq!(
        eval(&mut vm, "(= cant/null (get result \"present\" false))"),
        "true"
    );
    assert_eq!(eval(&mut vm, r#"(get result "missing")"#), "nil");
    assert!(matches!(
        vm.eval("(put result :x 1)", &BTreeMap::new(), None)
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
        call(&mut vm, "(demo/read (demo/read))");
        assert_eq!(
            vm.resume(Ok(&x)).unwrap().event,
            Event::Call {
                serial: 1,
                args: vec![x]
            }
        );
        reply(&mut vm, &Value::Nil);
    }
    assert_eq!(
        eval(&mut vm, "(int/u64 \"18446744073709551615\")"),
        r#"(int/u64 "18446744073709551615")"#
    );
    assert_eq!(
        eval(&mut vm, "(int/s64 \"-9007199254740993\")"),
        r#"(int/s64 "-9007199254740993")"#
    );
    assert!(matches!(
        vm.eval("(demo/read 9007199254740993)", &BTreeMap::new(), None)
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
        vm.eval("(doc demo/read)", &BTreeMap::new(), None)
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
        "yield",
        "emit",
        "fiber/new",
        "fiber/current",
        "fiber/status",
        "fiber/getenv",
        "fiber/setenv",
        "resume",
        "propagate",
        "cancel",
        "signal",
        "dyn",
        "setdyn",
        "with-dyns",
        "curenv",
        "root-env",
        "make-env",
        "table/setproto",
        "table/getproto",
        "table/proto-flatten",
        "struct/with-proto",
        "struct/getproto",
        "marshal",
        "unmarshal",
        "make-image",
        "make-image-dict",
        "load-image",
        "load-image-dict",
        "quit",
        "os/exit",
        "asm",
        "disasm",
        "dofile",
        "import",
        "import*",
        "require",
        "use",
        "merge-module",
        "cli-main",
        "run-context",
        "getproto",
        "struct/proto-flatten",
        "module/find",
        "module/cache",
        "ffi/call",
        "ffi/native",
        "native",
        "sandbox",
        "repl",
        "flycheck",
        "with-env",
        "debug",
        "debug/stack",
        "debugger",
        "defglobal",
        "varglobal",
        "varfn",
        "ev/sleep",
        "ev/spawn",
        "filewatch/new",
        "default-peg-grammar",
    ] {
        assert_eq!(exact(&mut vm, name), None, "{name} should be blocked");
    }
    // Full janet_core_env + defmacro are available in Mode::Live.
    assert_eq!(
        eval(&mut vm, "(defmacro add2 [x] ~(+ ,x 2)) (add2 40)"),
        "42"
    );
    assert_eq!(eval(&mut vm, "(eval '(+ 20 22))"), "42");
    assert_eq!(eval(&mut vm, "(eval-string \"(* 6 7)\")"), "42");
    assert_eq!(
        eval(&mut vm, "(map |(get $ :k) [{:k 3} {:k 1} {:k 2}])"),
        "@[3 1 2]"
    );
    assert_eq!(
        eval(&mut vm, "(sorted-by |(get $ :k) [{:k 3} {:k 1} {:k 2}])"),
        "@[{:k 1} {:k 2} {:k 3}]"
    );
    assert_eq!(
        eval(
            &mut vm,
            "(let [f (frequencies [:a :b :a])] [(get f :a) (get f :b)])"
        ),
        "(2 1)"
    );
    assert_eq!(
        eval(
            &mut vm,
            "[(min 3 1 2) (max 3 1 2) (take 2 [1 2 3]) (drop 2 [1 2 3])]"
        ),
        "(1 3 (1 2) (3))"
    );
    assert_eq!(
        eval(&mut vm, r#"(string/format "%s=%d" "n" 7)"#),
        r#""n=7""#
    );
    assert_eq!(eval(&mut vm, r#"(peg/match :d "7")"#), "@[]");
    assert_eq!(
        eval(&mut vm, r#"(peg/match '(capture (some :d)) "42abc")"#),
        r#"@["42"]"#
    );
    // 1-arg compile uses b->env and cannot resolve blocked core symbols like yield.
    assert_eq!(
        eval(
            &mut vm,
            "(string/has-prefix? \"unknown symbol yield\" (get (compile '(yield [1 []])) :error))"
        ),
        "true"
    );
    // Uncaught non-error signals (e.g. USER0 from return) fail cleanly without killing the VM.
    let sig_step = vm.eval("(return :a 1)", &BTreeMap::new(), None).unwrap();
    assert!(
        matches!(sig_step.event, Event::Failed(Value::String(ref msg)) if msg.contains("signal")),
        "{sig_step:?}"
    );
    assert_eq!(eval(&mut vm, "(+ 40 2)"), "42");
    // A yielding defmacro is still a compile error and never dispatches a host call.
    let step = vm
        .eval(
            "(defmacro bad-yield [] (demo/read)) (bad-yield)",
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
    for source in [
        "",
        "# only a comment",
        "(",
        "(def never 1) (",
        "(demo/read (fn [] 42))",
    ] {
        assert!(
            matches!(
                vm.eval(source, &BTreeMap::new(), None).unwrap().event,
                Event::Failed(_)
            ),
            "{source}"
        );
    }
    assert_eq!(exact(&mut vm, "never"), None);
    assert_eq!(eval(&mut vm, "(defn identity [x] x)"), "<function>");
    assert_eq!(eval(&mut vm, "(identity 8)"), "8");
}
#[test]
fn output_and_pending_lifecycle() {
    let mut vm = vm();
    let step = vm
        .eval(
            "(do (print \"before\") (demo/read) (print \"after\"))",
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    assert_eq!(step.console, "before\n");
    assert!(matches!(step.event, Event::Call { .. }));
    assert!(vm.eval("1", &BTreeMap::new(), None).is_err());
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
            None,
        )
        .unwrap();
    assert!(matches!(step.event, Event::Failed(_)));
    assert!(step.console.is_empty());
    assert_eq!(
        vm.eval("(print \"ok\")", &BTreeMap::new(), None)
            .unwrap()
            .console,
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
            &BTreeMap::new(),
            None
        )
        .unwrap()
        .event,
        Event::Failed(_)
    ));
    assert_eq!(eval(&mut vm, "2"), "2");
    assert!(
        vm.eval(&"x".repeat(CAP + 1), &BTreeMap::new(), None)
            .is_err()
    );
    let key = Key::String("a".into());
    for v in [
        Value::Struct(vec![(key.clone(), Value::Nil)]),
        Value::Struct(vec![(key.clone(), Value::Null), (key, Value::Null)]),
        Value::Tuple(vec![Value::Null; NODES]),
    ] {
        assert!(Encoder::default().value(&v, 0).is_err());
    }
    for bytes in [&b"?"[..], b"s\x01\0\0\0\xff", b"[\x01\0\0\0"] {
        assert!(Reader::new(bytes).value(0).is_err());
    }
}

#[test]
fn invalid_call_text_fails_before_dispatch_and_releases_the_fiber() {
    let mut vm = vm();
    assert_eq!(submit(&mut vm, "42", 1).retention, Retention::Stored);
    for (id, arg, keyword) in [
        (2, r#""\xff""#, false),
        (3, r#"{"\xff" 1}"#, false),
        (4, "received", true),
        (5, "{received 1}", true),
    ] {
        let code = format!("(let [received (demo/read :ok)] (demo/read {arg}))");
        let first = vm
            .eval(&code, &BTreeMap::new(), NonZeroU64::new(id))
            .unwrap();
        assert_eq!(
            first.event,
            Event::Call {
                serial: 1,
                args: vec![Value::Keyword("ok".into())]
            }
        );
        let second = if keyword {
            // The public Rust reply API cannot construct a non-UTF8 keyword.
            // Inject one directly through the private copy format.
            vm.step(Op::Resume, b"k\x01\0\0\0\xff")
        } else {
            vm.resume(Ok(&Value::Nil))
        };
        assert!(
            matches!(second.unwrap().event, Event::Failed(Value::String(s)) if s.contains("UTF-8"))
        );
        assert_eq!(eval(&mut vm, "(length (results/list))"), "1");
        assert_eq!(eval(&mut vm, "(results/last)"), "42");
    }
    let (_, args) = call(&mut vm, r#"(demo/read {"λ" :雪} {:雪 "🦀"})"#);
    assert_eq!(
        args,
        [
            Value::Struct(vec![(Key::String("λ".into()), Value::Keyword("雪".into()))]),
            Value::Struct(vec![(
                Key::Keyword("雪".into()),
                Value::String("🦀".into())
            )]),
        ]
    );
    assert_eq!(reply(&mut vm, &Value::Nil), "nil");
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
    assert_eq!(
        submit(&mut vm, &shared, 1).retention,
        Retention::Unavailable("result limit")
    );
    assert!(matches!(
        vm.eval(&format!("(demo/read {shared})"), &BTreeMap::new(), None)
            .unwrap()
            .event,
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
        let step = vm.eval(&code, &BTreeMap::new(), None).unwrap();
        assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
        assert!(step.console.is_empty());
        assert_eq!(exact(&mut vm, "unseen"), None);
    }
    assert_eq!(eval(&mut vm, &format!("{}nil", "1 ".repeat(4095))), "nil");
    // Intermediate results need not be representable at the boundary.
    assert_eq!(
        eval(&mut vm, "(def a @[0]) (put a 0 a) (def x 3) (+ x 4)"),
        "7"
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
        assert_eq!(eval(&mut vm, "saved"), "42");
    }
    // A yielding macro is a compile error, never a host call.
    let step = vm
        .eval(
            "(def m :macro (fn [] (demo/read))) (m)",
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
    // Console cap is shared across the forms in one step.
    let code = format!(r#"(print 1) (print "{}")"#, "x".repeat(CONSOLE - 1));
    let step = vm.eval(&code, &BTreeMap::new(), None).unwrap();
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
    let step = vm.eval(code, &first, None).unwrap();
    let text = Value::String(literal.into());
    assert_eq!(
        step.event,
        Event::Call {
            serial: 1,
            args: vec![text.clone()]
        }
    );
    assert_eq!(reply(&mut vm, &Value::Nil), format!("(\"\" {literal:?})"));
    assert_eq!(eval(&mut vm, "(read-x)"), "nil");
    assert_eq!(eval(&mut vm, r#"(get saved "x")"#), format!("{literal:?}"));
    let second = BTreeMap::from([("x".into(), "two".into())]);
    assert_eq!(
        complete(vm.eval("(read-x)", &second, None).unwrap()).preview,
        r#""two""#
    );
    let doc = vm.eval("(doc inputs)", &first, None).unwrap();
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
        let step = vm.eval(bad, &first, None).unwrap();
        assert!(matches!(step.event, Event::Failed(_)), "{bad}: {step:?}");
        assert_eq!(exact(&mut vm, "inputs").unwrap().origin, Origin::Core);
        assert_eq!(eval(&mut vm, "[(empty? inputs) (read-x)]"), "(true nil)");
    }
    assert_eq!(eval(&mut vm, "(let [inputs 5] inputs)"), "5");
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
            None,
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
    assert_eq!(reply(&mut vm, &Value::Nil), "528");
    call(&mut vm, "(demo/read) (demo/read)");
    drop(vm);
    let mut next = Vm::new().unwrap();
    assert_eq!(eval(&mut next, "(empty? inputs)"), "true");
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
    assert_eq!(eval(&mut vm, code), "@[20 20 40 40]");

    // Even a macro supplying an actual wrapper literal cannot suspend the
    // compiler and cause a host call. Only runtime fibers may do that.
    let code = "(def expand :macro (fn [] ~(as-macro ,demo/read 1))) (expand)";
    let step = vm.eval(code, &BTreeMap::new(), None).unwrap();
    assert!(
        matches!(step.event, Event::Failed(Value::String(ref msg)) if msg.contains("(macro)")),
        "{step:?}"
    );
    let filtered = "(loop [x :in [1 2] :when (= x 2)] (demo/read x))";
    assert_eq!(call(&mut vm, filtered), (1, vec![Value::I64(2)]));
    assert_eq!(reply(&mut vm, &Value::Nil), "nil");
    vm.install(&[]).unwrap();
    let denied = vm.eval(filtered, &BTreeMap::new(), None).unwrap();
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
        r#"("one/two" @["one" "three" 4 0 2 3] 6 :array)"#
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
    let step = vm.eval(source, &BTreeMap::new(), None).unwrap();
    assert!(step.console.contains("files/read") && step.console.contains("Fixture help."));
    assert!(
        matches!(step.event, Event::Call { serial: 1, .. }),
        "{step:?}"
    );
    assert_eq!(
        reply(&mut vm, &field("text", "# Build\nParagraph")),
        r##""# Build""##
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
    assert_eq!(reply(&mut vm, &job), r#"{:id "task"}"#);
    assert_eq!(
        call(
            &mut vm,
            "(-> test-run (get :id) (jobs/tail :max-bytes 4096) (get :output))"
        )
        .0,
        3
    );
    assert_eq!(reply(&mut vm, &field("output", "ok")), r#""ok""#);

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
    assert_eq!(reply(&mut vm, &args[1]), "false");
    let conflict = r#"(def [ok result] (protect (room/put "room/report" {} :based-on 0)))
        [ok (get result :name)]"#;
    assert_eq!(call(&mut vm, conflict).0, 4);
    let failure = field("name", "RoomEnvError");
    let step = vm.resume(Err(&failure)).unwrap();
    assert_eq!(complete(step).preview, r#"(false "RoomEnvError")"#);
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
    assert_eq!(reply(&mut vm, &Value::Null), "9");
    assert_eq!(eval(&mut vm, "later"), "9");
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
        complete(vm.eval(code, &input, None).unwrap()).preview,
        "nil"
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
    assert_eq!(eval(&mut vm, "count"), "0");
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
        assert_eq!(eval(&mut vm, "(+ small 1)"), "43");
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

#[test]
fn results_native_recall_is_typed_and_uses_real_submission_ids() {
    let mut vm = vm();
    for name in ["results/get", "results/last", "results/list"] {
        assert_eq!(exact(&mut vm, name).unwrap().origin, Origin::Core);
        let doc = vm
            .eval(&format!("(doc {name})"), &BTreeMap::new(), None)
            .unwrap();
        assert!(doc.console.contains(name));
    }
    assert_eq!(eval(&mut vm, "(results/list)"), "[]");
    assert_eq!(eval(&mut vm, "(first (protect (results/last)))"), "false");
    let row = submit(&mut vm, r#"[nil cant/null false :x ":x" {:x 1 ":x" 2}]"#, 7);
    assert_eq!((row.ty, row.retention), ("tuple", Retention::Stored));
    let selected = submit(&mut vm, r#"(get-in (results/get 7) [5 ":x"])"#, 8);
    assert_eq!(selected.preview, "2");
    assert_eq!(selected.retention, Retention::Stored);
    assert_eq!(eval(&mut vm, "(results/last)"), "2");
    let (_, args) = call(
        &mut vm,
        r#"(let [x (results/get (int/s64 7))]
        (demo/read (get x 0) (get x 1) (get x 2) (get x 3) (get x 4)
        (get-in x [5 :x]) (get-in x [5 ":x"]) (get-in (results/list) [0 :id])
        (get-in (results/list) [1 :type])))"#,
    );
    assert_eq!(
        args,
        [
            Value::Nil,
            Value::Null,
            Value::Bool(false),
            Value::Keyword("x".into()),
            Value::String(":x".into()),
            Value::I64(1),
            Value::I64(2),
            Value::I64(8),
            Value::Keyword("tuple".into())
        ]
    );
    reply(&mut vm, &Value::Nil);
    for operand in [
        "0",
        "1",
        "-1",
        "1.5",
        "\"7\"",
        "9007199254740992",
        "(int/s64 -1)",
    ] {
        assert_eq!(
            eval(
                &mut vm,
                &format!("(first (protect (results/get {operand})))")
            ),
            "false"
        );
    }
    assert_eq!(submit(&mut vm, "nil", 10).retention, Retention::Stored);
    assert_eq!(eval(&mut vm, "(first (protect (results/get 10)))"), "true");
    assert_eq!(eval(&mut vm, "(results/last)"), "nil");
    assert_eq!(submit(&mut vm, "(length (results/list))", 11).preview, "3");
    assert_eq!(eval(&mut vm, "(results/last)"), "3");
    let code = r#"[(int/s64 1) (int/u64 1) (int/s64 "-9223372036854775808") (int/u64 "18446744073709551615") (demo/read)]"#;
    let step = vm
        .eval(code, &BTreeMap::new(), NonZeroU64::new(u64::MAX))
        .unwrap();
    assert!(matches!(step.event, Event::Call { .. }));
    let wide = complete(vm.resume(Ok(&Value::F64(-0.0))).unwrap());
    assert!(wide.preview.contains(" -0"));
    assert_eq!(wide.retention, Retention::Stored);
    assert!(wide.preview.contains(r#"(int/s64 "1") (int/u64 "1")"#));
    let (_, args) = call(
        &mut vm,
        r#"(demo/read (get-in (results/list) [0 :id]) (results/get (int/u64 "18446744073709551615")))"#,
    );
    assert_eq!(
        args,
        [
            Value::U64(u64::MAX),
            Value::Tuple(vec![
                Value::I64(1),
                Value::U64(1),
                Value::I64(i64::MIN),
                Value::U64(u64::MAX),
                Value::F64(-0.0)
            ])
        ]
    );
    reply(&mut vm, &Value::Nil);
    assert_eq!(eval(&mut vm, "(results/last)"), wide.preview);
}

#[test]
fn results_commit_only_at_final_success_across_yields_and_gc() {
    let mut vm = vm();
    submit(&mut vm, "[41]", 1);
    let code = "(demo/read (first (results/last))) (demo/read (length (results/list))) (first (results/get 1))";
    let step = vm.eval(code, &BTreeMap::new(), NonZeroU64::new(3)).unwrap();
    assert_eq!(
        step.event,
        Event::Call {
            serial: 1,
            args: vec![Value::I64(41)]
        }
    );
    assert_eq!(
        vm.resume(Ok(&Value::Null)).unwrap().event,
        Event::Call {
            serial: 1,
            args: vec![Value::I64(1)]
        }
    );
    let done = complete(vm.resume(Ok(&Value::Null)).unwrap());
    assert_eq!(
        (done.preview.as_str(), done.retention),
        ("41", Retention::Stored)
    );
    for (id, code) in [
        (4, "(demo/read)"),
        (5, "(demo/read) (error :bad)"),
        (6, "(demo/read) ("),
    ] {
        let mut step = vm
            .eval(code, &BTreeMap::new(), NonZeroU64::new(id))
            .unwrap();
        if id != 6 {
            assert!(matches!(step.event, Event::Call { .. }));
            step = vm
                .resume(if id == 4 {
                    Err(&Value::Null)
                } else {
                    Ok(&Value::Nil)
                })
                .unwrap();
        }
        assert!(matches!(step.event, Event::Failed(_)));
    }
    assert_eq!(
        submit(&mut vm, "12", 0).retention,
        Retention::Unavailable("no submission ID")
    );
    assert_eq!(
        submit(&mut vm, "@[3]", 7).retention,
        Retention::Unavailable("mutable value")
    );
    assert_eq!(eval(&mut vm, "(length (results/list))"), "2");
    assert_eq!(eval(&mut vm, "(get-in (results/list) [0 :id])"), "3");
    assert_eq!(eval(&mut vm, "(results/last)"), "41");
    call(&mut vm, "(demo/read)");
    drop(vm);
    assert_eq!(eval(&mut Vm::new().unwrap(), "(results/list)"), "[]");
}

#[test]
fn results_evict_by_count_and_backing_bytes_only_after_validation() {
    let mut vm = vm();
    for i in 1..=16 {
        assert_eq!(
            submit(&mut vm, &i.to_string(), i).retention,
            Retention::Stored
        );
    }
    assert_eq!(eval(&mut vm, "(def saved (results/get 1))"), "1");
    submit(&mut vm, "nil", 17);
    assert_eq!(eval(&mut vm, "(first (protect (results/get 1)))"), "false");
    assert_eq!(eval(&mut vm, "(results/get 2)"), "2");
    assert_eq!(eval(&mut vm, "(length (results/list))"), "16");
    assert_eq!(eval(&mut vm, "saved"), "1");
    // Two copies of a shared 1 MiB string plus their backing exceed half
    // the byte limit. Four copies alone exceed the whole ledger.
    let source = format!("(def big \"{}\") [big big]", "x".repeat(1 << 20));
    for (id, code) in [(18, source.as_str()), (19, "[big big]")] {
        let result = submit(&mut vm, code, id);
        assert!(result.truncated && result.preview.len() <= 32768);
        assert_eq!(result.retention, Retention::Stored);
    }
    assert_eq!(eval(&mut vm, "(length (results/list))"), "1");
    assert_eq!(
        eval(&mut vm, "(> (get-in (results/list) [0 :bytes]) 2097152)"),
        "true"
    );
    assert_eq!(
        submit(&mut vm, "[big big big big]", 20).retention,
        Retention::Unavailable("result limit")
    );
    assert_eq!(eval(&mut vm, "(length (last (results/get 19)))"), "1048576");
    assert_eq!(eval(&mut vm, "(first (protect (results/get 18)))"), "false");
}

#[test]
fn results_reject_mutable_hidden_state_cycles_and_retired_wrappers() {
    let mut vm = vm();
    eval(
        &mut vm,
        "(def saved demo/read) (def mutable @[0]) (def wrapped [mutable])",
    );
    vm.install(&[tool(2)]).unwrap();
    for (i, source) in [
        "[wrapped]",
        "{:nested wrapped}",
        "{:nested @{:k 1}}",
        "[ @\"buffer\" ]",
        "{1 :not-text}",
        "(do (put mutable 0 mutable) mutable)",
        "[saved]",
        "{:serial 2 :value demo/read}",
        "(fn [] (saved))",
        "'symbol",
        "9007199254740992",
        "(/ 1 0)",
    ]
    .iter()
    .enumerate()
    {
        let p = submit(&mut vm, source, i as u64 + 1);
        assert!(
            matches!(p.retention, Retention::Unavailable(_)),
            "{source}: {p:?}"
        );
    }
    assert_eq!(eval(&mut vm, "(length (results/list))"), "0");
    assert_eq!(
        eval(&mut vm, "(put mutable 0 42) (get-in wrapped [0 0])"),
        "42"
    );
    assert_eq!(call(&mut vm, "(saved)").0, 1);
    reply(&mut vm, &Value::Nil);
    // Ordinary data with authority-like keys has no special meaning.
    assert_eq!(
        submit(&mut vm, "{:serial 2 :value 42}", 30).retention,
        Retention::Stored
    );
    assert_eq!(eval(&mut vm, "(get (results/last) :value)"), "42");
    let shared = format!(
        "(defn twice [x] [x x]) {}1{}",
        "(twice ".repeat(45),
        ")".repeat(45)
    );
    let dag = submit(&mut vm, &shared, 31);
    assert!(dag.truncated);
    assert_eq!(dag.retention, Retention::Unavailable("result limit"));
}

#[test]
fn results_clip_independently_of_late_invalid_descendants_after_effect() {
    let mut vm = vm();
    let code = format!(
        "(demo/read) (def long \"{}\") [long :done]",
        "λ".repeat(20_000)
    );
    let event = vm
        .eval(&code, &BTreeMap::new(), NonZeroU64::new(1))
        .unwrap()
        .event;
    assert!(matches!(event, Event::Call { serial: 1, .. }));
    let p = complete(vm.resume(Ok(&Value::Null)).unwrap());
    assert!(p.truncated && p.preview.len() <= 32768 && p.preview.ends_with('…'));
    assert_eq!(p.retention, Retention::Stored);
    assert_eq!(eval(&mut vm, "(last (results/get 1))"), ":done");
    for (i, (tail, why)) in [
        ("@[0]", "mutable value"),
        ("demo/read", "unsupported value"),
        (r#""\xed\xa0\x80""#, "invalid text"),
    ]
    .iter()
    .enumerate()
    {
        let p = submit(&mut vm, &format!("[long {tail}]"), i as u64 + 2);
        assert!(p.truncated);
        assert_eq!(p.retention, Retention::Unavailable(why));
    }
    let p = submit(&mut vm, r#"(string long "\xf4\x90\x80\x80")"#, 5);
    assert_eq!(p.retention, Retention::Unavailable("invalid text"));
    assert_eq!(eval(&mut vm, "(length (results/list))"), "1");
    let p = submit(&mut vm, &format!("\"{}\"", "\u{202e}".repeat(6000)), 6);
    assert!(p.truncated && p.preview.len() <= 32768 && !p.preview.contains('\u{202e}'));
    assert_eq!(p.retention, Retention::Stored);
}

#[test]
fn presentation_and_uncaught_errors_never_use_guest_printers() {
    let mut vm = vm();
    let code = r#"(def string demo/read) (def print demo/read) (def type demo/read)
        (def obj @{:tostring demo/read :name demo/read}) (put obj :message obj) obj"#;
    let step = vm.eval(code, &BTreeMap::new(), NonZeroU64::new(1)).unwrap();
    assert!(step.console.is_empty());
    let p = complete(step);
    assert_eq!(p.ty, "table");
    assert!(p.truncated && p.preview.len() <= 32768);
    for source in [
        "(error obj)",
        r#"(error "\xff")"#,
        r#"(error {":message" "not a keyword"})"#,
    ] {
        let step = vm.eval(source, &BTreeMap::new(), None).unwrap();
        assert_eq!(
            step.event,
            Event::Failed(Value::String("Janet evaluation failed".into()))
        );
    }
    let step = vm
        .eval(
            r#"(error {:message "safe" ":message" "shadow" :other obj})"#,
            &BTreeMap::new(),
            None,
        )
        .unwrap();
    assert_eq!(
        step.event,
        Event::Failed(Value::Struct(vec![(
            Key::Keyword("message".into()),
            Value::String("safe".into())
        )]))
    );
    let p = submit(&mut vm, r#""\x00\e\n\r\t\"\\""#, 2);
    assert!(!p.preview.chars().any(char::is_control));
    assert_eq!(p.retention, Retention::Stored);
    for bad in [
        r#""\xc1\x80""#,
        r#""\xe0\x80\x80""#,
        r#""\x80""#,
        r#""\xf0""#,
    ] {
        let p = submit(&mut vm, bad, 0);
        assert!(p.truncated && p.preview.contains("invalid UTF-8"));
    }
}

// Only complete images from this exact test executable. Never format the
// bytes, even on assertion failures, or feed arbitrary data to the decoder.
struct TestImage(Vec<u8>);
impl TestImage {
    fn save(vm: &mut Vm) -> Self {
        match vm.snapshot().unwrap() {
            Snapshot::Saved { bytes, .. } => Self(bytes),
            Snapshot::Unavailable { issue, .. } => panic!("image unavailable: {issue:?}"),
        }
    }
    fn restore(&self, vm: &mut Vm) -> Result<(), Error> {
        // SAFETY: original output of save() in this process, never modified.
        unsafe { vm.restore_verified(&self.0) }
    }
    fn open(self) -> Vm {
        let mut vm = Vm::new().unwrap();
        self.restore(&mut vm).unwrap();
        vm
    }
}

#[test]
fn image_preserves_shared_cells_cycles_macros_and_docs() {
    let mut vm = vm();
    let code = r#"
        (defn pair [start]
          (var n start)
          [(fn [] (set n (+ n 1))) (fn [] n)])
        (def [bump peek-n] (pair 40))
        (var total 1)
        (defn add-total [n] (set total (+ total n)))
        (def state @{:items @[1]})
        (def alias state)
        (put state :self state)
        (def twice :macro "Double a form." (fn [x] ~(+ ,x ,x)))
        (defn double "Use a macro." [n] (twice n))
        (def inc-two (partial + 2))
        (defn safe [x] (protect (inc-two x)))
        (defn help [] (doc double))
        (defn sum [xs] (var s 0) (each x xs (set s (+ x s))) s)
        (defn build []
          (def out @[])
          (loop [i :range [1 5] :when (> i 1) :unless (= i 3) :let [n (* i 10)] :repeat 2]
            (array/push out n))
          (eachp [k x] {:entry 1} (array/push out x))
          (sum out))
        (bump)"#;
    assert_eq!(eval(&mut vm, code), "41");
    let doc = |vm: &mut Vm| {
        vm.eval("(help) (doc twice)", &BTreeMap::new(), None)
            .unwrap()
            .console
    };
    let expected = doc(&mut vm);
    assert!(expected.contains("Double a form.") && expected.contains("Use a macro."));
    let image = TestImage::save(&mut vm);
    drop(vm);
    let mut vm = image.open();
    assert_eq!(doc(&mut vm), expected);
    assert_eq!(eval(&mut vm, "(peek-n)"), "41");
    assert_eq!(eval(&mut vm, "(bump) (peek-n)"), "42");
    assert_eq!(eval(&mut vm, "(add-total 3) total"), "4");
    assert_eq!(
        eval(
            &mut vm,
            "(array/push (get alias :items) 2) (sum (get-in state [:self :items]))"
        ),
        "3"
    );
    assert_eq!(eval(&mut vm, "(last (safe (twice 20)))"), "42");
    assert_eq!(eval(&mut vm, "(build)"), "121");
    let image = TestImage::save(&mut vm);
    drop(vm);
    let mut vm = image.open();
    assert_eq!(eval(&mut vm, "(bump) (peek-n)"), "43");
    assert_eq!(eval(&mut vm, "(double total)"), "8");
}

#[test]
fn image_empty_pristine_only() {
    let (stamp, _) = Vm::image_abi();
    assert_ne!(stamp, [0; 32]);
    let mut first = Vm::new().unwrap();
    let image = TestImage::save(&mut first);
    assert!(image.restore(&mut first).is_err());
    drop(first);
    let mut fresh = Vm::new().unwrap();
    image.restore(&mut fresh).unwrap();
    assert!(image.restore(&mut fresh).is_err());
    drop(fresh);
    let mut installed = vm();
    assert!(image.restore(&mut installed).is_err());
}

#[test]
fn image_rebinds_private_identities_without_implicit_request_state() {
    let mut vm = vm();
    let inputs = BTreeMap::from([
        ("key".into(), "old".into()),
        ("unused".into(), "omitted-input-marker".into()),
    ]);
    submit(&mut vm, "\"omitted-ledger-marker\"", 1);
    submit(&mut vm, "42", 2);
    let source = r#"
        (defn read-key [] (get inputs "key"))
        (def saved-key (read-key))
        (def recall results/last)
        (def saved-result (recall))
        (def lookup get)
        (def sentinel cant/null)
        (def wide [(int/s64 "-9223372036854775808") (int/u64 "18446744073709551615")])
        (def syntax '[1 2])
        (def results/list-alias results/list)
        (def results/list (fn [] :shadow))
        (print "omitted-console-marker")"#;
    let step = vm.eval(source, &inputs, None).unwrap();
    assert_eq!(step.console, "omitted-console-marker\n");
    let image = TestImage::save(&mut vm);
    for marker in [
        "omitted-ledger-marker",
        "omitted-input-marker",
        "omitted-console-marker",
        "Read a fixture.",
    ] {
        assert!(
            !image
                .0
                .windows(marker.len())
                .any(|s| s == marker.as_bytes())
        );
    }
    drop(vm);
    let mut vm = image.open();
    assert_eq!(exact(&mut vm, "demo/read"), None);
    assert_eq!(eval(&mut vm, "(results/list-alias)"), "[]");
    assert_eq!(eval(&mut vm, "(results/list)"), ":shadow");
    assert_eq!(eval(&mut vm, "(first (protect (recall)))"), "false");
    assert_eq!(eval(&mut vm, "(lookup {:item saved-result} :item)"), "42");
    assert_eq!(eval(&mut vm, "(= sentinel cant/null)"), "true");
    assert_eq!(eval(&mut vm, "syntax"), "[1 2]");
    assert_eq!(eval(&mut vm, "saved-key"), r#""old""#);
    let fresh = BTreeMap::from([("key".into(), "new".into())]);
    assert_eq!(
        complete(vm.eval("(read-key)", &fresh, NonZeroU64::new(3)).unwrap()).preview,
        r#""new""#
    );
    assert_eq!(eval(&mut vm, "(recall)"), r#""new""#);
    vm.install(&[tool(2)]).unwrap();
    assert_eq!(
        call(&mut vm, "(demo/read sentinel ;wide)").1,
        [Value::Null, Value::I64(i64::MIN), Value::U64(u64::MAX)]
    );
}

#[test]
fn image_carries_retired_serials_not_live_routes() {
    let mut vm = vm();
    assert_eq!(call(&mut vm, "(def receipt (demo/read :once))").0, 1);
    reply(&mut vm, &Value::I64(7));
    let code = "(def old demo/read)
        (defn captured [] (demo/read receipt))
        (def bound (partial old receipt))
        (var flag 0) (set flag 1) (error :stop)";
    assert!(matches!(
        vm.eval(code, &BTreeMap::new(), None).unwrap().event,
        Event::Failed(_)
    ));
    for serial in [2, 3] {
        vm.install(&[]).unwrap();
        let image = TestImage::save(&mut vm);
        drop(vm);
        vm = image.open();
        vm.install(&[]).unwrap();
        assert_eq!(exact(&mut vm, "demo/read"), None);
        vm.install(&[tool(serial)]).unwrap();
        assert_eq!(eval(&mut vm, "flag"), "1");
        // The runner owns the serial ceiling and denies these before IPC.
        for code in ["(old receipt)", "(captured)", "(bound)"] {
            assert_eq!(call(&mut vm, code), (1, vec![Value::I64(7)]));
            assert!(matches!(
                vm.resume(Err(&Value::Null)).unwrap().event,
                Event::Failed(_)
            ));
        }
        assert_eq!(
            call(&mut vm, "(demo/read receipt)"),
            (serial, vec![Value::I64(7)])
        );
        reply(&mut vm, &Value::Nil);
    }
}

#[test]
fn image_refusals_preserve_the_live_graph_and_later_saves() {
    let mut vm = vm();
    eval(
        &mut vm,
        "(def saved @[40]) (def alias saved) (defn twice [x] [x x])",
    );
    call(&mut vm, "(def bad (demo/read))");
    assert!(vm.snapshot().is_err());
    reply(&mut vm, &Value::F64(-0.0));
    assert!(matches!(
        vm.snapshot().unwrap(),
        Snapshot::Unavailable {
            issue: SaveIssue::Unsupported { ref binding, ref detail },
            ..
        } if binding.as_deref() == Some("bad") && detail.contains("-0.0")
    ));
    assert!(
        matches!(exact(&mut vm, "bad").unwrap().sample, Sample::Number(n) if n == 0.0 && n.is_sign_negative())
    );
    let tight = SnapshotLimits {
        max_image_bytes: 1 << 20,
        max_heap_bytes: 4 << 20,
        max_nodes: 65536,
        max_slots: 1 << 17,
        max_depth: 64,
        max_defs: 1024,
        max_envs: 1024,
    };
    for code in [
        "(def bad (string/repeat \"x\" 1048576)) nil".to_owned(),
        format!("(def bad {}1{}) nil", "(twice ".repeat(35), ")".repeat(35)),
        "(def bad (range 100000)) nil".to_owned(),
        "(def bad @[]) (var cursor bad)
         (for i 0 70 (array/push cursor @[]) (set cursor (first cursor))) nil"
            .to_owned(),
    ] {
        eval(&mut vm, &code);
        assert!(matches!(
            vm.snapshot_with_limits(tight).unwrap(),
            Snapshot::Unavailable {
                issue: SaveIssue::LimitBytes { .. }
                    | SaveIssue::LimitNodes { .. }
                    | SaveIssue::LimitSlots { .. }
                    | SaveIssue::LimitDepth { .. },
                ..
            }
        ));
        assert_eq!(exact(&mut vm, "demo/read").unwrap().origin, Origin::Host(1));
        assert_eq!(
            eval(&mut vm, "(put alias 0 (+ 1 (first saved))) (first saved)"),
            "41"
        );
        eval(&mut vm, "(put saved 0 40)");
    }
    eval(&mut vm, "(def bad nil) (put alias 0 42)");
    let image = TestImage::save(&mut vm);
    drop(vm);
    assert_eq!(eval(&mut image.open(), "(first saved)"), "42");
}

#[test]
fn image_rehash_keeps_shared_tails_and_cycles() {
    // A grown, emptied table visits :tail first. The pinned decoder builds a
    // smaller table from the two live entries, reversing their physical order.
    for (extra, cycle) in [
        (40, false),
        (2, false),
        (21, false),
        (22, false),
        (40, true),
    ] {
        let mut vm = vm();
        let setup = format!(
            "(def state (let [t @{{}}]
               (for i 0 6 (put t i i)) (for i 0 6 (put t i nil))
               (var xs @[]) (for i 0 104 (set xs @[xs])) (put t :tail xs)
               (for i 0 {extra} (set xs @[xs])) (put t :head xs) t)) (keys state)"
        );
        eval(&mut vm, &setup);
        assert_eq!(eval(&mut vm, "(first (keys state))"), ":tail");
        if cycle {
            eval(&mut vm, "(array/push (state :tail) (state :head)) nil");
        }
        let image = TestImage::save(&mut vm);
        drop(vm);
        let mut vm = image.open();
        assert_eq!(eval(&mut vm, "(first (keys state))"), ":head");
        let check = format!(
            "(let [] (var xs (state :head)) (for i 0 {extra} (set xs (first xs)))
               (= xs (state :tail)))"
        );
        assert_eq!(eval(&mut vm, &check), "true");
        if cycle {
            assert_eq!(
                eval(&mut vm, "(= (last (state :tail)) (state :head))"),
                "true"
            );
        }
        // A *new* marshal must still respect the native depth bound in the
        // new order. At 107 + 22 edges (> 128) this is a recoverable refusal.
        if extra > 21 {
            assert!(matches!(
                vm.snapshot().unwrap(),
                Snapshot::Unavailable {
                    issue: SaveIssue::LimitDepth {
                        ref binding,
                        limit_depth: 128,
                    },
                    ..
                } if binding.as_deref() == Some("state")
            ));
            assert_eq!(eval(&mut vm, &check), "true");
            eval(&mut vm, "(def state @{:head 42}) nil");
            let image = TestImage::save(&mut vm);
            drop(vm);
            assert_eq!(eval(&mut image.open(), "(state :head)"), "42");
        } else {
            TestImage::save(&mut vm);
        }
    }
}

#[test]
fn full_stdlib_and_macros_survive_deterministic_image_roundtrip() {
    let setup = r#"
        (defmacro double-add [x y] ~(* 2 (+ ,x ,y)))
        (def get-k |(get $ :k))
        (defn analyze [rows]
          (let [ordered (sorted-by get-k rows)
                counts (frequencies (map get-k rows))
                grouped (group-by get-k rows)
                nums (map get-k ordered)
                parsed (peg/match '(capture (some :d)) "99x")]
            {:first (first nums)
             :min (min ;nums)
             :max (max ;nums)
             :head (take 2 nums)
             :tail (drop 1 nums)
             :count-1 (get counts 1)
             :groups (length (get grouped 1))
             :fmt (string/format "%d:%s" (double-add 1 2) (first parsed))
             :caught (try (error "boom") ([e] e))}))"#;
    let mut vm1 = vm();
    eval(&mut vm1, setup);
    let image1 = TestImage::save(&mut vm1);
    drop(vm1);

    let mut vm2 = image1.open();
    assert_eq!(eval(&mut vm2, "(double-add 10 11)"), "42");
    assert_eq!(eval(&mut vm2, "(get-k {:k 9})"), "9");
    assert_eq!(
        eval(
            &mut vm2,
            "(let [r (analyze [{:k 3} {:k 1} {:k 1} {:k 2}])] [(get r :min) (get r :max) (get r :count-1) (get r :groups) (get r :fmt) (get r :caught)])"
        ),
        r#"(1 3 2 2 "6:99" "boom")"#
    );
    // Re-saving in the restored VM also succeeds and round-trips.
    let image2 = TestImage::save(&mut vm2);
    drop(vm2);
    assert_eq!(eval(&mut image2.open(), "(double-add 20 1)"), "42");
}

#[test]
fn image_rejects_unserializable_live_handles_cleanly() {
    let mut vm = vm();
    eval(&mut vm, "(def keep 42)");
    eval(&mut vm, r#"(def fh (file/open "/dev/null" :r)) nil"#);
    assert!(matches!(
        vm.snapshot().unwrap(),
        Snapshot::Unavailable {
            issue: SaveIssue::Unsupported { ref binding, ref detail },
            ..
        } if binding.as_deref() == Some("fh") && detail.contains("core/file")
    ));
    eval(&mut vm, "(file/close fh) (def fh nil)");
    let img = TestImage::save(&mut vm);
    drop(vm);
    let mut vm = img.open();
    assert_eq!(eval(&mut vm, "keep"), "42");

    eval(&mut vm, r#"(def compiled (peg/compile '(* "a" "b"))) nil"#);
    assert!(matches!(
        vm.snapshot().unwrap(),
        Snapshot::Unavailable {
            issue: SaveIssue::Unsupported { ref binding, ref detail },
            ..
        } if binding.as_deref() == Some("compiled") && detail.contains("core/peg")
    ));
    eval(&mut vm, "(def compiled nil)");
    let img = TestImage::save(&mut vm);
    drop(vm);
    assert_eq!(eval(&mut img.open(), "keep"), "42");
}

#[test]
fn sandboxed_vm_does_not_poison_subsequent_live_vm() {
    let mut sandboxed = Vm::new_sandboxed().unwrap();
    for blocked in [
        "(os/clock)",
        "(eval '(+ 1 2))",
        r#"(file/open "/dev/null" :r)"#,
    ] {
        let step = sandboxed.eval(blocked, &BTreeMap::new(), None).unwrap();
        assert!(
            matches!(step.event, Event::Failed(_)),
            "{blocked}: {step:?}"
        );
    }
    drop(sandboxed);

    let mut live = Vm::new().unwrap();
    assert_eq!(eval(&mut live, "(number? (os/clock))"), "true");
    assert_eq!(eval(&mut live, "(eval '(+ 20 22))"), "42");
}

#[test]
fn large_multimegabyte_and_deep_node_snapshot_roundtrips_with_lean_vm_buffer() {
    let mut vm = vm();
    // >2.5 MiB string AND >80,000-node nested structure (25k structs with nested tuples).
    eval(
        &mut vm,
        r#"(def big_str (string/repeat "a" 2500000))
           (def big_nested (map (fn [i] {:id i :pair [i (+ i 1)]}) (range 25000)))
           (def tiny 7)
           nil"#,
    );
    let Snapshot::Saved {
        bytes,
        approx_bytes,
    } = vm.snapshot().unwrap()
    else {
        panic!("expected large multi-MiB + >80k-node snapshot to succeed");
    };
    assert!(bytes.len() > 2_500_000, "encoded len={}", bytes.len());
    assert!(approx_bytes > 2_500_000, "approx_bytes={approx_bytes}");
    // Idle VM keeps its compact eval buffer (never retains a 64 MiB marshal buffer).
    assert!(
        vm.buffer_capacity() <= CAP + CONSOLE,
        "buffer_capacity={}",
        vm.buffer_capacity()
    );
    let big_info = exact(&mut vm, "big_str").unwrap();
    let tiny_info = exact(&mut vm, "tiny").unwrap();
    assert!(big_info.approx_bytes.unwrap() >= 2_500_000);
    assert!(tiny_info.approx_bytes.unwrap() < 256);

    drop(vm);
    let mut restored = Vm::new().unwrap();
    // SAFETY: exact unmodified output of vm.snapshot() from this process.
    unsafe { restored.restore_verified(&bytes) }.unwrap();
    assert_eq!(eval(&mut restored, "(length big_str)"), "2500000");
    assert_eq!(eval(&mut restored, "(length big_nested)"), "25000");
    assert_eq!(
        eval(&mut restored, "(get-in big_nested [24999 :pair])"),
        "(24999 25000)"
    );
    assert_eq!(eval(&mut restored, "tiny"), "7");
    assert!(restored.buffer_capacity() <= CAP + CONSOLE);
}

#[test]
fn snapshot_diagnostics_attribute_offending_and_largest_bindings() {
    let mut vm = vm();
    eval(
        &mut vm,
        r#"(def small_num 42)
           (def huge_text (string/repeat "z" 300000))
           nil"#,
    );
    let tight_bytes = SnapshotLimits {
        max_image_bytes: 128 * 1024,
        max_heap_bytes: 256 * 1024,
        ..SnapshotLimits::default()
    };
    match vm.snapshot_with_limits(tight_bytes).unwrap() {
        Snapshot::Unavailable {
            issue: SaveIssue::LimitBytes { top_bindings, .. },
            ..
        } => {
            assert_eq!(
                top_bindings.first().map(|(k, _)| k.as_str()),
                Some("huge_text")
            );
        }
        other => panic!("expected LimitBytes, got {other:?}"),
    }

    eval(
        &mut vm,
        "(def huge_text nil) (def many_nodes (range 5000)) nil",
    );
    let tight_nodes = SnapshotLimits {
        max_nodes: 2000,
        ..SnapshotLimits::default()
    };
    match vm.snapshot_with_limits(tight_nodes).unwrap() {
        Snapshot::Unavailable {
            issue: SaveIssue::LimitNodes { top_bindings, .. },
            ..
        } => {
            assert_eq!(
                top_bindings.first().map(|(k, _)| k.as_str()),
                Some("many_nodes")
            );
        }
        other => panic!("expected LimitNodes, got {other:?}"),
    }

    eval(&mut vm, "(def many_nodes nil) (def my_nan (/ 0.0 0.0)) nil");
    match vm.snapshot().unwrap() {
        Snapshot::Unavailable {
            issue: SaveIssue::Unsupported { binding, detail },
            ..
        } => {
            assert_eq!(binding.as_deref(), Some("my_nan"));
            assert!(detail.contains("non-finite"), "detail={detail}");
        }
        other => panic!("expected Unsupported for NaN, got {other:?}"),
    }
}

#[test]
fn collect_top_bindings_handles_many_bindings_without_quadratic_memset() {
    let mut vm = vm();
    eval(
        &mut vm,
        r#"(for i 0 6000 (eval (tuple 'def (symbol "k" i) i)))
           (def biggest_binding (string/repeat "b" 200000))
           nil"#,
    );
    let tight = SnapshotLimits {
        max_image_bytes: 64 * 1024,
        max_heap_bytes: 128 * 1024,
        ..SnapshotLimits::default()
    };
    let started = std::time::Instant::now();
    match vm.snapshot_with_limits(tight).unwrap() {
        Snapshot::Unavailable {
            issue: SaveIssue::LimitBytes { top_bindings, .. },
            ..
        } => {
            assert_eq!(
                top_bindings.first().map(|(k, _)| k.as_str()),
                Some("biggest_binding")
            );
        }
        other => panic!("expected LimitBytes, got {other:?}"),
    }
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "collect_top_bindings took {:?}",
        started.elapsed()
    );
}

#[test]
fn marshal_overflow_reclaims_scratch_and_recovers_cleanly() {
    let mut vm = vm();
    // Pass image_graph under 512 KiB heap cap while overflowing 64 KiB pinned marshal buffer.
    eval(
        &mut vm,
        r#"(def keep 99)
           (def big_payload (string/repeat "q" 150000))
           nil"#,
    );
    let overflow_limits = SnapshotLimits {
        max_image_bytes: 64 * 1024,
        max_heap_bytes: 512 * 1024,
        ..SnapshotLimits::default()
    };
    for _ in 0..5 {
        match vm.snapshot_with_limits(overflow_limits).unwrap() {
            Snapshot::Unavailable {
                issue: SaveIssue::LimitBytes { top_bindings, .. },
                ..
            } => {
                assert_eq!(
                    top_bindings.first().map(|(k, _)| k.as_str()),
                    Some("big_payload")
                );
            }
            other => panic!("expected LimitBytes from marshal overflow, got {other:?}"),
        }
    }
    // Subsequent full-limit snapshot + restore works cleanly with lean VM buffer.
    let Snapshot::Saved { bytes, .. } = vm.snapshot().unwrap() else {
        panic!("expected clean snapshot after repeated marshal overflows");
    };
    assert!(vm.buffer_capacity() <= CAP + CONSOLE);
    drop(vm);
    let mut restored = Vm::new().unwrap();
    // SAFETY: exact unmodified output of vm.snapshot() from this process.
    unsafe { restored.restore_verified(&bytes) }.unwrap();
    assert_eq!(
        eval(&mut restored, "[keep (length big_payload)]"),
        "(99 150000)"
    );
}
