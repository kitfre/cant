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
fn eval(vm: &mut Vm, code: &str) -> Value {
    match vm.eval(code).unwrap().event {
        Event::Complete(v) => v,
        other => panic!("{code}: {other:?}"),
    }
}
fn call(vm: &mut Vm, code: &str) -> (u32, Vec<Value>) {
    match vm.eval(code).unwrap().event {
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
    assert_eq!(next.lookup("demo/read").unwrap(), Lookup::Missing);
}
#[test]
fn native_help_and_shadow() {
    let mut vm = vm();
    assert_eq!(vm.lookup("demo/read").unwrap(), Lookup::Host(1));
    assert!(matches!(
        vm.lookup("print").unwrap(),
        Lookup::Core { doc: Some(_) }
    ));
    let doc = vm.eval("(doc demo/read)").unwrap();
    assert!(doc.console.contains("Read a fixture."), "{doc:?}");
    assert!(
        vm.eval("(doc \"demo/\")")
            .unwrap()
            .console
            .contains("demo/read")
    );
    eval(&mut vm, "(def demo/read \"My own doc.\" demo/read)");
    assert_eq!(
        vm.lookup("demo/read").unwrap(),
        Lookup::User {
            doc: Some("My own doc.".into())
        }
    );
    vm.install(&[tool(2)]).unwrap();
    assert!(
        vm.eval("(doc demo/read)")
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
        vm.eval("(doc demo/read)")
            .unwrap()
            .console
            .contains("Read a fixture.")
    );
    vm.install(&[]).unwrap();
    assert_eq!(vm.lookup("demo/read").unwrap(), Lookup::Missing);
    let miss = vm.eval("(doc demo/read)").unwrap();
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
    assert_eq!(vm.lookup("demo/read").unwrap(), Lookup::Missing);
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
    assert_eq!(vm.eval("(print cant/null)").unwrap().console, "cant/null\n");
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
        vm.eval("(put result :x 1)").unwrap().event,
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
        vm.eval("(demo/read 9007199254740993)").unwrap().event,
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
    assert_eq!(vm.lookup("injected").unwrap(), Lookup::Missing);
    assert!(
        vm.eval("(doc demo/read)")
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
    ] {
        assert!(vm.install(&invalid).is_err());
        assert_eq!(vm.lookup("demo/read").unwrap(), Lookup::Host(2));
    }
}
#[test]
fn restricted_core_and_one_form() {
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
    ] {
        assert_eq!(vm.lookup(name).unwrap(), Lookup::Missing);
    }
    for source in ["", "(", "(def never 1) 2", "(demo/read (fn [] 42))"] {
        assert!(
            matches!(vm.eval(source).unwrap().event, Event::Failed(_)),
            "{source}"
        );
    }
    assert_eq!(vm.lookup("never").unwrap(), Lookup::Missing);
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
        .eval("(do (print \"before\") (demo/read) (print \"after\"))")
        .unwrap();
    assert_eq!(step.console, "before\n");
    assert!(matches!(step.event, Event::Call { .. }));
    assert!(vm.eval("1").is_err());
    assert!(vm.lookup("get").is_err());
    assert!(vm.install(&[]).is_err());
    assert_eq!(vm.resume(Ok(&Value::Nil)).unwrap().console, "after\n");
    assert!(vm.resume(Ok(&Value::Nil)).is_err());
    let step = vm
        .eval(&format!("(print \"{}\")", "x".repeat(CONSOLE)))
        .unwrap();
    assert!(matches!(step.event, Event::Failed(_)));
    assert!(step.console.is_empty());
    assert_eq!(vm.eval("(print \"ok\")").unwrap().console, "ok\n");
}
#[test]
fn limits_and_bad_values() {
    let mut vm = vm();
    eval(&mut vm, "(def cycle @[0])");
    assert!(matches!(
        vm.eval("(do (put cycle 0 cycle) (demo/read cycle))")
            .unwrap()
            .event,
        Event::Failed(_)
    ));
    assert_eq!(eval(&mut vm, "2"), Value::I64(2));
    assert!(vm.eval(&"x".repeat(CAP + 1)).is_err());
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
    assert!(matches!(vm.eval(&shared).unwrap().event, Event::Failed(_)));
}
