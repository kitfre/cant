use super::*;

const DOC: &str = "(demo/card x)\nBuild a fixture.";
const MODULE: Mount<'static> = Mount {
    source: r#"
        # The image registry also has a private core literal named yield.
        (defn yield [x] (+ 1 x))
        (defn helper [x] (yield x))
        (defn demo/card [x] (helper x))
        (defn demo/try [] (cant/attempt (fn [] ((cant/resolve "demo/read") "x"))))
        (defn demo/parts [] [helper cant/resolve cant/attempt yield])
        (defn demo/counter []
          (var n 0)
          (fn [] (set n (helper n)) (if (> n 2) ((cant/resolve "demo/read") n) n)))
        (defn demo/build [n]
          (def xs (thaw-keep-keys []))
          (var i 0)
          (while (< i n) (array/push xs i) (set i (+ i 1)))
          (freeze xs))"#,
    exports: &[
        Export {
            name: "demo/card",
            doc: DOC,
        },
        Export {
            name: "demo/try",
            doc: "(demo/try)",
        },
        Export {
            name: "demo/parts",
            doc: "(demo/parts)",
        },
        Export {
            name: "demo/counter",
            doc: "(demo/counter)",
        },
        Export {
            name: "demo/build",
            doc: "(demo/build n)",
        },
    ],
};
const SIBLING: Mount<'static> = Mount {
    source: "(defn helper [x] (- x 1)) (defn demo/other [x] (helper x))",
    exports: &[Export {
        name: "demo/other",
        doc: "(demo/other x)",
    }],
};

fn mounted(mode: Mode) -> Vm {
    let mut vm = Vm::new().unwrap();
    vm.install_mounts(&[MODULE, SIBLING], mode).unwrap();
    vm
}

#[test]
fn private_scopes_native_docs_and_shadowing() {
    let mut vm = mounted(Mode::Live);
    for hidden in ["helper", "cant/attempt", "cant/resolve"] {
        assert_eq!(exact(&mut vm, hidden), None);
    }
    vm.install(&[tool(1)]).unwrap();
    assert_eq!(eval(&mut vm, "(demo/card 5)"), "6");
    assert_eq!(eval(&mut vm, "(demo/other 5)"), "4");
    let item = exact(&mut vm, "demo/card").unwrap();
    assert_eq!(item.origin, Origin::Mounted);
    assert!(rows(&mut vm, None).contains(&item));
    assert_eq!(item.doc.unwrap().text, DOC);
    assert_eq!(exact(&mut vm, "+").unwrap().origin, Origin::Core);
    let doc = vm.eval("(doc demo/card)", &BTreeMap::new(), None).unwrap();
    assert!(doc.console.contains("(demo/card x)") && doc.console.contains("Build a fixture."));
    vm.install(&[]).unwrap();
    eval(
        &mut vm,
        r#"(def alias demo/card) (def helper nil) (def demo/card "User card." 8)"#,
    );
    assert_eq!(eval(&mut vm, "(alias 8)"), "9");
    let user = exact(&mut vm, "demo/card").unwrap();
    assert_eq!(
        user.origin,
        Origin::User {
            shadows_builtin: true
        }
    );
    assert_eq!(user.doc.unwrap().text, "User card.");
    let doc = vm.eval("(doc demo/card)", &BTreeMap::new(), None).unwrap();
    assert!(doc.console.contains("User card.") && !doc.console.contains("Build a fixture."));
}

#[test]
fn resolve_checks_only_current_tools_and_attempt_catches_once() {
    let mut vm = mounted(Mode::Live);
    eval(
        &mut vm,
        "(def demo/read (fn [x] :shadow)) (def [h resolve attempt] (demo/parts))",
    );
    assert_eq!(eval(&mut vm, "(first (demo/try))"), "false");
    vm.install(&[tool(1)]).unwrap();
    for name in [
        "demo/card",
        "+",
        "demo.read",
        "demo/read\\x00suffix",
        "DEMO/read",
    ] {
        let expr = format!(r#"(first (attempt (fn [] (resolve "{name}"))))"#);
        assert_eq!(eval(&mut vm, &expr), "false");
    }
    eval(&mut vm, r#"(def saved (resolve "demo/read"))"#);
    assert_eq!(
        call(&mut vm, "(demo/try)"),
        (1, vec![Value::String("x".into())])
    );
    assert_eq!(
        complete(vm.resume(Err(&Value::Keyword("denied".into()))).unwrap()).preview,
        "(false :denied)"
    );
    vm.install(&[]).unwrap();
    assert_eq!(eval(&mut vm, "(first (demo/try))"), "false");
    vm.install(&[tool(2)]).unwrap();
    assert_eq!(call(&mut vm, "(saved)").0, 1);
    assert!(vm.install_mounts(&[MODULE], Mode::Pure).is_err());
    assert!(matches!(
        vm.resume(Err(&Value::Nil)).unwrap().event,
        Event::Failed(_)
    ));
    assert_eq!(call(&mut vm, "(demo/try)").0, 2);
    assert_eq!(reply(&mut vm, &Value::I64(42)), "(true 42)");
}

#[test]
fn pure_cannot_gain_tools() {
    let mut vm = mounted(Mode::Pure);
    assert!(vm.install(&[tool(1)]).is_err());
    assert!(vm.install_mounts(&[], Mode::Live).is_err());
    vm.install(&[]).unwrap();
    assert_eq!(eval(&mut vm, "(demo/card 7)"), "8");
    assert_eq!(
        eval(&mut vm, "((get (demo/parts) 2) (fn [] (error :bad)))"),
        "(false :bad)"
    );
    assert_eq!(eval(&mut vm, "(first (demo/try))"), "false");
    assert!(vm.snapshot().is_err());
    assert!(vm.install(&[tool(2)]).is_err());
    drop(vm);
    let mut vm = Vm::new().unwrap();
    vm.install_mounts(&[], Mode::Pure).unwrap();
    assert!(vm.install(&[tool(1)]).is_err());
}

#[test]
fn declarations_only_and_no_ambient_or_mutable_constants() {
    for source in [
        "",
        "(",
        "# empty",
        "(def x 1)",
        "(var state 0)",
        "(print 1)",
        "(error :bad)",
        "[defn x [] 1]",
        "(defn x () 1)",
        "(defn x [])",
        "(defn x :macro [] 1)",
        "(defn x \"doc\" [] 1)",
        "(defn x [] 1) (defn x [] 2)",
        "(defn x [] later) (defn later [] 1)",
        "(defn x [] demo/card)",
        "(defn x [] helper)",
        "(defn x [] inputs)",
        "(defn x [] (results/last))",
        "(defn x [] (demo/read))",
        "(defn x [] (doc +))",
        "(defn x [] (print 1))",
        "(defn x [] (as-macro (fn [] 1)))",
        "(defn x [] (fn [] (set inputs 1)))",
        "(defn x [] (protect (error :x)))",
        "(defn x [] (let [a 1] a))",
        "(defn x [] (yield 1))",
        "(defn x [] (eval 1))",
        "(defn cant/resolve [] 1)",
        "(defn cant/attempt [] 1)",
        "(defn fn [] 1)",
        "(defn + [] 1)",
        "(defn results/get [] 1)",
        "(defn x [] @[])",
        "(defn x [] '@{})",
        "(defn x [] (fn [] '{:a [@\"bad\"]}))",
        "(defn x [] (fn [] (fn [] '[@[1]])))",
        "(defn x [] 1) (x)",
    ] {
        let mut vm = Vm::new().unwrap();
        assert!(
            vm.install_mounts(
                &[
                    MODULE,
                    Mount {
                        source,
                        exports: &[]
                    }
                ],
                Mode::Live
            )
            .is_err(),
            "{source}"
        );
        // An error in the second module cannot expose the first or permit retry.
        assert!(vm.discover(None).is_err());
        assert!(vm.install_mounts(&[], Mode::Live).is_err());
    }
}

#[test]
fn manifests_collisions_and_limits() {
    for name in [
        "missing",
        "helper",
        "demo/card",
        "cant/attempt",
        "cant/resolve",
        "+",
        "inputs",
        "x\0suffix",
    ] {
        let mut vm = Vm::new().unwrap();
        let bad = Mount {
            source: "(defn x [] 1) (defn demo/card [] 2)",
            exports: &[Export {
                name,
                doc: "fixture",
            }],
        };
        assert!(
            vm.install_mounts(&[MODULE, bad], Mode::Pure).is_err(),
            "{name}"
        );
    }
    for name in ["demo/card", "cant/resolve", "cant/attempt"] {
        let mut vm = mounted(Mode::Live);
        assert!(vm.install(&[Binding { name, ..tool(1) }]).is_err());
    }
    for source in [
        format!("(defn deep [] '{}1{})", "[".repeat(65), "]".repeat(65)),
        " ".repeat(64 * 1024 + 1),
        (0..4097).map(|i| format!("(defn f{i}[]1)")).collect(),
    ] {
        let mut vm = Vm::new().unwrap();
        assert!(
            vm.install_mounts(
                &[Mount {
                    source: &source,
                    exports: &[]
                }],
                Mode::Live
            )
            .is_err()
        );
    }
}

#[test]
fn exactly_once_before_first_use_including_empty_and_restore() {
    let mut vm = Vm::new().unwrap();
    vm.install_mounts(&[], Mode::Live).unwrap();
    assert!(vm.install_mounts(&[], Mode::Live).is_err());
    assert!(vm.install_mounts(&[MODULE], Mode::Pure).is_err());
    let image = TestImage::save(&mut vm);
    drop(vm);
    let mut vm = Vm::new().unwrap();
    vm.install_mounts(&[], Mode::Live).unwrap();
    image.restore(&mut vm).unwrap();
    assert!(image.restore(&mut vm).is_err());
    assert!(vm.install_mounts(&[MODULE], Mode::Live).is_err());
    drop(vm);
    let mut vm = Vm::new().unwrap();
    eval(&mut vm, "(def helper 1)");
    assert!(vm.install_mounts(&[MODULE], Mode::Live).is_err());
    drop(vm);
    let mut vm = Vm::new().unwrap();
    vm.install(&[]).unwrap();
    assert!(vm.install_mounts(&[], Mode::Pure).is_err());
}

fn continuation(vm: &mut Vm, serial: u32) {
    assert_eq!(eval(vm, "(= alias demo/card)"), "true");
    assert_eq!(eval(vm, "((get parts 3) 4)"), "5");
    assert_eq!(eval(vm, "(= parts (demo/parts))"), "true");
    assert_eq!(eval(vm, "(= saved-attempt (get (demo/parts) 2))"), "true");
    assert_eq!(eval(vm, "(demo/other 4)"), "3");
    assert_eq!(eval(vm, "(demo/build 2)"), "(0 1)");
    assert_eq!(eval(vm, "(tick)"), "2");
    assert_eq!(eval(vm, "((demo/counter))"), "1");
    assert_eq!(call(vm, "(tick)"), (serial, vec![Value::I64(3)]));
    assert_eq!(reply(vm, &Value::I64(9)), "9");
    assert_eq!(call(vm, r#"((saved-resolve "demo/read"))"#).0, serial);
    reply(vm, &Value::Nil);
    // A saved wrapper is *not* a registry identity. Only the retired
    // serial is yielded, never a freshly issued route for the same name.
    assert_eq!(call(vm, "(saved-tool)").0, 1);
    reply(vm, &Value::Nil);
}

#[test]
fn images_rebind_declarations_and_lexical_helpers_but_not_tools() {
    let mut vm = mounted(Mode::Live);
    vm.install(&[tool(1)]).unwrap();
    eval(
        &mut vm,
        r#"
        (def alias demo/card)
        (def parts (demo/parts))
        (def [_ saved-resolve saved-attempt] parts)
        (def saved-tool (saved-resolve "demo/read"))
        (def tick (demo/counter))"#,
    );
    assert_eq!(eval(&mut vm, "(tick)"), "1");
    assert_eq!(eval(&mut vm, "(demo/build 3)"), "(0 1 2)");
    let image = TestImage::save(&mut vm);
    vm.install(&[tool(2)]).unwrap();
    continuation(&mut vm, 2);
    drop(vm);
    let mut vm = mounted(Mode::Live);
    // Same ordered modules and mode as at save, installed before decoding.
    image.restore(&mut vm).unwrap();
    assert!(image.restore(&mut vm).is_err());
    assert_eq!(eval(&mut vm, "(first (demo/try))"), "false");
    assert_eq!(exact(&mut vm, "demo/card").unwrap().origin, Origin::Mounted);
    vm.install(&[]).unwrap();
    vm.install(&[tool(3)]).unwrap();
    continuation(&mut vm, 3);
}

#[test]
fn mounts_support_pure_stdlib_helpers_and_reject_impure_ones() {
    const PURE_STDLIB: Mount<'static> = Mount {
        source: r#"
            (defn demo/summary [xs]
              (def ordered (sorted xs))
              (def freqs (frequencies xs))
              {"min" (apply min ordered)
               "max" (apply max ordered)
               "top" (get freqs (last ordered))
               "label" (string/format "%d..%d" (first ordered) (last ordered))})"#,
        exports: &[Export {
            name: "demo/summary",
            doc: "(demo/summary xs)",
        }],
    };
    let mut live = Vm::new().unwrap();
    live.install_mounts(&[PURE_STDLIB], Mode::Live).unwrap();
    assert_eq!(
        eval(&mut live, r#"(get (demo/summary [4 2 4 1]) "label")"#),
        r#""1..4""#
    );
    let image = TestImage::save(&mut live);
    drop(live);
    let mut restored = Vm::new().unwrap();
    restored.install_mounts(&[PURE_STDLIB], Mode::Live).unwrap();
    image.restore(&mut restored).unwrap();
    assert_eq!(
        eval(&mut restored, r#"(get (demo/summary [5 1 5]) "top")"#),
        "2"
    );
    drop(restored);

    let mut pure = Vm::new_sandboxed().unwrap();
    pure.install_mounts(&[PURE_STDLIB], Mode::Pure).unwrap();
    let data = Value::Struct(vec![(
        Key::String("xs".into()),
        Value::Tuple(vec![Value::I64(3), Value::I64(1), Value::I64(3)]),
    )]);
    let out = pure
        .compute(r#"(fn [s] (demo/summary (get s "xs")))"#, &data)
        .unwrap();
    assert!(matches!(out, Value::Struct(_)));

    for impure in [
        "(defn bad/clock [] (os/clock))",
        "(defn bad/file [] (file/open \"/dev/null\" :r))",
        "(defn bad/eval [] (eval '(+ 1 2)))",
        "(defn bad/slurp [] (slurp \"/dev/null\"))",
        "(defn bad/print [] (print 1))",
        "(defn bad/rand [] (math/random))",
    ] {
        let mut vm = Vm::new().unwrap();
        assert!(
            vm.install_mounts(
                &[Mount {
                    source: impure,
                    exports: &[]
                }],
                Mode::Live
            )
            .is_err(),
            "{impure} must be rejected in mount"
        );
    }
}
