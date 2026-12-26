use super::*;

const V1: ProjectModule<'static> = ProjectModule {
    name: "parcel",
    source: r#"(defn label "Make a label." [id] (string "box-" id))
               (defn read-it "Read one label." [id] (demo/read (label id) :limit 9))"#,
    sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    origin: "repo",
};
const V2: ProjectModule<'static> = ProjectModule {
    source: r#"(defn label "New label." [id] (string "new-" id))"#,
    sha256: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    origin: "workspace",
    ..V1
};

fn run(vm: &mut Vm, code: &str, module: ProjectModule<'_>) -> Step {
    vm.eval_with_modules(code, &BTreeMap::new(), None, &[module])
        .unwrap()
}
fn fails(step: Step) {
    assert!(matches!(step.event, Event::Failed(_)), "{step:?}");
}

#[test]
fn discovery_only_reads_complete_declarations() {
    let mut vm = vm();
    let exports = vm.module_exports(V1).unwrap();
    assert_eq!(exports.len(), 2);
    assert_eq!(exports[1].name, "read-it");
    assert_eq!(exports[1].params, ["id"]);
    assert_eq!(exports[1].doc, "Read one label.");
    for source in [
        "(",
        "(defn f [] 1)",
        r#"(defn f (demo/read) [] 1)"#,
        r#"(defn f "" [] 1)"#,
        r#"(defn f "bad\xFF" [] 1)"#,
        r#"(defn f "doc" [& xs] xs)"#,
        r#"(defn f "doc" [x x] x)"#,
        r#"(defn f "doc" [[x]] x)"#,
        r#"(defn a/f "doc" [] 1)"#,
        r#"[defn f "doc" [] 1]"#,
        r#"(defn f "doc" [] 1) (demo/read 1)"#,
        r#"(defn f "doc" [] 1) (defn f "doc" [] 2)"#,
    ] {
        let module = ProjectModule { source, ..V1 };
        assert!(vm.module_exports(module).unwrap().is_empty(), "{source}");
        fails(run(&mut vm, "(import cant/parcel)", module));
    }
    assert!(exact(&mut vm, "parcel/f").is_none());
    assert!(exact(&mut vm, "parcel/label").is_none());
    // No source leaks into the next submission, including after failure.
    fails(
        vm.eval("(import cant/parcel)", &BTreeMap::new(), None)
            .unwrap(),
    );
}

#[test]
fn explicit_load_after_yield_and_current_tools_after_restore() {
    let mut vm = vm();
    let step = run(
        &mut vm,
        "(demo/read 1) (import cant/parcel) (parcel/label 8)",
        V1,
    );
    assert!(matches!(step.event, Event::Call { serial: 1, .. }));
    assert_eq!(reply(&mut vm, &Value::Nil), r#""box-8""#);
    let loaded = exact(&mut vm, "parcel/label").unwrap();
    assert_eq!(
        loaded.doc.as_ref().unwrap().text,
        "(parcel/label id)\nMake a label."
    );
    assert_eq!(loaded.project.as_ref().unwrap().sha256, V1.sha256);
    assert!(exact(&mut vm, "cant/resolve").is_none());
    eval(
        &mut vm,
        "(def saved parcel/read-it) (def demo/read (fn [& xs] :shadow))",
    );
    let image = TestImage::save(&mut vm);
    drop(vm);
    let mut vm = image.open();
    assert_eq!(
        exact(&mut vm, "parcel/label").unwrap().project,
        loaded.project
    );
    assert_eq!(eval(&mut vm, "(parcel/label 7)"), r#""box-7""#);
    assert_eq!(
        vm.eval("(saved 7)", &BTreeMap::new(), None).unwrap().event,
        Event::Failed(Value::String("tool unavailable".into()))
    );
    vm.install(&[tool(2)]).unwrap();
    assert_eq!(
        call(&mut vm, "(saved 7)"),
        (
            2,
            vec![
                Value::String("box-7".into()),
                Value::Keyword("limit".into()),
                Value::I64(9)
            ]
        )
    );
    reply(&mut vm, &Value::Nil);
    vm.install(&[]).unwrap();
    for call in ["(saved 7)", "(parcel/read-it 7)"] {
        assert_eq!(
            vm.eval(call, &BTreeMap::new(), None).unwrap().event,
            Event::Failed(Value::String("tool unavailable".into()))
        );
    }
}

#[test]
fn reload_is_isolated_atomic_and_removes_retired_exports() {
    let mut vm = vm();
    eval(&mut vm, "(def local-value 42)");
    complete(run(
        &mut vm,
        "(import cant/parcel) (def old parcel/label)",
        V1,
    ));
    complete(run(&mut vm, "(import cant/parcel)", V1));
    assert_eq!(eval(&mut vm, "(= old parcel/label)"), "true");
    fails(run(&mut vm, "(import cant/parcel)", V2));
    let dangling = ProjectModule {
        source: r#"(defn read-it "Missing former helper." [id] (label id))"#,
        ..V2
    };
    let step = run(&mut vm, "(reload cant/parcel)", dangling);
    assert!(
        matches!(step.event, Event::Failed(Value::String(ref detail))
        if detail.contains("parcel/read-it") && detail.contains("unknown symbol") && detail.contains("label")),
        "{step:?}"
    );
    let bad = ProjectModule {
        source: r#"(defn label "New." [x] 9) (defn oops "Oops." [] local-value)"#,
        ..V2
    };
    fails(run(&mut vm, "(reload cant/parcel)", bad));
    assert_eq!(eval(&mut vm, "(= old parcel/label)"), "true");
    assert!(exact(&mut vm, "parcel/read-it").is_some());
    complete(run(&mut vm, "(reload cant/parcel)", V2));
    assert_eq!(eval(&mut vm, "(parcel/label 4)"), r#""new-4""#);
    assert_eq!(eval(&mut vm, "(old 4)"), r#""box-4""#);
    let owner = exact(&mut vm, "parcel/label").unwrap().project.unwrap();
    assert_eq!(owner.origin, "workspace");
    assert_eq!(owner.sha256, V2.sha256);
    assert!(exact(&mut vm, "parcel/read-it").is_none());
    eval(&mut vm, "(def parcel/label parcel/label)");
    assert!(exact(&mut vm, "parcel/label").unwrap().project.is_none());
    fails(run(&mut vm, "(reload cant/parcel)", V1));
}

#[test]
fn project_let_is_lexical_and_only_calls_the_host_on_invocation() {
    let mut vm = vm();
    eval(
        &mut vm,
        r#"(defmacro let [& args] (error "ambient macro"))"#,
    );
    let module = ProjectModule {
        source: r#"(defn fetch "Get an accepted parcel." [id]
                     (let [reply (demo/read id)]
                       (if (= (get reply :reason) "accepted")
                         (let [label (get reply :label)] (string "box-" label))
                         (error reply))))"#,
        ..V1
    };
    assert_eq!(vm.module_exports(module).unwrap().len(), 1);
    complete(run(&mut vm, "(import cant/parcel)", module));
    for (body, message) in [
        ("(let [x] x)", "even number"),
        ("(let [x not-defined] x)", "unknown symbol"),
        ("(when true 1)", "unknown symbol"),
    ] {
        let bad = ProjectModule {
            source: &format!(r#"(defn fetch "Invalid." [] {body})"#),
            ..V2
        };
        let step = run(&mut vm, "(reload cant/parcel)", bad);
        let Event::Failed(Value::String(detail)) = step.event else {
            panic!("{step:?}")
        };
        assert!(
            detail.contains("parcel/fetch") && detail.contains(message),
            "{detail}"
        );
    }
    assert_eq!(call(&mut vm, "(parcel/fetch 7)"), (1, vec![Value::I64(7)]));
    let accepted = Value::Struct(vec![
        (
            Key::Keyword("reason".into()),
            Value::String("accepted".into()),
        ),
        (Key::Keyword("label".into()), Value::String("seven".into())),
    ]);
    assert_eq!(reply(&mut vm, &accepted), r#""box-seven""#);
}

#[test]
fn promotion_requires_reload_even_for_identical_bytes() {
    let mut vm = vm();
    let draft = ProjectModule {
        origin: "workspace",
        ..V1
    };
    complete(run(&mut vm, "(import cant/parcel)", draft));
    fails(run(&mut vm, "(import cant/parcel)", V1));
    let origin = |vm: &mut Vm| exact(vm, "parcel/label").unwrap().project.unwrap().origin;
    assert_eq!(origin(&mut vm), "workspace");
    fails(
        vm.eval_with_modules("(reload cant/parcel)", &BTreeMap::new(), None, &[draft, V1])
            .unwrap(),
    );
    assert_eq!(origin(&mut vm), "workspace");
    complete(run(&mut vm, "(reload cant/parcel)", V1));
    assert_eq!(origin(&mut vm), "repo");
}

#[test]
fn only_exact_top_level_imports_can_claim_an_unoccupied_root() {
    let mut vm = vm();
    complete(run(&mut vm, "'(import cant/parcel)", V1));
    assert!(exact(&mut vm, "parcel/label").is_none());
    fails(run(&mut vm, "(do (import cant/parcel))", V1));
    fails(run(
        &mut vm,
        "(import cant/demo)",
        ProjectModule { name: "demo", ..V1 },
    ));
    fails(run(
        &mut vm,
        "(import cant/math)",
        ProjectModule { name: "math", ..V1 },
    ));
    fails(run(
        &mut vm,
        "(def parcel/read-it 71) (import cant/parcel)",
        V1,
    ));
    assert_eq!(eval(&mut vm, "parcel/read-it"), "71");
    assert!(exact(&mut vm, "parcel/label").is_none());
}
