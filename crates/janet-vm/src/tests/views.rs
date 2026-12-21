use super::*;

fn mounted(mode: Mode) -> Vm {
    let mut vm = Vm::new().unwrap();
    vm.install_mounts(
        &[Mount {
            source: r#"(defn demo/card [body] {"kind" "card" "body" body})"#,
            exports: &[Export {
                name: "demo/card",
                doc: "(demo/card body)",
            }],
        }],
        mode,
    )
    .unwrap();
    vm
}

fn body(p: Presentation) -> Value {
    let Some(Value::Struct(fields)) = p.candidate else {
        panic!("missing candidate")
    };
    assert_eq!(fields.len(), 2);
    let mut fields = fields
        .into_iter()
        .map(|(key, v)| {
            let Key::String(k) = key else {
                panic!("non-string key")
            };
            (k, v)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(fields["kind"], Value::String("card".into()));
    fields.remove("body").unwrap()
}

#[test]
fn complete_candidate_survives_clipping_resume_and_explicit_recall() {
    let mut vm = mounted(Mode::Live);
    vm.install(&[tool(1)]).unwrap();
    let source = "(def saved (demo/card (demo/read))) saved";
    let step = vm
        .eval(source, &BTreeMap::new(), NonZeroU64::new(1))
        .unwrap();
    assert!(matches!(step.event, Event::Call { serial: 1, .. }));
    let full = Value::Tuple(vec![
        Value::String("λ".repeat(20_000)),
        Value::Null,
        Value::Bool(false),
        Value::U64(u64::MAX),
        Value::I64(i64::MIN),
    ]);
    let done = complete(vm.resume(Ok(&full)).unwrap());
    assert!(done.truncated && done.preview.len() <= 32768);
    assert_eq!(done.retention, Retention::Stored);
    assert_eq!(body(done), full);
    assert_eq!(body(submit(&mut vm, "(results/get 1)", 2)), full);
    assert_eq!(
        body(submit(
            &mut vm,
            r#"(demo/card (get (results/last) "body"))"#,
            3
        )),
        full
    );
    let image = TestImage::save(&mut vm);
    drop(vm);
    let mut vm = mounted(Mode::Live);
    image.restore(&mut vm).unwrap();
    assert!(exact(&mut vm, "saved").is_some());
    assert_eq!(eval(&mut vm, "(results/list)"), "[]");
    assert_eq!(body(submit(&mut vm, "saved", 4)), full);
}

#[test]
fn only_direct_kind_on_final_live_mounted_success() {
    let mut vm = Vm::new().unwrap();
    let view = r#"{"kind" "card"}"#;
    assert!(submit(&mut vm, view, 1).candidate.is_none());
    drop(vm);
    let mut vm = mounted(Mode::Pure);
    assert!(submit(&mut vm, view, 1).candidate.is_none());
    drop(vm);
    let mut vm = mounted(Mode::Live);
    assert!(submit(&mut vm, view, 0).candidate.is_none());
    for (i, code) in [
        r#"{"view" {"kind" "card"}}"#,
        r#"[{"kind" "card"}]"#,
        r#"{"kind\x00suffix" "card"}"#,
        r#"{"kind" false}"#,
        r#"{"kind" ""}"#,
        r#"{:kind "card"}"#,
        r#"(demo/card 1) 42"#,
        r#"(print (demo/card 2))"#,
    ]
    .into_iter()
    .enumerate()
    {
        assert!(
            submit(&mut vm, code, i as u64 + 1).candidate.is_none(),
            "{code}"
        );
    }
    for len in [128, 129] {
        let code = format!(r#"{{"kind" "{}"}}"#, "k".repeat(len));
        assert_eq!(
            submit(&mut vm, &code, len as u64).candidate.is_some(),
            len == 128
        );
    }
    let failed = vm
        .eval(
            "(demo/card 1) (error :bad)",
            &BTreeMap::new(),
            NonZeroU64::new(130),
        )
        .unwrap();
    assert!(matches!(failed.event, Event::Failed(_)));
    // Membership is the worker's decision, not inferred by the VM.
    assert!(
        submit(&mut vm, r#"{"kind" "other"}"#, 131)
            .candidate
            .is_some()
    );
}

#[test]
fn late_refusals_do_not_change_retention_or_replay_effects() {
    let mut vm = mounted(Mode::Live);
    vm.install(&[tool(1)]).unwrap();
    eval(
        &mut vm,
        &format!(
            "(def big \"{}\") (def cycle @[1]) (put cycle 0 cycle)",
            "x".repeat(40_000)
        ),
    );
    for (i, (tail, stored)) in [
        ("nil", true),
        (":keyword", true),
        ("{:key 1}", true),
        ("cycle", false),
        ("demo/read", false),
        (r#""\xff""#, false),
        ("9007199254740992", false),
    ]
    .into_iter()
    .enumerate()
    {
        let code = format!("(demo/read) (demo/card [big {tail}])");
        let step = vm
            .eval(&code, &BTreeMap::new(), NonZeroU64::new(i as u64 + 1))
            .unwrap();
        assert!(matches!(step.event, Event::Call { .. }));
        let done = complete(vm.resume(Ok(&Value::Null)).unwrap());
        assert!(done.truncated && done.candidate.is_none(), "{tail}");
        assert_eq!(done.retention == Retention::Stored, stored, "{tail}");
    }
    assert_eq!(eval(&mut vm, "(length (results/list))"), "3");
}

#[test]
fn aggregate_text_counts_keys_and_shared_edges() {
    let mut vm = mounted(Mode::Live);
    // "kind" + "card" + "body" and two occurrences of the same string.
    let chunk = "x".repeat(((512 << 10) - 12) / 2);
    let source = format!("(def big \"{chunk}\") (demo/card [big big])");
    assert!(submit(&mut vm, &source, 1).candidate.is_some());
    let over = submit(&mut vm, r#"(demo/card [big big "x"])"#, 2);
    assert_eq!(over.retention, Retention::Stored);
    assert!(over.candidate.is_none());
    let shared = format!(
        "(defn twice [x] [x x]) (demo/card {}1{})",
        "(twice ".repeat(45),
        ")".repeat(45)
    );
    let dag = submit(&mut vm, &shared, 3);
    assert_eq!(dag.retention, Retention::Unavailable("result limit"));
    assert!(dag.candidate.is_none());
}
