use super::*;

const DEMO: Mount<'static> = Mount {
    source: r#"
        (defn helper [x] (+ 1 x))
        (defn demo/add [x] (helper x))
        (defn demo/read [] ((cant/resolve "fixture/read") "x"))
        (defn demo/caught [] (cant/attempt (fn [] (demo/read))) 7)
        (defn demo/ordinary [] (first (cant/attempt (fn [] (error "bad")))))"#,
    exports: &[
        Export {
            name: "demo/add",
            doc: "(demo/add x)",
        },
        Export {
            name: "demo/read",
            doc: "(demo/read)",
        },
        Export {
            name: "demo/caught",
            doc: "(demo/caught)",
        },
        Export {
            name: "demo/ordinary",
            doc: "(demo/ordinary)",
        },
    ],
};

fn pure(mounts: &[Mount<'_>]) -> Vm {
    let mut vm = Vm::new().unwrap();
    vm.install_mounts(mounts, Mode::Pure).unwrap();
    vm
}
fn state(v: Value) -> Value {
    Value::Struct(vec![(Key::String("data".into()), v)])
}
fn run(source: &str) -> Result<Value, Error> {
    pure(&[DEMO]).compute(source, &state(Value::Null))
}

#[test]
fn one_shot_requires_fresh_explicit_pure_set() {
    let source = "(fn [s] s)";
    let data = state(Value::Bool(false));
    assert!(Vm::new().unwrap().compute(source, &data).is_err());
    let mut live = Vm::new().unwrap();
    live.install_mounts(&[DEMO], Mode::Live).unwrap();
    assert!(live.compute(source, &data).is_err());
    let mut used = pure(&[]);
    eval(&mut used, "(def x 1)");
    assert!(used.compute(source, &data).is_err());
    let mut projected = pure(&[DEMO]);
    projected.install(&[]).unwrap();
    assert!(projected.compute(source, &data).is_err());
    assert_eq!(pure(&[]).compute(source, &data).unwrap(), data);
}

#[test]
fn state_is_exact_data_and_only_public_exports_are_visible() {
    let data = state(Value::Tuple(vec![
        Value::Null,
        Value::Bool(false),
        Value::I64(i64::MIN),
        Value::U64(u64::MAX),
        Value::String("(demo/read)".into()),
        Value::Struct(vec![(Key::String("λ\0二".into()), Value::F64(1.5))]),
    ]));
    assert_eq!(pure(&[DEMO]).compute("(fn [s] s)", &data).unwrap(), data);
    for n in [20, 41] {
        let result = pure(&[DEMO]).compute(
            r#"(fn [s] (demo/add (get s "data")))"#,
            &state(Value::I64(n)),
        );
        assert_eq!(result.unwrap(), Value::I64(n + 1));
    }
    assert_eq!(run("(fn [s] cant/null)").unwrap(), Value::Null);
    assert_eq!(run("(fn [s] (demo/ordinary))").unwrap(), Value::Bool(false));
    // A successful catch is not permission to compute from a denied lookup.
    assert!(run("(fn [s] (demo/caught))").is_err());
    assert!(run("(fn [s] (demo/read))").is_err());
}

#[test]
fn refuses_other_syntax_authority_and_non_json_results() {
    for source in [
        "",
        "(",
        "demo/add",
        "(do (fn [s] 1))",
        "[fn [s] 1]",
        "(fn [s] 1) (fn [t] 2)",
        "(fn [s])",
        "(fn [] 1)",
        "(fn [s t] s)",
        "(fn f [s] s)",
        "(fn (s) s)",
        "(fn [[s]] s)",
        "(fn [&] 1)",
        "(fn [&opt s] s)",
        "(fn [s & args] s)",
        "(fn [s] (helper 1))",
        "(fn [s] inputs)",
        "(fn [s] (results/list))",
        "(fn [s] (print 1))",
        "(fn [s] (doc +))",
        "(fn [s] (yield 1))",
        "(fn [s] (let [x 2] x))",
        "(fn [s] (as-macro (fn [] 1)))",
        "(fn [s] cant/resolve)",
        "(fn [s] cant/attempt)",
        "(fn [s] (error :failed))",
        "(fn [s] (error s))",
        "(fn [s] nil)",
        "(fn [s] :kw)",
        "(fn [s] [nil])",
        "(fn [s] {:key 1})",
        "(fn [s] demo/add)",
        "(fn [s] (fn [] s))",
        "(fn [s] '@[])",
        "(fn [s] (thaw-keep-keys []))",
        "(fn [s] (/ 1 0))",
        "(fn [s] 9007199254740992)",
        r#"(fn [s] "\xff")"#,
    ] {
        assert!(run(source).is_err(), "{source}");
    }
    // Every failed trap or guest error above must have released the TLS VM.
    assert_eq!(run("(fn [s] 1)").unwrap(), Value::I64(1));
}

#[test]
fn rejects_invalid_state_even_when_ignored() {
    let key = Key::String("same".into());
    for v in [
        Value::Null,
        Value::Tuple(vec![]),
        state(Value::Nil),
        state(Value::Tuple(vec![Value::Nil])),
        state(Value::Keyword("bad".into())),
        state(Value::Struct(vec![(
            Key::Keyword("bad".into()),
            Value::Null,
        )])),
        state(Value::Struct(vec![
            (key.clone(), Value::Null),
            (key, Value::Bool(false)),
        ])),
        state(Value::F64(f64::NAN)),
        state(Value::F64(9007199254740992.0)),
        state((0..=DEPTH).fold(Value::Null, |v, _| Value::Tuple(vec![v]))),
    ] {
        assert!(pure(&[]).compute("(fn [s] 1)", &v).is_err());
    }
}

#[test]
fn bounded_whole_output_and_active_fiber_gc() {
    // Repeated allocation while the fiber holds state and a mounted closure.
    let looped = r#"(fn [s] (var i 0) (while (< i 5000) (range 100) (set i (demo/add i)))
                     [(get s "data") i])"#;
    assert_eq!(
        run(looped).unwrap(),
        Value::Tuple(vec![Value::Null, Value::I64(5000)])
    );
    let chunk = "x".repeat(32 << 10);
    let repeat = |n| {
        pure(&[]).compute(
            &format!(r#"(fn [s] (def x (get s "data")) [{}])"#, "x ".repeat(n)),
            &state(Value::String(chunk.clone())),
        )
    };
    assert_eq!(
        repeat(16).unwrap(),
        Value::Tuple(vec![Value::String(chunk.clone()); 16])
    );
    assert!(repeat(17).is_err());
    let shared = format!(
        "(fn [s] (def twice (fn [x] [x x])) {}1{})",
        "(twice ".repeat(45),
        ")".repeat(45)
    );
    assert!(run(&shared).is_err());
}

#[test]
fn pure_compute_supports_pure_stdlib_and_blocks_impure_helpers() {
    let expr = r#"(fn [s]
        (def xs (get s "data"))
        (def ordered (sorted xs))
        (def freqs (frequencies xs))
        (def grouped (group-by even? xs))
        {"sorted" (freeze ordered)
         "min" (apply min xs)
         "max" (apply max xs)
         "head" (take 2 ordered)
         "tail" (drop 2 ordered)
         "freq2" (get freqs 2)
         "evens" (length (get grouped true))
         "fmt" (string/format "%d-%d" (first ordered) (last ordered))
         "peg" (first (peg/match '(capture (some :d)) "77px"))})"#;
    let result = pure(&[])
        .compute(
            expr,
            &state(Value::Tuple(vec![
                Value::I64(3),
                Value::I64(1),
                Value::I64(2),
                Value::I64(2),
            ])),
        )
        .unwrap();
    let Value::Struct(entries) = result else {
        panic!("expected struct: {result:?}");
    };
    let get = |k: &str| {
        entries
            .iter()
            .find(|(key, _)| key == &Key::String(k.into()))
            .map(|(_, v)| v)
            .unwrap()
    };
    assert_eq!(
        get("sorted"),
        &Value::Tuple(vec![
            Value::I64(1),
            Value::I64(2),
            Value::I64(2),
            Value::I64(3)
        ])
    );
    assert_eq!(get("min"), &Value::I64(1));
    assert_eq!(get("max"), &Value::I64(3));
    assert_eq!(
        get("head"),
        &Value::Tuple(vec![Value::I64(1), Value::I64(2)])
    );
    assert_eq!(
        get("tail"),
        &Value::Tuple(vec![Value::I64(2), Value::I64(3)])
    );
    assert_eq!(get("freq2"), &Value::I64(2));
    assert_eq!(get("evens"), &Value::I64(2));
    assert_eq!(get("fmt"), &Value::String("1-3".into()));
    assert_eq!(get("peg"), &Value::String("77".into()));

    for blocked in [
        "(fn [s] (os/clock))",
        "(fn [s] (os/execute [\"true\"]))",
        "(fn [s] (os/getenv \"PATH\"))",
        "(fn [s] (file/open \"/dev/null\" :r))",
        "(fn [s] (file/read stdin :all))",
        "(fn [s] (net/connect \"127.0.0.1\" 80))",
        "(fn [s] (ev/sleep 0))",
        "(fn [s] (ffi/call))",
        "(fn [s] (eval '(+ 1 2)))",
        "(fn [s] (eval-string \"1\"))",
        "(fn [s] (compile '1))",
        "(fn [s] (asm {}))",
        "(fn [s] (defmacro m [] 1) (m))",
        "(fn [s] (macex '(+ 1 2)))",
        "(fn [s] (slurp \"/dev/null\"))",
        "(fn [s] (spit \"/tmp/cant-pure-test\" \"x\"))",
        "(fn [s] (print 1) 1)",
        "(fn [s] (printf \"%d\" 1) 1)",
        "(fn [s] (pp 1) 1)",
        "(fn [s] (require \"x\"))",
        "(fn [s] (import x))",
        "(fn [s] (use x))",
        "(fn [s] (dofile \"/dev/null\"))",
        "(fn [s] (sandbox :all))",
        "(fn [s] (math/random))",
        "(fn [s] (math/seedrandom 1))",
        "(fn [s] (defglobal 'x 1))",
        "(fn [s] (varglobal 'x 1))",
        "(fn [s] (cli-main))",
        "(fn [s] (filewatch/new (ev/chan)))",
        "(fn [s] (return :a 1))",
        "(fn [s] (describe s))",
        "(fn [s] (getproto s))",
        "(fn [s] (struct/proto-flatten s))",
        "(fn [s] (array/weak 1))",
        "(fn [s] (table/weak 1))",
        "(fn [s] (table/weak-keys 1))",
        "(fn [s] (table/weak-values 1))",
        "(fn [s] default-peg-grammar)",
    ] {
        assert!(run(blocked).is_err(), "{blocked} must fail in Mode::Pure");
    }
}
