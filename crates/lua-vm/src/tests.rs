use super::*;
use serde_json::json;

fn done(s: Step) -> Value {
    match s {
        Step::Complete { result, .. } => result.value.expect("structured"),
        other => panic!("{other:?}"),
    }
}
fn run(v: &mut Vm, s: &str) -> Value {
    done(v.eval(s).unwrap())
}
fn failed(s: Step) -> String {
    match s {
        Step::Failed { message, .. } => message,
        other => panic!("{other:?}"),
    }
}
fn cold(vm: &mut Vm) -> Vm {
    let mut next = Vm::new().unwrap();
    next.restore(&vm.snapshot().unwrap()).unwrap();
    next
}
#[test]
fn shared_cells_and_recursive_closures() {
    let mut v = Vm::new().unwrap();
    run(
        &mut v,
        "local n=0; function inc() n=n+1; return n end; function get() return n end; inc()",
    );
    run(
        &mut v,
        "local f; f=function(n) if n==0 then return get() end return f(n-1) end; recur=f",
    );
    let mut v = cold(&mut v);
    assert_eq!(run(&mut v, "inc()"), 2);
    assert_eq!(run(&mut v, "get()"), 2);
    assert_eq!(run(&mut v, "recur(10)"), 2);
}
#[test]
fn tables_sentinels_binary_and_inspection() {
    let mut v = Vm::new().unwrap();
    run(
        &mut v,
        r#"x={}; x.self=x; x[x]=x; alias=x; mt={__index={answer=42},__mode='k'}; setmetatable(x,mt)
        data={a=cant.null,b=json.array({}),c={}}; more={math.maxinteger, -0.0, '\0\255', string.sub, _G}"#,
    );
    let items = v.inspect().unwrap();
    assert_eq!(
        items.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
        ["alias", "data", "more", "mt", "x"]
    );
    assert!(items[0].approx_bytes > 10);
    let mut v = cold(&mut v);
    assert_eq!(
        run(
            &mut v,
            "x[x]==alias and x.self==x and getmetatable(x)==mt and mt.__mode=='k' and x.answer==42"
        ),
        true
    );
    assert_eq!(
        run(
            &mut v,
            r#"more[1]==math.maxinteger and 1/more[2]==-math.huge and more[3]=='\0\255' and more[4]==string.sub and more[5]==_G"#
        ),
        true
    );
    assert_eq!(
        run(&mut v, "json.encode(data)"),
        r#"{"a":null,"b":[],"c":{}}"#
    );
    assert_eq!(
        run(
            &mut v,
            "json.decode(json.encode(data)).a == json.null and json.null == cant.null"
        ),
        true
    );
    failed(v.eval("json.encode({1,a=2})").unwrap());
}
#[test]
fn sandbox_and_budgets() {
    let mut v = Vm::with_heap_limit(512 << 10).unwrap();
    assert_eq!(
        run(
            &mut v,
            "not (io or os or debug or package or dofile or loadfile or require)"
        ),
        true
    );
    assert_eq!(
        run(
            &mut v,
            r#"load('\27Lua...')==nil and load(string.dump(function() end))==nil"#
        ),
        true
    );
    assert_eq!(run(&mut v, "load('return x',nil,'t',{x=3})()"), 3);
    for src in [
        "load('','x','b')",
        "string.sub=3",
        "rawset(_G,'io',{})",
        "setmetatable({}, {__gc=print})",
    ] {
        failed(v.eval(src).unwrap());
    }
    let flag = v.cancel_handle();
    let signal = flag.clone();
    let t = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        signal.cancel();
    });
    assert!(failed(v.eval("while true do end").unwrap()).contains("cancelled"));
    t.join().unwrap();
    flag.reset();
    assert!(failed(v.eval("local a={}; while true do a[#a+1]={} end").unwrap()).contains("memory"));
    assert_eq!(run(&mut v, "1+1"), 2);
}
const FILES: &[Binding<'_>] = &[
    Binding {
        name: "files.read",
        path: "files.read",
    },
    Binding {
        name: "files.info",
        path: "files.stat",
    },
];
#[test]
fn calls_retire_on_next_turn_and_cold_restore() {
    let mut v = Vm::new().unwrap();
    v.install(FILES).unwrap();
    run(
        &mut v,
        "saved=files.read; old=files; function f(p) return files.read({path=p}) end",
    );
    for _ in 0..2 {
        assert!(failed(v.eval("saved({})").unwrap()).contains("retired-tool"));
        assert!(failed(v.eval("old.read({})").unwrap()).contains("retired-tool"));
        assert_eq!(
            v.eval("print('go'); return f('demo')").unwrap(),
            Step::Call {
                path: "files.read".into(),
                args: json!({"path":"demo"}),
                console: "go\n".into()
            }
        );
        assert!(matches!(v.snapshot(), Err(SaveIssue::Busy)));
        assert!(v.eval("1").is_err());
        assert_eq!(
            done(v.resume(&json!([1, null, []])).unwrap()),
            json!([1, null, []])
        );
        assert!(
            matches!(v.eval("files.info()").unwrap(),Step::Call{path,..} if path=="files.stat")
        );
        assert!(failed(v.deny("Permission", "no").unwrap()).contains("Permission: no"));
        failed(v.eval("files.read = print").unwrap());
        failed(v.eval("rawset(files,'read',print)").unwrap());
        failed(v.eval("files.read({1,a=true})").unwrap());
        v = cold(&mut v);
        v.install(FILES).unwrap();
    }
    v.install(&[]).unwrap();
    failed(v.eval("f('x')").unwrap());
}
#[test]
fn imported_module_owns_its_root_but_not_its_alias_after_restore() {
    let mut v = Vm::new().unwrap();
    v.set_modules(&[Module {
        name: "card",
        source: "return {label=function() return 42 end}",
        provenance: "repo:demo",
    }])
    .unwrap();
    run(&mut v, "alias=cant.import('card')");
    let image = v.snapshot().unwrap();
    let mut v = Vm::new().unwrap();
    v.install(&[Binding {
        name: "card.open",
        path: "card.open",
    }])
    .unwrap();
    v.restore(&image).unwrap();
    let items = v.inspect().unwrap();
    assert_eq!(items[0].name, "alias");
    assert!(items[0].module.is_none());
    assert_eq!(items[1].name, "card");
    assert_eq!(items[1].module.as_ref().unwrap().exports, ["label"]);
    assert_eq!(
        run(
            &mut v,
            "assert(not pcall(cant.import,'alias')); return card.label()"
        ),
        42
    );
    run(&mut v, "card=nil");
    assert_eq!(
        run(&mut v, "type(card.open)=='function' and alias.label()==42"),
        true
    );
}
#[test]
fn unsupported_and_limits_leave_workspace_usable() {
    let mut v = Vm::new().unwrap();
    for value in ["coroutine.create(function() end)", "string.gmatch('s','.')"] {
        run(&mut v, &format!("bad={value}"));
        assert!(matches!(v.snapshot(),Err(SaveIssue::Unsupported{binding,..}) if binding=="bad"));
        assert_eq!(run(&mut v, "bad=nil; return 42"), 42);
    }
    run(&mut v, "x={{function() return 5 end}}");
    let image = v.snapshot().unwrap();
    let d = SnapshotLimits::default();
    for (limits, issue) in [
        (
            SnapshotLimits {
                max_image_bytes: 40,
                ..d
            },
            SaveIssue::LimitBytes,
        ),
        (SnapshotLimits { max_nodes: 1, ..d }, SaveIssue::LimitNodes),
        (SnapshotLimits { max_slots: 1, ..d }, SaveIssue::LimitSlots),
        (SnapshotLimits { max_depth: 1, ..d }, SaveIssue::LimitDepth),
        (SnapshotLimits { max_defs: 0, ..d }, SaveIssue::LimitDefs),
    ] {
        assert_eq!(v.snapshot_with_limits(limits).err(), Some(issue));
        assert_eq!(
            v.restore_with_limits(&image, limits).err(),
            v.snapshot_with_limits(limits).err()
        );
        assert_eq!(run(&mut v, "x[1][1]()"), 5);
    }
}
#[test]
fn strict_json_literals_and_log_capture() {
    let mut v = Vm::new().unwrap();
    for s in [
        "{1,x=1}",
        "{[2]=1}",
        "function() end",
        "0/0",
        "math.huge",
        "9007199254740992",
        "-9007199254740992",
        "string.rep('x',1<<20)",
        "local t={};t[1]=t;return t",
        r#"'\255'"#,
    ] {
        failed(v.eval_json(s).unwrap());
    }
    for name in [
        "", "a\0b", "inputs", "json", "cant", "_ENV", "_G", "math", "tools", "modules",
    ] {
        assert!(v.define_binding(name, &json!(0)).is_err());
    }
    v.define_binding("data", &json!({"a":[null,[],{},1.25]}))
        .unwrap();
    assert_eq!(
        done(v.eval_json("data.a").unwrap()),
        json!([null, [], {}, 1.25])
    );
    assert_eq!(
        done(
            v.eval_with_inputs("inputs.x", &json!({"x":"a\0b"}))
                .unwrap()
        ),
        "a\0b"
    );
    assert_eq!(run(&mut v, "inputs.x==nil"), true);
    assert!(
        matches!(v.eval("math.maxinteger").unwrap(),Step::Complete{result,..} if result.value.is_none() && result.preview==i64::MAX.to_string())
    );
    assert_eq!(
        done(
            v.eval_json_with_inputs("inputs.x", &json!({"x":1}))
                .unwrap()
        ),
        1
    );
    failed(v.eval_json(r#"string.rep('\0',200000)"#).unwrap());
    assert!(
        matches!(v.eval("print(string.rep('x',100000)); return function() end").unwrap(),Step::Complete{console,result,..} if console.len()==65536 && result.value.is_none())
    );
    // print() pretty-prints JSON tables, cant.null, non-JSON/cyclic tables,
    // while still respecting explicit __tostring metamethods.
    let Step::Complete { console, .. } = v
        .eval(
            r#"
            print({a = 1, b = json.array({}), c = cant.null}, cant.null)
            local cyc = {name = "loop", fn = function() end}
            cyc.self = cyc
            print(cyc)
            local custom = setmetatable({}, {__tostring = function() return "custom-repr" end})
            print(custom)
            "#,
        )
        .unwrap()
    else {
        panic!("expected complete");
    };
    let lines: Vec<&str> = console.lines().collect();
    assert_eq!(lines.len(), 3, "console: {console:?}");
    let first: Vec<&str> = lines[0].split('\t').collect();
    assert_eq!(first.len(), 2);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(first[0]).unwrap(),
        json!({"a": 1, "b": [], "c": null})
    );
    assert_eq!(first[1], "null");
    assert!(
        lines[1].contains("<cycle>"),
        "expected cycle marker: {}",
        lines[1]
    );
    assert!(
        lines[1].contains("<function>"),
        "expected function marker: {}",
        lines[1]
    );
    assert!(
        !lines[1].contains("table: 0x"),
        "unexpected raw pointer: {}",
        lines[1]
    );
    assert_eq!(lines[2], "custom-repr");
}
const MOUNTS: &[Mount<'_>] = &[Mount {
    name: "util",
    exports: &["twice", "read"],
    source: "local resolve=...;return {twice=function(x) return x*2 end,read=function(p) return resolve('files.read')({path=p}) end}",
}];
#[test]
fn preludes_and_room_computation() {
    Vm::check_prelude(MOUNTS).unwrap();
    for src in [
        "return {}",
        "error('oops')",
        "return {twice=1,read=2}",
        "while true do end",
    ] {
        assert!(
            Vm::check_prelude(&[Mount {
                source: src,
                ..MOUNTS[0]
            }])
            .is_err()
        );
    }
    let mut v = Vm::new().unwrap();
    v.install_mounts(MOUNTS, Mode::Live).unwrap();
    run(&mut v, "alias=util; twice=util.twice");
    let image = v.snapshot().unwrap();
    let mut v = Vm::new().unwrap();
    assert!(v.restore(&image).is_err());
    v.install_mounts(MOUNTS, Mode::Live).unwrap();
    v.restore(&image).unwrap();
    assert_eq!(
        run(&mut v, "twice(3)==6 and alias==util and twice==util.twice"),
        true
    );
    failed(v.eval("util.twice=1").unwrap());
    v.install(FILES).unwrap();
    assert!(matches!(
        v.eval("util.read('demo')").unwrap(),
        Step::Call { .. }
    ));
    assert_eq!(done(v.resume(&json!(3)).unwrap()), 3);
    let pure = || {
        let mut v = Vm::new().unwrap();
        v.install_mounts(MOUNTS, Mode::Pure).unwrap();
        v
    };
    assert_eq!(
        pure()
            .room_compute(
                "function(s) return {x=util.twice(s.n)} end",
                &json!({"n":4})
            )
            .unwrap(),
        json!({"x":8})
    );
    assert!(
        pure()
            .room_compute("function(s) pcall(util.read,'x'); return s end", &json!({}))
            .is_err()
    );
}

#[test]
fn yield_is_not_a_dispatch_and_replies_can_chain() {
    let mut vm = Vm::new().unwrap();
    vm.install(FILES).unwrap();
    failed(vm.eval("coroutine.yield('files.read',{})").unwrap());
    let step=vm.eval_json("local ok,why=pcall(files.read,{}); if ok then return nil end; return files.info({why=why})").unwrap();
    assert!(matches!(step,Step::Call{path,..} if path=="files.read"));
    assert!(
        matches!(vm.deny("test","denied").unwrap(),Step::Call{path,args,..} if path=="files.stat" && args==json!({"why":"test: denied"}))
    );
    assert_eq!(done(vm.resume(&json!(false)).unwrap()), false);
    assert!(vm.resume(&Value::Null).is_err());
}
#[test]
fn cancellation_escapes_guest_pcall() {
    let mut vm = Vm::new().unwrap();
    let flag = vm.cancel_handle();
    let job = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(10));
        flag.cancel();
    });
    assert!(
        failed(
            vm.eval("while true do pcall(function() while true do end end) end")
                .unwrap()
        )
        .contains("cancelled")
    );
    job.join().unwrap();
}
