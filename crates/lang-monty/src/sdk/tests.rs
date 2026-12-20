use super::*;
use cant_host::capability::{Arguments, CapabilityMeta};
use serde_json::json;

#[test]
fn declarations_agree_across_the_builtin_catalog() {
    let stub = builtin_stub().unwrap();
    assert_eq!(stub, builtin_stub().unwrap());
    let bank = bank().unwrap();
    assert!(stub.len() < 128 * 1024);
    for name in bank.records.keys() {
        let header = format!("@dataclass(frozen=True)\nclass {name}:\n");
        assert!(bank.module.contains(&header) && stub.contains(&header));
        assert!(bank
            .samples
            .contains(&format!("object.__new__(_cant_bank.{name})")));
    }
    let all = builtins();
    let mut groups = BTreeMap::new();
    for b in &all {
        let (root, leaf) = b.name.split_once('.').unwrap();
        groups.entry(root).or_insert_with(Vec::new).push(b);
        assert_eq!(b.signature, signature(&b.name, &b.call, &b.result));
        let decl = declaration(leaf, &b.call, &b.result, Target::Stub);
        assert!(stub.contains(&format!("def {decl}: ...")), "{}", b.name);
    }
    for (name, bindings) in groups {
        let runtime = namespace(&bindings).unwrap();
        assert_eq!(runtime, namespace(&bindings).unwrap());
        assert!(stub.contains(&format!("\n{name}: _Namespace")));
        for (i, b) in bindings.iter().enumerate() {
            assert!(
                runtime.contains(&format!("_restore(_calls[{i}](")),
                "{}",
                b.name
            );
        }
    }
    for expected in [
        "SessionId = NewType(\"SessionId\", str)",
        "RUNNING: ClassVar[Literal[\"running\"]]",
        "next_offset: int | None",
        "def run(self, argv: _b.list[str], *",
        "def get(self, n: int)",
        "def last(self)",
        "def to_wire(value: object) -> JsonValue",
    ] {
        assert!(stub.contains(expected), "{expected}");
    }
    assert!(bank.module.contains("SessionId = str"));
    assert!(bank.module.contains("RUNNING = \"running\""));
    assert!(!bank.module.contains("NewType"));
}

fn demo(path: &[&str], args: Arguments) -> MontyBinding {
    binding::project(&[CapabilityMeta {
        api_path: path.iter().copied().map(String::from).collect(),
        tool_name: "demo".into(),
        description: "def bad(): raise Exception()".into(),
        result_schema: json!({}),
        params_schema: json!({}),
        arguments: args,
    }])
    .pop()
    .unwrap()
}

#[test]
fn nested_namespaces_keep_caller_route_order_and_reject_ambiguous_paths() {
    let z = demo(&["demo", "z"], Arguments::Spread);
    let a = demo(&["demo", "inner", "a"], Arguments::Inferred);
    let inner = demo(&["demo", "inner"], Arguments::Inferred);
    let source = namespace(&[&z, &a]).unwrap();
    assert!(source.contains("_restore(_calls[0](*args))"));
    assert!(source.contains("_restore(_calls[1](value))"));
    assert!(source.contains("inner = _Namespace"));
    assert!(!source.contains("def bad"));
    assert!(namespace(&[&a, &inner]).is_err());
    assert!(namespace(&[&inner, &a]).is_err());
    assert!(namespace(&[&a, &a]).is_err());
    assert!(namespace(&[&a, &demo(&["other"], Arguments::Inferred)]).is_err());
    assert!(namespace(&vec![&a; 4097]).is_err());
    assert!(!namespace(&[]).unwrap().contains("_calls["));
}

#[test]
fn declarations_never_use_unchecked_descriptor_text() {
    let b = builtins()
        .into_iter()
        .find(|b| b.name == "files.read")
        .unwrap();
    let source = namespace(&[&b]).unwrap();
    assert!(source.contains("if limit is not _missing:"));
    assert!(!source.contains("limit is not None"));
    for key in [
        "/name",
        "/signature",
        "/path/1",
        "/call/fields/0/keyword",
        "/result/record/name",
    ] {
        let mut raw = json!(b);
        *raw.pointer_mut(key).unwrap() = json!("bad()\nclass Injected:");
        let forged = serde_json::from_value(raw).unwrap();
        assert!(namespace(&[&forged]).is_err(), "{key}");
    }
}
