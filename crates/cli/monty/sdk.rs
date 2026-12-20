//! One trusted SDK slice. No descriptor or user text is interpolated in code.
use crate::vm::Vm;
use monty_types::{ModuleFile, MontyObject, NamedValues};
use std::io;

// (Python field, wire field, annotation). Only nextOffset may be absent.
pub const FILE_READ: &[(&str, &str, &str)] = &[
    ("text", "text", "str"),
    ("complete", "complete", "bool"),
    ("coverage_complete", "coverageComplete", "bool"),
    ("start_line", "startLine", "int"),
    ("end_line", "endLine", "int"),
    ("total_lines", "totalLines", "int"),
    ("total_bytes", "totalBytes", "int"),
    ("sha256", "sha256", "str"),
    ("next_offset", "nextOffset", "int | None"),
];

fn record() -> String {
    let mut source = String::from(
        "from dataclasses import dataclass\n@dataclass(frozen=True)\nclass FileRead:\n",
    );
    for (name, _, ty) in FILE_READ {
        source.push_str(&format!("    {name}: {ty}\n"));
    }
    source
}

pub fn install(vm: &mut Vm) -> io::Result<MontyObject> {
    use monty_types::unstable::{child, node, MontyNode};
    // Bare sandbox classes export as repr strings; an instance carries the
    // original class UUID. This happens before any guest code can run.
    let sample = vm.definitions(
        "import cant as _cant_sdk\nobject.__new__(_cant_sdk.FileRead)",
        NamedValues::new(),
        Some(ModuleFile {
            path: "/cant.py".into(),
            source: record(),
        }),
    )?;
    match node(sample.as_ref()) {
        MontyNode::ClassInstance { class_type, .. } => {
            Ok(child(sample.as_ref(), *class_type).to_owned())
        }
        _ => Err(io::Error::other("Invalid SDK class")),
    }
}

// The current binding descriptor carries types but not numeric bounds. A
// negative integer would otherwise look like an omitted option to the host.
pub fn check_read(args: &serde_json::Value) -> Result<(), &'static str> {
    if args
        .get("offset")
        .is_some_and(|n| n.as_u64().unwrap_or(0) < 1)
    {
        return Err("offset must be >= 1");
    }
    if args
        .get("limit")
        .is_some_and(|n| !(1..=2000).contains(&n.as_u64().unwrap_or(0)))
    {
        return Err("limit must be between 1 and 2000");
    }
    Ok(())
}

const READ: &str = "read(self, path: str, *, limit: int = ..., offset: int = ...)";

// Each bound method closes over the route it was issued, not a global the
// user or the next catalog can rebind. Never call a guest-supplied factory.
pub fn bind(vm: &mut Vm, route: &str, prebind: bool) -> io::Result<()> {
    let mut args = NamedValues::new();
    args.push("_cant_read", MontyObject::function(route, None));
    let mut source = format!(
        r#"import cant as _cant_sdk
from dataclasses import dataclass as _cant_dataclass
@_cant_dataclass(frozen=True)
class _cant_Files:
    _call: object
    _record: object
    def {READ} -> _cant_sdk.FileRead:
        options = {{}}
        if limit is not ...:
            options['limit'] = limit
        if offset is not ...:
            options['offset'] = offset
        data = self._call(path, **options)
        return self._record(
"#
    );
    for (_, key, _) in FILE_READ {
        let expr = if *key == "nextOffset" {
            format!("data.get('{key}')")
        } else {
            format!("data['{key}']")
        };
        source.push_str(&format!("            {expr},\n"));
    }
    source.push_str("        )\n_cant_sdk.files = _cant_Files(_cant_read, _cant_sdk.FileRead)\n");
    if prebind {
        source.push_str("files = _cant_sdk.files\n");
    }
    vm.isolated(&source, args)?;
    Ok(())
}

#[test]
fn stub_and_runtime_share_the_record_and_method_declarations() {
    let stub = monty_types::ModuleStub::new(
        "cant",
        format!(
            "{}\nclass _Files:\n    def {READ} -> FileRead: ...\nfiles: _Files\n",
            record()
        ),
    )
    .unwrap();
    ruff_python_parser::parse_module(stub.source()).unwrap();
}
