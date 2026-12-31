//! Generate declarations from the same checked calls used for dispatch. No
//! interpreter, provider text, or lookup of live guest objects in this module.
#[cfg(test)]
mod tests;
mod types;

use crate::{binding, sdk_path, Call, MontyBinding, Type};
use cant_host::{capabilities::register_builtin_capabilities, capability::CapabilityCatalog};
use std::{collections::BTreeMap, fmt::Write};
use types::Target;
pub use types::{bank, hint, record_bank, Bank, Field};

fn builtins() -> Vec<MontyBinding> {
    let catalog = CapabilityCatalog::new();
    register_builtin_capabilities(&catalog);
    binding::project(&catalog.metas())
}

/// Compact discovery form. Keep parameter refinements in the stubs, not
/// duplicated in every descriptor and every tool description.
pub fn signature(name: &str, call: &Call, result: &Type) -> String {
    declaration(name, call, result, Target::Display)
}

fn declaration(name: &str, call: &Call, result: &Type, target: Target) -> String {
    let mut args = Vec::new();
    if target != Target::Display {
        args.push("self".into());
    }
    let param = |name: &str, ty: &Type, required: bool| {
        let mut arg = name.to_owned();
        if target != Target::Display {
            write!(arg, ": {}", target.hint(ty)).unwrap();
        }
        if !required {
            arg.push_str(match target {
                Target::Runtime => " = _missing",
                Target::Stub => " = ...",
                _ => "=...",
            });
        }
        arg
    };
    match call {
        Call::Single { ty } => {
            args.push(param("value", ty, true));
            args.push("/".into());
        }
        Call::Spread {} => args.push(param("*args", &Type::Json, true)),
        Call::Argv { fields } | Call::Object { fields, .. } => {
            let positional = match call {
                Call::Object { positional, .. } => *positional,
                _ => 1,
            };
            for (i, field) in fields.iter().enumerate() {
                if i == positional {
                    args.push("*".into());
                }
                args.push(param(&field.keyword, &field.ty, field.required));
            }
        }
    }
    format!("{name}({}) -> {}", args.join(", "), target.hint(result))
}

fn check_size(out: &str) -> Result<(), String> {
    if out.len() > cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES {
        return Err("Generated Monty source too large".into());
    }
    Ok(())
}

/// Group by checked public path, retaining the *caller's* route indices.
/// Namespace classes have private numeric names (no PascalCase collisions).
#[derive(Default)]
struct Namespace<'a> {
    children: BTreeMap<String, Namespace<'a>>,
    methods: BTreeMap<String, (usize, &'a MontyBinding)>,
}

impl<'a> Namespace<'a> {
    fn tree(bindings: &[&'a MontyBinding]) -> Result<Self, String> {
        if bindings.len() > 4096 {
            return Err("Too many Monty bindings".into());
        }
        let mut tree = Self::default();
        for (index, &binding) in bindings.iter().enumerate() {
            binding.validate(matches!(binding.call, Call::Spread {}))?;
            let mut path = sdk_path(&binding.path);
            if !(2..=8).contains(&path.len()) {
                return Err("Invalid Monty namespace depth".into());
            }
            let name = path.pop().unwrap();
            let mut node = &mut tree;
            for part in path {
                if node.methods.contains_key(&part) {
                    return Err("Monty method used as namespace".into());
                }
                node = node.children.entry(part).or_default();
            }
            if node.children.contains_key(&name)
                || node.methods.insert(name, (index, binding)).is_some()
            {
                return Err("Duplicate Monty method or namespace".into());
            }
        }
        Ok(tree)
    }

    fn emit(&self, out: &mut String, target: Target, serial: &mut usize) -> Result<String, String> {
        let mut members = String::new();
        let stub = target == Target::Stub;
        let indent = if stub { "" } else { "    " };
        for (name, child) in &self.children {
            let class = child.emit(out, target, serial)?;
            if stub {
                writeln!(members, "    {name}: {class}").unwrap();
            } else {
                writeln!(members, "        {name} = {class}()").unwrap();
            }
        }
        *serial += 1;
        let class = format!("_Namespace{serial}");
        if !stub {
            out.push_str("    @_dataclass(frozen=True)\n");
        }
        writeln!(out, "{indent}class {class}:").unwrap();
        out.push_str(&members);
        if members.is_empty() && self.methods.is_empty() {
            out.push_str("        pass\n");
        }
        for (name, (index, b)) in &self.methods {
            let decl = declaration(name, &b.call, &b.result, target);
            write!(out, "{indent}    def {decl}:").unwrap();
            if stub {
                out.push_str(" ...\n");
            } else {
                out.push('\n');
                let args = match &b.call {
                    Call::Single { .. } => "value",
                    Call::Spread {} => "*args",
                    Call::Object { fields, .. } | Call::Argv { fields } => {
                        out.push_str("            _kw = {}\n");
                        for field in fields {
                            let k = &field.keyword;
                            if !field.required {
                                writeln!(out, "            if {k} is not _missing:").unwrap();
                                out.push_str("    ");
                            }
                            writeln!(out, "            _kw['{k}'] = {k}").unwrap();
                        }
                        "**_kw"
                    }
                };
                writeln!(out, "            return _restore(_calls[{index}]({args}))").unwrap();
            }
            check_size(out)?;
        }
        check_size(out)?;
        Ok(class)
    }
}

/// Fresh closure cells retain the exact routes and decoder even after another
/// refresh or a guest global assignment.
/// Monty evaluates method annotations in globals on *each* explicit access;
/// reserved `_cant_types` and `_cant_literal` never participate in dispatch.
/// The caller publishes `_cant_root` only into slots it still owns.
pub fn namespace(bindings: &[&MontyBinding]) -> Result<String, String> {
    let tree = Namespace::tree(bindings)?;
    if tree.children.len() > 1 {
        return Err("Expected one Monty namespace".into());
    }
    let root = tree.children.values().next().unwrap_or(&tree);
    let mut out = String::from(
        r#"from typing import Literal as _cant_literal
def _cant_make(_calls, _restore, _missing):
    from dataclasses import dataclass as _dataclass
"#,
    );
    let class = root.emit(&mut out, Target::Runtime, &mut 0)?;
    writeln!(
        out,
        "    return {class}()\n_cant_root = _cant_make(_cant_calls, _cant_restore, [])"
    )
    .unwrap();
    check_size(&out)?;
    Ok(out)
}

/// Offline superset; the live catalog, not the stub, grants call authority.
pub fn builtin_stub() -> Result<String, String> {
    let bindings = builtins();
    let mut out = types::stub(&bindings)?;
    let tree = Namespace::tree(&bindings.iter().collect::<Vec<_>>())?;
    let mut serial = 0;
    for (root, ns) in tree.children {
        let class = ns.emit(&mut out, Target::Stub, &mut serial)?;
        writeln!(out, "{root}: {class}\n").unwrap();
    }
    out.push_str(
        r#"class _Inputs:
    def __getitem__(self, key: str, /) -> str: ...
class _Results:
    def get(self, n: int) -> object: ...
    def last(self) -> object: ...
    def list(self) -> _b.list[dict[str, JsonValue]]: ...
inputs: _Inputs
results: _Results
def to_wire(value: object) -> JsonValue: ...
"#,
    );
    check_size(&out)?;
    Ok(out)
}
