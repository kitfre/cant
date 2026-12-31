use crate::{identifier, Call, MontyBinding, Type};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
};

#[derive(Clone, Debug)]
pub struct Field {
    pub name: String,
    pub wire: String,
    pub required: bool,
    pub ty: Type,
}

/// The sample tuple follows `records` key order. Fields always follow the
/// semantic descriptor, including optional fields in the middle of a record.
pub struct Bank {
    pub module: String,
    pub public: String,
    pub samples: String,
    pub records: BTreeMap<String, Vec<Field>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Target {
    Display,
    Stub,
    Bank,
    Runtime,
}

pub fn hint(ty: &Type) -> String {
    Target::Display.hint(ty)
}

impl Target {
    pub(super) fn hint(self, ty: &Type) -> String {
        let builtin = |name: &str| match self {
            Self::Runtime => format!("_cant_types['{name}']"),
            // Many namespaces themselves have a `list` method.
            Self::Stub if name == "list" => "_b.list".to_owned(),
            _ => name.to_owned(),
        };
        match ty {
            Type::Json if matches!(self, Self::Runtime | Self::Bank) => builtin("object"),
            Type::Json => "JsonValue".into(),
            Type::Null => "None".into(),
            Type::Bool => builtin("bool"),
            Type::Integer(_) => builtin("int"),
            Type::Number(_) => builtin("float"),
            Type::String => builtin("str"),
            Type::Id(_) if self == Self::Runtime => builtin("str"),
            Type::Id(id) => id.name().into(),
            Type::Choice { values, .. } => {
                let literal = if self == Self::Runtime {
                    "_cant_literal"
                } else {
                    "Literal"
                };
                let choices = values
                    .iter()
                    .map(|s| serde_json::json!(s).to_string())
                    .collect::<Vec<_>>();
                format!("{literal}[{}]", choices.join(", "))
            }
            Type::List { item, .. } => format!("{}[{}]", builtin("list"), self.hint(item)),
            Type::Map(item) => format!(
                "{}[{}, {}]",
                builtin("dict"),
                builtin("str"),
                self.hint(item)
            ),
            Type::Record { name, .. } => builtin(name),
            Type::Union(variants) => variants
                .iter()
                .map(|t| self.hint(t))
                .collect::<Vec<_>>()
                .join(" | "),
        }
    }
}

// Only the local builtin catalog can define classes or named choices. Walk
// children first so dataclass decoration never needs forward resolution.
#[derive(Default)]
struct Names<'a> {
    types: BTreeMap<&'a str, &'a Type>,
    order: Vec<&'a str>,
}

impl<'a> Names<'a> {
    fn visit(&mut self, ty: &'a Type) -> Result<(), String> {
        let name = match ty {
            Type::List { item, .. } | Type::Map(item) => return self.visit(item),
            Type::Union(items) => return items.iter().try_for_each(|t| self.visit(t)),
            Type::Id(id) => id.name(),
            Type::Choice {
                name: Some(name), ..
            }
            | Type::Record { name, .. } => name,
            _ => return Ok(()),
        };
        if !name.as_bytes().first().is_some_and(u8::is_ascii_uppercase)
            || !name.bytes().all(|b| b.is_ascii_alphanumeric())
            || matches!(
                name,
                "True"
                    | "False"
                    | "None"
                    | "Literal"
                    | "JsonValue"
                    | "NewType"
                    | "TypeAlias"
                    | "ClassVar"
            )
        {
            return Err(format!("Invalid SDK type name {name}"));
        }
        if let Some(previous) = self.types.insert(name, ty) {
            if previous != ty {
                return Err(format!("Conflicting SDK type {name}"));
            }
            return Ok(());
        }
        if let Type::Record { fields, .. } = ty {
            for field in fields {
                self.visit(&field.ty)?;
            }
        }
        self.order.push(name);
        Ok(())
    }

    fn collect(bindings: &'a [MontyBinding]) -> Result<Self, String> {
        let mut names = Self::default();
        for b in bindings {
            names.visit(&b.result)?;
            match &b.call {
                Call::Object { fields, .. } | Call::Argv { fields } => {
                    for p in fields {
                        names.visit(&p.ty)?;
                    }
                }
                Call::Single { ty } => names.visit(ty)?,
                Call::Spread {} => (),
            }
        }
        Ok(names)
    }

    fn emit(
        &self,
        target: Target,
        out: &mut String,
        records: &mut BTreeMap<String, Vec<Field>>,
    ) -> Result<(), String> {
        let stub = target == Target::Stub;
        for &name in &self.order {
            let mut members = BTreeSet::new();
            let mut member = |wire: &str| {
                identifier(wire)
                    .filter(|s| members.insert(s.clone()))
                    .ok_or_else(|| format!("Invalid or duplicate SDK member in {name}"))
            };
            match self.types[name] {
                Type::Id(_) if stub => writeln!(out, "{name} = NewType(\"{name}\", str)").unwrap(),
                Type::Id(_) => writeln!(out, "{name} = str").unwrap(),
                Type::Choice { values, .. } => {
                    writeln!(out, "class {name}:").unwrap();
                    for value in values {
                        let constant = member(value)?.to_ascii_uppercase();
                        let literal = serde_json::json!(value);
                        if stub {
                            writeln!(out, "    {constant}: ClassVar[Literal[{literal}]]").unwrap();
                        } else {
                            writeln!(out, "    {constant} = {literal}").unwrap();
                        }
                    }
                }
                Type::Record { fields, .. } => {
                    writeln!(out, "@dataclass(frozen=True)\nclass {name}:").unwrap();
                    let mut layout = Vec::new();
                    for f in fields {
                        let attr = member(&f.wire)?;
                        let mut hint = target.hint(&f.ty);
                        if !f.required && f.ty.check(&serde_json::Value::Null).is_err() {
                            hint.push_str(" | None");
                        }
                        writeln!(out, "    {attr}: {hint}").unwrap();
                        if !stub {
                            layout.push(Field {
                                name: attr,
                                wire: f.wire.clone(),
                                required: f.required,
                                ty: f.ty.clone(),
                            });
                        }
                    }
                    if !stub {
                        records.insert(name.into(), layout);
                    }
                }
                _ => unreachable!("only nominal declarations are collected"),
            }
            out.push('\n');
        }
        Ok(())
    }
}

/// Generate once before the first submission, including initially hidden
/// builtin schemas. The cached module and its tuple retain the original classes
/// independently of assignments to the public `cant` module.
pub fn bank() -> Result<Bank, String> {
    let bindings = super::builtins();
    let names = Names::collect(&bindings)?;
    let mut module =
        String::from("from dataclasses import dataclass\nfrom typing import Literal\n\n");
    let mut records = BTreeMap::new();
    names.emit(Target::Bank, &mut module, &mut records)?;
    let exports = names.types.keys().copied().collect::<Vec<_>>().join(", ");
    let public = format!("from _cant_records import {exports}\n");
    let mut samples = String::from("import _cant_records as _cant_bank\n(\n");
    module.push_str("_roots = (\n");
    for name in records.keys() {
        writeln!(module, "    {name},").unwrap();
        writeln!(samples, "    object.__new__(_cant_bank.{name}),").unwrap();
    }
    module.push_str(")\n");
    samples.push_str(")\n");
    Ok(Bank {
        module,
        public,
        samples,
        records,
    })
}

/// Generate a standalone dataclass bank for stateless `EvalScript` caller schemas.
/// Returns an empty `Bank` when `types` contain no nominal record types.
pub fn record_bank(types: &[&Type]) -> Result<Bank, String> {
    let mut names = Names::default();
    for ty in types {
        names.visit(ty)?;
    }
    if names.order.is_empty() {
        return Ok(Bank {
            module: String::new(),
            public: String::new(),
            samples: String::new(),
            records: BTreeMap::new(),
        });
    }
    let mut module =
        String::from("from dataclasses import dataclass\nfrom typing import Literal\n\n");
    let mut records = BTreeMap::new();
    names.emit(Target::Bank, &mut module, &mut records)?;
    let mut samples = String::from("import _cant_script_records as _cant_script_bank\n(\n");
    module.push_str("_roots = (\n");
    for name in records.keys() {
        writeln!(module, "    {name},").unwrap();
        writeln!(samples, "    object.__new__(_cant_script_bank.{name}),").unwrap();
    }
    module.push_str(")\n");
    samples.push_str(")\n");
    Ok(Bank {
        module,
        public: String::new(),
        samples,
        records,
    })
}

pub(super) fn stub(bindings: &[MontyBinding]) -> Result<String, String> {
    let mut out = String::from(
        r#"import builtins as _b
from dataclasses import dataclass
from typing import ClassVar, Literal, NewType, TypeAlias

JsonValue: TypeAlias = bool | int | float | str | None | _b.list[JsonValue] | dict[str, JsonValue]

"#,
    );
    Names::collect(bindings)?.emit(Target::Stub, &mut out, &mut BTreeMap::new())?;
    Ok(out)
}
