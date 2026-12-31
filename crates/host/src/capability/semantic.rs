//! Guest-neutral projection of the subset of JSON Schema we understand. Wire
//! names are data; only our own registered schemas can introduce record types.
use super::{CapabilityCatalog, CapabilityMeta, Field};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::HashMap, sync::LazyLock};

mod names;
mod validation;
pub use names::Id;
pub use validation::{ArgumentError, ErrorKind};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub enum Type {
    Json,
    Null,
    Bool,
    Integer(Bounds),
    Number(Bounds),
    String,
    Id(Id),
    Choice {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        values: Vec<String>,
    },
    List {
        item: Box<Type>,
        bounds: Bounds,
    },
    Map(Box<Type>),
    Record {
        name: String,
        fields: Vec<RecordField>,
    },
    Union(Vec<Type>),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordField {
    pub wire: String,
    /// Presence and nullability are independent. Null is a type, not omission.
    pub required: bool,
    pub ty: Type,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bounds {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

// Both sides can reconstruct the same trusted vocabulary once. In particular,
// arbitrary adapter metadata never becomes executable class/field definitions.
static BUILTINS: LazyLock<HashMap<Vec<String>, (String, Type)>> = LazyLock::new(|| {
    let catalog = CapabilityCatalog::new();
    crate::capabilities::register_builtin_capabilities(&catalog);
    catalog
        .list()
        .into_iter()
        .map(|cap| {
            let m = cap.meta();
            let result = project(&m.result_schema, &m.public_name(), 0, true);
            (m.api_path.clone(), (m.result_key(), result))
        })
        .collect()
});

impl CapabilityMeta {
    /// Even a change to a schema we keep as raw JSON must retire an old route.
    pub fn result_key(&self) -> String {
        let mut hash = blake3::Hasher::new();
        serde_json::to_writer(&mut hash, &self.result_schema).expect("JSON value");
        hash.finalize().to_hex().to_string()
    }

    pub fn has_builtin_path(&self) -> bool {
        BUILTINS.contains_key(&self.api_path)
    }

    pub fn parameter_type(&self, field: &Field<'_>) -> Type {
        // call_shape deliberately doesn't apply constraints across alternatives.
        // In describe the two branches have separate, non-overlapping fields.
        let schema = if self.api_path == ["capabilities", "describe"] {
            self.params_schema["anyOf"]
                .as_array()
                .into_iter()
                .flatten()
                .find_map(|branch| branch["properties"].get(field.name))
                .unwrap_or(field.schema)
        } else {
            field.schema
        };
        let path = if self.has_builtin_path() {
            format!("{}.{}", self.public_name(), field.name)
        } else {
            String::new()
        };
        project(schema, &path, 0, false)
    }

    /// A lossless call under a schema budget still checks the declared outer
    /// container, not field-specific constraints we can no longer represent.
    pub fn shallow_type(&self) -> Type {
        match self.params_schema["type"].as_str() {
            Some("object") => Type::Map(Box::new(Type::Json)),
            Some("array") => Type::List {
                item: Box::new(Type::Json),
                bounds: Bounds::default(),
            },
            _ => Type::Json,
        }
    }

    pub fn single_type(&self) -> Type {
        let ty = project(&self.params_schema, "", 0, false);
        if ty.valid_parameter() {
            ty
        } else {
            Type::Json
        }
    }
}

impl Type {
    pub fn result(path: &[String], key: &str) -> &'static Self {
        BUILTINS
            .get(path)
            .filter(|(hash, _)| hash == key)
            .map_or(&Self::Json, |(_, ty)| ty)
    }
}

// Branch expansion is restricted to trusted results. For inputs descend only
// along items/additionalProperties; never expand hostile products of unions.
const MAX_DEPTH: usize = 12;
const MAX_CHOICES: usize = 64;

fn safe_choice(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn project(s: &Value, path: &str, depth: usize, output: bool) -> Type {
    if depth >= MAX_DEPTH {
        return Type::Json;
    }
    if output {
        if let Some(variants) = s["oneOf"].as_array() {
            return Type::Union(
                variants
                    .iter()
                    .enumerate()
                    .map(|(i, v)| project(v, &format!("{path}|{i}"), depth + 1, true))
                    .collect(),
            );
        }
    }
    if let Some(types) = s["type"].as_array() {
        if types.is_empty() || types.len() > 7 {
            return Type::Json;
        }
        let mut variants = Vec::new();
        for (i, value) in types.iter().enumerate() {
            if types[..i].contains(value) {
                return Type::Json;
            }
            let ty = typed(value.as_str().unwrap_or(""), s, path, depth, output);
            if ty == Type::Json {
                return Type::Json;
            }
            variants.push(ty);
        }
        variants.sort_by_key(|v| *v == Type::Null);
        return if variants.len() == 1 {
            variants.remove(0)
        } else {
            Type::Union(variants)
        };
    }
    typed(s["type"].as_str().unwrap_or(""), s, path, depth, output)
}

fn typed(t: &str, s: &Value, path: &str, depth: usize, output: bool) -> Type {
    // Never round a large integer constraint into a different contract.
    // Outside the exact integer range leave that comparison to the provider.
    let bound = |key: &str| s[key].as_f64().filter(|x| x.abs() < (1u64 << 53) as f64);
    let bounds = |min, max| Bounds {
        min: bound(min),
        max: bound(max),
    };
    let child = |v: &Value, path: &str| project(v, path, depth + 1, output);
    match t {
        "null" => Type::Null,
        "boolean" => Type::Bool,
        "integer" => Type::Integer(bounds("minimum", "maximum")),
        "number" => Type::Number(bounds("minimum", "maximum")),
        "string" => {
            if let Some(values) = s["enum"]
                .as_array()
                .filter(|vs| !vs.is_empty() && vs.len() <= MAX_CHOICES)
            {
                if let Some(values) = values
                    .iter()
                    .map(|v| v.as_str().filter(|x| safe_choice(x)).map(str::to_owned))
                    .collect::<Option<Vec<_>>>()
                {
                    return Type::Choice {
                        name: names::choice(path).map(str::to_owned),
                        values,
                    };
                }
            }
            names::id(path).map_or(Type::String, Type::Id)
        }
        "array" => Type::List {
            // `items` applies only to the tail when a prefix is present.
            item: Box::new(if s.get("prefixItems").is_some() {
                Type::Json
            } else {
                child(&s["items"], &format!("{path}[]"))
            }),
            bounds: bounds("minItems", "maxItems"),
        },
        "object" => {
            if let Some(props) = s["properties"].as_object().filter(|p| {
                output
                    && !p.is_empty()
                    && s.get("additionalProperties").is_none_or(|ap| ap == false)
            }) {
                let required = s["required"].as_array();
                return Type::Record {
                    name: names::record(path, s),
                    fields: props
                        .iter()
                        .map(|(wire, value)| RecordField {
                            wire: wire.clone(),
                            required: required.is_some_and(|keys| keys.iter().any(|k| k == wire)),
                            ty: child(value, &format!("{path}.{wire}")),
                        })
                        .collect(),
                };
            }
            // additionalProperties excludes keys matched by either selector.
            let value = if s.get("properties").is_none() && s.get("patternProperties").is_none() {
                child(&s["additionalProperties"], "")
            } else {
                Type::Json
            };
            Type::Map(Box::new(value))
        }
        _ => Type::Json,
    }
}

static BUILTIN_RECORD_NAMES: LazyLock<std::collections::HashSet<String>> = LazyLock::new(|| {
    fn collect(ty: &Type, out: &mut std::collections::HashSet<String>) {
        match ty {
            Type::List { item, .. } | Type::Map(item) => collect(item, out),
            Type::Union(items) => items.iter().for_each(|t| collect(t, out)),
            Type::Record { name, fields } => {
                out.insert(name.clone());
                for f in fields {
                    collect(&f.ty, out);
                }
            }
            Type::Choice {
                name: Some(name), ..
            } => {
                out.insert(name.clone());
            }
            Type::Id(id) => {
                out.insert(id.name().to_owned());
            }
            _ => {}
        }
    }
    let mut set = std::collections::HashSet::new();
    for (_, ty) in BUILTINS.values() {
        collect(ty, &mut set);
    }
    set
});

fn is_valid_record_title(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 48
        && name.as_bytes()[0].is_ascii_uppercase()
        && name.bytes().all(|b| b.is_ascii_alphanumeric())
        && !matches!(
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
}

fn pascal_from_path(path: &str) -> String {
    let mut out = String::new();
    let mut cap = true;
    for ch in path.chars() {
        if ch.is_ascii_alphanumeric() {
            if cap {
                out.push(ch.to_ascii_uppercase());
                cap = false;
            } else {
                out.push(ch);
            }
        } else {
            cap = true;
        }
    }
    if out.is_empty() || !out.as_bytes()[0].is_ascii_uppercase() {
        out.insert_str(0, "Record");
    }
    if out.len() > 42 {
        out.truncate(42);
    }
    out
}

fn is_valid_property_wire(wire: &str) -> bool {
    !wire.is_empty()
        && wire.len() <= 64
        && wire != "_missing"
        && wire.as_bytes()[0].is_ascii_alphabetic()
        && wire
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn normalized_snake_field(wire: &str) -> String {
    const PY_KEYWORDS: &[&str] = &[
        "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class",
        "continue", "def", "del", "elif", "else", "except", "finally", "for", "from", "global",
        "if", "import", "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return",
        "try", "while", "with", "yield",
    ];
    let mut out = String::with_capacity(wire.len());
    let mut prev_lower_or_digit = false;
    for ch in wire.chars() {
        if ch == '-' || ch == '_' {
            if !out.ends_with('_') {
                out.push('_');
            }
            prev_lower_or_digit = false;
        } else if ch.is_ascii_uppercase() {
            if prev_lower_or_digit && !out.ends_with('_') {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            prev_lower_or_digit = false;
        } else {
            out.push(ch);
            prev_lower_or_digit = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        }
    }
    if PY_KEYWORDS.contains(&out.as_str()) {
        out.push('_');
    }
    out
}

fn normalized_kebab_field(wire: &str) -> String {
    let mut out = String::with_capacity(wire.len());
    let mut prev_lower_or_digit = false;
    for ch in wire.chars() {
        if ch == '_' || ch == '-' {
            if !out.ends_with('-') {
                out.push('-');
            }
            prev_lower_or_digit = false;
        } else if ch.is_ascii_uppercase() {
            if prev_lower_or_digit && !out.ends_with('-') {
                out.push('-');
            }
            out.push(ch.to_ascii_lowercase());
            prev_lower_or_digit = false;
        } else {
            out.push(ch);
            prev_lower_or_digit = ch.is_ascii_lowercase() || ch.is_ascii_digit();
        }
    }
    out
}

/// Stateful compiler shared across all bindings in a single `EvalScript` call so
/// cross-binding record title collisions (explicit or derived) fail fast host-side.
#[derive(Default)]
pub struct BindingSchemaCompiler {
    records: std::collections::BTreeMap<String, Type>,
}

impl BindingSchemaCompiler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn compile(&mut self, binding_name: &str, schema: &Value) -> Result<Type, String> {
        self.project(schema, binding_name, 0)
    }

    fn project(&mut self, s: &Value, path: &str, depth: usize) -> Result<Type, String> {
        if depth >= MAX_DEPTH {
            return Err(format!(
                "Binding schema exceeds maximum nesting depth at '{path}'"
            ));
        }
        let Some(obj) = s.as_object() else {
            return Err(format!("Binding schema at '{path}' must be a JSON object"));
        };
        if let Some(variants) = obj.get("oneOf").and_then(Value::as_array) {
            if variants.is_empty() || variants.len() > 16 {
                return Err(format!("Invalid oneOf union at '{path}'"));
            }
            let mut out = Vec::with_capacity(variants.len());
            for (i, v) in variants.iter().enumerate() {
                out.push(self.project(v, &format!("{path}{i}"), depth + 1)?);
            }
            return Ok(Type::Union(out));
        }
        if let Some(types) = obj.get("type").and_then(Value::as_array) {
            if types.is_empty() || types.len() > 7 {
                return Err(format!("Invalid type union at '{path}'"));
            }
            let mut variants = Vec::new();
            for (i, value) in types.iter().enumerate() {
                if types[..i].contains(value) {
                    return Err(format!("Duplicate type in union at '{path}'"));
                }
                let ty_name = value
                    .as_str()
                    .ok_or_else(|| format!("Expected string type name in union at '{path}'"))?;
                let ty = self.typed(ty_name, s, path, depth)?;
                if ty == Type::Json {
                    return Ok(Type::Json);
                }
                variants.push(ty);
            }
            variants.sort_by_key(|v| *v == Type::Null);
            return Ok(if variants.len() == 1 {
                variants.remove(0)
            } else {
                Type::Union(variants)
            });
        }
        match obj.get("type") {
            None => Ok(Type::Json),
            Some(Value::String(ty_name)) => self.typed(ty_name, s, path, depth),
            Some(_) => Err(format!("Invalid 'type' field in schema at '{path}'")),
        }
    }

    fn typed(&mut self, t: &str, s: &Value, path: &str, depth: usize) -> Result<Type, String> {
        let bound = |key: &str| s[key].as_f64().filter(|x| x.abs() < (1u64 << 53) as f64);
        let checked_bounds = |min_k: &str, max_k: &str| -> Result<Bounds, String> {
            let b = Bounds {
                min: bound(min_k),
                max: bound(max_k),
            };
            if let (Some(lo), Some(hi)) = (b.min, b.max) {
                if lo > hi {
                    return Err(format!("Invalid bounds ({min_k} > {max_k}) at '{path}'"));
                }
            }
            Ok(b)
        };
        match t {
            "null" => Ok(Type::Null),
            "boolean" => Ok(Type::Bool),
            "integer" => Ok(Type::Integer(checked_bounds("minimum", "maximum")?)),
            "number" => Ok(Type::Number(checked_bounds("minimum", "maximum")?)),
            "string" => {
                if let Some(raw_enum) = s.get("enum") {
                    let values = raw_enum
                        .as_array()
                        .filter(|vs| !vs.is_empty() && vs.len() <= MAX_CHOICES)
                        .ok_or_else(|| format!("Invalid enum at '{path}'"))?;
                    let parsed = values
                        .iter()
                        .map(|v| v.as_str().filter(|x| safe_choice(x)).map(str::to_owned))
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| format!("Invalid enum value at '{path}'"))?;
                    return Ok(Type::Choice {
                        name: None,
                        values: parsed,
                    });
                }
                Ok(Type::String)
            }
            "array" => {
                let item = if s.get("prefixItems").is_some() {
                    Type::Json
                } else if let Some(items_schema) = s.get("items") {
                    self.project(items_schema, &format!("{path}Item"), depth + 1)?
                } else {
                    Type::Json
                };
                Ok(Type::List {
                    item: Box::new(item),
                    bounds: checked_bounds("minItems", "maxItems")?,
                })
            }
            "object" => {
                let closed = s.get("additionalProperties").is_none_or(|ap| ap == false);
                if let Some(props) = s.get("properties").and_then(Value::as_object) {
                    if !closed {
                        return Err(format!(
                            "Object schema with 'properties' at '{path}' must not allow additionalProperties"
                        ));
                    }
                    if props.is_empty() {
                        return Err(format!(
                            "Object schema 'properties' at '{path}' must not be empty"
                        ));
                    }
                    let required = match s.get("required") {
                        None => None,
                        Some(Value::Array(arr)) => Some(arr),
                        Some(_) => {
                            return Err(format!("Schema 'required' at '{path}' must be an array"));
                        }
                    };
                    let name = match s.get("title") {
                        Some(Value::String(title)) => {
                            if !is_valid_record_title(title) {
                                return Err(format!(
                                    "Invalid schema title '{title}' at '{path}' (expected PascalCase [A-Z][A-Za-z0-9]{{0,47}})"
                                ));
                            }
                            if BUILTIN_RECORD_NAMES.contains(title) {
                                return Err(format!(
                                    "Schema title '{title}' at '{path}' conflicts with a built-in SDK type"
                                ));
                            }
                            title.clone()
                        }
                        Some(_) => {
                            return Err(format!("Schema 'title' at '{path}' must be a string"));
                        }
                        None => {
                            let derived = pascal_from_path(path);
                            if BUILTIN_RECORD_NAMES.contains(&derived)
                                || !is_valid_record_title(&derived)
                            {
                                format!("Script{derived}")
                            } else {
                                derived
                            }
                        }
                    };
                    let mut fields = Vec::with_capacity(props.len());
                    let mut snake_seen = std::collections::HashSet::with_capacity(props.len());
                    let mut kebab_seen = std::collections::HashSet::with_capacity(props.len());
                    for (wire, prop_schema) in props {
                        if !is_valid_property_wire(wire) {
                            return Err(format!(
                                "Invalid property name '{wire}' in '{name}' (expected [A-Za-z][A-Za-z0-9_-]{{0,63}})"
                            ));
                        }
                        let snake = normalized_snake_field(wire);
                        let kebab = normalized_kebab_field(wire);
                        if snake == "_missing"
                            || !snake_seen.insert(snake)
                            || !kebab_seen.insert(kebab)
                        {
                            return Err(format!(
                                "Duplicate normalized property name '{wire}' in '{name}'"
                            ));
                        }
                        let ty = self.project(prop_schema, &format!("{name}_{wire}"), depth + 1)?;
                        fields.push(RecordField {
                            wire: wire.clone(),
                            required: required.is_some_and(|keys| keys.iter().any(|k| k == wire)),
                            ty,
                        });
                    }
                    let record = Type::Record {
                        name: name.clone(),
                        fields,
                    };
                    if let Some(existing) = self.records.get(&name) {
                        if existing != &record {
                            return Err(format!(
                                "Conflicting schema definitions for record title '{name}'"
                            ));
                        }
                    } else {
                        self.records.insert(name, record.clone());
                    }
                    return Ok(record);
                }
                let value = if s.get("properties").is_none() && s.get("patternProperties").is_none()
                {
                    match s.get("additionalProperties") {
                        Some(ap) if ap.is_object() => {
                            self.project(ap, &format!("{path}Value"), depth + 1)?
                        }
                        _ => Type::Json,
                    }
                } else {
                    Type::Json
                };
                Ok(Type::Map(Box::new(value)))
            }
            other => Err(format!(
                "Unsupported JSON Schema type '{other}' at '{path}'"
            )),
        }
    }
}

impl Type {
    /// Compile a caller-supplied JSON Schema for a stateless `EvalScript` binding.
    /// Supports closed object records (with optional PascalCase `title`), open
    /// arbitrary-JSON leaves (`{}`), nested records, lists, maps, choices, and
    /// nullable/oneOf unions.
    pub fn from_binding_schema(binding_name: &str, schema: &Value) -> Result<Self, String> {
        BindingSchemaCompiler::new().compile(binding_name, schema)
    }
}
