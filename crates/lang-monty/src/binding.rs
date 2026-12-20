use cant_host::capability::{CallShape, CapabilityMeta};
use cant_protocol::runner::is_valid_api_path;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::fmt::Write;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MontyBinding {
    pub name: String,
    pub path: Vec<String>,
    pub signature: String,
    call: Call,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
enum Call {
    Single {
        types: Vec<JsonType>,
    },
    Spread {},
    // The first `positional` fields can also be supplied by position.
    Object {
        positional: usize,
        fields: Vec<Parameter>,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
struct Parameter {
    keyword: String,
    field: String,
    required: bool,
    types: Vec<JsonType>,
}

// Check declared top-level types without coercion. Compound constraints and
// nested data remain the capability's responsibility, not a second schema engine.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "lowercase")]
enum JsonType {
    Null,
    Boolean,
    Integer,
    Number,
    String,
    Array,
    Object,
}

fn types(schema: &Value) -> Vec<JsonType> {
    match &schema["type"] {
        Value::String(s) => serde_json::from_value(Value::String(s.clone()))
            .into_iter()
            .collect(),
        Value::Array(a) => serde_json::from_value(Value::Array(a.clone())).unwrap_or_default(),
        _ => vec![],
    }
}

fn check_type(name: &str, value: &Value, types: &[JsonType]) -> Result<(), String> {
    if types.is_empty()
        || types.iter().any(|ty| match ty {
            JsonType::Null => value.is_null(),
            JsonType::Boolean => value.is_boolean(),
            JsonType::Integer => value.is_i64() || value.is_u64(),
            JsonType::Number => value.is_number(),
            JsonType::String => value.is_string(),
            JsonType::Array => value.is_array(),
            JsonType::Object => value.is_object(),
        })
    {
        Ok(())
    } else {
        Err(format!("Invalid type for {name}; expected {types:?}"))
    }
}

const KEYWORDS: &str = "and as assert async await break class continue def del elif else except finally for from global if import in is lambda nonlocal not or pass raise return try while with yield";
/// Bare functions and type constructors in Monty 1.7.0 (BuiltinsFunctions
/// and Type::from_builtin_name). Keep runner discovery and reservations in sync.
#[rustfmt::skip]
pub const BUILTINS: &[&str] = &[
    "ArithmeticError", "AssertionError", "AttributeError", "BaseException", "Exception",
    "FileExistsError", "FileNotFoundError", "ImportError", "IndexError", "IsADirectoryError",
    "KeyError", "KeyboardInterrupt", "LookupError", "MemoryError", "ModuleNotFoundError",
    "NameError", "NotADirectoryError", "NotImplementedError", "OSError", "OverflowError",
    "PermissionError", "RecursionError", "RuntimeError", "StopIteration", "SyntaxError", "SystemExit",
    "TimeoutError", "TypeError", "UnboundLocalError", "UnicodeDecodeError", "UnicodeEncodeError",
    "ValueError", "ZeroDivisionError",
    "abs", "all", "any", "bin", "bool", "bytes", "chr", "complex", "dict", "divmod", "enumerate",
    "eval", "exec", "filter", "float", "format", "frozenset", "getattr", "hasattr", "hash", "hex",
    "id", "int", "isinstance", "issubclass", "iter", "len", "list", "locals", "map", "max", "min",
    "next", "object", "oct", "open", "ord", "pow", "print", "property", "range", "repr", "reversed",
    "round", "set", "setattr", "slice", "sorted", "str", "sum", "tuple", "type", "zip",
];

// Reserve Cant helpers and Python builtins that aren't available in this subset
// without advertising them as callable.
const RESERVED: &str = "input_text result results last_result false true none \
    aiter anext ascii breakpoint bytearray callable classmethod compile delattr dir globals help \
    input memoryview staticmethod super vars";

fn snake(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::new();
    for (i, &b) in bytes.iter().enumerate() {
        if !b.is_ascii_alphanumeric() {
            if !out.is_empty() && !out.ends_with('_') {
                out.push('_');
            }
            continue;
        }
        if b.is_ascii_uppercase()
            && i > 0
            && !out.ends_with('_')
            && !out.is_empty()
            && (!bytes[i - 1].is_ascii_uppercase()
                || bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase))
        {
            out.push('_');
        }
        out.push(b.to_ascii_lowercase() as char);
    }
    if KEYWORDS.split_ascii_whitespace().any(|k| k == out) {
        out.push('_');
    }
    out
}

// Leading underscores are outside snake()'s range. Encode whole path segments
// so fallback spellings cannot collide with each other or a future adapter.
fn escaped(path: &[String]) -> String {
    let mut out = String::from("_cap");
    for segment in path {
        out.push('_');
        for b in segment.bytes() {
            write!(out, "{b:02x}").unwrap();
        }
    }
    out
}

pub(super) fn name(path: &[String]) -> String {
    let key = snake(&path.join("_"));
    if !key.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
        || BUILTINS.contains(&key.as_str())
        || RESERVED.split_ascii_whitespace().any(|s| s == key)
    {
        escaped(path)
    } else {
        key
    }
}

pub(super) fn project(metas: &[CapabilityMeta]) -> Vec<MontyBinding> {
    let names: Vec<_> = metas.iter().map(|m| name(&m.api_path)).collect();
    let mut counts = HashMap::new();
    for key in &names {
        *counts.entry(key).or_insert(0) += 1;
    }
    metas
        .iter()
        .zip(&names)
        .map(|(meta, key)| {
            let path = meta.api_path.clone();
            let name = if counts[key] == 1 {
                key.clone()
            } else {
                escaped(&path)
            };
            let call = Call::project(meta);
            MontyBinding {
                signature: call.signature(&name),
                name,
                path,
                call,
            }
        })
        .collect()
}

const MAX_FIELDS: usize = 1024;

impl Call {
    fn project(meta: &CapabilityMeta) -> Self {
        let single = || Self::Single {
            types: types(&meta.params_schema),
        };
        match meta.call_shape() {
            CallShape::Single => single(),
            CallShape::Spread => Self::Spread {},
            CallShape::Object { positional, fields } => {
                if fields.len() > MAX_FIELDS {
                    return single();
                }
                let mut fields: Vec<_> = fields
                    .into_iter()
                    .map(|field| Parameter {
                        keyword: snake(field.keyword.unwrap_or(field.name)),
                        field: field.name.to_owned(),
                        required: field.required,
                        types: types(field.schema),
                    })
                    .collect();
                let order: HashMap<_, _> =
                    positional.iter().enumerate().map(|(i, p)| (p, i)).collect();
                fields.sort_by_key(|f| order.get(&f.field).copied().unwrap_or(positional.len()));
                let call = Self::Object {
                    positional: positional.len(),
                    fields,
                };
                if call.valid() {
                    call
                } else {
                    single()
                }
            }
        }
    }

    fn valid(&self) -> bool {
        let Self::Object { positional, fields } = self else {
            return true;
        };
        let mut params = HashSet::new();
        let mut wires = HashSet::new();
        *positional <= fields.len()
            && fields.len() <= MAX_FIELDS
            && fields.iter().enumerate().all(|(i, p)| {
                p.field.len() <= 4096
                    && wires.insert(&p.field)
                    && p.keyword.len() <= 256
                    && p.keyword
                        .as_bytes()
                        .first()
                        .is_some_and(u8::is_ascii_lowercase)
                    && snake(&p.keyword) == p.keyword
                    && params.insert(&p.keyword)
                    && !(i > 0 && i < *positional && p.required && !fields[i - 1].required)
            })
    }

    fn signature(&self, name: &str) -> String {
        match self {
            Self::Single { .. } => format!("{name}(value, /)"),
            Self::Spread {} => format!("{name}(*args)"),
            Self::Object { fields, positional } => {
                let mut args = Vec::new();
                for (i, p) in fields.iter().enumerate() {
                    if i == *positional {
                        args.push("*".into());
                    }
                    args.push(if p.required {
                        p.keyword.clone()
                    } else {
                        format!("{}=...", p.keyword)
                    });
                }
                format!("{name}({})", args.join(", "))
            }
        }
    }
}

impl MontyBinding {
    /// Verify a wire descriptor before installing it. The runner checks path
    /// membership and uniqueness against the complete catalog.
    pub fn validate(&self, spread: bool) -> Result<(), String> {
        if !is_valid_api_path(&self.path)
            || (name(&self.path) != self.name && escaped(&self.path) != self.name)
            || matches!(self.call, Call::Spread {}) != spread
            || !self.call.valid()
            || self.call.signature(&self.name) != self.signature
        {
            return Err("Invalid Monty binding descriptor".into());
        }
        Ok(())
    }

    /// Preserve kwargs as pairs until duplicate checking. Return exactly the
    /// args payload for HostCallRequest::Path, without translating nested keys.
    pub fn encode(
        &self,
        mut args: Vec<Value>,
        kwargs: Vec<(String, Value)>,
    ) -> Result<Value, String> {
        let Self { name, call, .. } = self;
        let (positional, fields) = match call {
            Call::Single { types } if args.len() == 1 && kwargs.is_empty() => {
                check_type(name, &args[0], types)?;
                return Ok(args.remove(0));
            }
            Call::Spread {} if kwargs.is_empty() => return Ok(Value::Array(args)),
            Call::Object { positional, fields } if args.len() <= *positional => {
                (positional, fields)
            }
            _ => return Err(format!("Expected {}", self.signature)),
        };
        let mut out = Map::new();
        for (p, v) in fields.iter().take(*positional).zip(args) {
            out.insert(p.field.clone(), v);
        }
        for (key, v) in kwargs {
            let Some(p) = fields.iter().find(|p| p.keyword == key) else {
                return Err(format!("{name}: unexpected keyword {key:?}"));
            };
            if out.insert(p.field.clone(), v).is_some() {
                return Err(format!("{name}: multiple values for {key}"));
            }
        }
        for p in fields {
            if let Some(v) = out.get(&p.field) {
                check_type(&p.keyword, v, &p.types)?;
            } else if p.required {
                return Err(format!("{name}: missing argument {}", p.keyword));
            }
        }
        Ok(Value::Object(out))
    }
}
