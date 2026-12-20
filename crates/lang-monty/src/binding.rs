use crate::{ArgumentError, Type};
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
    pub call: Call,
    result_key: String,
    pub result: Type,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "mode", rename_all = "lowercase", deny_unknown_fields)]
pub enum Call {
    Single {
        ty: Type,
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
pub struct Parameter {
    pub keyword: String,
    pub field: String,
    pub required: bool,
    pub ty: Type,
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
    if out == "self" || KEYWORDS.split_ascii_whitespace().any(|k| k == out) {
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
            let mut call = Call::project(meta);
            // Call layout must not depend on unrelated operations. Strip only
            // optional refinements first; aggregate overflow belongs to the
            // Execute frame preflight, never a catalog-wide mode switch.
            if !meta.has_builtin_path() && !call.fits(MAX_EXTERNAL_DETAIL_BYTES) {
                call.simplify_types();
            }
            if !call.fits(MAX_CALL_BYTES) {
                call = Call::Single {
                    ty: meta.shallow_type(),
                };
            }
            let result_key = meta.result_key();
            MontyBinding {
                signature: call.signature(&name),
                name,
                result: Type::result(&path, &result_key).clone(),
                result_key,
                path,
                call,
            }
        })
        .collect()
}

const MAX_FIELDS: usize = 1024;
const MAX_CALL_BYTES: usize = 64 * 1024;
const MAX_EXTERNAL_DETAIL_BYTES: usize = 4 * 1024;

impl Call {
    fn fits(&self, limit: usize) -> bool {
        serde_json::to_vec(self).is_ok_and(|bytes| bytes.len() <= limit)
    }

    fn simplify_types(&mut self) {
        fn shallow(ty: &mut Type) {
            match ty {
                Type::Choice { .. } => *ty = Type::String,
                Type::List { item, .. } | Type::Map(item) => **item = Type::Json,
                Type::Union(variants) => variants.iter_mut().for_each(shallow),
                _ => (),
            }
        }
        match self {
            Self::Single { ty } => shallow(ty),
            Self::Object { fields, .. } => fields.iter_mut().for_each(|p| shallow(&mut p.ty)),
            Self::Spread {} => (),
        }
    }

    fn project(meta: &CapabilityMeta) -> Self {
        let single = || Self::Single {
            ty: meta.single_type(),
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
                        ty: meta.parameter_type(&field),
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
        if let Self::Single { ty } = self {
            return ty.valid_parameter();
        }
        let Self::Object { positional, fields } = self else {
            return true;
        };
        let mut params = HashSet::new();
        let mut wires = HashSet::new();
        *positional <= fields.len()
            && fields.len() <= MAX_FIELDS
            && fields.iter().enumerate().all(|(i, p)| {
                p.ty.valid_parameter()
                    && p.field.len() <= 4096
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

    pub fn signature(&self, name: &str) -> String {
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
            || !self.call.fits(MAX_CALL_BYTES)
            || self.result_key.len() != 64
            || !self.result_key.bytes().all(|b| b.is_ascii_hexdigit())
            || Type::result(&self.path, &self.result_key) != &self.result
            || self.call.signature(&self.name) != self.signature
        {
            return Err("Invalid Monty binding descriptor".into());
        }
        Ok(())
    }

    /// Preserve kwargs as pairs until duplicate checking. Return exactly the
    /// args payload for HostCallRequest::Path, without translating nested keys.
    pub fn encode(&self, args: Vec<Value>, kwargs: Vec<(String, Value)>) -> Result<Value, String> {
        self.try_encode(args, kwargs).map_err(|e| e.to_string())
    }

    pub fn try_encode(
        &self,
        mut args: Vec<Value>,
        kwargs: Vec<(String, Value)>,
    ) -> Result<Value, ArgumentError> {
        let Self { name, call, .. } = self;
        let (positional, fields) = match call {
            Call::Single { ty } if args.len() == 1 && kwargs.is_empty() => {
                ty.check_at(&args[0], name)?;
                return Ok(args.remove(0));
            }
            Call::Spread {} if kwargs.is_empty() => return Ok(Value::Array(args)),
            Call::Object { positional, fields } if args.len() <= *positional => {
                (positional, fields)
            }
            _ => return Err(format!("Expected {}", self.signature).into()),
        };
        let mut out = Map::new();
        for (p, v) in fields.iter().take(*positional).zip(args) {
            out.insert(p.field.clone(), v);
        }
        for (key, v) in kwargs {
            let Some(p) = fields.iter().find(|p| p.keyword == key) else {
                return Err(format!("{name}: unexpected keyword {key:?}").into());
            };
            if out.insert(p.field.clone(), v).is_some() {
                return Err(format!("{name}: multiple values for {key}").into());
            }
        }
        for p in fields {
            if let Some(v) = out.get(&p.field) {
                p.ty.check_at(v, &p.keyword)?;
            } else if p.required {
                return Err(format!("{name}: missing argument {}", p.keyword).into());
            }
        }
        Ok(Value::Object(out))
    }
}

/// Only the returned identifier may be used in guest declarations. Original
/// wire field strings are always passed as data, never source fragments.
pub fn identifier(wire: &str) -> Option<String> {
    let ident = snake(wire);
    (ident.len() <= 256 && ident.as_bytes().first().is_some_and(u8::is_ascii_lowercase))
        .then_some(ident)
}

/// Unlike the legacy flat key, normalize each namespace independently. A
/// reserved root cannot shadow a builtin, a helper, or the SDK module itself.
pub fn sdk_path(path: &[String]) -> Vec<String> {
    path.iter()
        .enumerate()
        .map(|(i, part)| {
            identifier(part)
                .filter(|s| {
                    i != 0
                        || (!BUILTINS.contains(&s.as_str())
                            && !RESERVED.split_ascii_whitespace().any(|k| k == s)
                            && !matches!(s.as_str(), "cant" | "inputs" | "to_wire"))
                })
                .unwrap_or_else(|| escaped(std::slice::from_ref(part)))
        })
        .collect()
}

/// Don't choose a winner by registration order, even between a leaf and a
/// package. Adapters with conflicting paths must be withheld before install.
pub fn validate_sdk_paths(bindings: &[MontyBinding]) -> Result<(), String> {
    let mut paths: Vec<_> = bindings.iter().map(|b| sdk_path(&b.path)).collect();
    paths.sort_unstable();
    for pair in paths.windows(2) {
        if pair[1].starts_with(&pair[0]) {
            return Err(format!("Ambiguous SDK path: {}", pair[0].join(".")));
        }
    }
    Ok(())
}
