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
