//! Only a trusted result schema can introduce keyword fields. Ordinary JSON,
//! including objects resembling a result record, keeps exact string keys.
use cant_janet_vm::{Key, Value};
use cant_lang_janet::{field_keyword, Arg, CheckedResult, Type};
use cant_protocol::runner::SerializedError;
use serde_json::{Map, Value as Json};

fn float(n: f64) -> Result<f64, String> {
    if !n.is_finite() || n.abs() >= (1_u64 << 53) as f64 {
        return Err("Expected finite number or exact boxed integer".into());
    }
    Ok(n)
}

pub fn result(checked: CheckedResult) -> Result<Value, String> {
    from_json(checked.value, checked.ty)
}

fn from_json(value: Json, ty: &Type) -> Result<Value, String> {
    if let Type::Union(variants) = ty {
        let branch = variants
            .iter()
            .find(|t| t.check(&value).is_ok())
            .ok_or("No result variant")?;
        return from_json(value, branch);
    }
    Ok(match value {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(b),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::I64(i)
            } else if let Some(u) = n.as_u64() {
                Value::U64(u)
            } else {
                Value::F64(float(n.as_f64().ok_or("Invalid number")?)?)
            }
        }
        Json::String(s) => Value::String(s),
        Json::Array(items) => {
            let item = match ty {
                Type::List { item, .. } => item.as_ref(),
                _ => &Type::Json,
            };
            Value::Tuple(
                items
                    .into_iter()
                    .map(|v| from_json(v, item))
                    .collect::<Result<_, _>>()?,
            )
        }
        Json::Object(obj) => {
            let mut data = Vec::with_capacity(obj.len());
            for (k, v) in obj {
                let (key, field) = match ty {
                    Type::Record { fields, .. } => {
                        let f = fields
                            .iter()
                            .find(|f| f.wire == k)
                            .ok_or("Unknown record key")?;
                        (Key::Keyword(field_keyword(&k)), &f.ty)
                    }
                    Type::Map(item) => (Key::String(k), item.as_ref()),
                    _ => (Key::String(k), &Type::Json),
                };
                data.push((key, from_json(v, field)?));
            }
            Value::Struct(data)
        }
    })
}

pub fn argument(v: Value) -> Result<Arg, String> {
    match v {
        Value::Nil => Ok(Arg::Nil),
        Value::Keyword(k) => Ok(Arg::Keyword(k)),
        other => json(other, Output::Argument).map(Arg::Json),
    }
}

// A display conversion must never be used for dispatch. In particular neither
// nil nor a keyword (even a dictionary key) is legal inside open JSON data.
#[derive(Clone, Copy, PartialEq)]
enum Output {
    Argument,
    Display,
}

pub fn complete(v: Value) -> Result<Json, String> {
    json(v, Output::Display)
}

fn json(v: Value, mode: Output) -> Result<Json, String> {
    let display = mode == Output::Display;
    Ok(match v {
        Value::Null => Json::Null,
        Value::Bool(b) => b.into(),
        Value::I64(i) => i.into(),
        Value::U64(u) => u.into(),
        Value::F64(n) => float(n)?.into(),
        Value::String(s) => s.into(),
        Value::Tuple(items) => Json::Array(
            items
                .into_iter()
                .map(|v| json(v, mode))
                .collect::<Result<_, _>>()?,
        ),
        Value::Struct(pairs) => {
            let mut obj = Map::new();
            for (key, value) in pairs {
                let key = match key {
                    Key::String(s) => s,
                    Key::Keyword(k) if display => format!(":{k}"),
                    _ => return Err("JSON object keys must be strings".into()),
                };
                if obj.insert(key, json(value, mode)?).is_some() {
                    return Err("Conflicting object keys".into());
                }
            }
            Json::Object(obj)
        }
        Value::Nil if display => Json::Null,
        Value::Keyword(k) if display => format!(":{k}").into(),
        Value::Opaque(s) if display => s.into(),
        _ => return Err("Expected JSON data (use cant/null for null)".into()),
    })
}

pub fn exception(binding: &str, error: SerializedError) -> Value {
    Value::Struct(
        [
            ("name", error.name),
            ("message", error.message),
            ("binding", binding.into()),
        ]
        .into_iter()
        .map(|(k, v)| (Key::Keyword(k.into()), Value::String(v)))
        .collect(),
    )
}

pub fn failure(value: Value) -> SerializedError {
    let json = complete(value).unwrap_or_else(Json::String);
    let name = json[":name"].as_str().unwrap_or("JanetError");
    let message = json[":message"]
        .as_str()
        .or_else(|| json.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| json.to_string());
    super::error(name, message)
}
