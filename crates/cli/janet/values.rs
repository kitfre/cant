//! Only a trusted result schema can introduce keyword fields. Ordinary JSON,
//! including objects resembling a result record, keeps exact string keys.
use crate::mounts::Frozen;
use cant_janet_vm::{Key, Presentation, Retention, Value};
use cant_lang_janet::{field_keyword, Arg, CheckedResult, Type};
use cant_protocol::runner::{RoomComputation, SerializedError};
use serde_json::{json, Map, Value as Json};
use std::{io, num::NonZeroU64};

fn float(n: f64) -> Result<f64, String> {
    if !n.is_finite() || n.abs() >= (1_u64 << 53) as f64 {
        return Err("Expected finite number or exact boxed integer".into());
    }
    Ok(n)
}

pub fn result(checked: CheckedResult) -> Result<Value, String> {
    from_json(checked.value, checked.ty)
}

pub(crate) fn from_json(value: Json, ty: &Type) -> Result<Value, String> {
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
        other => json(other).map(Arg::Json),
    }
}

// Only open JSON may cross the argument boundary. This never consumes a preview.
fn json(v: Value) -> Result<Json, String> {
    Ok(match v {
        Value::Null => Json::Null,
        Value::Bool(b) => b.into(),
        Value::I64(i) => i.into(),
        Value::U64(u) => u.into(),
        Value::F64(n) => float(n)?.into(),
        Value::String(s) => s.into(),
        Value::Tuple(items) => Json::Array(items.into_iter().map(json).collect::<Result<_, _>>()?),
        Value::Struct(pairs) => {
            let mut obj = Map::new();
            for (key, value) in pairs {
                let (Key::String(key) | Key::Keyword(key)) = key;
                if obj.insert(key, json(value)?).is_some() {
                    return Err("Conflicting object keys".into());
                }
            }
            Json::Object(obj)
        }
        _ => return Err("Expected JSON data (use cant/null for null)".into()),
    })
}

pub fn state(value: Json) -> io::Result<Value> {
    from_json(value, &Type::Json).map_err(io::Error::other)
}

// Charge the whole escaped JSON value, not the Janet representation or text
// preview. Never expose a partially serialized computation on the wire.
fn bounded(value: &Json) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; RoomComputation::MAX_RESULT_BYTES];
    let mut out = io::Cursor::new(bytes.as_mut_slice());
    serde_json::to_writer(&mut out, value)?;
    let len = out.position() as usize;
    bytes.truncate(len);
    Ok(bytes)
}

pub fn computation(value: Value) -> io::Result<Vec<u8>> {
    bounded(&json(value).map_err(io::Error::other)?)
}

const MAX_SCRIPT_JSON_BYTES: usize = 1 << 20;

/// Convert a Janet return value from a one-shot `EvalScript` into bounded JSON,
/// mapping both `nil` and `cant/null` to `null` and accepting keyword or string keys.
pub fn script_json(v: Value) -> Result<Json, String> {
    let converted = script_json_inner(v)?;
    let size = serde_json::to_vec(&converted)
        .map_err(|e| format!("Failed to serialize JSON result: {e}"))?
        .len();
    if size > MAX_SCRIPT_JSON_BYTES {
        return Err(format!(
            "Script JSON result exceeds {MAX_SCRIPT_JSON_BYTES}-byte limit"
        ));
    }
    Ok(converted)
}

fn script_json_inner(v: Value) -> Result<Json, String> {
    Ok(match v {
        Value::Nil | Value::Null => Json::Null,
        Value::Bool(b) => b.into(),
        Value::I64(i) => i.into(),
        Value::U64(u) => u.into(),
        Value::F64(n) => float(n)?.into(),
        Value::String(s) => s.into(),
        Value::Tuple(items) => Json::Array(
            items
                .into_iter()
                .map(script_json_inner)
                .collect::<Result<_, _>>()?,
        ),
        Value::Struct(pairs) => {
            let mut obj = Map::new();
            for (key, value) in pairs {
                let (Key::String(key) | Key::Keyword(key)) = key;
                if obj.insert(key, script_json_inner(value)?).is_some() {
                    return Err("Conflicting object keys".into());
                }
            }
            Json::Object(obj)
        }
        _ => return Err("Expected JSON-serializable return value".into()),
    })
}

fn view(candidate: Value, mounts: &Frozen) -> Option<Json> {
    let Value::Struct(fields) = &candidate else {
        return None;
    };
    if !fields.iter().any(|(key, value)| {
        matches!((key, value), (Key::String(k), Value::String(kind)) if k == "kind" && mounts.accepts(kind))
    }) {
        return None;
    }
    let data = json(candidate).ok()?;
    bounded(&data).ok()?;
    Some(data)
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

// Only trusted completion metadata reaches the host renderer. In particular a
// guest object is never the envelope, even if it has kind, view or display keys.
pub fn complete(result: Presentation, id: Option<NonZeroU64>, mounts: &Frozen) -> Json {
    let mut value = json!({
        "kind": "janet", "type": result.ty, "preview": result.preview,
        "truncated": result.truncated, "retained": false,
    });
    match (result.retention, id) {
        (Retention::Stored, Some(id)) => {
            value["retained"] = true.into();
            if result.truncated {
                // Either name can be rebound to a tool, even after this reply.
                let help = if id.get() < 1 << 53 {
                    "If unshadowed, the built-in results/get accepts this ID."
                } else {
                    "If both built-ins are unshadowed, int/u64 converts the decimal string to an exact ID for results/get."
                };
                value["resultHint"] =
                    format!("Preview truncated; full result retained for submission #{id}. {help}")
                        .into();
            }
        }
        (retention, _) => {
            let reason = match retention {
                Retention::Unavailable(reason) => reason,
                Retention::Stored => "no submission ID",
            };
            value["retentionReason"] = reason.into();
            if result.truncated {
                value["resultHint"] = format!(
                    "Preview truncated. Result not retained: {reason}. Use def to keep live values."
                )
                .into();
            }
        }
    }
    if let (Some(_), Some(candidate)) = (id, result.candidate) {
        if let Some(view) = view(candidate, mounts) {
            value["view"] = view;
        }
    }
    value
}

// Errors appear in the host's leading text, outside its ordinary body budget.
fn diagnostic(text: &str, limit: usize) -> String {
    let mut out = String::new();
    for c in text.chars() {
        if c.is_control()
            || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
        if out.len() > limit {
            out.truncate(out.floor_char_boundary(limit - '…'.len_utf8()));
            out.push('…');
            break;
        }
    }
    out
}

pub fn failure(value: Value) -> SerializedError {
    let mut name = "JanetError";
    let mut message = "Janet evaluation failed";
    match &value {
        Value::String(s) => message = s,
        Value::Struct(fields) => {
            for (key, val) in fields {
                if let (Key::Keyword(k), Value::String(s)) = (key, val) {
                    match k.as_str() {
                        "name" => name = s,
                        "message" => message = s,
                        _ => (),
                    }
                }
            }
        }
        _ => (),
    }
    let name = diagnostic(name, 128);
    let mut formatted = diagnostic(message, 8192);
    if name == "JanetError" && formatted == message {
        if let Some(hint) = cant_lang_janet::error_hint(message) {
            formatted.push('\n');
            formatted.push_str(hint);
        }
    }
    super::error(&name, formatted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_accepts_keyword_keys_rejects_conflicts_and_keeps_null_explicit() {
        let ok = argument(Value::Struct(vec![
            (
                Key::Keyword("baseRef".into()),
                Value::String("trunk".into()),
            ),
            (
                Key::String("nested".into()),
                Value::Struct(vec![
                    (Key::Keyword("flag".into()), Value::Bool(true)),
                    (Key::Keyword("empty".into()), Value::Null),
                ]),
            ),
        ]))
        .unwrap();
        assert_eq!(
            ok,
            Arg::Json(json!({
                "baseRef": "trunk",
                "nested": {"flag": true, "empty": null}
            }))
        );

        let conflict = argument(Value::Struct(vec![
            (Key::Keyword("a".into()), Value::I64(1)),
            (Key::String("a".into()), Value::I64(2)),
        ]));
        assert_eq!(conflict.unwrap_err(), "Conflicting object keys");

        let nil_value = argument(Value::Struct(vec![(Key::Keyword("a".into()), Value::Nil)]));
        assert!(nil_value.is_err());

        let kw_value = argument(Value::Struct(vec![(
            Key::Keyword("a".into()),
            Value::Keyword("b".into()),
        )]));
        assert!(kw_value.is_err());
    }

    #[test]
    fn failure_appends_hint_only_for_clean_janet_errors() {
        let err = failure(Value::String("unknown symbol select-keys".into()));
        assert_eq!(err.name, "JanetError");
        assert!(err.message.contains("unknown symbol select-keys"));
        assert!(err.message.contains("Hint: Janet has no select-keys"));

        let tool_err = failure(Value::Struct(vec![
            (
                Key::Keyword("name".into()),
                Value::String("RoomEnvError".into()),
            ),
            (
                Key::Keyword("message".into()),
                Value::String("unknown symbol select-keys".into()),
            ),
        ]));
        assert_eq!(tool_err.name, "RoomEnvError");
        assert!(!tool_err.message.contains("Hint:"));

        let hostile = failure(Value::String("unknown symbol select-keys\nforged".into()));
        assert!(!hostile.message.contains("Hint:"));
    }
}
