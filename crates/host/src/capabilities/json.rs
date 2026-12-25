//! Shared JSON values, not SDK records: object keys are always literal strings.
use crate::capability::{
    Arguments, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use async_trait::async_trait;
use serde_json::{json, Value};
use std::sync::Arc;

pub(super) const MAX_BYTES: usize = 256 * 1024;
// Match the Janet and Monty conversion budgets, including the root value.
const MAX_DEPTH: usize = 64;
const MAX_VALUES: usize = 65_536;

fn check(value: &Value, depth: usize, count: &mut usize) -> Result<(), &'static str> {
    *count += 1;
    if *count > MAX_VALUES || depth > MAX_DEPTH {
        return Err("JSON exceeds 65,536 values or depth 64");
    }
    let visit = |child: &Value| check(child, depth + 1, count);
    match value {
        Value::Array(items) => items.iter().try_for_each(visit),
        Value::Object(map) => map.values().try_for_each(visit),
        // All guests must be able to represent the number, including JavaScript.
        Value::Number(n) if n.as_f64().is_none_or(|x| x.abs() >= (1_u64 << 53) as f64) => {
            Err("JSON number outside the safe range; use a string for large integers")
        }
        _ => Ok(()),
    }
}

fn check_size(text: &str) -> Result<(), &'static str> {
    if text.len() > MAX_BYTES {
        return Err("JSON text exceeds 256 KiB");
    }
    Ok(())
}

pub(super) fn stringify(value: &Value) -> Result<String, String> {
    check(value, 0, &mut 0)?;
    let text = value.to_string();
    check_size(&text)?;
    Ok(text)
}

fn encode(value: &Value) -> Result<Value, String> {
    stringify(value).map(Value::String)
}

fn decode(value: &Value) -> Result<Value, String> {
    parse(value.as_str().ok_or("expected JSON text")?)
}

pub(super) fn parse(text: &str) -> Result<Value, String> {
    check_size(text)?;
    let data = serde_json::from_str(text).map_err(|e| e.to_string())?;
    check(&data, 0, &mut 0)?;
    Ok(data)
}

type Convert = fn(&Value) -> Result<Value, String>;
struct JsonOp(CapabilityMeta, Convert);

#[async_trait]
impl Capability for JsonOp {
    fn meta(&self) -> &CapabilityMeta {
        &self.0
    }

    async fn call(&self, _: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        (self.1)(&args).map_err(|e| CapabilityError::invalid_args(self.0.public_name(), e))
    }
}

pub fn register(catalog: &CapabilityCatalog) {
    let add = |name: &str, description: &str, params_schema, result_schema, convert: Convert| {
        let meta = CapabilityMeta {
            tool_name: format!("__cant_json_{name}"),
            api_path: vec!["json".into(), name.into()],
            description: format!(
                "{description} Up to 256 KiB of text, 65,536 values, depth 64. Numbers must have magnitude below 2^53."
            ),
            params_schema,
            result_schema,
            arguments: Arguments::Inferred,
        };
        catalog.register(Arc::new(JsonOp(meta, convert)));
    };
    add(
        "encode",
        "Encode one JSON value as compact text.",
        json!({}),
        json!({"type":"string"}),
        encode,
    );
    add(
        "decode",
        "Parse JSON text to decode a value, preserving string keys and nulls.",
        json!({"type":"string"}),
        json!({}),
        decode,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_open_data_and_scalars() {
        for data in [
            json!({"nextOffset":false, "next-offset":null, "": ["雪\n", 0.25, 9_007_199_254_740_991_u64]}),
            Value::Null,
            json!(false),
            json!("null"),
        ] {
            assert_eq!(decode(&encode(&data).unwrap()).unwrap(), data);
        }
    }

    #[test]
    fn reject_malformed_input_and_unsafe_numbers() {
        for input in [
            "[1,]",
            "true false",
            "1e999",
            "{\"id\":9007199254740993}",
            "[-9.1e15]",
        ] {
            assert!(decode(&json!(input)).is_err(), "{input}");
        }
        assert!(decode(&Value::Null).is_err());
        assert!(encode(&json!([-(1_i64 << 53)])).is_err());
    }

    #[test]
    fn bound_text_and_guest_conversion_work() {
        let text = Value::String(" ".repeat(MAX_BYTES - 2));
        assert_eq!(decode(&encode(&text).unwrap()).unwrap(), text);
        assert!(encode(&Value::String("\n".repeat(MAX_BYTES / 2))).is_err());
        assert!(decode(&Value::String(format!("{}0", " ".repeat(MAX_BYTES)))).is_err());
        let nested = |n| Value::String(format!("{}0{}", "[".repeat(n), "]".repeat(n)));
        assert!(decode(&nested(MAX_DEPTH)).is_ok());
        assert!(decode(&nested(MAX_DEPTH + 1)).is_err());
        assert!(encode(&Value::Array(vec![Value::Null; MAX_VALUES])).is_err());
    }
}
