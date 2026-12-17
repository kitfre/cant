//! Explicit recovery across runner failures, independent of the guest heap.
//! Only data crosses this boundary. In particular a source string is never evaluated.
use crate::capability::{
    ArgumentMode, CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta,
};
use async_trait::async_trait;
use serde_json::{json, Map, Value};
use std::sync::{Arc, Mutex};

// Leave room to retrieve the entire record within the runner's JSON node/byte limits.
const MAX_BYTES: usize = 96 * 1024;
const MAX_PINS: usize = 128;

#[derive(Default)]
pub struct Pins(Mutex<Map<String, Value>>);

#[derive(Clone, Copy)]
enum Op {
    Pin,
    Unpin,
    List,
}

impl Pins {
    fn apply(&self, op: Op, args: Value) -> Result<Value, CapabilityError> {
        let mut pins = self.0.lock().unwrap();
        if matches!(op, Op::List) {
            return Ok(Value::Object(pins.clone()));
        }
        let key = args["key"]
            .as_str()
            .filter(|k| !k.trim().is_empty())
            .ok_or_else(|| {
                CapabilityError::invalid_args("workspace", "expected a non-empty key")
            })?;
        if matches!(op, Op::Unpin) {
            return Ok(Value::Bool(pins.remove(key).is_some()));
        }
        let value = args
            .get("value")
            .ok_or_else(|| CapabilityError::invalid_args("workspace.pin", "missing value"))?;
        // Commit after checking the whole candidate. Never evict someone else's recovery data.
        let mut next = pins.clone();
        next.insert(key.to_owned(), value.clone());
        let bytes = serde_json::to_vec(&next).unwrap().len();
        if next.len() > MAX_PINS || bytes > MAX_BYTES {
            return Err(CapabilityError::exec(
                "PinLimitError",
                "workspace pins exceed 128 keys or 96 KiB; unpin or save a smaller value",
            ));
        }
        *pins = next;
        Ok(json!({"count": pins.len(), "bytes": bytes}))
    }
}

struct WorkspaceOp(Op, CapabilityMeta);

#[async_trait]
impl Capability for WorkspaceOp {
    fn meta(&self) -> &CapabilityMeta {
        &self.1
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        ctx.pins.apply(self.0, args)
    }
}

pub fn register(catalog: &CapabilityCatalog) {
    for (op, name, description, fields) in [
        (Op::Pin, "pin", "Keep JSON data or literal helper source across runner failures (128 keys, 96 KiB total). Never replayed. Reset, close or daemon shutdown clears pins.", &["key", "value"][..]),
        (Op::Unpin, "unpin", "Remove a workspace pin; return whether it existed.", &["key"][..]),
        (Op::List, "pins", "Return the current workspace's pinned record. No code is executed.", &[][..]),
    ] {
        let properties: Map<_,_> = fields.iter().map(|&k| (k.to_owned(), if k=="key" {json!({"type":"string"})} else {json!({})})).collect();
        catalog.register(Arc::new(WorkspaceOp(op, CapabilityMeta {
            tool_name: format!("__cant_workspace_{name}"),
            api_path: vec!["workspace".into(), name.into()],
            description: description.into(),
            params_schema: json!({"type":"object", "additionalProperties":false, "properties":properties, "required":fields}),
            result_schema: match op {
                Op::Pin => json!({
                    "type": "object",
                    "required": ["count", "bytes"],
                    "properties": {
                        "count": { "type": "integer" },
                        "bytes": { "type": "integer" }
                    }
                }),
                Op::Unpin => json!({ "type": "boolean" }),
                Op::List => json!({ "type": "object", "additionalProperties": true }),
            },
            argument_mode: ArgumentMode::Single,
            language_hints: Map::from_iter([("steel".into(), json!({"positional":fields}))]),
        })));
    }
}

#[test]
fn pin_overflow_is_atomic_and_null_is_data() {
    let pins = Pins::default();
    pins.apply(Op::Pin, json!({"key":"x", "value":null}))
        .unwrap();
    assert!(pins
        .apply(Op::Pin, json!({"key":"x", "value":"a".repeat(MAX_BYTES)}))
        .is_err());
    assert_eq!(pins.apply(Op::List, json!({})).unwrap(), json!({"x":null}));
    assert_eq!(pins.apply(Op::Unpin, json!({"key":"x"})).unwrap(), true);
}
