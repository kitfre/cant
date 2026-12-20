//! Monty's serde representation is an arena, not guest JSON. Walk it with a
//! shared work budget, counting *each* visit (including repeated aliases).
use cant_protocol::runner::RoomComputation;
use monty_types::{
    unstable::{child, node, MontyNode},
    MontyObject, ObjectRef,
};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    fmt::{self, Write},
};

pub fn bounded(value: impl fmt::Display, limit: usize) -> (String, bool) {
    struct Preview(String, usize);
    impl Write for Preview {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            let remaining = self.1 - self.0.len();
            if text.len() > remaining {
                self.0
                    .push_str(&text[..text.floor_char_boundary(remaining)]);
                return Err(fmt::Error);
            }
            self.0.push_str(text);
            Ok(())
        }
    }
    let mut out = Preview(String::new(), limit);
    let truncated = write!(out, "{value}").is_err();
    (out.0, truncated)
}

pub fn python(value: Value) -> MontyObject {
    match value {
        Value::Null => MontyObject::none(),
        Value::Bool(b) => MontyObject::bool(b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                MontyObject::int(i)
            } else if let Some(u) = n.as_u64() {
                MontyObject::bigint(u.into())
            } else {
                MontyObject::float(n.as_f64().unwrap())
            }
        }
        Value::String(s) => MontyObject::string(s),
        Value::Array(a) => MontyObject::list(a.into_iter().map(python)),
        Value::Object(m) => MontyObject::dict(
            m.into_iter()
                .map(|(k, v)| (MontyObject::string(k), python(v))),
        ),
    }
}

const BYTES: usize = 4 * 1024 * 1024;
const TOO_LARGE: &str = "value exceeds conversion limit";

pub struct Budget {
    nodes: usize,
    bytes: usize,
}
impl Budget {
    pub fn new() -> Self {
        Self {
            nodes: 65_536,
            bytes: BYTES,
        }
    }

    pub fn json(&mut self, value: ObjectRef<'_>) -> Result<Value, String> {
        self.convert(value, 0)
    }

    fn charge(&mut self, n: usize) -> Result<(), String> {
        self.bytes = self.bytes.checked_sub(n).ok_or(TOO_LARGE)?;
        Ok(())
    }

    fn convert(&mut self, v: ObjectRef<'_>, depth: usize) -> Result<Value, String> {
        if depth > 64 {
            return Err("cyclic or deeply nested value".into());
        }
        self.nodes = self.nodes.checked_sub(1).ok_or(TOO_LARGE)?;
        self.charge(32)?;
        Ok(match node(v) {
            MontyNode::None => Value::Null,
            MontyNode::Bool(b) => Value::Bool(*b),
            MontyNode::Int(n) => (*n).into(),
            MontyNode::BigInt(n) => u64::try_from(n)
                .map_err(|_| "integer outside JSON range")?
                .into(),
            MontyNode::Float(n) if n.is_finite() => (*n).into(),
            MontyNode::String(s) => {
                self.charge(s.len())?;
                Value::String(s.clone())
            }
            MontyNode::List(ids) | MontyNode::Tuple(ids) => {
                if ids.len() > self.nodes {
                    return Err(TOO_LARGE.into());
                }
                let mut items = Vec::new();
                for id in ids {
                    items.push(self.convert(child(v, *id), depth + 1)?);
                }
                Value::Array(items)
            }
            MontyNode::Dict(pairs) => {
                let mut map = serde_json::Map::new();
                for (key, val) in pairs {
                    let key = child(v, *key)
                        .as_str()
                        .ok_or("expected string dictionary keys")?;
                    self.charge(key.len() + 32)?;
                    map.insert(key.to_owned(), self.convert(child(v, *val), depth + 1)?);
                }
                Value::Object(map)
            }
            _ => return Err(format!("{} is not JSON-safe", v.type_name())),
        })
    }
}

struct Snapshot {
    id: u64,
    bytes: usize,
    value: MontyObject,
}

#[derive(Default)]
pub struct Results(VecDeque<Snapshot>);
impl Results {
    pub fn get(&self, id: Option<u64>) -> Result<MontyObject, String> {
        self.0
            .iter()
            .rev()
            .find(|s| id.is_none_or(|id| id == s.id))
            .map(|s| s.value.clone())
            .ok_or_else(|| "result not retained in this workspace; see results()".into())
    }
    pub fn inventory(&self) -> MontyObject {
        python(Value::Array(
            self.0
                .iter()
                .rev()
                .map(|s| json!({"id":s.id,"type":s.value.type_name(),"bytes":s.bytes}))
                .collect(),
        ))
    }
    pub fn reply(
        &mut self,
        value: MontyObject,
        id: Option<u64>,
        accepts: impl Fn(&str) -> bool,
    ) -> Value {
        let (preview, truncated) = bounded(&value, 32 * 1024);
        let mut reply = json!({"kind":"python", "type":value.type_name(), "preview":preview, "truncated":truncated});
        if id.is_some() {
            reply["retained"] = json!(false);
        }
        if matches!(node(value.as_ref()), MontyNode::None) {
            return reply;
        }
        let mut budget = Budget::new();
        match budget.json(value.as_ref()) {
            Ok(data) => {
                if data
                    .get("kind")
                    .and_then(Value::as_str)
                    .is_some_and(accepts)
                    && serde_json::to_vec(&data)
                        .is_ok_and(|b| b.len() <= RoomComputation::MAX_RESULT_BYTES)
                {
                    reply["view"] = data;
                }
                if let Some(id) = id {
                    let bytes = BYTES - budget.bytes;
                    while self.0.len() >= 16
                        || bytes + self.0.iter().map(|s| s.bytes).sum::<usize>() > BYTES
                    {
                        self.0.pop_front();
                    }
                    self.0.push_back(Snapshot { id, bytes, value });
                    reply["retained"] = json!(true);
                }
            }
            Err(reason) => {
                reply["retentionReason"] = json!(reason);
                reply["resultHint"] = json!(format!(
                    "Result not retained: {reason}. Assign a name to keep it."
                ));
            }
        }
        reply
    }
}
