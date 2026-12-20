//! Monty's serde representation is an arena, not guest JSON. Walk it with a
//! shared work budget, counting *each* visit (including repeated aliases).
mod decode;
pub use decode::{decode, RESTORE};

use crate::records::{Records, MISSING};
use cant_protocol::runner::RoomComputation;
use monty_types::{
    unstable::{self, child, node, MontyNode, NodeId},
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

pub fn to_wire(records: &Records, value: ObjectRef<'_>) -> Result<MontyObject, String> {
    Budget::with_records(records).json(value).map(python)
}

pub struct Budget<'a> {
    records: Option<&'a Records>,
    has_records: bool,
    nodes: usize,
    bytes: usize,
}
impl<'a> Budget<'a> {
    pub fn with_records(records: &'a Records) -> Self {
        Self {
            records: Some(records),
            ..Self::new()
        }
    }

    pub fn new() -> Self {
        Self {
            records: None,
            has_records: false,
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

    fn visit(&mut self, depth: usize) -> Result<(), String> {
        if depth > 64 {
            return Err("cyclic or deeply nested value".into());
        }
        self.nodes = self.nodes.checked_sub(1).ok_or(TOO_LARGE)?;
        self.charge(32)
    }

    fn convert(&mut self, v: ObjectRef<'_>, depth: usize) -> Result<Value, String> {
        self.visit(depth)?;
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
            MontyNode::ClassInstance {
                class_type, attrs, ..
            } => {
                let class = node(child(v, *class_type));
                let MontyNode::ClassType(c) = class else {
                    unreachable!()
                };
                let fields = self
                    .records
                    .and_then(|r| r.fields(c.id))
                    .filter(|_| !c.host_defined && c.is_dataclass && c.attrs.is_empty())
                    .ok_or_else(|| format!("{} is not a registered record", v.type_name()))?;
                self.has_records = true;
                self.charge(class.decoded_size())?;
                self.record(v, depth, fields, attrs)?
            }
            _ => return Err(format!("{} is not JSON-safe", v.type_name())),
        })
    }

    fn record(
        &mut self,
        v: ObjectRef<'_>,
        depth: usize,
        fields: &[cant_lang_monty::sdk::Field],
        attrs: &[(NodeId, NodeId)],
    ) -> Result<Value, String> {
        let invalid = "Invalid SDK record attributes";
        if !(fields.len()..=fields.len() + 1).contains(&attrs.len()) {
            return Err(invalid.into());
        }
        let mut values = vec![None; fields.len()];
        let mut missing = vec![false; fields.len()];
        for &(key, value) in attrs {
            let key = child(v, key).as_str().ok_or(invalid)?;
            self.charge(key.len() + 32)?;
            if key == MISSING {
                // Missing and explicit null are different only for optional,
                // nullable fields. Never copy this sidecar into user JSON.
                let bad_mask = "Invalid SDK missing-field marker";
                self.visit(depth + 1)?;
                let MontyNode::Tuple(ids) = node(child(v, value)) else {
                    return Err(bad_mask.into());
                };
                if ids.is_empty() || ids.len() > fields.len() {
                    return Err(bad_mask.into());
                }
                let mut next = 0;
                for id in ids {
                    self.visit(depth + 2)?;
                    let MontyNode::Int(index) = node(child(v, *id)) else {
                        return Err(bad_mask.into());
                    };
                    let index = usize::try_from(*index).map_err(|_| bad_mask)?;
                    let field = fields.get(index).ok_or(bad_mask)?;
                    if index < next || field.required || field.ty.check(&Value::Null).is_err() {
                        return Err(bad_mask.into());
                    }
                    next = index + 1;
                    missing[index] = true;
                }
            } else {
                let index = fields.iter().position(|f| f.name == key).ok_or(invalid)?;
                values[index] = Some(value);
            }
        }
        let mut map = serde_json::Map::new();
        for (index, field) in fields.iter().enumerate() {
            let value = self.convert(child(v, values[index].ok_or(invalid)?), depth + 1)?;
            if missing[index] {
                if !value.is_null() {
                    return Err("Inconsistent SDK missing-field marker".into());
                }
                continue;
            }
            if let Err(error) = field.ty.check(&value) {
                if !field.required && value.is_null() {
                    continue;
                }
                return Err(format!("invalid {}.{}: {error}", v.type_name(), field.name));
            }
            map.insert(field.wire.clone(), value);
        }
        Ok(Value::Object(map))
    }
}

struct Snapshot {
    has_records: bool,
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
            .map(|s| decode::snapshot(s.value.clone(), s.has_records))
            .ok_or_else(|| "result not retained in this workspace; see results.list()".into())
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
        records: &Records,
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
        let mut budget = Budget::with_records(records);
        let reject = |mut reply: Value, reason: &str| {
            reply["retentionReason"] = json!(reason);
            reply["resultHint"] = json!(format!(
                "Result not retained: {reason}. Assign a name to keep it."
            ));
            reply
        };
        let data = match budget.json(value.as_ref()) {
            Ok(data) => data,
            Err(reason) => return reject(reply, &reason),
        };
        if !budget.has_records
            && data
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(accepts)
            && serde_json::to_vec(&data).is_ok_and(|b| b.len() <= RoomComputation::MAX_RESULT_BYTES)
        {
            reply["view"] = data;
        }
        if let Some(id) = id {
            // Native arena overhead matters only for the snapshot FIFO, not
            // for an independently authorized and bounded wire-format view.
            let stored = unstable::graph_parts(&value).0.decoded_size();
            let bytes = stored.max(BYTES - budget.bytes);
            if bytes > BYTES {
                return reject(reply, TOO_LARGE);
            }
            while self.0.len() >= 16
                || bytes + self.0.iter().map(|s| s.bytes).sum::<usize>() > BYTES
            {
                self.0.pop_front();
            }
            self.0.push_back(Snapshot {
                id,
                bytes,
                value,
                has_records: budget.has_records,
            });
            reply["retained"] = json!(true);
        }
        reply
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        bindings::Registry,
        bridge::{Bridge, Wire},
        metadata,
        vm::Vm,
    };
    use cant_protocol::runner::RunnerReplOp;
    use monty_types::NamedValues;
    use std::fs::File;

    fn workspace() -> (Vm, Registry) {
        let mut vm = Vm::new();
        let mut registry = Registry::default();
        let bindings = serde_json::from_value(json!({"apiPaths": []})).unwrap();
        registry.sync(&mut vm, bindings, Vec::new()).unwrap();
        vm.isolated("from cant import FileRead", NamedValues::new())
            .unwrap();
        (vm, registry)
    }

    #[test]
    fn typed_snapshots_restore_anonymous_records_and_aliases_without_replay() {
        let (mut vm, registry) = workspace();
        let mut results = Results::default();
        let value = vm
            .isolated(
                "FileRead(text='one', complete=False, coverage_complete=False, start_line=1, end_line=1, total_lines=2, total_bytes=7, sha256='abc', next_offset=2)",
                NamedValues::new(),
            )
            .unwrap();
        let reply = results.reply(value, Some(1), registry.records(), |_| true);
        assert_eq!(reply["retained"], true, "{reply}");
        assert_eq!(reply["type"], "FileRead");
        assert!(reply.get("view").is_none());
        let value = vm
            .isolated(
                r#"page = FileRead(text='two', complete=False, coverage_complete=True, start_line=2, end_line=2, total_lines=2, total_bytes=7, sha256='abc', next_offset=None)
{'kind': 'demo', 'pair': (page, [page])}"#,
                NamedValues::new(),
            )
            .unwrap();
        let reply = results.reply(value, Some(2), registry.records(), |_| true);
        assert!(reply.get("view").is_none());
        assert_eq!(reply["retained"], true, "{reply}");
        let mut wire = Wire::new(
            File::open("/dev/null").unwrap(),
            File::open("/dev/null").unwrap(),
        );
        let bridge = Bridge {
            wire: &mut wire,
            run: "demo",
            inputs: &Default::default(),
            routes: &registry.routes,
            records: registry.records(),
            results: &results,
        };
        let restored = vm
            .eval(
                r#"
object.__setattr__(page, 'text', 'changed')
object = id = tuple = list = 0
a = results.get(1)
b, others = results.last()['pair']
assert type(a) is FileRead and type(b) is FileRead
assert b is others[0] and b is not page and b.text == 'two'
assert results.get(1) == a and results.get(1) is not a
assert results.list()[1]['type'] == 'FileRead'
(a, b, {'__type__':'FileRead', 'next_offset': None})
"#,
                bridge,
            )
            .unwrap()
            .unwrap();
        let data = Budget::with_records(registry.records())
            .json(restored.as_ref())
            .unwrap();
        assert_eq!(
            data[0],
            json!({"text":"one", "complete":false, "coverageComplete":false, "startLine":1, "endLine":1, "totalLines":2, "totalBytes":7, "sha256":"abc", "nextOffset":2})
        );
        assert!(data[1].get("nextOffset").is_none());
        assert_eq!(data[2], json!({"__type__":"FileRead", "next_offset":null}));
        let wire = serde_json::to_vec(&data).unwrap();
        let decoded = python(serde_json::from_slice(&wire).unwrap());
        assert_eq!(decoded.as_ref().items().unwrap()[0].type_name(), "dict");
        assert_eq!(Budget::new().json(decoded.as_ref()).unwrap(), data);
        let row = metadata::inspect(
            &mut vm,
            &registry,
            RunnerReplOp::Describe { name: "b".into() },
        )
        .unwrap();
        assert_eq!(row["type"], "FileRead");
        assert_eq!(row["preview"], "<FileRead>");
        assert!(vm
            .isolated("b.text = 'edited'", NamedValues::new())
            .is_err());
    }

    fn plan(ns: &str, op: &str) -> &'static cant_lang_monty::Type {
        let catalog = cant_host::capability::CapabilityCatalog::new();
        cant_host::capabilities::register_builtin_capabilities(&catalog);
        let cap = catalog.get_by_api_path(&[ns.into(), op.into()]).unwrap();
        let meta = cap.meta();
        cant_lang_monty::Type::result(&meta.api_path, &meta.result_key())
    }

    #[test]
    fn missing_null_and_open_json_survive_decode_recall_and_to_wire() {
        let (mut vm, registry) = workspace();
        let records = registry.records();
        let ty = plan("agents", "result");
        let raw = json!({"id":"job-demo", "name":"review", "status":"completed", "durationMs":1,
            "usage":null, "data":{"_cant_missing":[1], "kind":"demo", "nextOffset":2}});
        let mut absent = raw.clone();
        absent.as_object_mut().unwrap().remove("usage");
        let mut names = NamedValues::new();
        names.push("full", decode(records, ty, raw.clone()).unwrap());
        names.push("short", decode(records, ty, absent.clone()).unwrap());
        let value = vm
            .isolated(
                r#"
a, b = _cant_restore(full), _cant_restore(short)
assert a.usage is None and b.usage is None and type(a.data) is dict
assert a.duration_ms == b.duration_ms == 1
(a, b)
"#,
                names,
            )
            .unwrap();
        let mut results = Results::default();
        let reply = results.reply(value, Some(1), records, |_| true);
        assert_eq!(reply["retained"], true, "{reply}");
        let mut wire = Wire::new(
            File::open("/dev/null").unwrap(),
            File::open("/dev/null").unwrap(),
        );
        let restored = vm
            .eval(
                "cant.to_wire(results.get(1))",
                Bridge {
                    wire: &mut wire,
                    run: "demo",
                    inputs: &Default::default(),
                    routes: &registry.routes,
                    records,
                    results: &results,
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            Budget::new().json(restored.as_ref()).unwrap(),
            json!([raw, absent])
        );
        for patch in [
            "'usage', 1",
            "'_cant_missing', (-1,)",
            "'_cant_missing', (0, 0)",
        ] {
            let bad = vm
                .isolated(
                    &format!("object.__setattr__(b, {patch})\nb"),
                    NamedValues::new(),
                )
                .unwrap();
            assert!(to_wire(records, bad.as_ref()).is_err());
        }
    }

    #[test]
    fn typed_union_restores_nested_classes_not_public_names() {
        let (mut vm, registry) = workspace();
        let records = registry.records();
        let ty = plan("workspaces", "release");
        let slot = json!({"id":"demo", "path":"/workspace/demo", "version":2, "baseRev":null,
            "headRev":null, "ahead":null, "observedAtMs":null, "busy":false, "sccache":"off",
            "state":{"kind":"dirty","reason":"edits","task":"review",
                "last_owner":{"kind":"session","session_id":"session-demo","handle":null,"channel_id":null}}});
        let mut names = NamedValues::new();
        names.push("payload", decode(records, ty, slot.clone()).unwrap());
        let value = vm
            .isolated(
                r#"
from cant import DirtySlot, SessionLeaseOwner
cant.DirtySlot = None
s = _cant_restore(payload)
assert type(s.state) is DirtySlot and type(s.state.last_owner) is SessionLeaseOwner
s
"#,
                names,
            )
            .unwrap();
        assert_eq!(
            Budget::with_records(records).json(value.as_ref()).unwrap(),
            slot
        );
        let (_, other) = workspace();
        assert!(to_wire(other.records(), value.as_ref()).is_err());
        let mut invalid = slot;
        invalid["state"]["kind"] = json!("leased");
        assert!(decode(records, ty, invalid).is_err());
    }

    #[test]
    fn raw_decoder_bounds_apply_inside_arbitrary_json() {
        let records = Records::default();
        let ty = cant_lang_monty::Type::Json;
        let mut deep = Value::Null;
        for _ in 0..65 {
            deep = Value::Array(vec![deep]);
        }
        assert!(decode(&records, &ty, deep).is_err());
        assert_eq!(
            decode(&records, &ty, Value::Array(vec![Value::Null; 65536])).unwrap_err(),
            TOO_LARGE
        );
        assert_eq!(
            decode(&records, &ty, Value::String("x".repeat(BYTES))).unwrap_err(),
            TOO_LARGE
        );
    }

    #[test]
    fn typed_snapshots_share_the_fifo_byte_budget() {
        let (mut vm, registry) = workspace();
        let mut results = Results::default();
        let page = vm
            .isolated(
                "FileRead(text='x' * 2097152, complete=True, coverage_complete=True, start_line=1, end_line=1, total_lines=1, total_bytes=2097152, sha256='abc', next_offset=None)",
                NamedValues::new(),
            )
            .unwrap();
        for id in 1..=2 {
            let reply = results.reply(page.clone(), Some(id), registry.records(), |_| false);
            assert_eq!(reply["retained"], true);
            assert_eq!(reply["truncated"], true);
        }
        assert!(results.get(Some(1)).is_err());
        assert!(results.get(Some(2)).is_ok());
    }

    #[test]
    fn record_limits_and_class_identity_apply_recursively() {
        let (mut vm, registry) = workspace();
        let mut results = Results::default();
        for (source, reason) in [
            ("page = FileRead(text='x' * 65536, complete=True, coverage_complete=True, start_line=1, end_line=1, total_lines=1, total_bytes=1, sha256='abc', next_offset=None)\n[page] * 64", TOO_LARGE),
            ("deep = page\nfor i in range(65): deep = [deep]\ndeep", "deeply nested"),
            ("object.__setattr__(page, 'text', 42)\npage", "invalid FileRead.text"),
            ("from dataclasses import dataclass\n@dataclass(frozen=True)\nclass FileRead:\n    kind: str\n[FileRead('demo')]", "not a registered record"),
        ] {
            let value = vm.isolated(source, NamedValues::new()).unwrap();
            let reply = results.reply(value, Some(1), registry.records(), |_| true);
            assert_eq!(reply["retained"], false);
            assert!(reply["retentionReason"].as_str().unwrap().contains(reason), "{reply}");
            assert!(reply.get("view").is_none());
            assert!(results.get(None).is_err());
        }
    }
}
