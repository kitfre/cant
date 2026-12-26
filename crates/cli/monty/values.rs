//! Monty's serde representation is an arena, not guest JSON. Walk it with a
//! shared work budget, counting *each* visit (including repeated aliases).
mod decode;
mod preview;
pub use decode::{decode, RESTORE};
pub use preview::{bounded, Work as PreviewBudget};

use crate::records::{mounted_payload, Layout, Records, MISSING};
use cant_protocol::runner::RoomComputation;
use monty_types::{
    unstable::{self, child, node, MontyNode, NodeId},
    MontyObject, ObjectRef,
};
use serde_json::{json, Value};
use std::collections::VecDeque;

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
                let layout = self
                    .records
                    .and_then(|r| r.layout(v))
                    .ok_or_else(|| format!("{} is not a registered record", v.type_name()))?;
                self.has_records = true;
                self.charge(node(child(v, *class_type)).decoded_size())?;
                match layout {
                    Layout::Sdk(fields) => self.record(v, depth, fields, attrs)?,
                    Layout::Mounted { .. } => {
                        let payload = mounted_payload(v).ok_or("Invalid mounted record payload")?;
                        self.charge("payload".len() + 32)?;
                        self.convert(payload, depth + 1)?
                    }
                }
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
    pub fn reply(&mut self, value: MontyObject, id: Option<u64>, records: &Records) -> Value {
        let (preview, cutoff, display) = PreviewBudget::default().render(
            value.as_ref(),
            cant_protocol::display::MAX_SLOT_BYTES,
            Some(records),
        );
        let mut reply = json!({"kind":"python", "type":value.type_name(), "preview":preview, "truncated":cutoff.is_some()});
        if id.is_some() {
            reply["retained"] = json!(false);
        }
        if matches!(node(value.as_ref()), MontyNode::None) {
            return reply;
        }
        let mut budget = Budget::with_records(records);
        let reject = |mut reply: Value, reason: &str| {
            reply["retentionReason"] = json!(reason);
            if cutoff.is_some() {
                let note = if cutoff == Some(preview::Cutoff::Work) {
                    "Preview exceeds work limit. "
                } else {
                    "Preview truncated. "
                };
                reply["resultHint"] = json!(format!(
                    "{note}Result not retained: {reason}. Assign a name to keep it."
                ));
            }
            reply
        };
        let data = match budget.json(value.as_ref()) {
            Ok(data) => data,
            Err(reason) => return reject(reply, &reason),
        };
        // Only the original top-level class can authorize a preview. Never
        // infer it from flattened JSON, nested records or another mount.
        if let Some(Layout::Mounted { preview_kinds }) = records.layout(value.as_ref()) {
            if data
                .get("kind")
                .and_then(Value::as_str)
                .is_some_and(|kind| preview_kinds.iter().any(|k| k == kind))
                && serde_json::to_vec(&data)
                    .is_ok_and(|b| b.len() <= RoomComputation::MAX_RESULT_BYTES)
            {
                reply["view"] = data;
            }
        } else if let (Some(1..), Some(display)) = (id, display) {
            // Only publish after Budget validated every field and absence
            // marker against the pinned SDK layout, never the printed name.
            reply["display"] = json!(display);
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

    fn eval(vm: &mut Vm, records: &Records, results: &Results, source: &str) -> MontyObject {
        let mut wire = Wire::new(
            File::open("/dev/null").unwrap(),
            File::open("/dev/null").unwrap(),
        );
        let bridge = Bridge {
            wire: &mut wire,
            run: "demo",
            inputs: &Default::default(),
            routes: &Default::default(),
            records,
            results,
        };
        vm.eval(source, bridge).unwrap().unwrap()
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
        let reply = results.reply(value, Some(1), registry.records());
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
        let reply = results.reply(value, Some(2), registry.records());
        assert!(reply.get("view").is_none());
        assert_eq!(reply["retained"], true, "{reply}");
        let restored = eval(
            &mut vm,
            registry.records(),
            &results,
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
        );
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
            &crate::modules::Catalog::default(),
            RunnerReplOp::Describe { name: "b".into() },
        )
        .unwrap();
        assert_eq!(row["type"], "FileRead");
        assert_eq!(row["preview"], "<FileRead>");
        assert!(vm
            .isolated("b.text = 'edited'", NamedValues::new())
            .is_err());
    }

    fn mount_roles(vm: &mut Vm, records: &mut Records) {
        let samples = vm
            .definitions(
                "import demo\n(demo.Card({}), demo.Line({}))",
                NamedValues::new(),
                Some((
                    "demo",
                    monty_types::ModuleFile {
                        path: "/demo.py".into(),
                        source: r#"
from dataclasses import dataclass
@dataclass(frozen=True)
class Card:
    payload: dict
@dataclass(frozen=True)
class Line:
    payload: dict
"#
                        .into(),
                    },
                )),
            )
            .unwrap();
        let samples = samples.as_ref().items().unwrap();
        records
            .register_mounted("Card", samples[0], &["demo/card".into()])
            .unwrap();
        records.register_mounted("Line", samples[1], &[]).unwrap();
        assert!(records
            .register_mounted("Line", samples[1], &["demo/card".into()])
            .is_err());
    }

    #[test]
    fn mounted_snapshots_keep_roles_and_aliases_but_wire_is_only_data() {
        let mut vm = Vm::new();
        let mut sdk = crate::sdk::install(&mut vm).unwrap();
        let records = &mut sdk.records;
        mount_roles(&mut vm, records);
        let value = vm
            .isolated(
                r#"
from demo import Card, Line
page = cant.FileRead(
    text='ab', complete=True, coverage_complete=True, start_line=1, end_line=1,
    total_lines=1, total_bytes=2, sha256='abc', next_offset=None,
)
line = Line({'page':page, 'userKey':None, '_cant_missing':1})
card = Card({'kind':'demo/card', 'lines':(line, line)})
card
"#,
                NamedValues::new(),
            )
            .unwrap();
        let mut results = Results::default();
        let reply = results.reply(value, Some(1), records);
        assert_eq!(reply["retained"], true, "{reply}");
        let line = json!({
            "page": {"text":"ab", "complete":true, "coverageComplete":true, "startLine":1,
                     "endLine":1, "totalLines":1, "totalBytes":2, "sha256":"abc"},
            "userKey":null, "_cant_missing":1,
        });
        let data = json!({"kind":"demo/card", "lines":[line, line]});
        assert_eq!(reply["view"], data);
        let recalled = eval(
            &mut vm,
            records,
            &results,
            r#"
line.payload.clear()
card.payload.clear()
seen = []
def trap(*args): seen.append(1)
kind, seq = type, tuple
Card.__init__ = Line.__init__ = trap
Card.__repr__ = Line.__repr__ = trap
demo.Card = demo.Line = _cant_restore = object = id = tuple = list = type = trap
copy = results.get(1)
a, b = copy.payload['lines']
assert kind(copy) is Card and copy is not card
assert kind(copy.payload['lines']) is seq
assert kind(a) is Line and a is b and a is not line
assert kind(a.payload['page']) is cant.FileRead
assert cant.to_wire(copy)['lines'][0]['page']['startLine'] == 1
assert seen == []
copy
"#,
        );
        assert_eq!(results.reply(recalled.clone(), None, records)["view"], data);
        vm.isolated("assert seen == []", NamedValues::new())
            .unwrap();
        let plain = to_wire(records, recalled.as_ref()).unwrap();
        assert_eq!(Budget::new().json(plain.as_ref()).unwrap(), data);
        assert!(results.reply(plain, Some(2), records).get("view").is_none());
    }

    #[test]
    fn only_the_owning_top_level_role_and_bounded_kind_preview() {
        let mut vm = Vm::new();
        let mut records = Records::default();
        mount_roles(&mut vm, &mut records);
        let other = vm
            .isolated(
                r#"
from dataclasses import dataclass
@dataclass(frozen=True)
class Card:
    payload: dict
raw = {'kind':'demo/card'}
Card(raw)
"#,
                NamedValues::new(),
            )
            .unwrap();
        let mut results = Results::default();
        let fake = results.reply(other.clone(), Some(1), &records);
        assert_eq!(fake["retained"], false);
        assert!(fake.get("view").is_none());
        records
            .register_mounted("Card", other.as_ref(), &["other/card".into()])
            .unwrap();
        for source in [
            "raw",
            "Card(raw)",
            "demo.Line(raw)",
            "demo.Card({'kind':None})",
            "demo.Card({})",
            "demo.Card({'kind':'other/card'})",
            "{'kind':'demo/card', 'nested':demo.Card(raw)}",
            "(demo.Card(raw),)",
        ] {
            let value = vm.isolated(source, NamedValues::new()).unwrap();
            let reply = results.reply(value, Some(1), &records);
            assert_eq!(reply["retained"], true, "{source}: {reply}");
            assert!(reply.get("view").is_none(), "{source}");
        }
        for source in [
            "demo.Card([])",
            "demo.Card({'kind':'demo/card', 1:None})",
            "cycle = demo.Card({'kind':'demo/card'})\ncycle.payload['self'] = cycle\ncycle",
            "bad = demo.Card(raw)\nobject.__setattr__(bad, 'extra', 1)\nbad",
            "demo.Card({'kind':'demo/card', 'items':[demo.Line({'text':'x'*65536})]*64})",
        ] {
            let value = vm.isolated(source, NamedValues::new()).unwrap();
            let reply = results.reply(value, Some(2), &records);
            assert_eq!(reply["retained"], false, "{source}");
            assert!(reply.get("view").is_none(), "{source}");
        }
        let max = RoomComputation::MAX_RESULT_BYTES - r#"{"kind":"demo/card","text":""}"#.len();
        for size in [max, max + 1] {
            let value = vm
                .isolated(
                    &format!("demo.Card({{'kind':'demo/card', 'text':'x'*{size}}})"),
                    NamedValues::new(),
                )
                .unwrap();
            let data = Budget::with_records(&records).json(value.as_ref()).unwrap();
            assert_eq!(data["text"].as_str().unwrap().len(), size);
            let reply = results.reply(value, Some(3), &records);
            assert_eq!(reply["retained"], true);
            assert_eq!(reply.get("view").is_some(), size == max);
        }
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
        let reply = results.reply(value, Some(1), records);
        assert_eq!(reply["retained"], true, "{reply}");
        let preview = reply["preview"].as_str().unwrap();
        assert!(!preview.contains("_cant_missing="));
        assert_eq!(preview.matches("'_cant_missing': [1]").count(), 2);
        assert!(reply.get("display").is_none());
        let restored = eval(&mut vm, records, &results, "cant.to_wire(results.get(1))");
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
            assert!(results
                .reply(bad, Some(2), records)
                .get("display")
                .is_none());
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
            let reply = results.reply(page.clone(), Some(id), registry.records());
            assert_eq!(reply["retained"], true);
            assert_eq!(reply["truncated"], true);
            assert_eq!(reply["preview"].as_str().unwrap().len(), 32 * 1024);
            assert!(reply.get("display").is_none());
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
            let reply = results.reply(value, Some(1), registry.records());
            assert_eq!(reply["retained"], false);
            assert!(reply["retentionReason"].as_str().unwrap().contains(reason), "{reply}");
            assert!(reply.get("view").is_none());
            assert!(reply.get("display").is_none());
            assert!(results.get(None).is_err());
        }
    }
}
