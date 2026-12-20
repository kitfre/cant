//! Monty's serde representation is an arena, not guest JSON. Walk it with a
//! shared work budget, counting *each* visit (including repeated aliases).
use crate::sdk::FILE_READ;
use cant_protocol::runner::RoomComputation;
use monty_types::{
    unstable::{self, child, node, MontyNode, NodeId},
    MontyObject, MontyUuid, ObjectRef,
};
use serde_json::{json, Value};
use std::{
    cell::OnceCell,
    collections::VecDeque,
    fmt::{self, Write},
    io,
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

// One VM per runner. Only trusted bootstrap may register a class; a guest
// dataclass with the same name and fields must never acquire its wire schema.
thread_local! {
    static FILE_READ_ID: OnceCell<MontyUuid> = const { OnceCell::new() };
}

pub fn register_file_read(class: &MontyObject) -> io::Result<()> {
    if let MontyNode::ClassType(c) = node(class.as_ref()) {
        if c.name == "FileRead" && c.is_dataclass && !c.host_defined {
            return FILE_READ_ID
                .with(|id| id.set(c.id))
                .map_err(|_| io::Error::other("FileRead already registered"));
        }
    }
    Err(io::Error::other("Expected sandbox FileRead dataclass"))
}

pub struct Budget {
    has_records: bool,
    nodes: usize,
    bytes: usize,
}
impl Budget {
    pub fn new() -> Self {
        Self {
            has_records: false,
            nodes: 65_536,
            bytes: BYTES,
        }
    }

    pub fn json(&mut self, value: ObjectRef<'_>) -> Result<Value, String> {
        self.convert(value, 0)
    }

    fn snapshot(&mut self, value: &MontyObject) -> Result<Value, String> {
        let data = self.json(value.as_ref())?;
        // Bound both repeated conversion work and the native arena retained
        // for replay-free recall (including class metadata and child vectors).
        let stored = unstable::graph_parts(value).0.decoded_size();
        self.bytes = self.bytes.min(BYTES.checked_sub(stored).ok_or(TOO_LARGE)?);
        Ok(data)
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
            MontyNode::ClassInstance {
                class_type, attrs, ..
            } => {
                let class = node(child(v, *class_type));
                let MontyNode::ClassType(c) = class else {
                    unreachable!()
                };
                if !FILE_READ_ID.with(|id| id.get() == Some(&c.id))
                    || c.host_defined
                    || !c.is_dataclass
                {
                    return Err(format!("{} is not a registered record", v.type_name()));
                }
                self.has_records = true;
                self.charge(class.decoded_size())?;
                if attrs.len() != FILE_READ.len() {
                    return Err("unexpected FileRead fields".into());
                }
                let mut map = serde_json::Map::new();
                for (key, value) in attrs {
                    let key = child(v, *key).as_str().ok_or("expected field name")?;
                    self.charge(key.len() + 32)?;
                    let &(_, wire, ty) = FILE_READ
                        .iter()
                        .find(|(name, _, _)| *name == key)
                        .ok_or("unexpected FileRead field")?;
                    let data = self.convert(child(v, *value), depth + 1)?;
                    if key == "next_offset" && data.is_null() {
                        continue; // Missing on the wire for the final page.
                    }
                    let valid = match ty {
                        "str" => data.is_string(),
                        "bool" => data.is_boolean(),
                        "int" | "int | None" => data.is_u64(),
                        _ => false,
                    };
                    if !valid {
                        return Err(format!("invalid FileRead.{key}: expected {ty}"));
                    }
                    map.insert(wire.to_owned(), data);
                }
                Value::Object(map)
            }
            _ => return Err(format!("{} is not JSON-safe", v.type_name())),
        })
    }
}

// Monty imports sandbox instances by UUID, ignoring their attributes. A live
// instance would alias mutable state; an anonymous result may already be gone.
// Send data and a separate post-order list of just the nodes to rebuild. Only
// actual class references cross as types; user dictionaries never carry tags.
impl Snapshot {
    fn payload(&self) -> MontyObject {
        let (mut graph, root) = unstable::into_graph_parts(self.value.clone());
        let mut steps = Vec::new();
        if self.has_records {
            let none = graph.push(MontyNode::None);
            let mut changed = vec![false; none.index()];
            for index in 0..none.0 {
                let id = NodeId(index);
                let entry = graph.node_mut(id);
                let class = if let MontyNode::ClassInstance {
                    class_type, attrs, ..
                } = entry
                {
                    let class = *class_type;
                    *entry = MontyNode::Dict(std::mem::take(attrs));
                    class
                } else {
                    let mut rebuild = false;
                    entry.for_each_child(|child| rebuild |= changed[child.index()]);
                    if !rebuild {
                        continue;
                    }
                    none
                };
                changed[id.index()] = true;
                steps.push(graph.push(MontyNode::Tuple(vec![class, id])));
            }
        }
        let steps = graph.push(MontyNode::List(steps));
        let envelope = graph.push(MontyNode::Tuple(vec![root, steps]));
        unstable::object_from_graph(graph, envelope).expect("fresh envelope root")
    }
}

// Capture builtins before guest code runs. Bypass constructors and setters;
// preserve sharing inside each independent snapshot, even through tuples.
pub const RESULT_HELPERS: &str = r#"
def result(get=result, last=last_result, obj=object, ident=id, kind=type, seq=tuple, array=list):
    def restore(payload):
        root, steps = payload
        if not steps:
            return root
        copies = {}
        def child(value):
            return copies.get(ident(value), value)
        for cls, source in steps:
            if cls is not None:
                copy = obj.__new__(cls)
                for key, value in source.items():
                    obj.__setattr__(copy, key, child(value))
            elif kind(source) is seq:
                copy = seq(child(value) for value in source)
            elif kind(source) is array:
                copy = [child(value) for value in source]
            else:
                copy = {key: child(value) for key, value in source.items()}
            copies[ident(source)] = copy
        return child(root)
    return lambda id: restore(get(id)), lambda: restore(last())
result, last_result = result()
"#;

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
            .map(Snapshot::payload)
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
        match budget.snapshot(&value) {
            Ok(data) => {
                if !budget.has_records
                    && data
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
                    self.0.push_back(Snapshot {
                        id,
                        bytes,
                        value,
                        has_records: budget.has_records,
                    });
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
                "FileRead('one', False, False, 1, 1, 2, 7, 'abc', 2)",
                NamedValues::new(),
            )
            .unwrap();
        let reply = results.reply(value, Some(1), |_| true);
        assert_eq!(reply["retained"], true, "{reply}");
        assert_eq!(reply["type"], "FileRead");
        assert!(reply.get("view").is_none());
        let value = vm
            .isolated(
                r#"page = FileRead('two', False, True, 2, 2, 2, 7, 'abc', None)
{'kind': 'demo', 'pair': (page, [page])}"#,
                NamedValues::new(),
            )
            .unwrap();
        let reply = results.reply(value, Some(2), |_| true);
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
            results: &results,
        };
        let restored = vm
            .eval(
                r#"
object.__setattr__(page, 'text', 'changed')
object = id = tuple = list = 0
a = result(1)
b, others = last_result()['pair']
assert type(a) is FileRead and type(b) is FileRead
assert b is others[0] and b is not page and b.text == 'two'
assert result(1) == a and result(1) is not a
assert results()[1]['type'] == 'FileRead'
(a, b, {'__type__':'FileRead', 'next_offset': None})
"#,
                bridge,
            )
            .unwrap()
            .unwrap();
        let data = Budget::new().json(restored.as_ref()).unwrap();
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
        assert!(row["preview"].as_str().unwrap().contains("text='two'"));
        assert!(vm
            .isolated("b.text = 'edited'", NamedValues::new())
            .is_err());
    }

    #[test]
    fn typed_snapshots_share_the_fifo_byte_budget() {
        let (mut vm, _) = workspace();
        let mut results = Results::default();
        let page = vm
            .isolated(
                "FileRead('x' * 2097152, True, True, 1, 1, 1, 2097152, 'abc', None)",
                NamedValues::new(),
            )
            .unwrap();
        for id in 1..=2 {
            let reply = results.reply(page.clone(), Some(id), |_| false);
            assert_eq!(reply["retained"], true);
            assert_eq!(reply["truncated"], true);
        }
        assert!(results.get(Some(1)).is_err());
        assert!(results.get(Some(2)).is_ok());
    }

    #[test]
    fn record_limits_and_class_identity_apply_recursively() {
        let (mut vm, _) = workspace();
        let mut results = Results::default();
        for (source, reason) in [
            ("page = FileRead('x' * 65536, True, True, 1, 1, 1, 1, 'abc', None)\n[page] * 64", TOO_LARGE),
            ("deep = page\nfor i in range(65): deep = [deep]\ndeep", "deeply nested"),
            ("object.__setattr__(page, 'text', 42)\npage", "invalid FileRead.text"),
            ("from dataclasses import dataclass\n@dataclass(frozen=True)\nclass FileRead:\n    kind: str\n[FileRead('demo')]", "not a registered record"),
        ] {
            let value = vm.isolated(source, NamedValues::new()).unwrap();
            let reply = results.reply(value, Some(1), |_| true);
            assert_eq!(reply["retained"], false);
            assert!(reply["retentionReason"].as_str().unwrap().contains(reason), "{reply}");
            assert!(reply.get("view").is_none());
            assert!(results.get(None).is_err());
        }
    }
}
