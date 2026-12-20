//! Build a post-order restoration recipe, separate from all user data. The
//! same recipe handles host returns and in-memory result snapshots. Monty
//! reimports an instance UUID by reference, ignoring attrs (or fails once
//! collected). Only *classes* should ever be imported by UUID here.
use super::{python, Budget, Records, MISSING, TOO_LARGE};
use cant_lang_monty::Type;
use monty_types::{
    unstable::{self, MontyGraph, MontyNode, NodeId, PushValue},
    MontyObject,
};
use serde_json::Value;
use std::collections::BTreeMap;

/// Validate the successful wire reply before converting any record. JSON
/// leaves remain data even when their shape resembles an SDK class.
pub fn decode(records: &Records, ty: &Type, data: Value) -> Result<MontyObject, String> {
    ty.check(&data)?;
    let mut decoder = Decoder {
        records,
        budget: Budget::new(),
        classes: BTreeMap::new(),
        graph: MontyGraph::new(),
        instances: BTreeMap::new(),
    };
    let root = decoder.push(ty, data, 0)?;
    Ok(payload(decoder.graph, root, decoder.instances))
}

struct Decoder<'a> {
    records: &'a Records,
    budget: Budget<'a>,
    classes: BTreeMap<String, NodeId>,
    graph: MontyGraph,
    instances: BTreeMap<NodeId, NodeId>,
}

impl Decoder<'_> {
    fn key(&mut self, key: String) -> Result<NodeId, String> {
        self.budget.charge(key.len() + 32)?;
        Ok(key.push_into(&mut self.graph))
    }

    fn push(&mut self, mut ty: &Type, data: Value, depth: usize) -> Result<NodeId, String> {
        self.budget.visit(depth)?;
        while let Type::Union(options) = ty {
            ty = options
                .iter()
                .find(|t| t.check(&data).is_ok())
                .ok_or("No matching result variant")?;
        }
        match data {
            Value::Array(values) => {
                let item = match ty {
                    Type::List { item, .. } => item.as_ref(),
                    _ => &Type::Json,
                };
                if values.len() > self.budget.nodes {
                    return Err(TOO_LARGE.into());
                }
                let mut ids = Vec::with_capacity(values.len());
                for value in values {
                    ids.push(self.push(item, value, depth + 1)?);
                }
                Ok(self.graph.push(MontyNode::List(ids)))
            }
            Value::Object(mut map) => {
                let mut pairs = Vec::new();
                if let Type::Record { name, .. } = ty {
                    let (class, fields) = self.records.class(name)?;
                    let class = *self
                        .classes
                        .entry(name.clone())
                        .or_insert_with(|| class.as_ref().push_into(&mut self.graph));
                    let mut missing = Vec::new();
                    for (index, field) in fields.iter().enumerate() {
                        let key = self.key(field.name.clone())?;
                        let value = match map.remove(&field.wire) {
                            Some(value) => self.push(&field.ty, value, depth + 1)?,
                            None if field.required => {
                                return Err(format!("Missing {name}.{}", field.wire))
                            }
                            None => {
                                self.budget.visit(depth + 1)?;
                                if field.ty.check(&Value::Null).is_ok() {
                                    missing.push((index as i64).push_into(&mut self.graph));
                                }
                                self.graph.push(MontyNode::None)
                            }
                        };
                        pairs.push((key, value));
                    }
                    if !map.is_empty() {
                        return Err(format!("Unexpected {name} field"));
                    }
                    if !missing.is_empty() {
                        pairs.push((
                            self.key(MISSING.into())?,
                            self.graph.push(MontyNode::Tuple(missing)),
                        ));
                    }
                    let id = self.graph.push(MontyNode::Dict(pairs));
                    self.instances.insert(id, class);
                    Ok(id)
                } else {
                    let item = match ty {
                        Type::Map(item) => item.as_ref(),
                        _ => &Type::Json,
                    };
                    for (k, v) in map {
                        pairs.push((self.key(k)?, self.push(item, v, depth + 1)?));
                    }
                    Ok(self.graph.push(MontyNode::Dict(pairs)))
                }
            }
            Value::String(s) => {
                self.budget.charge(s.len())?;
                Ok(s.push_into(&mut self.graph))
            }
            scalar => Ok(python(scalar).push_into(&mut self.graph)),
        }
    }
}

pub(super) fn snapshot(value: MontyObject, has_records: bool) -> MontyObject {
    let (mut graph, root) = unstable::into_graph_parts(value);
    let mut classes = BTreeMap::new();
    if has_records {
        for (index, entry) in graph.nodes_mut().iter_mut().enumerate() {
            if let MontyNode::ClassInstance {
                class_type, attrs, ..
            } = entry
            {
                classes.insert(NodeId(index as u32), *class_type);
                *entry = MontyNode::Dict(std::mem::take(attrs));
            }
        }
    }
    payload(graph, root, classes)
}

fn payload(mut graph: MontyGraph, root: NodeId, classes: BTreeMap<NodeId, NodeId>) -> MontyObject {
    let mut steps = Vec::new();
    if !classes.is_empty() {
        // Children precede parents. Only rebuild containers containing a
        // record, once per arena node, not once per alias.
        let none = graph.push(MontyNode::None);
        let mut changed = vec![false; none.index()];
        for index in 0..none.0 {
            let id = NodeId(index);
            let mut rebuild = classes.contains_key(&id);
            graph
                .node(id)
                .for_each_child(|child| rebuild |= changed[child.index()]);
            if rebuild {
                changed[id.index()] = true;
                let class = classes.get(&id).copied().unwrap_or(none);
                steps.push(graph.push(MontyNode::Tuple(vec![class, id])));
            }
        }
    }
    let steps = graph.push(MontyNode::List(steps));
    let envelope = graph.push(MontyNode::Tuple(vec![root, steps]));
    unstable::object_from_graph(graph, envelope).expect("fresh envelope root")
}

// Capture injected originals, never the user's current builtins. Bypass
// constructors and setters; preserve sharing within each independent recall.
pub const RESTORE: &str = r#"
def _cant_restore(payload, obj=_cant_types['object'], ident=_cant_types['id'], kind=_cant_types['type'], seq=_cant_types['tuple'], array=_cant_types['list']):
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
"#;
