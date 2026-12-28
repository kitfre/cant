//! Inert annotations of an existing REPL result, never a second copy of its data.
//! The producer vouches for the shape. Receivers must check `valid_for` against
//! the original carrier before slicing; serde alone cannot see sibling fields.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

const FORMAT: &str = "display/v1";
const MAX_SLOT_END: usize = 50 * 1024; // host reply budget
pub const MAX_BYTES: usize = 4096;
pub const MAX_SLOT_BYTES: usize = 32 * 1024;
pub const MAX_NODES: usize = 128;
pub const MAX_DEPTH: usize = 4;
pub const MAX_CHILDREN: usize = 32;

/// `start..end` selects the entire preview in the carrier, in UTF-8 bytes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Display {
    format: &'static str,
    pub start: usize,
    pub end: usize,
    pub nodes: Vec<Node>,
}

/// Preorder. All ranges are half-open UTF-8 byte offsets relative to the slot.
/// A field's `label` precedes its value; a record's `name` begins its value.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub kind: Kind,
    pub span: [usize; 2],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<[usize; 2]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<[usize; 2]>,
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Display {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("Display")
    }

    fn json_schema(gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let node_ref = gen.subschema_for::<Node>();
        schemars::json_schema!({
            "type": "object",
            "description": "`start..end` selects the entire preview in the carrier, in UTF-8 bytes.",
            "additionalProperties": false,
            "required": ["format", "start", "end", "nodes"],
            "properties": {
                "format": {
                    "type": "string",
                    "const": FORMAT
                },
                "start": {
                    "type": "integer",
                    "format": "uint",
                    "minimum": 0
                },
                "end": {
                    "type": "integer",
                    "format": "uint",
                    "minimum": 0
                },
                "nodes": {
                    "type": "array",
                    "items": node_ref,
                    "minItems": 1,
                    "maxItems": MAX_NODES
                }
            }
        })
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for Node {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("DisplayNode")
    }

    fn json_schema(gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let kind_ref = gen.subschema_for::<Kind>();
        let span = schemars::json_schema!({
            "type": "array",
            "prefixItems": [
                { "type": "integer", "format": "uint", "minimum": 0 },
                { "type": "integer", "format": "uint", "minimum": 0 }
            ],
            "minItems": 2,
            "maxItems": 2
        });
        schemars::json_schema!({
            "type": "object",
            "description": "Preorder. All ranges are half-open UTF-8 byte offsets relative to the slot. Optional fields must be omitted when absent (never null).",
            "additionalProperties": false,
            "required": ["kind", "span"],
            "properties": {
                "kind": kind_ref,
                "span": span,
                "count": {
                    "type": "integer",
                    "format": "uint",
                    "minimum": 0
                },
                "label": span,
                "name": span
            }
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "schema",
    derive(schemars::JsonSchema),
    schemars(rename = "DisplayKind")
)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Record,
    List,
    Tuple,
    Text,
    Scalar,
}

impl Display {
    /// Runner coordinates: the preview is the whole carrier.
    pub fn new(preview: &str, nodes: Vec<Node>) -> Option<Self> {
        let display = Self {
            format: FORMAT,
            start: 0,
            end: preview.len(),
            nodes,
        };
        display.valid_for(preview).then_some(display)
    }

    /// Decode against the complete, unmodified reply text or activity output.
    pub fn decode(carrier: &str, wire: &Value) -> Option<Self> {
        Self::parse(wire, Some(carrier))
    }

    /// Validate the tree, identifiers and UTF-8 boundaries, not the authority
    /// of the producer or the syntax of the text it annotated.
    pub fn valid_for(&self, carrier: &str) -> bool {
        self.validate(Some(carrier)).is_some()
    }

    /// Move a runner annotation to the known position of the *unchanged*
    /// preview. The caller must separately verify that exact byte equality.
    pub fn rebase(mut self, start: usize, carrier: &str) -> Option<Self> {
        if self.start != 0 {
            return None;
        }
        self.start = start;
        self.end = start.checked_add(self.end)?;
        self.valid_for(carrier).then_some(self)
    }

    fn parse(wire: &Value, carrier: Option<&str>) -> Option<Self> {
        if wire.as_object()?.len() != 4 || wire.get("format")? != FORMAT {
            return None;
        }
        let rows = wire.get("nodes")?.as_array()?;
        if rows.len() > MAX_NODES {
            return None;
        }
        let mut nodes = Vec::with_capacity(rows.len());
        for row in rows {
            // Serde also accepts positional structs, null optionals and
            // externally tagged enum objects. None are display/v1 spellings.
            let fields = row.as_object()?;
            if fields.len() > 5
                || !fields.get("kind")?.is_string()
                || fields.values().any(Value::is_null)
            {
                return None;
            }
            nodes.push(Node::deserialize(row).ok()?);
        }
        let display = Self {
            format: FORMAT,
            start: usize::deserialize(wire.get("start")?).ok()?,
            end: usize::deserialize(wire.get("end")?).ok()?,
            nodes,
        };
        display.validate(carrier)?;
        Some(display)
    }

    fn validate(&self, carrier: Option<&str>) -> Option<()> {
        let len = self.end.checked_sub(self.start)?;
        if !(1..=MAX_SLOT_BYTES).contains(&len)
            || self.end > MAX_SLOT_END
            || self.nodes.len() > MAX_NODES
        {
            return None;
        }
        let slot = match carrier {
            Some(text) => Some(text.get(self.start..self.end)?),
            None => None,
        };
        let mut nodes = self.nodes.iter();
        let root = nodes.next()?;
        if root.span != [0, len] || root.label.is_some() {
            return None;
        }
        root.visit(&mut nodes, slot, 0)?;
        (nodes.next().is_none() && serde_json::to_vec(self).ok()?.len() <= MAX_BYTES).then_some(())
    }
}

impl Node {
    fn visit(
        &self,
        nodes: &mut std::slice::Iter<'_, Node>,
        slot: Option<&str>,
        depth: usize,
    ) -> Option<()> {
        let [start, end] = self.span;
        if depth > MAX_DEPTH || start >= end {
            return None;
        }
        if let Some(text) = slot {
            text.get(start..end)?;
        }
        let mut cursor = start;
        match (self.kind, self.name) {
            (Kind::Record, Some([a, b])) if a == start && b < end => {
                identifier(slot, [a, b])?;
                cursor = b;
            }
            (Kind::Record, _) | (_, Some(_)) => return None,
            (Kind::Scalar | Kind::Text, None) => return self.count.is_none().then_some(()),
            (Kind::List | Kind::Tuple, None) => {}
        }
        let count = self.count?;
        if count > MAX_CHILDREN {
            return None;
        }
        let mut labels = BTreeSet::new();
        for _ in 0..count {
            let child = nodes.next()?;
            if self.kind == Kind::Record {
                let [a, b] = child.label?;
                if a < cursor || b > child.span[0] {
                    return None;
                }
                if let Some(name) = identifier(slot, [a, b])? {
                    if !labels.insert(name) {
                        return None;
                    }
                }
            } else if child.label.is_some() {
                return None;
            }
            if child.span[0] < cursor || child.span[1] > end {
                return None;
            }
            child.visit(nodes, slot, depth + 1)?;
            cursor = child.span[1];
        }
        Some(())
    }
}

fn identifier(slot: Option<&str>, [a, b]: [usize; 2]) -> Option<Option<&str>> {
    if !(1..=64).contains(&b.checked_sub(a)?) {
        return None;
    }
    let Some(text) = slot else { return Some(None) };
    let name = text.get(a..b)?;
    (name.as_bytes()[0].is_ascii_alphabetic()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
    .then_some(Some(name))
}

impl<'de> Deserialize<'de> for Display {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        optional(deserializer)?.ok_or_else(|| serde::de::Error::custom("invalid display/v1"))
    }
}

/// A malformed optional extension must never discard an activity or its text.
pub(crate) fn optional<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Display>, D::Error> {
    Ok(Display::parse(&Value::deserialize(deserializer)?, None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::daemon::SessionActivityRecord;
    use serde_json::json;

    const PAGE: &str = "Page(text='π\\n', nums=(1))";

    fn page() -> Value {
        json!({"format":"display/v1", "start":0, "end":27, "nodes":[
            {"kind":"record", "span":[0,27], "name":[0,4], "count":2},
            {"kind":"text", "span":[10,16], "label":[5,9]},
            {"kind":"tuple", "span":[23,26], "label":[18,22], "count":1},
            {"kind":"scalar", "span":[24,25]}
        ]})
    }

    #[test]
    fn rebase_moves_only_the_slot_and_preserves_quoted_text_and_tuple() {
        let display = Display::decode(PAGE, &page()).unwrap();
        let prefix = "ok\n\n⇒ ";
        let carrier = format!("{prefix}{PAGE}\n\nprint: {PAGE}");
        assert!(display.clone().rebase(usize::MAX, &carrier).is_none());
        let moved = display.rebase(prefix.len(), &carrier).unwrap();
        let mut expected = page();
        expected["start"] = json!(8);
        expected["end"] = json!(35);
        assert_eq!(json!(moved), expected);
        assert_eq!(Display::decode(&carrier, &expected).as_ref(), Some(&moved));
        assert!(!moved.valid_for(&carrier[..34]));
        assert!(moved.rebase(0, PAGE).is_none());
    }

    #[test]
    fn nested_records_keep_distinct_type_and_field_ranges() {
        let wire = json!({"format":"display/v1", "start":0, "end":17, "nodes":[
            {"kind":"record", "span":[0,17], "name":[0,5], "count":1},
            {"kind":"record", "span":[8,16], "name":[8,11], "label":[6,7], "count":1},
            {"kind":"scalar", "span":[14,15], "label":[12,13]}
        ]});
        let stored: Display = serde_json::from_value(wire).unwrap();
        assert!(stored.valid_for("Outer(p=Row(n=1))"));
        assert!(!stored.valid_for("Outer(p=0ow(n=1))"));
        assert!(!stored.valid_for("Outer(π=Row(n=1))"));
    }

    #[test]
    fn reject_unknown_data_and_malformed_preorder() {
        for (pointer, value) in [
            ("/format", json!("display/v2")),
            ("/start", json!(-1)),
            ("/end", json!(27.0)),
            ("/nodes/0/kind", json!("dict")),
            ("/nodes/0/name", json!([1, 4])),
            ("/nodes/0/count", json!(1)), // trailing nodes
            ("/nodes/0/count", json!(3)), // missing child
            ("/nodes/1/label", Value::Null),
            ("/nodes/1/span", json!([12, 16])),  // split π
            ("/nodes/1/span", json!([10, 19])),  // overlaps next label
            ("/nodes/2/label", json!([18, 24])), // crosses its own value
            ("/nodes/2/count", json!(0)),
            ("/nodes/3/span", json!([24, 27])), // outside tuple
            ("/nodes/3/span", json!([25, 25])),
            ("/nodes/3/kind", json!({"scalar":null})),
        ] {
            let mut bad = page();
            *bad.pointer_mut(pointer).unwrap() = value;
            assert!(Display::decode(PAGE, &bad).is_none(), "{bad}");
        }
        for (pointer, key, value) in [
            ("", "action", json!("run")),
            ("/nodes/1", "body", json!("hidden")),
            ("/nodes/1", "count", json!(0)),
            ("/nodes/3", "label", json!([23, 24])),
            ("/nodes/3", "name", Value::Null),
        ] {
            let mut bad = page();
            bad.pointer_mut(pointer).unwrap()[key] = value;
            assert!(Display::decode(PAGE, &bad).is_none(), "{bad}");
        }
        for field in ["text", "_abc", "n\txs", "1abc"] {
            assert!(Display::decode(&PAGE.replace("nums", field), &page()).is_none());
        }
    }

    #[test]
    fn enforce_limits_before_expanding_the_tree() {
        let node = |kind, len, count| Node {
            kind,
            span: [0, len],
            count,
            label: None,
            name: None,
        };
        let leaf = node(Kind::Text, 1, None);
        for n in [0, MAX_SLOT_BYTES, MAX_SLOT_BYTES + 1] {
            let text = "x".repeat(n);
            assert_eq!(
                Display::new(&text, vec![node(Kind::Text, n, None)]).is_some(),
                n == MAX_SLOT_BYTES
            );
        }
        let mut deep = vec![node(Kind::List, 1, Some(1)); MAX_DEPTH];
        deep.push(leaf.clone());
        assert!(Display::new("x", deep.clone()).is_some());
        deep.insert(0, node(Kind::Tuple, 1, Some(1)));
        assert!(Display::new("x", deep).is_none());
        for n in [MAX_CHILDREN, MAX_CHILDREN + 1] {
            let mut wide = vec![node(Kind::List, n, Some(n))];
            wide.extend((0..n).map(|i| Node {
                span: [i, i + 1],
                ..leaf.clone()
            }));
            assert_eq!(
                Display::new(&"x".repeat(n), wide).is_some(),
                n == MAX_CHILDREN
            );
        }
    }

    #[test]
    fn byte_budget_applies_again_after_rebasing() {
        // A synthetic tree at the exact compact JSON limit; a two-digit
        // prefix offset would take one byte more. No punctuation is parsed.
        let mut nodes = vec![json!({"kind":"list","span":[0,116],"count":4})];
        for start in (0..116).step_by(32) {
            let end = (start + 32).min(116);
            nodes.push(json!({"kind":"list","span":[start,end],"count":end-start}));
            for i in start..end {
                let kind = if i < 4 { "text" } else { "scalar" };
                nodes.push(json!({"kind":kind,"span":[i,i+1]}));
            }
        }
        let wire = json!({"format":"display/v1","start":0,"end":116,"nodes":nodes});
        let carrier = "x".repeat(126);
        assert_eq!(serde_json::to_vec(&wire).unwrap().len(), MAX_BYTES);
        let display = Display::decode(&carrier, &wire).unwrap();
        assert!(display.clone().rebase(9, &carrier).is_some());
        assert!(display.rebase(10, &carrier).is_none());
    }

    #[test]
    fn bad_or_missing_extensions_never_lose_activity_text() {
        let event = json!({"kind":"event","seq":1,"event":{"event":"session_activity","session_id":"demo",
            "summary":"done","active":false,"output":PAGE}});
        let row = json!({"id":1,"sessionId":"demo","turnSeq":2,"kind":"repl eval",
            "summary":"done","output":PAGE,"timestampMs":3,"isError":false});
        let mut malformed = page();
        malformed["nodes"][1]["action"] = json!("example");
        for extension in [
            None,
            Some(page()),
            Some(malformed),
            Some(json!({"payload":"private"})),
            Some(json!(42)),
            Some(Value::Null),
        ] {
            let mut live = event.clone();
            let mut saved = row.clone();
            if let Some(value) = &extension {
                live["event"]["display"] = value.clone();
                saved["display"] = value.clone();
            }
            let decoded: crate::daemon::WsServerFrame =
                serde_json::from_value(live.clone()).unwrap();
            let record: SessionActivityRecord = serde_json::from_value(saved.clone()).unwrap();
            if extension == Some(page()) {
                assert_eq!(json!(decoded), live);
                assert_eq!(json!(record), saved);
            } else {
                assert_eq!(json!(decoded), event);
                assert_eq!(json!(record), row);
            }
        }
    }
}
