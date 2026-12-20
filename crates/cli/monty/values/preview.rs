//! Monty's Display builds a whole vector of repr pieces per container before
//! writing. Stream the same delimiters over borrowed edges instead, collecting
//! optional ranges as we go. Only leaves delegate to Monty's formatters.
use crate::records::{Layout, Records, MISSING};
use cant_protocol::display::{Display, Kind, Node, MAX_DEPTH, MAX_NODES};
use monty_types::{
    string_repr_fmt,
    unstable::{child, node, MontyNode},
    ObjectRef,
};
use std::fmt::{self, Write};

struct Output {
    text: String,
    limit: usize,
    clipped: bool,
}

impl Output {
    fn new(limit: usize) -> Self {
        Self {
            text: String::new(),
            limit,
            clipped: false,
        }
    }

    fn separator(&mut self, index: usize) -> fmt::Result {
        if index != 0 {
            self.write_str(", ")?;
        }
        Ok(())
    }
}

impl Write for Output {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let remaining = self.limit - self.text.len();
        if text.len() > remaining {
            self.clipped = true;
            self.text
                .push_str(&text[..text.floor_char_boundary(remaining)]);
            return Err(fmt::Error);
        }
        self.text.push_str(text);
        Ok(())
    }
}

pub fn bounded(value: impl fmt::Display, limit: usize) -> (String, bool) {
    let mut out = Output::new(limit);
    let truncated = write!(out, "{value}").is_err();
    (out.text, truncated)
}

#[derive(Debug, PartialEq, Eq)]
pub enum Cutoff {
    Bytes,
    Work,
}

/// Per evaluation or entire page of metadata. Charge aliases on every visit:
/// the number of paths can be exponential in the size of the exported arena.
pub struct Work {
    visits: usize,
    quote_bytes: usize,
    integer_bits: u64,
}

impl Default for Work {
    fn default() -> Self {
        Self {
            visits: 65_536,
            quote_bytes: 4 * 1024 * 1024,
            integer_bits: 262_144,
        }
    }
}

impl Work {
    pub fn render(
        &mut self,
        value: ObjectRef<'_>,
        limit: usize,
        records: Option<&Records>,
    ) -> (String, Option<Cutoff>, Option<Display>) {
        let mut writer = Writer {
            work: self,
            records,
            out: Output::new(limit),
            nodes: records.map(|_| Vec::new()),
        };
        let cutoff = writer.value(value, 0, None).err().map(|_| {
            if writer.out.clipped {
                Cutoff::Bytes
            } else {
                Cutoff::Work
            }
        });
        let text = writer.out.text;
        let display = writer
            .nodes
            .filter(|_| cutoff.is_none())
            .and_then(|nodes| Display::new(&text, nodes));
        (text, cutoff, display)
    }

    fn visit(&mut self) -> fmt::Result {
        self.visits = self.visits.checked_sub(1).ok_or(fmt::Error)?;
        Ok(())
    }

    // Quote choice looks ahead through the entire string or byte slice, even
    // for a one-byte output. Never choose quotes from a clipped prefix.
    fn quote(&mut self, len: usize) -> fmt::Result {
        self.quote_bytes = self.quote_bytes.checked_sub(len).ok_or(fmt::Error)?;
        Ok(())
    }
}

struct Writer<'a> {
    work: &'a mut Work,
    records: Option<&'a Records>,
    out: Output,
    nodes: Option<Vec<Node>>,
}

impl Writer<'_> {
    // Discard the whole tree on an unsupported descendant. Raw output keeps
    // streaming independently of the much smaller annotation budgets.
    fn begin(
        &mut self,
        value: ObjectRef<'_>,
        depth: usize,
        label: Option<[usize; 2]>,
        fields: Option<usize>,
    ) -> Option<usize> {
        let nodes = self.nodes.as_mut()?;
        let start = self.out.text.len();
        let (kind, count, name) = match node(value) {
            MontyNode::List(ids) => (Kind::List, Some(ids.len()), None),
            MontyNode::Tuple(ids) => (Kind::Tuple, Some(ids.len()), None),
            MontyNode::ClassInstance { .. } if fields.is_some() => (
                Kind::Record,
                fields,
                Some([start, start + value.type_name().len()]),
            ),
            MontyNode::String(_) => (Kind::Text, None, None),
            MontyNode::None
            | MontyNode::Bool(_)
            | MontyNode::Int(_)
            | MontyNode::BigInt(_)
            | MontyNode::Float(_) => (Kind::Scalar, None, None),
            _ => {
                self.nodes = None;
                return None;
            }
        };
        let index = nodes.len();
        if depth > MAX_DEPTH
            || index >= MAX_NODES
            || count.is_some_and(|n| n > cant_protocol::display::MAX_CHILDREN)
        {
            self.nodes = None;
            return None;
        }
        nodes.push(Node {
            kind,
            span: [start, start],
            count,
            label,
            name,
        });
        Some(index)
    }

    fn value(&mut self, v: ObjectRef<'_>, depth: usize, label: Option<[usize; 2]>) -> fmt::Result {
        use MontyNode::*;
        // The validated arena is post-order; VM backedges are Cycle leaves.
        if depth > 128 {
            return Err(fmt::Error);
        }
        self.work.visit()?;
        let fields = match self.records.and_then(|r| r.layout(v)) {
            Some(Layout::Sdk(fields)) => Some(fields.len()),
            _ => Option::None,
        };
        let mark = self.begin(v, depth, label, fields);
        match node(v) {
            List(ids) | Tuple(ids) | Set(ids) | FrozenSet(ids) => {
                let (open, close) = match node(v) {
                    List(_) => ("[", "]"),
                    // Monty 1.7 renders singleton tuples as (x), not (x,).
                    Tuple(_) => ("(", ")"),
                    Set(_) if ids.is_empty() => ("set(", ")"),
                    Set(_) => ("{", "}"),
                    _ if ids.is_empty() => ("frozenset(", ")"),
                    _ => ("frozenset({", "})"),
                };
                self.out.write_str(open)?;
                for (i, &id) in ids.iter().enumerate() {
                    self.out.separator(i)?;
                    self.value(child(v, id), depth + 1, Option::None)?;
                }
                self.out.write_str(close)?;
            }
            NamedTuple {
                type_name,
                field_names,
                values,
            } => {
                write!(self.out, "{type_name}(")?;
                for (i, (name, &id)) in field_names.iter().zip(values).enumerate() {
                    self.out.separator(i)?;
                    write!(self.out, "{name}=")?;
                    self.value(child(v, id), depth + 1, Option::None)?;
                }
                self.out.write_char(')')?;
            }
            Dict(pairs) => {
                self.out.write_char('{')?;
                for (i, &(key, val)) in pairs.iter().enumerate() {
                    self.out.separator(i)?;
                    self.value(child(v, key), depth + 1, Option::None)?;
                    self.out.write_str(": ")?;
                    self.value(child(v, val), depth + 1, Option::None)?;
                }
                self.out.write_char('}')?;
            }
            ClassInstance { attrs, .. } => {
                write!(self.out, "{}(", v.type_name())?;
                let mut emitted = 0;
                for &(key, val) in attrs {
                    let key = child(v, key);
                    if fields.is_some() && key.as_str() == Some(MISSING) {
                        self.work.visit()?;
                        continue;
                    }
                    self.out.separator(emitted)?;
                    emitted += 1;
                    let start = self.out.text.len();
                    if let Some(name) = key.as_str() {
                        self.work.visit()?;
                        self.out.write_str(name)?;
                    } else {
                        self.value(key, depth + 1, Option::None)?;
                    }
                    let label = [start, self.out.text.len()];
                    self.out.write_char('=')?;
                    self.value(child(v, val), depth + 1, Some(label))?;
                }
                self.out.write_char(')')?;
            }
            String(text) if depth == 0 => self.out.write_str(text)?,
            String(text) => {
                self.work.quote(text.len())?;
                string_repr_fmt(text, &mut self.out)?;
            }
            leaf => {
                // Decimal conversion allocates before the first write. Even
                // the longest fully visible integer fits under 131072 bits.
                let quoted = match leaf {
                    BigInt(n) => {
                        if n.bits() > 131_072 {
                            return Err(fmt::Error);
                        }
                        self.work.integer_bits = self
                            .work
                            .integer_bits
                            .checked_sub(n.bits())
                            .ok_or(fmt::Error)?;
                        0
                    }
                    Bytes(b) => b.len(),
                    Repr(s) | Module { name: s, .. } => s.len(),
                    Exception { arg, .. } => arg.as_deref().map_or(0, str::len),
                    FileHandle(handle) => handle.path.len(),
                    DateTime(dt) => dt.timezone_name.as_deref().map_or(0, str::len),
                    Time(t) => t.timezone_name.as_deref().map_or(0, str::len),
                    TimeZone(tz) => tz.name.as_deref().map_or(0, str::len),
                    _ => 0,
                };
                self.work.quote(quoted)?;
                write!(self.out, "{v}")?;
            }
        }
        if let (Some(index), Some(nodes)) = (mark, &mut self.nodes) {
            nodes[index].span[1] = self.out.text.len();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monty_types::{
        unstable::{object_from_graph, MontyGraph},
        MontyObject as Py,
    };

    #[test]
    fn small_values_match_pinned_monty_at_every_utf8_cut() {
        let mut graph = MontyGraph::new();
        let n = graph.push(MontyNode::Int(1));
        let row = graph.push(MontyNode::NamedTuple {
            type_name: "Row".into(),
            field_names: vec!["n".into()],
            values: vec![n],
        });
        for value in [
            Py::string("π\n\t🦀\n"),
            Py::tuple([Py::string("π\n\u{00a0}\t'")]),
            Py::list([Py::string("'both\""), Py::bytes(b"\0\n'".to_vec())]),
            Py::dict([
                (
                    Py::string("one"),
                    Py::tuple([Py::float(1e-8), Py::bool(true)]),
                ),
                (Py::int(2), Py::complex(1.0, -2.0)),
            ]),
            Py::list([
                Py::set([]),
                Py::set([Py::int(1)]),
                Py::frozenset([]),
                Py::frozenset([Py::none()]),
            ]),
            Py::bigint(u64::MAX.into()),
            object_from_graph(graph, row).unwrap(),
        ] {
            for limit in 0..=value.to_string().len() + 1 {
                let (text, cut, marks) =
                    Work::default().render(value.as_ref(), limit, Some(&Records::default()));
                assert_eq!((text, cut.is_some()), bounded(&value, limit));
                if cut.is_some() {
                    assert_eq!(cut, Some(Cutoff::Bytes));
                    assert!(marks.is_none());
                }
            }
        }
    }

    #[test]
    fn charges_each_alias_and_stops_before_unbounded_lookahead() {
        let mut graph = MontyGraph::new();
        let mut id = graph.push(MontyNode::Int(1));
        for _ in 0..60 {
            id = graph.push(MontyNode::List(vec![id, id]));
        }
        let dag = object_from_graph(graph, id).unwrap();
        let mut work = Work {
            visits: 63,
            ..Work::default()
        };
        let (text, cut, marks) = work.render(dag.as_ref(), 8192, Some(&Records::default()));
        assert_eq!(cut, Some(Cutoff::Work));
        assert!(marks.is_none() && text.starts_with(&"[".repeat(60)));
        assert_eq!(work.visits, 0);

        let mut work = Work {
            quote_bytes: 3,
            integer_bits: 64,
            ..Work::default()
        };
        let bytes = Py::bytes(b"xy'".to_vec());
        assert_eq!(work.render(bytes.as_ref(), 8, None).0, "b\"xy'\"");
        assert_eq!(
            work.render(bytes.as_ref(), 8, None),
            (String::new(), Some(Cutoff::Work), None)
        );
        let big = Py::bigint(u64::MAX.into());
        assert_eq!(work.render(big.as_ref(), 2, None).0, "18");
        assert_eq!(
            work.render(big.as_ref(), 2, None),
            (String::new(), Some(Cutoff::Work), None)
        );
        // Literal roots need no quote scan.
        assert_eq!(work.render(Py::string("ππ").as_ref(), 3, None).0, "π");
    }
}
