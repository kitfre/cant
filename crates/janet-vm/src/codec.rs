//! Private copy format (not a checkpoint): one-byte tags, LE integers,
//! u32 byte lengths / element counts. See bridge.c for the other direction.
use super::{
    CAP, DEPTH, Discovery, Error, Key, LoadedExport, ModuleExport, NODES, Origin, Prefix,
    Presentation, Retention, Sample, SaveIssue, Value, Visible,
};
use std::{
    collections::{BTreeMap, HashSet},
    fmt::Write,
};

const PREVIEW: usize = 32 * 1024;

#[derive(Default)]
pub(super) struct Encoder {
    pub bytes: Vec<u8>,
    nodes: usize,
    json_only: bool,
}
impl Encoder {
    pub fn computation(source: &str, state: &Value) -> Result<Self, Error> {
        if !matches!(state, Value::Struct(_)) {
            return Err(Error("expected JSON object state"));
        }
        let mut data = Self {
            json_only: true,
            ..Self::default()
        };
        data.string(source)?;
        data.value(state, 0)?;
        Ok(data)
    }
    fn put(&mut self, data: &[u8]) -> Result<(), Error> {
        if data.len() > CAP - self.bytes.len() {
            return Err(Error("Janet payload too large"));
        }
        self.bytes.extend(data);
        Ok(())
    }
    pub fn word(&mut self, x: u32) -> Result<(), Error> {
        self.put(&x.to_le_bytes())
    }
    pub fn string(&mut self, s: &str) -> Result<(), Error> {
        self.word(s.len().try_into().map_err(|_| Error("oversized string"))?)?;
        self.put(s.as_bytes())
    }
    fn named(&mut self, tag: u8, s: &str) -> Result<(), Error> {
        self.put(&[tag])?;
        self.string(s)
    }
    pub fn value(&mut self, v: &Value, depth: usize) -> Result<(), Error> {
        self.nodes += 1;
        if depth > DEPTH || self.nodes > NODES {
            return Err(Error("Janet value limit"));
        }
        match v {
            Value::Nil | Value::Keyword(_) if self.json_only => Err(Error("expected JSON data")),
            Value::Nil => self.put(b"n"),
            Value::Null => self.put(b"0"),
            Value::Bool(b) => self.put(if *b { b"t" } else { b"f" }),
            Value::I64(i) => {
                self.put(b"i")?;
                self.put(&i.to_le_bytes())
            }
            Value::U64(i) => {
                self.put(b"u")?;
                self.put(&i.to_le_bytes())
            }
            Value::F64(x) => {
                number(*x)?;
                self.put(b"d")?;
                self.put(&x.to_le_bytes())
            }
            Value::String(s) => self.named(b's', s),
            Value::Keyword(s) => self.named(b'k', s),
            Value::Tuple(items) => {
                self.put(b"[")?;
                self.count(items.len())?;
                for item in items {
                    self.value(item, depth + 1)?;
                }
                Ok(())
            }
            Value::Struct(items) => {
                self.put(b"{")?;
                self.count(items.len())?;
                let mut seen = HashSet::new();
                for (k, v) in items {
                    // Janet would silently drop nil or duplicate struct fields.
                    if matches!(v, Value::Nil) || !seen.insert(k) {
                        return Err(Error("nil or duplicate struct field"));
                    }
                    match k {
                        Key::String(s) => self.named(b's', s)?,
                        Key::Keyword(_) if self.json_only => {
                            return Err(Error("expected JSON key"));
                        }
                        Key::Keyword(s) => self.named(b'k', s)?,
                    }
                    self.value(v, depth + 1)?;
                }
                Ok(())
            }
        }
    }
    pub fn count(&mut self, n: usize) -> Result<(), Error> {
        if n > NODES - self.nodes {
            return Err(Error("Janet value limit"));
        }
        self.word(n as u32)
    }
}

fn number(x: f64) -> Result<f64, Error> {
    if !x.is_finite() || x.abs() >= 9007199254740992.0 {
        return Err(Error("non-finite or unsafe unboxed number"));
    }
    Ok(x)
}

pub(super) struct Reader<'a> {
    bytes: &'a [u8],
    nodes: usize,
}
impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, nodes: 0 }
    }
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        let (head, tail) = self
            .bytes
            .split_first_chunk()
            .ok_or(Error("short Janet payload"))?;
        self.bytes = tail;
        Ok(*head)
    }
    fn len(&mut self) -> Result<usize, Error> {
        Ok(u32::from_le_bytes(self.fixed()?) as usize)
    }
    fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let n = self.len()?;
        self.bytes.split_off(..n).ok_or(Error("short Janet string"))
    }
    fn string(&mut self) -> Result<String, Error> {
        Ok(str::from_utf8(self.bytes()?)
            .map_err(|_| Error("invalid Janet UTF-8"))?
            .to_owned())
    }
    fn prefix(&mut self) -> Result<Prefix, Error> {
        let truncated = match self.fixed()? {
            [b'+'] => true,
            [b'='] => false,
            [b'?'] => {
                return Ok(Prefix {
                    text: String::new(),
                    truncated: false,
                    invalid: true,
                });
            }
            _ => return Err(Error("bad Janet prefix")),
        };
        let raw = self.bytes()?;
        let text = match str::from_utf8(raw) {
            Ok(text) => text,
            // A byte cap can split the last character of otherwise valid UTF-8.
            Err(e) if truncated && e.error_len().is_none() => {
                str::from_utf8(&raw[..e.valid_up_to()]).map_err(|_| Error("bad Janet prefix"))?
            }
            Err(_) => {
                return Ok(Prefix {
                    text: String::new(),
                    truncated,
                    invalid: true,
                });
            }
        };
        Ok(Prefix {
            text: text.to_owned(),
            truncated,
            invalid: false,
        })
    }
    fn sample(&mut self) -> Result<Sample, Error> {
        Ok(match self.fixed()? {
            [b'n'] => Sample::Nil,
            [b'0'] => Sample::Null,
            [b't'] => Sample::Bool(true),
            [b'f'] => Sample::Bool(false),
            [b'd'] => Sample::Number(f64::from_le_bytes(self.fixed()?)),
            [b'i'] => Sample::I64(i64::from_le_bytes(self.fixed()?)),
            [b'u'] => Sample::U64(u64::from_le_bytes(self.fixed()?)),
            [b's'] => Sample::String(self.prefix()?),
            [b'k'] => Sample::Keyword(self.prefix()?),
            [b'y'] => Sample::Symbol(self.prefix()?),
            [b'a'] => Sample::Other("array"),
            [b'['] => Sample::Other("tuple"),
            [b'm'] => Sample::Other("table"),
            [b'{'] => Sample::Other("struct"),
            [b'b'] => Sample::Other("buffer"),
            [b'F'] => Sample::Other("function"),
            [b'C'] => Sample::Other("cfunction"),
            [b'r'] => Sample::Other("fiber"),
            [b'A'] => Sample::Other("abstract"),
            [b'p'] => Sample::Other("pointer"),
            [b'?'] => Sample::Other("unknown"),
            _ => return Err(Error("bad Janet sample")),
        })
    }
    // One bounded prefix, not a serialized value. No recursion, guest
    // printers or reconstruction from the preview. The native walk may
    // have continued validating retention long after it stopped emitting.
    pub fn presentation(mut self, candidate: Option<Value>) -> Result<Presentation, Error> {
        let [reason, cut] = self.fixed()?;
        let retention = match reason {
            0 => Retention::Stored,
            b'N' => Retention::Unavailable("no submission ID"),
            b'M' => Retention::Unavailable("mutable value"),
            b'U' => Retention::Unavailable("unsupported value"),
            b'I' => Retention::Unavailable("invalid text"),
            b'L' => Retention::Unavailable("result limit"),
            _ => return Err(Error("bad Janet retention")),
        };
        let mut ty = None;
        let mut preview = String::new();
        let mut space = false;
        let mut truncated = false;
        while let Some(&tag) = self.bytes.first() {
            if preview.len() > PREVIEW {
                self.bytes = &[];
                break;
            }
            if matches!(tag, b']' | b')' | b'}') {
                self.bytes = &self.bytes[1..];
                preview.push(tag as char);
                space = true;
                continue;
            }
            if space {
                preview.push(' ');
            }
            space = true;
            let token = if tag == b'(' {
                self.bytes = &self.bytes[1..];
                Sample::Other("tuple")
            } else {
                self.sample()?
            };
            ty.get_or_insert(token.type_name());
            match token {
                Sample::Nil => preview.push_str("nil"),
                Sample::Null => preview.push_str("cant/null"),
                Sample::Bool(b) => preview.push_str(if b { "true" } else { "false" }),
                Sample::Number(n) => write!(preview, "{n}").unwrap(),
                Sample::I64(i) => write!(preview, "(int/s64 \"{i}\")").unwrap(),
                Sample::U64(i) => write!(preview, "(int/u64 \"{i}\")").unwrap(),
                Sample::String(p) | Sample::Keyword(p) | Sample::Symbol(p) => {
                    if p.invalid {
                        preview.push_str("<invalid UTF-8>");
                        truncated = true;
                        continue;
                    }
                    if tag == b's' {
                        preview.push('"');
                    }
                    if tag == b'k' {
                        preview.push(':');
                    }
                    for c in p.text.chars() {
                        if preview.len() > PREVIEW {
                            break;
                        }
                        if c.is_control()
                            || matches!(c, '"' | '\\' | '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
                        {
                            preview.extend(c.escape_debug());
                        } else {
                            preview.push(c);
                        }
                    }
                    if tag == b's' && !p.truncated {
                        preview.push('"');
                    }
                }
                Sample::Other(name) => {
                    space = false;
                    match tag {
                        b'[' | b'(' | b'{' => preview.push(tag as char),
                        b'a' => preview.push_str("@["),
                        b'm' => preview.push_str("@{"),
                        _ => {
                            write!(preview, "<{name}>").unwrap();
                            truncated = true;
                            space = true;
                        }
                    }
                }
            }
        }
        if cut != 0 || preview.len() > PREVIEW {
            preview.truncate(preview.floor_char_boundary(PREVIEW - '…'.len_utf8()));
            preview.push('…');
            truncated = true;
        }
        Ok(Presentation {
            ty: ty.ok_or(Error("missing Janet result"))?,
            preview,
            truncated,
            retention,
            candidate,
        })
    }

    fn params(&mut self) -> Result<Vec<String>, Error> {
        (0..self.len()?).map(|_| self.string()).collect()
    }

    pub fn module_exports(mut self) -> Result<Vec<ModuleExport>, Error> {
        let mut exports = Vec::new();
        while !self.bytes.is_empty() {
            exports.push(ModuleExport {
                name: self.string()?,
                doc: self.string()?,
                params: self.params()?,
            });
        }
        Ok(exports)
    }

    pub fn discovery(mut self) -> Result<Discovery, Error> {
        // Layers arrive lowest first. Only an actual user slot can shadow
        // a builtin; never use the inspected value to infer provenance.
        let mut rows = BTreeMap::new();
        while !self.bytes.is_empty() {
            let layer = self.fixed()?;
            let Ok(name) = str::from_utf8(self.bytes()?) else {
                return Ok(Discovery::Limit);
            };
            if name.chars().count() > 1024 {
                return Ok(Discovery::Limit);
            }
            let shadow = match rows.get(name) {
                Some(Visible {
                    origin: Origin::User { .. },
                    ..
                }) => return Err(Error("duplicate Janet user binding")),
                prior => prior.is_some(),
            };
            let origin = match layer {
                [b'U' | b'P'] => Origin::User {
                    shadows_builtin: shadow,
                },
                [b'C'] if !shadow => Origin::Core,
                [b'M'] if !shadow => Origin::Mounted,
                [b'H'] if !shadow => Origin::Host(u32::from_le_bytes(self.fixed()?)),
                _ => return Err(Error("bad Janet binding layer")),
            };
            let (doc, sample, approx_bytes) = if matches!(origin, Origin::Host(_)) {
                (None, Sample::Other("function"), None)
            } else {
                let doc = match self.fixed()? {
                    [b'n'] => None,
                    [b's'] => Some(self.prefix()?),
                    _ => return Err(Error("bad Janet doc")),
                };
                let sample = self.sample()?;
                let approx_bytes = if matches!(origin, Origin::User { .. }) {
                    Some(u64::from_le_bytes(self.fixed()?))
                } else {
                    None
                };
                (doc, sample, approx_bytes)
            };
            let project = if layer == *b"P" {
                Some(LoadedExport {
                    sha256: self.string()?,
                    origin: self.string()?,
                    doc: self.string()?,
                    params: self.params()?,
                })
            } else {
                None
            };
            rows.insert(
                name,
                Visible {
                    name: name.to_owned(),
                    origin,
                    project,
                    doc,
                    sample,
                    approx_bytes,
                },
            );
        }
        Ok(Discovery::Rows(rows.into_values().collect()))
    }
    pub fn value(&mut self, depth: usize) -> Result<Value, Error> {
        self.nodes += 1;
        if depth > DEPTH || self.nodes > NODES {
            return Err(Error("Janet value limit"));
        }
        Ok(match self.fixed()? {
            [b'n'] => Value::Nil,
            [b'0'] => Value::Null,
            [b't'] => Value::Bool(true),
            [b'f'] => Value::Bool(false),
            [b'i'] => Value::I64(i64::from_le_bytes(self.fixed()?)),
            [b'u'] => Value::U64(u64::from_le_bytes(self.fixed()?)),
            [b'd'] => Value::F64(number(f64::from_le_bytes(self.fixed()?))?),
            [b's'] => Value::String(self.string()?),
            [b'k'] => Value::Keyword(self.string()?),
            [b'['] => Value::Tuple(
                (0..self.len()?)
                    .map(|_| self.value(depth + 1))
                    .collect::<Result<_, _>>()?,
            ),
            [b'{'] => {
                let mut fields = Vec::new();
                for _ in 0..self.len()? {
                    let key = match self.fixed()? {
                        [b's'] => Key::String(self.string()?),
                        [b'k'] => Key::Keyword(self.string()?),
                        _ => return Err(Error("bad Janet key")),
                    };
                    fields.push((key, self.value(depth + 1)?));
                }
                Value::Struct(fields)
            }
            _ => return Err(Error("bad Janet value tag")),
        })
    }
    fn diag_string(&mut self) -> Result<String, Error> {
        let raw = self.bytes()?;
        Ok(String::from_utf8_lossy(raw).into_owned())
    }
    fn diag_opt_binding(&mut self) -> Result<Option<String>, Error> {
        let s = self.diag_string()?;
        Ok((!s.is_empty()).then_some(s))
    }
    fn diag_top_bindings(&mut self) -> Result<Vec<(String, u64)>, Error> {
        let count = self.len()?;
        if count > 16 {
            return Err(Error("too many diagnostic bindings"));
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let name = self.diag_string()?;
            let bytes = u64::from_le_bytes(self.fixed()?);
            out.push((name, bytes));
        }
        Ok(out)
    }
    pub fn save_issue(mut self) -> Result<(SaveIssue, u64), Error> {
        let [tag] = self.fixed()?;
        let (issue, approx) = match tag {
            b'B' => {
                let limit_bytes = u64::from_le_bytes(self.fixed()?);
                let approx_bytes = u64::from_le_bytes(self.fixed()?);
                let top_bindings = self.diag_top_bindings()?;
                (
                    SaveIssue::LimitBytes {
                        limit_bytes,
                        approx_bytes,
                        top_bindings,
                    },
                    approx_bytes,
                )
            }
            b'N' => {
                let limit_nodes = u64::from_le_bytes(self.fixed()?);
                let approx_bytes = u64::from_le_bytes(self.fixed()?);
                let top_bindings = self.diag_top_bindings()?;
                (
                    SaveIssue::LimitNodes {
                        limit_nodes,
                        top_bindings,
                    },
                    approx_bytes,
                )
            }
            b'S' => {
                let limit_slots = u64::from_le_bytes(self.fixed()?);
                let approx_bytes = u64::from_le_bytes(self.fixed()?);
                let top_bindings = self.diag_top_bindings()?;
                (
                    SaveIssue::LimitSlots {
                        limit_slots,
                        top_bindings,
                    },
                    approx_bytes,
                )
            }
            b'D' => {
                let limit_depth = u64::from_le_bytes(self.fixed()?);
                let approx_bytes = u64::from_le_bytes(self.fixed()?);
                let binding = self.diag_opt_binding()?;
                (
                    SaveIssue::LimitDepth {
                        binding,
                        limit_depth,
                    },
                    approx_bytes,
                )
            }
            b'F' => {
                let kind = match self.fixed()? {
                    [b'd'] => "defs".to_owned(),
                    [b'e'] => "envs".to_owned(),
                    _ => return Err(Error("bad Janet limit kind")),
                };
                let limit = u64::from_le_bytes(self.fixed()?);
                let approx_bytes = u64::from_le_bytes(self.fixed()?);
                (SaveIssue::LimitDefsOrEnvs { kind, limit }, approx_bytes)
            }
            b'U' => {
                let approx_bytes = u64::from_le_bytes(self.fixed()?);
                let binding = self.diag_opt_binding()?;
                let detail = self.diag_string()?;
                (SaveIssue::Unsupported { binding, detail }, approx_bytes)
            }
            _ => return Err(Error("bad Janet save diagnostic")),
        };
        self.finish()?;
        Ok((issue, approx))
    }
    pub fn finish(self) -> Result<(), Error> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(Error("trailing Janet bytes"))
        }
    }
}
