//! Private copy format (not a checkpoint): one-byte tags, LE integers,
//! u32 byte lengths / element counts. See bridge.c for the other direction.
use super::{CAP, DEPTH, Discovery, Error, Key, NODES, Origin, Prefix, Sample, Value, Visible};
use std::collections::{BTreeMap, HashSet};

#[derive(Default)]
pub(super) struct Encoder {
    pub bytes: Vec<u8>,
    nodes: usize,
}
impl Encoder {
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
                        Key::Keyword(s) => self.named(b'k', s)?,
                    }
                    self.value(v, depth + 1)?;
                }
                Ok(())
            }
            Value::Opaque(_) => Err(Error("cannot resume with an opaque value")),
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
                [b'U'] => Origin::User {
                    shadows_builtin: shadow,
                },
                [b'C'] if !shadow => Origin::Core,
                [b'H'] if !shadow => Origin::Host(u32::from_le_bytes(self.fixed()?)),
                _ => return Err(Error("bad Janet binding layer")),
            };
            let (doc, sample) = if matches!(origin, Origin::Host(_)) {
                (None, Sample::Other("function"))
            } else {
                let doc = match self.fixed()? {
                    [b'n'] => None,
                    [b's'] => Some(self.prefix()?),
                    _ => return Err(Error("bad Janet doc")),
                };
                (doc, self.sample()?)
            };
            rows.insert(
                name,
                Visible {
                    name: name.to_owned(),
                    origin,
                    doc,
                    sample,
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
            [b'o'] => Value::Opaque(self.string()?),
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
    pub fn finish(self) -> Result<(), Error> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(Error("trailing Janet bytes"))
        }
    }
}
