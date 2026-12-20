//! Private copy format (not a checkpoint): one-byte tags, LE integers,
//! u32 byte lengths / element counts. See bridge.c for the other direction.
use super::{CAP, DEPTH, Error, Key, NODES, Value};
use std::collections::HashSet;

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
    fn string(&mut self) -> Result<String, Error> {
        let n = self.len()?;
        let bytes = self
            .bytes
            .split_off(..n)
            .ok_or(Error("short Janet string"))?;
        Ok(str::from_utf8(bytes)
            .map_err(|_| Error("invalid Janet UTF-8"))?
            .to_owned())
    }
    pub fn doc(&mut self) -> Result<Option<String>, Error> {
        match self.value(0)? {
            Value::Nil => Ok(None),
            Value::String(s) => Ok(Some(s)),
            _ => Err(Error("bad Janet doc")),
        }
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
