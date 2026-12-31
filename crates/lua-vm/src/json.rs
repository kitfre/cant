//! Only bytes cross this boundary. Lua may longjmp on *any* allocation;
//! consequently neither callback ever calls into Lua, even on error.
use super::{MAX_JSON_BYTES, Span};
use serde_json::Value;

const SAFE: i64 = (1_i64 << 53) - 1;
const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 65536;

fn string(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_ne_bytes());
    out.extend_from_slice(s.as_bytes());
}

// Count-prefixed containers. Keys are bare strings, never coerced.
fn pack(v: &Value, out: &mut Vec<u8>, depth: usize, left: &mut usize) -> Option<()> {
    if depth > MAX_DEPTH || *left == 0 {
        return None;
    }
    *left -= 1;
    match v {
        Value::Null => out.push(b'n'),
        Value::Bool(b) => out.push(if *b { b't' } else { b'f' }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if !(-SAFE..=SAFE).contains(&i) {
                    return None;
                }
                out.push(b'i');
                out.extend_from_slice(&i.to_ne_bytes());
            } else {
                let f = n.as_f64()?;
                if f.abs() > SAFE as f64 {
                    return None;
                }
                out.push(b'd');
                out.extend_from_slice(&f.to_ne_bytes());
            }
        }
        Value::String(s) => {
            out.push(b's');
            string(out, s)
        }
        Value::Array(items) => {
            out.push(b'a');
            out.extend_from_slice(&(items.len() as u32).to_ne_bytes());
            for item in items {
                pack(item, out, depth + 1, left)?;
            }
        }
        Value::Object(map) => {
            out.push(b'o');
            out.extend_from_slice(&(map.len() as u32).to_ne_bytes());
            for (key, val) in map {
                string(out, key);
                pack(val, out, depth + 1, left)?;
            }
        }
    }
    Some(())
}

fn word(data: &mut &[u8]) -> Option<usize> {
    Some(u32::from_ne_bytes(data.split_off(..4)?.try_into().ok()?) as usize)
}
pub(super) fn text(data: &mut &[u8]) -> Option<String> {
    let n = word(data)?;
    Some(std::str::from_utf8(data.split_off(..n)?).ok()?.to_owned())
}
fn unpack(data: &mut &[u8], depth: usize) -> Option<Value> {
    if depth > MAX_DEPTH {
        return None;
    }
    Some(match data.split_off_first()? {
        b'n' => Value::Null,
        b't' => Value::Bool(true),
        b'f' => Value::Bool(false),
        b'i' => {
            let i = i64::from_ne_bytes(data.split_off(..8)?.try_into().ok()?);
            if !(-SAFE..=SAFE).contains(&i) {
                return None;
            }
            i.into()
        }
        b'd' => {
            let f = f64::from_ne_bytes(data.split_off(..8)?.try_into().ok()?);
            if !f.is_finite() || f.abs() > SAFE as f64 {
                return None;
            }
            f.into()
        }
        b's' => Value::String(text(data)?),
        b'a' => Value::Array(
            (0..word(data)?)
                .map(|_| unpack(data, depth + 1))
                .collect::<Option<_>>()?,
        ),
        b'o' => {
            let mut map = serde_json::Map::new();
            for _ in 0..word(data)? {
                map.insert(text(data)?, unpack(data, depth + 1)?);
            }
            Value::Object(map)
        }
        _ => return None,
    })
}

// Stop escaped output at the wire limit, including for many control bytes.
pub(super) fn encode(v: &Value, out: &mut Vec<u8>) -> bool {
    struct Limited<'a>(&'a mut Vec<u8>);
    impl std::io::Write for Limited<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > MAX_JSON_BYTES - self.0.len() {
                return Err(std::io::ErrorKind::FileTooLarge.into());
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Limited(out), v).is_ok()
}

#[unsafe(no_mangle)]
unsafe extern "C" fn cant_lua_json(
    scratch: *mut std::ffi::c_void,
    input: Span,
    encoding: i32,
) -> Span {
    // SAFETY: the bridge exclusively borrows this buffer during a step.
    // Input belongs to Lua or the bridge, never to the scratch buffer.
    let (out, mut data) = unsafe { (&mut *scratch.cast::<Vec<u8>>(), input.bytes()) };
    out.clear();
    let ok = if encoding != 0 {
        unpack(&mut data, 0).is_some_and(|v| data.is_empty() && encode(&v, out))
    } else {
        let mut left = MAX_NODES;
        data.len() <= MAX_JSON_BYTES
            && serde_json::from_slice(data)
                .ok()
                .is_some_and(|v| pack(&v, out, 0, &mut left).is_some())
    };
    if ok {
        Span::from(out.as_slice())
    } else {
        Span::default()
    }
}
