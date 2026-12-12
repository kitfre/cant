//! Passive exploration: only traverse concrete data, never call Scheme or force streams.
use crate::json;
use serde_json::Value;
use steel::{rvals::Result, steel_vm::engine::Engine, SteelVal};

pub(super) fn install(engine: &mut Engine) {
    engine.register_value("shape", SteelVal::FuncV(shape));
    engine.register_value("table", SteelVal::FuncV(table));
    engine.register_value("page", SteelVal::FuncV(page));
    engine.register_value("lines", SteelVal::FuncV(lines));
    engine.register_value("sample", SteelVal::FuncV(sample));
}

fn options<'a, const N: usize>(
    name: &str,
    args: &'a [SteelVal],
    keys: [&str; N],
) -> Result<(&'a SteelVal, [Option<&'a SteelVal>; N])> {
    let Some((value, rest)) = args.split_first() else {
        return Err(json::arity_error(name, "at least 1", 0));
    };
    let (pairs, tail) = rest.as_chunks::<2>();
    let mut found = [None; N];
    if !tail.is_empty() {
        return Err(json::argument_error(format!(
            "{name}: expected keyword/value pairs"
        )));
    }
    for [key, arg] in pairs {
        let Some(i) = keys
            .iter()
            .position(|k| matches!(key, SteelVal::SymbolV(s) if s.as_str() == *k))
        else {
            return Err(json::argument_error(format!(
                "{name}: expected {}",
                keys.join(" or ")
            )));
        };
        if found[i].replace(arg).is_some() {
            return Err(json::argument_error(format!(
                "{name}: duplicate {}",
                keys[i]
            )));
        }
    }
    Ok((value, found))
}

fn number(name: &str, arg: Option<&SteelVal>, default: usize, max: usize) -> Result<usize> {
    match arg {
        None => Ok(default),
        Some(SteelVal::IntV(v)) if *v >= 0 && *v as usize <= max => Ok(*v as usize),
        _ => Err(json::argument_error(format!(
            "{name}: expected an integer from 0 to {max}"
        ))),
    }
}

type Items<'a> = Box<dyn Iterator<Item = &'a SteelVal> + 'a>;
fn items<'a>(name: &str, xs: &'a SteelVal) -> Result<(usize, Items<'a>)> {
    match xs {
        SteelVal::ListV(xs) => Ok((xs.len(), Box::new(xs.iter()))),
        SteelVal::VectorV(xs) => Ok((xs.len(), Box::new(xs.iter()))),
        _ => Err(json::type_error(name, "a list or immutable vector", xs)),
    }
}

fn page(args: &[SteelVal]) -> Result<SteelVal> {
    let (xs, [offset, limit]) = options("page", args, ["#:offset", "#:limit"])?;
    let offset = number("page #:offset", offset, 0, isize::MAX as usize)?;
    let limit = number("page #:limit", limit, 20, 4096)?;
    let (_, iter) = items("page", xs)?;
    Ok(SteelVal::ListV(
        iter.skip(offset).take(limit).cloned().collect(),
    ))
}

fn lines(args: &[SteelVal]) -> Result<SteelVal> {
    let (text, [start, count]) = options("lines", args, ["#:start", "#:count"])?;
    let SteelVal::StringV(text) = text else {
        return Err(json::type_error("lines", "text", text));
    };
    let start = number("lines #:start", start, 1, isize::MAX as usize)?
        .checked_sub(1)
        .ok_or_else(|| json::argument_error("lines #:start is one-based"))?;
    let count = number("lines #:count", count, 40, 4096)?;
    Ok(text
        .lines()
        .skip(start)
        .take(count)
        .collect::<Vec<_>>()
        .join("\n")
        .into())
}

fn sample(args: &[SteelVal]) -> Result<SteelVal> {
    let [xs, n] = args else {
        return Err(json::arity_error("sample", "2", args.len()));
    };
    let (len, iter) = items("sample", xs)?;
    let n = number("sample count", Some(n), 0, 4096)?.min(len);
    // Evenly spaced positions including both ends (just the first when n = 1).
    let mut result = Vec::with_capacity(n);
    let intervals = n.saturating_sub(1).max(1);
    for (i, item) in iter.enumerate() {
        if result.len() == n {
            break;
        }
        if i == result.len() * (len - 1) / intervals {
            result.push(item.clone());
        }
    }
    Ok(SteelVal::ListV(result.into()))
}

fn shape(args: &[SteelVal]) -> Result<SteelVal> {
    let (value, [depth]) = options("shape", args, ["#:depth"])?;
    let depth = number("shape #:depth", depth, 2, 8)?;
    json::from_json(&summary(value, depth, &mut 64))
}

fn summary(value: &SteelVal, depth: usize, left: &mut usize) -> Value {
    *left -= 1;
    let kind = if json::is_null(value) {
        "null"
    } else {
        json::type_name(value)
    };
    let mut out = json!({"type": kind});
    if let Some(size) = super::size(value) {
        out["size"] = size;
    }
    if depth == 0 {
        return out;
    }
    match value {
        SteelVal::ListV(_) | SteelVal::VectorV(_) => {
            let mut sample = Vec::new();
            let (len, values) = items("shape", value).unwrap();
            for item in values.take(3) {
                if *left == 0 {
                    break;
                }
                sample.push(summary(item, depth - 1, left));
            }
            out["truncated"] = json!(sample.len() < len);
            out["sample"] = Value::Array(sample);
        }
        SteelVal::HashMapV(map) => {
            let mut fields = serde_json::Map::new();
            for (k, v) in map.iter().take(12) {
                if *left == 0 {
                    break;
                }
                if let SteelVal::StringV(s) | SteelVal::SymbolV(s) = k {
                    if s.len() <= 128 {
                        fields.insert(s.to_string(), summary(v, depth - 1, left));
                    }
                }
            }
            out["truncated"] = json!(fields.len() < map.len());
            out["fields"] = Value::Object(fields);
        }
        _ => {}
    }
    out
}

fn table(args: &[SteelVal]) -> Result<SteelVal> {
    let (rows, [columns, limit]) = options("table", args, ["#:columns", "#:limit"])?;
    let limit = number("table #:limit", limit, 8, 100)?;
    let (len, rows) = items("table", rows)?;
    let mut rows = rows.peekable();
    let mut keys = Vec::new();
    let mut column = |key: &SteelVal| {
        let (SteelVal::StringV(s) | SteelVal::SymbolV(s)) = key else {
            return Err(json::type_error("table column", "a string or symbol", key));
        };
        if keys.len() >= 16 || s.len() > 128 {
            return Err(json::argument_error(
                "table: select up to 16 columns of at most 128 bytes each",
            ));
        }
        keys.push(s.clone());
        Ok(())
    };
    if let Some(cols) = columns {
        for key in items("table #:columns", cols)?.1 {
            column(key)?;
        }
    } else if let Some(first) = rows.peek() {
        let SteelVal::HashMapV(map) = first else {
            return Err(json::type_error("table row", "a record", first));
        };
        for key in map.keys() {
            column(key)?;
        }
        keys.sort_by(|a, b| a.as_str().cmp(b.as_str()));
    }
    let mut text = keys
        .iter()
        .map(|key| key.escape_debug().to_string())
        .collect::<Vec<_>>()
        .join(" | ");
    for row in rows.take(limit) {
        let SteelVal::HashMapV(map) = row else {
            return Err(json::type_error("table row", "a record", row));
        };
        text.push('\n');
        for (i, key) in keys.iter().enumerate() {
            if i > 0 {
                text.push_str(" | ");
            }
            if let Some(cell) = map
                .get(&SteelVal::StringV(key.clone()))
                .or_else(|| map.get(&SteelVal::SymbolV(key.clone())))
            {
                text.push_str(&super::bounded(&json::inspect(cell), 80));
            } else {
                text.push('—');
            }
        }
    }
    if len > limit {
        text.push_str(&format!("\n… {} more rows", len - limit));
    }
    Ok(text.into())
}
