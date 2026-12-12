//! Native text codecs. Collections and projections stay in Scheme.
use crate::{json, wire::MAX_VALUE};
use std::{borrow::Cow, collections::HashSet};
use steel::{gc::Gc, rvals::Result, steel_vm::engine::Engine, SteelVal};

#[cfg(test)]
mod tests;

pub(super) fn install(engine: &mut Engine) -> Result<()> {
    engine.register_value("csv/parse", SteelVal::FuncV(parse_csv));
    engine.register_value("csv/write", SteelVal::FuncV(write_csv));
    engine.register_value("jsonl/parse", SteelVal::FuncV(parse_jsonl));
    engine.register_value("json/stringify", SteelVal::FuncV(stringify));
    engine.register_value("template", SteelVal::FuncV(template));
    engine.compile_and_run_raw_program(include_str!("data.scm"))?;
    Ok(())
}

fn check_size(len: usize) -> Result<()> {
    if len > MAX_VALUE {
        return Err(json::error("text exceeds size limit"));
    }
    Ok(())
}

fn text<'a>(name: &str, value: &'a SteelVal) -> Result<&'a str> {
    let SteelVal::StringV(s) = value else {
        return Err(json::type_error(name, "a string", value));
    };
    check_size(s.len())?;
    Ok(s.as_str())
}

fn stringify(args: &[SteelVal]) -> Result<SteelVal> {
    let [value] = args else {
        return Err(json::arity_error("json/stringify", "1", args.len()));
    };
    let encoded = json::to_json(value)?.to_string();
    check_size(encoded.len())?;
    Ok(SteelVal::StringV(encoded.into()))
}

fn parse_jsonl(args: &[SteelVal]) -> Result<SteelVal> {
    let [source] = args else {
        return Err(json::arity_error("jsonl/parse", "1", args.len()));
    };
    let mut rows = Vec::new();
    for (i, line) in text("jsonl/parse", source)?.lines().enumerate() {
        if !line.trim().is_empty() {
            rows.push(
                serde_json::from_str(line)
                    .map_err(|e| json::error(format!("jsonl/parse line {}: {e}", i + 1)))?,
            );
        }
    }
    json::from_json(&serde_json::Value::Array(rows))
}

fn scalar(value: &SteelVal) -> Result<Cow<'_, str>> {
    match value {
        SteelVal::StringV(s) => Ok(Cow::Borrowed(s.as_str())),
        SteelVal::BoolV(_) | SteelVal::IntV(_) | SteelVal::NumV(_) | SteelVal::Custom(_) => {
            Ok(Cow::Owned(json::to_json(value)?.to_string()))
        }
        _ => Err(json::type_error("field", "a JSON scalar", value)),
    }
}

fn columns(names: &[&str]) -> Result<Vec<SteelVal>> {
    let mut seen = HashSet::new();
    if names.is_empty()
        || names
            .iter()
            .any(|&name| name.is_empty() || !seen.insert(name))
    {
        return Err(json::error("CSV requires unique nonempty column names"));
    }
    check_size(names.iter().map(|s| s.len()).sum())?;
    Ok(names.iter().map(|&s| SteelVal::StringV(s.into())).collect())
}

fn csv_error(e: csv::Error) -> steel::rerrs::SteelErr {
    json::error(e.to_string())
}

fn parse_csv(args: &[SteelVal]) -> Result<SteelVal> {
    let [source] = args else {
        return Err(json::arity_error("csv/parse", "1", args.len()));
    };
    let mut reader = csv::Reader::from_reader(text("csv/parse", source)?.as_bytes());
    let header = reader.headers().map_err(csv_error)?;
    let keys = columns(&header.iter().collect::<Vec<_>>())?;
    let mut rows = Vec::new();
    for record in reader.records() {
        let record = record.map_err(csv_error)?;
        let mut row = steel::HashMap::new();
        for (key, value) in keys.iter().zip(&record) {
            row.insert(key.clone(), SteelVal::StringV(value.into()));
        }
        rows.push(SteelVal::HashMapV(Gc::new(row).into()));
    }
    Ok(SteelVal::ListV(rows.into()))
}

fn write_csv(args: &[SteelVal]) -> Result<SteelVal> {
    if !(1..=2).contains(&args.len()) {
        return Err(json::arity_error("csv/write", "1 or 2", args.len()));
    }
    let rows =
        args[0].list_or_else(|| json::type_error("csv/write", "a list of records", &args[0]))?;
    let names = match args.get(1) {
        Some(columns) => columns
            .list_or_else(|| json::type_error("csv/write columns", "a list", columns))?
            .iter()
            .map(|v| match v {
                SteelVal::SymbolV(s) => Ok(s.as_str()),
                _ => text("CSV column", v),
            })
            .collect::<Result<Vec<_>>>()?,
        None => {
            let Some(first) = rows.iter().next() else {
                return Err(json::error("csv/write needs columns for empty input"));
            };
            let SteelVal::HashMapV(row) = first else {
                return Err(json::type_error("csv/write row", "a record", first));
            };
            let mut names = row
                .keys()
                .map(|k| text("CSV column", k))
                .collect::<Result<Vec<_>>>()?;
            names.sort_unstable();
            names
        }
    };
    let keys = columns(&names)?;
    let mut writer = csv::Writer::from_writer(Vec::new());
    writer.write_record(names).map_err(csv_error)?;
    for value in rows.iter() {
        let SteelVal::HashMapV(row) = value else {
            return Err(json::type_error("csv/write row", "a record", value));
        };
        if args.len() == 1 && row.len() != keys.len() {
            return Err(json::error("csv/write rows must have the same columns"));
        }
        for key in &keys {
            let field = row
                .get(key)
                .ok_or_else(|| json::error(format!("missing CSV column {}", json::inspect(key))))?;
            let s = scalar(field)?;
            check_size(writer.get_ref().len() + s.len())?;
            writer.write_field(s.as_bytes()).map_err(csv_error)?;
        }
        writer.write_record(None::<&str>).map_err(csv_error)?;
    }
    let bytes = writer
        .into_inner()
        .map_err(|e| json::error(e.to_string()))?;
    check_size(bytes.len())?;
    Ok(SteelVal::StringV(String::from_utf8(bytes).unwrap().into()))
}

// Scan only the original input. Inserted strings are never scanned or evaluated.
fn template(args: &[SteelVal]) -> Result<SteelVal> {
    let [source, fields] = args else {
        return Err(json::arity_error("template", "2", args.len()));
    };
    let mut rest = text("template", source)?;
    let SteelVal::HashMapV(record) = fields else {
        return Err(json::type_error("template fields", "a record", fields));
    };
    let mut out = String::new();
    while let Some(i) = rest.find(['{', '}']) {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        if rest.starts_with("{{{{") || rest.starts_with("}}}}") {
            out.push_str(&rest[..2]);
            rest = &rest[4..];
        } else if let Some(after) = rest.strip_prefix("{{") {
            let (name, tail) = after
                .split_once("}}")
                .ok_or_else(|| json::error("unclosed template field"))?;
            if name.is_empty() || name.contains(['{', '}']) {
                return Err(json::error("invalid template field"));
            }
            let key = SteelVal::StringV(name.into());
            let field = record.get(&key).ok_or_else(|| {
                json::error(format!("missing template field {}", json::inspect(&key)))
            })?;
            let s = scalar(field)?;
            check_size(out.len() + s.len())?;
            out.push_str(&s);
            rest = tail;
        } else if rest.starts_with("}}") {
            return Err(json::error("unmatched template delimiter"));
        } else {
            out.push_str(&rest[..1]);
            rest = &rest[1..];
        }
    }
    out.push_str(rest);
    check_size(out.len())?;
    Ok(SteelVal::StringV(out.into()))
}
