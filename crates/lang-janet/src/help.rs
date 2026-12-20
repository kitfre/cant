use crate::plan::{Call, Slot};
use crate::{field_keyword, CheckedBinding, Type};
use std::fmt::Write;

fn hint(ty: &Type) -> String {
    match ty {
        Type::Json => "JSON".into(),
        Type::Null => "cant/null".into(),
        Type::Bool => "boolean".into(),
        Type::Integer(_) => "integer".into(),
        Type::Number(_) => "number".into(),
        Type::String => "string".into(),
        Type::Id(id) => id.name().into(),
        Type::Choice { values, .. } => values.join("|"),
        Type::List { item, .. } => format!("[{}]", hint(item)),
        Type::Map(item) => format!("{{string {}}}", hint(item)),
        Type::Record { name, .. } => name.clone(),
        Type::Union(types) => types.iter().map(hint).collect::<Vec<_>>().join("|"),
    }
}

pub(super) fn signature(name: &str, call: &Call, result: &Type) -> String {
    fn slots(out: &mut String, fields: &[Slot], positional: usize) {
        for (i, slot) in fields.iter().enumerate() {
            let operand = if i < positional {
                slot.keyword.clone()
            } else {
                format!(":{} {}", slot.keyword, hint(&slot.ty))
            };
            if slot.required {
                write!(out, " {operand}").unwrap();
            } else {
                write!(out, " [{operand}]").unwrap();
            }
        }
    }
    let mut sig = format!("({name}");
    match call {
        Call::Single(_) => sig.push_str(" value"),
        Call::Spread => sig.push_str(" & values"),
        Call::Fields { positional, fields } => slots(&mut sig, fields, *positional),
        Call::Argv { options, .. } => {
            sig.push_str(" argv");
            slots(&mut sig, options, 0);
        }
    }
    write!(sig, ") -> {}", hint(result)).unwrap();
    sig
}

pub(super) fn document(
    signature: &str,
    path: &[String],
    description: &str,
    result: &Type,
) -> String {
    let wire = path.join(".");
    let mut doc = format!("{signature}\n{description}\nWire: {wire}.");
    if let Type::Record { fields, .. } = result {
        doc.push_str("\nFields:");
        for f in fields {
            let key = field_keyword(&f.wire);
            if f.required {
                write!(doc, " :{key}").unwrap();
            } else {
                write!(doc, " [:{key}]").unwrap();
            }
        }
    }
    let example = match wire.as_str() {
        "files.read" => r#"(get (files/read "README.md" :limit 80) :text)"#,
        "room.set" => r#"(room/put "room/report" {"buildID" "A7"} :based-on 0)"#,
        "room.setFn" => r#"(room/publish-fn "room/id" `(fn [x] x)` :based-on 0)"#,
        "room.get" => r#"(get (room/get "room/report") "buildID")"#,
        "background.start" => r#"(jobs/start ["cargo" "test" "-q"] :notify :active)"#,
        "jobs.tail" => r#"(jobs/tail (get test-run :id) :max-bytes 4096)"#,
        _ => return doc,
    };
    write!(doc, "\nExample: {example}").unwrap();
    doc
}

pub(super) fn overview(bindings: &[CheckedBinding]) -> String {
    let mut text = String::from(
        "Persistent Janet REPL. One form per eval. Use doc with a search string or an exact symbol, or op=search/describe. \
         Brackets in signatures mark optional operands. Pass :keyword value pairs, not an options map. \
         Record keys are keywords; JSON keys are exact strings. Missing is nil; JSON null is cant/null.",
    );
    if bindings.iter().any(|b| b.name() == "files/read") {
        text.push_str(" Try (doc \"files/\") and (doc files/read).");
    }
    for binding in bindings {
        if text.len() + binding.signature().len() + 64 > 16 * 1024 {
            text.push_str("\nMore calls available via op=search.");
            break;
        }
        write!(text, "\n- {}", binding.signature()).unwrap();
    }
    text
}
