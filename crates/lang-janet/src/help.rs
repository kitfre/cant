use crate::plan::{Call, Slot};
use crate::{field_keyword, CheckedBinding, Type};
use std::fmt::Write;

pub(super) const SOURCE: &str = "Janet parses all forms first, then runs them in order and returns the last value. Definitions persist. Later errors do not undo earlier effects.";
pub(super) const INPUTS: &str = r#"Read literal strings with (get inputs "key"). The immutable inputs map is fresh each eval; saved values persist."#;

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
            } else if let Type::Choice { values, .. } = &slot.ty {
                // Only direct choice operands accept Janet keywords. Result
                // choices and values inside JSON containers remain strings.
                format!(":{} :{}", slot.keyword, values.join("|:"))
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
    match wire.as_str() {
        "room.set" | "room.setFn" => doc.push_str(
            "\n:based-on 0 requires absence; a positive revision must match. Omit for an unconditional write. Only a revision mismatch raises RoomRevisionConflict before writing. Other room errors raise RoomEnvError. Never retry an ambiguous failure.",
        ),
        "room.get" => doc.push_str(
            "\nMissing binding: RoomEnvError unless you pass :default. JSON keeps string keys, even with :meta true.\n:public-only true requires an explicit :channel with the exact ID of an open, unarchived public room. Otherwise RoomEnvError, even with :default.",
        ),
        "background.start" => doc.push_str(
            "\n:notify defaults to :active. :passive queues without waking; :off or explicit cancellation suppresses notice. The receipt's :notify is a string.",
        ),
        "files.edit" => doc.push_str(
            "\nedits is a vector of JSON maps using exact camelCase keys (string or keyword): {\"oldText\" \"...\" \"newText\" \"...\"} or {\"startText\" \"...\" \"endText\" \"...\" \"newText\" \"...\"}. Kebab-case keys like :old-text are rejected.",
        ),
        "jobs.tail" => doc.push_str("\nUse the receipt's :id. Reading :output does not advance the cursor."),
        _ => (),
    }
    let example = match wire.as_str() {
        "files.read" => r#"(get (files/read "README.md" :limit 80) :text)"#,
        "files.edit" => r#"(files/edit "README.md" [{"oldText" "old" "newText" "new"}])"#,
        "room.set" => r#"(room/put "room/report" {"buildID" "A7"} :based-on 0)"#,
        "room.setFn" => r#"(room/publish-fn "room/id" `(fn [x] x)` :based-on 0)"#,
        "room.get" => {
            r#"(get (room/get "room/report" :channel "ch-demo" :public-only true) "buildID")"#
        }
        "background.start" => {
            r#"(def test-run (jobs/start ["cargo" "test" "-q"] :notify :active))"#
        }
        "jobs.tail" => r#"(get (jobs/tail "job-id" :max-bytes 4096) :output)"#,
        _ => return doc,
    };
    write!(doc, "\nExample: {example}").unwrap();
    doc
}

pub(super) fn intent_map(bindings: &[CheckedBinding]) -> String {
    let mut seen = std::collections::HashSet::new();
    let mut entries = Vec::new();
    for &(label, path) in cant_host::capabilities::discovery::INTENTS {
        let Some(binding) = bindings.iter().find(|b| b.path() == path) else {
            continue;
        };
        if let Some((namespace, _)) = binding.name().split_once('/') {
            if seen.insert(namespace) {
                entries.push(format!("{label} → {namespace}/"));
            }
        }
    }
    if entries.is_empty() {
        String::new()
    } else {
        format!("Here: {}", entries.join("; "))
    }
}

pub(super) fn overview(bindings: &[CheckedBinding]) -> String {
    let mut text = format!(
        "{SOURCE} {INPUTS} Search by purpose with op=search (empty query maps host namespaces). \
         (doc \"text\") searches names; (doc symbol) or op=describe gives exact help. \
         Brackets mark optional operands. Pass :keyword value pairs, not an options map (:opt nil omits optional args). \
         Records use keyword keys; JSON objects accept string or keyword keys (exact casing still matters, e.g. \"baseRef\" vs :base-ref). Native get returns nil for a missing key. JSON null is cant/null, distinct from false. \
         (protect expr) returns [ok value-or-error]. Tool errors have :name, :message and :binding.\n\
         Janet gotchas:\n\
         - Use `...` long-strings for regexes, shell commands, and backslashes (\"...\" rejects \\d, \\|, etc.).\n\
         - Janet ≠ Clojure: (all pred xs) not 2-arg every?, (slice xs (- n)) not take-last, (get xs 1) not second, no select-keys/dissoc.",
    );
    if bindings.iter().any(|b| b.name() == "capabilities/search") {
        text.push_str(" For host calls only, use (capabilities/search \"terminal\"). User definitions can shadow host names.");
    }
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

fn unknown_symbol(message: &str) -> Option<&str> {
    let (_, rest) = message.split_once("unknown symbol ")?;
    let symbol = rest.split_whitespace().next()?;
    let symbol = symbol.trim_end_matches([',', '.', ';', ':', ')']);
    (!symbol.is_empty()).then_some(symbol)
}

pub fn error_hint(message: &str) -> Option<&'static str> {
    if let Some(symbol) = unknown_symbol(message) {
        return match symbol {
            "select-keys" => {
                Some("Hint: Janet has no select-keys; build {:a (get m :a)} or (from-pairs ...).")
            }
            "take-last" => {
                Some("Hint: use (slice xs (- (length xs) n)) or (array/slice xs (- n)).")
            }
            "second" => Some("Hint: use (get xs 1) or (xs 1)."),
            "member?" => Some("Hint: use (index-of val xs) or (has-value? xs val)."),
            "dissoc" => Some("Hint: use (put (table/clone m) k nil) or build a new struct."),
            "assoc" => Some("Hint: use (merge m {k v}) or (put tbl k v)."),
            "conj" => Some("Hint: use (array/push arr v) or [;xs v]."),
            "into" => Some("Hint: use (array/concat @[] ...) or (from-pairs ...)."),
            _ => None,
        };
    }
    if message.contains("every?")
        && (message.contains("expects at most 1 argument")
            || message.contains("expects 1 argument"))
        && !message.contains("got 0")
    {
        return Some(
            "Hint: Janet every? takes 1 arg (truthiness); use (all pred xs) for a predicate.",
        );
    }
    if message.contains("escape sequence")
        || message.contains("hex escape")
        || message.contains("unicode escape")
    {
        return Some(
            "Hint: use Janet long-strings `...` for regexes, shell scripts, or backslashes.",
        );
    }
    None
}
