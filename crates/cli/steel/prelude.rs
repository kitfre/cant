//! The bundled, effect-free interface layer. Install after registering `inputs`.
mod data;

use crate::{bindings, json};
use cant_lang_steel::{
    bindings::{BindingMode, SteelBinding},
    catalog,
};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use steel::{gc::Gc, rvals::Result as SteelResult, steel_vm::engine::Engine, SteelVal};

fn key(value: &SteelVal) -> SteelResult<SteelVal> {
    match value {
        SteelVal::StringV(value) | SteelVal::SymbolV(value) => Ok(SteelVal::StringV(value.clone())),
        _ => Err(json::type_error("record key", "a string or symbol", value)),
    }
}
fn object(args: &[SteelVal]) -> SteelResult<SteelVal> {
    let (pairs, remainder) = args.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(json::error("object expects key/value pairs"));
    }
    let mut map = steel::HashMap::new();
    for [name, value] in pairs {
        let key = key(name)?;
        if map.contains_key(&key) {
            return Err(json::error(format!(
                "duplicate object key {}",
                json::inspect(&key)
            )));
        }
        map.insert(key, value.clone());
    }
    Ok(SteelVal::HashMapV(Gc::new(map).into()))
}
// The macro only references private native procedures, never caller-visible list/apply/append.
fn object_fields(args: &[SteelVal]) -> SteelResult<SteelVal> {
    let mut pairs = Vec::new();
    for arg in args {
        let SteelVal::HashMapV(fields) = arg else {
            return Err(json::type_error("obj field", "a record (hash)", arg));
        };
        for (key, value) in fields.iter() {
            pairs.push(key.clone());
            pairs.push(value.clone());
        }
    }
    object(&pairs)
}

fn install_constructors(engine: &mut Engine) -> SteelResult<()> {
    let constructors = catalog::constructors().map_err(|error| json::error(error.to_string()))?;
    for constructor in constructors {
        let binding = SteelBinding {
            path: vec![],
            name: constructor.name.clone(),
            mode: BindingMode::Object,
            positional: constructor.positional,
            keywords: constructor.fields,
            signature_args: None,
        };
        crate::register(engine, &constructor.name, move |args| {
            let mut value = bindings::arguments(&binding, args, &BTreeMap::new())?;
            value
                .as_object_mut()
                .unwrap()
                .extend(constructor.fixed.clone());
            json::from_json(&value)
        });
    }
    Ok(())
}
const MAX_HINT_KEYS: usize = 12;
const MAX_HINT_KEY_BYTES: usize = 64;

fn format_key_name(value: &SteelVal) -> String {
    match value {
        SteelVal::StringV(s) | SteelVal::SymbolV(s) => s.as_str().to_owned(),
        other => json::inspect(other),
    }
}

fn truncate_hint_key(key: &str) -> String {
    if key.len() <= MAX_HINT_KEY_BYTES {
        return key.to_owned();
    }
    let mut end = MAX_HINT_KEY_BYTES.saturating_sub(3);
    while end > 0 && !key.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &key[..end])
}

pub(crate) fn format_missing_field(
    key: &SteelVal,
    keys: impl IntoIterator<Item = String>,
) -> String {
    let mut sorted: Vec<String> = keys.into_iter().collect();
    sorted.sort();
    let missing = json::inspect(key);
    if sorted.is_empty() {
        return format!("missing record field {missing} (record is empty)");
    }
    let shown: Vec<String> = sorted
        .iter()
        .take(MAX_HINT_KEYS)
        .map(|k| truncate_hint_key(k))
        .collect();
    if sorted.len() > MAX_HINT_KEYS {
        format!(
            "missing record field {missing} (available keys: {}, +{} more)",
            shown.join(", "),
            sorted.len() - MAX_HINT_KEYS
        )
    } else {
        format!(
            "missing record field {missing} (available keys: {})",
            shown.join(", ")
        )
    }
}

fn get(args: &[SteelVal]) -> SteelResult<SteelVal> {
    if !(2..=3).contains(&args.len()) {
        return Err(json::arity_error("get", "2 or 3", args.len()));
    }
    let SteelVal::HashMapV(record) = &args[0] else {
        return Err(json::type_error("get", "a record (hash)", &args[0]));
    };
    let key = key(&args[1])?;
    record
        .get(&key)
        .or_else(|| args.get(2))
        .cloned()
        .ok_or_else(|| {
            json::error(format_missing_field(
                &key,
                record.keys().map(format_key_name),
            ))
        })
}

fn has_key(args: &[SteelVal]) -> SteelResult<SteelVal> {
    if args.len() != 2 {
        return Err(json::arity_error("has?", "2", args.len()));
    }
    let SteelVal::HashMapV(record) = &args[0] else {
        return Err(json::type_error("has?", "a record (hash)", &args[0]));
    };
    let key = key(&args[1])?;
    Ok(SteelVal::BoolV(record.contains_key(&key)))
}

fn record_keys(args: &[SteelVal]) -> SteelResult<SteelVal> {
    if args.len() != 1 {
        return Err(json::arity_error("keys", "1", args.len()));
    }
    let SteelVal::HashMapV(record) = &args[0] else {
        return Err(json::type_error("keys", "a record (hash)", &args[0]));
    };
    let mut entries: Vec<(String, SteelVal)> = record
        .keys()
        .map(|k| (format_key_name(k), k.clone()))
        .collect();
    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(SteelVal::ListV(
        entries.into_iter().map(|(_, k)| k).collect(),
    ))
}

pub(crate) fn builtin_doc(name: &str) -> Option<&'static str> {
    Some(match name {
        "get" => "(get record key [default]) — Look up a string or symbol key in a hash record. Returns optional default when absent; otherwise errors with available keys.",
        "has?" => "(has? record key) — Return #t if hash record contains string or symbol key, #f otherwise (distinguishes absent keys from #f and json-null).",
        "keys" => "(keys record) — Return a sorted list of keys in a hash record.",
        "bound?" => "(bound? name) — Return #t if symbol or string name is currently bound as a global or in-scope macro, #f otherwise.",
        "object" => "(object k1 v1 k2 v2 ...) — Build a hash record from alternating string or symbol keys and values; errors on duplicate keys.",
        "obj" => "(obj (key value) ...) — Macro constructing a hash record with literal unquoted keys, e.g. (obj (a 1) (b 2)).",
        "let-fields" => "(let-fields ([field ...] record-expr) body ...) — Macro binding fields from a hash record via (get record 'field).",
        "value->string" => "(value->string value) — Render any Steel value into a bounded readable string safely (handles cycles and special values).",
        "json-null" => "json-null — Sentinel value representing JSON null (distinct from #f and void).",
        "input" => "(input key) — Read a literal string from the current evaluation's inputs map by string or symbol key.",
        "inputs" => "inputs — Hash map of the current evaluation's literal inputs (prefer (input 'key)).",
        "code-mode-interface-version" => "code-mode-interface-version — Integer version of the Cant Steel runner interface.",
        "replace-text" => "(replace-text old new) — Construct a files/edit replacement object {oldText, newText}.",
        "insert-before" => "(insert-before anchor text) — Construct a files/edit replacement inserting text immediately before anchor.",
        "insert-after" => "(insert-after anchor text) — Construct a files/edit replacement inserting text immediately after anchor.",
        "replace-between" => "(replace-between left right text) — Construct a files/edit replacement replacing text between left and right delimiters.",
        "json-parse" => "(json-parse text) — Parse a JSON string into Steel hashes, lists, numbers, booleans, strings, or json-null.",
        "json/stringify" => "(json/stringify value [#:pretty #t]) — Serialize a Steel value to JSON text.",
        "jsonl/parse" => "(jsonl/parse text) — Parse newline-delimited JSON text into a list of values, ignoring blank lines.",
        "csv/parse" => "(csv/parse text [#:delimiter \",\"] [#:headers #t]) — Parse CSV text into a list of hash records (string fields) or lists when #:headers #f.",
        "csv/write" => "(csv/write rows [columns]) — Format a list of hash records as CSV text with optional explicit column order.",
        "template" => "(template text record) — Substitute {{key}} placeholders in text from a hash record.",
        "shape" => "(shape value) — Summarize a value's type, size, sample items, and record fields without dumping full contents.",
        "table" => "(table rows [#:columns '(col ...)] [#:limit 20] [#:max-width 40]) — Format a list of hash records as a compact aligned table.",
        "page" => "(page xs [#:offset 0] [#:limit 20]) — Slice a list or vector for pagination.",
        "lines" => "(lines text [#:start 1] [#:count 40]) — Extract 1-based line ranges from a string.",
        "sample" => "(sample xs n) — Pick n evenly spaced elements from a list or vector, including endpoints.",
        "result" => "(result id) — Retrieve a retained immutable evaluation result by submission ID.",
        "last-result" => "(last-result) — Retrieve the most recent retained evaluation result.",
        "results" => "(results) — List metadata (id, type, bytes) for retained evaluation results in this workspace.",
        "parallel-calls" => "(parallel-calls [#:limit n] expr ...) — Run independent capability calls concurrently and return their results as a list.",
        "error-info" => "(error-info err) — Extract structured error metadata {kind, name, message, ...} from a caught error object.",
        "print" => "(print value ...) — Emit bounded REPL-formatted values to console output.",
        "inspect" => "(inspect value ...) — Emit compact inspected representations of values to console output.",
        "console-log" => "(console-log value ...) — Emit JSON-serialized values to console output.",
        "tool-call" => "(tool-call tool-name args) — Invoke a capability by internal tool name with a JSON args record.",
        "tool-raw" => "(tool-raw tool-name args) — Invoke a raw host tool by name with a JSON args record.",
        "scripts/file" => "(scripts/file path) — Construct a file-backed script descriptor {kind: \"file\", path} for scripts/run or system/script-step.",
        "scripts/inline" => "(scripts/inline interpreter content [#:interpreter-args args] [#:filename-extension ext]) — Construct an inline script descriptor for scripts/run or system/script-step.",
        "system/exec-step" => "(system/exec-step command [args] [#:cwd dir] [#:env map]) — Construct an exec pipeline step for system/pipeline.",
        "system/script-step" => "(system/script-step script [args] [#:cwd dir] [#:env map]) — Construct a script pipeline step for system/pipeline.",
        "workspace/save" => "(workspace/save path value) — Write value as a create-only JSON snapshot file via files/write.",
        "workspace/load" => "(workspace/load path) — Read and parse a complete JSON snapshot file via files/read.",
        "room/def" => "(room/def name expr [doc]) or (room/def (name arg ...) body ...) — Define a local binding/function and publish it to your namespace in Room Env.",
        "room/share" => "(room/share name expr [doc]) or (room/share (name arg ...) body ...) — Define a local binding/function and publish it as a shared room/<name> binding in Room Env.",
        "room/use" => "(room/use 'ns/name) — Load a Room Env binding by symbol or string; evaluates published functions into a callable procedure.",
        "room/import" => "(room/import src-channel key [target]) — Copy a Room Env value or function from another channel into the current room as shared room/<target>.",
        "steward/digest!" => "(steward/digest! digest) — Publish the shared room/digest (Room Living Brief) in Room Env.",
        "steward/notes!" => "(steward/notes! notes) — Publish the shared room/notes (Staged Room Notes) in Room Env.",
        "peer/status!" => "(peer/status! status-obj) — Publish your peer workstream status to <handle>/status in Room Env.",
        "steward/task!" => "(steward/task! task-id spec) — Publish a shared room/task-<id> task spec in Room Env.",
        "steward/watch-done!" => "(steward/watch-done! key [note]) — Register a one-shot Room Env watch firing when key's status field equals \"done\".",
        "steward/watch-peer!" => "(steward/watch-peer! key [note]) — Register a one-shot Room Env watch firing when key's status field enters done/blocked/proposal/question.",
        "ctx/checkpoint!" => "(ctx/checkpoint! [#:brief text] [#:since cp] [#:recent n] [#:max-tokens n] [#:rotate #t]) — Create an immutable durable context checkpoint and optionally schedule deferred idle-boundary rotation.",
        _ => return None,
    })
}

pub(crate) fn install_macro_bound_hook(engine: &mut Engine, macros: Arc<Mutex<HashSet<String>>>) {
    let func = SteelVal::anonymous_boxed_function(Arc::new(move |args: &[SteelVal]| {
        let [arg] = args else {
            return Err(json::arity_error("#%private/macro-bound?", "1", args.len()));
        };
        let name = match arg {
            SteelVal::StringV(s) | SteelVal::SymbolV(s) => s.as_str(),
            _ => return Err(json::type_error("bound?", "a symbol or string", arg)),
        };
        let guard = macros
            .lock()
            .map_err(|_| json::error("Macro index lock failed"))?;
        Ok(SteelVal::BoolV(guard.contains(name)))
    }));
    if engine.global_exists("#%private/macro-bound?") {
        engine.update_value("#%private/macro-bound?", func);
    } else {
        engine.register_value("#%private/macro-bound?", func);
    }
}

pub(crate) fn sync_macro_set(
    engine: &Engine,
    macros: &Arc<Mutex<HashSet<String>>>,
) -> SteelResult<()> {
    let mut guard = macros
        .lock()
        .map_err(|_| json::error("Macro index lock failed"))?;
    guard.clear();
    guard.extend(
        engine
            .in_scope_macros()
            .keys()
            .map(|name| name.resolve().to_string()),
    );
    Ok(())
}
fn value_to_string(args: &[SteelVal]) -> SteelResult<SteelVal> {
    let [value] = args else {
        return Err(json::arity_error("value->string", "1", args.len()));
    };
    Ok(SteelVal::StringV(json::inspect(value).into()))
}

// Steel 0.8.3 already supplies -> and ->>; don't replace standard macros.
// Keeping this source separate preserves user source offsets and prelude diagnostics.
const SOURCE: &str = r#"
(define-syntax obj
  (syntax-rules ()
    ((_ (key value) ...)
     (#%private/object-fields (#%private/object 'key value) ...))))

;;@doc
;; (input key) — Read a literal string from the current evaluation's inputs map by string or symbol key.
(define (input key) (get inputs key))
;;@doc
;; (bound? name) — Return #t if symbol or string name is currently bound as a global or in-scope macro, #f otherwise.
(define (bound? name)
  (let ([s (cond [(symbol? name) name]
                 [(string? name) (string->symbol name)]
                 [else (error "bound? expects a symbol or string")])])
    (or (#%private/macro-bound? (symbol->string s))
        (with-handler (lambda (_) #f) (begin (eval s) #t)))))
;;@doc
;; (replace-text old new) — Construct a files/edit replacement object {oldText, newText}.
(define (replace-text old new) (object "oldText" old "newText" new))
;;@doc
;; (insert-before anchor text) — Construct a files/edit replacement inserting text immediately before anchor.
(define (insert-before anchor text) (replace-text anchor (string-append text anchor)))
;;@doc
;; (insert-after anchor text) — Construct a files/edit replacement inserting text immediately after anchor.
(define (insert-after anchor text) (replace-text anchor (string-append anchor text)))
;;@doc
;; (replace-between left right text) — Construct a files/edit replacement replacing text between left and right delimiters.
(define (replace-between left right text)
  (object "startText" left "endText" right "newText" text))

;; Named snapshots are ordinary, create-only JSON files. These forms expand
;; to the caller's authorized bindings, never a new route to the filesystem.
(define-syntax workspace/save
  (syntax-rules ()
    ((_ path value) (files/write path (json/stringify value)))))
(define-syntax workspace/load
  (syntax-rules ()
    ((_ path)
     (let ([reply (files/read path)])
       (if (get reply 'complete)
           (json-parse (get reply 'text))
           (error "workspace/load requires a complete snapshot"))))))

(define-syntax let-fields
  (syntax-rules ()
    ((_ ([field ...] expression) body ...)
     (let ([record expression])
       (let ([field (get record 'field)] ...)
         body ...)))))

(define-syntax room/def
  (syntax-rules ()
    ((_ (name arg ...) body ...)
     (begin
       (define (name arg ...) body ...)
       (room/set-fn
         (symbol->string 'name)
         (value->string '(lambda (arg ...) body ...))
         #:params (map value->string '(arg ...)))))
    ((_ name expr doc)
     (begin
       (define name expr)
       (room/set (symbol->string 'name) name #:doc doc)))
    ((_ name expr)
     (begin
       (define name expr)
       (room/set (symbol->string 'name) name)))))

(define-syntax room/share
  (syntax-rules ()
    ((_ (name arg ...) body ...)
     (begin
       (define (name arg ...) body ...)
       (room/set-fn
         (symbol->string 'name)
         (value->string '(lambda (arg ...) body ...))
         #:params (map value->string '(arg ...))
         #:shared #t)))
    ((_ name expr doc)
     (begin
       (define name expr)
       (room/set (symbol->string 'name) name #:doc doc #:shared #t)))
    ((_ name expr)
     (begin
       (define name expr)
       (room/set (symbol->string 'name) name #:shared #t)))))

(define-syntax room/use
  (syntax-rules ()
    ((_ key)
     (let ([k key])
       (let ([key-str (if (symbol? k) (symbol->string k) k)])
         (let ([meta (room/get key-str #:meta #t)])
           (if (equal? (get meta 'kind) "fn")
               (eval (read (open-input-string (get meta 'source))))
               (get meta 'value))))))))

(define-syntax room/import
  (syntax-rules ()
    ((_ src-channel key target)
     (let* ([src src-channel]
            [k key]
            [key-str (if (symbol? k) (symbol->string k) k)]
            [t target]
            [target-name (if (symbol? t) (symbol->string t) t)]
            [meta (room/get key-str #:channel src #:meta #t)])
       (if (equal? (get meta 'kind) "fn")
           (room/set-fn target-name (get meta 'source) #:params (get meta 'params) #:doc (string-append "imported from " src ":" key-str) #:shared #t)
           (room/set target-name (get meta 'value) #:doc (string-append "imported from " src ":" key-str) #:shared #t))))
    ((_ src-channel key)
     (let* ([src src-channel]
            [k key]
            [key-str (if (symbol? k) (symbol->string k) k)]
            [slash-parts (split-many key-str "/")]
            [target-name (if (pair? slash-parts) (car (reverse slash-parts)) key-str)]
            [meta (room/get key-str #:channel src #:meta #t)])
       (if (equal? (get meta 'kind) "fn")
           (room/set-fn target-name (get meta 'source) #:params (get meta 'params) #:doc (string-append "imported from " src ":" key-str) #:shared #t)
           (room/set target-name (get meta 'value) #:doc (string-append "imported from " src ":" key-str) #:shared #t))))))

(define-syntax steward/digest!
  (syntax-rules ()
    ((_ digest)
     (room/set "digest" digest #:doc "Room Living Brief" #:shared #t))))

(define-syntax steward/notes!
  (syntax-rules ()
    ((_ notes)
     (room/set "notes" notes #:doc "Staged Room Notes" #:shared #t))))

(define-syntax peer/status!
  (syntax-rules ()
    ((_ status-obj)
     (room/set "status" status-obj #:doc "Peer workstream status"))))

(define-syntax steward/task!
  (syntax-rules ()
    ((_ task-id spec)
     (let* ([tid task-id]
            [id-str (if (symbol? tid) (symbol->string tid) tid)])
       (room/set (string-append "task-" id-str) spec #:doc (string-append "task " id-str) #:shared #t)))))

(define-syntax steward/watch-done!
  (syntax-rules ()
    ((_ key note)
     (let* ([k key]
            [key-str (if (symbol? k) (symbol->string k) k)])
       (room/watch key-str #:when-field "status" #:equals "done" #:once #t #:note note)))
    ((_ key)
     (let* ([k key]
            [key-str (if (symbol? k) (symbol->string k) k)])
       (room/watch key-str #:when-field "status" #:equals "done" #:once #t)))))

(define-syntax steward/watch-peer!
  (syntax-rules ()
    ((_ key note)
     (let* ([k key]
            [key-str (if (symbol? k) (symbol->string k) k)])
       (room/watch key-str
                   #:when-field "status"
                   #:in (list "done" "blocked" "proposal" "question")
                   #:once #t
                   #:note note)))
    ((_ key)
     (let* ([k key]
            [key-str (if (symbol? k) (symbol->string k) k)])
       (room/watch key-str
                   #:when-field "status"
                   #:in (list "done" "blocked" "proposal" "question")
                   #:once #t)))))

(define-syntax ctx/checkpoint!
  (syntax-rules ()
    ((_ args ...)
     (ctx/checkpoint args ...))))
"#;

pub fn install(engine: &mut Engine) -> SteelResult<()> {
    let macros = Arc::new(Mutex::new(HashSet::new()));
    engine.register_value("json-null", json::null());
    engine.register_value("object", SteelVal::FuncV(object));
    engine.register_value("#%private/object", SteelVal::FuncV(object));
    engine.register_value("#%private/object-fields", SteelVal::FuncV(object_fields));
    install_macro_bound_hook(engine, macros.clone());
    install_constructors(engine)?;
    engine.register_value("get", SteelVal::FuncV(get));
    engine.register_value("has?", SteelVal::FuncV(has_key));
    engine.register_value("keys", SteelVal::FuncV(record_keys));
    // Steel's general printer can call custom printers; this boundary cannot.
    engine.register_value("value->string", SteelVal::FuncV(value_to_string));
    // A separate compilation gets its own SourceId without shifting user lines.
    // The with_path API canonicalizes a real file in Steel 0.8.3, so do not use it.
    engine.compile_and_run_raw_program(SOURCE)?;
    data::install(engine)?;
    sync_macro_set(engine, &macros)
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn engine() -> Engine {
        let mut engine = crate::test_engine();
        engine.register_value(
            "inputs",
            json::from_json(&serde_json::json!({"source": "literal"})).unwrap(),
        );
        install(&mut engine).unwrap();
        engine
    }
    pub(super) fn eval(source: &str) -> serde_json::Value {
        let values = engine()
            .compile_and_run_raw_program(source.to_owned())
            .unwrap();
        json::to_json(values.last().unwrap()).unwrap()
    }

    #[test]
    fn raw_here_strings_and_edits_preserve_literal_text() {
        assert_eq!(
            eval(
                r#"(list (insert-before "a" "b") (insert-after "a" "b")
            (replace-between "left" "right" #<<END_TEXT
"x" \s+\d
END_TEXT))"#
            ),
            serde_json::json!([
                {"oldText":"a","newText":"ba"}, {"oldText":"a","newText":"ab"},
                {"startText":"left","endText":"right","newText":"\"x\" \\s+\\d\n"}
            ])
        );
    }

    #[test]
    fn records_and_macros() {
        assert_eq!(
            eval("(list (obj) (obj (maxOutputBytes 42)) (replace-text (input 'source) \"new\"))"),
            serde_json::json!([{}, {"maxOutputBytes":42}, {"oldText":"literal", "newText":"new"}])
        );
        assert_eq!(eval("(let ([get (lambda args #f)] [object (lambda args #f)] [record 99]) (let-fields ([a] (obj (a 42))) (list a record)))"), serde_json::json!([42,99]));
        assert_eq!(
            eval("(list (-> 3 (+ 2) (* 4)) (->> '(1 2) (map (lambda (x) (+ x 1))) (apply +)))"),
            serde_json::json!([20, 5])
        );
    }
    #[test]
    fn values_evaluate_once_in_order_and_inspection_handles_guest_cycles() {
        assert_eq!(
            eval(
                r#"
            (define n 0)
            (define made (obj (a (begin (set! n (+ n 1)) n)) (b (begin (set! n (+ n 1)) n))))
            (let-fields ([a b] (begin (set! n (+ n 1)) made)) (list a b n))
        "#
            ),
            serde_json::json!([1, 2, 3])
        );
        assert_eq!(eval("(let-fields ([] (obj)) 42)"), serde_json::json!(42));
        assert_eq!(
            eval("(define cycle (box #f)) (set-box! cycle cycle) (value->string cycle)"),
            serde_json::json!("#<box>")
        );
        assert_eq!(
            eval("(list (value->string +inf.0) (value->string +nan.0) (value->string void))"),
            serde_json::json!(["inf", "NaN", "#<void>"])
        );
        assert_eq!(
            eval("(struct record (text)) (value->string (record 'hello))"),
            serde_json::json!("#<struct record hello>")
        );
    }

    #[test]
    fn helper_errors_report_types_and_counts_without_dumping_values() {
        for (source, kind, message) in [
            (
                r#"(get "private text" 'field)"#,
                steel::rerrs::ErrorKind::TypeMismatch,
                "get expected a record (hash), received string",
            ),
            (
                "(get (obj) 42)",
                steel::rerrs::ErrorKind::TypeMismatch,
                "record key expected a string or symbol, received number",
            ),
            (
                "(get (obj))",
                steel::rerrs::ErrorKind::ArityMismatch,
                "get expected 2 or 3 arguments, received 1",
            ),
        ] {
            let error = engine().compile_and_run_raw_program(source).unwrap_err();
            assert_eq!(error.kind(), kind);
            assert!(error.to_string().contains(message));
            assert!(!error.to_string().contains("private text"));
        }
    }

    #[test]
    fn null_and_missing() {
        assert_eq!(eval("(list (void? json-null) (equal? json-null json-null) (get (obj (nil json-null) (no #f)) 'nil 42) (get (obj (no #f)) 'no 42) (get (obj) 'absent 42))"), serde_json::json!([false,true,null,false,42]));
        for source in [
            "(obj (a 1) (a 2))",
            "(get (obj) 'absent)",
            "(let-fields ([absent] (obj)) absent)",
        ] {
            assert!(
                engine().compile_and_run_raw_program(source).is_err(),
                "{source}"
            );
        }
    }

    #[test]
    fn room_def_share_and_use_macros_roundtrip_values_and_functions() {
        let mut eng = engine();
        let out = eng
            .compile_and_run_raw_program(
                r#"
                (define _store (hash))
                (define (room/set name val #:shared [shared #f] #:doc [doc #f])
                  (let ([k (if shared (string-append "room/" name) (string-append "me/" name))])
                    (set! _store (hash-insert _store k (obj (kind "value") (value val) (doc doc))))
                    k))
                (define (room/set-fn name src #:params [params '()] #:shared [shared #f] #:doc [doc #f])
                  (let ([k (if shared (string-append "room/" name) (string-append "me/" name))])
                    (set! _store (hash-insert _store k (obj (kind "fn") (source src) (params params) (doc doc))))
                    k))
                (define (room/get key #:meta [meta #f])
                  (hash-ref _store key))

                (room/def sites '(1 2 3) "candidate sites")
                (room/share (add x y) (+ x y))
                (let ([fn-add (room/use 'room/add)]
                      [got-sites (room/use 'me/sites)])
                  (list (fn-add 20 22) got-sites (add 1 2) sites))
                "#
                .to_string(),
            )
            .unwrap();
        assert_eq!(
            json::to_json(out.last().unwrap()).unwrap(),
            serde_json::json!([42, [1, 2, 3], 3, [1, 2, 3]])
        );
    }

    #[test]
    fn steward_watch_peer_and_done_macros_expand_expected_room_watch_calls() {
        let mut eng = engine();
        let out = eng
            .compile_and_run_raw_program(
                r#"
                (define _calls '())
                (define (room/watch key
                                    #:when-field [when-field #f]
                                    #:equals [equals #f]
                                    #:in [in-vals #f]
                                    #:once [once #f]
                                    #:note [note #f])
                  (let ([entry (obj (key key)
                                    (whenField when-field)
                                    (equals equals)
                                    (in in-vals)
                                    (once once)
                                    (note note))])
                    (set! _calls (append _calls (list entry)))
                    entry))

                (steward/watch-peer! 'cant/status "review cant")
                (steward/watch-peer! "ui/status")
                (steward/watch-done! 'cant/status "done only")
                _calls
                "#
                .to_string(),
            )
            .unwrap();
        assert_eq!(
            json::to_json(out.last().unwrap()).unwrap(),
            serde_json::json!([
                {
                    "key": "cant/status",
                    "whenField": "status",
                    "equals": false,
                    "in": ["done", "blocked", "proposal", "question"],
                    "once": true,
                    "note": "review cant"
                },
                {
                    "key": "ui/status",
                    "whenField": "status",
                    "equals": false,
                    "in": ["done", "blocked", "proposal", "question"],
                    "once": true,
                    "note": false
                },
                {
                    "key": "cant/status",
                    "whenField": "status",
                    "equals": "done",
                    "in": false,
                    "once": true,
                    "note": "done only"
                }
            ])
        );
    }

    #[test]
    fn get_missing_field_error_includes_bounded_available_keys_without_values() {
        let empty_err = engine()
            .compile_and_run_raw_program("(get (obj) 'missing)")
            .unwrap_err()
            .to_string();
        assert!(empty_err.contains(r#"missing record field "missing" (record is empty)"#));

        let small_err = engine()
            .compile_and_run_raw_program(
                r#"(get (obj (name "secret-val") (fromHandle "demo") (lastError "boom")) 'lastErr)"#,
            )
            .unwrap_err()
            .to_string();
        assert!(
            small_err.contains(
                r#"missing record field "lastErr" (available keys: fromHandle, lastError, name)"#
            ),
            "unexpected error: {small_err}"
        );
        assert!(!small_err.contains("secret-val"));

        let many_keys_expr = (0..15)
            .map(|i| format!("(k{i:02} {i})"))
            .collect::<Vec<_>>()
            .join(" ");
        let many_err = engine()
            .compile_and_run_raw_program(format!("(get (obj {many_keys_expr}) 'nope)"))
            .unwrap_err()
            .to_string();
        assert!(
            many_err.contains(
                r#"missing record field "nope" (available keys: k00, k01, k02, k03, k04, k05, k06, k07, k08, k09, k10, k11, +3 more)"#
            ),
            "unexpected error: {many_err}"
        );
    }

    #[test]
    fn introspection_helpers_has_keys_and_bound() {
        assert_eq!(
            eval(
                r#"(let ([rec (obj (z 1) (a #f) (m json-null))])
                     (list (has? rec 'a)
                           (has? rec "m")
                           (has? rec 'missing)
                           (keys rec)
                           (keys (obj))
                           (bound? 'get)
                           (bound? "has?")
                           (bound? 'obj)
                           (bound? 'room/def)
                           (bound? 'definitely-not-bound-123)
                           (bound? "definitely-not-bound-123")))"#
            ),
            serde_json::json!([
                true,
                true,
                false,
                ["a", "m", "z"],
                [],
                true,
                true,
                true,
                true,
                false,
                false
            ])
        );
        for source in [
            "(has? '(1 2) 'a)",
            "(has? (obj) 42)",
            "(has? (obj))",
            "(keys '(1 2))",
            "(keys)",
            "(bound? 42)",
        ] {
            assert!(
                engine().compile_and_run_raw_program(source).is_err(),
                "{source}"
            );
        }
    }
}
