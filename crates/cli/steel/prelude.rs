//! The bundled, effect-free interface layer. Install after registering `inputs`.
mod data;
mod views;

pub(crate) use views::view_payload;

use crate::{bindings, json};
use cant_lang_steel::{
    bindings::{BindingMode, SteelBinding},
    catalog,
};
use std::collections::BTreeMap;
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
        .ok_or_else(|| json::error(format!("missing record field {}", json::inspect(&key))))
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

(define (input key) (get inputs key))
(define (replace-text old new) (object "oldText" old "newText" new))
(define (insert-before anchor text) (replace-text anchor (string-append text anchor)))
(define (insert-after anchor text) (replace-text anchor (string-append anchor text)))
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
"#;

pub fn install(engine: &mut Engine) -> SteelResult<()> {
    engine.register_value("json-null", json::null());
    engine.register_value("object", SteelVal::FuncV(object));
    engine.register_value("#%private/object", SteelVal::FuncV(object));
    engine.register_value("#%private/object-fields", SteelVal::FuncV(object_fields));
    install_constructors(engine)?;
    engine.register_value("get", SteelVal::FuncV(get));
    // Steel's general printer can call custom printers; this boundary cannot.
    engine.register_value("value->string", SteelVal::FuncV(value_to_string));
    // A separate compilation gets its own SourceId without shifting user lines.
    // The with_path API canonicalizes a real file in Steel 0.8.3, so do not use it.
    engine.compile_and_run_raw_program(SOURCE)?;
    views::install(engine);
    data::install(engine)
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
}
