use super::*;
use serde_json::{json, Value};

fn engine() -> Engine {
    let mut engine = crate::test_engine();
    engine.register_value("inputs", SteelVal::empty_hashmap());
    crate::prelude::install(&mut engine).unwrap();
    engine
}

fn eval(source: &str) -> Value {
    let values = engine()
        .compile_and_run_raw_program(source.to_owned())
        .unwrap();
    json::to_json(values.last().unwrap()).unwrap()
}

#[test]
fn helpers_are_installed_without_shadowing_native_globals() {
    let mut engine = crate::test_engine();
    let reserved = cant_lang_steel::catalog::native_reservations();
    let names = "group-by frequencies distinct distinct-by sort-by index-by partition-by
                 chunks zip enumerate flat-map pluck map-values select-keys omit-keys get-in
                 update-in merge-records mean median percentile stddev min-by max-by
                 stats/describe csv/parse csv/write jsonl/parse json/stringify template";
    for name in names.split_whitespace() {
        assert!(!engine.global_exists(name), "already defined: {name}");
        if name.contains('/') {
            assert!(reserved.contains(name), "unreserved: {name}");
        }
    }
    engine.register_value("inputs", SteelVal::empty_hashmap());
    crate::prelude::install(&mut engine).unwrap();
    for name in names.split_whitespace() {
        assert!(engine.global_exists(name), "not installed: {name}");
    }
}

#[test]
fn lists_and_native_helpers_compose() {
    assert_eq!(
        eval(
            r#"
        (list (chunks '(1 2 3 4 5) 2) (chunks '() 2)
              (enumerate '("a" "b")) (zip '(1 2) '(3))
              (drop (take '(1 2 3 4) 3) 1) (flatten '(1 (2 (3))))
              (flat-map (lambda (x) (list (list x) x)) '(1 2))
              (partition-by even? '(1 3 4 5 7))
              (distinct '(2 1 2 3 1)) (hash-ref (frequencies '(1 1 2)) 1))
    "#
        ),
        json!([
            [[1, 2], [3, 4], [5]],
            [],
            [[0, "a"], [1, "b"]],
            [[1, 3]],
            [2, 3],
            [1, 2, 3],
            [[1], 1, [2], 2],
            [[1, 3], [4], [5, 7]],
            [2, 1, 3],
            2
        ])
    );
}

#[test]
fn stats() {
    assert_eq!(
        eval("(stats/describe '(4 2 2 4))"),
        json!({"count":4,"sum":12,"min":2,"max":4,"mean":3.0,"median":3.0,"stddev":1.0})
    );
}

#[test]
fn projections_are_ordered_stable_and_canonicalize_null_keys() {
    assert_eq!(
        eval(
            r#"
        (define rows (list (obj (team "b") (n 2)) (obj (team "a") (n 3))
                           (obj (team "b") (n 1)) (obj (team "b") (n 3))))
        (define calls 0)
        (define sorted (sort-by (lambda (r) (set! calls (+ 1 calls)) (get r 'team)) rows))
        (list (pluck 'n sorted) calls (pluck "team" (sort-by 'n rows))
              (map-values (lambda (xs) (pluck 'n xs)) (group-by "team" rows))
              (map-values (lambda (r) (get r 'n)) (index-by 'team rows))
              (pluck 'n (distinct-by 'team rows)) (get (max-by 'n rows) 'team)
              (get (min-by "team" rows) 'n)
              (distinct (jsonl/parse "null\nfalse\nnull"))
              (sort-by 'n '()) (partition-by 'team '()))
    "#
        ),
        json!([[3,2,1,3],4,["b","b","a","b"],{"a":[3],"b":[2,1,3]}, {"a":3,"b":3},[2,3],"a",3,[null,false],[],[]])
    );
}

#[test]
fn immutable_records_distinguish_missing_and_false() {
    assert_eq!(
        eval(
            r#"
        (define row (obj (nested (obj (count 3) (flag #f) (empty json-null))) (tag "old")))
        (define updated (update-in row '(nested "count") add1))
        (list (get-in row '(nested count)) (get-in updated '(nested count))
              (get-in row '(nested flag) 1) (get-in row '(nested empty) 1)
              (get-in row '(absent deeper) 1) (select-keys row '("tag" absent))
              (merge-records (omit-keys row '(nested)) (obj (tag "new")) (obj (x 1))))
    "#
        ),
        json!([3,4,false,null,1,{"tag":"old"},{"tag":"new","x":1}])
    );
}

#[test]
fn quantiles_include_endpoints_and_interpolate() {
    assert_eq!(
        eval(
            r#"
        (define xs '(9 1 5 2))
        (list (percentile xs 0) (percentile xs 25) (percentile xs 100)
              (median '(3 1 2)) (stddev '(5)) (mean '(1 2)) (sum '()))
    "#
        ),
        json!([1, 1.75, 9, 2, 0.0, 1.5, 0])
    );
}

#[test]
fn csv_round_trip_preserves_text_and_allows_explicit_conversion() {
    assert_eq!(
        eval(
            r#"
        (define rows (csv/parse "n,label\r\n007,\"λ,\"\"a\"\"\r\nb\"\r\n0,\r\n"))
        (list rows (map string->number (pluck 'n rows))
              (equal? rows (csv/parse (csv/write rows '(label "n"))))
              (csv/write (list (obj (z 2) (a #f)))) (csv/write '() '(a b)))
    "#
        ),
        json!([[{"n":"007","label":"λ,\"a\"\r\nb"},{"n":"0","label":""}],[7,0],true,"a,z\nfalse,2\n","a,b\n"])
    );
}

#[test]
fn templates_are_literal_and_json_uses_the_value_boundary() {
    assert_eq!(
        eval(
            r#"
        (define doc (jsonl/parse "\r\n{\"tag\":null}\n   \n[false,1]\n"))
        (list doc (json/stringify doc)
              (template "{{{{tag}}}} {{v}} {{n}} {{flag}} {{nil}} {{(+ 1 2)}}"
                        (object 'v "{{n}}" 'n 7 'flag #f 'nil json-null "(+ 1 2)" "literal")))
    "#
        ),
        json!([[{"tag":null},[false,1]],"[{\"tag\":null},[false,1]]","{{tag}} {{n}} 7 false null literal"])
    );
}

#[test]
fn invalid_inputs_fail_instead_of_silently_losing_data() {
    let mut engine = engine();
    for (source, message) in [
        ("(chunks '(1 2) 0)", "positive integer"),
        ("(percentile '(1 2) 101)", "0 to 100"),
        ("(median '())", "nonempty"),
        ("(mean '(3 #f))", "finite real"),
        ("(stddev (list 1 +nan.0))", "finite real"),
        ("(update-in (obj) '(a b) add1)", "missing record field"),
        (r#"(csv/parse "x,x\n1,2")"#, "unique"),
        (r#"(csv/parse "x,y\n1")"#, "fields"),
        (
            r#"(csv/write (list (obj (x 1)) (obj (x 2) (y 3))))"#,
            "same columns",
        ),
        (r#"(jsonl/parse "1\n\n{")"#, "line 3"),
        ("(json/stringify '(symbol))", "not JSON-safe"),
        (r#"(template "{{missing}}" (obj))"#, "missing"),
        (r#"(template "{{x" (obj))"#, "unclosed"),
    ] {
        let err = engine.compile_and_run_raw_program(source).unwrap_err();
        assert!(err.to_string().contains(message), "{source}: {err}");
    }
}
