//! Isolated worker only: a one-shot computation has no Ready, tools or history.
use super::*;
use cant_protocol::runner::{MountedPrelude, PreludeExport, RoomComputation, MAX_SOURCE_BYTES};
use std::io::Seek;

const KIND: &str = "demo.card/v1";

fn fixture() -> MountedPrelude {
    let mut p = MountedPrelude {
        name: "cards".into(),
        language: "janet".into(),
        preview_kinds: vec![KIND.into()],
        source: r#"
            (defn helper [x] {"kind" "demo.card/v1" "body" x})
            (defn view/card [x] (helper x))
            (defn demo/caught [x] (cant/attempt (fn [] ((cant/resolve "room/get") x))) 7)
            (defn demo/local [x] (cant/attempt (fn [] (error x))) 7)"#
            .into(),
        exports: ["view/card", "demo/caught", "demo/local"]
            .into_iter()
            .map(|name| PreludeExport {
                name: name.into(),
                signature: format!("({name} x)"),
                doc: None,
            })
            .collect(),
        sha256: String::new(),
    };
    let bytes =
        serde_json::to_vec(&(&p.language, &p.preview_kinds, &p.source, &p.exports)).unwrap();
    p.sha256 = format!("{:x}", Sha256::digest(bytes));
    p
}

fn request(source: &str, state: Value) -> RoomComputation {
    RoomComputation {
        language: "janet".into(),
        source: source.into(),
        state,
        preludes: vec![fixture()],
    }
}

async fn one_shot(input: &[u8], args: &[&str], expected: Option<&Value>) {
    let dir = tempfile::tempdir().unwrap();
    let mut stdin = tempfile::tempfile_in(dir.path()).unwrap();
    stdin.write_all(input).unwrap();
    stdin.rewind().unwrap();
    let output = timeout(
        Duration::from_secs(10),
        tokio::process::Command::new(WORKER)
            .env_clear()
            .current_dir(dir.path())
            .args(args)
            .stdin(stdin)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    let status = output.status;
    let bytes = output.stdout;
    let sample = String::from_utf8_lossy(&input[..input.len().min(96)]);
    if let Some(value) = expected {
        assert!(status.success(), "{status}: {sample}");
        assert_eq!(bytes.len(), serde_json::to_vec(value).unwrap().len());
        assert!(bytes.len() <= RoomComputation::MAX_RESULT_BYTES);
        assert!(
            serde_json::from_slice::<Value>(&bytes).unwrap() == *value,
            "{sample}"
        );
    } else {
        assert!(
            !status.success() && status.code().is_some() && bytes.is_empty(),
            "{status}: {sample}"
        );
    }
}

async fn compute(req: &RoomComputation, expected: Option<&Value>) {
    one_shot(
        &serde_json::to_vec(req).unwrap(),
        &[RoomComputation::FLAG],
        expected,
    )
    .await;
}

#[tokio::test]
async fn sole_flag_one_request_to_eof_and_exact_input_limits() {
    let mut req = request("(fn [s] 7)", json!({}));
    req.preludes.clear();
    let mut bytes = serde_json::to_vec(&req).unwrap();
    let flag = RoomComputation::FLAG;
    for args in [
        [flag, flag],
        [flag, MountedPrelude::CHECK_FLAG],
        ["--unknown", flag],
    ] {
        one_shot(&bytes, &args, None).await;
    }
    one_shot(b"{", &[flag], None).await;
    one_shot(&[bytes.as_slice(), b" {}"].concat(), &[flag], None).await;
    let mut extra = serde_json::to_value(&req).unwrap();
    extra["bindings"] = json!({});
    one_shot(&serde_json::to_vec(&extra).unwrap(), &[flag], None).await;
    bytes.resize(DEFAULT_MAX_PROTOCOL_BYTES, b' ');
    one_shot(&bytes, &[flag], Some(&json!(7))).await;
    bytes.push(b' ');
    one_shot(&bytes, &[flag], None).await;

    req.source
        .push_str(&" ".repeat(MAX_SOURCE_BYTES - req.source.len()));
    let overhead = serde_json::to_vec(&json!({"x":""})).unwrap().len();
    req.state = json!({"x":"x".repeat(RoomComputation::MAX_STATE_BYTES - overhead)});
    compute(&req, Some(&json!(7))).await;
    req.source.push(' ');
    compute(&req, None).await;
    req.source.pop();
    req.state["x"] = json!("x".repeat(RoomComputation::MAX_STATE_BYTES - overhead + 1));
    compute(&req, None).await;
    req.state = json!([]);
    compute(&req, None).await;
    req.state = json!({});
    req.language = "monty".into();
    compute(&req, None).await;
}

#[tokio::test]
async fn pure_one_arg_function_has_no_ambient_or_catchable_authority() {
    compute(
        &request("(fn [s] (demo/local s))", json!({})),
        Some(&json!(7)),
    )
    .await;
    compute(
        &request(
            r#"(fn [s] (def xs (sorted (get s "xs"))) (string/format "%d:%d" (apply min xs) (apply max xs)))"#,
            json!({"xs": [9, 2, 5]}),
        ),
        Some(&json!("2:9")),
    )
    .await;
    for source in [
        "(fn [] 1)",
        "(fn [s t] 1)",
        "(fn [s & rest] 1)",
        "(fn [[s]] 1)",
        "(fn [s] 1) (fn [t] 2)",
        "(do (fn [s] 1))",
        "[fn [s] 1]",
        "(fn [s] (helper s))",
        "(fn [s] inputs)",
        "(fn [s] (results/list))",
        "(fn [s] (doc view/card))",
        "(fn [s] (print 1) 7)",
        "(fn [s] (os/clock))",
        "(fn [s] (file/open \"/dev/null\" :r))",
        "(fn [s] (net/connect \"127.0.0.1\" 80))",
        "(fn [s] (eval '(+ 1 2)))",
        "(fn [s] (defmacro m [] 1) (m))",
        "(fn [s] (slurp \"/dev/null\"))",
        "(fn [s] (spit \"/tmp/cant-compute-test\" \"x\"))",
        "(fn [s] (yield 7))",
        "(fn [s] (room/get \"room/demo\"))",
        "(fn [s] cant/resolve)",
        "(fn [s] (demo/caught \"room/demo\"))",
        "(fn [s] (get s \"absent\"))",
        "(fn [s] (view/card [nil]))",
        "(fn [s] {:key 1})",
    ] {
        compute(&request(source, json!({})), None).await;
    }
    let mut bad = request("(fn [s] 7)", json!({}));
    bad.preludes[0].preview_kinds.clear(); // unchanged source, stale metadata hash
    compute(&bad, None).await;
}

#[tokio::test]
async fn fresh_state_preserves_null_false_and_exact_ids() {
    let source = r#"(fn [s]
        (def local (get s "id"))
        (view/card [local (get s "flag") (get s "null") (get s "text")
                    (nil? (get s "missing")) (= (get s "null") cant/null)
                    (if (get s "null") "truthy" "falsey")]))"#;
    for id in [json!(u64::MAX), json!(i64::MIN)] {
        let text = "λ\0(demo/caught 1)";
        let state = json!({"id":id,"flag":false,"null":null,"text":text});
        let expected = json!({"kind":KIND,"body":[id,false,null,text,true,true,"truthy"]});
        compute(&request(source, state), Some(&expected)).await;
    }
    compute(&request("(fn [s] local)", json!({})), None).await;
    let mut absent = request(source, json!({"id":1,"flag":false,"null":null,"text":"ok"}));
    absent.preludes.clear();
    compute(&absent, None).await;
    compute(
        &request("(fn [s] cant/null)", json!({})),
        Some(&Value::Null),
    )
    .await;
}

fn live(source: &str, id: u64) -> Value {
    let mut run = numbered(execute(source, false), id);
    run["preludes"] = json!([fixture()]);
    run
}

#[test]
fn preview_requires_exact_top_level_membership_and_success() {
    let spoof = r#"{"kind" "demo.card/v1" "retained" false "display" 5 "view" 7}"#;
    let mut meta = live("", 1);
    meta["program"]["repl"] = json!({"op":"describe","name":"view/card"});
    let frames = script(
        &[
            live(spoof, 1),
            meta,
            live("(results/get 1)", 2),
            live(r#"(error (view/card 7))"#, 3),
            live("(view/card 8)", 4),
        ],
        true,
    );
    assert_eq!(frames.len(), 5);
    let envelope = &frames[0]["value"];
    assert_eq!(envelope["kind"], "janet");
    assert_eq!(envelope["retained"], true);
    assert!(envelope.get("display").is_none());
    assert_eq!(
        envelope["view"],
        json!({"kind":KIND,"retained":false,"display":5,"view":7})
    );
    assert_eq!(frames[1]["value"]["mount"], "cards");
    assert!(frames[1]["value"].get("view").is_none());
    assert_eq!(frames[2]["value"]["view"], envelope["view"]);
    assert_eq!(frames[3]["ok"], false);
    assert!(frames[3]["value"].is_null());
    assert_eq!(frames[4]["value"]["view"], json!({"kind":KIND,"body":8}));

    let messages = [
        r#"{"view" (view/card 7)}"#,
        "[(view/card 7)]",
        "(view/card 7) 1",
        r#"{"kind" "demo.card/v10"}"#,
        r#"{"kind" "demo.card"}"#,
        r#"{"kind" "Demo.card/v1"}"#,
        r#"{"kind" "demo.card/v1\x00suffix"}"#,
        r#"{:kind "demo.card/v1"}"#,
    ]
    .iter()
    .enumerate()
    .map(|(i, s)| live(s, i as u64 + 1))
    .collect::<Vec<_>>();
    let replies = script(&messages, true);
    assert_eq!(replies.len(), messages.len());
    for reply in replies {
        assert_eq!(reply["ok"], true);
        assert!(reply["value"].get("view").is_none());
    }
    let unregistered = script(&[numbered(execute(spoof, false), 1)], true);
    assert_eq!(unregistered[0]["ok"], true);
    assert!(unregistered[0]["value"].get("view").is_none());
}

#[test]
fn resumed_view_requires_a_submission_and_preserves_the_whole_reply() {
    let mut run = workflow(r#"(view/card (room/get "room/demo"))"#);
    run["preludes"] = json!([fixture()]);
    let data = json!({"id":u64::MAX,"value":[null,false,i64::MIN]});
    let reply = answer(data.clone());
    let frames = script(&[run.clone(), reply.clone(), numbered(run, 1), reply], true);
    assert_eq!(frames.len(), 4);
    for i in [0, 2] {
        expect_call(&frames[i], "1", ["room", "get"], json!({"key":"room/demo"}));
        assert_eq!(frames[i + 1]["ok"], true);
    }
    assert!(frames[1]["value"].get("view").is_none());
    assert_eq!(frames[3]["value"]["view"], json!({"kind":KIND,"body":data}));
}

#[test]
fn late_invalid_descendant_drops_only_the_view() {
    let source = format!(r#"(view/card ["{}" {{:late 1}}])"#, "x".repeat(40_000));
    let replies = script(
        &[live(&source, 1), live("(length (results/list))", 2)],
        true,
    );
    let value = &replies[0]["value"];
    assert_eq!(replies[0]["ok"], true);
    assert_eq!(value["truncated"], true);
    assert_eq!(value["retained"], true);
    assert!(value.get("view").is_none());
    assert_eq!(replies[1]["value"]["preview"], "1");
}

#[tokio::test]
async fn escaped_limit_counts_the_whole_value_not_the_preview_or_raw_strings() {
    // Reuse a short string so the request fits comfortably. Each LF contributes
    // two JSON bytes. Include every key, delimiter and quote in the padding math.
    let chunk = "\n".repeat(16 * 1024 - 16);
    let mut expected = json!({"kind":KIND,"body":vec![&chunk;16]});
    expected["body"].as_array_mut().unwrap().push(json!(""));
    let base = serde_json::to_vec(&expected).unwrap().len();
    let limit = RoomComputation::MAX_RESULT_BYTES;
    for size in [limit - 1, limit, limit + 1] {
        let pad = "x".repeat(size - base);
        expected["body"][16] = json!(pad);
        assert_eq!(serde_json::to_vec(&expected).unwrap().len(), size);
        let body = format!(r#"(view/card [{}"{pad}"])"#, "x ".repeat(16));
        let source = format!(r#"(fn [s] (def x (get s "text")) {body})"#);
        compute(
            &request(&source, json!({"text":chunk})),
            (size <= limit).then_some(&expected),
        )
        .await;

        let code = format!("(def x {}) {body}", json!(chunk));
        let run = live(&code, 1);
        let frames = script(std::slice::from_ref(&run), true);
        let envelope = &frames[0]["value"];
        assert_eq!(frames[0]["ok"], true);
        assert_eq!(envelope["truncated"], true);
        assert_eq!(envelope["retained"], true);
        assert!(envelope.get("view") == (size <= limit).then_some(&expected));
        if size == limit {
            // A legal view might not fit the entire Complete frame. Keep success.
            let mut large = run;
            large["runId"] = json!("r".repeat(DEFAULT_MAX_PROTOCOL_BYTES - limit));
            let frames = script(&[large], true);
            assert_eq!(frames[0]["ok"], true);
            assert!(frames[0]["value"].get("view").is_none());
        }
    }
}
