//! Real worker; only scripted projections and synthetic ToolResults cross stdio.
use super::*;
use cant_protocol::runner::{MountedPrelude, PreludeCheck, PreludeExport};

fn hashed(mut p: MountedPrelude) -> MountedPrelude {
    let bytes =
        serde_json::to_vec(&(&p.language, &p.preview_kinds, &p.source, &p.exports)).unwrap();
    p.sha256 = format!("{:x}", Sha256::digest(bytes));
    p
}

fn module(name: &str, export: &str, source: &str) -> MountedPrelude {
    hashed(MountedPrelude {
        name: name.into(),
        language: "janet".into(),
        preview_kinds: vec![],
        source: source.into(),
        exports: vec![PreludeExport {
            name: export.into(),
            signature: format!("({export} token)"),
            doc: None,
        }],
        sha256: String::new(),
    })
}

fn card(doc: &str) -> MountedPrelude {
    let mut p = module(
        "cards",
        "demo/card",
        "(defn helper [n] (+ n 1)) (defn demo/card [x] (helper x))",
    );
    p.exports[0].doc = Some(doc.into());
    hashed(p)
}

fn other() -> MountedPrelude {
    module(
        "other",
        "demo/other",
        "(defn helper [n] (- n 1)) (defn demo/other [x] (helper x))",
    )
}

fn mounted(mut run: Value, set: &[MountedPrelude]) -> Value {
    run["preludes"] = json!(set);
    run
}

fn meta(op: Value) -> Value {
    let mut run = execute("", false);
    run["program"]["repl"] = op;
    run
}

async fn check(input: &[u8], args: &[&str], success: bool) {
    use std::io::Seek;
    let dir = tempfile::tempdir().unwrap();
    let mut stdin = tempfile::tempfile_in(dir.path()).unwrap();
    stdin.write_all(input).unwrap();
    stdin.rewind().unwrap();
    let output = timeout(
        Duration::from_secs(10),
        tokio::process::Command::new(WORKER)
            .arg(MountedPrelude::CHECK_FLAG)
            .args(args)
            .env_clear()
            .current_dir(dir.path())
            .stdin(stdin)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(output.status.success(), success, "{output:?}");
    if success {
        assert!(serde_json::from_slice::<bool>(&output.stdout).unwrap());
    } else {
        assert!(
            output.status.code().is_some() && output.stdout.is_empty(),
            "{output:?}"
        );
    }
}

#[tokio::test]
async fn standalone_check_is_one_shot_and_validates_siblings() {
    let mut request = PreludeCheck {
        candidate: other(),
        siblings: vec![card("Build a card.")],
        reserved: vec!["room/set".into(), "room/put".into()],
    };
    let valid = serde_json::to_vec(&request).unwrap();
    check(&valid, &[], true).await;
    let mut padded = valid.clone();
    padded.resize(DEFAULT_MAX_PROTOCOL_BYTES, b' ');
    check(&padded, &[], true).await;
    padded.push(b' ');
    check(&padded, &[], false).await;
    check(&valid, &[MountedPrelude::CHECK_FLAG], false).await;
    check(b"{", &[], false).await;
    check(&[valid.as_slice(), b" true"].concat(), &[], false).await;
    request.candidate.sha256 = "0".repeat(64);
    check(&serde_json::to_vec(&request).unwrap(), &[], false).await;
    for name in ["demo/card", "room/put", "room/set"] {
        request.candidate = module("extra", name, &format!("(defn {name} [x] x)"));
        check(&serde_json::to_vec(&request).unwrap(), &[], false).await;
    }
    request.candidate = module("extra", "demo/ref", "(defn demo/ref [x] (demo/card x))");
    check(&serde_json::to_vec(&request).unwrap(), &[], false).await;
    request.candidate = module("extra", "demo/ref", "(defn demo/ref [x] (cant/resolve x))");
    check(&serde_json::to_vec(&request).unwrap(), &[], true).await;
    request.siblings[0].exports[0].doc = None; // stale hash, unchanged code
    check(&serde_json::to_vec(&request).unwrap(), &[], false).await;
}

fn rejected(messages: &[Value]) {
    let frames = script(messages, false);
    assert_eq!(frames.len(), messages.len(), "{frames:?}");
    let (last, prior) = frames.split_last().unwrap();
    assert!(
        prior
            .iter()
            .all(|f| f["type"] == "complete" && f["ok"] == true),
        "{frames:?}"
    );
    assert_eq!(last["type"], "fatal", "{frames:?}");
}

#[test]
fn invalid_sets_and_late_projection_collisions_fail_before_dispatch() {
    let p = card("Build a card.");
    let mut duplicate = other();
    duplicate.name.clone_from(&p.name);
    let mut corrupt = p.clone();
    corrupt.exports[0].signature.push('!');
    let mut foreign = p.clone();
    foreign.language = "other".into();
    let call = workflow(r#"(room/get "room/demo")"#);
    for set in [
        vec![hashed(foreign)],
        vec![corrupt],
        vec![module("broken", "demo/oops", "(defn demo/oops [x]")],
        vec![other(), p.clone()],
        vec![p.clone(), duplicate],
        vec![p, module("extra", "demo/card", "(defn demo/card [x] x)")],
    ] {
        rejected(&[mounted(call.clone(), &set)]);
    }
    for name in ["room/put", "room/set"] {
        let set = [module("demo", name, &format!("(defn {name} [x] x)"))];
        rejected(&[
            mounted(execute("1", false), &set),
            mounted(call.clone(), &set),
        ]);
    }
}

#[test]
fn first_metadata_freezes_even_empty_sets_and_documentation() {
    let inspect = meta(json!({"op":"inspect"}));
    let set = [card("Original."), other()];
    let call = workflow(r#"(room/get "room/demo")"#);
    rejected(&[inspect.clone(), mounted(call.clone(), &set)]);
    for changed in [
        vec![],
        vec![card("Revised."), other()],
        vec![other(), card("Original.")],
    ] {
        rejected(&[
            mounted(inspect.clone(), &set),
            mounted(call.clone(), &changed),
        ]);
    }
}

#[test]
fn discovery_and_native_docs_follow_the_visible_owner() {
    let set = [card("Build a card."), other()];
    let run = |s| mounted(execute(s, false), &set);
    let describe = mounted(meta(json!({"op":"describe","name":"demo/card"})), &set);
    let search = mounted(meta(json!({"op":"search","query":"BUILD A CARD"})), &set);
    let frames = script(
        &[
            describe.clone(),
            search.clone(),
            run("(doc demo/card)"),
            run(
                r#"(def alias demo/card) (def demo/card "Local value." 7) [(alias 4) (demo/other 4)]"#,
            ),
            describe,
            search,
            run("(doc demo/card)"),
            mounted(meta(json!({"op":"inspect","name":"demo/other"})), &set),
        ],
        true,
    );
    assert_eq!(frames.len(), 10, "{frames:?}");
    let row = &frames[0]["value"];
    assert_eq!(row["name"], "demo/card");
    assert_eq!(row["origin"], "builtin");
    assert_eq!(row["provenance"], "mounted-prelude");
    assert_eq!(row["mount"], "cards");
    assert_eq!(row["signature"], "(demo/card token)");
    assert_eq!(row["doc"], "Build a card.");
    assert!(row.get("apiPath").is_none());
    assert_eq!(frames[1]["value"]["items"], json!([row]));
    let native = clean(frames[2]["values"][0].as_str().unwrap());
    assert!(native.contains("(demo/card token)") && native.contains("Build a card."));
    assert_eq!(frames[4]["value"]["preview"], "(5 3)");
    let user = &frames[5]["value"];
    assert_eq!(user["origin"], "user");
    assert_eq!(user["shadowsBuiltin"], true);
    assert_eq!(user["doc"], "Local value.");
    for field in ["mount", "provenance", "signature", "apiPath"] {
        assert!(user.get(field).is_none());
    }
    assert_eq!(frames[6]["value"]["items"], json!([]));
    let shadow = clean(frames[7]["values"][0].as_str().unwrap());
    assert!(shadow.contains("Local value.") && !shadow.contains("Build a card."));
    let sibling = &frames[9]["value"];
    assert_eq!(sibling["mount"], "other");
    assert_eq!(sibling["signature"], "(demo/other token)");
    assert!(sibling.get("doc").is_none());
}

#[test]
fn search_matches_signature_and_unclipped_doc() {
    let set = [card(&format!("{} rare-tail", "x".repeat(3000)))];
    for query in ["demo/card token", "rare-tail"] {
        let search = meta(json!({"op":"search","query":query}));
        let frames = script(&[mounted(search, &set)], true);
        let page = &frames[0]["value"];
        assert_eq!(page["total"], 1, "{frames:?}");
        assert_eq!(page["items"][0]["mount"], "cards");
        assert_eq!(page["items"][0]["docTruncated"], true);
    }
}

#[test]
fn resolver_uses_current_authority_but_saved_wrapper_stays_retired() {
    let set = [
        module(
            "access",
            "demo/resolve",
            "(defn demo/resolve [path] (cant/resolve path))",
        ),
        module(
            "lookup",
            "demo/try",
            r#"(defn demo/try [key] (cant/attempt (fn [] ((cant/resolve "room/get") key))))"#,
        ),
    ];
    let run = |s| mounted(workflow(s), &set);
    let frames = script(
        &[
            run(
                r#"(def old (demo/resolve "room/get")) (def room/get (fn [x] :shadow))
            (first (protect (demo/resolve "room/set")))"#,
            ),
            mounted(execute(r#"(first (demo/try "room/demo"))"#, false), &set),
            run(r#"(old "room/demo")"#),
            run(r#"(demo/try "room/demo")"#),
            answer(json!(17)),
            run(r#"(def [ok err] (demo/try "room/demo")) [ok (get err :name)]"#),
            json!({"type":"tool_result","runId":"demo","callId":"1","ok":false,"error":{"name":"RoomEnvError","message":"missing"}}),
            run("42"),
        ],
        true,
    );
    assert_eq!(frames.len(), 8, "{frames:?}");
    assert_eq!(frames[0]["value"]["preview"], "false"); // no raw alias
    assert_eq!(frames[1]["value"]["preview"], "false"); // no user binding
    assert_eq!(frames[2]["error"]["name"], "CapabilityNotFoundError");
    for i in [3, 5] {
        expect_call(&frames[i], "1", ["room", "get"], json!({"key":"room/demo"}));
    }
    assert_eq!(frames[4]["value"]["preview"], "(true 17)");
    assert_eq!(frames[6]["value"]["preview"], r#"(false "RoomEnvError")"#);
    assert_eq!(frames[7]["value"]["preview"], "42");
}
