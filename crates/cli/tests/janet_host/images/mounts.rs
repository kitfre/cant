//! Synthetic private preambles. Every negative admission uses Fresh: never
//! submit a native body to a different registry or worker identity.
use super::*;
use cant_protocol::runner::PreludeExport;

fn module(name: &str, export: &str, source: &str, doc: &str) -> MountedPrelude {
    let mut p = MountedPrelude {
        name: name.into(),
        language: JANET.id.into(),
        preview_kinds: vec![],
        source: source.into(),
        exports: vec![PreludeExport {
            name: export.into(),
            signature: format!("({export} x)"),
            doc: Some(doc.into()),
        }],
        sha256: String::new(),
    };
    let bytes =
        serde_json::to_vec(&(&p.language, &p.preview_kinds, &p.source, &p.exports)).unwrap();
    p.sha256 = format!("{:x}", Sha256::digest(bytes));
    p
}

fn rows(doc: &str) -> Vec<MountedPrelude> {
    vec![
        module(
            "cards",
            "demo/card",
            "(defn helper [x] (+ x 1)) (defn demo/card [x] (helper x))",
            doc,
        ),
        module(
            "parts",
            "demo/part",
            "(defn helper [x] (- x 1)) (defn demo/part [x] (if x helper cant/resolve))",
            "Pick a helper.",
        ),
    ]
}

#[test]
fn restart_rebinds_mounted_identities_but_retires_resolved_tools() {
    let mut warm = Parent::open(Boot::Fresh(rows("Make a card.")));
    let setup = numbered(
        workflow(
            r#"
        (def alias demo/card)
        (def saved-helper (demo/part true))
        (def resolve-now (demo/part false))
        (def old (resolve-now "room/get"))
        (old "room/warm")"#,
        ),
        1,
    );
    assert_eq!(
        warm.execute(setup, Some("room/warm"))["value"]["preview"],
        r#""accepted""#
    );
    let mut describe = workflow("");
    describe["program"]["repl"] = json!({"op":"describe","name":"demo/card"});
    let doc = warm.execute(describe.clone(), None)["value"].clone();
    assert_eq!(doc["mount"], "cards");
    assert_eq!(doc["provenance"], "mounted-prelude");
    assert_eq!(doc["signature"], "(demo/card x)");
    assert_eq!(doc["doc"], "Make a card.");
    let identity = workflow(
        "[(= alias demo/card) (= saved-helper (demo/part true))
        (= resolve-now (demo/part false)) (alias 4) (saved-helper 4)]",
    );
    let expected = "(true true true 5 3)";
    assert_eq!(
        warm.execute(numbered(identity.clone(), 2), None)["value"]["preview"],
        expected
    );
    let serial = warm.frontier.serial;
    assert!(serial > 0);

    let mut cold = warm.restart();
    let stale = numbered(workflow(r#"(old "room/stale")"#), 3);
    assert_eq!(
        cold.execute(stale, None)["error"]["name"],
        "CapabilityNotFoundError"
    );
    assert!(cold.frontier.serial > serial);
    assert_eq!(cold.execute(describe, None)["value"], doc);
    assert_eq!(
        cold.execute(numbered(identity, 4), None)["value"]["preview"],
        expected
    );
    let current = numbered(workflow(r#"((resolve-now "room/get") "room/current")"#), 5);
    assert_eq!(
        cold.execute(current, Some("room/current"))["value"]["preview"],
        r#""accepted""#
    );
    // A valid re-hashed documentation change still differs from the saved set.
    cold.rejected_call("r5", 6, &rows("Revised."));
}

#[test]
fn admission_freezes_the_first_execute_even_when_empty() {
    let set = rows("Make a card.");
    Parent::open(Boot::Fresh(vec![])).rejected_call("r1", 1, &set);
    Parent::open(Boot::Fresh(set)).rejected_call("r1", 1, &[]);
}

fn reject_fresh(mounts: MountId, length: usize, payload: Option<&[u8]>) {
    let deadline = Instant::now() + STARTUP;
    let (worker, offer) = Worker::offered(deadline);
    let mut wire = Transfer::new(worker.side(), deadline);
    wire.send(&Admission {
        launch: 1,
        offer,
        start: Start::Fresh,
        mounts,
        mounts_len: length.try_into().unwrap(),
        max_body: None,
    })
    .unwrap();
    // Header-only cases must fail without waiting for input or EOF.
    if let Some(bytes) = payload {
        wire.write_all(bytes).unwrap();
        worker.side().shutdown(Shutdown::Write).unwrap();
    }
    let failed = frame(&mut BufReader::new(Transfer::new(&worker.stdio, deadline)));
    assert_eq!(failed["type"], "fatal");
    assert_eq!(failed["error"]["message"], "Janet image admission failed");
    expect_eof(wire); // no Accepted
}

#[test]
fn admission_requires_exact_length_and_eof() {
    let empty = mount_id(b"[]");
    reject_fresh(empty, MAX_MOUNTS + 1, None);
    reject_fresh(empty, 2, Some(b"["));
    reject_fresh(empty, 2, Some(b"[]!"));
}

#[test]
fn admission_requires_canonical_order_content_and_digest() {
    let mut set = rows("Make a card.");
    let valid = serde_json::to_vec(&set).unwrap();
    reject_fresh(mount_id(b"[]"), valid.len(), Some(&valid));
    let reject = |bytes: &[u8]| reject_fresh(mount_id(bytes), bytes.len(), Some(bytes));
    reject_fresh(mount_id(b"[]"), 3, Some(b"[ ]")); // right digest, wrong encoding
    set.reverse();
    reject(&serde_json::to_vec(&set).unwrap());
    set.reverse();
    set[0].exports[0].doc = None; // stale content hash, matching aggregate digest
    reject(&serde_json::to_vec(&set).unwrap());
    set[0] = module("cards", "demo/card", "(defn demo/card [x]", "Bad syntax.");
    reject(&serde_json::to_vec(&set).unwrap());
}
