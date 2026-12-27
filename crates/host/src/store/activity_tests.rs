use super::*;
use cant_protocol::display::{Kind, Node};

const SESSION: &str = "INSERT INTO sessions(id, driver, cwd, role, status, created_at, updated_at)
    VALUES ('demo', 'pi', '/workspace/demo', 'peer', 'hibernated', 1, 1)";

fn activity(call: &str, output: &str) -> StoreOp {
    StoreOp::InsertActivity {
        session_id: "demo".into(),
        turn_seq: 1,
        call_id: Some(call.into()),
        kind: "repl eval".into(),
        summary: "done".into(),
        code: Some("answer".into()),
        language: Some("python".into()),
        output: Some(output.into()),
        display: Some(
            Display::new(
                output,
                vec![Node {
                    kind: Kind::Text,
                    span: [0, output.len()],
                    count: None,
                    label: None,
                    name: None,
                }],
            )
            .unwrap(),
        ),
        is_error: false,
        timestamp_ms: 2,
    }
}

#[test]
fn v22_upgrade_and_reopen_preserve_activity_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cant.db");
    let cfg = PersistenceConfig {
        data_dir: Some(dir.path().to_owned()),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let open = || {
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(notice.is_none());
        store
    };
    // Exercise the old named columns before and after migration. A v22
    // binary itself cannot reopen a database at the newer schema version.
    let legacy_insert = |db: &Connection, call: &str, version: u32| {
        assert_eq!(
            db.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0))
                .unwrap(),
            version
        );
        db.execute(
            "INSERT INTO session_activities(
                session_id, turn_seq, call_id, kind, summary, code_preview,
                output_preview, output_blob_hash, output_raw_bytes, is_error, timestamp_ms, language
            ) VALUES ('demo',1,?1,'repl eval','done','answer','ok',NULL,2,0,2,'python')",
            [call],
        )
        .unwrap();
    };
    open().shutdown();
    {
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "DROP INDEX idx_channels_ephemeral_updated;
             ALTER TABLE channels DROP COLUMN ephemeral;
             DROP TABLE repl_checkpoints;
             DROP TRIGGER IF EXISTS delete_session_context;
             DROP TABLE session_events;
             CREATE TABLE session_turns (
                session_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                role TEXT NOT NULL,
                text TEXT NOT NULL,
                text_blob_hash TEXT,
                text_raw_bytes INTEGER NOT NULL DEFAULT 0,
                timestamp_ms INTEGER NOT NULL,
                room_reply INTEGER NOT NULL DEFAULT 0,
                direct INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (session_id, seq)
             );
             CREATE TABLE session_activities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                turn_seq INTEGER NOT NULL DEFAULT 0,
                call_id TEXT,
                kind TEXT NOT NULL,
                summary TEXT NOT NULL DEFAULT '',
                code_preview TEXT,
                output_preview TEXT,
                output_blob_hash TEXT,
                output_raw_bytes INTEGER NOT NULL DEFAULT 0,
                is_error INTEGER NOT NULL DEFAULT 0,
                timestamp_ms INTEGER NOT NULL,
                language TEXT
             );
             PRAGMA user_version = 22;",
        )
        .unwrap();
        db.execute_batch(SESSION).unwrap();
        legacy_insert(&db, "old", 22);
    }
    let store = open();
    store.send(activity("new", "café"));
    store.flush();
    store.shutdown();
    {
        let db = Connection::open(&path).unwrap();
        let output: String = db
            .query_row(
                "SELECT body FROM session_events WHERE session_id = ?1 AND event_kind = 'activity' ORDER BY id DESC LIMIT ?2",
                params!["demo", 1],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(output, "café");
        db.execute(
            "INSERT INTO session_events(
                session_id, event_kind, in_context, turn_seq, call_id, activity_kind, summary,
                code_preview, body, body_blob_hash, byte_len, is_error, created_at_ms, language
             ) VALUES ('demo', 'activity', 0, 1, 'named', 'repl eval', 'done', 'answer', 'ok', NULL, 2, 0, 2, 'python')",
            [],
        )
        .unwrap();
    }
    let store = open();
    let rows = store.load_session_activities("demo", 10).unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows[0].display.is_none() && rows[2].display.is_none());
    assert!(rows[1].display.as_ref().unwrap().valid_for("café"));
    assert_eq!(
        store.load_sessions_snapshot().unwrap().sessions[0].activities,
        rows
    );
    store
        .reset_session("demo", SessionStatus::Hibernated, 3)
        .unwrap();
    assert!(store
        .load_session_activities("demo", 10)
        .unwrap()
        .is_empty());
    store.shutdown();
}

#[test]
fn invalid_display_cells_never_hide_or_replace_output() {
    let mut db = open_in_memory().unwrap();
    db.execute_batch(SESSION).unwrap();
    let blobs = BlobStore::new(None, 1024, 4096);
    apply_batch(
        &mut db,
        &blobs,
        &[activity("bad", "café"), activity("good", "café")],
        10,
    )
    .unwrap();
    let json: String = db
        .query_row(
            "SELECT display_json FROM session_events WHERE id = 2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!json.contains("café"));
    for cell in [
        "NULL",
        "x'7b7d'",
        "CAST(x'ff' AS TEXT)",
        "'{'",
        "'{}'",
        "json_set(?1, '$.display.format', 'display/v2')",
        "json_set(?1, '$.display.end', 4, '$.display.nodes[0].span[1]', 4)",
        "?1 || printf('%5000s', '')",
    ] {
        let sql = format!(
            "UPDATE session_events SET display_json = {cell} WHERE id = 1 AND ?1 IS NOT NULL"
        );
        db.execute(&sql, [&json]).unwrap();
        let rows = load_activities(&db, &blobs, "demo", 10).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].output.as_deref(), Some("café"));
        assert!(rows[0].display.is_none(), "{cell}");
        assert!(rows[1].display.is_some());
    }
}

#[test]
fn damaged_carriers_keep_the_activity_but_lose_the_display() {
    let mut db = open_in_memory().unwrap();
    db.execute_batch(SESSION).unwrap();
    let blobs = BlobStore::new(None, 1024, 4096);
    let cases = [
        ("body = 'two'", Some("two")), // same byte length
        ("body = CAST(x'ff' AS TEXT)", None),
        ("body = x'ff'", None),
        ("body_blob_hash = CAST(x'ff' AS TEXT)", Some("one")),
        ("byte_len = 'unknown'", Some("one")),
        ("language = CAST(x'ff' AS TEXT)", Some("one")),
        ("language = 'scheme'", Some("one")),
        ("language = 'unknown'", Some("one")),
        ("is_error = 1", Some("one")),
    ];
    for (i, (change, _)) in cases.iter().enumerate() {
        apply_batch(&mut db, &blobs, &[activity(&i.to_string(), "one")], 10).unwrap();
        let sql = format!("UPDATE session_events SET {change} WHERE id = ?1");
        db.execute(&sql, [i + 1]).unwrap();
    }
    apply_batch(&mut db, &blobs, &[activity("valid", "one")], 10).unwrap();
    let rows = load_activities(&db, &blobs, "demo", 100).unwrap();
    assert_eq!(rows.len(), cases.len() + 1);
    for ((change, expected), row) in cases.iter().zip(&rows) {
        assert_eq!(row.output.as_deref(), *expected, "{change}");
        assert!(row.display.is_none(), "{change}");
    }
    assert!(rows.last().unwrap().display.is_some());
    assert_eq!(
        load_sessions(&db, &blobs).unwrap().sessions[0].activities,
        rows
    );
}

#[test]
fn displays_require_complete_output_even_if_the_preview_has_the_same_length() {
    let mut db = open_in_memory().unwrap();
    db.execute_batch(SESSION).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let blobs = BlobStore::new(Some(dir.path().into()), 1024, 4096);
    let spilled = "a".repeat(2048);
    apply_batch(
        &mut db,
        &blobs,
        &[
            activity("gc", &spilled),
            activity("missing", &spilled),
            activity("clipped", &"b".repeat(5000)),
        ],
        10,
    )
    .unwrap();
    let before = load_activities(&db, &blobs, "demo", 10).unwrap();
    assert!(before[0].display.is_some() && before[1].display.is_some());
    assert!(before[2].display.is_none());
    assert!(before[2].output.as_ref().unwrap().contains("truncated"));
    db.execute(
        "UPDATE session_events SET body_blob_hash = NULL WHERE id = 1",
        [],
    )
    .unwrap();
    let hash = blake3::hash(spilled.as_bytes()).to_hex();
    assert!(blobs.delete_blob(&hash) > 0);
    let after = load_activities(&db, &blobs, "demo", 10).unwrap();
    assert_eq!(after.len(), 3);
    assert_eq!(after[0].output.as_ref(), Some(&spilled));
    assert!(after[1].output.as_ref().unwrap().contains("output pruned"));
    assert!(after.iter().all(|row| row.display.is_none()));
}
