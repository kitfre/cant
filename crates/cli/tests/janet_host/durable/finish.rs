//! A failed save must not replace a completed, possibly effectful, evaluation.
use super::*;

#[tokio::test]
async fn successful_completion_survives_failed_save() {
    timeout(Duration::from_secs(90), failed_save(Completion::Value))
        .await
        .unwrap();
}

#[tokio::test]
async fn guest_error_survives_failed_save() {
    timeout(Duration::from_secs(90), failed_save(Completion::GuestError))
        .await
        .unwrap();
}

enum Completion {
    Value,
    GuestError,
}

async fn failed_save(completion: Completion) {
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut disk = Disk::open(&root);
    let seed = disk.run(eval("(def before 41) before")).await;
    assert_eq!(envelope(&seed)["preview"], "41");
    assert!(!seed.text.contains("Warning:"));
    disk.mgr.store().flush();

    // Disk verified this private store. Install a persistent (not connection-local)
    // trigger there so the writer can commit the dispatch fence but not the image.
    let path = root.join("state/cant.db");
    assert!(path.symlink_metadata().unwrap().is_file());
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute("ATTACH DATABASE ?1 AS fixture", [path.to_str().unwrap()])
        .unwrap();
    let phase = || {
        db.query_row("SELECT phase FROM fixture.janet_checkpoints", [], |row| {
            row.get::<_, String>(0)
        })
        .unwrap()
    };
    assert_eq!(phase(), "clean");
    db.execute_batch(
        "CREATE TRIGGER fixture.reject_finish BEFORE UPDATE OF phase ON janet_checkpoints
        WHEN OLD.phase='flight' AND NEW.phase='clean'
        BEGIN SELECT RAISE(ABORT, 'synthetic save failure'); END;",
    )
    .unwrap();

    let tail = match completion {
        Completion::Value => "(+ before 1)",
        Completion::GuestError => r#"(error "demo-halt")"#,
    };
    let code = format!(r#"(tools/demo/read {{"once" 1}}) {tail}"#);
    let reply = disk.run(eval(&code)).await;
    assert_eq!(disk.calls, [json!({"once": 1})]);
    assert_eq!(reply.workspace_id, seed.workspace_id);
    assert_eq!(reply.generation, seed.generation);
    assert_eq!(reply.submission_id, Some(2));
    let (_, after_header) = reply.text.split_once("\n\n").unwrap();
    let (warning, body) = after_header.split_once("\n\n").unwrap();
    assert!(
        warning.starts_with("Warning: Janet workspace unavailable."),
        "{}",
        reply.text
    );
    assert!(warning.contains("Reset explicitly"));
    assert!(!reply.text.contains("Workspace retained"));
    match completion {
        Completion::Value => {
            assert_eq!(reply.status, "ok");
            assert_eq!(envelope(&reply)["preview"], "42");
            assert!(body.contains("⇒ 42"));
        }
        Completion::GuestError => {
            assert_eq!(reply.status, "error");
            assert!(reply.is_error && reply.raw_value.is_none() && body.contains("demo-halt"));
        }
    }
    assert_eq!(phase(), "flight");
    db.execute_batch("DROP TRIGGER fixture.reject_finish")
        .unwrap();
    drop(db);

    // Remove the fault first: neither the warm manager nor a fresh one may
    // revive the seed, silently start over, or dispatch a second call.
    assert!(!disk.mgr.list_workspaces().await[0].active);
    assert_lost(&mut disk).await;
    assert_eq!(disk.calls, [json!({"once": 1})]);
    disk.close().await;
    let mut reopened = Disk::open(&root);
    let lost = assert_lost(&mut reopened).await;
    assert!(lost
        .text
        .contains("Previous Janet execution did not commit a checkpoint"));
    assert!(reopened.calls.is_empty());
    reopened.close().await;
    temp.close().unwrap();
}

async fn assert_lost(disk: &mut Disk) -> ReplToolResponse {
    let probe = disk.run(eval("before")).await;
    let retry = disk.run(eval("(tools/demo/read {})")).await;
    for reply in [&probe, &retry] {
        assert_eq!(reply.status, "lost", "{}", reply.text);
        assert!(reply.is_error && reply.submission_id.is_none() && reply.raw_value.is_none());
        assert!(reply.text.contains("Reset explicitly"));
    }
    probe
}
