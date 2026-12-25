use super::*;

fn open(root: &Path) -> Disk {
    let disk = Disk::open(root);
    capabilities::register_builtin_capabilities(disk.mgr.catalog());
    disk
}

#[tokio::test]
async fn json_and_sqlite_survive_cold_restore() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let source = root.join("items.db");
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute("ATTACH DATABASE ?1 AS fixture", [source.to_str().unwrap()])
        .unwrap();
    db.execute_batch(
        "CREATE TABLE fixture.items(id INTEGER PRIMARY KEY, name TEXT);
         INSERT INTO fixture.items VALUES (1, 'ash'), (7, 'cedar'), (8, 'oak');",
    )
    .unwrap();
    drop(db);

    let mut disk = open(root);
    let seed = disk.run(eval("(def min-id 7) min-id")).await;
    assert_eq!(envelope(&seed)["preview"], "7");
    let backup = disk
        .run(eval(
            r#"(def snapshot (sqlite/backup "items.db" "snapshot.db"))
               (def decoded (json/decode (json/encode {"items" [{"isReady" false "note" cant/null}]})))
               (string? (get snapshot :path))"#,
        ))
        .await;
    assert_eq!(envelope(&backup)["preview"], "true");
    fs::remove_file(source).unwrap();
    let query = disk
        .run(eval(
            r#"(def page (sqlite/query (get snapshot :path)
                 "SELECT name AS item, NULL AS item FROM items WHERE id >= ? ORDER BY id"
                 :params [min-id] :limit 1))
               (get page :truncated)"#,
        ))
        .await;
    assert_eq!(envelope(&query)["preview"], "true");
    disk.close().await;

    // Neither the original database nor its backup is needed to restore the data.
    fs::remove_file(root.join("snapshot.db")).unwrap();
    let mut restored = open(root);
    let check = restored
        .run(eval(
            r#"(def entry (get-in decoded ["items" 0]))
               [(get entry "isReady") (= (get entry "note") cant/null) (nil? (get entry "missing"))
                (string? (get snapshot :path)) (get page :columns)
                (= (get page :rows) [["cedar" cant/null]]) (get page :truncated)]"#,
        ))
        .await;
    assert_eq!(
        envelope(&check)["preview"],
        r#"(false true true true ("item" "item") true true)"#
    );
    restored.close().await;
}

#[tokio::test]
async fn restored_pty_id_cannot_reattach_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut disk = open(dir.path());
    let started = disk
        .run(eval(
            r#"(def tty-id (get (pty/start ["/bin/cat"]) :id)) tty-id"#,
        ))
        .await;
    let id = &envelope(&started)["preview"];
    let sent = disk
        .run(eval(r#"(get (pty/send tty-id "x\n") :bytes)"#))
        .await;
    assert_eq!(envelope(&sent)["preview"], "2");
    let read = disk
        .run(eval(
            r#"(string/find "x" (get (pty/read tty-id :timeout-ms 3000) :output))"#,
        ))
        .await;
    assert_eq!(envelope(&read)["preview"], "0");
    disk.close().await;

    // Allocate again first: even a reused terminal slot must not revive the old ID.
    let mut restored = open(dir.path());
    let fresh = restored
        .run(eval(
            r#"(def fresh-id (get (pty/start ["/bin/cat"]) :id)) tty-id"#,
        ))
        .await;
    assert_eq!(&envelope(&fresh)["preview"], id);
    let stale = restored.run(eval("(pty/read tty-id)")).await;
    assert_eq!(stale.status, "error", "{}", stale.text);
    let closed = restored.run(eval("(pty/close fresh-id)")).await;
    assert_eq!(envelope(&closed)["preview"], "true");
    restored.close().await;
}
