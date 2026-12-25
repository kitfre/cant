use super::*;

fn open(root: &Path) -> Disk {
    let disk = Disk::open(root);
    capabilities::register_builtin_capabilities(disk.mgr.catalog());
    disk
}

#[tokio::test]
async fn discovery_tracks_available_tools_before_eval_and_after_restore() {
    async fn search(disk: &mut Disk, query: &str) -> ReplToolResponse {
        let reply = disk
            .run(ReplRequest::Search {
                query: Some(query.into()),
                origin: Some(cant_protocol::runner::ReplOrigin::All),
                offset: None,
                limit: None,
            })
            .await;
        assert!(!reply.is_error, "{}", reply.text);
        assert_eq!(reply.submission_id, None);
        reply
    }

    let dir = tempfile::tempdir().unwrap();
    let describe = |name: &str| ReplRequest::Describe { name: name.into() };
    let cases = [
        ("terminal", "pty/start"),
        ("database", "sqlite/query"),
        ("parse json", "json/decode"),
    ];
    for restored in [false, true] {
        let mut disk = open(dir.path());
        let (info, _) = disk.mgr.tool_info("janet", &[], None).await.unwrap();
        assert!(!info.contains("Here:"), "unexpected unscoped map");
        let page = search(&mut disk, "").await;
        let map = page.text.lines().find(|s| s.starts_with("Here:")).unwrap();
        for prefix in ["pty/", "sqlite/", "json/"] {
            assert!(map.contains(prefix), "{map}");
        }
        for (query, name) in cases {
            assert!(!info.contains(name), "unscoped tool info advertised {name}");
            let page = search(&mut disk, query).await.raw_value.unwrap();
            let exact = disk.run(describe(name)).await.raw_value.unwrap();
            assert_eq!(exact["name"], name);
            assert_eq!(page["items"][0], exact, "{query}");
        }
        if restored {
            assert!(!disk.run(describe("saved-marker")).await.is_error);
        } else {
            // Seed a real checkpoint only after testing discovery on a fresh workspace.
            let seed = disk
                .run(eval(
                    r#"(def saved-marker (get-in (capabilities/search "terminal") [:items 0 :binding]))
                       (= saved-marker "pty/start")"#,
                ))
                .await;
            assert_eq!(envelope(&seed)["preview"], "true");
        }
        disk.close().await;
    }

    let mut restricted = open(dir.path());
    restricted.key.disabled_namespaces = vec!["pty".into()];
    let page = search(&mut restricted, "").await;
    let map = page.text.lines().find(|s| s.starts_with("Here:")).unwrap();
    assert!(map.contains("sqlite/") && map.contains("json/"), "{map}");
    assert!(!page.text.contains("pty/"), "{map}");
    let terminal = search(&mut restricted, "terminal").await;
    assert!(!terminal.text.contains("pty/"), "{}", terminal.text);
    assert!(restricted.run(describe("pty/start")).await.is_error);
    assert!(!restricted.run(describe("saved-marker")).await.is_error);
    restricted.close().await;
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
