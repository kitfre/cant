use super::*;

fn open(root: &Path) -> Disk {
    let disk = Disk::open(root);
    capabilities::register_builtin_capabilities(disk.mgr.catalog());
    disk
}

async fn search(disk: &mut Disk, query: &str, offset: usize) -> ReplToolResponse {
    let reply = disk
        .run(ReplRequest::Search {
            query: Some(query.into()),
            origin: Some(cant_protocol::runner::ReplOrigin::All),
            offset: Some(offset),
            limit: Some(1),
        })
        .await;
    assert!(!reply.is_error, "{}", reply.text);
    assert_eq!(reply.submission_id, None);
    reply
}

#[tokio::test]
async fn discovery_tracks_available_tools_before_eval_and_after_restore() {
    let dir = tempfile::tempdir().unwrap();
    let describe = |name: &str| ReplRequest::Describe { name: name.into() };
    let cases = [
        ("read files", 0, "files/read"),
        ("parse json", 0, "json/decode"),
        ("encode JSON", 0, "json/encode"),
        ("database", 0, "sqlite/query"),
        ("back up database", 0, "sqlite/backup"),
        ("terminal", 0, "pty/start"),
        ("unix socket", 0, "unix/request"),
        ("run commands", 0, "system/run"),
        ("background jobs", 0, "jobs/start"),
        ("save a helper", 0, "modules/save"),
        ("pty", 0, "pty/start"),
        ("decode json", 0, "json/decode"),
        ("interactive terminal", 0, "pty/start"),
        ("read a file", 0, "files/read"),
        ("sqlite backup", 0, "sqlite/backup"),
        ("resize terminal", 0, "pty/resize"),
        // Equally ranked binding prefixes stay in lexical order across pages.
        ("pty/re", 0, "pty/read"),
        ("pty/re", 1, "pty/read-until"),
        ("pty/re", 2, "pty/resize"),
    ];
    for restored in [false, true] {
        let mut disk = open(dir.path());
        let (info, _) = disk.mgr.tool_info("janet", &[], None).await.unwrap();
        assert!(!info.contains("Here:"), "unexpected unscoped map");
        let page = search(&mut disk, "", 0).await;
        let map = page.text.lines().find(|s| s.starts_with("Here:")).unwrap();
        for prefix in ["pty/", "sqlite/", "json/", "unix/", "modules/"] {
            assert!(
                !info.contains(prefix),
                "unscoped tool info advertised {prefix}"
            );
            assert!(map.contains(prefix), "{map}");
        }
        for (query, offset, name) in cases {
            let page = search(&mut disk, query, offset).await.raw_value.unwrap();
            let exact = disk.run(describe(name)).await.raw_value.unwrap();
            assert_eq!(exact["name"], name);
            assert_eq!(page["items"], json!([exact]), "{query} offset {offset}");
            if query == "pty/re" && offset < 2 {
                assert_eq!(page["nextOffset"], offset + 1);
            }
        }
        if restored {
            assert!(!disk.run(describe("saved-marker")).await.is_error);
        } else {
            // Seed a real checkpoint only after testing discovery on a fresh workspace.
            let rows = cases
                .map(|(query, offset, name)| format!("[{query:?} {offset} {name:?}]"))
                .join(" ");
            let seed = disk
                .run(eval(&format!(
                    r#"(each [query offset expected] [{rows}]
                         (def page (capabilities/search query :offset offset :limit 1))
                         (def actual (get-in page [:items 0 :binding]))
                         (unless (and (= 1 (length (get page :items))) (= actual expected))
                           (error (string query " offset " offset ": expected " expected ", got " actual))))
                       (def saved-marker (get-in (capabilities/search "terminal") [:items 0 :binding]))
                       (= saved-marker "pty/start")"#,
                )))
                .await;
            assert_eq!(envelope(&seed)["preview"], "true");
        }
        disk.close().await;
    }

    let mut restricted = open(dir.path());
    restricted.key.disabled_namespaces =
        vec!["pty".into(), "http.request".into(), "modules".into()];
    let page = search(&mut restricted, "", 0).await;
    let map = page.text.lines().find(|s| s.starts_with("Here:")).unwrap();
    assert!(map.contains("sqlite/") && map.contains("json/"), "{map}");
    assert!(!page.text.contains("pty/"), "{map}");
    assert!(!map.contains("unix/"), "{map}");
    assert!(!map.contains("modules/"), "{map}");
    assert!(restricted.run(describe("unix/request")).await.is_error);
    for query in ["terminal", "pty", "resize terminal"] {
        let reply = search(&mut restricted, query, 0).await;
        assert!(!reply.text.contains("pty/"), "{}", reply.text);
    }
    let hidden = restricted
        .run(eval(
            r#"(get (capabilities/search "pty" :namespace "pty/" :limit 1) :total)"#,
        ))
        .await;
    assert_eq!(envelope(&hidden)["preview"], "0");
    assert!(restricted.run(describe("pty/start")).await.is_error);
    assert!(!restricted.run(describe("saved-marker")).await.is_error);
    restricted.close().await;
}

#[tokio::test]
async fn exact_user_shadow_does_not_inherit_terminal_intent() {
    let dir = tempfile::tempdir().unwrap();
    let mut disk = open(dir.path());
    let seed = disk.run(eval("(def pty/start 7)")).await;
    assert!(!seed.is_error, "{}", seed.text);
    let exact = search(&mut disk, "pty/start", 0).await.raw_value.unwrap();
    let first = &exact["items"][0];
    assert_eq!(first["name"], "pty/start");
    assert_eq!(first["origin"], "user");
    assert_eq!(first["shadowsBuiltin"], true);
    assert!(first.get("apiPath").is_none());
    for query in ["terminal", "interactive terminal", "pty"] {
        let page = search(&mut disk, query, 0).await.raw_value.unwrap();
        assert_ne!(page["items"][0]["name"], "pty/start", "{query}");
    }
    disk.close().await;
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
async fn pty_read_until_stops_at_first_marker_across_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let mut disk = open(dir.path());
    // A marker longer than a PTY chunk, with two overlapping matches.
    // The first consumes all but one zero; no timing between writes required.
    let read = disk
        .run(eval(
            r#"(def tty-id (get (pty/start ["/bin/sh" "-c" "printf 'pre%016385d' 0"]) :id))
               (def marker (string/repeat "0" 16384))
               (def hit (pty/read-until tty-id marker :max-bytes 65536 :timeout-ms 5000))
               (def tail (pty/read tty-id :timeout-ms 5000))
               (pty/close tty-id)
               [(get hit :reason) (= (get hit :output) (string "pre" marker)) (get tail :output)]"#,
        ))
        .await;
    assert_eq!(envelope(&read)["preview"], r#"("matched" true "0")"#);
    disk.close().await;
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
    for code in ["(pty/read tty-id)", r#"(pty/read-until tty-id "x")"#] {
        let stale = restored.run(eval(code)).await;
        assert_eq!(stale.status, "error", "{}", stale.text);
        assert!(
            stale.text.contains("Unknown or expired terminal"),
            "{}",
            stale.text
        );
    }
    let closed = restored.run(eval("(pty/close fresh-id)")).await;
    assert_eq!(envelope(&closed)["preview"], "true");
    restored.close().await;
}
