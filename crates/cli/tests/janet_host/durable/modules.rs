//! Real workspace discovery, import and checkpoint boundaries. Only temporary files.
use super::*;

const PARCEL: &str = r#"(defn label "Add a parcel label." [id] (string "box-" id))
(defn contents "Read parcel contents." [path] (get (files/read path) :text))"#;

fn fixture() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let modules = dir.path().join(".agents/modules/janet");
    fs::create_dir_all(&modules).unwrap();
    fs::write(dir.path().join("index.txt"), FILE).unwrap();
    fs::write(modules.join("parcel.janet"), PARCEL).unwrap();
    (dir, modules)
}

fn open(root: &Path, reads: &Arc<AtomicUsize>) -> Disk {
    let disk = Disk::open(root);
    let catalog = disk.mgr.catalog();
    capabilities::files::register(catalog);
    catalog.register(Arc::new(Counted {
        inner: reader(),
        count: reads.clone(),
        capture: Mutex::new(None),
    }));
    disk
}

fn describe(name: &str) -> ReplRequest {
    ReplRequest::Describe { name: name.into() }
}

fn search(query: &str) -> ReplRequest {
    ReplRequest::Search {
        query: Some(query.into()),
        origin: None,
        offset: None,
        limit: None,
    }
}

async fn denied(disk: &mut Disk, code: &str) {
    let reply = disk.run(eval(code)).await;
    assert!(
        reply.is_error && reply.status == "error",
        "{code}: {}",
        reply.text
    );
}

#[tokio::test]
async fn repo_discovery_is_not_import_or_execution() {
    let (dir, modules) = fixture();
    fs::write(
        modules.join("broken.janet"),
        r#"(defn leak "Should never appear." [] 1) (files/read "index.txt")"#,
    )
    .unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let mut disk = open(dir.path(), &reads);
    let first = disk.run(eval("42")).await;
    assert_eq!(envelope(&first)["preview"], "42");
    assert!(
        first.text.contains("Project: parcel") && !first.text.contains("broken"),
        "{}",
        first.text
    );
    assert!(!first.text.contains("Read parcel contents"));
    let map = disk.run(search("")).await;
    assert!(map.text.contains("Project: parcel"), "{}", map.text);
    let detail = disk.run(describe("parcel/contents")).await;
    assert!(
        !detail.is_error && detail.submission_id.is_none(),
        "{}",
        detail.text
    );
    let row = detail.raw_value.unwrap();
    assert_eq!(row["origin"], "repo");
    assert_eq!(row["provenance"], "module");
    assert_eq!(row["path"], ".agents/modules/janet/parcel.janet");
    assert_eq!(row["signature"], "(parcel/contents path)");
    assert_eq!(row["import"], "(import cant/parcel)");
    assert_eq!(row["sha256"], format!("{:x}", Sha256::digest(PARCEL)));
    assert_eq!(row["loaded"], false);
    let hits = disk.run(search("Read parcel contents")).await;
    assert_eq!(hits.raw_value.unwrap()["items"], json!([row]));
    assert!(disk.run(describe("broken/leak")).await.is_error);
    denied(&mut disk, "(import cant/broken)").await;
    denied(&mut disk, "(broken/leak)").await;
    denied(&mut disk, "(parcel/label 7)").await;
    let loaded = disk
        .run(eval("(import cant/parcel) (parcel/label 7)"))
        .await;
    assert_eq!(envelope(&loaded)["preview"], r#""box-7""#);
    assert!(!loaded.text.contains("Project:"));
    assert_eq!(
        disk.run(describe("parcel/contents"))
            .await
            .raw_value
            .unwrap()["loaded"],
        true
    );
    envelope(&disk.run(eval("(import cant/parcel)")).await);
    fs::write(
        modules.join("parcel.janet"),
        PARCEL.replace("box-", "changed-"),
    )
    .unwrap();
    denied(&mut disk, "(import cant/parcel)").await;
    assert_eq!(
        envelope(&disk.run(eval("(parcel/label 7)")).await)["preview"],
        r#""box-7""#
    );
    assert_eq!(reads.load(SeqCst), 0);
    let call = disk.run(eval(r#"(parcel/contents "index.txt")"#)).await;
    assert_eq!(envelope(&call)["preview"], format!("{FILE:?}"));
    assert_eq!(reads.load(SeqCst), 1);
    disk.close().await;
}

#[tokio::test]
async fn restored_exports_need_no_source_but_use_current_permissions() {
    let (dir, modules) = fixture();
    let path = modules.join("parcel.janet");
    let reads = Arc::new(AtomicUsize::new(0));
    let mut disk = open(dir.path(), &reads);
    let setup = disk
        .run(eval(
            r#"(import cant/parcel) (def saved parcel/contents) (saved "index.txt")"#,
        ))
        .await;
    assert_eq!(envelope(&setup)["preview"], format!("{FILE:?}"));
    assert_eq!(reads.load(SeqCst), 1);
    disk.close().await;
    fs::remove_file(path).unwrap();
    fs::write(
        modules.join("other.janet"),
        r#"(defn label "Name another box." [] 5)"#,
    )
    .unwrap();

    // With either discovery gate closed, no new project source may be loaded.
    for disabled in ["files.list", "files.read"] {
        let mut disk = open(dir.path(), &reads);
        disk.key.disabled_namespaces = vec![disabled.into()];
        let restored = disk.run(eval("(parcel/label 9)")).await;
        assert_eq!(envelope(&restored)["preview"], r#""box-9""#);
        assert_ne!(restored.workspace_id, setup.workspace_id);
        let loaded = disk.run(describe("parcel/label")).await.raw_value.unwrap();
        assert_eq!(loaded["loaded"], true);
        assert_eq!(loaded["sha256"], format!("{:x}", Sha256::digest(PARCEL)));
        assert!(disk.run(describe("other/label")).await.is_error);
        denied(&mut disk, "(import cant/other)").await;
        if disabled == "files.list" {
            assert_eq!(reads.load(SeqCst), 1);
            let call = disk.run(eval(r#"(saved "index.txt")"#)).await;
            assert_eq!(envelope(&call)["preview"], format!("{FILE:?}"));
        } else {
            denied(&mut disk, r#"(saved "index.txt")"#).await;
            denied(&mut disk, r#"(parcel/contents "index.txt")"#).await;
        }
        assert_eq!(reads.load(SeqCst), 2);
        disk.close().await;
    }
}

#[tokio::test]
async fn import_never_replaces_an_incumbent_or_leaks_a_partial_export() {
    let (dir, modules) = fixture();
    fs::write(
        modules.join("files.janet"),
        r#"(defn custom "Not a builtin." [] 1)"#,
    )
    .unwrap();
    let mut disk = open(dir.path(), &Arc::new(AtomicUsize::new(0)));
    let incumbent = disk
        .run(eval("(def parcel/contents 71) parcel/contents"))
        .await;
    assert_eq!(envelope(&incumbent)["preview"], "71");
    denied(&mut disk, "(import cant/parcel)").await;
    denied(&mut disk, "(parcel/label 3)").await;
    assert_eq!(
        envelope(&disk.run(eval("parcel/contents")).await)["preview"],
        "71"
    );
    denied(&mut disk, "(import cant/files)").await;
    denied(&mut disk, "(files/custom)").await;
    assert_eq!(
        disk.run(describe("files/read")).await.raw_value.unwrap()["origin"],
        "builtin"
    );
    disk.close().await;
}

fn session(root: &Path, sid: &str) -> Disk {
    let disk = Disk::with_spec_for(root, spec(), sid, JanetLanguage::new(WORKER.into()));
    capabilities::register_builtin_capabilities(disk.mgr.catalog());
    disk
}

const FIRST: &str = r#"(defn mark "Stamp a box." [] 1)"#;
const SECOND: &str = r#"(defn mark "Stamp a box." [] 2)
(defn count-boxes "Count boxes." [] 20)
"#;

async fn save(disk: &mut Disk, source: &str, based_on: u64) -> u64 {
    let receipt = disk
        .run(ReplRequest::Eval {
            code: format!(
                r#"(let [saved (modules/save "stamp" (get inputs "source") {based_on})]
                    (if (= (get saved :path) (get (modules/read "stamp") :path))
                        (get saved :revision)))"#
            ),
            inputs: [("source".into(), source.into())].into(),
            tool_summary: None,
        })
        .await;
    let revision = envelope(&receipt)["preview"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=9_007_199_254_740_991).contains(&revision));
    revision
}

async fn preview(disk: &mut Disk, code: &str) -> String {
    envelope(&disk.run(eval(code)).await)["preview"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn reload_publishes_only_a_complete_revision_even_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut disk = session(dir.path(), SID);
    let directory: std::path::PathBuf =
        serde_json::from_str(&preview(&mut disk, "(modules/directory)").await).unwrap();
    let root = dir.path().canonicalize().unwrap();
    assert!(directory.is_absolute() && directory.is_dir());
    assert_eq!(directory.parent().unwrap(), root.join("state/modules"));
    let draft = directory.join("stamp.janet");
    let first = save(&mut disk, FIRST, 0).await;
    assert_eq!(fs::read_to_string(&draft).unwrap(), FIRST);
    for code in [
        r#"(get (modules/read "stamp") :path)"#,
        "(get-in (modules/list) [0 :path])",
    ] {
        assert_eq!(preview(&mut disk, code).await, format!("{draft:?}"));
    }
    let row = disk.run(describe("stamp/mark")).await.raw_value.unwrap();
    assert_eq!(row["origin"], "workspace");
    assert_eq!(row["loaded"], false);
    assert_eq!(
        preview(&mut disk, "(import cant/stamp) (stamp/mark)").await,
        "1"
    );
    disk.close().await;

    // The checkpoint retains the loaded definitions, not the editable draft.
    fs::write(&draft, SECOND).unwrap();
    let mut disk = session(dir.path(), SID);
    let stale = disk.run(describe("stamp/mark")).await.raw_value.unwrap();
    assert_eq!(stale["stale"], true);
    assert_eq!(stale["sha256"], row["sha256"]);
    assert_eq!(
        stale["availableSha256"],
        format!("{:x}", Sha256::digest(SECOND))
    );
    assert_eq!(preview(&mut disk, "(stamp/mark)").await, "1");
    denied(&mut disk, "(stamp/count-boxes)").await;
    for code in [
        format!(r#"(modules/save "stamp" {FIRST:?} 0)"#),
        format!(r#"(modules/save "stamp" {FIRST:?} {first})"#),
        format!(r#"(modules/discard "stamp" {first})"#),
        format!(r#"(modules/promote "stamp" {first})"#),
    ] {
        denied(&mut disk, &code).await;
        assert_eq!(fs::read_to_string(&draft).unwrap(), SECOND);
        assert!(!root.join(".agents/modules/janet/stamp.janet").exists());
    }
    assert_eq!(
        preview(&mut disk, r#"(get (modules/read "stamp") :source)"#).await,
        format!("{SECOND:?}")
    );
    let second = preview(&mut disk, r#"(get (modules/read "stamp") :revision)"#)
        .await
        .parse()
        .unwrap();
    assert_ne!(second, first);
    const BOTH: &str = "[(stamp/mark) (stamp/count-boxes)]";
    assert_eq!(
        preview(&mut disk, &format!("(reload cant/stamp) {BOTH}")).await,
        "(2 20)"
    );

    // Reader-valid declarations, but the second cannot compile. The draft
    // survives for editing, while neither function in the VM is replaced.
    let broken = r#"(defn mark "Stamp a box." [] 3)
(defn count-boxes "Count boxes." [] missing-box)"#;
    let third = save(&mut disk, broken, second).await;
    denied(&mut disk, "(reload cant/stamp)").await;
    assert_eq!(preview(&mut disk, BOTH).await, "(2 20)");
    disk.close().await;
    let mut disk = session(dir.path(), SID);
    assert_eq!(preview(&mut disk, BOTH).await, "(2 20)");
    assert_eq!(
        preview(&mut disk, r#"(get (modules/read "stamp") :revision)"#).await,
        third.to_string()
    );
    denied(&mut disk, "(reload cant/stamp)").await;
    assert_eq!(preview(&mut disk, BOTH).await, "(2 20)");
    fs::remove_file(draft).unwrap();
    denied(&mut disk, r#"(modules/read "stamp")"#).await;
    assert_eq!(preview(&mut disk, "(length (modules/list))").await, "0");
    disk.close().await;
}

#[tokio::test]
async fn only_explicit_promotion_shares_a_draft_with_another_session() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(".agents/modules/janet/stamp.janet");
    let mut owner = session(dir.path(), SID);
    let first = save(&mut owner, FIRST, 0).await;
    let second = save(&mut owner, SECOND, first).await;
    let promote = |rev: u64| format!(r#"(modules/promote "stamp" {rev})"#);
    denied(&mut owner, &promote(first)).await;
    assert!(!path.exists());
    owner.close().await;

    let mut other = session(dir.path(), "second-session");
    assert_eq!(preview(&mut other, "(length (modules/list))").await, "0");
    assert!(other.run(describe("stamp/mark")).await.is_error);
    denied(&mut other, "(import cant/stamp)").await;
    other.close().await;

    // A divergent checkout file makes the name ambiguous, not a precedence rule.
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, FIRST).unwrap();
    let mut owner = session(dir.path(), SID);
    assert!(owner.run(describe("stamp/mark")).await.is_error);
    denied(&mut owner, "(import cant/stamp)").await;
    denied(&mut owner, &promote(second)).await;
    assert_eq!(fs::read_to_string(&path).unwrap(), FIRST);
    fs::remove_file(&path).unwrap();
    envelope(&owner.run(eval(&promote(second))).await);
    assert_eq!(fs::read_to_string(&path).unwrap(), SECOND);
    assert_eq!(preview(&mut owner, "(length (modules/list))").await, "0");
    owner.close().await;

    let mut other = session(dir.path(), "second-session");
    assert_eq!(
        preview(&mut other, "(import cant/stamp) (stamp/mark)").await,
        "2"
    );
    other.close().await;
}
