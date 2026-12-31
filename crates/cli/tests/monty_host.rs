//! End-to-end integration tests for N29 Milestone 4: Monty durable checkpoints.
//! Covers all 4 core scenarios plus PinnedRunner, inspect approxBytes, workspace/stats
//! durability, read-only op skip, truncation-gated Result not retained, and Janet/Monty
//! database isolation + storage status/GC.
use cant_host::{
    adapter::AdapterHub,
    capabilities,
    capability::CapabilityCatalog,
    config::{PersistenceConfig, ReplBudgets},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    repl::ReplManager,
    runner_process::RunnerExecutable,
    store::{StateStore, StoreOp},
};
use cant_lang_janet::JanetLanguage;
use cant_lang_monty::MontyLanguage;
use cant_protocol::{
    daemon::{ReplRequest, ReplToolResponse, WorkspaceKey},
    runner::{MountedPrelude, PreludeExport},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

const MONTY_WORKER: &str = env!("CARGO_BIN_EXE_cant-monty-runner");
const JANET_WORKER: &str = env!("CARGO_BIN_EXE_cant-janet-runner");

fn eval(code: &str) -> ReplRequest {
    ReplRequest::Eval {
        code: code.into(),
        inputs: Default::default(),
        tool_summary: None,
    }
}

fn envelope(reply: &ReplToolResponse) -> &Value {
    reply
        .raw_value
        .as_ref()
        .expect("expected raw_value envelope")
}

fn budgets(
    max_snapshot_bytes: usize,
    inline_bytes: u64,
    delay_ms: u64,
    reap_ms: Option<u64>,
) -> ReplBudgets {
    ReplBudgets {
        max_snapshot_bytes,
        inline_checkpoint_max_bytes: inline_bytes,
        idle_checkpoint_delay: Duration::from_millis(delay_ms),
        idle_reap_after: reap_ms.map(Duration::from_millis),
        live_memory_mb: 512,
    }
}

fn default_budgets() -> ReplBudgets {
    budgets(64 * 1024 * 1024, 8 * 1024 * 1024, 1500, None)
}

fn private_store(root: &Path) -> Arc<StateStore> {
    let dir = root.join("state");
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let dir = dir.canonicalize().unwrap();
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(dir.clone()),
        ..Default::default()
    };
    assert_eq!(cfg.resolved_data_dir(), cfg.data_dir);
    let (store, notice) = StateStore::open(&cfg).unwrap();
    assert!(notice.is_none() && store.is_persistent());
    Arc::new(store)
}

fn pinned_monty_language() -> Arc<MontyLanguage> {
    let runner = RunnerExecutable::pin(Path::new(MONTY_WORKER), None, "cant-monty").unwrap();
    Arc::new(MontyLanguage::with_runner(runner))
}

fn monty_manager(store: Arc<StateStore>, cfg: ReplBudgets) -> Arc<ReplManager> {
    let catalog = Arc::new(CapabilityCatalog::new());
    capabilities::register_builtin_capabilities(&catalog);
    Arc::new(
        ReplManager::with_store(
            pinned_monty_language(),
            catalog,
            Arc::new(AdapterHub::new()),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            store,
        )
        .with_repl_budgets(cfg)
        .with_durable_checkpoints()
        .unwrap(),
    )
}

fn monty_key(root: &Path, sid: &str) -> WorkspaceKey {
    WorkspaceKey {
        session_id: sid.into(),
        cwd: root.canonicalize().unwrap().to_str().unwrap().into(),
        language: "monty".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    }
}

fn monty_prelude(
    name: &str,
    source: &str,
    exports: Vec<PreludeExport>,
    preview_kinds: Vec<String>,
) -> MountedPrelude {
    let bytes = serde_json::to_vec(&("monty", &preview_kinds, source, &exports)).unwrap();
    MountedPrelude {
        name: name.into(),
        language: "monty".into(),
        sha256: format!("{:x}", Sha256::digest(bytes)),
        source: source.into(),
        exports,
        preview_kinds,
    }
}

async fn wait_for(timeout: Duration, mut predicate: impl AsyncFnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    predicate().await
}

#[tokio::test]
async fn stdlib_objects_and_os_policy_survive_cold_restore() {
    let tmp = tempfile::tempdir().unwrap();
    let store = private_store(tmp.path());
    let key = monty_key(tmp.path(), "stdlib");
    let mgr = monty_manager(store.clone(), default_budgets());
    let first = mgr
        .run(key.clone(), eval(include_str!("../monty/stdlib/check.py")))
        .await
        .unwrap();
    assert!(!first.is_error, "{}", first.text);
    assert_eq!(envelope(&first)["preview"], "True");
    assert!(mgr.kill_workspace_runner_for_test(&key).await);
    // No replay: the saved function uses module aliases, classes and instances.
    let restored = mgr.run(key, eval("check()")).await.unwrap();
    assert!(!restored.is_error, "{}", restored.text);
    assert_eq!(envelope(&restored)["preview"], "True");
    mgr.shutdown().await;
    store.shutdown();
}

#[tokio::test]
async fn native_module_keeps_last_good_across_cold_restore_without_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let dir = root.join(".agents/modules/python");
    fs::create_dir_all(&dir).unwrap();
    let source = dir.join("parcel.py");
    let marker = root.join("seal.txt");
    fs::write(
        &source,
        r#"def seal(text):
    "Seal a parcel."
    cant.files.write("seal.txt", text)
"#,
    )
    .unwrap();
    fs::write(dir.join("parcel.js"), "function seal() { 'Wrong guest.'; }").unwrap();

    let store = private_store(root);
    let mgr = monty_manager(store.clone(), default_budgets());
    let key = monty_key(root, "parcel-demo");
    let describe = || ReplRequest::Describe {
        name: "parcel.seal".into(),
    };
    let help = mgr.run(key.clone(), describe()).await.unwrap();
    assert!(!help.is_error, "{}", help.text);
    assert_eq!(envelope(&help)["path"], ".agents/modules/python/parcel.py");
    assert_eq!(envelope(&help)["import"], "from cant import parcel");
    assert_eq!(envelope(&help)["loaded"], false);
    let import = mgr
        .run(key.clone(), eval("from cant import parcel"))
        .await
        .unwrap();
    assert!(!import.is_error, "{}", import.text);
    assert!(!marker.exists());

    fs::write(&source, "def seal(text): return None").unwrap();
    let bad = mgr
        .run(key.clone(), eval("cant.reload(parcel)"))
        .await
        .unwrap();
    assert!(bad.is_error && bad.text.contains("doc"), "{}", bad.text);
    let call = r#"parcel.seal('first')
modules.save('stamp', "def label(): 'Label a seal.'; return 'second'", 0).path"#;
    let saved = mgr.run(key.clone(), eval(call)).await.unwrap();
    assert!(!saved.is_error, "{}", saved.text);
    let draft = Path::new(envelope(&saved)["preview"].as_str().unwrap());
    assert_eq!(draft.file_name().unwrap(), "stamp.py");
    assert_eq!(
        draft.ancestors().nth(2).unwrap(),
        root.canonicalize().unwrap().join("state/modules")
    );
    assert_eq!(fs::read_to_string(&marker).unwrap(), "first");
    mgr.shutdown().await;
    drop(mgr);
    store.shutdown();
    drop(store);

    fs::remove_file(source).unwrap();
    fs::remove_file(&marker).unwrap();
    let edited = fs::read_to_string(draft)
        .unwrap()
        .replace("second", "edited");
    fs::write(draft, edited).unwrap();
    let store = private_store(root);
    let mgr = monty_manager(store.clone(), default_budgets());
    let restored = mgr.run(key.clone(), describe()).await.unwrap();
    assert_eq!(envelope(&restored)["loaded"], true);
    assert_eq!(envelope(&restored)["stale"], true);
    assert!(!marker.exists(), "restoring replayed the host write");
    let call = eval("from cant import stamp\nparcel.seal(stamp.label())");
    let reply = mgr.run(key, call).await.unwrap();
    assert!(!reply.is_error, "{}", reply.text);
    assert_eq!(fs::read_to_string(marker).unwrap(), "edited");
    mgr.shutdown().await;
    store.shutdown();
}

/// Scenario 1:
/// - >2 MiB string + custom Python function/class + mounted prelude (with role)
///   checkpoints cleanly (NOT live_only) via PinnedRunner
/// - Read-only ops (inspect/search/describe) skip checkpoint writes and populate approxBytes
/// - Truncation-gated Result not retained (no hint on non-truncated unretainable value)
/// - Cold restore via Dump::load preserves values, function/class, mounted prelude identity
///   WITHOUT re-executing prelude source, keeps OsPolicy/Bridge active, and keeps workspace/pin
/// - Changing mounted prelude (MountId mismatch) fails closed with Mounted preludes changed
#[tokio::test]
async fn multi_mib_and_mounted_prelude_cold_restore_and_mount_id_mismatch() {
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let root = temp.path().canonicalize().unwrap();
    let sample_file = root.join("greeting.txt");
    fs::write(&sample_file, "hello from durable monty").unwrap();

    let prelude_v1 = monty_prelude(
        "demo.main",
        "def _demo__card(title) -> 'preview:Card':\n    return Card({'kind': 'demo/card', 'title': title})\ndef _demo__bump(n):\n    return n + 2",
        vec![
            PreludeExport {
                name: "demo.card".into(),
                signature: "demo.card(title)".into(),
                doc: Some("Build a demo card view".into()),
            },
            PreludeExport {
                name: "demo.bump".into(),
                signature: "demo.bump(n)".into(),
                doc: Some("Add 2".into()),
            },
        ],
        vec!["demo/card".into()],
    );

    let store = private_store(&root);
    store.send(StoreOp::MountPrelude(prelude_v1.clone()));
    store.flush();
    let mgr = monty_manager(Arc::clone(&store), default_budgets());
    let key = monty_key(&root, "monty-s1");

    // Eval 1: >2 MiB string + custom function + custom class + mounted prelude call + workspace.pin
    let e1 = mgr
        .run(
            key.clone(),
            eval(
                r#"
big = "m" * (2 * 1024 * 1024 + 123)
def double(n):
    return n * 2
class Box:
    def __init__(self, v):
        self.v = v
    def get(self):
        return self.v
box = Box(7)
saved_fn = demo.bump
saved_card = demo.card("alpha")
workspace.pin("note", "survives-restore")
(len(big), double(21), box.get(), demo.bump(40))
"#,
            ),
        )
        .await
        .unwrap();
    assert!(!e1.is_error, "{}", e1.text);
    assert_eq!(envelope(&e1)["preview"], "(2097275, 42, 7, 42)");
    assert!(
        !e1.text.contains("live-only") && !e1.text.contains("Warning:"),
        "multi-MiB Monty workspace must checkpoint cleanly: {}",
        e1.text
    );

    // Verify workspace/stats reports durable + approxBytes >= 2 MiB
    let stats_reply = mgr
        .run(key.clone(), eval("workspace.stats()"))
        .await
        .unwrap();
    assert!(!stats_reply.is_error, "{}", stats_reply.text);
    let summaries = mgr.list_workspaces().await;
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].durability.as_deref(), Some("durable"));
    assert!(
        summaries[0].approx_bytes.unwrap_or(0) >= 2 * 1024 * 1024,
        "expected approx_bytes >= 2 MiB, got {:?}",
        summaries[0].approx_bytes
    );

    // Truncation-gated Result not retained: small cycle is unretainable but NOT truncated -> no resultHint
    let cyc = mgr
        .run(key.clone(), eval("c = []; c.append(c); c"))
        .await
        .unwrap();
    assert!(!cyc.is_error, "{}", cyc.text);
    assert_eq!(envelope(&cyc)["truncated"], false);
    assert_eq!(envelope(&cyc)["retained"], false);
    assert!(
        envelope(&cyc).get("resultHint").is_none(),
        "non-truncated value must not emit Result not retained hint: {}",
        cyc.text
    );
    assert!(!cyc.text.contains("Result not retained"), "{}", cyc.text);

    // Truncated unretainable value DOES emit resultHint
    let trunc = mgr.run(key.clone(), eval("['z' * 4194305]")).await.unwrap();
    assert!(!trunc.is_error, "{}", trunc.text);
    assert_eq!(envelope(&trunc)["truncated"], true);
    assert!(
        envelope(&trunc)["resultHint"]
            .as_str()
            .is_some_and(|h| h.contains("Result not retained")),
        "truncated unretainable value should emit Result not retained: {:?}",
        envelope(&trunc)
    );

    // Read-only ops (inspect, search, describe) skip checkpoint writes and populate approxBytes
    store.flush();
    let db_path = root.join("state/cant.db");
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute("ATTACH DATABASE ?1 AS fixture", [db_path.to_str().unwrap()])
        .unwrap();
    let counters = || -> (u64, u64) {
        db.query_row(
            "SELECT revision, attempt FROM fixture.repl_checkpoints WHERE language='monty'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let before = counters();

    let insp = mgr
        .run(
            key.clone(),
            ReplRequest::Inspect {
                name: Some("big".into()),
                origin: None,
                offset: None,
                limit: None,
            },
        )
        .await
        .unwrap();
    assert!(!insp.is_error, "{}", insp.text);
    assert!(
        insp.raw_value.as_ref().unwrap()["approxBytes"]
            .as_u64()
            .unwrap()
            >= 2 * 1024 * 1024,
        "inspect must populate approxBytes on Monty user bindings: {:?}",
        insp.raw_value
    );
    let srch = mgr
        .run(
            key.clone(),
            ReplRequest::Search {
                query: Some("double".into()),
                origin: None,
                offset: None,
                limit: None,
            },
        )
        .await
        .unwrap();
    assert!(!srch.is_error, "{}", srch.text);
    let desc = mgr
        .run(
            key.clone(),
            ReplRequest::Describe {
                name: "demo.bump".into(),
            },
        )
        .await
        .unwrap();
    assert!(!desc.is_error, "{}", desc.text);
    store.flush();
    assert_eq!(
        counters(),
        before,
        "read-only metadata ops must skip checkpoint writes"
    );

    // Abrupt worker exit inside same ReplManager: cold-restores AND preserves workspace/pin!
    assert!(mgr.kill_workspace_runner_for_test(&key).await);
    let after_kill = mgr
        .run(
            key.clone(),
            eval("assert workspace.pins()['note'] == 'survives-restore'\n(len(big), double(21))"),
        )
        .await
        .unwrap();
    assert!(!after_kill.is_error, "{}", after_kill.text);
    assert_eq!(envelope(&after_kill)["preview"], "(2097275, 42)");

    // Clean shutdown and cold restore on a brand-new ReplManager against the same disk store
    mgr.shutdown().await;
    drop(mgr);
    store.shutdown();
    drop(store);

    let store2 = private_store(&root);
    let mgr2 = monty_manager(Arc::clone(&store2), default_budgets());
    // Prelude is already persisted in StateStore; verify cold restore WITHOUT re-executing prelude!
    let restored = mgr2
        .run(
            key.clone(),
            eval(
                r#"
assert saved_fn is demo.bump, "prelude module must NOT be re-executed on restore"
assert type(saved_card) is demo.Card
content = files.read("greeting.txt").text
(len(big), double(21), box.get(), demo.bump(40), content)
"#,
            ),
        )
        .await
        .unwrap();
    assert!(!restored.is_error, "{}", restored.text);
    assert_eq!(
        envelope(&restored)["preview"],
        "(2097275, 42, 7, 42, 'hello from durable monty')"
    );

    // Returning restored mounted role dataclass still emits authorized `view`!
    let view_reply = mgr2.run(key.clone(), eval("saved_card")).await.unwrap();
    assert!(!view_reply.is_error, "{}", view_reply.text);
    assert_eq!(
        envelope(&view_reply)["view"],
        serde_json::json!({"kind": "demo/card", "title": "alpha"})
    );

    // Verify DateTimeSource::System works after restore while blocked OsPolicy calls
    // (such as time.sleep) remain rejected with PermissionError.
    let dt_check = mgr2
        .run(
            key.clone(),
            eval("import datetime\n(datetime.datetime.now(datetime.timezone.utc).year >= 2025, len(datetime.date.today().isoformat()) == 10)"),
        )
        .await
        .unwrap();
    assert!(
        !dt_check.is_error && dt_check.text.contains("True, True"),
        "expected datetime to work after restore, got: {}",
        dt_check.text
    );
    let os_check = mgr2
        .run(key.clone(), eval("import time\ntime.sleep(0)"))
        .await
        .unwrap();
    assert!(
        os_check.is_error && os_check.text.contains("PermissionError"),
        "expected OsPolicy to remain enforced after restore, got: {}",
        os_check.text
    );

    mgr2.shutdown().await;
    drop(mgr2);
    store2.shutdown();
    drop(store2);

    // Now change the mounted prelude on disk -> cold restore MountId mismatch MUST fail closed!
    let prelude_v2 = monty_prelude(
        "demo.main",
        "def _demo__card(title) -> 'preview:Card':\n    return Card({'kind': 'demo/card', 'title': title})\ndef _demo__bump(n):\n    return n + 99",
        prelude_v1.exports.clone(),
        prelude_v1.preview_kinds.clone(),
    );
    let store3 = private_store(&root);
    store3.send(StoreOp::MountPrelude(prelude_v2));
    store3.flush();
    let mgr3 = monty_manager(Arc::clone(&store3), default_budgets());
    let mismatch = mgr3.run(key.clone(), eval("demo.bump(1)")).await;
    let err = mismatch.expect_err("MountId mismatch must fail closed");
    assert!(
        err.contains("Mounted preludes changed"),
        "unexpected mismatch error: {err}"
    );

    mgr3.shutdown().await;
}

/// Scenario 2:
/// - Deferred burst coalescing (5-eval burst -> single coalesced save + drain flush)
/// - `flight` crash-safety fence: killing runner before flush -> Load::Lost(Reason::InFlight)
///   with ZERO stale resurrection of x = 1!
#[tokio::test]
async fn deferred_burst_coalescing_drain_flush_and_flight_crash_fence() {
    // Part A: 5-eval burst coalesces into one idle flush and restores all 5 mutations.
    let dir_a = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let cfg_a = budgets(64 * 1024 * 1024, 1024, 150, None);
    let store_a = private_store(dir_a.path());
    let mgr_a = monty_manager(Arc::clone(&store_a), cfg_a);
    let key_a = monty_key(dir_a.path(), "monty-burst");

    let seed = mgr_a
        .run(key_a.clone(), eval("big = 'a' * 8192\nlen(big)"))
        .await
        .unwrap();
    assert_eq!(envelope(&seed)["preview"], "8192");
    let s1 = mgr_a.workspace_checkpoint_stats(&key_a).await.unwrap();
    assert_eq!(s1.checkpoint_saves, 1);
    assert!(!s1.deferred);

    for i in 1..=5 {
        let r = mgr_a
            .run(key_a.clone(), eval(&format!("m{i} = {i}\nm{i}")))
            .await
            .unwrap();
        assert_eq!(envelope(&r)["preview"], i.to_string());
    }
    let mid = mgr_a.workspace_checkpoint_stats(&key_a).await.unwrap();
    assert!(mid.deferred, "expected Phase::Deferred during burst");
    assert_eq!(mid.checkpoint_saves, 1, "zero sync saves during burst");

    let flushed = wait_for(Duration::from_secs(3), async || {
        mgr_a
            .workspace_checkpoint_stats(&key_a)
            .await
            .is_some_and(|s| !s.deferred && s.checkpoint_saves == 2)
    })
    .await;
    assert!(flushed, "deferred checkpoint did not coalesce-flush");

    mgr_a.shutdown().await;
    drop(mgr_a);
    store_a.shutdown();
    drop(store_a);

    let store_a2 = private_store(dir_a.path());
    let mgr_a2 = monty_manager(store_a2, cfg_a);
    let check_a = mgr_a2
        .run(key_a.clone(), eval("(len(big), m1, m2, m3, m4, m5)"))
        .await
        .unwrap();
    assert!(!check_a.is_error, "{}", check_a.text);
    assert_eq!(envelope(&check_a)["preview"], "(8192, 1, 2, 3, 4, 5)");
    mgr_a2.shutdown().await;

    // Part B: Graceful drain flush saves deferred mutation even with 30s idle delay.
    let dir_b = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let cfg_b = budgets(64 * 1024 * 1024, 1024, 30_000, None);
    let store_b = private_store(dir_b.path());
    let mgr_b = monty_manager(Arc::clone(&store_b), cfg_b);
    let key_b = monty_key(dir_b.path(), "monty-drain");

    let _ = mgr_b
        .run(key_b.clone(), eval("big = 'd' * 8192\nv = 1\nv"))
        .await
        .unwrap();
    let _ = mgr_b.run(key_b.clone(), eval("v = 42\nv")).await.unwrap();
    assert!(
        mgr_b
            .workspace_checkpoint_stats(&key_b)
            .await
            .unwrap()
            .deferred
    );
    // Graceful shutdown triggers ParentMessage::Checkpoint drain flush.
    mgr_b.shutdown().await;
    drop(mgr_b);
    store_b.shutdown();
    drop(store_b);

    let store_b2 = private_store(dir_b.path());
    let mgr_b2 = monty_manager(store_b2, cfg_b);
    let check_b = mgr_b2
        .run(key_b.clone(), eval("(len(big), v)"))
        .await
        .unwrap();
    assert!(!check_b.is_error, "{}", check_b.text);
    assert_eq!(envelope(&check_b)["preview"], "(8192, 42)");
    mgr_b2.shutdown().await;

    // Part C: Crash during deferred window -> Load::Lost(Reason::InFlight), ZERO stale x = 1!
    let dir_c = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let store_c = private_store(dir_c.path());
    let mgr_c = monty_manager(Arc::clone(&store_c), cfg_b);
    let key_c = monty_key(dir_c.path(), "monty-crash");

    let _ = mgr_c
        .run(key_c.clone(), eval("big = 'c' * 8192\nx = 1\nx"))
        .await
        .unwrap();
    let _ = mgr_c.run(key_c.clone(), eval("x = 2\nx")).await.unwrap();
    assert!(
        mgr_c
            .workspace_checkpoint_stats(&key_c)
            .await
            .unwrap()
            .deferred
    );
    assert!(mgr_c.kill_workspace_runner_for_test(&key_c).await);

    // Warm next op fails closed without resurrecting x = 1.
    let warm_lost = mgr_c.run(key_c.clone(), eval("x")).await.unwrap();
    assert!(
        warm_lost.is_error && warm_lost.status == "lost",
        "expected fail-closed lost on warm op, got: {}",
        warm_lost.text
    );
    drop(mgr_c);
    store_c.shutdown();
    drop(store_c);

    // Cold reopen also fails closed with Load::Lost(Reason::InFlight)!
    let store_c2 = private_store(dir_c.path());
    let mgr_c2 = monty_manager(store_c2, cfg_b);
    let cold_lost = mgr_c2.run(key_c.clone(), eval("x")).await.unwrap();
    assert!(
        cold_lost.is_error && cold_lost.status == "lost",
        "expected Load::Lost(Reason::InFlight) on cold reopen, got: {}",
        cold_lost.text
    );
    assert!(
        cold_lost.text.contains("did not commit a checkpoint"),
        "expected InFlight reason, got: {}",
        cold_lost.text
    );
    mgr_c2.shutdown().await;
}

/// Scenario 3:
/// - Tight 64 KiB snapshot cap + `big_var = "x" * 100_000`
/// - Eval 1 emits ONE warning naming `big_var` and recovery hint `big_var = None`,
///   AND live VM remains intact and usable!
/// - Eval 2 omits warning block (compact ` · live-only` header pill only)
/// - Clearing `big_var = None` restores durability and emits ONE `Workspace durability restored.` line
/// - Subsequent cold reopen preserves post-recovery state!
#[tokio::test]
async fn attributed_transition_only_live_only_warning_and_none_recovery() {
    let dir = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let cfg = budgets(1024 * 1024, 1024 * 1024, 1500, None);
    let store = private_store(dir.path());
    let mgr = monty_manager(Arc::clone(&store), cfg);
    let key = monty_key(dir.path(), "monty-live-only");

    // Eval 1: exceeds 1 MiB snapshot cap -> enters live_only with attributed warning.
    let e1 = mgr
        .run(
            key.clone(),
            eval("keep = 77\nbig_var = 'x' * 600_000\nlen(big_var)"),
        )
        .await
        .unwrap();
    assert!(!e1.is_error, "{}", e1.text);
    assert_eq!(envelope(&e1)["preview"], "600000");
    assert!(
        e1.text.lines().next().unwrap().contains(" · live-only"),
        "expected compact live-only pill: {}",
        e1.text
    );
    assert!(
        e1.text.contains("Warning: this workspace is live only")
            && e1.text.contains("big_var")
            && e1.text.contains("big_var = None"),
        "expected attributed warning naming big_var and recovery hint: {}",
        e1.text
    );

    // WorkspaceSummary (backing workspace/stats) reflects live_only + approx_bytes >= 600_000.
    let live_summary = mgr.list_workspaces().await;
    assert_eq!(live_summary[0].durability.as_deref(), Some("live_only"));
    assert!(live_summary[0].approx_bytes.unwrap_or(0) >= 600_000);

    // Eval 2: live VM is STILL completely usable; warning block omitted, pill retained.
    let e2 = mgr
        .run(key.clone(), eval("(keep, len(big_var))"))
        .await
        .unwrap();
    assert!(!e2.is_error, "{}", e2.text);
    assert_eq!(envelope(&e2)["preview"], "(77, 600000)");
    assert!(
        e2.text.lines().next().unwrap().contains(" · live-only"),
        "expected compact live-only pill on eval 2: {}",
        e2.text
    );
    assert!(
        !e2.text.contains("Warning:"),
        "duplicate warning must be suppressed: {}",
        e2.text
    );

    // Eval 3: clear big_var = None -> durability restored + one-shot recovery line!
    let e3 = mgr
        .run(key.clone(), eval("big_var = None\nkeep"))
        .await
        .unwrap();
    assert!(!e3.is_error, "{}", e3.text);
    assert_eq!(envelope(&e3)["preview"], "77");
    assert!(
        e3.text.contains("Workspace durability restored."),
        "expected recovery line: {}",
        e3.text
    );
    assert!(
        !e3.text.lines().next().unwrap().contains("live-only"),
        "live-only pill must clear on recovery: {}",
        e3.text
    );

    // Eval 4: recovery line is one-shot (not repeated).
    let e4 = mgr.run(key.clone(), eval("keep + 1")).await.unwrap();
    assert!(!e4.is_error, "{}", e4.text);
    assert_eq!(envelope(&e4)["preview"], "78");
    assert!(
        !e4.text.contains("Workspace durability restored."),
        "recovery notice must be one-shot: {}",
        e4.text
    );
    let durable_summary = mgr.list_workspaces().await;
    assert_eq!(durable_summary[0].durability.as_deref(), Some("durable"));

    // Cold reopen confirms recovered workspace survived exit!
    mgr.shutdown().await;
    drop(mgr);
    store.shutdown();
    drop(store);

    let store2 = private_store(dir.path());
    let mgr2 = monty_manager(store2, cfg);
    let e5 = mgr2
        .run(key.clone(), eval("(keep, big_var is None)"))
        .await
        .unwrap();
    assert!(!e5.is_error, "{}", e5.text);
    assert_eq!(envelope(&e5)["preview"], "(77, True)");
    mgr2.shutdown().await;
}

/// Scenario 4:
/// - Clean idle Monty worker reaps into Phase::Reaped and ReplTarget::Attached transparently
///   cold-restores with workspace/pin intact; live_only Monty worker is NOT reaped.
/// - Durable Janet and durable Monty workspaces sharing the EXACT same (sid, cwd, home) in
///   the same StateStore coexist with zero collision and accurate storage status / GC reporting.
#[tokio::test]
async fn idle_reap_attached_restore_live_only_protection_and_janet_monty_isolation() {
    // Part A: Clean idle reap + Attached restore + workspace/pin + live_only reap protection.
    let dir_a = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let cfg_reap = budgets(1024 * 1024, 1024 * 1024, 1500, Some(100));
    let store_a = private_store(dir_a.path());
    let mgr = monty_manager(Arc::clone(&store_a), cfg_reap);

    let key_clean = monty_key(dir_a.path(), "reap-clean");
    let key_live = monty_key(dir_a.path(), "reap-live-only");

    let a1 = mgr
        .run(
            key_clean.clone(),
            eval("keep_a = 42\nworkspace.pin('ak', 'av')\nkeep_a"),
        )
        .await
        .unwrap();
    assert!(!a1.is_error, "{}", a1.text);
    let ws_id_a = a1.workspace_id.clone();

    let b1 = mgr
        .run(
            key_live.clone(),
            eval("keep_b = 99\nbig_b = 'z' * 600_000\nkeep_b"),
        )
        .await
        .unwrap();
    assert!(!b1.is_error, "{}", b1.text);
    assert!(
        mgr.workspace_checkpoint_stats(&key_live)
            .await
            .unwrap()
            .live_only
    );

    let reaper = mgr.start_idle_reaper_for_test().unwrap();

    // Workspace A (clean) reaps cleanly into Phase::Reaped.
    let reaped = wait_for(Duration::from_secs(3), async || {
        mgr.workspace_checkpoint_stats(&key_clean)
            .await
            .is_some_and(|s| !s.alive && s.cold && !s.lost)
    })
    .await;
    assert!(reaped, "clean idle Monty worker should reap");

    // Workspace B (live_only) MUST NOT be reaped.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let sb = mgr.workspace_checkpoint_stats(&key_live).await.unwrap();
    assert!(
        sb.alive && !sb.cold && sb.live_only && !sb.lost,
        "live_only Monty worker must NOT be reaped: {sb:?}"
    );

    // ReplTarget::Attached transparently cold-restores Workspace A with workspace/pin intact!
    let a2 = mgr
        .run_attached(
            key_clean.clone(),
            &ws_id_a,
            eval("(keep_a, workspace.pins()['ak'])"),
        )
        .await
        .unwrap();
    assert!(!a2.is_error, "{}", a2.text);
    assert_eq!(a2.workspace_id, ws_id_a);
    assert_eq!(envelope(&a2)["preview"], "(42, 'av')");

    // Workspace B still runs live with intact state!
    let b2 = mgr.run(key_live.clone(), eval("keep_b")).await.unwrap();
    assert!(!b2.is_error, "{}", b2.text);
    assert_eq!(envelope(&b2)["preview"], "99");

    drop(reaper);
    mgr.shutdown().await;
    drop(mgr);
    store_a.shutdown();

    // Part B: Janet + Monty coexistence on the exact same (sid, cwd, home) in the same
    // on-disk StateStore + storage_stats and GC accounting.
    let dir_iso = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let iso_root = dir_iso.path().canonicalize().unwrap();
    let shared_sid = "shared-ws-sid";
    let shared_cwd = iso_root.to_str().unwrap().to_string();
    let k_monty = WorkspaceKey {
        session_id: shared_sid.into(),
        cwd: shared_cwd.clone(),
        language: "monty".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };
    let k_janet = WorkspaceKey {
        session_id: shared_sid.into(),
        cwd: shared_cwd.clone(),
        language: "janet".into(),
        disabled_namespaces: vec![],
        worker_driver: "demo".into(),
        env: Default::default(),
    };

    // Seed Monty workspace on (shared_sid, shared_cwd).
    {
        let s_m = private_store(&iso_root);
        let monty_mgr = monty_manager(Arc::clone(&s_m), default_budgets());
        let m_seed = monty_mgr
            .run(
                k_monty.clone(),
                eval("tag = 'from-monty'\npayload = 'm' * 8192\ntag"),
            )
            .await
            .unwrap();
        assert!(!m_seed.is_error, "{}", m_seed.text);
        assert_eq!(envelope(&m_seed)["preview"], "from-monty");
        monty_mgr.shutdown().await;
        drop(monty_mgr);
        s_m.shutdown();
    }

    // Seed Janet workspace on the EXACT SAME (shared_sid, shared_cwd) in the same DB.
    {
        let s_j = private_store(&iso_root);
        let janet_catalog = Arc::new(CapabilityCatalog::new());
        capabilities::register_builtin_capabilities(&janet_catalog);
        let janet_runner =
            RunnerExecutable::pin(Path::new(JANET_WORKER), None, "cant-janet").unwrap();
        let janet_mgr = Arc::new(
            ReplManager::with_store(
                Arc::new(JanetLanguage::with_runner(janet_runner)),
                janet_catalog,
                Arc::new(AdapterHub::new()),
                Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
                Arc::clone(&s_j),
            )
            .with_repl_budgets(default_budgets())
            .with_durable_checkpoints()
            .unwrap(),
        );
        let j_seed = janet_mgr
            .run(
                k_janet.clone(),
                eval(r#"(def tag "from-janet") (def payload (string/repeat "j" 8192)) tag"#),
            )
            .await
            .unwrap();
        assert!(!j_seed.is_error, "{}", j_seed.text);
        assert_eq!(envelope(&j_seed)["preview"], "\"from-janet\"");

        // Verify storage_stats accounts for BOTH Janet (active) and Monty (standalone) checkpoints
        // independently on the exact same (sid, cwd)!
        s_j.flush();
        let status = s_j.storage_stats().unwrap();
        assert_eq!(status.repl_checkpoints.active_count, 1);
        assert_eq!(status.repl_checkpoints.standalone_count, 1);
        assert!(status.repl_checkpoints.compressed_bytes > 0);
        assert!(status.repl_checkpoints.raw_bytes > 0);

        janet_mgr.shutdown().await;
        drop(janet_mgr);
        s_j.shutdown();
    }

    // Inspect SQLite directly: two distinct language-isolated rows on identical (sid, cwd).
    let db_path = iso_root.join("state/cant.db");
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute("ATTACH DATABASE ?1 AS fixture", [db_path.to_str().unwrap()])
        .unwrap();
    let mut stmt = db
        .prepare(
            "SELECT language FROM fixture.repl_checkpoints WHERE sid=?1 AND cwd=?2 ORDER BY language",
        )
        .unwrap();
    let langs: Vec<String> = stmt
        .query_map([shared_sid, &shared_cwd], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(langs, vec!["janet", "monty"]);

    // Cold-restore Monty -> sees ONLY Monty's state (zero cross-language collision).
    {
        let s_m2 = private_store(&iso_root);
        let monty_mgr2 = monty_manager(Arc::clone(&s_m2), default_budgets());
        let m_restored = monty_mgr2
            .run(k_monty.clone(), eval("(tag, len(payload))"))
            .await
            .unwrap();
        assert!(!m_restored.is_error, "{}", m_restored.text);
        assert_eq!(envelope(&m_restored)["preview"], "('from-monty', 8192)");
        monty_mgr2.shutdown().await;
        drop(monty_mgr2);
        s_m2.shutdown();
    }

    // Cold-restore Janet -> sees ONLY Janet's state (zero cross-language collision).
    {
        let s_j2 = private_store(&iso_root);
        let janet_catalog2 = Arc::new(CapabilityCatalog::new());
        capabilities::register_builtin_capabilities(&janet_catalog2);
        let janet_mgr2 = Arc::new(
            ReplManager::with_store(
                Arc::new(JanetLanguage::new(PathBuf::from(JANET_WORKER))),
                janet_catalog2,
                Arc::new(AdapterHub::new()),
                Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
                Arc::clone(&s_j2),
            )
            .with_repl_budgets(default_budgets())
            .with_durable_checkpoints()
            .unwrap(),
        );
        let j_restored = janet_mgr2
            .run(k_janet.clone(), eval("[tag (length payload)]"))
            .await
            .unwrap();
        assert!(!j_restored.is_error, "{}", j_restored.text);
        assert_eq!(envelope(&j_restored)["preview"], "(\"from-janet\" 8192)");
        janet_mgr2.shutdown().await;
        drop(janet_mgr2);
        s_j2.shutdown();
    }

    // Verify GC accounts for and prunes expired unowned checkpoints for both Janet and Monty!
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    let old_ms = now_ms - 10 * 24 * 60 * 60 * 1000; // 10 days ago (> 7d unowned TTL)
    db.execute(
        "UPDATE fixture.repl_checkpoints SET last_used_at_ms = ?1",
        [old_ms],
    )
    .unwrap();
    let iso_store_gc = private_store(&iso_root);
    let gc = iso_store_gc.run_gc(false).unwrap();
    assert_eq!(
        gc.pruned_checkpoints, 2,
        "GC must prune both expired Janet and Monty checkpoints: {gc:?}"
    );
    let after_gc = iso_store_gc.storage_stats().unwrap();
    assert_eq!(after_gc.repl_checkpoints.standalone_count, 0);
    iso_store_gc.shutdown();
}

/// Regression test for HardLimitGuard OOM safety under tight live_memory_mb (64 MiB)
/// and worker-side `validate_mounts` rejection on tampered/invalid admission mounts.
#[tokio::test]
async fn tight_memory_checkpoint_roundtrip_and_tampered_mount_rejection() {
    use cant_protocol::runner::checkpoint::{
        Admission, Frontier, MountId, Offer, Start, Transfer, FD_ARG,
    };
    use std::io::Write;
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;
    use std::os::unix::process::CommandExt;
    use std::process::{Command, Stdio};

    // Part A: Tight 64 MiB live_memory_mb with >16 MiB live string + custom class instances
    // must save AND cold-restore cleanly via HardLimitGuard without OOM-killing the worker.
    let dir = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let tight_cfg = ReplBudgets {
        max_snapshot_bytes: 64 * 1024 * 1024,
        inline_checkpoint_max_bytes: 64 * 1024 * 1024,
        idle_checkpoint_delay: Duration::from_millis(1500),
        idle_reap_after: None,
        live_memory_mb: 64,
    };
    let key = monty_key(dir.path(), "monty-tight-64m");
    {
        let store = private_store(dir.path());
        let mgr = monty_manager(Arc::clone(&store), tight_cfg);
        let r1 = mgr
            .run(
                key.clone(),
                eval(
                    r#"
class Blob:
    def __init__(self, data):
        self.data = data
blob = Blob('z' * (16 * 1024 * 1024))
len(blob.data)
"#,
                ),
            )
            .await
            .unwrap();
        assert!(!r1.is_error, "{}", r1.text);
        assert_eq!(envelope(&r1)["preview"], "16777216");
        assert!(
            !r1.text.contains("live-only"),
            "16 MiB checkpoint under 64 MiB live_memory_mb must save cleanly: {}",
            r1.text
        );
        mgr.shutdown().await;
        drop(mgr);
        store.shutdown();
    }
    {
        let store2 = private_store(dir.path());
        let mgr2 = monty_manager(Arc::clone(&store2), tight_cfg);
        let r2 = mgr2.run(key.clone(), eval("len(blob.data)")).await.unwrap();
        assert!(!r2.is_error, "{}", r2.text);
        assert_eq!(envelope(&r2)["preview"], "16777216");
        mgr2.shutdown().await;
        drop(mgr2);
        store2.shutdown();
    }

    // Part B: Tampered mounted prelude (bad sha256) sent over --checkpoint-fd= MUST be rejected
    // by `validate_mounts` inside `cant-monty-runner` before returning Accepted.
    let (parent_sock, child_sock) = UnixStream::pair().unwrap();
    let child_fd = child_sock.as_raw_fd();
    let mut cmd = Command::new(MONTY_WORKER);
    cmd.arg(format!("{FD_ARG}{child_fd}"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    // SAFETY: clears CLOEXEC only on child_fd in the forked child before exec.
    unsafe {
        cmd.pre_exec(move || {
            if libc::fcntl(child_fd, libc::F_SETFD, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd.spawn().unwrap();
    drop(child_sock);

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut wire = Transfer::new(&parent_sock, deadline);
    let offer: Offer = wire.receive().unwrap();

    let tampered = vec![MountedPrelude {
        name: "demo.main".into(),
        language: "monty".into(),
        sha256: "0".repeat(64),
        source: "def _demo__ok(): return 1".into(),
        exports: vec![PreludeExport {
            name: "demo.ok".into(),
            signature: "demo.ok()".into(),
            doc: None,
        }],
        preview_kinds: vec![],
    }];
    let (mounts_id, preamble) = cant_host::sessions::encode_mounts(&tampered).unwrap();
    wire.send(&Admission {
        launch: 1,
        offer,
        mounts_len: preamble.len() as u32,
        mounts: mounts_id,
        start: Start::Fresh,
        max_body: None,
    })
    .unwrap();
    wire.write_all(&preamble).unwrap();
    parent_sock.shutdown(std::net::Shutdown::Write).unwrap();

    // Worker must reject the tampered prelude and close the socket without sending Accepted.
    let ack: Result<cant_protocol::runner::checkpoint::Accepted, _> = wire.receive();
    assert!(
        ack.is_err(),
        "cant-monty-runner must reject tampered prelude sha256 via validate_mounts"
    );
    let _ = child.wait();
    let _ = (Frontier::default(), MountId([0; 32]));
}
