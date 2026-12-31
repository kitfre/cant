//! Opt-in integration only. No trace wrapper, production socket or real session.
use super::*;
use cant_host::config::PersistenceConfig;
use std::path::Path;

#[path = "durable/data.rs"]
mod data;
#[path = "durable/deferred_reap.rs"]
mod deferred_reap;
#[path = "durable/finish.rs"]
mod finish;
#[path = "durable/modules.rs"]
mod modules;
#[path = "durable/pinned.rs"]
mod pinned;
#[path = "durable/restart.rs"]
mod restart;
#[path = "durable/rooms.rs"]
mod rooms;

struct Disk {
    mgr: ReplManager,
    key: WorkspaceKey,
    session: Arc<AdapterSession>,
    rx: mpsc::Receiver<cant_protocol::daemon::WsServerFrame>,
    calls: Vec<Value>,
    on_call: fn(&Value),
}

fn eval(code: &str) -> ReplRequest {
    ReplRequest::Eval {
        code: code.into(),
        inputs: Default::default(),
        tool_summary: None,
    }
}

impl Disk {
    fn open(root: &Path) -> Self {
        Self::with_spec(root, spec())
    }

    fn with_spec(root: &Path, adapter: ExternalCapabilitySpec) -> Self {
        Self::with_spec_for(root, adapter, SID, JanetLanguage::new(WORKER.into()))
    }

    fn with_spec_for(
        root: &Path,
        adapter: ExternalCapabilitySpec,
        sid: &str,
        language: JanetLanguage,
    ) -> Self {
        let dir = root.join("state");
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        let dir = dir.canonicalize().unwrap();
        let cfg = PersistenceConfig {
            enabled: true,
            data_dir: Some(dir.clone()),
            ..Default::default()
        };
        assert!(cfg.resolved_data_dir().as_deref() == Some(dir.as_path()));
        let (store, notice) = StateStore::open(&cfg).unwrap();
        assert!(
            notice.is_none() && store.is_persistent() && store.data_dir() == Some(dir.as_path())
        );
        let hub = Arc::new(AdapterHub::new());
        let (tx, rx) = mpsc::channel(4);
        let (session, rejected) = hub.attach(
            "demo-adapter".into(),
            sid.into(),
            AdapterScope::Session,
            false,
            None,
            vec![adapter],
            tx,
        );
        assert!(rejected.is_empty());
        let mgr = ReplManager::with_store(
            Arc::new(language),
            Arc::new(CapabilityCatalog::new()),
            hub,
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(store),
        )
        .with_durable_checkpoints()
        .unwrap();
        let key = WorkspaceKey {
            session_id: sid.into(),
            cwd: root.to_str().unwrap().into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "demo".into(),
            env: Default::default(),
        };
        Self {
            mgr,
            key,
            session,
            rx,
            calls: vec![],
            on_call: |_| {},
        }
    }

    async fn run(&mut self, req: ReplRequest) -> ReplToolResponse {
        let run = self.mgr.run(self.key.clone(), req);
        tokio::pin!(run);
        loop {
            tokio::select! {
                reply = &mut run => return reply.unwrap(),
                Some(msg) = self.rx.recv() => {
                    let cant_protocol::daemon::WsServerFrame::InvokeCapability { call_id, tool_name, args, .. } = msg else {
                        panic!("unexpected synthetic message")
                    };
                    assert_eq!(tool_name, "demo.read");
                    (self.on_call)(&args);
                    self.calls.push(args.clone());
                    self.session.resolve_result(&call_id, true, Some(args), None);
                }
            }
        }
    }

    async fn close(self) {
        assert!(self.rx.is_empty());
        self.mgr.shutdown().await;
    }
}

#[tokio::test]
async fn janet_discovery_tracks_native_help_and_disabled_aliases() {
    let dir = tempfile::tempdir().unwrap();
    let mut disk = Disk::open(dir.path());
    capabilities::register_builtin_capabilities(disk.mgr.catalog());
    let describe = |name: &str| ReplRequest::Describe { name: name.into() };
    let reply = disk.run(describe("sessions/start")).await;
    let doc = reply.raw_value.as_ref().unwrap()["doc"].as_str().unwrap();
    assert!(doc.contains("canonical cwd") && doc.contains("explicit room via :channel"));
    let native = disk.run(eval("(doc sessions/start)")).await;
    assert!(
        !native.is_error && clean(&native.text).contains(&clean(doc)),
        "{}",
        native.text
    );
    let found = disk
        .run(eval(
            r#"
        (def old-start jobs/start)
        (def summary (first (capabilities/list :namespace "jobs/start")))
        (def detail (capabilities/describe "jobs/start"))
        (def page (capabilities/search "jobs/start" :namespace "jobs/"))
        (and (= (get summary :binding) "jobs/start")
             (= (get detail :binding) "jobs/start")
             (= (get summary :api-path) "background.start")
             (= (get detail :signature) (get (first (get page :items)) :signature)))
    "#,
        ))
        .await;
    assert_eq!(envelope(&found)["preview"], "true");
    assert!(disk.run(describe("background/start")).await.is_error);
    disk.close().await;

    // A colliding adapter cannot claim the hidden SDK name after restore.
    let mut collision = spec();
    collision.api_path = vec!["jobs".into(), "start".into()];
    collision.tool_name = "demo_start".into();
    let mut disk = Disk::with_spec(dir.path(), collision);
    capabilities::register_builtin_capabilities(disk.mgr.catalog());
    disk.key.disabled_namespaces = vec!["background.start".into()];
    for name in ["jobs/start", "tools/jobs/start"] {
        assert!(disk.run(describe(name)).await.is_error);
    }
    let hidden = disk
        .run(eval(
            r#"
        (and (= (capabilities/describe "jobs/start") cant/null)
             (= (capabilities/describe "background.start") cant/null)
             (= 0 (length (capabilities/list :namespace "jobs/start"))))
    "#,
        ))
        .await;
    assert_eq!(envelope(&hidden)["preview"], "true");
    let stale = disk.run(eval("(old-start [])")).await;
    assert!(
        stale.is_error && stale.text.contains("retired binding"),
        "{}",
        stale.text
    );
    assert!(disk.calls.is_empty());
    disk.close().await;
}

#[tokio::test]
async fn restores_mutated_closure_not_history_or_authority() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = Disk::open(dir.path());
    let first = a
        .run(eval(
            r#"(defn pair [x] (var n x) [(fn [] (set n (+ n 1))) (fn [] n)])
        (def [bump peek-n] (pair 0)) (def old tools/demo/read)
        (old {"once" 1}) (bump)"#,
        ))
        .await;
    assert_eq!(envelope(&first)["preview"], "1");
    assert_eq!(a.calls, [json!({"once":1})]);
    let error = a.run(eval("(bump) (error \"halt\")")).await;
    assert_eq!(error.status, "error");
    assert!(error.text.contains("halt") && !error.text.contains("Warning:"));
    a.mgr.adapters().detach(&a.session);
    let inspect = a
        .run(serde_json::from_value(json!({"op":"inspect"})).unwrap())
        .await;
    assert!(
        !inspect.is_error && inspect.submission_id.is_none(),
        "{}",
        inspect.text
    );
    a.close().await;
    let mut b = Disk::open(dir.path());
    assert!(
        b.run(ReplRequest::History {
            id: Some(1),
            offset: None,
            limit: None
        })
        .await
        .is_error
    );
    assert!(!b.mgr.list_workspaces().await[0].active);
    let check = b
        .run(eval("[(peek-n) (length (results/list)) (bump)]"))
        .await;
    assert_eq!(envelope(&check)["preview"], "(2 0 3)");
    assert!(check.text.contains("Restored Janet definitions"));
    assert_ne!(first.workspace_id, check.workspace_id);
    assert_eq!(check.submission_id, Some(3));
    let stale = b.run(eval("(old {})")).await;
    assert!(
        stale.is_error && stale.text.contains("retired binding"),
        "{}",
        stale.text
    );
    assert!(b.calls.is_empty());
    let fresh = b.run(eval("(tools/demo/read {})")).await;
    assert_eq!(envelope(&fresh)["preview"], "{}");
    assert_eq!(b.calls, [json!({})]);
    b.close().await;

    // A fresh registration cannot take over a previously reserved spelling
    // with a different argument contract, even after a complete shutdown.
    let mut changed = spec();
    changed.params_schema = json!({"type":"object","additionalProperties":false});
    let mut c = Disk::with_spec(dir.path(), changed);
    let denied = c.run(eval("(tools/demo/read {})")).await;
    assert_eq!(denied.status, "error", "{}", denied.text);
    assert!(c.calls.is_empty());
    c.close().await;
}

#[tokio::test]
async fn refusal_is_volatile_until_repaired_or_reset() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = Disk::open(dir.path());
    let unserializable = r#"(var data (peg/compile '(* "a" "b"))) 7"#;
    let refused = a.run(eval(unserializable)).await;
    assert_eq!(envelope(&refused)["preview"], "7");
    assert!(refused.text.contains("live only"));
    let repair = a.run(eval("(def size 100000) (set data nil) size")).await;
    assert_eq!(envelope(&repair)["preview"], "100000");
    assert!(!repair.text.contains("Warning:"));
    a.close().await;
    let mut b = Disk::open(dir.path());
    assert_eq!(envelope(&b.run(eval("size")).await)["preview"], "100000");
    assert!(b
        .run(eval(r#"(set data (peg/compile '(* "a" "b"))) 8"#))
        .await
        .text
        .contains("live only"));
    b.close().await;
    let mut c = Disk::open(dir.path());
    for _ in 0..2 {
        assert_eq!(c.run(eval("(tools/demo/read {})")).await.status, "lost");
    }
    assert!(c.calls.is_empty());
    let reset = c.run(ReplRequest::Reset).await;
    assert_eq!(reset.generation, 2);
    assert!(!reset.is_error && !reset.text.contains("Warning:"));
    let next = c.run(eval("1")).await;
    assert_eq!(next.submission_id, Some(1));
    assert_eq!(next.generation, 1);
    assert_ne!(reset.workspace_id, next.workspace_id);
    c.close().await;
}

#[tokio::test]
async fn cancellation_after_dispatch_fences_the_previous_image() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = Disk::open(dir.path());
    assert_eq!(
        envelope(&a.run(eval("(def before 2) before")).await)["preview"],
        "2"
    );
    {
        let call = a.mgr.run(a.key.clone(), eval("(tools/demo/read {})"));
        tokio::pin!(call);
        tokio::select! {
            reply = &mut call => panic!("no synthetic invocation: {}", reply.unwrap().text),
            msg = a.rx.recv() => assert!(matches!(msg, Some(cant_protocol::daemon::WsServerFrame::InvokeCapability { .. }))),
        }
        // Cancel after the external effect was accepted, before returning it.
    }
    assert_eq!(a.run(eval("before")).await.status, "lost");
    a.close().await;
    let mut b = Disk::open(dir.path());
    assert_eq!(b.run(eval("(tools/demo/read {})")).await.status, "lost");
    assert!(b.calls.is_empty());
    assert_eq!(b.run(ReplRequest::Close).await.status, "ok");
    assert_eq!(b.run(eval("3")).await.submission_id, Some(1));
    b.close().await;
}

#[tokio::test]
async fn queued_operations_cannot_follow_reset_into_the_new_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let mut d = Disk::open(dir.path());
    {
        let call = d.mgr.run(d.key.clone(), eval("(tools/demo/read {})"));
        tokio::pin!(call);
        let msg = tokio::select! {
            reply = &mut call => panic!("no synthetic invocation: {}", reply.unwrap().text),
            msg = d.rx.recv() => msg.unwrap(),
        };
        let cant_protocol::daemon::WsServerFrame::InvokeCapability { call_id, .. } = msg else {
            panic!()
        };
        let reset = d.mgr.run(d.key.clone(), ReplRequest::Reset);
        let stale = d.mgr.run(d.key.clone(), eval("(tools/demo/read {})"));
        let history = d.mgr.run(
            d.key.clone(),
            ReplRequest::History {
                id: None,
                offset: None,
                limit: None,
            },
        );
        let close = d.mgr.run(d.key.clone(), ReplRequest::Close);
        let again = d.mgr.run(d.key.clone(), ReplRequest::Reset);
        tokio::pin!(reset, stale, history, close, again);
        // First poll in order behind the suspended effect. No timing sleeps.
        tokio::select! {
            biased;
            _ = &mut reset => panic!("reset overtook call"),
            _ = &mut stale => panic!("eval overtook call"),
            _ = &mut history => panic!("history overtook call"),
            _ = &mut close => panic!("close overtook call"),
            _ = &mut again => panic!("second reset overtook call"),
            _ = std::future::ready(()) => (),
        }
        d.session
            .resolve_result(&call_id, true, Some(json!({})), None);
        let (call, reset, stale, history, close, again) = timeout(Duration::from_secs(10), async {
            tokio::join!(call, reset, stale, history, close, again)
        })
        .await
        .unwrap();
        assert!(!call.unwrap().is_error);
        assert_eq!(reset.unwrap().generation, 2);
        for old in [stale, history, close, again] {
            assert!(old.is_err());
        }
    }
    assert!(d.mgr.list_workspaces().await.is_empty());
    assert_eq!(d.run(eval("1")).await.submission_id, Some(1));
    d.close().await;
}

#[tokio::test]
async fn multimegabyte_and_80k_node_workspace_survives_cold_restore() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = Disk::open(dir.path());
    let seed = a
        .run(eval(
            r#"(def big_str (string/repeat "m" 2500000))
               (def big_nested (map (fn [i] {:i i :pair [i (+ i 1)]}) (range 25000)))
               [(length big_str) (length big_nested)]"#,
        ))
        .await;
    assert_eq!(envelope(&seed)["preview"], "(2500000 25000)");
    assert!(!seed.text.contains("Warning:"), "{}", seed.text);
    assert!(!seed.text.contains("live-only"), "{}", seed.text);
    a.close().await;

    let mut b = Disk::open(dir.path());
    let check = b
        .run(eval(
            "[(length big_str) (length big_nested) (get-in big_nested [24999 :pair])]",
        ))
        .await;
    assert_eq!(envelope(&check)["preview"], "(2500000 25000 (24999 25000))");
    assert!(!check.text.contains("Warning:"), "{}", check.text);
    b.close().await;
}

#[tokio::test]
async fn attributed_live_only_warnings_are_transition_only_and_report_stats() {
    let dir = tempfile::tempdir().unwrap();
    let mut d = Disk::open(dir.path());

    // Eval 1: durable -> live_only (unsupported value) emits ONE warning naming binding & detail.
    let e1 = d
        .run(eval(r#"(def my_peg (peg/compile '(* "a" "b"))) 1"#))
        .await;
    assert_eq!(envelope(&e1)["preview"], "1");
    assert!(
        e1.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        e1.text
    );
    assert!(
        e1.text.contains("Warning: this workspace is live only"),
        "{}",
        e1.text
    );
    assert!(e1.text.contains("my_peg"), "{}", e1.text);
    assert!(e1.text.contains("core/peg"), "{}", e1.text);
    assert!(e1.text.contains("(def my_peg nil)"), "{}", e1.text);

    // Eval 2 with the SAME reason omits the warning block completely and keeps the live-only pill.
    let e2 = d.run(eval("(+ 1 2)")).await;
    assert_eq!(envelope(&e2)["preview"], "3");
    assert!(
        e2.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        e2.text
    );
    assert!(!e2.text.contains("Warning:"), "{}", e2.text);
    // History (list, existing id, missing id) shows compact live-only pill without warning spam.
    let h_list = d
        .run(ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(
        h_list.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        h_list.text
    );
    assert!(!h_list.text.contains("Warning:"), "{}", h_list.text);
    let h_one = d
        .run(ReplRequest::History {
            id: Some(1),
            offset: None,
            limit: None,
        })
        .await;
    assert!(
        h_one.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        h_one.text
    );
    let h_miss = d
        .run(ReplRequest::History {
            id: Some(999),
            offset: None,
            limit: None,
        })
        .await;
    assert!(
        h_miss.text.lines().next().unwrap().contains(" · live-only"),
        "{}",
        h_miss.text
    );

    // WorkspaceSummary (backing workspace/stats) reflects live_only durability and approx_bytes.
    let live_summary = d.mgr.list_workspaces().await;
    assert_eq!(live_summary.len(), 1);
    assert_eq!(live_summary[0].durability.as_deref(), Some("live_only"));
    assert!(live_summary[0].approx_bytes.is_some());

    // Eval 3: reason changes (different offending binding & detail) -> emits once for new reason.
    let e3 = d
        .run(eval("(def my_peg nil) (def my_nan (/ 0.0 0.0)) 3"))
        .await;
    assert!(
        e3.text.contains("Warning: this workspace is live only"),
        "{}",
        e3.text
    );
    assert!(e3.text.contains("my_nan"), "{}", e3.text);
    assert!(e3.text.contains("non-finite"), "{}", e3.text);

    // Eval 4: clear offending binding -> live_only -> durable emits ONE recovery confirmation.
    let e4 = d.run(eval("(def my_nan nil) 4")).await;
    assert!(
        !e4.text.lines().next().unwrap().contains("live-only"),
        "{}",
        e4.text
    );
    assert!(!e4.text.contains("Warning:"), "{}", e4.text);
    assert!(
        e4.text.contains("Workspace durability restored."),
        "{}",
        e4.text
    );

    // Eval 5: stays durable -> no warning, no recovery line, no live-only pill.
    let e5 = d.run(eval("5")).await;
    assert!(!e5.text.contains("live-only"), "{}", e5.text);
    assert!(!e5.text.contains("Warning:"), "{}", e5.text);
    assert!(
        !e5.text.contains("Workspace durability restored."),
        "{}",
        e5.text
    );
    let h_clean = d
        .run(ReplRequest::History {
            id: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(!h_clean.text.contains("live-only"), "{}", h_clean.text);
    let durable_summary = d.mgr.list_workspaces().await;
    assert_eq!(durable_summary[0].durability.as_deref(), Some("durable"));
    assert!(durable_summary[0].approx_bytes.unwrap_or(0) > 0);

    // Also verify LimitBytes attributes the largest offending binding.
    let e6 = d
        .run(eval(r#"(def huge_blob (string/repeat "x" 68000000)) 6"#))
        .await;
    assert!(
        e6.text.contains("Warning: this workspace is live only"),
        "{}",
        e6.text
    );
    assert!(e6.text.contains("huge_blob"), "{}", e6.text);
    let e7 = d.run(eval("(def huge_blob nil) 7")).await;
    assert!(
        e7.text.contains("Workspace durability restored."),
        "{}",
        e7.text
    );
    d.close().await;
}

#[tokio::test]
async fn readonly_metadata_ops_skip_checkpoint_writes() {
    let temp = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let root = temp.path().canonicalize().unwrap();
    let mut d = Disk::open(&root);
    let seed = d
        .run(eval(
            r#"(def payload (string/repeat "k" 4096)) (def answer 42) answer"#,
        ))
        .await;
    assert_eq!(envelope(&seed)["preview"], "42");
    d.mgr.store().flush();

    let db_path = root.join("state/cant.db");
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute("ATTACH DATABASE ?1 AS fixture", [db_path.to_str().unwrap()])
        .unwrap();
    let counters = || -> (u64, u64) {
        db.query_row(
            "SELECT revision, attempt FROM fixture.repl_checkpoints",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let before = counters();
    assert_eq!(before.1, 1);

    let insp_all = d
        .run(ReplRequest::Inspect {
            name: None,
            origin: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(!insp_all.is_error, "{}", insp_all.text);
    let insp_one = d
        .run(ReplRequest::Inspect {
            name: Some("payload".into()),
            origin: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(!insp_one.is_error, "{}", insp_one.text);
    assert!(
        insp_one.raw_value.as_ref().unwrap()["approxBytes"]
            .as_u64()
            .unwrap()
            >= 4096
    );
    let srch = d
        .run(ReplRequest::Search {
            query: Some("answer".into()),
            origin: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(!srch.is_error, "{}", srch.text);
    let desc = d
        .run(ReplRequest::Describe {
            name: "answer".into(),
        })
        .await;
    assert!(!desc.is_error, "{}", desc.text);
    d.mgr.store().flush();

    // Zero begin()/finish() writes across inspect, search, and describe.
    assert_eq!(counters(), before);

    // Subsequent eval stays cleanly synchronized on the image socket and increments attempt by 1.
    let next = d.run(eval("(+ answer 1)")).await;
    assert_eq!(envelope(&next)["preview"], "43");
    d.mgr.store().flush();
    let after = counters();
    assert_eq!(after.1, before.1 + 1);
    d.close().await;
}

#[tokio::test]
async fn readonly_metadata_op_respects_drain_ticket_gate() {
    let dir = tempfile::tempdir().unwrap();
    let mut d = Disk::open(dir.path());
    assert_eq!(
        envelope(&d.run(eval("(def answer 42) answer")).await)["preview"],
        "42"
    );
    {
        let call = d.mgr.run(d.key.clone(), eval("(tools/demo/read {})"));
        tokio::pin!(call);
        let msg = tokio::select! {
            _ = &mut call => panic!("call finished before capability reply"),
            msg = timeout(Duration::from_secs(10), d.rx.recv()) => msg.unwrap().unwrap(),
        };
        let cant_protocol::daemon::WsServerFrame::InvokeCapability { call_id, .. } = msg else {
            panic!()
        };
        // Queue inspect while eval holds the workspace lock so select_janet admits it first.
        let inspect = d.mgr.run(
            d.key.clone(),
            ReplRequest::Inspect {
                name: Some("answer".into()),
                origin: None,
                offset: None,
                limit: None,
            },
        );
        tokio::pin!(inspect);
        tokio::select! {
            biased;
            _ = &mut inspect => panic!("inspect overtook suspended eval"),
            _ = std::future::ready(()) => (),
        }
        // Transition SessionManager out of Running before inspect reaches execute().
        d.mgr.sessions().shutdown_all();
        d.session
            .resolve_result(&call_id, true, Some(json!({})), None);
        let (call_res, inspect_res) = timeout(Duration::from_secs(10), async {
            tokio::join!(call, inspect)
        })
        .await
        .unwrap();
        assert!(!call_res.unwrap().is_error);
        let inspect_reply = inspect_res.unwrap();
        assert!(inspect_reply.is_error, "{}", inspect_reply.text);
        assert_eq!(inspect_reply.status, "lost", "{}", inspect_reply.text);
    }
    d.close().await;
}

#[tokio::test]
async fn rebuilt_runner_restores_same_abi_and_tamper_requires_op_reset() {
    use cant_host::runner_process::RunnerExecutable;
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let dir = tempfile::tempdir().unwrap();
    let worker_a = dir.path().join("runner-a");
    let worker_b = dir.path().join("runner-b");
    let raw = fs::read(WORKER).unwrap();
    for (path, extra) in [(&worker_a, false), (&worker_b, true)] {
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(path)
            .unwrap();
        f.write_all(&raw).unwrap();
        if extra {
            // Append a trailing NUL byte so the ELF still executes cleanly with
            // the same Janet ABI while producing a distinct SHA-256 executable digest.
            f.write_all(&[0]).unwrap();
        }
    }

    let lang_a = JanetLanguage::with_runner(RunnerExecutable::pin_janet(&worker_a, None).unwrap());
    let mut a = Disk::with_spec_for(dir.path(), spec(), SID, lang_a);
    assert_eq!(
        envelope(&a.run(eval("(def old-answer 42) old-answer")).await)["preview"],
        "42"
    );
    a.close().await;

    // 1) Rebuilt runner with identical ABI restores live Janet definitions cleanly.
    let lang_b = JanetLanguage::with_runner(RunnerExecutable::pin_janet(&worker_b, None).unwrap());
    let mut b = Disk::with_spec_for(dir.path(), spec(), SID, lang_b);
    let restored = b.run(eval("(+ old-answer 1)")).await;
    assert!(!restored.is_error, "{}", restored.text);
    assert_eq!(restored.status, "ok", "{}", restored.text);
    assert_eq!(envelope(&restored)["preview"], "43");
    b.close().await;

    // 2) Clean HMAC-valid checkpoint under an upgraded builtin catalog starts
    // fresh automatically without requiring op="reset".
    let lang_c = JanetLanguage::with_runner(RunnerExecutable::pin_janet(&worker_b, None).unwrap());
    let mut c = Disk::with_spec_for(dir.path(), spec(), SID, lang_c);
    cant_host::capabilities::files::register(c.mgr.catalog());
    let upgraded = c.run(eval("(+ 20 22)")).await;
    assert!(!upgraded.is_error, "{}", upgraded.text);
    assert_eq!(upgraded.status, "ok", "{}", upgraded.text);
    assert_eq!(envelope(&upgraded)["preview"], "42");
    assert!(
        upgraded
            .text
            .contains("Cant upgraded; started a fresh REPL workspace — earlier bindings cleared"),
        "{}",
        upgraded.text
    );
    assert_eq!(c.run(eval("old-answer")).await.status, "error");
    c.close().await;

    // 3) Tampered HMAC tag still fails closed with status="lost", guides to
    // op="reset", and recovers only after an explicit reset.
    let db_path = dir.path().join("state/cant.db");
    let db = cant_host::store::schema::open_in_memory().unwrap();
    db.execute("ATTACH DATABASE ?1 AS fixture", [db_path.to_str().unwrap()])
        .unwrap();
    db.execute("UPDATE fixture.repl_checkpoints SET tag = zeroblob(32)", [])
        .unwrap();
    drop(db);

    let lang_d = JanetLanguage::with_runner(RunnerExecutable::pin_janet(&worker_b, None).unwrap());
    let mut d = Disk::with_spec_for(dir.path(), spec(), SID, lang_d);
    for code in ["(tools/demo/read {})", "(+ 1 2)"] {
        let lost = d.run(eval(code)).await;
        assert!(lost.is_error, "{}", lost.text);
        assert_eq!(lost.status, "lost", "{}", lost.text);
        assert!(
            lost.text.contains("Invalid or incompatible checkpoint"),
            "{}",
            lost.text
        );
        assert!(lost.text.contains("op=\"reset\""), "{}", lost.text);
    }
    assert!(d.calls.is_empty());

    let reset = d.run(ReplRequest::Reset).await;
    assert!(!reset.is_error, "{}", reset.text);
    assert_eq!(reset.status, "ok", "{}", reset.text);

    let fresh = d.run(eval("(+ 20 22)")).await;
    assert!(!fresh.is_error, "{}", fresh.text);
    assert_eq!(fresh.status, "ok", "{}", fresh.text);
    assert_eq!(envelope(&fresh)["preview"], "42");
    assert_eq!((fresh.generation, fresh.submission_id), (1, Some(1)));
    assert_ne!(fresh.workspace_id, reset.workspace_id);
    d.close().await;
}
