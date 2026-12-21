//! Opt-in integration only. No trace wrapper, production socket or real session.
use super::*;
use cant_host::config::PersistenceConfig;
use std::path::Path;

#[path = "durable/finish.rs"]
mod finish;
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
    rx: mpsc::Receiver<DaemonResponse>,
    calls: Vec<Value>,
    on_call: fn(&Value),
}

fn eval(code: &str) -> ReplRequest {
    ReplRequest::Eval {
        code: code.into(),
        inputs: Default::default(),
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
        .with_janet_checkpoints()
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
                    let DaemonResponse::InvokeCapability { call_id, tool_name, args, .. } = msg else {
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
    let large = "(var data (range 100000)) 7";
    let refused = a.run(eval(large)).await;
    assert_eq!(envelope(&refused)["preview"], "7");
    assert!(refused.text.contains("live only"));
    let repair = a
        .run(eval("(def size (length data)) (set data nil) size"))
        .await;
    assert_eq!(envelope(&repair)["preview"], "100000");
    assert!(!repair.text.contains("Warning:"));
    a.close().await;
    let mut b = Disk::open(dir.path());
    assert_eq!(envelope(&b.run(eval("size")).await)["preview"], "100000");
    assert!(b
        .run(eval("(set data (range 100000)) 8"))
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
            msg = a.rx.recv() => assert!(matches!(msg, Some(DaemonResponse::InvokeCapability { .. }))),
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
        let DaemonResponse::InvokeCapability { call_id, .. } = msg else {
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
