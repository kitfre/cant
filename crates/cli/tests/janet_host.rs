//! Real isolated host + worker, temporary catalog and synthetic adapter. No daemon.
use cant_host::{
    adapter::{AdapterHub, AdapterSession},
    capabilities,
    capability::{CallContext, Capability, CapabilityCatalog, CapabilityError, CapabilityMeta},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    language::GuestLanguage,
    repl::ReplManager,
    store::StateStore,
};
use cant_lang_janet::JanetLanguage;
use cant_protocol::{
    daemon::{AdapterScope, ExternalCapabilitySpec, ReplRequest, ReplToolResponse, WorkspaceKey},
    runner::{ChildMessage, HostCallRequest, DEFAULT_MAX_PROTOCOL_BYTES, MAX_INPUTS_BYTES},
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::fs::{symlink, PermissionsExt},
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};

#[path = "janet_host/compute.rs"]
mod compute;
#[path = "janet_host/durable.rs"]
mod durable;
#[path = "janet_host/images.rs"]
mod images;
#[path = "janet_host/mounts.rs"]
mod mounts;

const WORKER: &str = env!("CARGO_BIN_EXE_cant-janet-runner");
const FILE: &str = "north\nsouth";
const SID: &str = "demo-session";

fn reader() -> Arc<dyn Capability> {
    let catalog = CapabilityCatalog::new();
    capabilities::files::register(&catalog);
    catalog
        .get_by_api_path(&["files".into(), "read".into()])
        .unwrap()
}

struct Counted {
    inner: Arc<dyn Capability>,
    count: Arc<AtomicUsize>,
    capture: Mutex<Option<oneshot::Sender<CallContext>>>,
}

#[async_trait::async_trait]
impl Capability for Counted {
    fn meta(&self) -> &CapabilityMeta {
        self.inner.meta()
    }
    async fn call(&self, ctx: &CallContext, args: Value) -> Result<Value, CapabilityError> {
        self.count.fetch_add(1, SeqCst);
        if let Some(tx) = self.capture.lock().unwrap().take() {
            assert!(tx.send(ctx.clone()).is_ok());
        }
        self.inner.call(ctx, args).await
    }
}

fn spec() -> ExternalCapabilitySpec {
    ExternalCapabilitySpec {
        api_path: vec!["demo".into(), "read".into()],
        tool_name: "demo.read".into(),
        description: "Echo a demo object.".into(),
        params_schema: json!({"type":"object"}),
        result_schema: json!({}),
        positional: None,
    }
}

struct Gate {
    dir: tempfile::TempDir,
    mgr: ReplManager,
    hub: Arc<AdapterHub>,
    session: Arc<AdapterSession>,
    rx: mpsc::Receiver<cant_protocol::daemon::WsServerFrame>,
    reads: Arc<AtomicUsize>,
    enqueued: Vec<Value>,
}

impl Gate {
    fn start() -> (Self, oneshot::Receiver<CallContext>) {
        Self::with_catalog(CapabilityCatalog::new())
    }

    fn with_catalog(catalog: CapabilityCatalog) -> (Self, oneshot::Receiver<CallContext>) {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("index.txt"), FILE).unwrap();
        // Copy every frame *before* forwarding it. Neither paths nor guest data
        // are interpolated as shell text, and the worker has no trace option.
        let wrapper = dir.path().join("trace");
        symlink(WORKER, dir.path().join("worker")).unwrap();
        fs::write(
            &wrapper,
            r#"#!/bin/sh
set -eu
dir=${0%/*}
"$dir/worker" | while IFS= read -r frame; do
    printf '%s\n' "$frame" >> "$dir/frames"
    printf '%s\n' "$frame"
done
"#,
        )
        .unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
        let catalog = Arc::new(catalog);
        let reads = Arc::new(AtomicUsize::new(0));
        let (capture, ctx) = oneshot::channel();
        catalog.register(Arc::new(Counted {
            inner: reader(),
            count: reads.clone(),
            capture: Mutex::new(Some(capture)),
        }));
        let hub = Arc::new(AdapterHub::new());
        let (tx, rx) = mpsc::channel(4);
        let (session, rejected) = hub.attach(
            "demo-adapter".into(),
            SID.into(),
            AdapterScope::Session,
            false,
            None,
            vec![spec()],
            tx,
        );
        assert!(rejected.is_empty());
        let mgr = ReplManager::with_store(
            Arc::new(JanetLanguage::new(wrapper)),
            catalog,
            hub.clone(),
            Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
            Arc::new(StateStore::in_memory()),
        );
        (
            Self {
                dir,
                mgr,
                hub,
                session,
                rx,
                reads,
                enqueued: vec![],
            },
            ctx,
        )
    }

    fn trace(&self) -> Vec<ChildMessage> {
        fs::read_to_string(self.dir.path().join("frames"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn calls(&self) -> Vec<(String, Value)> {
        self.trace()
            .into_iter()
            .filter_map(|frame| match frame {
                ChildMessage::ToolCall {
                    request: HostCallRequest::Path { path, args },
                    ..
                } => Some((path.join("/"), args)),
                ChildMessage::ToolCall { .. } => panic!("unexpected non-path call"),
                _ => None,
            })
            .collect()
    }

    fn counts(&mut self, reads: usize, enqueues: usize) {
        assert_eq!(self.calls().len(), reads + enqueues);
        assert_eq!(self.reads.load(SeqCst), reads);
        assert_eq!(self.enqueued.len(), enqueues);
        assert!(matches!(
            self.rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    async fn run(&mut self, req: ReplRequest) -> ReplToolResponse {
        let key = WorkspaceKey {
            session_id: SID.into(),
            cwd: self.dir.path().to_str().unwrap().into(),
            language: "janet".into(),
            disabled_namespaces: vec![],
            worker_driver: "demo".into(),
            env: Default::default(),
        };
        let run = self.mgr.run(key, req);
        tokio::pin!(run);
        loop {
            tokio::select! {
                result = &mut run => {
                    let reply = result.unwrap();
                    assert_eq!(reply.generation, 1, "{}", reply.text);
                    return reply;
                }
                Some(msg) = self.rx.recv() => {
                    let cant_protocol::daemon::WsServerFrame::InvokeCapability { caller_session_id, call_id, tool_name, args } = msg else { panic!("unexpected adapter message") };
                    assert_eq!(caller_session_id.as_deref(), Some(SID));
                    assert_eq!(tool_name, "demo.read");
                    self.enqueued.push(args.clone());
                    match args["reply"].as_str() {
                        Some("null") => self.session.resolve_result(&call_id, true, Some(Value::Null), None),
                        Some("error") => self.session.resolve_result(&call_id, false, None, Some("demo failure".into())),
                        _ => self.session.resolve_result(&call_id, true, Some(args), None),
                    }
                }
            }
        }
    }

    async fn eval(&mut self, code: &str) -> ReplToolResponse {
        self.run(ReplRequest::Eval {
            code: code.into(),
            inputs: Default::default(),
            tool_summary: None,
        })
        .await
    }
    async fn ok(&mut self, code: &str) -> String {
        envelope(&self.eval(code).await)["preview"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    async fn denied(&mut self, code: &str, reason: &str) {
        let reply = self.eval(code).await;
        assert!(
            reply.is_error && reply.status == "error" && reply.text.contains(reason),
            "{code}: {}",
            reply.text
        );
    }
    async fn meta(&mut self, request: Value) -> Value {
        let reply = self.run(serde_json::from_value(request).unwrap()).await;
        assert!(
            !reply.is_error && reply.submission_id.is_none(),
            "{}",
            reply.text
        );
        let value = reply.raw_value.unwrap();
        let body = value.to_string();
        // The real host must render the entire page, not append a clipping hint.
        assert!(body.len() <= 32 * 1024 && reply.text.ends_with(&body));
        value
    }
}

fn envelope(reply: &ReplToolResponse) -> &Value {
    assert!(!reply.is_error, "{}", reply.text);
    let value = reply.raw_value.as_ref().unwrap();
    assert_eq!(value["kind"], "janet");
    assert!(
        value["type"].is_string()
            && value["truncated"].is_boolean()
            && value["retained"].is_boolean()
    );
    let preview = value["preview"].as_str().unwrap();
    assert!(preview.len() <= 32 * 1024 && reply.text.contains(&format!("⇒ {preview}")));
    assert!(value.as_object().unwrap().keys().all(|k| matches!(
        k.as_str(),
        "kind" | "type" | "preview" | "truncated" | "retained" | "resultHint" | "retentionReason"
    )));
    value
}

fn clean(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

async fn host_gate() {
    let (mut g, capture) = Gate::start();
    let (info, _) = g.mgr.tool_info("janet", &[], Some(SID)).await.unwrap();
    let desc = g.meta(json!({"op":"describe","name":"files/read"})).await;
    assert_eq!(
        g.meta(json!({"op":"search","query":"files/"})).await["items"],
        json!([desc])
    );
    let doc = desc["doc"].as_str().unwrap();
    let signature = desc["signature"].as_str().unwrap();
    assert!(signature.contains("FileRead") && signature.contains(":limit"));
    assert!(doc.starts_with(signature) && info.contains(signature));
    let exact = g.eval("(doc files/read)").await;
    assert!(
        !exact.is_error && clean(&exact.text).contains(&clean(doc)),
        "{} != {doc}",
        exact.text
    );
    let find = g.eval("(doc \"files/\")").await;
    assert!(
        !find.is_error && find.text.contains("files/read"),
        "{}",
        find.text
    );
    for tail in [
        ":limit",
        ":limit 1 :limit 2",
        ":limit 1 :limit nil",
        ":limit nil :limit 1",
        ":unknown 1",
        "\"limit\" 1",
        ":limit 0",
        ":limit 2001",
        ":offset 0",
    ] {
        g.denied(
            &format!("(files/read \"index.txt\" {tail})"),
            "ToolArgumentError",
        )
        .await;
    }
    g.denied(r#"(tools/demo/read {:a 1 "a" 2})"#, "ToolArgumentError")
        .await;
    g.denied("(tools/demo/read nil)", "ToolArgumentError").await;
    g.counts(0, 0);

    g.ok("(def page (files/read \"index.txt\" :limit 1))").await;
    assert_eq!(g.ok("(get (results/last) :text)").await, r#""north""#);
    assert_eq!(g.ok("(get page :next-offset)").await, "2");
    assert_eq!(g.ok("(get page :complete)").await, "false");
    assert_eq!(
        g.ok("(get page :sha256)").await,
        format!("\"{:x}\"", Sha256::digest(FILE))
    );
    g.counts(1, 0);
    let old = capture.await.unwrap();
    g.ok("(def whole (files/read \"index.txt\"))").await;
    assert_eq!(g.ok("(get whole :text)").await, format!("{FILE:?}"));
    assert_eq!(
        g.ok("(get whole :next-offset \"absent\")").await,
        r#""absent""#
    );
    assert_eq!(
        g.calls(),
        [
            ("files/read".into(), json!({"path":"index.txt","limit":1})),
            ("files/read".into(), json!({"path":"index.txt"}))
        ]
    );
    g.counts(2, 0);

    g.ok("(def saved tools/demo/read)").await;
    g.ok("(def captured ((fn [f] (fn [] (f {}))) tools/demo/read))")
        .await;
    let data =
        json!({"buildID":9_007_199_254_740_993_u64,"nextOffset":false,"items":[null,u64::MAX]});
    g.ok(r#"(saved {"buildID" (int/u64 "9007199254740993") "nextOffset" false "items" [cant/null (int/u64 "18446744073709551615")]})"#).await;
    assert_eq!(g.ok(r#"(def raw (results/last))
      [(= (get raw "buildID") (int/s64 "9007199254740993"))
      (get raw "nextOffset") (get raw :next-offset "absent")
      (= (get-in raw ["items" 0]) cant/null) (= (get-in raw ["items" 1]) (int/u64 "18446744073709551615"))]"#).await,
        r#"(true false "absent" true true)"#);
    assert_eq!(g.enqueued, [data]);
    assert_eq!(
        g.ok(r#"(= (saved {"reply" "null"}) cant/null)"#).await,
        "true"
    );
    let caught = g
        .ok(r#"(def [ok err] (protect (saved {"reply" "error"})))
        [ok (get err :binding) (get err :name) (get err :message)]"#)
        .await;
    assert_eq!(
        caught,
        r#"(false "tools/demo/read" "ExternalCapabilityError" "demo failure")"#
    );
    g.counts(2, 3);

    // Replace the registration *without* changing its spelling or schema.
    let [bound] = old.extra_capabilities.as_slice() else {
        panic!("expected one adapter")
    };
    assert_ne!(bound.incarnation(), 0);
    assert!(g.session.set_capabilities(vec![spec()]).is_empty());
    let current = g.hub.capabilities_for_session(SID);
    assert_eq!(bound.meta(), current[0].meta());
    assert_ne!(bound.incarnation(), current[0].incarnation());
    g.denied("(saved {})", "retired binding").await;
    g.denied("(captured)", "retired binding").await;
    g.counts(2, 3);
    // Exercise the actual host enqueue check with an already captured dispatch.
    let stale = timeout(Duration::from_secs(1), bound.call(&old, json!({})))
        .await
        .unwrap();
    assert!(matches!(stale, Err(CapabilityError::NotFound(_))));
    g.counts(2, 3);
    assert_eq!(g.ok("(tools/demo/read {})").await, "{}");
    g.counts(2, 4);
    for ((path, args), enqueued) in g.calls()[2..].iter().zip(&g.enqueued) {
        assert_eq!(path, "demo/read");
        assert_eq!(args, enqueued);
    }
    g.ok("(def files/read 7)").await;
    let shadow = g.meta(json!({"op":"describe","name":"files/read"})).await;
    assert_eq!(shadow["origin"], "user");
    assert!(shadow.get("apiPath").is_none());
    assert_eq!(
        g.meta(json!({"op":"search","query":"files/"})).await["items"],
        json!([shadow])
    );
    g.counts(2, 4);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn real_host() {
    timeout(Duration::from_secs(20), host_gate()).await.unwrap();
}

#[tokio::test]
async fn discovery_follows_shadow_not_wrapper_identity() {
    let (mut g, _capture) = Gate::start();
    let name = "tools/demo/read";
    let prose = json!({"op":"search","query":"EcHo a deMo ObJeCt"});
    assert_eq!(
        g.meta(prose.clone()).await["items"][0]["apiPath"],
        "demo.read"
    );
    for origin in ["user", "all"] {
        let item = g
            .meta(json!({"op":"inspect","name":name,"origin":origin}))
            .await;
        assert_eq!(item["initialized"], origin == "all");
    }
    let setup = g
        .eval(
            r#"(def alias tools/demo/read)
(def tools/demo/read {:serial 1} alias)
(var visits 0)
(defn trigger [] (set visits 1) (print "called") (alias {}))
(def describe trigger)
(def bad :doc 1)
(def cycle @[])
(array/push cycle cycle)
42"#,
        )
        .await;
    assert!(!setup.is_error, "{}", setup.text);
    let missing = g
        .run(ReplRequest::Describe {
            name: "(trigger)".into(),
        })
        .await;
    assert!(
        missing.is_error
            && missing.submission_id.is_none()
            && missing.text.contains("Unknown binding")
    );
    assert_eq!(
        g.meta(json!({"op":"inspect","name":"(trigger)"})).await["kind"],
        "missing"
    );
    assert_eq!(
        g.meta(json!({"op":"describe","name":"bad"})).await["docInvalid"],
        true
    );
    assert_eq!(
        g.meta(json!({"op":"inspect","name":"cycle"})).await["preview"],
        "<array>"
    );
    for (i, active) in [true, false, true].into_iter().enumerate() {
        if i != 0 {
            assert!(g
                .session
                .set_capabilities(if active { vec![spec()] } else { vec![] })
                .is_empty());
        }
        let winner = g.meta(json!({"op":"describe","name":name})).await;
        assert_eq!(winner["origin"], "user");
        assert_eq!(winner["shadowsBuiltin"], active);
        assert!(winner.get("apiPath").is_none() && winner.get("provenance").is_none());
        assert_eq!(
            g.meta(json!({"op":"search","query":name})).await["items"],
            json!([winner])
        );
        let unmatched = g.meta(prose.clone()).await;
        assert_eq!(unmatched["total"], 0);
        assert_eq!(unmatched["docsTruncated"], true); // invalid user doc
    }
    let user = g.meta(json!({"op":"inspect"})).await;
    assert!(user["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["origin"] == "user"));
    assert_eq!(g.meta(json!({"op":"history"})).await["total"], 1);
    let after = g.eval("visits").await;
    assert_eq!(envelope(&after)["preview"], "0");
    assert_eq!(after.submission_id, Some(setup.submission_id.unwrap() + 1));
    g.denied("(tools/demo/read {})", "retired binding").await;
    g.denied("(alias {})", "retired binding").await;
    g.counts(0, 0);
    assert!(g.trace().iter().all(|frame| matches!(
        frame,
        ChildMessage::Ready { .. } | ChildMessage::Complete { .. }
    )));
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn discovery_sigma_is_context_independent() {
    let (mut g, _capture) = Gate::start();
    g.ok(r#"(def ΟΣ 1) (def Ος 2) (def Οσ 3)
(def a "ΟΣ" nil) (def b "Ος" nil) (def c "Οσ" nil)"#)
        .await;
    for query in ["Σ", "σ", "ς", "ΟΣ"] {
        let page = g
            .meta(json!({"op":"search","origin":"user","query":query}))
            .await;
        let names: Vec<_> = page["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, ["ΟΣ", "Ος", "Οσ", "a", "b", "c"], "{query}");
    }
    for (name, preview) in [("ΟΣ", "1"), ("Ος", "2"), ("Οσ", "3")] {
        let exact = g.meta(json!({"op":"inspect","name":name})).await;
        assert_eq!(exact["preview"], preview);
    }
    g.counts(0, 0);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn discovery_prefixes_and_byte_pages() {
    let (mut g, _capture) = Gate::start();
    let doc = format!("{}needle{}past-prefix", "a".repeat(3000), "b".repeat(6000));
    let mut forms = format!("(def giant \"{doc}\" :demo)\n");
    let names: Vec<_> = (0..53).map(|i| format!("page-{i:02}")).collect();
    for name in names.iter().rev() {
        forms.push_str(&format!("(def {name} \"{}\" nil)\n", "\\n".repeat(750)));
    }
    g.ok(&forms).await;
    for (q, count) in [("NeEdLe", 1), ("past-prefix", 0), ("not-present", 0)] {
        let result = g
            .meta(json!({"op":"search","origin":"user","query":q}))
            .await;
        assert_eq!(result["docsTruncated"], true);
        assert_eq!(result["total"], count);
        if count == 1 {
            let hit = &result["items"][0];
            assert_eq!(hit["name"], "giant");
            assert_eq!(hit["docTruncated"], true);
            assert_eq!(hit["doc"].as_str().unwrap().len(), 2048);
        }
    }
    let mut seen = Vec::new();
    loop {
        let result = g.meta(json!({"op":"search","query":"page-","origin":"user","offset":seen.len(),"limit":50})).await;
        assert_eq!(result["total"], names.len());
        let items = result["items"].as_array().unwrap();
        assert!(!items.is_empty() && items.len() < 50);
        seen.extend(
            items
                .iter()
                .map(|row| row["name"].as_str().unwrap().to_owned()),
        );
        if result["hasMore"] == false {
            assert!(result["nextOffset"].is_null());
            break;
        }
        assert_eq!(result["nextOffset"], seen.len());
    }
    assert_eq!(seen, names);
    let end = g.meta(json!({"op":"inspect","offset":usize::MAX})).await;
    assert_eq!(end["total"], 54);
    assert_eq!(end["hasMore"], false);
    assert_eq!(end["items"], json!([]));

    // An unrepresentable symbol must not silently disappear from totals.
    g.ok(&format!("(def {} 1)", "x".repeat(1025))).await;
    let limited = g
        .run(ReplRequest::Search {
            query: None,
            origin: None,
            offset: None,
            limit: None,
        })
        .await;
    assert!(
        limited.is_error
            && limited.text.contains("Discovery limit")
            && limited.submission_id.is_none()
    );
    assert_eq!(
        g.meta(json!({"op":"inspect","name":"giant"})).await["preview"],
        ":demo"
    );
    assert_eq!(g.ok("7").await, "7");
    g.counts(0, 0);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn full_catalog_search_is_complete_without_host_clipping() {
    let catalog = CapabilityCatalog::new();
    capabilities::register_builtin_capabilities(&catalog);
    let expected = catalog.metas().len() + 1; // plus the synthetic adapter
    let (mut g, _capture) = Gate::with_catalog(catalog);
    // The search index includes checked prose beyond the displayed prefix.
    let mut long = spec();
    long.description = format!("{}catalog-tail", "雪".repeat(900));
    assert!(g.session.set_capabilities(vec![long]).is_empty());
    let matched = g.meta(json!({"op":"search","query":"catalog-tail"})).await;
    assert_eq!(matched["items"][0]["docTruncated"], true);
    assert_ne!(matched["docsTruncated"], true);
    let mut offset = 0;
    let mut paths = std::collections::BTreeSet::new();
    loop {
        let result = g
            .meta(json!({"op":"search","query":"","offset":offset,"limit":50}))
            .await;
        let items = result["items"].as_array().unwrap();
        assert!(!items.is_empty());
        for row in items {
            if let Some(path) = row["apiPath"].as_str() {
                assert!(paths.insert(path.to_owned()));
            }
        }
        offset += items.len();
        if result["hasMore"] == false {
            assert_eq!(result["total"], offset);
            break;
        }
        assert_eq!(result["nextOffset"], offset);
    }
    assert_eq!(paths.len(), expected);
    println!("{offset} visible bindings; {expected} distinct catalog paths, no clipped host pages");
    assert!(paths.contains("files.read"));
    assert_eq!(
        g.meta(json!({"op":"inspect","name":"inputs"}))
            .await
            .get("preview"),
        None
    );
    assert_eq!(
        g.meta(json!({"op":"inspect","origin":"all"})).await["total"],
        offset
    );
    g.counts(0, 0);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn multi_form_files_and_literal_inputs() {
    let (mut g, _capture) = Gate::start();
    fs::write(g.dir.path().join("README.md"), "# Build\nA guide.\n# Run\n").unwrap();
    let code = r##"(doc "files/")
(doc files/read)
(def headings
  (->> (get (files/read "README.md" :limit 80) :text)
       (string/split "\n")
       (filter (partial string/has-prefix? "# "))))
(first headings)"##;
    let guide = g.eval(code).await;
    assert_eq!(envelope(&guide)["preview"], r##""# Build""##);
    let text = clean(&guide.text);
    let desc = g.meta(json!({"op":"describe","name":"files/read"})).await;
    let doc = clean(desc["doc"].as_str().unwrap());
    assert!(
        text.split_once(&doc).unwrap().0.contains("files/read"),
        "{text}"
    );
    assert_eq!(
        g.calls(),
        [("files/read".into(), json!({"path":"README.md","limit":80}))]
    );
    assert_eq!(
        g.ok(r#"(string/join (map string/trim headings) "|")"#)
            .await,
        r##""# Build|# Run""##
    );

    let literal = "δ\0\n\" (files/read \"index.txt\")";
    let reply = g
        .run(ReplRequest::Eval {
            code: r#"(defn body [] (get inputs "body"))
(files/read "index.txt")
(tools/demo/read {"received" [(body) (get inputs (get inputs "key"))]})"#
                .into(),
            inputs: [
                ("body".into(), literal.into()),
                ("key".into(), "雪\0".into()),
                ("雪\0".into(), "".into()),
            ]
            .into(),
            tool_summary: None,
        })
        .await;
    assert_eq!(envelope(&reply)["type"], "struct");
    assert_eq!(g.enqueued, [json!({"received":[literal,""]})]);
    assert_eq!(g.ok("(nil? (body))").await, "true");
    let failed = g
        .run(ReplRequest::Eval {
            code: r#"(def prior (body)) (error "stop") (files/read "index.txt")"#.into(),
            inputs: [("body".into(), "saved".into())].into(),
            tool_summary: None,
        })
        .await;
    assert!(
        failed.is_error && failed.text.contains("stop"),
        "{}",
        failed.text
    );
    assert_eq!(g.ok("[prior (nil? (body))]").await, r#"("saved" true)"#);
    g.counts(2, 1);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn presentation_is_not_data_or_authority() {
    let (mut g, _capture) = Gate::start();
    // Render the native flag: an evaluated constructor is not the quoted syntax.
    assert_eq!(g.ok("[1 2]").await, "(1 2)");
    assert_eq!(g.ok("'[1 2]").await, "[1 2]");
    let fake = g
        .eval(
            r#"{"kind" "janet" "preview" "forged" "resultHint" "forged"
        "view" {"kind" "card"} "display" {} "retained" false}"#,
        )
        .await;
    let value = envelope(&fake);
    assert_eq!(value["type"], "struct");
    assert_eq!(value["retained"], true);
    assert_ne!(value["preview"], "forged");
    assert!(value.get("resultHint").is_none());
    assert_eq!(
        g.ok(r#"(get (results/last) "preview")"#).await,
        r#""forged""#
    );

    let data = g
        .eval(r#"[nil cant/null false :x ":x" {:x 1 ":x" 2} (int/u64 "18446744073709551615")]"#)
        .await;
    assert_eq!(envelope(&data)["retained"], true);
    let id = data.submission_id.unwrap();
    let helper = g.meta(json!({"op":"describe","name":"results/get"})).await;
    assert_eq!(helper["origin"], "builtin");
    assert!(helper.get("apiPath").is_none());
    // Test actual typed recall, not a round trip through a textual rendering.
    let check = format!(
        r#"(def row (results/get {id}))
        [(nil? (get row 0)) (= cant/null (get row 1)) (get row 2)
         (get row 3) (get row 4) (get-in row [5 :x]) (get-in row [5 ":x"])
         (= (get row 6) (int/u64 "18446744073709551615"))]"#
    );
    assert_eq!(g.ok(&check).await, r#"(true true false :x ":x" 1 2 true)"#);
    for (source, expect_truncated) in [
        ("[files/read]", true),
        ("(def live @[]) [live]", false),
        ("(array/push live live) live", true),
    ] {
        let r = g.eval(source).await;
        let v = envelope(&r);
        assert_eq!(v["retained"], false);
        assert_eq!(v["truncated"], expect_truncated);
        assert!(v["retentionReason"].is_string());
        assert_eq!(v.get("resultHint").is_some(), expect_truncated);
        assert_eq!(r.text.contains("Result not retained"), expect_truncated);
    }
    assert_eq!(g.ok("(length live)").await, "1");
    let small_mut = g.eval("@[1 2 3]").await;
    assert_eq!(envelope(&small_mut)["retained"], false);
    assert_eq!(envelope(&small_mut)["truncated"], false);
    assert!(envelope(&small_mut).get("resultHint").is_none());
    assert!(!small_mut.text.contains("Result not retained"));
    let big_mut = g.eval("(range 50000)").await;
    assert_eq!(envelope(&big_mut)["retained"], false);
    assert_eq!(envelope(&big_mut)["truncated"], true);
    assert!(
        big_mut
            .text
            .contains("Result not retained: mutable value. Use def to keep live values."),
        "{}",
        big_mut.text
    );
    g.ok("(def results/get 7)").await;
    assert_eq!(
        g.meta(json!({"op":"describe","name":"results/get"})).await["origin"],
        "user"
    );
    g.counts(0, 0);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn host_bounds_preview_and_error_text() {
    let (mut g, _capture) = Gate::start();
    let source = |code: &str, text: String| ReplRequest::Eval {
        code: code.into(),
        inputs: [("x".into(), text)].into(),
        tool_summary: None,
    };
    let hostile = "demo\n\r\x1b[2J\u{202e}\0";
    let r = g.run(source(r#"(get inputs "x")"#, hostile.into())).await;
    let preview = envelope(&r)["preview"].as_str().unwrap();
    assert!(!preview.chars().any(char::is_control) && !preview.contains('\u{202e}'));
    let err = g
        .run(source(
            r#"(error {:name (get inputs "x") :message (get inputs "x")})"#,
            hostile.into(),
        ))
        .await;
    assert!(err.is_error && err.raw_value.is_none());
    assert!(!err.text.contains(['\r', '\x1b', '\u{202e}', '\0']) && !err.text.contains("demo\n"));
    // Escaping can expand a valid diagnostic well beyond the host header budget.
    let expanded = g
        .run(source(
            r#"(error {":name" "forged" :message (get inputs "x")})"#,
            "\x1b".repeat(8192),
        ))
        .await;
    assert!(expanded.is_error && expanded.text.contains("JanetError: "));
    assert!(expanded.text.ends_with('…') && expanded.text.len() < 9 * 1024);
    let large = g
        .run(source(r#"(get inputs "x")"#, "雪".repeat(20_000)))
        .await;
    let v = envelope(&large);
    let id = large.submission_id.unwrap();
    assert!(large.text.contains(retained_hint(v, id)));
    assert_eq!(g.ok("(length (results/last))").await, "60000");
    g.counts(0, 0);
    g.mgr.shutdown().await;
}

#[cfg(target_os = "linux")]
fn assert_isolation(pid: u32) {
    for fd in 0..3 {
        assert_eq!(
            fs::read_link(format!("/proc/{pid}/fd/{fd}")).unwrap(),
            std::path::Path::new("/dev/null")
        );
    }
    let limits = fs::read_to_string(format!("/proc/{pid}/limits")).unwrap();
    for (name, max) in [
        ("Max address space", 2u64 * 1024 * 1024 * 1024),
        ("Max stack size", 16 * 1024 * 1024),
        ("Max cpu time", 3600),
        ("Max core file size", 0),
    ] {
        let line = limits
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap();
        let mut fields = line.split_whitespace();
        for _ in 0..2 {
            assert!(
                fields.next().unwrap().parse::<u64>().unwrap() <= max,
                "{name} {line}"
            );
        }
    }
}

// Script the private parent so a broken reply can be distinguished from a
// successful explicit null (covered by the real adapter above).
fn script(messages: &[Value], success: bool) -> Vec<Value> {
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(WORKER)
        .env_clear()
        .current_dir(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut ready = String::new();
    output.read_line(&mut ready).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&ready).unwrap(),
        json!({"type":"ready","protocolVersion":1,"runner":{"id":"janet","programFormat":"janet","submissionIds":true,"additiveBindings":true,"mountedPreludes":true,"projectModules":true}})
    );
    #[cfg(target_os = "linux")]
    assert_isolation(child.id());
    let mut input = child.stdin.take().unwrap();
    // Consume each call before supplying its response (or simulating loss by
    // closing stdin). This also avoids filling both pipes on large transcripts.
    let mut frames = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(&line.unwrap()).unwrap());
    let mut replies = Vec::new();
    for msg in messages {
        input.write_all(format!("{msg}\n").as_bytes()).unwrap();
        loop {
            let frame = frames.next().expect("worker closed before replying");
            assert!(!success || frame["type"] != "fatal", "{}", frame["error"]);
            let console = frame["type"] == "console";
            replies.push(frame);
            if !console {
                break;
            }
        }
    }
    if success {
        writeln!(input, "{}", json!({"type":"shutdown"})).unwrap();
    }
    drop(input);
    replies.extend(frames);
    assert_eq!(child.wait().unwrap().success(), success, "{replies:?}");
    replies
}

fn execute(source: &str, with_reader: bool) -> Value {
    let metas = if with_reader {
        vec![reader().meta().clone()]
    } else {
        vec![]
    };
    projected(source, metas)
}

fn projected(source: &str, metas: Vec<CapabilityMeta>) -> Value {
    let paths: Vec<_> = metas.iter().map(|m| m.api_path.clone()).collect();
    // Only the synthetic external adapter has an incarnation; builtins use zero.
    let plan =
        JanetLanguage::new(WORKER.into()).project_live(metas, &[(spec().api_path, 1)].into());
    json!({"type":"execute","runId":"demo","program":{"format":"janet","source":source,"repl":{"op":"eval"}}, "inputs":{},"bindings":{"apiPaths":paths,"languageBindings":plan.descriptors()}})
}

fn numbered(mut run: Value, id: u64) -> Value {
    run["program"]["repl"]["submissionId"] = id.into();
    run
}

#[test]
fn submission_ids_are_attempts_not_ledger_positions() {
    for id in [6, 7] {
        let frames = script(
            &[
                numbered(execute(r#"(error "stop")"#, false), 7),
                numbered(workflow(START), id),
            ],
            false,
        );
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0]["ok"], false);
        assert_eq!(frames[1]["type"], "fatal"); // no ToolCall
    }
    let mut inspect = execute("", false);
    inspect["program"]["repl"] = json!({"op":"inspect"});
    let ledger = "[(nil? (results/get 7)) (nil? (results/last))\n        (length (results/list)) (get-in (results/list) [0 :id])]";
    let frames = script(
        &[
            numbered(execute("nil", false), 7),
            inspect,
            execute("42", false),
            numbered(execute("43", false), 0),
            numbered(execute("(results/get 8)", false), 9),
            numbered(execute("[{} @[]]", false), 10),
            numbered(execute(ledger, false), 11),
        ],
        true,
    );
    assert_eq!(frames.len(), 7);
    assert_eq!(
        frames[0]["value"],
        json!({"kind":"janet","type":"nil","preview":"nil","truncated":false,"retained":true})
    );
    assert_eq!(frames[1]["value"]["total"], 0);
    for i in [2, 3, 5] {
        assert_eq!(frames[i]["value"]["retained"], false);
    }
    assert_eq!(frames[4]["ok"], false);
    assert_eq!(frames[6]["value"]["preview"], "(true true 1 7)");
}

fn retained_hint(value: &Value, id: u64) -> &str {
    assert_eq!(value["truncated"], true);
    assert_eq!(value["retained"], true);
    let hint = value["resultHint"].as_str().unwrap();
    assert!(hint.contains(&format!("submission #{id}.")), "{hint}");
    assert!(
        hint.contains("built-in") && hint.contains("unshadowed") && hint.contains("results/get")
    );
    assert!(!hint.contains(['(', ')']));
    assert_eq!(hint.contains("int/u64"), id >= 1 << 53);
    assert_eq!(hint.contains("decimal string"), id >= 1 << 53);
    hint
}

#[test]
fn clipped_hint_is_not_code_when_a_tool_shadows_a_helper() {
    for (id, name) in [(1, "results/get"), (1 << 53, "int/u64")] {
        let source = format!(r#"(def {name} tools/demo/read) (get inputs "big")"#);
        let mut run = numbered(projected(&source, vec![spec().into()]), id);
        run["inputs"] = json!({"big": "x".repeat(40_000)});
        let mut describe = projected("", vec![spec().into()]);
        describe["program"]["repl"] = json!({"op":"describe", "name":name});
        let frames = script(&[run, describe], true);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0]["ok"], true);
        retained_hint(&frames[0]["value"], id);
        assert_eq!(frames[1]["value"]["origin"], "user");
        assert_eq!(frames[1]["value"]["shadowsBuiltin"], true);
    }
}

#[test]
fn malformed_argument_after_acceptance_fails_only_the_submission() {
    let source = r#"(room/get "room/demo") (room/get "\xff")"#;
    let frames = script(
        &[
            numbered(execute("7", false), 1),
            numbered(workflow(source), 2),
            answer(json!("accepted")),
            numbered(
                execute("[(results/last) (length (results/list))]", false),
                3,
            ),
        ],
        true,
    );
    assert_eq!(frames.len(), 4);
    expect_call(&frames[1], "1", ["room", "get"], json!({"key":"room/demo"}));
    assert_eq!(frames[2]["type"], "complete");
    assert_eq!(frames[2]["ok"], false);
    assert_eq!(frames[2]["error"]["name"], "JanetError");
    assert_eq!(frames[3]["ok"], true);
    assert_eq!(frames[3]["value"]["preview"], "(7 1)");
}

#[test]
fn clipped_completion_after_acceptance_is_not_replayed() {
    let id = u64::MAX - 1;
    let frames = script(
        &[
            numbered(workflow(r#"(room/get "room/demo")"#), id),
            answer(json!("x".repeat(100_000))),
            numbered(
                execute(
                    &format!(r#"(length (results/get (int/u64 "{id}")))"#),
                    false,
                ),
                u64::MAX,
            ),
        ],
        true,
    );
    assert_eq!(frames.len(), 3);
    expect_call(&frames[0], "1", ["room", "get"], json!({"key":"room/demo"}));
    let v = &frames[1]["value"];
    assert_eq!(frames[1]["ok"], true);
    assert!(v["preview"].as_str().unwrap().len() <= 32 * 1024);
    retained_hint(v, id);
    assert_eq!(frames[2]["value"]["preview"], "100000");
}

#[test]
fn oversized_result_does_not_fail_the_effect_or_evict_the_previous_slot() {
    // Tiny source and one accepted call; the shared final tuple expands beyond 4 MiB.
    let source = format!(
        r#"(def chunk (room/get "room/data")) [{}]"#,
        "chunk ".repeat(50)
    );
    let frames = script(
        &[
            numbered(execute("7", false), 1),
            numbered(workflow(&source), 2),
            answer(json!("x".repeat(100_000))),
            numbered(execute("(results/last)", false), 3),
        ],
        true,
    );
    assert_eq!(frames.len(), 4);
    expect_call(&frames[1], "1", ["room", "get"], json!({"key":"room/data"}));
    assert_eq!(frames[2]["ok"], true);
    let v = &frames[2]["value"];
    assert_eq!(v["truncated"], true);
    assert_eq!(v["retained"], false);
    assert!(v["resultHint"].as_str().unwrap().contains("Use def"));
    assert_eq!(frames[3]["value"]["preview"], "7");
}

#[test]
fn protocol_and_retirement() {
    let call = execute("(files/read \"index.txt\")", true);
    let mut invalid = call.clone();
    invalid["bindings"]["apiPaths"] = json!([]);
    let rejected = script(&[invalid], false);
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0]["type"], "fatal");

    for bad in [
        json!({"type":"tool_result","runId":"demo","callId":"1","ok":true}),
        json!({"type":"tool_result","runId":"demo","callId":"2","ok":true,"value":null}),
    ] {
        let replies = script(&[call.clone(), bad], false);
        assert_eq!(replies.len(), 2);
        assert_eq!(replies[0]["type"], "tool_call");
        assert_eq!(replies[1]["type"], "fatal");
    }
    let replies = script(
        &[
            execute("(def old files/read)", true),
            execute("1", false),
            execute("(old \"index.txt\")", true),
            call,
            json!({"type":"tool_result","runId":"demo","callId":"1","ok":true,"value":null}),
            execute("7", true),
        ],
        true,
    );
    assert_eq!(replies.len(), 6, "{replies:?}");
    assert_eq!(replies[2]["error"]["name"], "CapabilityNotFoundError");
    assert_eq!(replies[3]["type"], "tool_call");
    assert_eq!(replies[4]["error"]["name"], "ToolResultError");
    assert_eq!(replies[5]["value"]["preview"], "7");
}

// Real catalog metadata, scripted replies only. No room or adapter is contacted.
fn workflow(source: &str) -> Value {
    let catalog = CapabilityCatalog::new();
    capabilities::register_builtin_capabilities(&catalog);
    let metas = catalog
        .metas()
        .into_iter()
        .filter(|m| {
            matches!(
                m.api_path.join(".").as_str(),
                "room.get" | "room.set" | "background.start" | "jobs.tail"
            )
        })
        .collect();
    projected(source, metas)
}

fn answer(value: Value) -> Value {
    reply("1", value)
}

fn reply(id: &str, value: Value) -> Value {
    json!({"type":"tool_result","runId":"demo","callId":id,"ok":true,"value":value})
}

#[test]
fn parent_frame_limit_excludes_the_newline() {
    let run = workflow(r#"(do (room/get "room/demo") 7)"#);
    let n = DEFAULT_MAX_PROTOCOL_BYTES - answer(json!("")).to_string().len();
    for extra in [0, 1] {
        let result = answer(json!("x".repeat(n + extra)));
        assert_eq!(result.to_string().len(), DEFAULT_MAX_PROTOCOL_BYTES + extra);
        let replies = script(&[run.clone(), result], extra == 0);
        assert_eq!(replies.len(), 2);
        assert_eq!(replies[0]["type"], "tool_call");
        if extra == 0 {
            assert_eq!(replies[1]["value"]["preview"], "7");
        } else {
            assert_eq!(replies[1]["type"], "fatal");
        }
    }
}

#[test]
fn room_cas_and_open_objects() {
    let receipt = json!({"channelId":"ch-demo","key":"room/demo","rev":1,"shape":"hash","op":"added","diff":null});
    let data = json!({"nextOffset":9_007_199_254_740_993_u64,"next-offset":false,"details":{"basedOn":null}});
    let frames = script(
        &[
            workflow(r#"(room/put "room/demo" nil)"#),
            workflow(r#"(room/put "room/demo" {} :based-on cant/null)"#),
            workflow(
                r#"(room/put "room/demo" {:baseRef "trunk" :nested {:empty cant/null}} :based-on nil)"#,
            ),
            answer(receipt.clone()),
            workflow(r#"(def raw (room/get "room/demo"))"#),
            answer(data.clone()),
            workflow(r#"(get (room/put "room/demo" raw :based-on 0) :channel-id)"#),
            answer(receipt.clone()),
            workflow(r#"(room/put "room/demo" cant/null)"#),
            answer(receipt),
        ],
        true,
    );
    assert_eq!(frames.len(), 10, "{frames:?}");
    for denied in &frames[..2] {
        assert_eq!(denied["error"]["name"], "ToolArgumentError");
    }
    assert_eq!(frames[2]["request"]["path"], json!(["room", "set"]));
    assert_eq!(
        frames[2]["request"]["args"],
        json!({"name":"room/demo","value":{"baseRef":"trunk","nested":{"empty":null}}})
    );
    assert_eq!(frames[3]["ok"], true);
    assert_eq!(frames[4]["request"]["path"], json!(["room", "get"]));
    assert_eq!(frames[5]["value"]["type"], "struct");
    assert_eq!(frames[6]["request"]["path"], json!(["room", "set"]));
    assert_eq!(
        frames[6]["request"]["args"],
        json!({"name":"room/demo","value":data,"basedOn":0})
    );
    assert_eq!(frames[7]["value"]["preview"], r#""ch-demo""#);
    assert_eq!(
        frames[8]["request"]["args"],
        json!({"name":"room/demo","value":null})
    );
    assert_eq!(frames[9]["ok"], true);
}

#[test]
fn serialized_input_limit() {
    let size = MAX_INPUTS_BYTES - json!({"x":"\n"}).to_string().len();
    for extra in [0, 1] {
        let mut run = execute(r#"(length (get inputs "x"))"#, false);
        run["inputs"] = json!({"x":format!("\n{}", "x".repeat(size+extra))});
        assert_eq!(run["inputs"].to_string().len(), MAX_INPUTS_BYTES + extra);
        let frames = script(&[run], extra == 0);
        assert_eq!(frames.len(), 1);
        if extra == 0 {
            assert_eq!(frames[0]["value"]["preview"], (size + 1).to_string());
        } else {
            assert_eq!(frames[0]["type"], "fatal");
        }
    }
}

fn expect_call(frame: &Value, id: &str, path: [&str; 2], args: Value) {
    assert_eq!(
        frame,
        &json!({"type":"tool_call","runId":"demo","callId":id,"request":{"kind":"path","path":path,"args":args}})
    );
}

const START: &str = r#"(def test-run (jobs/start ["cargo" "test" "-q"] :notify :active))"#;

#[test]
fn job_receipt_across_submissions_and_lost_reply() {
    let start = workflow(START);
    let args = json!({"script":"cargo","args":["test","-q"],"notify":"active"});
    let frames = script(
        &[
            start.clone(),
            answer(json!({"id":"demo-job","status":"running","pid":null,"notify":"active"})),
            workflow("(-> test-run (get :id) (jobs/tail :max-bytes 4096) (get :output))"),
            answer(
                json!({"id":"demo-job","kind":"script","name":"cargo","status":"succeeded", "elapsedMs":7,"startedAtMs":11,"finishedAtMs":18,"summary":"done","output":"passed"}),
            ),
        ],
        true,
    );
    assert_eq!(frames.len(), 4, "{frames:?}");
    expect_call(&frames[0], "1", ["background", "start"], args.clone());
    assert_eq!(frames[1]["value"]["type"], "struct");
    expect_call(
        &frames[2],
        "1",
        ["jobs", "tail"],
        json!({"id":"demo-job","maxBytes":4096}),
    );
    assert_eq!(frames[3]["value"]["preview"], r#""passed""#);

    // Accepted by the scripted parent, then EOF: outcome indeterminate. No retry.
    let lost = script(&[start], false);
    assert_eq!(lost.len(), 2);
    expect_call(&lost[0], "1", ["background", "start"], args);
    assert_eq!(lost[1]["type"], "fatal");
}

#[test]
fn parse_before_dispatch_but_no_rollback_on_runtime_failure() {
    let frames = script(
        &[
            workflow(&format!("(def never 1) (print 2) {START} (")),
            workflow("never"),
            workflow(&format!("{START} (error \"stop\") {START}")),
            answer(json!({"id":"only","status":"running","pid":null,"notify":"active"})),
            workflow("(get test-run :id)"),
        ],
        true,
    );
    assert_eq!(frames.len(), 5, "{frames:?}");
    for i in [0, 1, 3] {
        assert_eq!(frames[i]["type"], "complete");
        assert_eq!(frames[i]["ok"], false);
    }
    assert_eq!(frames[2]["request"]["path"], json!(["background", "start"]));
    assert_eq!(frames[4]["value"]["preview"], r#""only""#);
}

#[test]
fn room_roundtrip_and_caught_conflict() {
    let data = json!({"buildID":"A7","details":{"basedOn":false,"note":null}});
    let conflict = json!({"type":"tool_result","runId":"demo","callId":"1","ok":false,"error":{"name":"RoomEnvError","message":"already present"}});
    let frames = script(
        &[
            workflow(
                r#"(def report (room/put "room/report"
  {"buildID" "A7" "details" {"basedOn" false "note" cant/null}}
  :based-on 0))
(-> report (get :key) (room/get) (get-in ["details" "basedOn"]))"#,
            ),
            answer(
                json!({"channelId":"ch-demo","key":"room/report","rev":1,"shape":"hash","op":"added","diff":null}),
            ),
            reply("2", data.clone()),
            workflow(
                r#"(def [ok result] (protect (room/put "room/report" {} :based-on 0)))
[ok (get result :name)]"#,
            ),
            conflict,
            workflow(
                r#"(def [found err] (protect (room/get "room/absent")))
(def message [(get result :message) found (get err :name)])
(def details (get (room/get "room/report") "details"))
[(nil? (get details "missing")) (= (get details "note") cant/null)]"#,
            ),
            json!({"type":"tool_result","runId":"demo","callId":"1","ok":false,"error":{"name":"RoomEnvError","message":"missing"}}),
            reply("2", data.clone()),
            workflow("message"),
        ],
        true,
    );
    assert_eq!(frames.len(), 9, "{frames:?}");
    expect_call(
        &frames[0],
        "1",
        ["room", "set"],
        json!({"name":"room/report","value":data,"basedOn":0}),
    );
    expect_call(
        &frames[1],
        "2",
        ["room", "get"],
        json!({"key":"room/report"}),
    );
    assert_eq!(frames[2]["value"]["preview"], "false");
    expect_call(
        &frames[3],
        "1",
        ["room", "set"],
        json!({"name":"room/report","value":{},"basedOn":0}),
    );
    assert_eq!(frames[4]["value"]["preview"], r#"(false "RoomEnvError")"#);
    expect_call(
        &frames[5],
        "1",
        ["room", "get"],
        json!({"key":"room/absent"}),
    );
    expect_call(
        &frames[6],
        "2",
        ["room", "get"],
        json!({"key":"room/report"}),
    );
    assert_eq!(frames[7]["value"]["preview"], "(true true)");
    assert_eq!(
        frames[8]["value"]["preview"],
        r#"("already present" false "RoomEnvError")"#
    );
}

#[test]
fn janet_error_hints_surface_for_real_vm_errors() {
    let cases = [
        (
            "(select-keys {:a 1} [:a])",
            Some("Hint: Janet has no select-keys; build {:a (get m :a)} or (from-pairs ...)."),
        ),
        (
            "(take-last 2 [1 2 3])",
            Some("Hint: use (slice xs (- (length xs) n)) or (array/slice xs (- n))."),
        ),
        ("(second [1 2])", Some("Hint: use (get xs 1) or (xs 1).")),
        (
            "(every? even? [2 4])",
            Some("Hint: Janet every? takes 1 arg (truthiness); use (all pred xs) for a predicate."),
        ),
        (
            r#""\d+""#,
            Some("Hint: use Janet long-strings `...` for regexes, shell scripts, or backslashes."),
        ),
        ("(unknown-custom-symbol 1)", None),
    ];
    let mut requests: Vec<_> = cases.iter().map(|(code, _)| execute(code, false)).collect();
    requests.push(execute("(all even? [2 4])", false));
    let frames = script(&requests, true);
    assert_eq!(frames.len(), cases.len() + 1, "{frames:?}");
    for (frame, (code, expected_hint)) in frames.iter().zip(cases.iter()) {
        assert_eq!(frame["ok"], false, "{code}: {frame:?}");
        assert_eq!(frame["error"]["name"], "JanetError", "{code}: {frame:?}");
        let msg = frame["error"]["message"].as_str().unwrap();
        match expected_hint {
            Some(hint) => assert!(msg.contains(hint), "{code}: missing hint in {msg:?}"),
            None => assert!(!msg.contains("Hint:"), "{code}: unexpected hint in {msg:?}"),
        }
    }
    let valid = frames.last().unwrap();
    assert_eq!(valid["ok"], true);
    assert_eq!(valid["value"]["preview"], "true");
}
