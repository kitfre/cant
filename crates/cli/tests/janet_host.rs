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
    daemon::{
        AdapterScope, DaemonResponse, ExternalCapabilitySpec, ReplRequest, ReplToolResponse,
        WorkspaceKey,
    },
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
        steel_positional: None,
    }
}

struct Gate {
    dir: tempfile::TempDir,
    mgr: ReplManager,
    hub: Arc<AdapterHub>,
    session: Arc<AdapterSession>,
    rx: mpsc::Receiver<DaemonResponse>,
    reads: Arc<AtomicUsize>,
    enqueued: Vec<Value>,
}

impl Gate {
    fn start() -> (Self, oneshot::Receiver<CallContext>) {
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
        let catalog = Arc::new(CapabilityCatalog::new());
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

    fn calls(&self) -> Vec<(String, Value)> {
        fs::read_to_string(self.dir.path().join("frames"))
            .unwrap()
            .lines()
            .filter_map(
                |line| match serde_json::from_str::<ChildMessage>(line).unwrap() {
                    ChildMessage::ToolCall {
                        request: HostCallRequest::Path { path, args },
                        ..
                    } => Some((path.join("/"), args)),
                    ChildMessage::ToolCall { .. } => panic!("unexpected non-path call"),
                    _ => None,
                },
            )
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
                    let DaemonResponse::InvokeCapability { caller_session_id, call_id, tool_name, args } = msg else { panic!("unexpected adapter message") };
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
        })
        .await
    }
    async fn ok(&mut self, code: &str) -> Value {
        let reply = self.eval(code).await;
        assert!(!reply.is_error, "{code}: {}", reply.text);
        reply.raw_value.unwrap()
    }
    async fn denied(&mut self, code: &str, reason: &str) {
        let reply = self.eval(code).await;
        assert!(
            reply.is_error && reply.status == "error" && reply.text.contains(reason),
            "{code}: {}",
            reply.text
        );
    }
    async fn describe(&mut self) -> Value {
        self.run(ReplRequest::Describe {
            name: "files/read".into(),
        })
        .await
        .raw_value
        .unwrap()
    }
    async fn search(&mut self) -> Value {
        self.run(ReplRequest::Search {
            query: Some("files/".into()),
            origin: None,
            offset: None,
            limit: None,
        })
        .await
        .raw_value
        .unwrap()
    }
}

fn clean(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

async fn host_gate() {
    let (mut g, capture) = Gate::start();
    let (info, _) = g.mgr.tool_info("janet", &[], Some(SID)).await.unwrap();
    let desc = g.describe().await;
    assert_eq!(g.search().await["items"], json!([desc]));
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
        ":unknown 1",
        "\"limit\" 1",
        ":limit nil",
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
    g.denied("(tools/demo/read {:bad 1})", "ToolArgumentError")
        .await;
    g.counts(0, 0);

    g.ok("(def page (files/read \"index.txt\" :limit 1))").await;
    assert_eq!(g.ok("(get page :text)").await, "north");
    assert_eq!(g.ok("(get page :next-offset)").await, 2);
    assert_eq!(g.ok("(get page :complete)").await, false);
    assert_eq!(
        g.ok("(get page :sha256)").await,
        format!("{:x}", Sha256::digest(FILE))
    );
    g.counts(1, 0);
    let old = capture.await.unwrap();
    g.ok("(def whole (files/read \"index.txt\"))").await;
    assert_eq!(g.ok("(get whole :text)").await, FILE);
    assert_eq!(g.ok("(get whole :next-offset \"absent\")").await, "absent");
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
    g.ok(r#"(def raw (saved {"buildID" (int/u64 "9007199254740993") "nextOffset" false "items" [cant/null (int/u64 "18446744073709551615")]}))"#).await;
    assert_eq!(g.ok("raw").await, data);
    assert_eq!(g.ok("(get raw :next-offset \"absent\")").await, "absent");
    assert_eq!(
        g.ok("(= (get (get raw \"items\") 0) cant/null)").await,
        true
    );
    assert_eq!(g.enqueued, [data]);
    assert_eq!(
        g.ok(r#"(= (saved {"reply" "null"}) cant/null)"#).await,
        true
    );
    let caught = g.ok(r#"(protect (saved {"reply" "error"}))"#).await;
    assert_eq!(
        caught,
        json!([false,{":binding":"tools/demo/read",":name":"ExternalCapabilityError",":message":"demo failure"}])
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
    assert_eq!(g.ok("(tools/demo/read {})").await, json!({}));
    g.counts(2, 4);
    for ((path, args), enqueued) in g.calls()[2..].iter().zip(&g.enqueued) {
        assert_eq!(path, "demo/read");
        assert_eq!(args, enqueued);
    }
    g.ok("(def files/read 7)").await;
    let shadow = g.describe().await;
    assert_eq!(shadow["origin"], "user");
    assert!(shadow.get("apiPath").is_none());
    assert_eq!(g.search().await["items"], json!([]));
    g.counts(2, 4);
    g.mgr.shutdown().await;
}

#[tokio::test]
async fn real_host() {
    timeout(Duration::from_secs(20), host_gate()).await.unwrap();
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
    assert_eq!(guide.raw_value, Some(json!("# Build")), "{}", guide.text);
    let text = clean(&guide.text);
    let desc = g.describe().await;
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
        g.ok("(map string/trim headings)").await,
        json!(["# Build", "# Run"])
    );

    let literal = "δ\0\n\" (files/read \"index.txt\")";
    let reply = g
        .run(ReplRequest::Eval {
            code: r#"(defn body [] (get inputs "body"))
(files/read "index.txt")
[(body) (get inputs (get inputs "key"))]"#
                .into(),
            inputs: [
                ("body".into(), literal.into()),
                ("key".into(), "雪\0".into()),
                ("雪\0".into(), "".into()),
            ]
            .into(),
        })
        .await;
    assert_eq!(
        reply.raw_value,
        Some(json!([literal, ""])),
        "{}",
        reply.text
    );
    assert_eq!(g.ok("(nil? (body))").await, true);
    let failed = g
        .run(ReplRequest::Eval {
            code: r#"(def prior (body)) (error "stop") (files/read "index.txt")"#.into(),
            inputs: [("body".into(), "saved".into())].into(),
        })
        .await;
    assert!(
        failed.is_error && failed.text.contains("stop"),
        "{}",
        failed.text
    );
    assert_eq!(g.ok("[prior (nil? (body))]").await, json!(["saved", true]));
    g.counts(2, 0);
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
        ("Max address space", 512 * 1024 * 1024),
        ("Max stack size", 16 * 1024 * 1024),
        ("Max cpu time", 120),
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
        json!({"type":"ready","protocolVersion":1,"runner":{"id":"janet","programFormat":"janet","submissionIds":true,"additiveBindings":true,"mountedPreludes":false}})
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
    let plan = JanetLanguage::new(WORKER.into()).project(metas);
    json!({"type":"execute","runId":"demo","program":{"format":"janet","source":source,"repl":{"op":"eval"}}, "inputs":{},"bindings":{"apiPaths":paths,"languageBindings":plan.descriptors()}})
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
    assert_eq!(replies[5]["value"], 7);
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
            assert_eq!(replies[1]["value"], 7);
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
            workflow(r#"(room/put "room/demo" {} :based-on nil)"#),
            workflow(r#"(room/put "room/demo" {} :based-on cant/null)"#),
            workflow(r#"(def raw (room/get "room/demo"))"#),
            answer(data.clone()),
            workflow(r#"(get (room/put "room/demo" raw :based-on 0) :channel-id)"#),
            answer(receipt.clone()),
            workflow(r#"(room/put "room/demo" cant/null)"#),
            answer(receipt),
        ],
        true,
    );
    assert_eq!(frames.len(), 8, "{frames:?}");
    for denied in &frames[..2] {
        assert_eq!(denied["error"]["name"], "ToolArgumentError");
    }
    assert_eq!(frames[2]["request"]["path"], json!(["room", "get"]));
    assert_eq!(frames[3]["value"], data);
    assert_eq!(frames[4]["request"]["path"], json!(["room", "set"]));
    assert_eq!(
        frames[4]["request"]["args"],
        json!({"name":"room/demo","value":data,"basedOn":0})
    );
    assert_eq!(frames[5]["value"], "ch-demo");
    assert_eq!(
        frames[6]["request"]["args"],
        json!({"name":"room/demo","value":null})
    );
    assert_eq!(frames[7]["ok"], true);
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
            assert_eq!(frames[0]["value"], size + 1);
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
    assert_eq!(frames[1]["value"][":id"], "demo-job");
    expect_call(
        &frames[2],
        "1",
        ["jobs", "tail"],
        json!({"id":"demo-job","maxBytes":4096}),
    );
    assert_eq!(frames[3]["value"], "passed");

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
    assert_eq!(frames[4]["value"], "only");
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
    assert_eq!(frames[2]["value"], false);
    expect_call(
        &frames[3],
        "1",
        ["room", "set"],
        json!({"name":"room/report","value":{},"basedOn":0}),
    );
    assert_eq!(frames[4]["value"], json!([false, "RoomEnvError"]));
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
    assert_eq!(frames[7]["value"], json!([true, true]));
    assert_eq!(
        frames[8]["value"],
        json!(["already present", false, "RoomEnvError"])
    );
}
