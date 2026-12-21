use super::*;
use crate::jobs::driver::{ProgressCallback, WorkerDriver, WorkerDriverRegistry, WorkerOutcome};
use crate::jobs::unified_tests::make_ctx;

#[derive(Default)]
struct Calls {
    specs: Mutex<Vec<WorkerSpec>>,
    reply: Mutex<Option<Result<WorkerOutcome, String>>>,
}
#[async_trait]
impl WorkerDriver for Calls {
    fn id(&self) -> &'static str {
        "count"
    }
    async fn run(
        &self,
        spec: WorkerSpec,
        _: ProgressCallback,
        _: CancellationToken,
    ) -> Result<WorkerOutcome, String> {
        self.specs.lock().unwrap().push(spec);
        if let Some(reply) = self.reply.lock().unwrap().clone() {
            return reply;
        }
        Ok(WorkerOutcome {
            text: "ok".into(),
            data: Some(json!({"answer":42})),
            usage: Some(json!({"tokens":10})),
        })
    }
}

fn context() -> (CallContext, Arc<Calls>) {
    let calls = Arc::new(Calls::default());
    let mut drivers = WorkerDriverRegistry::new();
    drivers.register(calls.clone());
    let mut ctx = make_ctx(Arc::new(JobManager::new(Arc::new(drivers))), "session");
    ctx.worker_driver = "count".into();
    ctx.cwd = "/workspace/demo".into();
    (ctx, calls)
}

#[cfg(all(feature = "janet-images", target_os = "linux"))]
#[tokio::test]
async fn checkpoints_deny_pi_before_attachment_job_or_worker_permit() {
    use crate::adapter::{AdapterHub, AdapterWorkerDriver};
    use cant_protocol::daemon::AdapterScope;

    let hub = Arc::new(AdapterHub::new());
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    hub.attach(
        "other".into(),
        "other".into(),
        AdapterScope::Session,
        false,
        Some("pi".into()),
        vec![],
        tx,
    );
    assert!(hub.driver_adapter("pi").is_some());
    let mut drivers = WorkerDriverRegistry::new();
    drivers.register(Arc::new(AdapterWorkerDriver::new("pi", hub)));
    drivers.register(Arc::new(Calls::default()));
    let mut ctx = make_ctx(Arc::new(JobManager::new(Arc::new(drivers))), "demo");
    ctx.worker_driver = "pi".into();
    let args = json!({"task":"test", "channel":true});
    assert_eq!(
        Worker::prepare(&ctx, &args, Mode::Start).unwrap().driver,
        "pi"
    );
    ctx.sessions.enable_janet_launches();
    let mut events = ctx.jobs.subscribe_events();
    let run = ctx.catalog.get_by_tool_name("__cant_agents_run").unwrap();
    let start = ctx.catalog.get_by_tool_name("__cant_agents_start").unwrap();
    let channels = || ctx.comms.list_channels(Some(&ctx.session_id), true).len();
    let before = channels();
    let pool = &ctx.jobs.worker_pool;
    let held = pool
        .try_acquire_many(pool.available_permits() as u32)
        .unwrap();
    for (default, request) in [
        ("pi", args),
        (
            "count",
            json!({"task":"test", "driver":" pi ", "capabilities":[]}),
        ),
    ] {
        ctx.worker_driver = default.into();
        for tool in [&run, &start] {
            tokio::select! {
                biased;
                result = tool.call(&ctx, request.clone()) => assert_eq!(result.unwrap_err().name(), "WorkerUnavailable"),
                _ = std::future::ready(()) => panic!("queued a Pi worker"),
            }
        }
    }
    drop(held);
    assert_eq!(channels(), before);
    assert!(ctx.jobs.list_all_jobs(None).is_empty());
    assert!(events.try_recv().is_err() && rx.try_recv().is_err());
    let reply = run
        .call(&ctx, json!({"task":"test", "driver":"count"}))
        .await
        .unwrap();
    assert_eq!(reply["text"], "ok");
}

#[tokio::test]
async fn invalid_channel_or_driver_never_publishes_a_job() {
    let (ctx, _) = context();
    let mut events = ctx.jobs.subscribe_events();
    let start = ctx.catalog.get_by_tool_name("__cant_agents_start").unwrap();
    for args in [
        json!({"task":"test", "channel":"#"}),
        json!({"task":"test", "driver":false}),
    ] {
        assert!(start.call(&ctx, args).await.is_err());
    }
    assert!(ctx.jobs.list_all_jobs(None).is_empty());
    assert!(events.try_recv().is_err());
}

#[tokio::test]
async fn silent_worker_returns_structured_result_only_to_its_owner_and_releases_peer() {
    let (mut ctx, calls) = context();
    ctx.worker_driver = "missing".into();
    let mut events = ctx.jobs.subscribe_events();
    let start = ctx.catalog.get_by_tool_name("__cant_agents_start").unwrap();
    let result = ctx
        .catalog
        .get_by_tool_name("__cant_agents_result")
        .unwrap();
    let args = json!({
        "task": "review", "name": "parser", "driver": "count", "model": "demo",
        "cwd": "src", "channel": true, "notify": "off",
        "input": {"n": 42}, "outputSchema": {"type": "object"},
    });
    let receipt = start.call(&ctx, args).await.unwrap();
    let id = json!({"id":receipt["id"]});
    assert_eq!(receipt["peer"], "parser");
    let ch_id = receipt["channelId"].as_str().unwrap().to_owned();
    assert_eq!(
        result.call(&ctx, id.clone()).await.unwrap()["status"],
        "queued"
    );
    for state in ["queued", "running", "completed"] {
        let (sid, DaemonEvent::JobUpdated { job }) =
            tokio::time::timeout(std::time::Duration::from_secs(2), events.recv())
                .await
                .unwrap()
                .unwrap()
        else {
            panic!("missing job update")
        };
        assert_eq!(sid, ctx.session_id);
        assert_eq!(job.id, receipt["id"]);
        assert_eq!(job.status, state);
    }
    assert!(events.try_recv().is_err());
    assert!(ctx.jobs.drain_notices(&ctx.session_id, true).is_empty());
    let answer = result.call(&ctx, id.clone()).await.unwrap();
    assert_eq!(answer["text"], "ok");
    assert_eq!(answer["data"]["answer"], 42);
    assert_eq!(answer["usage"]["tokens"], 10);
    let owner = ctx.session_id.clone();
    ctx.session_id = "other".into();
    assert!(result.call(&ctx, id).await.is_err());
    let specs = calls.specs.lock().unwrap();
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].cwd, Path::new("/workspace/demo/src"));
    assert_eq!(specs[0].input, Some(json!({"n":42})));
    assert_eq!(specs[0].output_schema, Some(json!({"type":"object"})));
    assert_eq!(specs[0].model.as_deref(), Some("demo"));

    assert_eq!(specs[0].channels, vec![ch_id.clone()]);
    assert!(specs[0].task.contains("## Channels"));
    assert!(specs[0].task.contains(&ch_id));

    // Worker peer is cleaned up after exit, while the channel remains readable
    let worker_sid = specs[0].session_id.as_deref().unwrap();
    assert!(ctx
        .comms
        .list_peers(None, None, true)
        .iter()
        .all(|p| p.id != worker_sid));
    assert!(ctx
        .comms
        .list_channels(Some(&owner), true)
        .iter()
        .any(|c| c.id == ch_id));
}

#[tokio::test]
async fn cancelled_queued_worker_never_runs_or_notifies() {
    let (ctx, calls) = context();
    let pool = &ctx.jobs.worker_pool;
    let permits = pool
        .acquire_many(pool.available_permits() as u32)
        .await
        .unwrap();
    let start = ctx.catalog.get_by_tool_name("__cant_agents_start").unwrap();
    let receipt = start.call(&ctx, json!({"task":"review"})).await.unwrap();
    let id = receipt["id"].as_str().unwrap();
    ctx.jobs.cancel_any_job(id, Some(&ctx.session_id)).unwrap();
    drop(permits);
    tokio::task::yield_now().await;
    assert_eq!(
        ctx.jobs.tail_job(id, 256, None).unwrap().summary.status,
        "cancelled"
    );
    assert!(calls.specs.lock().unwrap().is_empty());
    assert!(ctx.jobs.drain_notices(&ctx.session_id, true).is_empty());
}

async fn completed_worker(ctx: &CallContext) -> (String, Value) {
    let mut events = ctx.jobs.subscribe_events();
    let start = ctx.catalog.get_by_tool_name("__cant_agents_start").unwrap();
    let result = ctx
        .catalog
        .get_by_tool_name("__cant_agents_result")
        .unwrap();
    let receipt = start
        .call(ctx, json!({"task":"review", "notify":"off"}))
        .await
        .unwrap();
    let id = receipt["id"].as_str().unwrap().to_owned();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while let (_, DaemonEvent::JobUpdated { job }) = events.recv().await.unwrap() {
            if job.finished_at_ms.is_some() {
                return;
            }
        }
        panic!("expected terminal update");
    })
    .await
    .unwrap();
    let reply = result.call(ctx, json!({"id":id})).await.unwrap();
    (id, reply)
}

#[tokio::test]
async fn failed_silent_worker_explains_failure_in_tail_and_result() {
    let (mut ctx, _) = context();
    ctx.worker_driver = "missing".into();
    let (id, result) = completed_worker(&ctx).await;
    let tail = ctx.catalog.get_by_tool_name("__cant_jobs_tail").unwrap();
    let output = tail.call(&ctx, json!({"id":id})).await.unwrap();
    assert_eq!(result["error"], "Unknown worker driver 'missing'.");
    assert_eq!(output["output"], result["error"]);
    let jobs = ctx.jobs.delegates.lock().unwrap();
    let mut job = jobs[&id].lock().unwrap();
    job.push_monitor("🌲done");
    let size = result["error"].as_str().unwrap().len();
    assert_eq!(job.tail(size + 6), "done\nUnknown worker driver 'missing'.");
}

fn assert_fits_wire(result: Result<Value, CapabilityError>) {
    use cant_protocol::runner::{encode_frame, ParentMessage, SerializedError};
    let (value, error) = match result {
        Ok(v) => (Some(v), None),
        Err(e) => (
            None,
            Some(SerializedError {
                name: e.name().into(),
                message: e.message(),
                stack: None,
            }),
        ),
    };
    let frame = ParentMessage::ToolResult {
        run_id: format!("r{}", u64::MAX),
        call_id: format!("call_{}", u64::MAX),
        ok: error.is_none(),
        value,
        error,
    };
    encode_frame(&frame, DEFAULT_MAX_PROTOCOL_BYTES).unwrap();
}

#[tokio::test]
async fn both_worker_modes_prioritize_near_limit_structured_data() {
    let (ctx, calls) = context();
    let data = json!({"body": "\u{1}".repeat((DEFAULT_MAX_PROTOCOL_BYTES - 4096) / 6)});
    *calls.reply.lock().unwrap() = Some(Ok(WorkerOutcome {
        text: data.to_string(),
        data: Some(data.clone()),
        usage: Some(json!("x".repeat(4096))),
    }));
    let run = ctx.catalog.get_by_tool_name("__cant_agents_run").unwrap();
    let direct = run.call(&ctx, json!({"task":"review"})).await.unwrap();
    for reply in [direct, completed_worker(&ctx).await.1] {
        assert_eq!(reply["data"], data);
        assert_eq!(reply["textTruncated"], true);
        assert_eq!(reply["usageOversize"], true);
        assert_fits_wire(Ok(reply));
    }
    let out = WorkerOutcome {
        text: "preview".into(),
        data: Some(json!("x".repeat(DEFAULT_MAX_PROTOCOL_BYTES))),
        usage: None,
    };
    let reply = worker_output(json!({}), &out);
    assert_eq!(reply["dataOversize"], true);
    assert_eq!(reply["text"], "preview");
    assert_fits_wire(Ok(reply));
}

#[tokio::test]
async fn both_worker_modes_bound_escaped_errors() {
    let (ctx, calls) = context();
    *calls.reply.lock().unwrap() = Some(Err("\u{1}文".repeat(DEFAULT_MAX_PROTOCOL_BYTES / 4)));
    let (_, reply) = completed_worker(&ctx).await;
    assert_eq!(reply["errorTruncated"], true);
    assert_fits_wire(Ok(reply));
    let run = ctx.catalog.get_by_tool_name("__cant_agents_run").unwrap();
    let error = run.call(&ctx, json!({"task":"review"})).await.unwrap_err();
    assert!(error.message().ends_with("[error truncated]"));
    assert_fits_wire(Err(error));
}
