use super::*;
use crate::{
    comms::CommsHub,
    jobs::{driver::WorkerDriverRegistry, JobManager},
    language::StubLang,
    sessions::SessionManager,
};

fn context(dir: &tempfile::TempDir) -> CallContext {
    let catalog = Arc::new(CapabilityCatalog::new());
    register(&catalog);
    let comms = Arc::new(CommsHub::new());
    CallContext {
        cwd: dir.path().to_owned(),
        session_id: "demo".into(),
        worker_driver: "test".into(),
        env: BTreeMap::from([("EXAMPLE".into(), "old".into())]),
        file_coverage: Default::default(),
        outputs: Default::default(),
        pins: Default::default(),
        origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
            workspace: Default::default(),
            bindings: StubLang::empty_plan(),
        }),
        catalog,
        extra_capabilities: vec![],
        disabled_namespaces: vec![],
        jobs: Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        sessions: Arc::new(SessionManager::new(comms.clone())),
        comms,
    }
}

async fn call(ctx: &CallContext, name: &str, args: Value) -> Result<Value, Error> {
    ctx.catalog
        .get_by_tool_name(&format!("__cant_pty_{name}"))
        .unwrap()
        .call(ctx, args)
        .await
}

async fn expect(ctx: &CallContext, id: &Value, expected: &str) {
    let mut output = String::new();
    while output.len() < expected.len() {
        let part = call(ctx, "read", json!({"id":id,"maxBytes":4,"timeoutMs":3000}))
            .await
            .unwrap();
        let text = part["output"].as_str().unwrap();
        assert!((1..=4).contains(&text.len()), "{part}, after {output:?}");
        output.push_str(text);
    }
    assert_eq!(output, expected);
}

#[tokio::test]
async fn controlling_tty_resize_raw_input_and_split_utf8() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("example")).unwrap();
    let ctx = context(&dir);
    let script = r#"set -e
        test -t 0 && test -t 1 && test -t 2 || exit 1
        test -d ../example
        test -z "${CANT_REPL_LAUNCH+x}"
        stty raw -echo
        printf '%s:%s:' "$EXAMPLE" "$1" >/dev/tty
        stty size
        printf '\360\237'
        dd bs=1 count=1 >/dev/null 2>&1
        printf '\230\200'
        stty size
        dd bs=1 count=5 2>/dev/null
    "#;
    let handle = call(
        &ctx,
        "start",
        json!({"argv":["sh","-c",script,"sh","$1"],"cwd":"example",
        "env":{"EXAMPLE":"ok", "CANT_REPL_LAUNCH":"ignored"},"rows":31,"cols":89}),
    )
    .await
    .unwrap();
    let id = &handle["id"];
    expect(&ctx, id, "ok:$1:31 89\n").await;
    let idle = call(&ctx, "read", json!({"id":id,"timeoutMs":30}))
        .await
        .unwrap();
    assert_eq!(idle, json!({"output":"","eof":false}));
    call(&ctx, "resize", json!({"id":id,"rows":42,"cols":101}))
        .await
        .unwrap();
    let data = "!\x1b[Z\0\x03";
    assert_eq!(
        call(&ctx, "send", json!({"id":id,"data":data}))
            .await
            .unwrap()["bytes"],
        6
    );
    expect(&ctx, id, "😀42 101\n\x1b[Z\0\x03").await;
    assert_eq!(
        call(&ctx, "read", json!({"id":id,"timeoutMs":3000}))
            .await
            .unwrap()["eof"],
        true
    );
    call(&ctx, "close", handle.clone()).await.unwrap();
    assert!(call(&ctx, "read", handle).await.is_err());
}

#[tokio::test]
async fn read_until_consumes_literal_markers_and_preserves_utf8_and_tail() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(&dir);
    let handle = call(
        &ctx,
        "start",
        json!({"argv":["sh","-c",r"printf 'a.* .* 🦀abc😀.tail\360\237'"]}),
    )
    .await
    .unwrap();
    let id = &handle["id"];
    let until = |marker: &str, max: usize| {
        call(
            &ctx,
            "read_until",
            json!({"id":id,"marker":marker,"maxBytes":max,"timeoutMs":3000}),
        )
    };
    assert_eq!(
        until(".* ", 8192).await.unwrap(),
        json!({"output":"a.* ","reason":"matched"})
    );
    assert_eq!(
        until(" ", 8192).await.unwrap(),
        json!({"output":".* ","reason":"matched"})
    );
    expect(&ctx, id, "🦀").await;
    assert_eq!(
        until("absent", 4).await.unwrap(),
        json!({"output":"abc","reason":"limit"})
    );
    assert_eq!(
        until("😀", 4).await.unwrap(),
        json!({"output":"😀","reason":"matched"})
    );
    assert_eq!(
        until("absent", 8192).await.unwrap(),
        json!({"output":".tail�","reason":"eof"})
    );
    assert_eq!(
        call(&ctx, "read", handle.clone()).await.unwrap(),
        json!({"output":"","eof":true})
    );
    call(&ctx, "close", handle).await.unwrap();
}

#[tokio::test]
async fn reset_kills_entire_group_even_with_a_live_master() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(&dir);
    let handle = call(
        &ctx,
        "start",
        json!({"argv":["sh","-c",
        "trap '' HUP; (printf ready; exec sleep 30) & wait"]}),
    )
    .await
    .unwrap();
    let id = &handle["id"];
    expect(&ctx, id, "ready").await;
    // Hold the master open so neither hangup nor killing just the leader can
    // fake EOF: the same-group grandchild must release its slave descriptor.
    let stream = ctx
        .execution()
        .unwrap()
        .workspace
        .ptys
        .stream(id.as_str().unwrap())
        .unwrap();
    ctx.execution().unwrap().workspace.ptys.clear();
    assert!(call(&ctx, "read", handle).await.is_err());
    assert!(
        timeout(Duration::from_secs(3), stream.read(4))
            .await
            .unwrap()
            .unwrap()
            .1
    );
}

#[tokio::test]
async fn shutdown_joins_all_group_owners_before_returning() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(&dir);
    let terminals = &ctx.execution().unwrap().workspace.ptys;
    let mut owners = Vec::new();
    for _ in 0..2 {
        let handle = call(&ctx, "start", json!({"argv":["sleep","30"]}))
            .await
            .unwrap();
        let map = terminals.0.lock().unwrap();
        let GroupChild::Supervised { task, .. } = &map[handle["id"].as_str().unwrap()].child else {
            panic!("even unpooled terminals require a group owner");
        };
        owners.push(task.abort_handle());
    }
    timeout(Duration::from_secs(3), terminals.shutdown())
        .await
        .unwrap();
    // No yield here: just cancelling owners on this current-thread runtime
    // would leave them pending when the daemon tears down the runtime.
    assert!(owners.iter().all(|owner| owner.is_finished()));
    assert!(terminals.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn admission_ownership_limits_and_lost_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = context(&dir);
    let args = json!({"argv":["sleep","30"]});
    ctx.disabled_namespaces.push("system/exec".into());
    assert!(matches!(
        call(&ctx, "start", args.clone()).await,
        Err(Error::Disabled(_))
    ));
    ctx.disabled_namespaces.clear();
    for argv in [
        json!([]),
        json!([""]),
        json!(["sleep", 1]),
        json!("sleep 30"),
    ] {
        assert!(call(&ctx, "start", json!({"argv":argv})).await.is_err());
    }
    let start = ctx.catalog.get_by_tool_name("__cant_pty_start").unwrap();
    let handle = start.call(&ctx, args.clone()).await.unwrap();
    assert!(call(&context(&dir), "close", handle.clone()).await.is_err());
    for _ in 1..MAX_TERMINALS {
        call(&ctx, "start", args.clone()).await.unwrap();
    }
    assert!(call(&ctx, "start", args.clone()).await.is_err());
    let id = &handle["id"];
    for bad in [
        json!({"id":id,"maxBytes":3}),
        json!({"id":id,"timeoutMs":5001}),
    ] {
        assert!(call(&ctx, "read", bad).await.is_err());
    }
    for bad in [
        json!({"id":id}),
        json!({"id":id,"marker":""}),
        json!({"id":id,"marker":3}),
        json!({"id":id,"marker":"x","maxBytes":3}),
        json!({"id":id,"marker":"x","maxBytes":65537}),
        json!({"id":id,"marker":"x","timeoutMs":5001}),
    ] {
        assert!(call(&ctx, "read_until", bad).await.is_err());
    }
    assert!(call(
        &ctx,
        "send",
        json!({"id":id,"data":"a".repeat(MAX_BYTES+1)})
    )
    .await
    .is_err());
    start.delivery_rollback(&ctx, &handle).unwrap()();
    assert!(call(&ctx, "read", handle).await.is_err());
    call(&ctx, "start", args).await.unwrap();
    ctx.execution().unwrap().workspace.ptys.shutdown().await;
}

#[tokio::test]
async fn blocked_send_has_a_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = context(&dir);
    let handle = call(
        &ctx,
        "start",
        json!({"argv":["sh","-c","stty raw -echo; printf ready; exec sleep 30"]}),
    )
    .await
    .unwrap();
    expect(&ctx, &handle["id"], "ready").await;
    let send = call(
        &ctx,
        "send",
        json!({"id":handle["id"],"data":"x".repeat(MAX_BYTES)}),
    );
    let error = timeout(Duration::from_secs(3), send)
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.message().contains("timed out"), "{error}");
    call(&ctx, "close", handle).await.unwrap();
}
