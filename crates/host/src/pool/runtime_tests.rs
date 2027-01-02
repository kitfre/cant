use super::*;
use crate::{
    adapter::AdapterHub,
    capabilities::register_builtin_capabilities,
    capability::{CallContext, CapabilityCatalog},
    comms::SessionAdmission,
    daemon::{run_daemon_with_guard, send_daemon_request_if_running, DaemonSocketGuard},
    jobs::{driver::WorkerDriverRegistry, JobManager},
    language::StubLang,
    repl::ReplManager,
    sessions::{driver::InteractiveLaunchConfig, tests::wait_for_status, StartSessionOpts},
};
use cant_protocol::daemon::{DaemonRequest, DaemonResponse, SessionStatus, WorkspaceKey};
use serde_json::{json, Value};
use tokio::time::timeout;

pub(super) fn manager(f: &Fixture) -> (Arc<ReplManager>, CallContext) {
    let mut launch = InteractiveLaunchConfig::default();
    let script = f.dir.path().join("driver.sh");
    put(
        f.dir.path(),
        "driver.sh",
        r#"read -r request
printf '%s' "${RUSTC_WRAPPER-}" > "$1"
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
case "$*" in *crash*) exit 2;; esac
read -r done
"#,
    );
    launch.pi.program = "/bin/sh".into();
    launch.pi.prefix_args = vec![
        script.into_os_string(),
        f.dir.path().join("wrapper").into_os_string(),
    ];
    launch.agy.program = f.dir.path().join("missing-driver").into_os_string();
    let catalog = Arc::new(CapabilityCatalog::new());
    register_builtin_capabilities(&catalog);
    let jobs = Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new())));
    let mgr = Arc::new(
        ReplManager::with_launch(
            Arc::new(StubLang),
            catalog.clone(),
            Arc::new(AdapterHub::new()),
            jobs.clone(),
            f.store.clone(),
            launch,
        )
        .with_pool_config(f.config.clone()),
    );
    let ctx = CallContext {
        session_id: "cli-demo".into(),
        cwd: f.dir.path().join("demo"),
        worker_driver: "pi".into(),
        disabled_namespaces: vec![],
        env: Default::default(),
        file_coverage: Default::default(),
        outputs: Default::default(),
        pins: Default::default(),
        origin: crate::capability::CallOrigin::Execution(crate::capability::ExecutionContext {
            workspace: Default::default(),
            bindings: StubLang::empty_plan(),
        }),
        catalog,
        extra_capabilities: vec![],
        jobs,
        comms: mgr.comms().clone(),
        sessions: mgr.sessions().clone(),
    };
    (mgr, ctx)
}

pub(super) async fn call(ctx: &CallContext, name: &str, args: Value) -> Value {
    ctx.catalog
        .get_by_tool_name(&format!("__cant_{name}"))
        .unwrap()
        .call(ctx, args)
        .await
        .unwrap()
}

async fn released(mgr: &ReplManager) -> SlotSummary {
    let mut rx = mgr.sessions().pool().subscribe().unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            let s = rx.borrow_and_update().repos[0].slots[0].clone();
            if !s.busy && !matches!(s.state, SlotState::Leased { .. }) {
                return s;
            }
            rx.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn reset_waits_for_timed_out_writer_and_live_binding_not_historical_provenance() {
    let (f, r) = init("git");
    let (mgr, ctx) = manager(&f);
    assert!(ctx
        .catalog
        .get_by_tool_name("__cant_workspaces_reset")
        .is_some());
    let sessions = mgr.sessions();
    let runtime = sessions.pool();
    runtime.boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    // Independently hold a live session and its bound grant so release can
    // finish before either the driver or a blocking writer has exited.
    let pool = runtime.manager().unwrap();
    for hold_writer in [false, true] {
        let s = sessions
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_string_lossy().into_owned(),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
        let grant = pool
            .acquire(Acquire {
                repo: pool.snapshot().repos[0].id.clone(),
                ..session(&s.id)
            })
            .await
            .unwrap();
        let grant = runtime.register(&s.id, grant, true).unwrap();
        let writer = hold_writer.then(|| {
            runtime
                .command(&s.id, &grant.path, &mut Default::default())
                .unwrap()
        });
        put(&grant.path, "base", "keep");
        runtime.close_session(&s.id);
        let dirty = released(&mgr).await;
        let reset = || runtime.reset(sessions, dirty.id.clone(), dirty.version, true);
        if hold_writer {
            assert!(matches!(
                dirty.state,
                SlotState::Dirty {
                    reason: DirtyReason::WriterUnverified,
                    ..
                }
            ));
            sessions.stop_session(&s.id).unwrap();
            assert_eq!(reset().await, Err(PoolError::Busy));
            drop(writer);
        } else {
            assert!(matches!(
                dirty.state,
                SlotState::Dirty {
                    reason: DirtyReason::Edits,
                    ..
                }
            ));
            assert_eq!(reset().await, Err(PoolError::Busy));
            sessions.stop_session(&s.id).unwrap();
        }
        assert_eq!(get(&grant.path, "base"), "keep");
        assert_eq!(reset().await.unwrap().state, SlotState::Idle);
        assert!(runtime.is_bound(&s.id));
    }
    drop(pool);
    mgr.shutdown().await;
}

#[tokio::test]
async fn pooled_start_handoff_reset_crash_stop_remove_and_process_groups() {
    let (mut f, r) = init("git");
    f.config.pool.slots = 1;
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let start = |driver: &str, model: &str| {
        sessions.start_pooled(
            StartSessionOpts {
                driver: driver.into(),
                cwd: r.to_str().unwrap().into(),
                model: Some(model.into()),
                ..Default::default()
            },
            WorkspaceOptions::default(),
            SessionAdmission::LocalAdmin,
        )
    };
    assert!(start("agy", "demo").await.is_err());
    assert_eq!(released(&mgr).await.state, SlotState::Idle);
    let s = start("pi", "demo").await.unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    let expected = std::env::var("RUSTC_WRAPPER")
        .ok()
        .or_else(|| {
            slot_sccache(SccacheMode::Auto, &[])
                .1
                .remove("RUSTC_WRAPPER")
        })
        .unwrap_or_default();
    assert_eq!(get(f.dir.path(), "wrapper"), expected);
    assert!(sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: s.cwd.clone(),
            ..Default::default()
        })
        .await
        .is_err());
    sessions
        .set_runtime_with_options(&s.id, None, "second", true)
        .await
        .unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    assert_eq!(get(f.dir.path(), "wrapper"), expected);
    ctx.session_id = s.id.clone();
    ctx.cwd = PathBuf::from(&s.cwd);
    put(f.dir.path(), "sccache", "#!/bin/sh\nexit 0\n");
    let fake = f.dir.path().join("sccache");
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o700)).unwrap();
    ctx.env
        .insert("PATH".into(), f.dir.path().to_string_lossy().into_owned());
    let wrapper = std::env::var("RUSTC_WRAPPER").unwrap_or_else(|_| fake.to_str().unwrap().into());
    let show = r#"printf '%s' "$RUSTC_WRAPPER""#;
    let exec = json!({"command":"/bin/sh","args":["-c",show]});
    assert_eq!(
        call(&ctx, "system_exec", exec.clone()).await["stdout"],
        wrapper
    );
    let mut outside = exec.clone();
    outside["cwd"] = json!(r);
    assert_eq!(
        call(&ctx, "system_exec", outside).await["stdout"],
        std::env::var("RUSTC_WRAPPER").unwrap_or_default()
    );
    let mut disabled = exec.clone();
    disabled["env"] = json!({"RUSTC_WRAPPER":""});
    assert_eq!(call(&ctx, "system_exec", disabled).await["stdout"], "");
    assert_eq!(
        call(
            &ctx,
            "scripts_run",
            json!({"script":{"kind":"inline","interpreter":"/bin/sh","content":show}})
        )
        .await["stdout"],
        wrapper
    );
    assert_eq!(
        call(
            &ctx,
            "system_pipeline",
            json!({"steps":[exec,{"command":"/bin/sh","args":["-c",format!("/bin/cat; {show}")]}]})
        )
        .await["stdout"],
        wrapper.repeat(2)
    );
    assert!(ctx
        .catalog
        .get_by_tool_name("__cant_agents_start")
        .unwrap()
        .call(&ctx, json!({"task":"demo"}))
        .await
        .is_err());
    let output = f.dir.path().join("started");
    let job=call(&ctx,"background_start",json!({"script":"/bin/sh","args":["-c",format!("{show} > \"$1\"; exec /bin/sleep 30"),"demo",output]})).await;
    timeout(Duration::from_secs(5), async {
        while fs::read_to_string(&output).ok().as_ref() != Some(&wrapper) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let guard = sessions
        .pool()
        .command(&s.id, &ctx.cwd, &mut Default::default())
        .unwrap();
    sessions.reset_session(&s.id).unwrap();
    assert!(sessions
        .pool()
        .command(&s.id, &ctx.cwd, &mut Default::default())
        .is_err());
    assert!(matches!(
        sessions.pool().subscribe().unwrap().borrow().repos[0].slots[0].state,
        SlotState::Leased { .. }
    ));
    drop(guard);
    assert_eq!(released(&mgr).await.state, SlotState::Idle);
    assert_eq!(
        unsafe { libc::kill(job["pid"].as_i64().unwrap() as i32, 0) },
        -1
    );
    let next = start("pi", "next").await.unwrap();
    wait_for_status(&mut events, &next.id, SessionStatus::Idle).await;
    assert_eq!(next.cwd, s.cwd);
    assert!(mgr.list_workspaces().await.is_empty());
    assert!(sessions
        .wake_session(&s.id, false)
        .await
        .unwrap_err()
        .contains("stale"));
    let key: WorkspaceKey = serde_json::from_value(json!({"sessionId":s.id,"cwd":s.cwd})).unwrap();
    assert!(mgr
        .run(key, cant_protocol::daemon::ReplRequest::Reset)
        .await
        .unwrap_err()
        .contains("stale"));
    sessions.remove_session(&next.id).unwrap();
    assert_eq!(released(&mgr).await.state, SlotState::Idle);
    let room = mgr
        .comms()
        .open_channel(
            "cli",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("garden".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    mgr.comms()
        .add_workspace(None, &room, r.to_str().unwrap(), None)
        .unwrap();
    let crash = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_str().unwrap().into(),
                model: Some("crash".into()),
                channel: Some(room.clone()),
                handle: Some("oak".into()),
                ..Default::default()
            },
            WorkspaceOptions::default(),
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &crash.id, SessionStatus::Error).await;
    let idle = released(&mgr).await;
    assert_eq!(idle.state, SlotState::Idle);
    // A known conflict must not even advance the released slot generation.
    mgr.comms()
        .join_channel("visitor", Path::new("/workspace/oak"), &room)
        .unwrap();
    assert!(sessions.wake_session(&crash.id, false).await.is_err());
    assert_eq!(released(&mgr).await.version, idle.version);
    mgr.comms().remove_peer("visitor");
    // Explicit resume of detached Error must rebind the session's slot too.
    sessions.wake_session(&crash.id, false).await.unwrap();
    wait_for_status(&mut events, &crash.id, SessionStatus::Error).await;
    assert_eq!(released(&mgr).await.state, SlotState::Idle);
    let stop = start("pi", "demo").await.unwrap();
    wait_for_status(&mut events, &stop.id, SessionStatus::Idle).await;
    put(Path::new(&stop.cwd), "base", "pending");
    sessions.stop_session(&stop.id).unwrap();
    let dirty = released(&mgr).await;
    assert!(matches!(
        dirty.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));
    ctx.session_id = "cli-demo".into();
    let args = json!({"slotId":dirty.id,"sessionId":stop.id,"expectedVersion":dirty.version,"confirm":true});
    assert_eq!(
        call(&ctx, "workspaces_discard", args).await["state"]["kind"],
        "idle"
    );
    mgr.shutdown().await;
}

#[tokio::test]
async fn managed_headless_peer_keeps_room_provenance_until_cleanup() {
    use cant_protocol::daemon::AgentRole;
    let f = Fixture::new();
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions
        .pool()
        .boot_with_backend(&mgr, &f.config, f.backend.clone())
        .await
        .unwrap();
    let mut events = sessions.subscribe_events();
    let source = ctx.cwd.canonicalize().unwrap().display().to_string();
    let parent = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: source.clone(),
            role: AgentRole::Steward,
            channel: Some("#garden".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &parent.id, SessionStatus::Idle).await;
    ctx.session_id = parent.id;
    let room = parent.channel_id.unwrap();
    let mounted = ctx.comms.add_workspace(None, &room, &source, None).unwrap();
    let detach = || {
        ctx.comms
            .set_workspaces(None, &room, vec![], Some(mounted.workspaces_rev))
    };

    // Pause after the reservation has committed but before a lease exists.
    f.backend.pause.store(true, Ordering::SeqCst);
    let caller = ctx.clone();
    let start = tokio::spawn(async move {
        call(
            &caller,
            "sessions_start",
            json!({"driver":"pi", "cwd":source, "workspace":{}}),
        )
        .await
    });
    timeout(Duration::from_secs(5), f.backend.entered.notified())
        .await
        .unwrap();
    assert!(detach().unwrap_err().contains("pooled slots"));
    f.backend.resume.notify_one();
    let child = start.await.unwrap();
    let id = child["id"].as_str().unwrap();
    let ready = wait_for_status(&mut events, id, SessionStatus::Idle).await;
    assert!(ready.channel_id.is_none());
    assert!(!ctx
        .comms
        .channel_summary(None, &room)
        .unwrap()
        .member_ids
        .contains(&ready.id));
    assert!(detach().unwrap_err().contains("pooled slots"));

    let slot = f.record();
    f.backend
        .tree
        .lock()
        .unwrap()
        .get_mut(&slot.id)
        .unwrap()
        .dirty = Some(DirtyReason::Edits);
    sessions.stop_session(id).unwrap();
    let dirty = released(&mgr).await;
    assert!(matches!(
        dirty.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));
    assert!(detach().unwrap_err().contains("pooled slots"));
    let args =
        json!({"slotId":dirty.id,"expectedVersion":dirty.version,"sessionId":id,"confirm":true});
    assert_eq!(
        call(&ctx, "workspaces_discard", args).await["state"]["kind"],
        "idle"
    );
    assert!(detach().unwrap().workspaces.is_empty());
    mgr.shutdown().await;
}

#[tokio::test]
async fn room_authority_and_aliases_do_not_cross_session_or_lease_kind() {
    use crate::comms::OpenChannelOpts;
    use cant_protocol::daemon::{AgentRole, ChannelWorkspace, DaemonEvent};
    let (f, r) = init("git");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let mut callers = Vec::new();
    for name in ["north", "south"] {
        let room = ctx
            .comms
            .open_channel(
                "cli-demo",
                &r,
                OpenChannelOpts {
                    name: Some(name.into()),
                    workspaces: vec![ChannelWorkspace {
                        path: r.to_str().unwrap().into(),
                        label: None,
                        added_by: None,
                    }],
                    ..Default::default()
                },
            )
            .unwrap()
            .channel;
        let s = sessions
            .start_session(StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_str().unwrap().into(),
                role: AgentRole::Steward,
                channel: Some(room.id),
                ..Default::default()
            })
            .await
            .unwrap();
        wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
        callers.push(s);
    }
    ctx.session_id = callers[0].id.clone();
    let mut outsider = ctx.clone();
    outsider.session_id = callers[1].id.clone();
    let grant = call(&ctx, "workspaces_acquire", json!({"repo":r})).await;
    let room = callers[0].channel_id.as_deref().unwrap();
    let detach = || {
        ctx.comms
            .set_workspaces(Some(&ctx.session_id), room, vec![], Some(0))
    };
    assert!(detach().unwrap_err().contains("pooled slots"));
    let other = callers[1].channel_id.as_deref().unwrap();
    ctx.comms
        .set_workspaces(None, other, vec![], Some(0))
        .unwrap();
    ctx.comms
        .add_workspace(None, other, r.to_str().unwrap(), None)
        .unwrap();
    assert!(grant["leaseId"]
        .as_str()
        .unwrap()
        .starts_with("cant_handle_"));
    let listed = call(&outsider, "workspaces_list", json!({})).await;
    assert_eq!(listed["repos"][0]["slots"], json!([]));
    let release = json!({"slotId":grant["slotId"],"leaseId":grant["leaseId"]});
    assert!(ctx
        .catalog
        .get_by_tool_name("__cant_workspaces_release")
        .unwrap()
        .call(&outsider, release.clone())
        .await
        .is_err());
    let receipt = sessions
        .begin_managed_repl(
            crate::sessions::ReplAdmission::Plain(&ctx.session_id),
            "demo".into(),
            "repl".into(),
            "done".into(),
            None,
            None,
        )
        .unwrap();
    let reply = crate::sessions::tests::repl_reply(grant.to_string());
    assert!(sessions.complete_managed_repl(receipt, true, &reply, reply.text.clone(), None));
    loop {
        if let (
            _,
            DaemonEvent::SessionActivity {
                output: Some(text), ..
            },
        ) = events.recv().await.unwrap()
        {
            assert!(!text.contains("cant_handle_") && !text.contains("cant_lease_"));
            break;
        }
    }
    let path = Path::new(grant["path"].as_str().unwrap());
    put(path, "base", "local");
    let dirty = call(&ctx, "workspaces_release", release.clone()).await;
    assert!(detach().unwrap_err().contains("pooled slots"));
    assert!(ctx
        .comms
        .remove_workspace(None, room, r.to_str().unwrap())
        .unwrap_err()
        .contains("pooled slots"));
    let mut discard = json!({"slotId":dirty["id"],"expectedVersion":dirty["version"],"confirm":true,"sessionId":ctx.session_id});
    let cap = ctx
        .catalog
        .get_by_tool_name("__cant_workspaces_discard")
        .unwrap();
    assert!(
        cap.call(&ctx, discard.clone()).await.is_err(),
        "a standalone owner is not a bound session"
    );
    discard.as_object_mut().unwrap().remove("sessionId");
    discard["leaseId"] = grant["leaseId"].clone();
    assert_eq!(
        cap.call(&ctx, discard).await.unwrap()["state"]["kind"],
        "idle"
    );
    assert!(sessions
        .pool()
        .credential(
            &ctx.session_id,
            &SlotId(grant["slotId"].as_str().unwrap().into()),
            &LeaseId(grant["leaseId"].as_str().unwrap().into())
        )
        .is_err());
    let peer=call(&ctx,"sessions_start",json!({"driver":"pi","cwd":r,"channel":callers[0].channel_id,"workspace":{"task":"example"}})).await;
    let id = peer["id"].as_str().unwrap();
    wait_for_status(&mut events, id, SessionStatus::Idle).await;
    assert!(!peer.to_string().contains("leaseId"));
    put(path, "base", "peer");
    sessions.stop_session(id).unwrap();
    let dirty = released(&mgr).await;
    let args =
        json!({"slotId":dirty.id,"expectedVersion":dirty.version,"sessionId":id,"confirm":true});
    assert!(cap.call(&outsider, args.clone()).await.is_err());
    assert_eq!(cap.call(&ctx, args).await.unwrap()["state"]["kind"], "idle");
    use crate::capabilities::workspaces::Caller;
    let old = Caller::resolve(sessions, &ctx.comms, &ctx.session_id).unwrap();
    sessions.reset_session(&ctx.session_id).unwrap();
    sessions.wake_session(&ctx.session_id, false).await.unwrap();
    wait_for_status(&mut events, &ctx.session_id, SessionStatus::Idle).await;
    let new = Caller::resolve(sessions, &ctx.comms, &ctx.session_id).unwrap();
    assert!(!old.same_runtime(&new));
    assert!(detach().unwrap().workspaces.is_empty());
    mgr.shutdown().await;
}

#[tokio::test]
async fn clean_restart_retains_bound_provenance_and_only_exact_cleanup_authority() {
    let (mut f, r) = init("git");
    let (mgr, _) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let s = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_str().unwrap().into(),
                ..Default::default()
            },
            WorkspaceOptions::default(),
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    put(Path::new(&s.cwd), "base", "reviewed");
    cmd(Path::new(&s.cwd), "git commit -am update");
    mgr.shutdown().await;
    f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
    let (mgr, ctx) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    // Resuming after a clean restart re-leases the session's own ReadyToLand slot.
    let mut events = mgr.sessions().subscribe_events();
    mgr.sessions().wake_session(&s.id, false).await.unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    assert_eq!(get(Path::new(&s.cwd), "base"), "reviewed");
    // Stopping releases the slot back to ReadyToLand with exact cleanup authority.
    mgr.sessions().stop_session(&s.id).unwrap();
    assert!(mgr.sessions().wake_session(&s.id, false).await.is_err());
    let slot = released(&mgr).await;
    ready(&slot);
    let cap = ctx
        .catalog
        .get_by_tool_name("__cant_workspaces_land")
        .unwrap();
    let mut args =
        json!({"slotId":slot.id,"expectedVersion":slot.version,"sessionId":"sess_other"});
    assert!(cap.call(&ctx, args.clone()).await.is_err());
    args["sessionId"] = json!(s.id);
    let mut stale = args.clone();
    stale["expectedVersion"] = json!(slot.version.0 - 1);
    assert!(cap.call(&ctx, stale).await.is_err());
    assert_eq!(cap.call(&ctx, args).await.unwrap()["state"]["kind"], "idle");
    assert_eq!(get(&r, "base"), "reviewed");
    mgr.shutdown().await;
}

#[tokio::test]
async fn jj_pooled_socket_start_and_bound_landing() {
    if !jj_available() {
        return;
    }
    let (f, r) = init("no-colocate");
    let (mgr, _) = manager(&f);
    let socket = f.dir.path().join("daemon.sock");
    let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
    let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
    let mut events = mgr.sessions().subscribe_events();
    let request=serde_json::from_value(json!({"type":"session_start_pooled","driver":"pi","cwd":r,"workspace":{"baseRef":"trunk"}})).unwrap();
    let reply = send_daemon_request_if_running(&socket, &request)
        .await
        .unwrap()
        .unwrap();
    let DaemonResponse::SessionStarted { session } = reply else {
        panic!("pooled start failed: {reply:?}")
    };
    wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
    let path = Path::new(&session.cwd);
    assert_ne!(path, r);
    put(path, "base", "pending");
    cmd(path, "jj commit -m update");
    mgr.sessions().stop_session(&session.id).unwrap();
    let slot = released(&mgr).await;
    ready(&slot);
    let result = rpc(
        &socket,
        json!({"op":"land","slotId":slot.id,"expectedVersion":slot.version,"sessionId":session.id}),
    )
    .await;
    assert!(matches!(
        result,
        PoolReply::Updated {
            slot: SlotSummary {
                state: SlotState::Idle,
                ..
            }
        }
    ));
    crate::daemon::shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn invalid_config_disables_pool_not_ordinary_sessions() {
    let mut f = Fixture::new();
    f.config
        .parse_errors
        .insert(crate::config::ConfigSection::Pool);
    let (mgr, ctx) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    assert!(matches!(
        mgr.sessions().pool().manager(),
        Err(PoolError::InvalidConfig)
    ));
    assert!(!f.config.pool_dir.unwrap().exists());
    let s = mgr
        .sessions()
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: ctx.cwd.to_str().unwrap().into(),
            ..Default::default()
        })
        .await
        .unwrap();
    mgr.sessions().stop_session(&s.id).unwrap();
    mgr.shutdown().await;
}

#[tokio::test]
async fn blocking_mutations_outlive_aborted_calls_and_reject_reassigned_paths() {
    use std::os::unix::fs::OpenOptionsExt;
    let (f, r) = init("git");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let start = || {
        sessions.start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_str().unwrap().into(),
                ..Default::default()
            },
            WorkspaceOptions::default(),
            SessionAdmission::LocalAdmin,
        )
    };
    let first = start().await.unwrap();
    wait_for_status(&mut events, &first.id, SessionStatus::Idle).await;
    // Source cwd, absolute path, with the final parent behind a symlink.
    ctx.session_id = first.id.clone();
    let alias = f.dir.path().join("alias");
    symlink(&first.cwd, &alias).unwrap();
    cmd(&alias, "mkfifo gate");
    let gate = alias.join("gate");
    let writer = ctx.clone();
    let args = json!({"path":gate,"edits":[{"oldText":"original","newText":"original"}]});
    let edit = ctx.catalog.get_by_tool_name("edit").unwrap();
    let handle = tokio::spawn(async move { edit.call(&writer, args).await });
    // Opening the other end proves the blocking closure is already running.
    let mut fifo = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(file) = fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&gate)
            {
                break file;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
    fs::remove_file(&gate).unwrap();
    // Force a no-op edit to complete only after stop, without leaving edits.
    sessions.stop_session(&first.id).unwrap();
    let denied = ctx.catalog.get_by_tool_name("write").unwrap();
    let create = json!({"path":alias.join("new/note"),"content":"late"});
    assert!(denied.call(&ctx, create.clone()).await.is_err());
    assert!(timeout(Duration::from_millis(200), released(&mgr))
        .await
        .is_err());
    std::io::Write::write_all(&mut fifo, b"original").unwrap();
    drop(fifo);
    assert_eq!(released(&mgr).await.state, SlotState::Idle);
    let next = start().await.unwrap();
    assert_eq!(first.cwd, next.cwd);
    assert!(denied.call(&ctx, create.clone()).await.is_err());
    assert!(!alias.join("new").exists());
    ctx.session_id = next.id;
    denied.call(&ctx, create).await.unwrap();
    assert_eq!(get(&alias, "new/note"), "late");
    mgr.shutdown().await;
}

#[tokio::test]
async fn broken_runner_pipe_rolls_back_only_undelivered_results() {
    use crate::{executor::RunnerExecutor, runner_process::RunnerCommand};
    use cant_protocol::runner::{Bindings, Program, RunnerExecution};
    let (f, r) = init("git");
    let (mgr, ctx) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    for (path, args, delivered) in [
        ("workspaces/acquire", json!({"repo":r}), false),
        (
            "sessions/start",
            json!({"cwd":r,"driver":"pi","workspace":{}}),
            false,
        ),
        (
            "sessions/start",
            json!({"cwd":r,"driver":"pi","workspace":{}}),
            true,
        ),
    ] {
        let request = json!({"type":"tool_call","runId":"r1","callId":"c1","request":{"kind":"path","path":path.split('/').collect::<Vec<_>>(),"args":args}});
        let script = r#"echo '{"type":"ready","protocolVersion":1,"runner":{"id":"demo","programFormat":"janet"}}'
read -r frame
if [ "$2" = false ]; then exec 0<&-; fi
printf '%s\n' "$1"
if [ "$2" = false ]; then exec sleep 15; fi
read -r reply
echo '{"type":"complete","runId":"r1","ok":false}'"#;
        let mut executor = RunnerExecutor::new(RunnerCommand {
            executable: "/bin/sh".into(),
            args: vec![
                "-c".into(),
                script.into(),
                "demo".into(),
                request.to_string().into(),
                delivered.to_string().into(),
            ],
        })
        .with_timeouts(Duration::from_secs(3), Duration::from_secs(8));
        let execution = RunnerExecution {
            program: Program {
                format: "janet".into(),
                source: "demo".into(),
                repl: None,
            },
            inputs: Default::default(),
            script_bindings: vec![],
            bindings: Bindings {
                api_paths: vec![],
                spread_api_paths: vec![],
                language_bindings: Value::Null,
            },
        };
        let result = executor.execute(execution, ctx.clone()).await;
        if delivered {
            assert!(matches!(
                result,
                Err(crate::executor::ExecutorError::Guest { .. })
            ));
            assert!(matches!(
                mgr.sessions().pool().subscribe().unwrap().borrow().repos[0].slots[0].state,
                SlotState::Leased { .. }
            ));
        } else {
            assert!(
                matches!(result,Err(crate::executor::ExecutorError::Runtime{ref message,..}) if message.contains("writing runner frame"))
            );
            assert_eq!(released(&mgr).await.state, SlotState::Idle);
        }
    }
    mgr.shutdown().await;
}

#[tokio::test]
async fn leader_exit_terminates_lingering_group_even_if_wait_is_cancelled() {
    let (f, r) = init("git");
    let (mgr, _) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let s = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_str().unwrap().into(),
                ..Default::default()
            },
            WorkspaceOptions::default(),
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    let writer = sessions
        .pool()
        .command(&s.id, Path::new(&s.cwd), &mut Default::default())
        .unwrap();
    let child = tokio::process::Command::new("/bin/sh")
        .args(["-c", "(sleep 1; echo late > escaped) & exit 0"])
        .current_dir(f.dir.path())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut group = runtime::GroupChild::from(child);
    group.supervise(&writer);
    drop(writer);
    // Give the leader time to exit before dropping the waiter. The owner,
    // not this cancelled future, must signal descendants and finish reaping.
    let _ = timeout(Duration::from_millis(200), group.wait()).await;
    drop(group);
    sessions.stop_session(&s.id).unwrap();
    let slot = released(&mgr).await;
    assert!(matches!(
        slot.state,
        SlotState::Idle
            | SlotState::Dirty {
                reason: DirtyReason::WriterUnverified,
                ..
            }
    ));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(!f.dir.path().join("escaped").exists());
    mgr.shutdown().await;
}

#[tokio::test]
async fn ctx_branch_pooled_lost_delivery_rollback_releases_child_and_lease() {
    use crate::comms::OpenChannelOpts;
    use crate::store::context::{FrameKind, NewContextFrame};
    use cant_protocol::daemon::ChannelWorkspace;

    let (mut f, r) = init("git");
    f.config.pool.slots = 1;
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = ctx
        .comms
        .open_channel(
            "cli-demo",
            &r,
            OpenChannelOpts {
                name: Some("branch-pool".into()),
                workspaces: vec![ChannelWorkspace {
                    path: r.to_str().unwrap().into(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    // Parent managed session bound to the mounted room creates a checkpoint.
    let parent = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_str().unwrap().into(),
            channel: Some(room.id.clone()),
            handle: Some("branch-parent".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &parent.id, SessionStatus::Idle).await;
    mgr.store()
        .append_context_frame(NewContextFrame {
            session_id: parent.id.clone(),
            channel_id: None,
            kind: FrameKind::User,
            summary: None,
            body: "Parent pooled mission".into(),
            pinned: true,
            refs: None,
            created_at_ms: 100,
        })
        .unwrap();
    ctx.session_id = parent.id.clone();
    ctx.cwd = r.clone();

    let cp_cap = ctx
        .catalog
        .get_by_api_path(&["ctx".into(), "checkpoint".into()])
        .unwrap();
    let cp = cp_cap
        .call(&ctx, json!({ "brief": "Pooled seed", "rotate": false }))
        .await
        .unwrap();
    let cp_id = cp["id"].as_str().unwrap().to_owned();

    // Call ctx/branch with a pooled workspace and simulate lost runner delivery by invoking delivery_rollback!
    let branch_cap = ctx
        .catalog
        .get_by_api_path(&["ctx".into(), "branch".into()])
        .unwrap();
    let branched = branch_cap
        .call(
            &ctx,
            json!({
                "id": cp_id,
                "driver": "pi",
                "cwd": r.to_str().unwrap(),
                "handle": "pooled-child",
                "workspace": { "task": "branch test" }
            }),
        )
        .await
        .unwrap();
    let child_id = branched["sessionId"].as_str().unwrap().to_owned();
    assert!(sessions.has_session(&child_id));
    assert!(
        sessions.pool().is_bound(&child_id),
        "pooled ctx/branch child must be bound to its acquired workspace slot"
    );

    let rollback = branch_cap
        .delivery_rollback(&ctx, &branched)
        .expect("pooled ctx/branch must provide a delivery_rollback closure");
    rollback();

    assert!(
        !sessions.has_session(&child_id),
        "lost-delivery rollback must remove the orphaned branched child"
    );
    let slot = released(&mgr).await;
    assert_eq!(
        slot.state,
        SlotState::Idle,
        "lost-delivery rollback must release the pooled workspace lease back to Idle"
    );
    mgr.shutdown().await;
}

#[tokio::test]
async fn drain_fences_new_pool_starts_but_keeps_the_writer_until_eof() {
    let (f, repo) = init("git");
    let (mgr, _) = manager(&f);
    put(
        f.dir.path(),
        "driver.sh",
        r#"read -r init
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
if ! read -r command; then echo closed > "$1"; fi"#,
    );
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let start = || {
        sessions.start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: repo.to_string_lossy().into_owned(),
                ..Default::default()
            },
            WorkspaceOptions::default(),
            SessionAdmission::LocalAdmin,
        )
    };
    let session = start().await.unwrap();
    wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;
    drop(sessions.request_shutdown(Some(5000)).unwrap());
    assert!(start().await.unwrap_err().contains("draining"));
    assert!(sessions
        .pool()
        .guard_repl(&session.id, Path::new(&session.cwd))
        .is_ok());
    mgr.shutdown().await;
    assert_eq!(get(f.dir.path(), "wrapper").trim(), "closed");
}

#[tokio::test]
async fn panic_before_supervisor_spawn_revokes_admission_and_releases() {
    let (f, r) = init("git");
    let (mgr, _) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    let sessions = mgr.sessions().clone();
    let mut events = sessions.subscribe_events();
    sessions
        .panic_before_supervisor
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let task = tokio::spawn(async move {
        sessions
            .start_pooled(
                StartSessionOpts {
                    driver: "pi".into(),
                    cwd: r.to_str().unwrap().into(),
                    ..Default::default()
                },
                WorkspaceOptions::default(),
                SessionAdmission::LocalAdmin,
            )
            .await
    });
    let (id, _) = events.recv().await.unwrap();
    assert!(task.await.unwrap_err().is_panic());
    assert!(mgr.sessions().live_summary(&id).is_none());
    assert!(mgr.sessions().wake_session(&id, false).await.is_err());
    assert_eq!(released(&mgr).await.state, SlotState::Idle);
    mgr.shutdown().await;
}

async fn rpc(socket: &Path, args: Value) -> PoolReply {
    let req = DaemonRequest::WorkspacePool {
        request: serde_json::from_value(args).unwrap(),
    };
    let resp = send_daemon_request_if_running(socket, &req)
        .await
        .unwrap()
        .unwrap();
    let DaemonResponse::WorkspacePool { reply } = resp else {
        panic!("expected workspace reply")
    };
    reply
}

#[tokio::test]
async fn pool_socket_repl_parity_and_opt_in_snapshots() {
    let (f, r) = init("git");
    let (mgr, ctx) = manager(&f);
    let socket = f.dir.path().join("daemon.sock");
    let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
    let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
    use crate::transport::client::WsClient;
    use cant_protocol::daemon::{WsClientFrame, WsServerFrame};
    let mut legacy = WsClient::connect_unix(&socket).await.unwrap();
    legacy
        .send_frame(&WsClientFrame::Sync {
            epoch: None,
            since: None,
            session_id: None,
            include_channels: true,
            include_channel_updates: false,
            include_workspace_pool: false,
            include_output: true,
        })
        .await
        .unwrap();
    assert!(matches!(
        legacy.recv_frame().await.unwrap(),
        Some(WsServerFrame::Synced { .. })
    ));
    let mut stream = WsClient::connect_unix(&socket).await.unwrap();
    stream
        .send_frame(&WsClientFrame::Sync {
            epoch: None,
            since: None,
            session_id: None,
            include_channels: true,
            include_channel_updates: false,
            include_workspace_pool: true,
            include_output: true,
        })
        .await
        .unwrap();
    assert!(matches!(
        stream.recv_frame().await.unwrap(),
        Some(WsServerFrame::Synced { .. })
    ));
    assert!(matches!(
        stream.recv_frame().await.unwrap(),
        Some(WsServerFrame::Event {
            event: cant_protocol::daemon::DaemonEvent::WorkspacePoolUpdated { .. },
            ..
        })
    ));
    for repl_acquire in [false, true] {
        let grant = if repl_acquire {
            serde_json::from_value(call(&ctx, "workspaces_acquire", json!({"repo":r})).await)
                .unwrap()
        } else {
            let PoolReply::Granted { grant } = rpc(
                &socket,
                json!({"op":"acquire","repo":r,"task":"é".repeat(2048)}),
            )
            .await
            else {
                panic!()
            };
            grant
        };
        let listed = call(&ctx, "workspaces_list", json!({})).await;
        let PoolReply::Snapshot { snapshot } = rpc(&socket, json!({"op":"list"})).await else {
            panic!()
        };
        assert_eq!(json!(snapshot), listed);
        if let SlotState::Leased { task, .. } = &snapshot.repos[0].slots[0].state {
            assert!(task.len() <= 256);
        }
        let mut full = snapshot.clone();
        full.repos[0].slots = vec![snapshot.repos[0].slots[0].clone(); 64];
        full.repos = vec![full.repos[0].clone(); crate::config::MAX_POOL_SLOTS / 64];
        cant_protocol::runner::encode_frame(
            &WsServerFrame::Event {
                seq: Some(1),
                event: cant_protocol::daemon::DaemonEvent::WorkspacePoolUpdated { snapshot: full },
            },
            cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES,
        )
        .unwrap();
        assert!(!listed.to_string().contains(&grant.lease_id.0));
        timeout(Duration::from_secs(5), async {
            loop {
                let frame = stream.recv_frame().await.unwrap().unwrap();
                let encoded = serde_json::to_string(&frame).unwrap();
                assert!(!encoded.contains("leaseId") && !encoded.contains(&grant.lease_id.0));
                if encoded.contains("leased") {
                    break;
                }
            }
        })
        .await
        .unwrap();
        if !repl_acquire {
            // Don't read while updates accumulate. An existing watcher can skip
            // revisions and a reconnect must immediately see the latest one.
            let pool = mgr.sessions().pool().manager().unwrap();
            let mut lagged = pool.subscribe();
            for _ in 0..32 {
                pool.renew(grant.slot_id.clone(), grant.lease_id.clone(), 300000)
                    .await
                    .unwrap();
            }
            let latest = pool.snapshot();
            lagged.changed().await.unwrap();
            assert_eq!(*lagged.borrow_and_update(), latest);
            let mut second = WsClient::connect_unix(&socket).await.unwrap();
            second
                .send_frame(&WsClientFrame::Sync {
                    epoch: None,
                    since: None,
                    session_id: None,
                    include_channels: true,
                    include_channel_updates: false,
                    include_workspace_pool: true,
                    include_output: true,
                })
                .await
                .unwrap();
            assert!(matches!(
                second.recv_frame().await.unwrap(),
                Some(WsServerFrame::Synced { .. })
            ));
            let WsServerFrame::Event {
                event: cant_protocol::daemon::DaemonEvent::WorkspacePoolUpdated { snapshot },
                ..
            } = second.recv_frame().await.unwrap().unwrap()
            else {
                panic!("expected initial pool snapshot");
            };
            assert_eq!(json!(snapshot), json!(*latest));
            timeout(Duration::from_secs(5), async {
                loop {
                    let frame = stream.recv_frame().await.unwrap().unwrap();
                    if let WsServerFrame::Event {
                        event: cant_protocol::daemon::DaemonEvent::WorkspacePoolUpdated { snapshot },
                        ..
                    } = frame
                    {
                        if snapshot.rev == latest.rev {
                            break;
                        }
                    }
                }
            })
            .await
            .unwrap();
        }
        let mut args = json!({"slotId":grant.slot_id,"leaseId":grant.lease_id,"ttlMs":450000});
        if repl_acquire {
            args["op"] = json!("renew");
            assert!(matches!(
                rpc(&socket, args).await,
                PoolReply::Updated { .. }
            ))
        } else {
            call(&ctx, "workspaces_renew", args).await;
        }
        put(
            &grant.path,
            "base",
            if repl_acquire { "committed" } else { "edits" },
        );
        if repl_acquire {
            cmd(&grant.path, "git commit -am change");
        }
        let mut args = json!({"slotId":grant.slot_id,"leaseId":grant.lease_id});
        let slot: SlotSummary = if repl_acquire {
            args["op"] = json!("release");
            let PoolReply::Updated { slot } = rpc(&socket, args).await else {
                panic!()
            };
            slot
        } else {
            serde_json::from_value(call(&ctx, "workspaces_release", args).await).unwrap()
        };
        let mut fence =
            json!({"slotId":grant.slot_id,"leaseId":grant.lease_id,"expectedVersion":slot.version});
        if repl_acquire {
            assert_eq!(
                call(&ctx, "workspaces_land", fence).await["state"]["kind"],
                "idle"
            );
            assert_eq!(get(&r, "base"), "committed");
        } else {
            fence["op"] = json!("discard");
            fence["confirm"] = json!(true);
            let mut bypass = fence.clone();
            bypass["leaseId"] = Value::Null;
            bypass["sessionId"] = json!("sess_demo");
            assert!(matches!(
                rpc(&socket, bypass).await,
                PoolReply::Failed { .. }
            ));
            assert!(matches!(
                rpc(&socket, fence).await,
                PoolReply::Updated { .. }
            ));
        }
    }
    assert!(timeout(Duration::from_millis(50), legacy.recv_frame())
        .await
        .is_err());
    crate::daemon::shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn pooled_peer_resumes_dirty_edits_across_restart_and_rejects_foreign_or_quarantined_slots() {
    let (mut f, r) = init("git");
    let (mgr, _) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let s = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_str().unwrap().into(),
                ..Default::default()
            },
            WorkspaceOptions {
                task: Some("wip feature".into()),
                ..Default::default()
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    // Leave uncommitted tracked and untracked edits in the slot.
    put(Path::new(&s.cwd), "base", "wip-edits");
    put(Path::new(&s.cwd), "draft.txt", "keep-me");
    // Advance the source repo target ref while the slot is dirty.
    put(&r, "upstream.txt", "advanced");
    cmd(&r, "git add upstream.txt");
    cmd(&r, "git commit -m upstream");
    mgr.shutdown().await;

    // Mark an in-flight turn in SQLite so epoch reconciliation transitions the peer to Interrupted,
    // and insert a foreign non-pooled session pointing at the same slot cwd.
    {
        let db_path = f
            .config
            .persistence
            .data_dir
            .as_ref()
            .unwrap()
            .join("cant.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE sessions SET status='running', next_turn_seq=1, in_flight_turn_seq=1 WHERE id=?1",
            [&s.id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events(session_id,event_kind,in_context,turn_seq,role,body,created_at_ms,room_reply)
             VALUES (?1,'turn',0,1,'user','interrupted task',1,0)",
            [&s.id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions(id,driver,cwd,role,status,created_at,updated_at,next_turn_seq,repl_guest)
             VALUES ('sess_foreign','pi',?1,'peer','hibernated',1,1,0,'janet')",
            [&s.cwd],
        )
        .unwrap();
    }

    f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
    let (mgr, _) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    assert_eq!(
        mgr.sessions().session_history(&s.id).unwrap().0.status,
        SessionStatus::Interrupted
    );
    let slot = released(&mgr).await;
    assert!(matches!(
        slot.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));

    // A different (foreign) session pointing at the slot must be rejected.
    let foreign_err = mgr
        .sessions()
        .wake_session("sess_foreign", false)
        .await
        .unwrap_err();
    assert!(
        foreign_err.contains("Pooled working directory"),
        "unexpected foreign error: {foreign_err}"
    );

    // Resuming the owning session re-leases its own Dirty(Edits) slot and preserves edits.
    let mut events = mgr.sessions().subscribe_events();
    mgr.sessions().wake_session(&s.id, false).await.unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;
    assert!(mgr.sessions().pool().is_bound(&s.id));
    assert!(mgr
        .sessions()
        .pool()
        .writer(&s.id, Path::new(&s.cwd), true, &mut Default::default())
        .is_ok());
    let leased_slot = mgr.sessions().pool().subscribe().unwrap().borrow().repos[0].slots[0].clone();
    assert!(matches!(
        &leased_slot.state,
        SlotState::Leased {
            owner: LeaseOwner::Session { session_id, .. },
            ..
        } if session_id == &s.id
    ));
    assert_eq!(get(Path::new(&s.cwd), "base"), "wip-edits");
    assert_eq!(get(Path::new(&s.cwd), "draft.txt"), "keep-me");
    mgr.shutdown().await;

    // Quarantined slots (Incomplete, WriterUnverified) must never re-lease.
    for reason in [DirtyReason::Incomplete, DirtyReason::WriterUnverified] {
        let db_path = f
            .config
            .persistence
            .data_dir
            .as_ref()
            .unwrap()
            .join("local.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let (slot_id, record_json): (String, String) = conn
            .query_row("SELECT slot_id, record_json FROM pool_slots", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        let mut record: SlotRecord = serde_json::from_str(&record_json).unwrap();
        record.state = SlotState::Dirty {
            last_owner: LeaseOwner::Session {
                session_id: s.id.clone(),
                handle: None,
                channel_id: None,
            },
            task: "wip feature".into(),
            reason,
        };
        let updated_json = serde_json::to_string(&record).unwrap();
        conn.execute(
            "UPDATE pool_slots SET record_json=?1 WHERE slot_id=?2",
            rusqlite::params![updated_json, slot_id],
        )
        .unwrap();
        drop(conn);

        f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
        let (mgr, _) = manager(&f);
        mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
        let slot = released(&mgr).await;
        assert!(matches!(slot.state, SlotState::Dirty { reason: r, .. } if r == reason));
        let err = mgr.sessions().wake_session(&s.id, false).await.unwrap_err();
        assert!(
            mgr.sessions()
                .pool()
                .writer(&s.id, Path::new(&s.cwd), true, &mut Default::default())
                .is_err(),
            "quarantined slot ({reason:?}) must not acquire writer (err={err})"
        );
        mgr.shutdown().await;
    }

    // Real Dirty(Unsafe) on disk (checkout switched onto a named branch) must not re-lease.
    {
        let db_path = f
            .config
            .persistence
            .data_dir
            .as_ref()
            .unwrap()
            .join("local.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let (slot_id, record_json): (String, String) = conn
            .query_row("SELECT slot_id, record_json FROM pool_slots", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        let mut record: SlotRecord = serde_json::from_str(&record_json).unwrap();
        record.state = SlotState::Dirty {
            last_owner: LeaseOwner::Session {
                session_id: s.id.clone(),
                handle: None,
                channel_id: None,
            },
            task: "wip feature".into(),
            reason: DirtyReason::Edits,
        };
        conn.execute(
            "UPDATE pool_slots SET record_json=?1 WHERE slot_id=?2",
            rusqlite::params![serde_json::to_string(&record).unwrap(), slot_id],
        )
        .unwrap();
        drop(conn);
        cmd(Path::new(&s.cwd), "git checkout -b stray-branch");
        f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
        let (mgr, _) = manager(&f);
        mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
        let slot = released(&mgr).await;
        assert!(matches!(
            slot.state,
            SlotState::Dirty {
                reason: DirtyReason::Unsafe,
                ..
            }
        ));
        assert!(mgr.sessions().wake_session(&s.id, false).await.is_err());
        mgr.shutdown().await;
    }

    // Real Dirty(Missing) on disk (target branch removed from source repo) must not re-lease.
    {
        cmd(Path::new(&s.cwd), "git checkout --detach HEAD");
        cmd(&r, "git branch -m moved-branch");
        f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
        let (mgr, _) = manager(&f);
        mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
        let slot = released(&mgr).await;
        assert!(matches!(
            slot.state,
            SlotState::Dirty {
                reason: DirtyReason::Missing,
                ..
            }
        ));
        assert!(mgr.sessions().wake_session(&s.id, false).await.is_err());
        mgr.shutdown().await;
    }
}

#[tokio::test]
async fn owning_steward_prompt_resumes_pooled_interrupted_child_preserving_edits() {
    let (mut f, r) = init("git");
    const PI_REPLY: &str = r#"read -r request
printf '%s' "${RUSTC_WRAPPER-}" > "$1"
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
while read -r line; do
    echo '{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"finished"}]}}'
    echo '{"type":"agent_end"}'
    echo '{"type":"agent_settled"}'
done
"#;
    let (mgr, mut ctx) = manager(&f);
    put(f.dir.path(), "driver.sh", PI_REPLY);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();
    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("workbench".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();
    let child_val = call(
        &ctx,
        "sessions_start",
        json!({
            "driver": "pi",
            "cwd": r,
            "channel": room,
            "handle": "worker",
            "workspace": { "task": "build feature" }
        }),
    )
    .await;
    let child_id = child_val["id"].as_str().unwrap().to_string();
    let child_cwd = PathBuf::from(child_val["cwd"].as_str().unwrap());
    wait_for_status(&mut events, &child_id, SessionStatus::Idle).await;
    put(&child_cwd, "base", "child-wip");
    mgr.shutdown().await;

    // Simulate the child being interrupted mid-turn across daemon restart.
    {
        let db_path = f
            .config
            .persistence
            .data_dir
            .as_ref()
            .unwrap()
            .join("cant.db");
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE sessions SET status='running', next_turn_seq=1, in_flight_turn_seq=1 WHERE id=?1",
            [&child_id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_events(session_id,event_kind,in_context,turn_seq,role,body,created_at_ms,room_reply)
             VALUES (?1,'turn',0,1,'user','old interrupted turn',1,0)",
            [&child_id],
        )
        .unwrap();
    }

    f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
    let (mgr, mut ctx) = manager(&f);
    put(f.dir.path(), "driver.sh", PI_REPLY);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    assert_eq!(
        mgr.sessions().session_history(&child_id).unwrap().0.status,
        SessionStatus::Interrupted
    );
    let dirty = released(&mgr).await;
    assert!(matches!(
        dirty.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));

    // Owning Steward calls sessions/prompt on its interrupted pooled child.
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();
    let mut events = mgr.sessions().subscribe_events();
    call(
        &ctx,
        "sessions_prompt",
        json!({ "sessionId": child_id, "prompt": "inspect your edits and finish" }),
    )
    .await;
    wait_for_status(&mut events, &child_id, SessionStatus::Running).await;
    wait_for_status(&mut events, &child_id, SessionStatus::Idle).await;

    // Slot was re-leased preserving edits, InterruptedHold cleared, and old turn was NOT replayed.
    assert_eq!(get(&child_cwd, "base"), "child-wip");
    let (summary, turns) = mgr.sessions().session_history(&child_id).unwrap();
    assert_eq!(summary.status, SessionStatus::Idle);
    assert_eq!(summary.interrupted_turn_seq, None);
    let user_turns: Vec<&str> = turns
        .iter()
        .filter(|t| t.role == "user")
        .map(|t| t.text.as_str())
        .collect();
    assert_eq!(
        user_turns,
        vec!["old interrupted turn", "inspect your edits and finish"]
    );
    let slot = mgr.sessions().pool().subscribe().unwrap().borrow().repos[0].slots[0].clone();
    assert!(matches!(
        &slot.state,
        SlotState::Leased {
            owner: LeaseOwner::Session { session_id, .. },
            ..
        } if session_id == &child_id
    ));
    mgr.shutdown().await;
}

#[tokio::test]
async fn sessions_stop_settles_pooled_slot_before_immediate_refresh_and_land() {
    let (f, r) = init("git");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("stop-settle".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();

    // Start a pooled worker bound to a git slot and commit a change inside its slot.
    let worker = call(
        &ctx,
        "sessions_start",
        json!({
            "driver": "pi",
            "cwd": r,
            "channel": room,
            "handle": "worker",
            "workspace": { "task": "settled stop test" }
        }),
    )
    .await;
    let worker_id = worker["id"].as_str().unwrap().to_string();
    let worker_cwd = PathBuf::from(worker["cwd"].as_str().unwrap());
    wait_for_status(&mut events, &worker_id, SessionStatus::Idle).await;

    put(&worker_cwd, "base", "settled-commit");
    cmd(&worker_cwd, "git add base");
    cmd(&worker_cwd, "git commit -m settled");

    let list = call(&ctx, "workspaces_list", json!({})).await;
    let slot_id = list["repos"][0]["slots"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Immediate sessions/stop -> workspaces/refresh -> workspaces/land with ZERO sleep/retry.
    let stopped = call(&ctx, "sessions_stop", json!({ "sessionId": worker_id })).await;
    assert_eq!(stopped["stopped"], true);

    let refreshed = call(&ctx, "workspaces_refresh", json!({ "slotId": slot_id })).await;
    assert_eq!(refreshed["busy"], false);
    assert_eq!(refreshed["state"]["kind"], "ready_to_land");
    let expected_version = refreshed["version"].as_u64().unwrap();

    let landed = call(
        &ctx,
        "workspaces_land",
        json!({
            "slotId": slot_id,
            "sessionId": worker_id,
            "expectedVersion": expected_version
        }),
    )
    .await;
    assert_eq!(landed["state"]["kind"], "idle");
    assert_eq!(get(&r, "base"), "settled-commit");

    // Non-pooled session settles immediately with zero pool wait.
    let plain = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room),
            handle: Some("plain".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &plain.id, SessionStatus::Idle).await;
    let plain_stopped = call(&ctx, "sessions_stop", json!({ "sessionId": plain.id })).await;
    assert_eq!(plain_stopped["stopped"], true);

    mgr.shutdown().await;
}

#[tokio::test]
async fn daemon_session_stop_settles_pooled_slot_before_immediate_refresh() {
    let (f, r) = init("git");
    let (mgr, _) = manager(&f);
    let socket = f.dir.path().join("daemon.sock");
    let guard = DaemonSocketGuard::bind(&socket).await.unwrap();
    let server = tokio::spawn(run_daemon_with_guard(guard, mgr.clone()));
    let mut events = mgr.sessions().subscribe_events();

    let request = serde_json::from_value(json!({
        "type": "session_start_pooled",
        "driver": "pi",
        "cwd": r,
        "workspace": { "task": "daemon stop test" }
    }))
    .unwrap();
    let reply = send_daemon_request_if_running(&socket, &request)
        .await
        .unwrap()
        .unwrap();
    let DaemonResponse::SessionStarted { session } = reply else {
        panic!("pooled start failed: {reply:?}")
    };
    wait_for_status(&mut events, &session.id, SessionStatus::Idle).await;

    put(Path::new(&session.cwd), "base", "daemon-settled");
    cmd(Path::new(&session.cwd), "git add base");
    cmd(Path::new(&session.cwd), "git commit -m daemon-settled");

    let slot_id = mgr.sessions().pool().subscribe().unwrap().borrow().repos[0].slots[0]
        .id
        .clone();

    let stop_reply = send_daemon_request_if_running(
        &socket,
        &cant_protocol::daemon::DaemonRequest::SessionStop {
            session_id: session.id.clone(),
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(stop_reply, DaemonResponse::Ok));

    // Immediately refresh + land over daemon socket with no wait/retry.
    let PoolReply::Updated { slot } =
        rpc(&socket, json!({ "op": "refresh", "slotId": slot_id })).await
    else {
        panic!("expected immediate refresh to succeed after DaemonRequest::SessionStop");
    };
    assert!(!slot.busy);
    let PoolReply::Updated { slot } = rpc(
        &socket,
        json!({
            "op": "land",
            "slotId": slot.id,
            "expectedVersion": slot.version,
            "sessionId": session.id
        }),
    )
    .await
    else {
        panic!("expected immediate land to succeed after DaemonRequest::SessionStop");
    };
    assert_eq!(slot.state, SlotState::Idle);
    assert_eq!(get(&r, "base"), "daemon-settled");

    crate::daemon::shutdown_daemon(&socket).await.unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test]
async fn sessions_stop_settled_reports_timeout_while_background_cleanup_continues() {
    let (f, r) = init("git");
    let (mgr, _) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let s = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_string_lossy().into_owned(),
                ..Default::default()
            },
            WorkspaceOptions {
                task: Some("blocked release timeout".into()),
                ..Default::default()
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &s.id, SessionStatus::Idle).await;

    // Hold a live writer token so release drain blocks past the settlement deadline.
    let writer = sessions
        .pool()
        .writer(&s.id, Path::new(&s.cwd), true, &mut Default::default())
        .unwrap();
    let err = sessions
        .stop_session_settled_with_timeout(&s.id, Duration::from_millis(100))
        .await
        .expect_err("blocked release past deadline must report timeout error");
    assert!(
        err.contains("Session stopped") && err.contains("timed out"),
        "expected stop-with-timeout error, got: {err}"
    );
    assert_eq!(
        sessions.session_history(&s.id).unwrap().0.status,
        SessionStatus::Stopped
    );

    // Dropping the blocked writer lets background cleanup finish cleanly.
    drop(writer);
    let slot = released(&mgr).await;
    assert_eq!(slot.state, SlotState::Idle);
    mgr.shutdown().await;
}

#[tokio::test]
async fn sessions_stop_settled_propagates_actor_release_error() {
    let (f, r) = init("git");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("release-err".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();

    let worker = call(
        &ctx,
        "sessions_start",
        json!({
            "driver": "pi",
            "cwd": r,
            "channel": room,
            "handle": "broken-worker",
            "workspace": { "task": "release error test" }
        }),
    )
    .await;
    let worker_id = worker["id"].as_str().unwrap().to_string();
    let worker_cwd = PathBuf::from(worker["cwd"].as_str().unwrap());
    wait_for_status(&mut events, &worker_id, SessionStatus::Idle).await;

    // Corrupt slot worktree metadata so the real pool actor returns RecoveryRequired on Release.
    fs::remove_file(worker_cwd.join(".git")).unwrap();

    let stop_cap = ctx
        .catalog
        .get_by_tool_name("__cant_sessions_stop")
        .unwrap();
    let err = stop_cap
        .call(&ctx, json!({ "sessionId": worker_id }))
        .await
        .expect_err("actor release error must propagate from sessions/stop");
    let msg = err.to_string();
    assert!(
        msg.contains("Session stopped") && msg.contains("release failed"),
        "expected propagated release failure, got: {msg}"
    );
    assert_eq!(
        sessions.session_history(&worker_id).unwrap().0.status,
        SessionStatus::Stopped
    );
    mgr.shutdown().await;
}

#[tokio::test]
async fn concurrent_rebind_and_stop_fences_late_register_and_waits_for_rollback() {
    let (mut f, r) = init("git");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("rebind-fence".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();

    let worker = call(
        &ctx,
        "sessions_start",
        json!({
            "driver": "pi",
            "cwd": r,
            "channel": room,
            "handle": "worker",
            "workspace": { "task": "rebind race test" }
        }),
    )
    .await;
    let worker_id = worker["id"].as_str().unwrap().to_string();
    let worker_cwd = PathBuf::from(worker["cwd"].as_str().unwrap());
    wait_for_status(&mut events, &worker_id, SessionStatus::Idle).await;
    put(&worker_cwd, "base", "rebind-wip");
    mgr.shutdown().await;

    // Reopen daemon: worker is Hibernated with a Dirty(Edits) bound slot requiring rebind on wake.
    f.store = Arc::new(StateStore::open(&f.config.persistence).unwrap().0);
    let (mgr, mut ctx) = manager(&f);
    mgr.sessions().pool().boot(&mgr, &f.config).await.unwrap();
    let dirty = released(&mgr).await;
    let slot_id = dirty.id.clone();
    assert!(matches!(
        dirty.state,
        SlotState::Dirty {
            reason: DirtyReason::Edits,
            ..
        }
    ));

    // Wake steward so it can call workspaces/refresh after stop_session_settled.
    let mut events = mgr.sessions().subscribe_events();
    mgr.sessions()
        .wake_session(&steward.id, false)
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();

    // Pause rebind right after manager.reacquire returns Ok(grant) and before register locks state.
    let reacquired = Arc::new(tokio::sync::Notify::new());
    let proceed = Arc::new(tokio::sync::Notify::new());
    let reacquired_sig = Arc::clone(&reacquired);
    let proceed_wait = Arc::clone(&proceed);
    mgr.sessions()
        .pool()
        .set_after_reacquire_hook(Some(Arc::new(move || {
            let reacquired_sig = Arc::clone(&reacquired_sig);
            let proceed_wait = Arc::clone(&proceed_wait);
            Box::pin(async move {
                reacquired_sig.notify_one();
                proceed_wait.notified().await;
            })
        })));

    let wake_sessions = Arc::clone(mgr.sessions());
    let wake_id = worker_id.clone();
    let wake_task = tokio::spawn(async move { wake_sessions.wake_session(&wake_id, false).await });

    // Wait until manager.reacquire has actually granted the lease and hit the barrier.
    timeout(Duration::from_secs(5), reacquired.notified())
        .await
        .expect("reacquire barrier was not reached");

    let stop_sessions = Arc::clone(mgr.sessions());
    let stop_id = worker_id.clone();
    let mut stop_task =
        tokio::spawn(async move { stop_sessions.stop_session_settled(&stop_id).await });

    // stop_session_settled must wait for the in-flight rebind + rollback rather than returning early.
    assert!(
        timeout(Duration::from_millis(80), &mut stop_task)
            .await
            .is_err(),
        "stop_session_settled returned before paused rebind rolled back"
    );

    // Release barrier: rebind sees the incremented close epoch, fences late register, and rolls back.
    proceed.notify_one();
    stop_task
        .await
        .unwrap()
        .expect("stop_session_settled should succeed once rollback finishes");
    assert!(
        wake_task.await.unwrap().is_err(),
        "fenced wake_session must fail after concurrent stop"
    );
    assert_eq!(
        mgr.sessions().session_history(&worker_id).unwrap().0.status,
        SessionStatus::Stopped
    );

    // Immediate workspaces/refresh sees the settled dirty slot on the very first call (not Leased/Busy).
    let refreshed = call(&ctx, "workspaces_refresh", json!({ "slotId": slot_id })).await;
    assert_eq!(refreshed["busy"], false);
    assert_eq!(refreshed["state"]["kind"], "dirty");
    mgr.shutdown().await;
}

#[tokio::test]
async fn sessions_stop_settles_standalone_acquired_lease_and_plain_session_has_zero_wait() {
    let (f, r) = init("git");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("standalone-settle".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;
    let peer = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("standalone-peer".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

    // Plain (non-bound) peer acquires a standalone (bound = false) lease via workspaces/acquire.
    ctx.session_id = peer.id.clone();
    ctx.cwd = r.clone();
    let grant = call(
        &ctx,
        "workspaces_acquire",
        json!({ "repo": r, "task": "standalone lease" }),
    )
    .await;
    let slot_id = grant["slotId"].as_str().unwrap().to_string();

    // Steward stops peer: stop_session_settled awaits the standalone lease release too.
    ctx.session_id = steward.id.clone();
    let stopped = call(&ctx, "sessions_stop", json!({ "sessionId": peer.id })).await;
    assert_eq!(stopped["stopped"], true);

    // Immediate workspaces/list shows the standalone slot cleanly settled to Idle (not Leased/Busy).
    let list = call(&ctx, "workspaces_list", json!({})).await;
    let slot = list["repos"][0]["slots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["id"] == slot_id)
        .unwrap();
    assert_eq!(slot["busy"], false);
    assert_eq!(slot["state"]["kind"], "idle");

    // Plain session owning no leases settles immediately with zero pool wait.
    let plain = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room),
            handle: Some("plain-zero-wait".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &plain.id, SessionStatus::Idle).await;
    assert!(sessions.pool().close_session_waiters(&plain.id).is_empty());
    let plain_stopped = call(&ctx, "sessions_stop", json!({ "sessionId": plain.id })).await;
    assert_eq!(plain_stopped["stopped"], true);

    mgr.shutdown().await;
}

#[tokio::test]
async fn workspaces_reset_and_target_ref_land_repl_surface() {
    let (f, r) = init("git");
    put(&r, ".gitignore", "/target/\n.cargo/\n**/target/\n.env\n");
    cmd(&r, "git add .gitignore");
    cmd(&r, "git commit -m ignore-strays");
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    // Verify workspaces/reset and workspaces/land :target-ref schemas are registered.
    let reset_cap = ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "reset".into()])
        .expect("workspaces.reset capability registered");
    assert_eq!(reset_cap.meta().tool_name, "__cant_workspaces_reset");
    let reset_props = &reset_cap.meta().params_schema["properties"];
    assert!(reset_props.get("slotId").is_some());
    assert!(reset_props.get("expectedVersion").is_some());
    assert!(reset_props.get("confirm").is_some());

    let land_cap = ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "land".into()])
        .expect("workspaces.land capability registered");
    assert!(land_cap.meta().params_schema["properties"]
        .get("targetRef")
        .is_some());

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("reset-repl-room".into()),
                topic: Some("N23 test".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    let peer = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_string_lossy().into_owned(),
                channel: Some(room.clone()),
                handle: Some("worker".into()),
                ..Default::default()
            },
            WorkspaceOptions {
                task: Some("n23-repl-reset".into()),
                base_ref: None,
                node: None,
                labels: Vec::new(),
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

    let slot_path = PathBuf::from(&peer.cwd);
    sentinel(&slot_path);
    fs::create_dir_all(slot_path.join(".cargo")).unwrap();
    put(&slot_path, ".cargo/config.toml", "[build]\n");
    fs::create_dir_all(slot_path.join("crates/foo/target/debug")).unwrap();
    put(&slot_path, "crates/foo/target/debug/bin", "artifact");
    put(&slot_path, "dirty.txt", "edits");

    let onlooker = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("onlooker".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &onlooker.id, SessionStatus::Idle).await;

    ctx.session_id = steward.id.clone();
    // Stopping a peer whose slot has stray gitignored files marks the slot dirty (unsafe).
    let stop_cap = ctx
        .catalog
        .get_by_tool_name("__cant_sessions_stop")
        .unwrap();
    let _ = stop_cap.call(&ctx, json!({ "sessionId": peer.id })).await;

    let list = call(&ctx, "workspaces_list", json!({})).await;
    let slot = &list["repos"][0]["slots"][0];
    let slot_id = slot["id"].as_str().unwrap().to_string();
    let version = slot["version"].as_u64().unwrap();

    // Non-steward peer cannot invoke workspaces/reset.
    ctx.session_id = onlooker.id.clone();
    let err = reset_cap
        .call(
            &ctx,
            json!({ "slotId": slot_id, "expectedVersion": version, "confirm": true }),
        )
        .await
        .unwrap_err();
    assert!(err.message().contains("unsafe"));

    // confirm=false is rejected for steward.
    ctx.session_id = steward.id.clone();
    let err = reset_cap
        .call(
            &ctx,
            json!({ "slotId": slot_id, "expectedVersion": version, "confirm": false }),
        )
        .await
        .unwrap_err();
    assert!(err.message().contains("invalid"));

    // Symlink escape inside the slot is refused via REPL with the exact relative path.
    let outside = f.dir.path().join("outside-repl.txt");
    fs::write(&outside, "keep-outside").unwrap();
    symlink(&outside, slot_path.join("escape_link")).unwrap();
    let sym_err = reset_cap
        .call(
            &ctx,
            json!({ "slotId": slot_id, "expectedVersion": version, "confirm": true }),
        )
        .await
        .unwrap_err();
    assert!(
        sym_err.message().contains("escape_link"),
        "expected offending path in REPL WorkspaceError, got: {}",
        sym_err.message()
    );
    assert_eq!(fs::read_to_string(&outside).unwrap(), "keep-outside");
    fs::remove_file(slot_path.join("escape_link")).unwrap();

    // After removing the symlink, steward resets the dirty/incomplete slot with stray
    // .cargo/config.toml & nested target in ONE call while preserving root target/warm.
    let list_after_sym = call(&ctx, "workspaces_list", json!({})).await;
    let ver_after_sym = list_after_sym["repos"][0]["slots"][0]["version"]
        .as_u64()
        .unwrap();
    let reset_ok = call(
        &ctx,
        "workspaces_reset",
        json!({ "slotId": slot_id, "expectedVersion": ver_after_sym, "confirm": true }),
    )
    .await;
    assert_eq!(reset_ok["state"]["kind"], "idle");
    assert!(!slot_path.join(".cargo/config.toml").exists());
    assert!(!slot_path.join("crates/foo/target").exists());
    assert_eq!(get(&slot_path, "target/warm"), "kept");

    // Start a second bound peer, commit, stop, and land via REPL onto :target-ref feat/repl!
    let peer2 = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_string_lossy().into_owned(),
                channel: Some(room.clone()),
                handle: Some("worker2".into()),
                ..Default::default()
            },
            WorkspaceOptions {
                task: Some("n23-repl-land".into()),
                base_ref: None,
                node: None,
                labels: Vec::new(),
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &peer2.id, SessionStatus::Idle).await;
    let trunk_before = cmd(&r, "git rev-parse refs/heads/trunk");
    let slot2_path = PathBuf::from(&peer2.cwd);
    put(&slot2_path, "repl_feature.txt", "hi\n");
    cmd(&slot2_path, "git add repl_feature.txt");
    cmd(&slot2_path, "git commit -m repl-feature");
    let expected_head = cmd(&slot2_path, "git rev-parse HEAD");

    ctx.session_id = steward.id.clone();
    call(&ctx, "sessions_stop", json!({ "sessionId": peer2.id })).await;
    let list2 = call(&ctx, "workspaces_list", json!({})).await;
    let slot2 = &list2["repos"][0]["slots"][0];
    let slot2_id = slot2["id"].as_str().unwrap().to_string();
    let slot2_ver = slot2["version"].as_u64().unwrap();

    let landed = call(
        &ctx,
        "workspaces_land",
        json!({
            "slotId": slot2_id,
            "sessionId": peer2.id,
            "expectedVersion": slot2_ver,
            "targetRef": "feat/repl",
        }),
    )
    .await;
    assert_eq!(landed["state"]["kind"], "idle");
    assert_eq!(cmd(&r, "git rev-parse refs/heads/trunk"), trunk_before);
    assert_eq!(cmd(&r, "git rev-parse refs/heads/feat/repl"), expected_head);

    mgr.shutdown().await;
}

#[tokio::test]
async fn set_cwd_rejects_bound_pooled_slot_and_standalone_workspace_lease() {
    let (f, r) = init("git");
    let other_dir = tempfile::tempdir().unwrap();
    let other_canon = std::fs::canonicalize(other_dir.path())
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("pool-cwd".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            handle: Some("steward".into()),
            role: cant_protocol::daemon::AgentRole::Steward,
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    // 1. Bound pooled worker must be rejected by set_cwd.
    let bound = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_string_lossy().into_owned(),
                channel: Some(room.clone()),
                handle: Some("bound-worker".into()),
                parent_session_id: Some(steward.id.clone()),
                ..Default::default()
            },
            WorkspaceOptions {
                task: Some("bound cwd test".into()),
                base_ref: None,
                node: None,
                labels: Vec::new(),
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &bound.id, SessionStatus::Idle).await;
    let bound_err = sessions
        .set_cwd(&bound.id, &other_canon)
        .await
        .expect_err("bound pooled session must reject set_cwd");
    assert!(
        bound_err.contains("pooled workspace slot"),
        "unexpected error: {bound_err}"
    );

    // 2. Unpooled session holding a standalone workspaces/acquire lease must be rejected,
    //    and once the lease is released, set_cwd succeeds cleanly.
    let plain = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room),
            handle: Some("lease-holder".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &plain.id, SessionStatus::Idle).await;

    ctx.session_id = plain.id.clone();
    ctx.cwd = r.clone();
    let grant = call(
        &ctx,
        "workspaces_acquire",
        json!({ "repo": r, "task": "standalone cwd guard" }),
    )
    .await;
    let slot_id = grant["slotId"].as_str().unwrap().to_string();
    let lease_id = grant["leaseId"].as_str().unwrap().to_string();

    let lease_err = sessions
        .set_cwd(&plain.id, &other_canon)
        .await
        .expect_err("session with standalone acquired lease must reject set_cwd");
    assert!(
        lease_err.contains("pooled workspace slot"),
        "unexpected error: {lease_err}"
    );

    call(
        &ctx,
        "workspaces_release",
        json!({ "slotId": slot_id, "leaseId": lease_id }),
    )
    .await;

    let (migrated, mode) = sessions.set_cwd(&plain.id, &other_canon).await.unwrap();
    assert_eq!(mode, cant_protocol::daemon::CwdSwitchMode::DeferredOnWake);
    assert_eq!(migrated.cwd, other_canon);
    assert_eq!(migrated.status, SessionStatus::Hibernated);

    mgr.shutdown().await;
}

#[tokio::test]
async fn auto_enroll_and_land_auto_hibernates_idle_bound_session_with_steward_run_cmd_guard() {
    let (mut f, r) = init("git");
    // Start with ZERO repos configured in pool.repos to test lazy pool boot + auto-enroll!
    f.config.pool.repos.clear();
    let (mgr, mut ctx) = manager(&f);
    let sessions = mgr.sessions();
    sessions.pool().boot(&mgr, &f.config).await.unwrap();
    let mut events = sessions.subscribe_events();

    let room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("auto-slot-room".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;

    let steward = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            role: cant_protocol::daemon::AgentRole::Steward,
            handle: Some("steward".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &steward.id, SessionStatus::Idle).await;

    // Room Steward cannot set runCmd or overlay via workspaces/upsert-repo (Admin-only boundaries).
    ctx.session_id = steward.id.clone();
    ctx.cwd = r.clone();
    let denied = ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "upsertRepo".into()])
        .unwrap()
        .call(
            &ctx,
            json!({ "repo": r, "slots": 3, "runCmd": ["echo", "nope"] }),
        )
        .await;
    assert!(denied.is_err(), "Steward must not be allowed to set runCmd");
    let denied_overlay = ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "upsertRepo".into()])
        .unwrap()
        .call(
            &ctx,
            json!({
                "repo": r,
                "overlay": [{ "path": ".env", "mode": "copy" }]
            }),
        )
        .await;
    assert!(
        denied_overlay.is_err(),
        "Steward must not be allowed to set overlay"
    );

    // Non-Steward room member cannot auto-enroll an unconfigured repo via workspaces/acquire.
    let regular_peer = sessions
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: r.to_string_lossy().into_owned(),
            channel: Some(room.clone()),
            role: cant_protocol::daemon::AgentRole::Peer,
            handle: Some("regular".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &regular_peer.id, SessionStatus::Idle).await;
    let mut peer_ctx = ctx.clone();
    peer_ctx.session_id = regular_peer.id.clone();
    let peer_enroll = peer_ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "acquire".into()])
        .unwrap()
        .call(&peer_ctx, json!({ "repo": r, "task": "unauthorized" }))
        .await;
    assert!(
        peer_enroll.is_err(),
        "non-Steward Peer must not auto-enroll an unconfigured repo"
    );

    // Spawning a pooled peer on an unconfigured mounted repo auto-enrolls the repo live!
    let peer = sessions
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: r.to_string_lossy().into_owned(),
                channel: Some(room.clone()),
                handle: Some("worker".into()),
                parent_session_id: Some(steward.id.clone()),
                ..Default::default()
            },
            WorkspaceOptions {
                task: Some("auto-enrolled feature".into()),
                base_ref: None,
                node: None,
                labels: Vec::new(),
            },
            SessionAdmission::Agent,
        )
        .await
        .unwrap();
    wait_for_status(&mut events, &peer.id, SessionStatus::Idle).await;

    let list = call(&ctx, "workspaces_list", json!({})).await;
    assert_eq!(list["repos"].as_array().unwrap().len(), 1);
    let slot = &list["repos"][0]["slots"][0];
    let slot_id = slot["id"].as_str().unwrap().to_string();
    let slot_path = PathBuf::from(slot["path"].as_str().unwrap());
    let slot_ver = slot["version"].as_u64().unwrap();
    assert_eq!(slot["state"]["kind"], "leased");

    // Commit work in the peer's bound slot while peer is Idle (still holding the lease!).
    put(&slot_path, "auto.txt", "auto landed\n");
    cmd(&slot_path, "git add auto.txt");
    cmd(&slot_path, "git commit -m auto-feature");

    // Steward inspects diff while Leased via workspaces/diff!
    let diff = call(&ctx, "workspaces_diff", json!({ "slotId": slot_id })).await;
    assert!(diff["stat"].as_str().unwrap().contains("auto.txt"));
    assert!(diff["diff"].as_str().unwrap().contains("auto landed"));

    // EditSlot rejects Leased bound session slots with Busy without dropping the lease.
    let edit_bound = ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "editSlot".into()])
        .unwrap()
        .call(
            &ctx,
            json!({
                "slotId": slot_id,
                "expectedVersion": slot_ver,
                "task": "should-not-edit-bound"
            }),
        )
        .await;
    assert!(
        edit_bound.is_err(),
        "EditSlot must reject Leased bound session"
    );

    // Steward calls workspaces/land directly on the Leased idle bound slot:
    // Cant auto-hibernates the idle peer -> settles to ReadyToLand -> lands onto main!
    let landed = call(
        &ctx,
        "workspaces_land",
        json!({
            "slotId": slot_id,
            "sessionId": peer.id,
            "expectedVersion": slot_ver,
        }),
    )
    .await;
    assert_eq!(landed["state"]["kind"], "idle");
    assert_eq!(get(&r, "auto.txt"), "auto landed\n");

    // Non-Admin Steward cannot remove a repo that is also mounted in another active room.
    let _other_room = mgr
        .comms()
        .open_channel(
            "cli-demo",
            &r,
            crate::comms::OpenChannelOpts {
                name: Some("other-shared-room".into()),
                workspaces: vec![cant_protocol::daemon::ChannelWorkspace {
                    path: r.to_string_lossy().into_owned(),
                    label: None,
                    added_by: None,
                }],
                ..Default::default()
            },
        )
        .unwrap();
    let remove_shared = ctx
        .catalog
        .get_by_api_path(&["workspaces".into(), "removeRepo".into()])
        .unwrap()
        .call(&ctx, json!({ "repo": r }))
        .await
        .expect_err("non-Admin Steward must not remove a repo mounted in another active room");
    assert!(
        remove_shared
            .to_string()
            .contains(&PoolError::Busy.to_string()),
        "expected PoolError::Busy, got: {remove_shared}"
    );

    // Peer was gracefully Hibernated (NOT permanently Stopped).
    let peer_now = sessions
        .list_sessions()
        .0
        .into_iter()
        .find(|s| s.id == peer.id)
        .unwrap();
    assert_eq!(peer_now.status, SessionStatus::Hibernated);

    mgr.shutdown().await;
}
