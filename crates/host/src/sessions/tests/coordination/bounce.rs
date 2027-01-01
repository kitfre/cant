use super::*;
use crate::language::{TEST_JANET, TEST_MONTY};
use cant_protocol::daemon::{BounceAction, RoomPrompts};
use skills::WorkbenchSkills;

fn refreshed_skills() -> WorkbenchSkills {
    WorkbenchSkills::try_from(vec![
        "---\nname: orchard-guide\ndescription: Plan the harvest.\n---\nPrivate skill body.\n"
            .into(),
    ])
    .unwrap()
}

fn update_prompts(mgr: &SessionManager, room: &str) {
    mgr.comms
        .set_channel_prompts(
            None,
            room,
            Some(RoomPrompts {
                common: Some("Check the weather.".into()),
                peer: Some("Inspect the trees.".into()),
                steward: Some("Schedule the harvest.".into()),
            }),
        )
        .unwrap();
}

// Idle can be published before the initialization or turn ticket drops.
async fn restart_revision(mgr: &SessionManager, room: &str, sid: &str) -> String {
    timeout(Duration::from_secs(5), async {
        while mgr.drain.has_work(sid, None) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("idle writer still holds a ticket");
    let (revision, plan) = mgr.bounce_preview(room).unwrap();
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].session_id, sid);
    assert_eq!(plan[0].action, BounceAction::Restart);
    revision
}

async fn turn(mgr: &Arc<SessionManager>, sid: &str, prompt: &str) {
    let mut events = mgr.subscribe_events();
    mgr.prompt(sid, prompt.into()).await.unwrap();
    wait_for_status(&mut events, sid, SessionStatus::Running).await;
    wait_for_status(&mut events, sid, SessionStatus::Idle).await;
}

#[tokio::test]
async fn native_bounce_refreshes_the_next_real_turn_once_without_repinning() {
    let fixture = native_acp_fixture();
    let mgr = Arc::new(SessionManager::build_with_languages(
        Arc::new(CommsHub::new()),
        InteractiveLaunchConfig {
            agy: fixture.launch_config(),
            ..Default::default()
        },
        None,
        Arc::new(JobManager::new(Default::default())),
        TEST_MONTY,
        vec![TEST_JANET],
    ));
    let mut events = mgr.subscribe_events();
    let started = mgr
        .start_session_for_guest(
            StartSessionOpts {
                driver: "agy".into(),
                cwd: fixture.dir.path().display().to_string(),
                channel: Some("#orchard".into()),
                handle: Some("scout".into()),
                system_prompt: Some("Log the yields.".into()),
                ..Default::default()
            },
            GuestId::Janet,
        )
        .await
        .unwrap();
    let sid = &started.id;
    let room = started.channel_id.as_deref().unwrap();
    wait_for_status(&mut events, sid, SessionStatus::Idle).await;
    let reload = async |skills| {
        let history = mgr.session_history(sid).unwrap().1;
        let revision = restart_revision(&mgr, room, sid).await;
        let mut events = mgr.subscribe_events();
        let result = mgr.bounce(room, &revision, skills).await.unwrap();
        assert_eq!(result[0].action, BounceAction::Restarting);
        let resumed = wait_for_status(&mut events, sid, SessionStatus::Idle).await;
        assert_eq!(resumed.handle, started.handle);
        assert_eq!(resumed.channel_id, started.channel_id);
        let load = fixture.read_json("session.json");
        assert_eq!(load["method"], "session/load");
        assert_eq!(load["params"]["sessionId"], "demo");
        assert_eq!(mgr.session_history(sid).unwrap().1, history);
        assert_eq!(
            mgr.inner.lock().unwrap().sessions[sid].repl_guest,
            Some(GuestId::Janet.into())
        );
    };

    // A native handle alone doesn't mean the initial primer has been delivered.
    reload(WorkbenchSkills::default()).await;
    turn(&mgr, sid, "before").await;
    let initial = fixture.read_json("10.json");
    let initial = initial["params"]["prompt"][0]["text"].as_str().unwrap();
    let primer = ["[workbench-context]", "Log the yields."];
    for marker in primer {
        assert_eq!(initial.matches(marker).count(), 1, "{initial}");
    }

    update_prompts(&mgr, room);
    reload(refreshed_skills()).await;
    turn(&mgr, sid, "after").await;
    turn(&mgr, sid, "again").await;
    let first = fixture.read_json("10.json");
    let first = first["params"]["prompt"][0]["text"].as_str().unwrap();
    let second = fixture.read_json("11.json");
    let second = second["params"]["prompt"][0]["text"].as_str().unwrap();
    for marker in primer {
        assert!(!first.contains(marker) && !second.contains(marker));
    }
    for marker in [
        "Check the weather.",
        "Inspect the trees.",
        "Active REPL: Janet",
        "orchard-guide",
        "Plan the harvest.",
    ] {
        assert_eq!(first.matches(marker).count(), 1, "{first}");
        assert!(!second.contains(marker), "{second}");
    }
    assert!(!first.contains("Schedule the harvest.") && !first.contains("Private skill body."));
    let (_, turns) = mgr.session_history(sid).unwrap();
    let users: Vec<_> = turns
        .iter()
        .filter(|t| t.role == "user")
        .map(|t| t.text.as_str())
        .collect();
    assert_eq!(users, ["before", "after", "again"]);
    mgr.shutdown_all();
}

#[tokio::test]
async fn stale_bounce_refuses_prompt_membership_and_activity_changes_before_writes() {
    let fixture = MockAcpFixture::new(&format!("{HANDSHAKE}\nexec cat >/dev/null"));
    let ctx = session_context(&fixture);
    let mgr = &ctx.sessions;
    let room = public_room(&ctx, "orchard");
    let sid = room_agent(&ctx, &room, "scout", AgentRole::Peer).await;
    let generation = mgr.inner.lock().unwrap().sessions[&sid].runtime.generation;
    let preview = || mgr.bounce_preview(&room).unwrap().0;
    let prompts = restart_revision(mgr, &room, &sid).await;
    update_prompts(mgr, &room);
    mgr.bounce(&room, &prompts, refreshed_skills())
        .await
        .unwrap_err();
    let members = preview();
    ctx.comms.join_channel("visitor", &ctx.cwd, &room).unwrap();
    mgr.bounce(&room, &members, refreshed_skills())
        .await
        .unwrap_err();
    let idle = restart_revision(mgr, &room, &sid).await;
    // A prior bounce has left the inbox but is still shutting down the old writer.
    let restarting = mgr.drain.ticket(&sid, DrainPhase::Running);
    mgr.bounce(&room, &idle, refreshed_skills())
        .await
        .unwrap_err();
    assert_eq!(
        ctx.comms.skill_context(&sid, &room).unwrap().0,
        WorkbenchSkills::default()
    );
    drop(restarting);
    assert_eq!(preview(), idle);
    let mut events = mgr.subscribe_events();
    mgr.prompt(&sid, "still working".into()).await.unwrap();
    wait_for_status(&mut events, &sid, SessionStatus::Running).await;
    mgr.bounce(&room, &idle, refreshed_skills())
        .await
        .unwrap_err();
    let (_, busy) = mgr.bounce_preview(&room).unwrap();
    assert!(matches!(busy[0].action, BounceAction::Skip { .. }));
    assert_eq!(
        ctx.comms.skill_context(&sid, &room).unwrap().0,
        WorkbenchSkills::default()
    );
    assert_eq!(
        mgr.inner.lock().unwrap().sessions[&sid].runtime.generation,
        generation
    );
    assert_eq!(
        mgr.session_history(&sid).unwrap().0.status,
        SessionStatus::Running
    );
    mgr.shutdown_all();
}

#[tokio::test]
async fn bounce_leaves_interrupted_paused_and_hibernated_agents_asleep() {
    let w = World::new(true, false);
    let mgr = w.boot();
    {
        let mut inner = mgr.inner.lock().unwrap();
        inner.sessions.get_mut(CHILD).unwrap().runtime.auto_paused = true;
    }
    let (revision, plan) = mgr.bounce_preview(&w.room).unwrap();
    assert_eq!(plan.len(), 3);
    for agent in &plan {
        match agent.session_id.as_str() {
            CHIEF | CHILD => assert!(matches!(agent.action, BounceAction::Skip { .. })),
            "sess_fern" => assert_eq!(agent.action, BounceAction::OnWake),
            other => panic!("unexpected agent: {other}"),
        }
    }
    let result = mgr
        .bounce(&w.room, &revision, refreshed_skills())
        .await
        .unwrap();
    assert_eq!(result, plan);
    let inner = mgr.inner.lock().unwrap();
    assert!(inner.sessions.values().all(|e| e.runtime.live.is_none()));
    assert!(inner.sessions[CHILD].runtime.auto_paused);
    assert_eq!(inner.sessions[CHIEF].summary.interrupted_turn_seq, Some(1));
    drop(inner);
    w.no_chat(&mgr);
    w.close(mgr);
}
