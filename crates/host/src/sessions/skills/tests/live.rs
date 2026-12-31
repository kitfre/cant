use super::*;
use crate::daemon::attach_adapter_connection;
use crate::language::StubLang;
use crate::repl::ReplManager;
use cant_protocol::daemon::{AdapterScope, DaemonRequest as Request, DaemonResponse as Response};

#[tokio::test]
async fn live_adapter_changes_reach_a_private_session_and_retry_after_abort() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().display().to_string();
    let script = r#"set -eu
read -r init
echo '{"type":"response","id":"init-1","success":true,"data":{}}'
while IFS= read -r prompt; do
    printf '%s' "$prompt" > request.json
    case "$prompt" in
        *abort-now*) echo '{"type":"message_end","message":{"role":"assistant","stopReason":"aborted"}}' ;;
    esac
    echo '{"type":"agent_settled"}'
done"#;
    let repl = ReplManager::with_launch(
        Arc::new(StubLang),
        Arc::new(crate::capability::CapabilityCatalog::new()),
        Arc::default(),
        Arc::new(crate::jobs::JobManager::new(Default::default())),
        Arc::new(StateStore::in_memory()),
        InteractiveLaunchConfig {
            pi: PiLaunchConfig {
                program: "/bin/sh".into(),
                prefix_args: vec!["-c".into(), script.into(), "pi".into()],
            },
            ..Default::default()
        },
    );
    let mgr = repl.sessions();
    let mut events = mgr.subscribe_events();
    let room = mgr
        .comms
        .open_private_room("owner", "owner", dir.path(), None, Default::default())
        .unwrap()
        .id;
    let sid = mgr
        .start_session(StartSessionOpts {
            driver: "pi".into(),
            cwd: cwd.clone(),
            channel: Some(room.clone()),
            workbench_skills: Some(vec![DOC.replace("demo-guide", "already-loaded")]),
            ..Default::default()
        })
        .await
        .unwrap()
        .id;
    wait_for_status(&mut events, &sid, SessionStatus::Idle).await;

    let attach = |id: &str, private_room_aware, doc: &str| {
        let request = Request::AttachAdapter {
            workbench_skills: vec![doc.into()],
            rotation_policy_v1: false,
            guest_policy_v1: false,
            private_room_aware,
            adapter_id: id.into(),
            session_id: "bridge".into(),
            scope: AdapterScope::Global,
            capabilities: vec![],
            worker_driver: None,
        };
        attach_adapter_connection(&repl, request, tokio::sync::mpsc::channel(1).0)
            .unwrap()
            .0
    };
    let scope = SkillScope::Room(room);
    let list = |scope| {
        mgr.manage_skills(
            &sid,
            SkillRequest::List {
                scope,
                cwd: cwd.clone(),
            },
        )
        .unwrap()
        .into_catalog()
    };
    let read = |scope, cwd| {
        mgr.manage_skills(
            &sid,
            SkillRequest::Read {
                scope,
                name: "demo-guide".into(),
                cwd,
                digest: None,
            },
        )
    };
    let agent_read = || mgr.read_session_skill(&sid, dir.path(), "demo-guide", mgr.language);
    let mut turn = async |prompt: &str| {
        mgr.prompt(&sid, prompt.into()).await.unwrap();
        wait_for_status(&mut events, &sid, SessionStatus::Idle).await;
        let request: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.path().join("request.json")).unwrap()).unwrap();
        let text = request["message"].as_str().unwrap();
        assert!(!text.contains("Example guidance.") && !text.contains("+ already-loaded"));
        text.to_owned()
    };
    let scopes = [scope.clone(), SkillScope::Workspace(cwd.clone())];
    let _unaware = attach(
        "public",
        false,
        &DOC.replace("Example guidance.", "Hidden."),
    );
    for target in &scopes {
        assert!(list(target.clone()).iter().all(|r| r.name != "demo-guide"));
        for path in [None, Some(cwd.clone())] {
            assert!(read(target.clone(), path).is_err());
        }
    }
    assert!(agent_read().is_err());
    let mut adapter = attach("demo", true, DOC);
    for target in &scopes {
        let rows = list(target.clone());
        let guide = rows.iter().find(|r| r.name == "demo-guide").unwrap();
        assert!(guide.effective_enabled && !guide.conflict);
        assert_eq!(guide.sources, ["adapter:demo"]);
        assert_eq!(guide.all_origins, [SkillOrigin::Workbench]);
        for path in [None, Some(cwd.clone())] {
            let doc = read(target.clone(), path).unwrap().into_document();
            assert_eq!(doc.markdown, DOC);
            assert!(!doc.editable);
        }
    }
    let first = agent_read().unwrap();
    assert_eq!(first.markdown, DOC);
    for prompt in ["abort-now", "retry"] {
        let text = turn(prompt).await;
        assert!(
            text.contains("[room skills updated —")
                && text.contains("+ demo-guide — Explain the example.")
        );
    }
    let update = |workbench_skills| Request::UpdateCapabilities {
        capabilities: vec![],
        workbench_skills,
    };
    assert!(matches!(
        adapter.handle_update(update(None)),
        Ok(Response::Ok)
    ));
    assert_eq!(agent_read().unwrap(), first);
    assert!(!turn("unchanged").await.contains("[room skills updated"));
    let revised = DOC.replace("Example guidance.", "Revised body.");
    adapter
        .handle_update(update(Some(vec![revised.clone()])))
        .unwrap();
    assert_ne!(agent_read().unwrap().digest, first.digest);
    // A broken stored row makes discovery fail, not an empty catalog. The
    // digest change is still pending when the store becomes usable again.
    let store = mgr.store.as_ref().unwrap();
    store
        .add_skill(scope.clone(), "broken".into(), "invalid".into())
        .unwrap();
    assert!(!turn("unavailable").await.contains("[room skills updated"));
    store.remove_skill(scope.clone(), "broken".into()).unwrap();
    let text = turn("changed").await;
    assert!(text.contains("~ demo-guide") && !text.contains("Revised body."));

    for (enabled, delta) in [(false, "- demo-guide"), (true, "+ demo-guide")] {
        mgr.manage_skills(
            &sid,
            SkillRequest::SetEnabled {
                scope: scope.clone(),
                name: "demo-guide".into(),
                enabled: Some(enabled),
            },
        )
        .unwrap();
        assert_eq!(agent_read().is_ok(), enabled);
        assert!(turn("toggle").await.contains(delta));
    }
    let same = attach("other", true, &revised);
    let rows = list(scope.clone());
    let guide = rows.iter().find(|r| r.name == "demo-guide").unwrap();
    assert_eq!(guide.sources, ["adapter:demo", "adapter:other"]);
    assert_eq!(guide.all_origins, [SkillOrigin::Workbench]);
    assert!(guide.effective_enabled && !guide.conflict);
    let other = attach("other", true, DOC);
    drop(same);
    let conflicts: Vec<_> = list(scope.clone())
        .into_iter()
        .filter(|r| r.name == "demo-guide")
        .collect();
    assert_eq!(conflicts.len(), 2);
    assert!(conflicts.iter().all(|r| r.conflict && !r.effective_enabled));
    assert!(read(scope, None).is_err() && agent_read().is_err());
    assert!(turn("conflict").await.contains("- demo-guide"));
    drop(other);
    assert!(turn("resolved").await.contains("+ demo-guide"));
    adapter.handle_update(update(Some(vec![]))).unwrap();
    assert!(agent_read().is_err());
    assert!(turn("cleared").await.contains("- demo-guide"));
    adapter
        .handle_update(update(Some(vec![DOC.into()])))
        .unwrap();
    assert!(turn("restored").await.contains("+ demo-guide"));
    drop(adapter);
    assert!(agent_read().is_err());
    assert!(turn("detached").await.contains("- demo-guide"));
    mgr.shutdown_all();
}

#[test]
fn live_session_skill_shadows_only_the_persisted_workbench_copy() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path().canonicalize().unwrap();
    let store = Arc::new(StateStore::in_memory());
    let comms = Arc::new(CommsHub::with_store(store.clone()));
    let room = comms
        .open_private_room("owner", "owner", &cwd, None, Default::default())
        .unwrap()
        .id;
    let mgr = SessionManager::with_store(comms.clone(), InteractiveLaunchConfig::default(), store);
    let snapshot = |doc: &str| WorkbenchSkills::try_from(vec![doc.to_owned()]).unwrap();
    let stale = DOC.replace("Example guidance.", "Old body.");
    comms.register_workbench_skills("owner", &room, snapshot(&stale));
    let list = || {
        mgr.manage_skills(
            "owner",
            SkillRequest::List {
                scope: SkillScope::Room(room.clone()),
                cwd: cwd.display().to_string(),
            },
        )
        .unwrap()
        .into_catalog()
    };
    let direct = || {
        mgr.manage_skills(
            "owner",
            SkillRequest::Read {
                scope: SkillScope::Room(room.clone()),
                name: "demo-guide".into(),
                cwd: None,
                digest: None,
            },
        )
        .unwrap()
        .into_document()
        .markdown
    };
    let (adapter, _) = mgr.adapters.attach_with_skills(
        "local".into(),
        "owner".into(),
        AdapterScope::Session,
        false,
        None,
        vec![],
        snapshot(DOC),
        tokio::sync::mpsc::channel(1).0,
    );
    assert!(mgr
        .adapters
        .workbench_skills_for(Some("other"), false)
        .is_empty());
    assert_eq!(direct(), DOC);
    assert_eq!(list().len(), 1);
    write_skill(&cwd.join(".agents/skills"), "demo-guide", DOC);
    mgr.manage_skills(
        "owner",
        SkillRequest::Add {
            scope: SkillScope::Room(room.clone()),
            markdown: DOC.into(),
        },
    )
    .unwrap();
    let rows = list();
    assert_eq!(rows.len(), 1);
    assert!(rows[0].effective_enabled && !rows[0].conflict);
    assert_eq!(
        rows[0].all_origins,
        [
            SkillOrigin::Room,
            SkillOrigin::Workbench,
            SkillOrigin::SharedRepo
        ]
    );
    assert_eq!(rows[0].sources.len(), 3);
    assert_eq!(rows[0].sources[0], "adapter:local");
    mgr.manage_skills(
        "owner",
        SkillRequest::Remove {
            scope: SkillScope::Room(room.clone()),
            name: "demo-guide".into(),
        },
    )
    .unwrap();
    write_skill(&cwd.join(".agents/skills"), "demo-guide", &stale);
    let conflicts = list();
    assert_eq!(conflicts.len(), 2);
    assert!(conflicts.iter().all(|r| r.conflict && !r.effective_enabled));
    mgr.adapters.detach(&adapter);
    assert_eq!(direct(), stale);
    assert!(list()[0].effective_enabled);
}

#[test]
fn live_index_is_bounded_guest_specific_and_excludes_manual_skills() {
    let mut builder = CatalogBuilder::default();
    let mut docs: Vec<_> = (0..40)
        .map(|i| {
            format!(
                "---\nname: guide-{i}\ndescription: Safe\u{202e} {}\n---\nSecret body.",
                "界".repeat(300)
            )
        })
        .collect();
    docs.push("---\nname: manual\ndescription: Manual use.\ndisable-model-invocation: true\n---\nSecret body.".into());
    builder
        .include_stored(SkillOrigin::Room, "room:demo".into(), docs)
        .unwrap();
    let catalog = builder.resolve(
        TEST_PSYCHOSCRIPT,
        Default::default(),
        Default::default(),
        vec![],
    );
    let syntax = TEST_PSYCHOSCRIPT.prompt_syntax();
    let current = catalog.advertised_skills();
    assert!(!current.0.contains_key("manual"));
    assert!(!catalog
        .codex_launch
        .bridged_index
        .iter()
        .any(|(name, _)| name == "manual"));
    let text = current
        .updates_since(&AdvertisedSkills::default(), syntax)
        .unwrap();
    assert!(text.len() <= MAX_PROMPT_CONTEXT_BYTES && text.ends_with(" more)"));
    assert!(text.contains(syntax.skill_calls().0) && text.contains(syntax.skill_calls().1));
    assert!(!text.contains("Secret body.") && !text.contains('\u{202e}'));
    assert!(text.contains("Safe ") && !text.contains(&"界".repeat(MAX_BRIDGED_DESC_CHARS)));
    for launch in [
        &catalog.pi_launch,
        &catalog.agy_launch,
        &catalog.codex_launch,
    ] {
        assert!(!launch
            .format_prompt_context(syntax)
            .unwrap_or_default()
            .contains("Secret body."));
    }
}
