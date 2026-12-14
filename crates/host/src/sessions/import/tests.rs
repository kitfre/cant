use super::*;
use crate::comms::OpenChannelOpts;
use crate::config::PersistenceConfig;
use crate::sessions::pi_rpc::PiLaunchConfig;
use cant_protocol::conversation::{Receipt, Role};
use cant_protocol::daemon::{ChannelVisibility, DaemonResponse, RoomPrompts};
use cant_protocol::runner::{encode_frame, DEFAULT_MAX_PROTOCOL_BYTES};
use serde_json::json;
use std::fs;
use std::io::Write;

const OWNER: &str = "local-human";
const BODY: &str = "**Old** @helper `/do-not-run`\n\n```text\nλ\n```";

fn manager(root: &Path) -> Arc<SessionManager> {
    let cfg = PersistenceConfig {
        enabled: true,
        data_dir: Some(root.join("state")),
        ..Default::default()
    };
    let store = Arc::new(StateStore::open(&cfg).unwrap().0);
    let comms = Arc::new(CommsHub::with_store(store.clone()));
    let launch = InteractiveLaunchConfig {
        pi: PiLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![root.join("fake.sh").into_os_string()],
        },
        ..Default::default()
    };
    Arc::new(SessionManager::with_store(comms, launch, store))
}

fn fixture(root: &Path, count: usize, body: &str) -> PathBuf {
    let path = root.join("source.jsonl");
    let mut f = fs::File::create(&path).unwrap();
    writeln!(f,"{}",json!({"type":"session","version":3,"id":"example","cwd":root,"timestamp":"2025-01-01T00:00:00Z"})).unwrap();
    for i in 0..count {
        let msg = if i % 2 == 0 {
            json!({"role":"user","content":body,"name":"Example Author","timestamp":999})
        } else {
            json!({"role":"assistant","content":[{"type":"text","text":format!("reply {i}")}],"stopReason":"stop"})
        };
        writeln!(f,"{}",json!({"type":"message","id":i.to_string(),"parentId":(i>0).then(||(i-1).to_string()),"message":msg})).unwrap();
    }
    path
}

fn preview(m: &SessionManager, path: &Path) -> String {
    let Response::Prepared { preview_id, .. } =
        m.imports.cache(OWNER, sources::test_pi(path)).unwrap()
    else {
        panic!()
    };
    preview_id
}

fn private() -> Target {
    Target::NewPrivate {
        name: Some("example".into()),
        prompts: RoomPrompts {
            common: Some("Fictional rules".into()),
            ..Default::default()
        },
    }
}

fn commit(preview_id: String, target: Target) -> Request {
    Request::Commit {
        request_id: "request-one".into(),
        preview_id,
        target,
        agent_handle: "helper".into(),
    }
}

async fn confirm(m: &Arc<SessionManager>, request: Request) -> Result<Receipt, String> {
    let Response::Committed { receipt } = m.conversation(OWNER, "person", request).await? else {
        panic!()
    };
    Ok(receipt)
}

#[tokio::test]
async fn durable_native_import_is_ordered_non_dispatching_and_idempotent() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = fixture(root, 1002, BODY);
    let original = fs::read(&source).unwrap();
    let m = manager(root);
    let mut notices = m.comms.subscribe_events();
    let mut updates = m.comms.subscribe_channel_updates();
    let id = preview(&m, &source);
    assert!(m.imports.page("other", &id, 0).is_err());
    assert!(matches!(
        m.imports.page(OWNER, &id, 0).unwrap(),
        Response::PreviewPage {
            next_offset: Some(500),
            ..
        }
    ));
    let request = commit(id, private());
    let (a, b) = tokio::join!(confirm(&m, request.clone()), confirm(&m, request.clone()));
    let receipt = a.unwrap();
    assert_eq!(receipt, b.unwrap());
    let cid = &receipt.channel_id;
    assert_eq!((receipt.first_seq, receipt.last_seq), (1, 1002));
    assert!(notices.try_recv().is_err());
    assert!(matches!(updates.try_recv(),Ok((id,None)) if id==*cid));
    assert!(updates.try_recv().is_err());
    let summary = m.comms.channel_summary(Some(OWNER), cid).unwrap();
    assert_eq!(summary.visibility, ChannelVisibility::Private);
    assert_eq!(summary.unread, 0);
    assert_eq!(summary.workspaces[0].path, root.to_string_lossy());
    assert_eq!(
        summary.prompts.unwrap().common.as_deref(),
        Some("Fictional rules")
    );
    let (agent, turns) = m.session_history(&receipt.session_id).unwrap();
    assert!(turns.is_empty());
    assert_eq!(agent.role, AgentRole::Steward);
    assert_eq!(agent.status, SessionStatus::Hibernated);
    assert!(m.comms.history_page("other", cid, None, 1).is_err());
    assert!(m.comms.drain_notices(OWNER).is_empty());
    assert!(m
        .comms
        .wait_for_messages(OWNER, root, Some(cid), Duration::ZERO)
        .await
        .unwrap()
        .messages
        .is_empty());
    drop(m);
    let m = manager(root);
    assert_eq!(confirm(&m, request).await.unwrap(), receipt);
    let mut before = None;
    let mut want = 1002;
    loop {
        let Response::HistoryPage {
            messages,
            next_before_seq,
        } = m
            .comms
            .history_page(OWNER, cid, before, usize::MAX)
            .unwrap()
        else {
            panic!()
        };
        assert!(messages.len() <= 500);
        for msg in messages.into_iter().rev() {
            assert_eq!(msg.seq, want);
            assert_eq!(msg.reply_position, None);
            let origin = msg.history.unwrap();
            assert_eq!(origin.import_id, receipt.import_id);
            if want % 2 == 1 {
                assert_eq!(origin.role, Role::User);
                assert!(origin.timestamp_known);
                assert_eq!(msg.timestamp_ms, 999);
                assert_eq!(msg.from_handle, "Example Author");
                assert_eq!(msg.body, BODY);
            } else {
                assert_eq!(origin.role, Role::Assistant);
                assert!(!origin.timestamp_known);
                assert_eq!(msg.timestamp_ms, 0);
                assert_eq!(msg.body, format!("reply {}", want - 1));
            }
            want -= 1;
        }
        before = next_before_seq;
        if before.is_none() {
            break;
        }
    }
    assert_eq!(want, 0);
    assert!(m.comms.drain_notices(OWNER).is_empty());
    let sid = &receipt.session_id;
    assert!(m.set_runtime(sid, Some("codex"), "example").await.is_err());
    let owned = m.store.as_ref().unwrap().pi_session_path(sid).unwrap();
    fs::remove_file(&owned).unwrap();
    assert!(m.wake_session(sid, false).is_err());
    m.remove_session(sid).unwrap();
    assert_eq!(original, fs::read(source).unwrap());
}

#[tokio::test]
async fn existing_room_rechecks_audience_and_keeps_live_unread_and_byte_boundaries() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let m = manager(root);
    let hub = &m.comms;
    let cid = hub
        .open_channel(
            OWNER,
            root,
            OpenChannelOpts {
                name: Some("existing".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel
        .id;
    let target = || Target::Existing {
        channel_id: cid.clone(),
        expected_member_ids: hub.channel_summary(Some(OWNER), &cid).unwrap().member_ids,
        expected_visibility: ChannelVisibility::Public,
    };
    let large = "\u{1}".repeat(190_000);
    let source = fixture(root, 4, &large);
    let id = preview(&m, &source);
    let request = commit(id, target());
    hub.join_channel("observer", root, &cid).unwrap();
    assert!(confirm(&m, request).await.unwrap_err().contains("audience"));
    hub.send_message(OWNER, root, &cid, "new work".into())
        .unwrap();
    let id = preview(&m, &source);
    let response = m.imports.page(OWNER, &id, 0).unwrap();
    assert!(matches!(
        response,
        Response::PreviewPage {
            next_offset: Some(2),
            ..
        }
    ));
    encode_frame(
        &DaemonResponse::Conversation { response },
        DEFAULT_MAX_PROTOCOL_BYTES,
    )
    .unwrap();
    let receipt = confirm(&m, commit(id, target())).await.unwrap();
    assert_eq!(receipt.first_seq, 2);
    assert_eq!(
        m.session_history(&receipt.session_id).unwrap().0.role,
        AgentRole::Peer
    );
    let response = hub.history_page(OWNER, &cid, None, 500).unwrap();
    assert!(matches!(
        response,
        Response::HistoryPage {
            next_before_seq: Some(3),
            ..
        }
    ));
    encode_frame(
        &DaemonResponse::Conversation { response },
        DEFAULT_MAX_PROTOCOL_BYTES,
    )
    .unwrap();
    let (summary, unread) = hub.read_channel(Some("observer"), &cid, true, 100).unwrap();
    assert_eq!(unread.len(), 1);
    assert_eq!(unread[0].body, "new work");
    assert_eq!(summary.unread, 0);
    hub.join_channel("later", root, &cid).unwrap();
    assert_eq!(hub.drain_notices("later").len(), 1);
    assert_eq!(
        hub.send_message(OWNER, root, &cid, "more".into())
            .unwrap()
            .message
            .seq,
        6
    );
}

#[tokio::test]
async fn reject_changed_oversize_and_rollback_partial_import() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let m = manager(root);
    let source = fixture(root, 2, &"\n".repeat(1_100_000));
    let failed = confirm(&m, commit(preview(&m, &source), private()))
        .await
        .unwrap_err();
    assert!(failed.contains("limit"));
    fixture(root, 2, BODY);
    let id = preview(&m, &source);
    fixture(root, 4, BODY);
    assert!(confirm(&m, commit(id, private())).await.is_err());
    let db = rusqlite::Connection::open(root.join("state/cant.db")).unwrap();
    db.execute_batch("CREATE TRIGGER fail_import BEFORE INSERT ON channel_messages WHEN NEW.seq=2 BEGIN SELECT RAISE(ABORT,'synthetic failure'); END").unwrap();
    let request = commit(preview(&m, &source), private());
    assert!(confirm(&m, request.clone())
        .await
        .unwrap_err()
        .contains("synthetic failure"));
    assert!(confirm(&m, request).await.unwrap_err().contains("consumed"));
    assert!(m.comms.list_channels(Some(OWNER), true).is_empty());
    assert!(m.list_sessions().0.is_empty());
    assert_eq!(
        fs::read_dir(root.join("state/driver-sessions/pi"))
            .unwrap()
            .count(),
        0
    );
    for table in [
        "channels",
        "channel_messages",
        "conversation_imports",
        "sessions",
    ] {
        assert_eq!(
            db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn only_new_prompts_reach_native_fork_with_one_room_primer() {
    use crate::sessions::tests::wait_for_status;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let source = fixture(root, 2, BODY);
    fs::write(root.join("fake.sh"),r#"set -eu
[ "$3" = "--session" ]
[ -f "$4" ]
printf 'spawn\n' >> launches
read -r init
printf '{"id":"init-1","type":"response","success":true,"data":{"sessionFile":"%s","messageCount":2}}\n' "$4"
for i in 2 3; do
  read -r prompt
  printf '%s\n' "$prompt" >> prompts
  printf '{"id":"prompt-%s","type":"response","success":true,"data":{"disposition":"started"}}\n' "$i"
  echo '{"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"OK"}}'
  echo '{"type":"agent_end"}'
  echo '{"type":"agent_settled"}'
done
exec sleep 10
"#).unwrap();
    let m = manager(root);
    m.start_channel_router();
    let receipt = confirm(&m, commit(preview(&m, &source), private()))
        .await
        .unwrap();
    let sid = &receipt.session_id;
    let mut events = m.subscribe_events();
    m.comms
        .send_message(OWNER, root, &receipt.channel_id, "fresh work".into())
        .unwrap();
    let started = wait_for_status(&mut events, sid, SessionStatus::Idle).await;
    assert_eq!(started.resume_mode, Some(ResumeMode::Native));
    wait_for_status(&mut events, sid, SessionStatus::Idle).await;
    m.comms
        .send_message(OWNER, root, &receipt.channel_id, "next work".into())
        .unwrap();
    wait_for_status(&mut events, sid, SessionStatus::Idle).await;
    let prompts = fs::read_to_string(root.join("prompts")).unwrap();
    assert_eq!(prompts.lines().count(), 2);
    for needle in [
        "[workbench-context]",
        "Fictional rules",
        "fresh work",
        "next work",
    ] {
        assert_eq!(prompts.matches(needle).count(), 1, "{needle}");
    }
    assert!(!prompts.contains("resumed-session-context"));
    assert!(!prompts.contains("do-not-run"));
    assert_eq!(
        fs::read_to_string(root.join("launches")).unwrap(),
        "spawn\n"
    );
    m.stop_session(sid).unwrap();
}

#[tokio::test]
async fn rejected_native_load_never_starts_a_blank_session() {
    let tmp = tempfile::tempdir().unwrap();
    let script = tmp.path().join("fake.sh");
    fs::write(&script,r#"set -eu
while read -r line; do
  case "$line" in
    *'"initialize"'*) echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true}}}' ;;
    *'"initialized"'*) ;;
    *'"session/load"'*|*'"thread/resume"'*)
      printf '%s' "$line" > load.json
      echo '{"jsonrpc":"2.0","id":2,"error":{"message":"unavailable"}}' ;;
    *) touch unexpected; exit 1 ;;
  esac
done
"#).unwrap();
    let mut launch = InteractiveLaunchConfig::default();
    launch.agy.program = "/bin/sh".into();
    launch.agy.prefix_args = vec![script.clone().into_os_string()];
    launch.codex.program = "/bin/sh".into();
    launch.codex.prefix_args = vec![script.into_os_string()];
    for (driver, handle) in [
        (
            "agy",
            DriverSessionHandle::Agy {
                acp_session_id: "copy".into(),
                supports_load: true,
            },
        ),
        (
            "codex",
            DriverSessionHandle::Codex {
                thread_id: "copy".into(),
            },
        ),
    ] {
        let env = InteractiveSpawnEnv {
            slot_env: Default::default(),
            session_id: "example".into(),
            room_channel: None,
            model: None,
            system_prompt: None,
            workbench_skills: Default::default(),
            pi_session_file: None,
            resume_handle: Some(handle),
            strict_native: true,
        };
        let mut proc = InteractiveBackend::spawn(driver, &launch, tmp.path(), &env).unwrap();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            proc.initialize(tmp.path(), &env, &CancellationToken::new()),
        )
        .await
        .unwrap();
        proc.shutdown().await;
        assert!(result.unwrap_err().contains("refused fresh start"));
        assert!(!tmp.path().join("unexpected").exists());
        if driver == "codex" {
            let load: Value =
                serde_json::from_slice(&fs::read(tmp.path().join("load.json")).unwrap()).unwrap();
            assert_eq!(load["params"]["excludeTurns"], true);
        }
    }
}
