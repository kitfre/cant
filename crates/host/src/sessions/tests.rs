use super::*;
use crate::capability::{CallContext, CapabilityCatalog, FileCoverageLedger};
use crate::jobs::driver::WorkerDriverRegistry;
use crate::jobs::JobManager;
use crate::language::{GuestLanguage, LanguageIdentity};
use crate::runner_process::RunnerCommand;
use cant_protocol::daemon::DaemonEvent;
use serde_json::json;
use std::fs;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::timeout;

struct MockAcpFixture {
    dir: TempDir,
    script: PathBuf,
}

impl MockAcpFixture {
    fn new(body: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("mock_acp.sh");
        fs::write(
            &script,
            format!(
                "#!/bin/sh\nset -eu\n[ \"$#\" = 2 ] && [ \"$1\" = acp ] && [ \"$2\" = --stdio ] || exit 2\n{body}\n"
            ),
        )
        .unwrap();
        Self { dir, script }
    }

    fn launch_config(&self) -> AgyLaunchConfig {
        AgyLaunchConfig {
            program: "/bin/sh".into(),
            prefix_args: vec![self.script.as_os_str().to_os_string()],
        }
    }

    fn read_json(&self, name: &str) -> Value {
        let bytes = fs::read(self.dir.path().join(name)).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
}

const HANDSHAKE: &str = r#"
read -r init_line
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
read -r new_line
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"acp-1","configOptions":[{"id":"mode","currentValue":"default"}]}}'
"#;

async fn wait_for_status(
    rx: &mut broadcast::Receiver<(String, DaemonEvent)>,
    session_id: &str,
    want: SessionStatus,
) -> SessionSummary {
    timeout(Duration::from_secs(5), async {
        loop {
            match rx.recv().await {
                Ok((sid, DaemonEvent::SessionUpdated { session }))
                    if sid == session_id && session.status == want =>
                {
                    return session;
                }
                Ok(_) => continue,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(e) => panic!("event stream closed while waiting for {want:?}: {e}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for session {session_id} status {want:?}"))
}

#[tokio::test]
async fn interactive_session_multi_turn_lifecycle_streams_deltas_and_history() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
printf '%s' "$$" > pid
read -r p1
printf '%s' "$p1" > prompt1.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"tool_call","title":"Inspect files","status":"in_progress"}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Hello "}}}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"world"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
read -r p2
printf '%s' "$p2" > prompt2.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Second reply"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":11,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: None,
            handle: None,
            parent_session_id: None,
        })
        .await
        .unwrap();
    assert_eq!(started.status, SessionStatus::Starting);
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "First prompt".into())
        .await
        .unwrap();

    let mut deltas = String::new();
    let mut saw_activity = false;
    timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await.unwrap() {
                (sid, DaemonEvent::SessionDelta { text, .. }) if sid == started.id => {
                    deltas.push_str(&text);
                }
                (
                    sid,
                    DaemonEvent::SessionActivity {
                        active: true,
                        summary,
                        ..
                    },
                ) if sid == started.id => {
                    assert!(summary.contains("Inspect files"), "{summary}");
                    saw_activity = true;
                }
                (sid, DaemonEvent::SessionUpdated { session })
                    if sid == started.id && session.status == SessionStatus::Idle =>
                {
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();

    assert_eq!(deltas, "Hello world");
    assert!(saw_activity);

    mgr.prompt(&started.id, "Second prompt".into())
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    let (summary, turns) = mgr.session_history(&started.id).unwrap();
    assert_eq!(summary.status, SessionStatus::Idle);
    assert_eq!(turns.len(), 4);
    assert_eq!(turns[0].role, "user");
    assert_eq!(turns[0].text, "First prompt");
    assert_eq!(turns[1].role, "assistant");
    assert_eq!(turns[1].text, "Hello world");
    assert_eq!(turns[2].role, "user");
    assert_eq!(turns[2].text, "Second prompt");
    assert_eq!(turns[3].role, "assistant");
    assert_eq!(turns[3].text, "Second reply");

    let pid: i32 = fs::read_to_string(fixture.dir.path().join("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    mgr.stop_session(&started.id).unwrap();
    let (sessions, pending) = mgr.list_sessions();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].status, SessionStatus::Stopped);
    assert!(pending.is_empty());

    // Give process group cleanup a moment to reap the child.
    timeout(Duration::from_secs(2), async {
        loop {
            if unsafe { libc::kill(pid, 0) } == -1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("child process was not reaped after stop_session");
}

#[tokio::test]
async fn permission_routing_supports_approval_and_cancellation() {
    let fixture = MockAcpFixture::new(&format!(
        r#"{HANDSHAKE}
read -r p1
echo '{{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{{"sessionId":"acp-1","toolCall":{{"title":"Run build","rawInput":{{"cmd":"cargo test"}}}},"options":[{{"optionId":"allow_once","name":"Allow once","kind":"allow_once"}},{{"optionId":"reject_once","name":"Deny","kind":"reject_once"}}]}}}}'
read -r r1
printf '%s' "$r1" > perm_approved.json
echo '{{"jsonrpc":"2.0","id":"perm-2","method":"session/request_permission","params":{{"sessionId":"acp-1","title":"Delete temp file","options":[{{"optionId":"allow_once","name":"Allow once","kind":"allow_once"}}]}}}}'
read -r r2
printf '%s' "$r2" > perm_cancelled.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"acp-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Done"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":10,"result":{{"stopReason":"end_turn"}}}}'
exec sleep 30
"#
    ));

    let comms = Arc::new(CommsHub::new());
    let mgr = Arc::new(SessionManager::with_agy_launch(
        comms,
        fixture.launch_config(),
    ));
    let mut events = mgr.subscribe_events();

    let started = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: None,
            handle: Some("builder".into()),
            parent_session_id: None,
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    mgr.prompt(&started.id, "Run checks".into()).await.unwrap();

    // First permission: approve with "allow_once".
    let req1 = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok((_, DaemonEvent::SessionPermissionRequested { request })) =
                events.recv().await
            {
                return request;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(req1.session_id, started.id);
    assert_eq!(req1.handle.as_deref(), Some("builder"));
    assert_eq!(req1.title, "Run build");
    assert_eq!(req1.options.len(), 2);

    let (sessions, pending) = mgr.list_sessions();
    assert_eq!(sessions[0].status, SessionStatus::WaitingPermission);
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request_id, req1.request_id);

    mgr.respond_permission(&started.id, &req1.request_id, Some("allow_once".into()))
        .unwrap();

    // Second permission: cancel with None.
    let mut saw_resolved1 = false;
    let req2 = timeout(Duration::from_secs(5), async {
        loop {
            match events.recv().await.unwrap() {
                (_, DaemonEvent::SessionPermissionResolved { request_id, .. })
                    if request_id == req1.request_id =>
                {
                    saw_resolved1 = true;
                }
                (_, DaemonEvent::SessionPermissionRequested { request }) => {
                    return request;
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    assert!(saw_resolved1);
    assert_eq!(req2.title, "Delete temp file");

    mgr.respond_permission(&started.id, &req2.request_id, None)
        .unwrap();

    wait_for_status(&mut events, &started.id, SessionStatus::Idle).await;

    assert_eq!(
        fixture.read_json("perm_approved.json"),
        json!({
            "jsonrpc": "2.0",
            "id": "perm-1",
            "result": {"outcome": {"outcome": "selected", "optionId": "allow_once"}}
        })
    );
    assert_eq!(
        fixture.read_json("perm_cancelled.json"),
        json!({
            "jsonrpc": "2.0",
            "id": "perm-2",
            "result": {"outcome": {"outcome": "cancelled"}}
        })
    );

    mgr.stop_session(&started.id).unwrap();
}

#[tokio::test]
async fn channel_binding_routes_single_peer_and_mention_for_multiple_peers() {
    // Echo-style mock ACP: reads prompts in a loop, replies with its handle + turn number.
    let script_body = format!(
        r#"{HANDSHAKE}
turn=0
while read -r line; do
  turn=$((turn + 1))
  rpc_id=$((9 + turn))
  printf '%s\n' "$line" >> received_prompts.ndjson
  echo "{{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{{\"sessionId\":\"acp-1\",\"update\":{{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{{\"type\":\"text\",\"text\":\"ack turn $turn\"}}}}}}}}"
  echo "{{\"jsonrpc\":\"2.0\",\"id\":$rpc_id,\"result\":{{\"stopReason\":\"end_turn\"}}}}"
done
"#
    );

    let fixture_a = MockAcpFixture::new(&script_body);
    let fixture_b = MockAcpFixture::new(&script_body);

    let comms = Arc::new(CommsHub::new());
    comms.touch_peer("user-1", Path::new("/workspace/demo"), HarnessKind::Cli);
    let room = comms
        .open_channel(
            "user-1",
            Path::new("/workspace/demo"),
            OpenChannelOpts {
                name: Some("#demo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    // 1) Single bound session: any peer message routes to it and its reply posts back to the channel.
    let mgr = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture_a.launch_config(),
    ));
    let mut events = mgr.subscribe_events();
    let alpha = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture_a.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: Some("#demo".into()),
            handle: Some("alpha".into()),
            parent_session_id: None,
        })
        .await
        .unwrap();
    assert_eq!(alpha.channel_id.as_deref(), Some(room.id.as_str()));
    assert_eq!(alpha.handle.as_deref(), Some("alpha"));
    wait_for_status(&mut events, &alpha.id, SessionStatus::Idle).await;

    comms
        .send_message(
            "user-1",
            Path::new("/workspace/demo"),
            "#demo",
            "hello room".into(),
        )
        .unwrap();

    // Wait for alpha to finish its turn and post the reply back to #demo.
    timeout(Duration::from_secs(5), async {
        loop {
            let (_, msgs) = comms.peek_channel(Some("user-1"), "#demo", 20).unwrap();
            if msgs
                .iter()
                .any(|m| m.from == alpha.id && m.body == "ack turn 1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("expected single bound session to reply in channel");

    // 2) Add a second session (@beta) to #demo -> now @mention is required.
    let beta = mgr
        .start_session(StartSessionOpts {
            driver: "agy".into(),
            cwd: fixture_b.dir.path().to_string_lossy().into_owned(),
            model: None,
            channel: Some("#demo".into()),
            handle: Some("beta".into()),
            parent_session_id: None,
        })
        .await
        .unwrap();
    wait_for_status(&mut events, &beta.id, SessionStatus::Idle).await;

    // Unmentioned message should route to neither alpha nor beta.
    comms
        .send_message(
            "user-1",
            Path::new("/workspace/demo"),
            "#demo",
            "general note without mention".into(),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(mgr.session_history(&alpha.id).unwrap().1.len(), 2);
    assert_eq!(mgr.session_history(&beta.id).unwrap().1.len(), 0);

    // Mentioning @beta should route ONLY to beta (not alpha).
    comms
        .send_message(
            "user-1",
            Path::new("/workspace/demo"),
            "#demo",
            "Hey @beta please check this".into(),
        )
        .unwrap();

    timeout(Duration::from_secs(5), async {
        loop {
            let (_, msgs) = comms.peek_channel(Some("user-1"), "#demo", 20).unwrap();
            if msgs
                .iter()
                .any(|m| m.from == beta.id && m.body == "ack turn 1")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("expected @beta session to reply in channel");

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        mgr.session_history(&alpha.id).unwrap().1.len(),
        2,
        "alpha must not receive @beta message"
    );
    assert_eq!(mgr.session_history(&beta.id).unwrap().1.len(), 2);

    mgr.shutdown_all();
}

#[test]
fn mentions_handle_enforces_token_boundaries() {
    assert!(mentions_handle("hi @beta please check", "beta"));
    assert!(mentions_handle("@BETA: status?", "beta"));
    assert!(mentions_handle("(@alpha)", "alpha"));
    assert!(!mentions_handle("email user@beta.example.com", "beta"));
    assert!(!mentions_handle("hi @beta-2", "beta"));
    assert!(!mentions_handle("hi @beta_2", "beta"));
    // Mentions inside inline code or fenced blocks must not wake sibling agents.
    assert!(!mentions_handle(
        "example: `@beta` and ``@beta`` in code",
        "beta"
    ));
    assert!(!mentions_handle(
        "look:\n```\n@beta inside fence\n```\ndone",
        "beta"
    ));
    assert!(mentions_handle(
        "look:\n```\n@beta inside fence\n```\nnow ping @beta for real",
        "beta"
    ));
    assert!(mentions_handle("code `@other` then real @beta", "beta"));
}

struct DummyLang;
impl GuestLanguage for DummyLang {
    fn identity(&self) -> LanguageIdentity {
        LanguageIdentity {
            id: "steel",
            language: "Scheme",
            engine: "Steel",
            program_format: "scheme",
            result_kind: "scheme",
            console_prefix: "print",
        }
    }
    fn runner_command(&self) -> Result<RunnerCommand, String> {
        Err("unused".into())
    }
    fn project_bindings(&self, _: &[crate::capability::CapabilityMeta]) -> Value {
        json!([])
    }
    fn binding_name(
        &self,
        _: &[crate::capability::CapabilityMeta],
        m: &crate::capability::CapabilityMeta,
    ) -> String {
        m.api_path.join("/")
    }
    fn signature(
        &self,
        _: &[crate::capability::CapabilityMeta],
        m: &crate::capability::CapabilityMeta,
    ) -> String {
        m.api_path.join("/")
    }
    fn tool_description(&self, _: &[crate::capability::CapabilityMeta]) -> String {
        String::new()
    }
    fn source_description(&self) -> &'static str {
        ""
    }
    fn inputs_description(&self) -> &'static str {
        ""
    }
    fn format_metadata(&self, value: &Value) -> String {
        value.to_string()
    }
    fn post_describe(
        &self,
        _: &str,
        value: Value,
        _: &[crate::capability::CapabilityMeta],
    ) -> Value {
        value
    }
}

#[tokio::test]
async fn session_steel_capabilities_start_list_and_stop() {
    let fixture = MockAcpFixture::new(&format!(r#"{HANDSHAKE}exec sleep 30"#));
    let comms = Arc::new(CommsHub::new());
    let sessions = Arc::new(SessionManager::with_agy_launch(
        Arc::clone(&comms),
        fixture.launch_config(),
    ));
    let catalog = Arc::new(CapabilityCatalog::new());
    register_session_capabilities(&catalog);

    let ctx = CallContext {
        cwd: fixture.dir.path().to_path_buf(),
        session_id: "caller-1".into(),
        language_id: "steel".into(),
        worker_driver: "agy".into(),
        disabled_namespaces: Vec::new(),
        env: Default::default(),
        file_coverage: Arc::new(FileCoverageLedger::default()),
        catalog: Arc::clone(&catalog),
        extra_capabilities: Vec::new(),
        language: Arc::new(DummyLang),
        jobs: Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new()))),
        comms,
        sessions,
    };

    let start_cap = catalog
        .get_by_api_path(&["sessions".into(), "start".into()])
        .expect("sessions/start registered");
    let list_cap = catalog
        .get_by_api_path(&["sessions".into(), "list".into()])
        .expect("sessions/list registered");
    let rename_cap = catalog
        .get_by_api_path(&["sessions".into(), "rename".into()])
        .expect("sessions/rename registered");
    let stop_cap = catalog
        .get_by_api_path(&["sessions".into(), "stop".into()])
        .expect("sessions/stop registered");

    let started = start_cap
        .call(
            &ctx,
            json!({
                "driver": "agy",
                "cwd": fixture.dir.path().to_string_lossy(),
                "handle": "helper"
            }),
        )
        .await
        .unwrap();
    let sid = started["id"].as_str().unwrap().to_string();

    let renamed = rename_cap
        .call(&ctx, json!({ "sessionId": sid, "handle": "@architect" }))
        .await
        .unwrap();
    assert_eq!(renamed["handle"], "architect");

    let listed = list_cap.call(&ctx, json!({})).await.unwrap();
    assert_eq!(listed["sessions"].as_array().unwrap().len(), 1);
    assert_eq!(listed["sessions"][0]["id"], sid);
    assert_eq!(listed["sessions"][0]["handle"], "architect");

    let stopped = stop_cap
        .call(&ctx, json!({ "sessionId": sid }))
        .await
        .unwrap();
    assert_eq!(stopped["stopped"], true);
}
