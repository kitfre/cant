use super::{
    tests::{restored_session_with, rpc},
    *,
};
use crate::{
    capability::CapabilityMeta,
    language::{BindingPlan, GuestLanguage, Language, StubLang, TEST_JANET, TEST_MONTY},
    runner_process::RunnerCommand,
    sessions::SessionManager,
};
use cant_protocol::daemon::{
    DaemonEvent, DaemonRequest, DaemonResponse, ReplRequest, ReplToolResponse,
    SessionActivityRecord, WorkspaceKey, WsServerFrame,
};
use cant_protocol::runner::DEFAULT_MAX_PROTOCOL_BYTES;
use serde_json::{json, Value};
use std::sync::{OnceLock, Weak};

fn raw(text: &str) -> Value {
    json!({"kind":"python", "type":"str", "preview":text, "truncated":false,
        "display":{"format":"display/v1", "start":0, "end":text.len(),
            "nodes":[{"kind":"text", "span":[0,text.len()]}]}})
}

fn reply() -> ReplToolResponse {
    ReplToolResponse {
        workspace_id: "demo".into(),
        generation: 1,
        submission_id: Some(1),
        status: "ok".into(),
        is_error: false,
        text: "π".into(),
        raw_value: Some(raw("π")),
        completion_names: Vec::new(),
    }
}

#[test]
fn only_complete_numbered_monty_evaluations_can_annotate_the_activity() {
    let display = |r: &ReplToolResponse| activity_display(TEST_MONTY, true, r);
    assert!(display(&reply()).is_some());
    assert!(activity_display(TEST_JANET, true, &reply()).is_none());
    assert!(activity_display(TEST_MONTY, false, &reply()).is_none());
    for bad in [
        ReplToolResponse {
            submission_id: None,
            ..reply()
        },
        ReplToolResponse {
            submission_id: Some(0),
            ..reply()
        },
        ReplToolResponse {
            is_error: true,
            ..reply()
        },
        ReplToolResponse {
            status: "lost".into(),
            ..reply()
        },
        ReplToolResponse {
            text: "λ".into(),
            ..reply()
        },
    ] {
        assert!(display(&bad).is_none());
    }
    for (key, value) in [
        ("truncated", json!(true)),
        ("view", Value::Null),
        ("kind", json!("scheme")),
    ] {
        let mut bad = reply();
        bad.raw_value.as_mut().unwrap()[key] = value;
        assert!(display(&bad).is_none());
    }
    let mut long = reply();
    long.text
        .push_str(&"x".repeat(ACTIVITY_OUTPUT_BYTES - long.text.len()));
    assert!(display(&long).is_some());
    long.text.push('x');
    assert!(display(&long).is_none());
}

// Both RPCs traverse the real daemon, workspace, executor and activity store.
// Only the runner's two successful evals and one sensitive result are scripted.
#[derive(Default)]
struct ScriptedMonty {
    reset_after_admission: OnceLock<Weak<SessionManager>>,
}

impl GuestLanguage for ScriptedMonty {
    fn identity(&self) -> Language {
        TEST_MONTY
    }
    fn binding_key(&self, path: &[String]) -> String {
        path.join(".")
    }
    fn project(&self, _: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
        StubLang::empty_plan()
    }
    fn source_description(&self) -> &'static str {
        "code"
    }
    fn inputs_description(&self) -> &'static str {
        "inputs"
    }
    fn format_metadata(&self, v: &Value) -> String {
        v.to_string()
    }
    fn runner_command(&self) -> Result<RunnerCommand, String> {
        // A deterministic lifecycle boundary: admitted but not yet completed.
        if let Some(session) = self.reset_after_admission.get() {
            session.upgrade().unwrap().reset_session("sess_dead")?;
        }
        let mut args = vec!["-c".into(), r#"
            printf '%s\n' '{"type":"ready","protocolVersion":1,"runner":{"id":"demo","programFormat":"python","submissionIds":true}}'
            for frame do IFS= read -r request || exit 1; printf '%s\n' "$frame"; done
        "#.into(), "demo".into()];
        for (run, text) in [("r1", "π"), ("r2", "π"), ("r3", "cant_handle_fixture")] {
            args.push(
                json!({"type":"complete", "runId":run, "ok":true, "value":raw(text)})
                    .to_string()
                    .into(),
            );
        }
        Ok(RunnerCommand {
            executable: "/bin/sh".into(),
            args,
        })
    }
}

fn eval(attached: Option<String>) -> DaemonRequest {
    let key: WorkspaceKey = serde_json::from_value(json!({
        "sessionId":"sess_dead", "cwd":"/workspace/demo", "language":"monty"
    }))
    .unwrap();
    let request = ReplRequest::Eval {
        code: "answer".into(),
        inputs: Default::default(),
        tool_summary: None,
    };
    match attached {
        Some(workspace_id) => DaemonRequest::ReplAttached {
            key,
            request,
            workspace_id,
        },
        None => DaemonRequest::Repl { key, request },
    }
}

#[tokio::test]
async fn restored_direct_and_attached_share_one_live_and_persisted_result() {
    let (_dir, manager) = restored_session_with(Arc::new(ScriptedMonty::default()));
    let mut events = manager.sessions().subscribe_events();
    let mut workspace = None;
    for index in 1..=3 {
        let DaemonResponse::Repl(reply) = rpc(&manager, &eval(workspace.take())).await else {
            panic!()
        };
        assert!(!reply.is_error, "{}", reply.text);
        let display = activity_display(TEST_MONTY, true, &reply);
        assert_eq!(display.is_some(), index != 3);
        if index == 3 {
            assert!(reply.text.contains("[redacted]"));
            assert!(reply.raw_value.as_ref().unwrap().get("display").is_none());
        }
        let (
            _,
            DaemonEvent::SessionActivity {
                active: true,
                call_id: Some(id),
                display: None,
                ..
            },
        ) = events.try_recv().unwrap()
        else {
            panic!()
        };
        let (
            _,
            DaemonEvent::SessionActivity {
                active: false,
                call_id: Some(done),
                output,
                display: live,
                ..
            },
        ) = events.try_recv().unwrap()
        else {
            panic!()
        };
        assert_eq!(done, id);
        assert_eq!(live, display);
        assert_eq!(output.as_ref(), Some(&reply.text));
        assert!(events.is_empty());
        manager.store().flush();
        let DaemonResponse::SessionActivities { activities, .. } = rpc(
            &manager,
            &DaemonRequest::SessionActivities {
                session_id: "sess_dead".into(),
                limit: Some(10),
            },
        )
        .await
        else {
            panic!()
        };
        assert_eq!(activities.len(), index);
        let saved = activities
            .iter()
            .find(|row| row.call_id.as_ref() == Some(&id))
            .unwrap();
        assert_eq!(saved.output, output);
        assert_eq!(saved.display, display);
        workspace = Some(reply.workspace_id);
    }
}

#[tokio::test]
async fn reset_between_admission_and_result_suppresses_only_managed_completion() {
    let lang = Arc::new(ScriptedMonty::default());
    let (_dir, manager) = restored_session_with(lang.clone());
    lang.reset_after_admission
        .set(Arc::downgrade(manager.sessions()))
        .unwrap();
    let mut events = manager.sessions().subscribe_events();
    let DaemonResponse::Repl(reply) = rpc(&manager, &eval(None)).await else {
        panic!()
    };
    assert!(activity_display(TEST_MONTY, true, &reply).is_some());
    assert!(matches!(
        events.try_recv().unwrap().1,
        DaemonEvent::SessionActivity { active: true, .. }
    ));
    assert!(matches!(
        events.try_recv().unwrap().1,
        DaemonEvent::SessionReset { .. }
    ));
    assert!(events.is_empty());
    manager.store().flush();
    assert!(manager
        .sessions()
        .session_activities("sess_dead", 10)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn display_fallback_keeps_the_exact_plain_frame_on_all_three_carriers() {
    let display = activity_display(TEST_MONTY, true, &reply()).unwrap();
    let row = SessionActivityRecord {
        id: 1,
        session_id: "demo".into(),
        turn_seq: 1,
        call_id: Some("demo-call".into()),
        kind: "repl eval".into(),
        summary: "repl eval (ok)".into(),
        code: Some(String::new()),
        language: Some("python".into()),
        output: Some("π".into()),
        display: Some(display),
        is_error: false,
        timestamp_ms: 1,
    };
    let event = DaemonEvent::SessionActivity {
        session_id: row.session_id.clone(),
        active: false,
        call_id: row.call_id.clone(),
        tool_name: Some(row.kind.clone()),
        summary: row.summary.clone(),
        code: row.code.clone(),
        language: row.language.clone(),
        output: row.output.clone(),
        display: row.display.clone(),
    };
    let mut direct = reply();
    direct.raw_value.as_mut().unwrap()["extra"] = json!("");

    // 1. Direct DaemonResponse carriers (Repl & SessionActivities).
    for mut resp in [
        DaemonResponse::Repl(direct),
        DaemonResponse::SessionActivities {
            session_id: "demo".into(),
            activities: vec![row.clone(), row],
        },
    ] {
        let plain = |resp: &DaemonResponse| {
            let mut wire = serde_json::to_value(resp).unwrap();
            match resp {
                DaemonResponse::Repl(_) => {
                    wire["rawValue"].as_object_mut().unwrap().remove("display");
                }
                _ => {
                    for row in wire["activities"].as_array_mut().unwrap() {
                        row.as_object_mut().unwrap().remove("display");
                    }
                }
            }
            wire
        };
        let small = encode_daemon_response(&mut resp).unwrap();
        assert!(small.contains("display/v1"));
        let size = serde_json::to_vec(&plain(&resp)).unwrap().len();
        let pad = "x".repeat(DEFAULT_MAX_PROTOCOL_BYTES - size);
        match &mut resp {
            DaemonResponse::Repl(r) => r.raw_value.as_mut().unwrap()["extra"] = json!(pad),
            DaemonResponse::SessionActivities { activities, .. } => activities[0].code = Some(pad),
            _ => unreachable!(),
        }
        let expected = plain(&resp);
        assert!(serde_json::to_string(&resp).unwrap().len() > DEFAULT_MAX_PROTOCOL_BYTES);
        let frame = encode_daemon_response(&mut resp).unwrap();
        assert_eq!(frame.len(), DEFAULT_MAX_PROTOCOL_BYTES);
        assert_eq!(serde_json::from_str::<Value>(&frame).unwrap(), expected);
    }

    // 2. WebSocket Event carrier (SessionActivity).
    {
        let mut ws_frame = WsServerFrame::Event {
            seq: Some(1),
            event,
        };
        let plain = |f: &WsServerFrame| {
            let mut wire = serde_json::to_value(f).unwrap();
            wire["event"].as_object_mut().unwrap().remove("display");
            wire
        };
        let small = encode_ws_frame(&mut ws_frame).unwrap();
        assert!(small.contains("display/v1"));
        let size = serde_json::to_vec(&plain(&ws_frame)).unwrap().len();
        let pad = "x".repeat(DEFAULT_MAX_PROTOCOL_BYTES - size);
        if let WsServerFrame::Event {
            event: DaemonEvent::SessionActivity { code, .. },
            ..
        } = &mut ws_frame
        {
            *code = Some(pad);
        }
        let expected = plain(&ws_frame);
        assert!(serde_json::to_string(&ws_frame).unwrap().len() > DEFAULT_MAX_PROTOCOL_BYTES);
        let frame = encode_ws_frame(&mut ws_frame).unwrap();
        assert_eq!(frame.len(), DEFAULT_MAX_PROTOCOL_BYTES);
        assert_eq!(serde_json::from_str::<Value>(&frame).unwrap(), expected);
    }

    // Even without the annotation the payload cannot fit.
    let mut too_big = reply();
    too_big
        .text
        .push_str(&"x".repeat(DEFAULT_MAX_PROTOCOL_BYTES));
    assert!(encode_daemon_response(&mut DaemonResponse::Repl(too_big)).is_err());
}
