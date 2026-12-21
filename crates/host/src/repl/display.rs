//! A display is only an annotation of an unchanged, already-visible value.
//! Never locate values by searching for a preview or delimiter in guest text.
use super::{ReplToolResponse, MAX_REPLY_BYTES, MAX_REPLY_LINES};
use crate::{language::Language, pool::runtime::redact};
use cant_protocol::display::{Display, Kind};
use serde_json::Value;

/// Only called on successful execution. Remove even invalid annotations before
/// a describe projection or the generic metadata formatter can see them.
pub(super) fn take(
    language: Language,
    submission: Option<u64>,
    value: &mut Value,
) -> Option<Display> {
    let wire = value.as_object_mut()?.remove("display")?;
    if language.id != "monty"
        || language.program_format != "python"
        || submission? == 0
        || value.get("kind")? != language.program_format
        || value.get("truncated")? != false
        || value.get("view").is_some()
    {
        return None;
    }
    let preview = value.get("preview")?.as_str()?;
    let display = Display::decode(preview, &wire)?;
    if display.start != 0 || display.end != preview.len() {
        return None;
    }
    let ty = value.get("type")?.as_str()?;
    let root = display.nodes.first()?;
    let matches = match root.kind {
        Kind::Text => ty == "str",
        Kind::Scalar => matches!(ty, "int" | "float" | "bool"),
        Kind::Tuple => ty == "tuple",
        Kind::List => ty == "list",
        Kind::Record => {
            let [lo, hi] = root.name?;
            preview.get(lo..hi)? == ty
        }
    };
    matches.then_some(display)
}

pub(super) fn rebased(
    display: Display,
    value: &Value,
    text: &str,
    body_start: Option<usize>,
    offset: usize,
) -> Option<Value> {
    let display = display.rebase(body_start?.checked_add(offset)?, text)?;
    if text.get(display.start..display.end)? != value.get("preview")?.as_str()? {
        return None;
    }
    serde_json::to_value(display).ok()
}

/// Job and room notices are appended after assembly. Do not change what is
/// drained or the text itself; a too-large or sensitive suffix costs the marks.
pub(super) fn check_suffix(reply: &mut ReplToolResponse) {
    if let Some(raw) = reply.raw_value.as_mut().and_then(Value::as_object_mut) {
        if raw.contains_key("display")
            && (reply.text.len() > MAX_REPLY_BYTES
                || reply.text.lines().count() > MAX_REPLY_LINES
                || redact(reply.text.clone()) != reply.text)
        {
            raw.remove("display");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        language::{BindingPlan, GuestLanguage, StubLang, STEEL, TEST_MONTY},
        repl::{
            redact_reply, CapabilityMeta, ConsoleEntry, ConsoleLevel, ReplManager, ReplRequest,
            ReplWorkspace, WorkspaceKey,
        },
        runner_process::RunnerCommand,
    };
    use serde_json::json;
    use std::sync::Arc;

    fn marked(text: &str) -> Value {
        json!({"kind":"python", "type":"str", "preview":text, "truncated":false,
            "display":{"format":"display/v1", "start":0, "end":text.len(),
                "nodes":[{"kind":"text", "span":[0,text.len()]}]}})
    }

    struct Scripted {
        submission_ids: bool,
    }
    impl GuestLanguage for Scripted {
        fn identity(&self) -> Language {
            TEST_MONTY
        }
        fn binding_key(&self, path: &[String]) -> String {
            path.join(".")
        }
        fn project(&self, metas: Vec<CapabilityMeta>) -> Arc<dyn BindingPlan> {
            StubLang.project(metas)
        }
        fn source_description(&self) -> &'static str {
            "code"
        }
        fn inputs_description(&self) -> &'static str {
            "inputs"
        }
        fn format_metadata(&self, value: &Value) -> String {
            value.to_string()
        }
        fn runner_command(&self) -> Result<RunnerCommand, String> {
            let mut raw = marked("π\nQ");
            raw["resultHint"] = json!("⇒ π\nQ");
            let script = r#"
echo '{"type":"ready","protocolVersion":1,"runner":{"id":"demo","programFormat":"python","submissionIds":IDS}}'
read -r frame
printf '%s\n' '{"type":"console","runId":"r1","level":"log","values":["⇒ π\nQ"]}'
printf '%s\n' '{"type":"complete","runId":"r1","ok":true,"value":RAW}'
read -r frame
printf '%s\n' '{"type":"complete","runId":"r2","ok":true,"value":RAW}'
read -r frame
printf '%s\n' '{"type":"complete","runId":"r3","ok":false,"value":RAW}'
read -r frame
printf '%s\n' '{"type":"complete","runId":"r4","ok":true,"error":{"name":"Demo","message":"failed"},"value":RAW}'
read -r frame
printf '%s%65536s%s\n' '{"type":"console","runId":"r5","level":"log","values":["' '' '"]}'
printf '%s\n' '{"type":"complete","runId":"r5","ok":true,"value":RAW}'
read -r frame
printf '%s\n' '{"type":"complete","runId":"r6","ok":true,"value":RAW}'
read -r frame
"#.replace("IDS", &self.submission_ids.to_string()).replace("RAW", &raw.to_string());
            Ok(RunnerCommand {
                executable: "/bin/sh".into(),
                args: vec!["-c".into(), script.into()],
            })
        }
    }

    fn manager() -> (ReplManager, WorkspaceKey) {
        let mut manager = ReplManager::for_test();
        manager.language = Arc::new(Scripted {
            submission_ids: true,
        });
        Arc::get_mut(&mut manager.sessions).unwrap().language = TEST_MONTY;
        let key = serde_json::from_value(
            json!({"sessionId":"demo", "cwd":"/workspace/demo", "language":"monty"}),
        )
        .unwrap();
        (manager, key)
    }

    #[tokio::test]
    async fn marked_eval_uses_exact_slot_and_never_annotates_frames_metadata_or_errors() {
        let (manager, key) = manager();
        let eval = || ReplRequest::Eval {
            code: "example()".into(),
            inputs: Default::default(),
        };
        let reply = manager.run(key.clone(), eval()).await.unwrap();
        assert!(!reply.is_error, "{}", reply.text);
        let raw = reply.raw_value.unwrap();
        let prefix = format!("repl · {} · g1/#1 · ok\n\n⇒ π\nQ\n\n⇒ ", reply.workspace_id);
        assert_eq!(reply.text, format!("{prefix}π\nQ\n\nprint: ⇒ π\nQ"));
        let display = Display::decode(&reply.text, &raw["display"]).unwrap();
        assert_eq!(
            (display.start, display.end),
            (prefix.len(), prefix.len() + 4)
        );
        assert_eq!(display.nodes[0].span, [0, 4]);
        manager.store.flush();
        let frames = manager
            .store
            .list_context_frames("demo", None, None, None, 10)
            .unwrap();
        assert_eq!(frames.len(), 1);
        let frame = manager
            .store
            .get_context_frame(&frames[0].id)
            .unwrap()
            .unwrap();
        assert!(frame.body.contains(&reply.text));
        assert!(!frame.body.contains("display/v1"));
        assert!(frame.meta.refs.unwrap().get("display").is_none());
        let describe = manager
            .run(
                key.clone(),
                ReplRequest::Describe {
                    name: "example".into(),
                },
            )
            .await
            .unwrap();
        assert!(!describe.is_error && !describe.text.contains("display/v1"));
        assert!(describe.raw_value.unwrap().get("display").is_none());
        let error = manager.run(key.clone(), eval()).await.unwrap();
        assert!(error.is_error && error.raw_value.is_none());
        // A contradictory success or a silently dropped oversize console
        // keeps its existing result but loses the annotation for this run.
        for keep in [false, false, true] {
            let reply = manager.run(key.clone(), eval()).await.unwrap();
            assert!(!reply.is_error, "{}", reply.text);
            let raw = reply.raw_value.unwrap();
            assert_eq!(raw["preview"], "π\nQ");
            assert_eq!(raw.get("display").is_some(), keep);
        }
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn legacy_runner_has_no_eval_annotation_but_one_shot_data_is_untouched() {
        use crate::executor::RunnerExecutor;
        use cant_protocol::runner::{Program, RunnerExecution};

        let (mut manager, key) = manager();
        manager.language = Arc::new(Scripted {
            submission_ids: false,
        });
        let reply = manager
            .run(
                key.clone(),
                ReplRequest::Eval {
                    code: "example()".into(),
                    inputs: Default::default(),
                },
            )
            .await
            .unwrap();
        assert_eq!(reply.submission_id, Some(1));
        assert!(reply.raw_value.unwrap().get("display").is_none());

        let mut ws = ReplWorkspace::new(key, &manager);
        let (plan, contracts) = ws.snapshot_catalog(&Default::default()).ok().unwrap();
        let execution = RunnerExecution {
            program: Program {
                format: "python".into(),
                source: "example()".into(),
                repl: None,
            },
            bindings: plan.bindings(),
            inputs: Default::default(),
        };
        let ctx = ws.bind_catalog(plan, contracts, Default::default()).ctx;
        let output = RunnerExecutor::new(manager.language.runner_command().unwrap())
            .execute(execution, ctx)
            .await
            .unwrap();
        assert_eq!(output.value["display"], marked("π\nQ")["display"]);
        manager.shutdown().await;
    }

    #[test]
    fn original_envelope_and_entire_preview_must_match() {
        let raw = marked("π\nQ");
        for (guest, id) in [(STEEL, Some(1)), (TEST_MONTY, None), (TEST_MONTY, Some(0))] {
            let mut value = raw.clone();
            assert!(take(guest, id, &mut value).is_none());
            assert!(value.get("display").is_none());
        }
        for (key, bad) in [
            ("kind", json!("scheme")),
            ("type", json!("list")),
            ("truncated", json!(true)),
            ("view", Value::Null),
        ] {
            let mut value = raw.clone();
            value[key] = bad;
            assert!(take(TEST_MONTY, Some(1), &mut value).is_none());
        }
        for (start, end) in [(0, 1), (0, 2), (2, 4), (0, 5)] {
            let mut value = raw.clone();
            value["display"]["start"] = json!(start);
            value["display"]["end"] = json!(end);
            value["display"]["nodes"][0]["span"] = json!([0, end - start]);
            assert!(take(TEST_MONTY, Some(1), &mut value).is_none());
        }
        let display = take(TEST_MONTY, Some(1), &mut raw.clone()).unwrap();
        assert!(rebased(display, &raw, "π\nR", Some(0), 0).is_none());
    }

    #[test]
    fn janet_views_survive_only_as_whole_documents() {
        let janet = Language {
            id: "janet",
            name: "Janet",
            program_format: "janet",
            mounts: crate::language::MountPolicy::Frozen,
        };
        let token = concat!("cant_", "lease_", "sample");
        let render = |language, view: Value, console: &str| {
            let mut raw = json!({"kind":"janet", "preview":"ok", "view":view, "display":{}});
            assert!(take(language, Some(1), &mut raw).is_none());
            let mut reply = ReplToolResponse {
                text: format!("⇒ ok\n\nprint: {console}"),
                is_error: false,
                workspace_id: "demo".into(),
                generation: 1,
                submission_id: Some(1),
                status: "ok".into(),
                raw_value: Some(raw),
            };
            redact_reply(language, &mut reply);
            assert!(!reply.is_error && reply.status == "ok");
            let raw = reply.raw_value.unwrap();
            assert_eq!(raw["preview"], "ok");
            assert!(raw.get("display").is_none());
            assert!(!raw.to_string().contains(token));
            (reply.text, raw)
        };
        let safe = json!({"kind":"demo.card/v1", "items":[{"display":true}, null, 42]});
        let (text, raw) = render(janet, safe.clone(), token);
        assert_eq!(text, "⇒ ok\n\nprint: [redacted]");
        assert_eq!(raw["view"], safe);
        for item in [
            json!({"text":token}),
            json!({(token):1}),
            json!({(token):1,"[redacted]":2}),
        ] {
            let view = json!({"kind":"demo.card/v1", "items":[{"nested":[item]}]});
            let (_, raw) = render(janet, view, "ok");
            assert!(raw.get("view").is_none());
        }
        // The selected guest, not a claimed envelope kind, determines policy.
        for other in [STEEL, TEST_MONTY] {
            let (_, raw) = render(other, json!({"text":token}), "ok");
            assert_eq!(raw["view"]["text"], "[redacted]");
        }
    }

    #[test]
    fn same_length_replacement_invalidates_view_keys_and_values() {
        for value in [json!([{"a":1}]), json!([{"b":"a"}])] {
            assert!(!crate::repl::unchanged_view(&value, |s| s.replace('a', "b")));
        }
    }

    #[test]
    fn drop_on_any_clipping_or_redaction_even_outside_the_value() {
        let (manager, key) = manager();
        let ws = ReplWorkspace::new(key, &manager);
        let render = |mut raw: Value, console: String| {
            let display = take(TEST_MONTY, Some(1), &mut raw).unwrap();
            let mut reply = ws.format_ok_reply(
                Some(1),
                raw,
                &[ConsoleEntry {
                    level: ConsoleLevel::Log,
                    values: vec![console.into()],
                }],
                Some(display),
            );
            redact_reply(TEST_MONTY, &mut reply);
            reply
        };
        let token = concat!("cant_", "lease_", "sample");
        let mut raw = marked("ok");
        raw["extra"] = json!([{(token):true}]);
        for reply in [
            render(marked("ok"), "x".repeat(MAX_REPLY_BYTES)),
            render(marked("ok"), "\n".repeat(MAX_REPLY_LINES)),
            render(marked("ok"), token.into()),
            render(marked(token), String::new()),
            render(raw, String::new()),
        ] {
            assert!(reply.raw_value.as_ref().unwrap().get("display").is_none());
            assert!(!reply.text.contains(token));
            assert!(!reply.raw_value.unwrap().to_string().contains(token));
        }
        for (notice, keep) in [
            ("plain".into(), true),
            (token.into(), false),
            ("x".repeat(MAX_REPLY_BYTES), false),
            ("\n".repeat(MAX_REPLY_LINES), false),
        ] {
            let mut reply = render(marked("ok"), String::new());
            reply.text.push_str(&notice);
            check_suffix(&mut reply);
            assert_eq!(reply.raw_value.unwrap().get("display").is_some(), keep);
        }
    }
}
