//! Offline Pi RPC fixtures. Only the fixture child sees its synthetic launch.
use super::*;
use cant_protocol::daemon::ReplLaunchId;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(5);
const STATE: &str = r#"read -r init
printf '{"id":"init-1","type":"response","command":"get_state","success":true,"data":{"sessionFile":"%s","sessionId":"conversation"}}\n' "$4""#;

fn marker() -> Value {
    json!({
        "name":"cant-janet-v1", "description":"Cant managed Janet v1", "source":"extension",
        "sourceInfo":{"path":"/workspace/demo/index.ts", "source":"local", "scope":"temporary", "origin":"top-level"}
    })
}

fn startup(commands: Value) -> String {
    let reply = json!({"id":"commands-2", "type":"response", "command":"get_commands", "success":true, "data":{"commands":commands}});
    format!("{STATE}\nread -r commands\necho '{reply}'")
}

fn fixture(stamped: bool, script: &str) -> (TempDir, InteractiveSpawnEnv, PiLaunchConfig) {
    let cwd = tempfile::tempdir().unwrap();
    let env = InteractiveSpawnEnv {
        repl_guest: GuestId::Janet.into(),
        launch: stamped.then(|| ReplLaunchId(Uuid::new_v4().to_string())),
        daemon_socket: Some(cwd.path().join("fixture.sock")),
        slot_env: Default::default(),
        session_id: "sess_fixture".into(),
        room_channel: None,
        model: None,
        system_prompt: None,
        session_skills: Default::default(),
        pi_session_file: Some(cwd.path().join("demo.jsonl")),
        resume_handle: None,
        strict_native: false,
        isolate_node_env: false,
    };
    let launch = PiLaunchConfig {
        program: "/bin/sh".into(),
        prefix_args: vec!["-ec".into(), script.into(), "fixture".into()],
    };
    (cwd, env, launch)
}

fn spawn(stamped: bool, script: &str) -> (TempDir, InteractiveSpawnEnv, PiRpcProcess) {
    let (cwd, env, launch) = fixture(stamped, script);
    let pi = PiRpcProcess::spawn(&launch, &cwd.path().canonicalize().unwrap(), &env).unwrap();
    (cwd, env, pi)
}

#[tokio::test]
async fn stamped_cwd_must_already_be_physical_before_session_setup() {
    let (dir, mut env, launch) = fixture(true, r#"pwd -P > "$4""#);
    let root = dir.path().canonicalize().unwrap();
    let physical = root.join("project");
    fs::create_dir(&physical).unwrap();
    let alias = root.join("alias");
    std::os::unix::fs::symlink(&physical, &alias).unwrap();
    let sessions = root.join("sessions");
    let observed = sessions.join("demo.jsonl");
    env.pi_session_file = Some(observed.clone());
    let file = root.join("file");
    fs::write(&file, "").unwrap();
    for path in [
        physical.join(""),
        physical.join("."),
        format!("{}//project", root.display()).into(),
        alias.clone(),
        root.join("missing"),
        file,
        ".".into(),
    ] {
        let Err(err) = PiRpcProcess::spawn(&launch, &path, &env) else {
            panic!("accepted {path:?}");
        };
        assert!(
            err.contains("canonical working directory"),
            "{path:?}: {err}"
        );
        assert!(!sessions.exists());
    }
    for path in [&physical, &alias] {
        let pi = PiRpcProcess::spawn(&launch, path, &env).unwrap();
        pi.shutdown().await;
        assert_eq!(
            fs::read_to_string(&observed).unwrap(),
            format!("{}\n", physical.display())
        );
        fs::remove_file(&observed).unwrap();
        env.launch = None; // Legacy Pi continues to accept the alias.
    }
}

#[test]
fn requires_one_unsuffixed_marker_with_extension_provenance() {
    let valid = marker();
    let accepts = |commands: Value| has_managed_marker(&commands, GuestId::Janet.into());
    assert!(accepts(json!([{"name":"other"},valid])));
    assert!(!accepts(json!([valid, valid])));
    for (field, value) in [
        ("/description", "old"),
        ("/source", "prompt"),
        ("/sourceInfo/path", "relative"),
        ("/sourceInfo/source", " "),
        ("/sourceInfo/scope", "unknown"),
        ("/sourceInfo/origin", "unknown"),
    ] {
        let mut invalid = marker();
        *invalid.pointer_mut(field).unwrap() = value.into();
        assert!(!accepts(json!([invalid])), "{field}");
    }
}

fn js_marker() -> Value {
    let mut js = marker();
    js["name"] = "cant-psychoscript-v1".into();
    js["description"] = "Cant managed PsychoScript v1".into();
    js
}

fn monty_marker() -> Value {
    let mut m = marker();
    m["name"] = "cant-monty-v1".into();
    m["description"] = "Cant managed Monty v1".into();
    m
}

fn lua_marker() -> Value {
    let mut m = marker();
    m["name"] = "cant-lua-v1".into();
    m["description"] = "Cant managed Lua v1".into();
    m
}

#[test]
fn marker_must_match_the_pin_without_other_guest_or_shadowed_commands() {
    for (guest, expected, other) in [
        (GuestId::Janet, marker(), js_marker()),
        (GuestId::PsychoScript, js_marker(), marker()),
        (GuestId::Monty, monty_marker(), marker()),
    ] {
        for invalid in [
            json!([other]),
            json!([expected, other]),
            json!([expected, expected]),
            json!([expected, {"name":"cant-janet-v1:2"}]),
            json!([expected, {"name":"cant-psychoscript-v1:2"}]),
            json!([expected, {"name":"cant-monty-v1:2"}]),
        ] {
            assert!(
                !has_managed_marker(&invalid, guest.into()),
                "{guest:?}: {invalid}"
            );
        }
    }
}

#[tokio::test]
async fn pi_exports_and_preflights_only_the_launch_guest() {
    let mut native = marker();
    native["name"] = json!("cant-native-v1");
    native["description"] = json!("Cant managed Native v1");
    for (guest, expected, exclude_codemode, reply) in [
        (
            Some(SessionGuest::Native),
            "native",
            false,
            startup(json!([native])),
        ),
        (
            Some(GuestId::Janet.into()),
            "janet",
            true,
            startup(json!([marker()])),
        ),
        (
            Some(GuestId::PsychoScript.into()),
            "psychoscript",
            true,
            startup(json!([js_marker()])),
        ),
        (
            Some(GuestId::Monty.into()),
            "monty",
            true,
            startup(json!([monty_marker()])),
        ),
        (
            Some(GuestId::Lua.into()),
            "lua",
            true,
            startup(json!([lua_marker()])),
        ),
        (None, "unset", false, STATE.into()),
    ] {
        let arg_check = if exclude_codemode {
            r#"[ "$#" = 6 ] && [ "$5" = --exclude-tools ] && [ "$6" = codemode ]"#
        } else {
            r#"[ "$#" = 4 ]"#
        };
        let script =
            format!("[ \"${{CANT_REPL_GUEST-unset}}\" = {expected} ] && {arg_check}\n{reply}");
        let (cwd, mut env, launch) = fixture(guest.is_some(), &script);
        env.repl_guest = guest.unwrap_or(GuestId::Janet.into());
        env.slot_env
            .insert("CANT_REPL_GUEST".into(), "stale".into());
        let mut pi =
            PiRpcProcess::spawn(&launch, &cwd.path().canonicalize().unwrap(), &env).unwrap();
        timeout(LIMIT, pi.initialize(&env, &CancellationToken::new()))
            .await
            .unwrap()
            .unwrap();
        pi.shutdown().await;
    }
}

#[tokio::test]
async fn no_fallback_on_wrong_conversation_failed_reply_eof_or_shadowed_marker() {
    let ok = startup(json!([marker()]));
    for script in [
        ok.replace("conversation", " "),
        ok.replace("$4", "$4.other"),
        ok.replace("get_commands", "get_state"),
        ok.replace("commands-2", "commands-1"),
        ok.replace("\"success\":true", "\"success\":false"),
        format!("{STATE}\nread -r commands"),
        startup(json!([])),
        startup(json!([marker(),{"name":"cant-janet-v1:2"}])),
    ] {
        let (_cwd, env, mut pi) = spawn(true, &script);
        assert!(
            timeout(LIMIT, pi.initialize(&env, &CancellationToken::new()))
                .await
                .unwrap()
                .is_err()
        );
        pi.shutdown().await;
    }
}

async fn wait_for_signal(cwd: &TempDir) {
    while !cwd.path().join("signalled").exists() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn startup_cancels_dialog_and_stop_preempts_flood_or_partial_record() {
    for output in [
        "while [ ! -f done ]; do echo '{}'; done",
        "printf '{{'; cat >/dev/null",
    ] {
        let script = format!(
            r#"{STATE}
read -r commands
echo '{{"type":"extension_ui_request","method":"select","id":"dialog"}}'
read -r reply
case "$reply" in *'"cancelled":true'*) ;; *) exit 1;; esac
: > signalled
{output}"#
        );
        let (cwd, env, mut pi) = spawn(true, &script);
        let stop = CancellationToken::new();
        let cancel = async {
            wait_for_signal(&cwd).await;
            stop.cancel();
        };
        let (result, ()) = timeout(LIMIT, async {
            tokio::join!(pi.initialize(&env, &stop), cancel)
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap_err(), "session stopped");
        fs::write(cwd.path().join("done"), "").unwrap();
        pi.shutdown().await;
    }
}

async fn turn(
    pi: &mut PiRpcProcess,
    prompt: &str,
    cancel: &mut mpsc::UnboundedReceiver<()>,
) -> (Result<(), String>, Vec<String>) {
    let mut complete = Vec::new();
    let (_tx, mut perms) = mpsc::unbounded_channel();
    let result = pi
        .run_turn(
            "sess_fixture",
            None,
            1,
            prompt,
            &mut perms,
            cancel,
            &CancellationToken::new(),
            |ev| {
                if let SessionEvent::TurnComplete { stop_reason, .. } = ev {
                    complete.push(stop_reason);
                }
            },
        )
        .await;
    (result, complete)
}

#[tokio::test]
async fn turn_data_must_follow_started_even_if_a_valid_ack_and_settle_follow() {
    let ready = startup(json!([marker()]));
    for early in [
        json!({"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"demo"}}),
        json!({"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"failed","usage":{"output":3}}}),
        json!({"type":"tool_execution_start","toolName":"demo","toolCallId":"call"}),
        json!({"type":"tool_execution_end","toolName":"demo","toolCallId":"call","isError":true}),
        json!({"type":"queue_update","steering":[],"followUp":[]}),
    ] {
        let script = format!(
            r#"{ready}
read -r prompt
echo '{early}'
echo '{{"type":"response","command":"prompt","id":"prompt-3","success":true,"data":{{"disposition":"started"}}}}'
echo '{{"type":"message_end","message":{{"role":"assistant","stopReason":"stop"}}}}'
echo '{{"type":"agent_settled"}}'
read -r stats
echo '{{"type":"response","id":"stats-4","success":false}}'"#
        );
        let (_cwd, env, mut pi) = spawn(true, &script);
        let (_tx, mut rx) = mpsc::unbounded_channel();
        let (result, complete) = timeout(LIMIT, async {
            pi.initialize(&env, &CancellationToken::new())
                .await
                .unwrap();
            turn(&mut pi, "demo", &mut rx).await
        })
        .await
        .unwrap();
        if early["type"] == "queue_update" {
            result.unwrap();
            assert_eq!(complete, ["stop"]);
        } else {
            assert!(result.unwrap_err().contains("turn data"), "{early}");
            assert!(complete.is_empty());
        }
        pi.shutdown().await;
    }
}

#[tokio::test]
async fn only_started_can_settle_and_legacy_handled_is_unchanged() {
    let started = json!({"type":"response","command":"prompt","id":"prompt-3","success":true,"data":{"disposition":"started"}});
    for (stamped, reply, reason) in [
        (true, started, Some("end_turn")),
        (true, json!({"type":"agent_settled"}), None),
        (
            true,
            json!({"type":"response","command":"prompt","id":"prompt-3","success":false}),
            None,
        ),
        (
            true,
            json!({"type":"response","command":"prompt","id":"prompt-3","data":{"disposition":"started"}}),
            None,
        ),
        (
            true,
            json!({"type":"response","command":"prompt","id":"prompt-3","success":true,"data":{}}),
            None,
        ),
        (
            true,
            json!({"type":"response","command":"prompt","id":"prompt-3","success":true,"data":{"disposition":"queued"}}),
            None,
        ),
        (
            true,
            json!({"type":"response","command":"prompt","id":"prompt-3","success":true,"data":{"disposition":"handled"}}),
            None,
        ),
        (
            false,
            json!({"type":"response","id":"prompt-2","success":true,"data":{"disposition":"handled"}}),
            Some("handled"),
        ),
    ] {
        let startup = if stamped {
            startup(json!([marker()]))
        } else {
            STATE.into()
        };
        let script = format!(
            r#"{startup}
read -r prompt
echo '{reply}'
echo '{{"type":"agent_settled"}}'
read -r stats
echo '{{"type":"response","id":"stats-4","success":false}}'"#
        );
        let (_cwd, env, mut pi) = spawn(stamped, &script);
        let (_tx, mut rx) = mpsc::unbounded_channel();
        let (result, complete) = timeout(LIMIT, async {
            pi.initialize(&env, &CancellationToken::new())
                .await
                .unwrap();
            turn(&mut pi, "demo", &mut rx).await
        })
        .await
        .unwrap();
        assert_eq!(result.is_ok(), reason.is_some(), "{reply}");
        assert_eq!(complete, reason.into_iter().collect::<Vec<_>>(), "{reply}");
        pi.shutdown().await;
    }
}

#[tokio::test]
async fn slash_never_written_and_cancel_interrupts_prompt_before_ack() {
    for slash in [true, false] {
        let script = format!(
            "{}\nread -r prompt\n: > signalled\ncat >/dev/null",
            startup(json!([marker()]))
        );
        let (cwd, env, mut pi) = spawn(true, &script);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (result, complete) = timeout(LIMIT, async {
            pi.initialize(&env, &CancellationToken::new())
                .await
                .unwrap();
            if slash {
                return turn(&mut pi, " /demo", &mut rx).await;
            }
            let cancel = async {
                wait_for_signal(&cwd).await;
                tx.send(()).unwrap();
            };
            tokio::join!(turn(&mut pi, "demo", &mut rx), cancel).0
        })
        .await
        .unwrap();
        assert!(result.is_err() && complete.is_empty());
        pi.shutdown().await;
        assert_eq!(cwd.path().join("signalled").exists(), !slash);
    }
}
