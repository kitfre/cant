//! Opt in with `just test-psychoscript`.
use cant_host::daemon::{send_daemon_request_if_running, shutdown_daemon};
use cant_protocol::daemon::{
    Backend, BackendChange, DaemonRequest as Request, DaemonResponse as Response, SessionStatus,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::{symlink, PermissionsExt},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::{sleep, timeout},
};

// Use the plugin's actual argv for ACP and the app-server's actual -c config
// for Codex. Discover tools before acknowledging session/thread creation, then
// hand the exact stdio launch back to the test so it can outlive the driver.
const DRIVER: &str = r#"#!/usr/bin/env bun
import assert from 'node:assert/strict';
import { realpathSync, writeFileSync } from 'node:fs';

const argv = process.argv.slice(2);
const agy = argv[0] === 'acp';
const config = Bun.TOML.parse(argv.filter(arg => arg.startsWith('mcp_servers.')).join('\n'));
const server = agy ? (await Bun.file('plugin.json').json()).mcpServers.cant
                   : config.mcp_servers.cant_managed;
const env = {HOME: process.env.HOME, PATH: process.env.PATH};
for (const key of server.env_vars ?? Object.keys(process.env)) env[key] = process.env[key];
assert.equal(env.CANT_SOCKET, process.cwd() + '/cant.sock');
assert.equal(server.command, agy ? 'cant' : realpathSync('cant'));
const cmd = [server.command, ...server.args];

for await (const line of console) {
    if (!line) continue;
    const {id, method} = JSON.parse(line);
    if (id === undefined) continue;
    let result;
    if (method === 'initialize') result = {protocolVersion: 1};
    else if (method === 'config/read') result = {config};
    else {
        assert.equal(method, agy ? 'session/new' : 'thread/start');
        const list = {jsonrpc:'2.0', id:1, method:'tools/list', params:{}};
        const out = Bun.spawnSync({cmd, env, stdin:Buffer.from(JSON.stringify(list)+'\n')});
        assert.equal(out.exitCode, 0, out.stderr.toString());
        const tools = JSON.parse(out.stdout.toString()).result.tools;
        assert.deepEqual(tools.map(t => t.name), agy ? ['repl', 'jobs', 'background'] : ['repl', 'jobs']);
        assert.deepEqual(tools[0].inputSchema.properties.language.enum, ['psychoscript']);
        writeFileSync('bridge.json', JSON.stringify([cmd, env]));
        result = agy ? {sessionId:'demo'} : {thread:{id:'demo'}};
    }
    console.log(JSON.stringify({jsonrpc:'2.0', id, result}));
}
"#;

#[tokio::test]
#[ignore = "requires Bun and the cant-psychoscript-runner sibling"]
async fn managed_mcp_is_bound_to_the_live_driver() -> std::io::Result<()> {
    timeout(Duration::from_secs(45), exercise()).await.unwrap()
}

async fn exercise() -> std::io::Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().canonicalize()?;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
    let state = root.join("state");
    fs::create_dir(&state)?;
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700))?;
    let socket = root.join("cant.sock");
    let mock = root.join("driver.js");
    let config = root.join("config.json");
    fs::write(&mock, DRIVER)?;
    fs::set_permissions(&mock, fs::Permissions::from_mode(0o700))?;
    fs::write(&config, r#"{"language":"janet","mixedGuests":true}"#)?;
    fs::write(
        root.join("plugin.json"),
        include_str!("../../../adapters/antigravity/mcp_config.json"),
    )?;
    symlink(env!("CARGO_BIN_EXE_cant"), root.join("cant"))?;
    let cli = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cant"));
        cmd.env_clear()
            .current_dir(&root)
            .env("HOME", &root)
            .env(
                "PATH",
                format!("{}:{}", root.display(), std::env::var("PATH").unwrap()),
            )
            .env("CANT_CONFIG", &config)
            .env("CANT_DATA_DIR", &state)
            .env("CANT_SOCKET", &socket)
            .env("TOKIO_WORKER_THREADS", "2")
            .kill_on_drop(true);
        cmd
    };
    let mut daemon = cli()
        .env("CANT_AGY_BIN", &mock)
        .env("CANT_CODEX_BIN", &mock)
        .arg("daemon")
        .spawn()?;
    while send_daemon_request_if_running(&socket, &Request::Ping)
        .await
        .unwrap()
        .is_none()
    {
        assert!(daemon.try_wait()?.is_none());
        sleep(Duration::from_millis(20)).await;
    }
    let rpc = async |req| {
        send_daemon_request_if_running(&socket, &req)
            .await
            .unwrap()
            .unwrap()
    };
    let Response::BackendSettings { settings } =
        rpc(Request::BackendSettings { channel_id: None }).await
    else {
        panic!("no backend settings")
    };
    let reply = rpc(Request::SetBackend {
        channel_id: None,
        revision: settings.revision,
        change: BackendChange::Default {
            guest: Backend::PsychoScript,
        },
    })
    .await;
    assert!(
        matches!(reply, Response::BackendSettings { .. }),
        "{reply:?}"
    );
    let unbound = cli()
        .args(["mcp", "--language", "psychoscript"])
        .output()
        .await?;
    assert!(
        !unbound.status.success()
            && String::from_utf8_lossy(&unbound.stderr).contains("managed launch")
    );

    // A global provider can receive callbacks only as the live MCP caller.
    let mut provider = cant_host::transport::client::WsClient::connect_unix(&socket)
        .await
        .map_err(io::Error::other)?;
    let attach = json!({
        "kind":"request", "id":"attach-1",
        "request": {
            "type":"attach_adapter", "adapter_id":"demo", "session_id":"workbench", "scope":"global",
            "capabilities":[{
                "toolName":"board/receipt", "apiPath":["board","receipt"], "description":"Record a receipt",
                "paramsSchema":{"type":"object","properties":{"id":{"type":"string"},"summary":{"type":"string"}},"additionalProperties":false}
            }]
        }
    });
    provider
        .send_raw_text(attach.to_string())
        .await
        .map_err(io::Error::other)?;
    let ack = provider
        .recv_frame()
        .await
        .map_err(io::Error::other)?
        .unwrap();
    assert!(matches!(
        ack,
        cant_protocol::daemon::WsServerFrame::Response {
            response: Response::AdapterAttached { rejected_capabilities, .. },
            ..
        } if rejected_capabilities.is_empty()
    ));
    let invoke = json!({"code":"cant().board.receipt({id:'r1',summary:'verified'})"});

    for (driver, other) in [("agy", "codex"), ("codex", "agy")] {
        let reply = rpc(Request::SessionStart {
            driver: driver.into(),
            cwd: root.to_str().unwrap().into(),
            channel: Some("#orchard".into()),
            handle: Some(driver.into()),
            parent_session_id: None,
            model: None,
            system_prompt: None,
            role: Default::default(),
            workbench_skills: None,
            guest: None,
        })
        .await;
        let Response::SessionStarted { session } = reply else {
            panic!("{reply:?}")
        };
        let session_id = session.id;
        loop {
            let reply = rpc(Request::SessionHistory {
                session_id: session_id.clone(),
            })
            .await;
            let Response::SessionHistoryResp { session, .. } = reply else {
                panic!("{reply:?}")
            };
            match session.status {
                SessionStatus::Idle => break,
                SessionStatus::Starting => sleep(Duration::from_millis(20)).await,
                _ => panic!("{driver} did not initialize: {session:?}"),
            }
        }
        let (cmd, env): (Vec<String>, BTreeMap<String, String>) =
            serde_json::from_slice(&fs::read(root.join("bridge.json"))?).unwrap();
        assert_eq!(env["CANT_WORKER_SESSION_ID"], session_id);
        let spawn = |args: &[String]| {
            Command::new(&cmd[0])
                .args(args)
                .current_dir(&root)
                .env_clear()
                .envs(&env)
                .kill_on_drop(true)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let mut wrong = spawn(&["mcp".into(), "--driver".into(), other.into()]);
        assert_stale(eval(&mut wrong, invoke.clone()).await);
        let mut mcp = spawn(&cmd[1..]);
        for args in [
            json!({"language":"janet","code":"1"}),
            json!({"sessionId":"other","code":"1"}),
            json!({"cwd":"/workspace/demo","code":"1"}),
        ] {
            let denied = eval(&mut mcp, args).await;
            assert_eq!(denied["error"]["code"], -32602, "{denied}");
        }
        for (args, expected) in [
            (
                json!({"code":"const next = (() => { let n = 40; return () => ++n })(); next()"}),
                "⇒ 41",
            ),
            (
                json!({"code":"next()", "language":"psychoscript", "sessionId":session_id, "cwd":root}),
                "⇒ 42",
            ),
            (
                json!({"code":"cant().capabilities.list({namespace:'board'})[0].binding"}),
                "board.receipt",
            ),
        ] {
            assert_ok(eval(&mut mcp, args).await, expected);
        }

        {
            let req = eval(&mut mcp, invoke.clone());
            tokio::pin!(req);
            let frame = tokio::select! {
                frame = provider.recv_frame() => frame.map_err(io::Error::other)?.unwrap(),
                early = &mut req => panic!("Expected a callback: {early}"),
            };
            let cant_protocol::daemon::WsServerFrame::InvokeCapability {
                caller_session_id,
                call_id,
                tool_name,
                args,
            } = frame
            else {
                panic!("{frame:?}");
            };
            assert_eq!(caller_session_id.as_deref(), Some(session_id.as_str()));
            assert_eq!(tool_name, "board/receipt");
            assert_eq!(args, json!({"id":"r1","summary":"verified"}));
            provider
                .send_frame(&cant_protocol::daemon::WsClientFrame::AdapterResult {
                    call_id,
                    ok: true,
                    value: Some(json!(43)),
                    error: None,
                })
                .await
                .map_err(io::Error::other)?;
            assert_ok(req.await, "⇒ 43");
        }

        // This is the same live workspace. Prior discovery must not override a caller disable.
        let mut args = cmd[1..].to_vec();
        args.extend(["--disable".into(), "board.receipt".into()]);
        let hidden = json!({"code":"cant().capabilities.list({namespace:'board'}).length"});
        assert_ok(eval(&mut spawn(&args), hidden).await, "⇒ 0");

        let background = json!({"op":"run","script":"/bin/echo","args":["orchard"]});
        if driver == "agy" {
            assert_ok(
                tool(&mut mcp, "background", background.clone()).await,
                "orchard",
            );
        }
        let expected = if driver == "agy" {
            "script · succeeded"
        } else {
            "No jobs in this session."
        };
        assert_ok(tool(&mut mcp, "jobs", json!({"op":"list"})).await, expected);
        let denied = tool(&mut mcp, "jobs", json!({"op":"list", "allSessions":true})).await;
        assert_eq!(denied["error"]["code"], -32602, "{denied}");

        let reply = rpc(Request::SessionStop { session_id }).await;
        assert!(matches!(reply, Response::Ok), "{reply:?}");
        assert_stale(eval(&mut mcp, invoke.clone()).await);
        assert_stale(tool(&mut mcp, "jobs", json!({"op":"list"})).await);
        if driver == "agy" {
            assert_stale(tool(&mut mcp, "background", background).await);
        }
    }
    drop(provider);
    shutdown_daemon(&socket).await.unwrap();
    assert!(daemon.wait().await?.success());
    Ok(())
}

async fn eval(child: &mut tokio::process::Child, mut args: Value) -> Value {
    args["op"] = json!("eval");
    tool(child, "repl", args).await
}

async fn tool(child: &mut tokio::process::Child, name: &str, args: Value) -> Value {
    let req = json!({"jsonrpc":"2.0", "id":1,"method":"tools/call", "params":{"name":name, "arguments":args, "_meta":{"progressToken":1}}});
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.as_mut().unwrap())
        .read_line(&mut line)
        .await
        .unwrap();
    serde_json::from_str(&line).unwrap()
}

fn assert_ok(reply: Value, expected: &str) {
    assert_eq!(reply["result"]["isError"], false, "{reply}");
    assert!(
        reply["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(expected),
        "{reply}"
    );
}

fn assert_stale(reply: Value) {
    assert_eq!(reply["result"]["isError"], true, "{reply}");
    assert!(
        reply["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Stale managed REPL launch"),
        "{reply}"
    );
}
