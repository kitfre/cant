use super::*;
use std::{fs, sync::Arc};
use tempfile::TempDir;

// Use a real child and duplex pipes, but no installed agent, account, or network.
const OPEN_SESSION: &str = r#"
read -r initialize
printf '%s' "$initialize" > initialize.json
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
read -r new_session
printf '%s' "$new_session" > new.json
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"test","configOptions":[{"id":"mode","currentValue":"auto"},{"id":"model","currentValue":"original"}]}}'
"#;

const DEFAULT_MODE: &str = r#"
read -r mode
printf '%s' "$mode" > mode.json
echo '{"jsonrpc":"2.0","id":4,"result":{"configOptions":[{"id":"mode","currentValue":"default"}]}}'
read -r prompt
printf '%s' "$prompt" > prompt.json
"#;

struct Fixture {
    dir: TempDir,
    driver: AgyWorkerDriver,
}

impl Fixture {
    fn new(script: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("agy");
        fs::write(
            &path,
            format!("#!/bin/sh\nset -eu\n[ \"$#\" = 2 ] && [ \"$1\" = acp ] && [ \"$2\" = --stdio ] || exit 2\n[ \"$CANT_WORKER\" = 1 ]\n[ \"$CANT_WORKER_SESSION_ID\" = worker-test ]\ntouch spawned\n{script}\n"),
        )
        .unwrap();
        Self {
            dir,
            driver: AgyWorkerDriver {
                executable: "/bin/sh".into(),
                default_model: None,
            },
        }
    }

    async fn run(
        &self,
        spec: WorkerSpec,
        progress: ProgressCallback,
        cancel: CancellationToken,
    ) -> Result<WorkerOutcome, String> {
        // Avoid exec'ing a freshly written script while parallel tests fork.
        let mut cmd = Command::new(&self.driver.executable);
        cmd.arg(self.dir.path().join("agy"))
            .env("CANT_REPL_LAUNCH", "fixture");
        self.driver.run_command(cmd, spec, progress, cancel).await
    }

    fn spec(&self) -> WorkerSpec {
        WorkerSpec {
            name: "fixture".into(),
            task: "ping".into(),
            input: Some(json!({"example": 42})),
            cwd: self.dir.path().canonicalize().unwrap(),
            model: None,
            timeout_secs: Some(3),
            output_schema: None,
            capabilities: None,
            session_id: Some("worker-test".into()),
            channels: vec![],
        }
    }

    fn read(&self, name: &str) -> Value {
        serde_json::from_slice(&fs::read(self.dir.path().join(name)).unwrap()).unwrap()
    }
}

#[tokio::test]
async fn streams_text_and_denies_server_requests() {
    let mut fixture = Fixture::new(&format!(
        r#"[ -z "${{CANT_REPL_LAUNCH+x}}" ]
{OPEN_SESSION}
read -r model
printf '%s' "$model" > model.json
echo '{{"jsonrpc":"2.0","id":3,"result":{{"configOptions":[{{"id":"model","currentValue":"fixture-model"}},{{"id":"mode","currentValue":"auto"}}]}}}}'
{DEFAULT_MODE}
echo '{{"jsonrpc":"2.0","id":"approval","method":"session/request_permission","params":{{"sessionId":"test","options":[{{"kind":"allow_once","optionId":"yes"}},{{"kind":"reject_once","optionId":"no"}}]}}}}'
read -r denied
printf '%s' "$denied" > denial.json
echo '{{"jsonrpc":"2.0","id":17,"method":"session/request_permission","params":{{"sessionId":"test","options":[{{"kind":"allow_once","optionId":"yes"}},{{"kind":"reject_always","optionId":"forever"}}]}}}}'
read -r cancelled
printf '%s' "$cancelled" > cancelled.json
echo '{{"jsonrpc":"2.0","id":18,"method":"fs/write_text_file","params":{{"path":"unexpected-file","content":"should not be written"}}}}'
read -r unsupported
printf '%s' "$unsupported" > unsupported.json
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"other","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"wrong session"}}}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"test","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"not final output"}}}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"test","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"["}}}}}}}}'
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"test","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"42]"}}}}}}}}'
echo '{{"jsonrpc":"2.0","id":5,"result":{{"stopReason":"end_turn","usage":{{"totalTokens":7}}}}}}'
"#
    ));
    fixture.driver.default_model = Some("fixture-model".into());
    let log = Arc::new(std::sync::Mutex::new(String::new()));
    let out = fixture
        .run(
            fixture.spec(),
            Arc::new({
                let log = log.clone();
                move |text| log.lock().unwrap().push_str(&text)
            }),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(out.text, "[42]");
    assert_eq!(out.data, Some(json!([42])));
    assert_eq!(out.usage, Some(json!({"totalTokens": 7})));
    assert_eq!(fixture.driver.id(), "agy");
    assert_eq!(
        fixture.read("initialize.json")["params"]["clientCapabilities"],
        json!({})
    );
    let new_session = fixture.read("new.json");
    assert_eq!(new_session["params"]["cwd"], json!(fixture.spec().cwd));
    assert_eq!(new_session["params"]["mcpServers"], json!([]));
    assert_eq!(
        fixture.read("model.json")["params"],
        json!({"sessionId":"test","configId":"model","value":"fixture-model"})
    );
    assert_eq!(
        fixture.read("mode.json")["params"],
        json!({"sessionId":"test","configId":"mode","value":"default"})
    );
    let prompt = fixture.read("prompt.json");
    let text = prompt["params"]["prompt"][0]["text"].as_str().unwrap();
    assert!(text.starts_with("ping\n\n## Structured Input"));
    assert_eq!(
        fixture.read("denial.json"),
        json!({"jsonrpc":"2.0","id":"approval","result":{"outcome":{"outcome":"selected","optionId":"no"}}})
    );
    assert_eq!(
        fixture.read("cancelled.json")["result"],
        json!({"outcome":{"outcome":"cancelled"}})
    );
    assert_eq!(fixture.read("unsupported.json")["error"]["code"], -32601);
    assert!(!fixture.dir.path().join("unexpected-file").exists());
    let log = log.lock().unwrap();
    assert_eq!(log.matches("tool permission denied").count(), 2);
    assert!(log.ends_with("[42]"));
}

#[test]
fn ambiguous_or_out_of_session_options_never_select_anything() {
    let params = json!({"sessionId":"test","options":[
        {"kind":"allow_once","optionId":"same"}, {"kind":"reject_once","optionId":"same"}
    ]});
    assert!(matches!(
        Denial::for_request(&params, Some("test")),
        Denial::Cancelled
    ));
    let params = json!({"sessionId":"test","options":[{"kind":"reject_once","optionId":"no"}]});
    assert!(matches!(
        Denial::for_request(&params, Some("other")),
        Denial::Cancelled
    ));
}

#[tokio::test]
async fn refuses_unsupported_contracts_before_launch() {
    let fixture = Fixture::new("");
    for capabilities in [Some(vec![]), Some(vec!["files/read".into()]), None] {
        let mut spec = fixture.spec();
        let field = if capabilities.is_some() {
            spec.capabilities = capabilities;
            "capabilities"
        } else {
            spec.output_schema = Some(json!({"type":"object"}));
            "outputSchema"
        };
        let err = fixture
            .run(spec, Arc::new(|_| {}), CancellationToken::new())
            .await
            .unwrap_err();
        assert!(err.contains(field), "{err}");
        assert!(!fixture.dir.path().join("spawned").exists());
    }
}

#[tokio::test]
async fn mode_must_be_confirmed_before_prompting() {
    let fixture = Fixture::new(&format!(
        r#"{OPEN_SESSION}
read -r mode
echo '{{"jsonrpc":"2.0","id":4,"result":{{"configOptions":[{{"id":"mode","currentValue":"auto"}}]}}}}'
if read -r unexpected; then touch prompted; fi
"#
    ));
    let err = fixture
        .run(fixture.spec(), Arc::new(|_| {}), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(err.contains("did not confirm mode=default"), "{err}");
    assert!(!fixture.dir.path().join("prompted").exists());
}

#[tokio::test]
async fn cancellation_notifies_the_session_denies_pending_requests_and_reaps() {
    let fixture = Fixture::new(&format!(
        r#"{OPEN_SESSION}{DEFAULT_MODE}
printf '%s' "$$" > pid
echo '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"test","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"ready"}}}}}}}}'
read -r stop
printf '%s' "$stop" > stop.json
echo '{{"jsonrpc":"2.0","id":"pending","method":"session/request_permission","params":{{"sessionId":"test","options":[{{"kind":"reject_once","optionId":"no"}}]}}}}'
read -r cancelled
printf '%s' "$cancelled" > pending.json
echo '{{"jsonrpc":"2.0","id":5,"result":{{"stopReason":"cancelled"}}}}'
exec sleep 60
"#
    ));
    let token = CancellationToken::new();
    let cancel = token.clone();
    let result = fixture
        .run(
            fixture.spec(),
            Arc::new(move |delta| {
                if delta == "ready" {
                    cancel.cancel();
                }
            }),
            token,
        )
        .await;
    assert_eq!(result.unwrap_err(), "agy ACP worker cancelled");
    assert_eq!(
        fixture.read("stop.json"),
        json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"test"}})
    );
    assert_eq!(
        fixture.read("pending.json")["result"],
        json!({"outcome":{"outcome":"cancelled"}})
    );
    let pid = fs::read_to_string(fixture.dir.path().join("pid"))
        .unwrap()
        .parse::<i32>()
        .unwrap();
    assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "worker was not reaped");
}

#[tokio::test]
async fn deadline_covers_initialization() {
    let fixture = Fixture::new("exec sleep 60");
    let mut spec = fixture.spec();
    spec.timeout_secs = Some(1);
    let err = timeout(
        Duration::from_secs(4),
        fixture.run(spec, Arc::new(|_| {}), CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(err, "agy ACP worker timed out");
}
