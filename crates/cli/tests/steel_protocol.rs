use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::Shutdown;
use std::os::{fd::OwnedFd, unix::net::UnixStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Runner {
    child: Child,
    wire: BufReader<UnixStream>,
}

impl Runner {
    fn start() -> Self {
        let (host, guest) = UnixStream::pair().unwrap();
        host.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_cant-steel-runner"))
            .stdin(Stdio::from(OwnedFd::from(guest.try_clone().unwrap())))
            .stdout(Stdio::from(OwnedFd::from(guest)))
            .spawn()
            .unwrap();
        let mut runner = Self {
            child,
            wire: BufReader::new(host),
        };
        assert_eq!(
            runner.receive(),
            json!({
                "type": "ready", "protocolVersion": 1,
                "runner": {"id": "steel-repl", "programFormat": "scheme", "submissionIds": true, "additiveBindings": true, "mountedPreludes": true}
            })
        );
        runner
    }

    fn send(&mut self, frame: Value) {
        writeln!(self.wire.get_mut(), "{frame}").unwrap();
    }

    fn eval(&mut self, id: &str, source: &str) {
        self.send(json!({
            "type": "execute", "runId": id,
            "program": {"format": "scheme", "source": source, "repl": {"op": "eval"}},
            "inputs": {}, "bindings": {"apiPaths": [["probe", "call"]]}
        }));
    }

    fn receive(&mut self) -> Value {
        let mut line = String::new();
        assert_ne!(self.wire.read_line(&mut line).unwrap(), 0);
        serde_json::from_str(&line).unwrap()
    }

    fn finish(mut self, success: bool) {
        let mut line = String::new();
        assert_eq!(self.wire.read_line(&mut line).unwrap(), 0, "{line}");
        assert_eq!(self.child.wait().unwrap().success(), success);
    }
}

impl Drop for Runner {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn room_compute_wire_has_no_host_or_console_protocol_and_bounds_json_results() {
    let run = |request: Value| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_cant-steel-runner"))
            .arg("--room-compute")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        serde_json::to_writer(child.stdin.take().unwrap(), &request).unwrap();
        child.wait_with_output().unwrap()
    };
    // Even valid Steel must not execute if the host selected a different runner.
    let foreign = run(json!({"language":"monty", "source":"(lambda (s) 42)", "state":{}}));
    assert!(!foreign.status.success() && foreign.stdout.is_empty());
    let compute = |source: &str| run(json!({"source":source,"state":{}}));
    let ok = compute(r#"(lambda (state) (display "not wire data") (obj (value json-null)))"#);
    assert!(ok.status.success());
    assert_eq!(ok.stdout, br#"{"value":null}"#);
    let cards = compute(
        "(lambda (s) (let ((n 2)) (map (lambda (x) (+ n x)) (filter (lambda (x) (> x 1)) (list 1 2 3)))))",
    );
    assert!(cards.status.success());
    assert_eq!(cards.stdout, b"[4,5]");
    for source in [
        "(lambda (s) (procedure? tool-call))",
        "(lambda (s) (procedure? tool-raw))",
        "(lambda (s) (procedure? tools.files.read))",
        "(lambda (s) (procedure? system/exec))",
        "(lambda (s) (lambda () 1))",
        "(lambda (s) (make-string 524287 #\\x))",
        "(lambda (s extra) s)",
        "42 (lambda (s) s)",
    ] {
        let result = compute(source);
        assert!(
            !result.status.success() && result.stdout.is_empty(),
            "{source}"
        );
    }
}

#[test]
fn no_flags_runs_a_persistent_workspace() {
    let mut runner = Runner::start();
    runner.eval("1", "(define repl_counter 41) (error \"partial\")");
    let reply = runner.receive();
    assert_eq!(reply["type"], "complete");
    assert_eq!(reply["ok"], false);
    runner.eval("2", "(+ repl_counter 1)");
    let second = runner.receive();
    assert_eq!(second["type"], "complete");
    assert_eq!(second["runId"], "2");
    assert_eq!(second["ok"], true);
    assert_eq!(
        second["value"],
        json!({"kind": "scheme", "preview": "42", "type": "number", "truncated": false})
    );
    assert_eq!(second["usage"]["evaluations"], 2);
    assert_eq!(second["usage"]["maxEvaluations"], 10_000);
    assert_eq!(second["usage"]["maxSources"], 1_u64 << 30);
    assert!(second["usage"]["sourceBytes"].as_u64().unwrap_or(0) > 0);
    runner.send(json!({"type": "shutdown"}));
    runner.finish(true);
}

#[test]
fn protocol_faults_are_uncatchable() {
    let malformed = "Unexpected or malformed host response";
    let first_result =
        r#"{"type":"tool_result","runId":"r","callId":"call_1","ok":true,"value":0}"#;
    for (replies, expected) in [
        (&["not-json"][..], malformed),
        (&[][..], malformed),
        (
            &[r#"{"type":"cancel","runId":"r"}"#][..],
            "Invocation aborted",
        ),
        (
            &[r#"{"type":"tool_result","runId":"stale","callId":"call_1","ok":true,"value":0}"#][..],
            malformed,
        ),
        (
            &[r#"{"type":"tool_result","runId":"r","callId":"unknown","ok":true,"value":0}"#][..],
            malformed,
        ),
        (
            &[r#"{"type":"tool_result","runId":"r","callId":"call_1","ok":true}"#][..],
            malformed,
        ),
        (
            &[r#"{"type":"tool_result","runId":"r","callId":"call_1","ok":false}"#][..],
            "Invalid host error response",
        ),
        (&[first_result, first_result][..], malformed),
    ] {
        let mut runner = Runner::start();
        runner.eval(
            "r",
            r#"
            (with-handler (lambda (e) (let loop () (loop)))
              (parallel-calls (tools.probe.call (obj)) (tools.probe.call (obj))))
        "#,
        );
        for call_id in ["call_1", "call_2"] {
            let call = runner.receive();
            assert_eq!(call["type"], "tool_call");
            assert_eq!(call["callId"], call_id);
        }
        if replies.is_empty() {
            runner.wire.get_ref().shutdown(Shutdown::Write).unwrap();
        }
        for reply in replies {
            writeln!(runner.wire.get_mut(), "{reply}").unwrap();
        }
        let fatal = runner.receive();
        assert_eq!(fatal["type"], "fatal", "{replies:?}");
        assert_eq!(fatal["error"]["message"], expected, "{replies:?}");
        runner.finish(false);
    }
}
