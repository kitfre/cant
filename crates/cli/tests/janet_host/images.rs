//! Isolated direct parent. Only a matching child can produce an Image. Never
//! send native data through the scripted stdio tracer, a path or a diagnostic.
use super::{answer, execute, numbered, workflow, WORKER};
use cant_host::sessions::{encode_janet_mounts, validate_mounts};
use cant_lang_janet::JANET;
use cant_protocol::runner::{checkpoint::*, MountedPrelude, DEFAULT_MAX_PROTOCOL_BYTES};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    net::Shutdown,
    os::{
        fd::{AsRawFd, OwnedFd},
        unix::{fs::OpenOptionsExt, net::UnixStream, process::CommandExt},
    },
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

#[path = "images/mounts.rs"]
mod mounts;

const STARTUP: Duration = Duration::from_secs(30);
const EXCHANGE: Duration = Duration::from_secs(5);

struct Worker {
    child: Child,
    _dir: tempfile::TempDir,
    stdio: UnixStream,
    side: Option<UnixStream>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Clone, Copy)]
enum Port {
    Direct,
    Ordinary,
    Alias,
    Missing,
    Pipe,
    WrongPeer,
}

fn mount_id(bytes: &[u8]) -> MountId {
    MountId(
        Sha256::new()
            .chain_update(b"cant/janet/mounts/v1\0")
            .chain_update(bytes)
            .finalize()
            .into(),
    )
}

fn digest(mut exe: File) -> [u8; 32] {
    let mut hash = Sha256::new();
    io::copy(&mut exe, &mut hash).unwrap();
    hash.finalize().into()
}

// read_exact retries EINTR (e.g. another isolated child exiting) while
// preserving Transfer's absolute deadline. No byte is allowed before EOF.
fn expect_eof(mut input: impl Read) {
    assert_eq!(
        input.read_exact(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

fn frame(reader: &mut impl BufRead) -> Value {
    let mut line = Vec::new();
    reader
        .take(DEFAULT_MAX_PROTOCOL_BYTES as u64 + 1)
        .read_until(b'\n', &mut line)
        .unwrap();
    assert!(line.len() <= DEFAULT_MAX_PROTOCOL_BYTES && line.last() == Some(&b'\n'));
    serde_json::from_slice(&line).unwrap_or_else(|_| panic!("invalid runner frame"))
}

impl Worker {
    fn spawn(port: Port) -> (Self, File) {
        let exe = File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(WORKER)
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (stdio, io_child) = UnixStream::pair().unwrap();
        let (side, passed) = UnixStream::pair().unwrap();
        let fd = passed.as_raw_fd();
        assert!(fd >= 3);
        #[cfg(target_os = "linux")]
        let mut cmd = Command::new(format!("/proc/self/fd/{}", exe.as_raw_fd()));
        #[cfg(not(target_os = "linux"))]
        let mut cmd = Command::new(WORKER);
        if !matches!(port, Port::Ordinary) {
            cmd.arg(format!("{FD_ARG}{fd}"));
        }
        cmd.current_dir(dir.path())
            .env_clear()
            .stdin(OwnedFd::from(io_child.try_clone().unwrap()))
            .stdout(OwnedFd::from(io_child))
            .stderr(Stdio::null());
        // SAFETY: only async-signal-safe descriptor operations between fork and exec.
        // No parent descriptor is ever made globally inheritable.
        unsafe {
            cmd.pre_exec(move || {
                let mut pair = [-1; 2];
                let status = match port {
                    Port::Direct => libc::fcntl(fd, libc::F_SETFD, 0),
                    Port::Alias => libc::dup2(0, fd),
                    Port::Ordinary | Port::Missing => 0, // pair is CLOEXEC
                    Port::Pipe | Port::WrongPeer => {
                        let result = if matches!(port, Port::Pipe) {
                            libc::pipe(pair.as_mut_ptr())
                        } else {
                            libc::socketpair(libc::AF_UNIX, libc::SOCK_STREAM, 0, pair.as_mut_ptr())
                        };
                        if result < 0 {
                            return Err(io::Error::last_os_error());
                        }
                        for p in pair {
                            if libc::fcntl(p, libc::F_SETFD, libc::FD_CLOEXEC) < 0 {
                                return Err(io::Error::last_os_error());
                            }
                        }
                        libc::dup2(pair[0], fd)
                    }
                };
                if status < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
        let child = cmd.spawn().unwrap();
        (
            Self {
                child,
                _dir: dir,
                stdio,
                side: Some(side),
            },
            exe,
        )
    }

    fn offered(deadline: Instant) -> (Self, Offer) {
        let (worker, pinned) = Self::spawn(Port::Direct);
        let ready = frame(&mut BufReader::new(Transfer::new(&worker.stdio, deadline)));
        assert!(
            ready
                == json!({"type":"ready","protocolVersion":1,"runner":{"id":"janet","programFormat":"janet","submissionIds":true,"additiveBindings":true,"mountedPreludes":true,"projectModules":true}})
        );
        let expected = digest(pinned.try_clone().unwrap());
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let running = File::open(format!("/proc/{}/exe", worker.child.id())).unwrap();
            let identity = |f: &File| {
                let m = f.metadata().unwrap();
                (m.dev(), m.ino())
            };
            assert!(identity(&pinned) == identity(&running));
            assert!(digest(running) == expected);
        }
        let _ = pinned;
        let offer: Offer = Transfer::new(worker.side(), deadline).receive().unwrap();
        assert!(offer.version == VERSION && offer.executable == expected);
        (worker, offer)
    }

    fn side(&self) -> &UnixStream {
        self.side.as_ref().expect("side channel closed")
    }
}

// A restore takes no caller-supplied manifest. Only the exact ordered set
// acknowledged by the worker that emitted the body travels with that body.
enum Boot {
    Fresh(Vec<MountedPrelude>),
    Restore(Image),
}

struct Image {
    rows: Vec<MountedPrelude>,
    offer: Offer,
    frontier: Frontier,
    body: Vec<u8>,
}
struct Parent {
    rows: Vec<MountedPrelude>,
    worker: Worker,
    offer: Offer,
    launch: u64,
    run: u64,
    frontier: Frontier,
    image: Option<Image>,
}

impl Parent {
    fn open(boot: Boot) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let launch = NEXT.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + STARTUP;
        let (worker, offer) = Worker::offered(deadline);
        let mut wire = Transfer::new(worker.side(), deadline);
        let (start, frontier, body, rows) = match boot {
            Boot::Fresh(rows) => (Start::Fresh, Frontier::default(), Vec::new(), rows),
            Boot::Restore(image) => {
                assert!(offer == image.offer && (1..=MAX_BODY).contains(&image.body.len()));
                (
                    Start::Restore {
                        frontier: image.frontier,
                        length: image.body.len() as u32,
                    },
                    image.frontier,
                    image.body,
                    image.rows,
                )
            }
        };
        validate_mounts(JANET, &rows).unwrap();
        let (mounts, bytes) = encode_janet_mounts(&rows).unwrap();
        assert_eq!(bytes, serde_json::to_vec(&rows).unwrap());
        assert!(mounts == mount_id(&bytes));
        wire.send(&Admission {
            launch,
            offer,
            start,
            mounts,
            mounts_len: bytes.len() as u32,
            max_body: None,
        })
        .unwrap();
        wire.write_all(&bytes).unwrap();
        wire.write_all(&body).unwrap();
        worker.side().shutdown(Shutdown::Write).unwrap();
        let ack: Accepted = wire.receive().unwrap();
        assert!(ack.launch == launch && ack.frontier == frontier && ack.mounts == mounts);
        Self {
            rows,
            worker,
            offer,
            launch,
            run: 0,
            frontier,
            image: None,
        }
    }

    fn restart(self) -> Self {
        let image = self.image.expect("last save unavailable");
        drop(self.worker);
        Self::open(Boot::Restore(image))
    }

    fn rejected_call(self, run: &str, submission: u64, rows: &[MountedPrelude]) {
        let mut request = numbered(workflow(r#"(room/get "room/stale")"#), submission);
        request["runId"] = run.into();
        request["preludes"] = json!(rows);
        let deadline = Instant::now() + EXCHANGE;
        let mut wire = BufReader::new(Transfer::new(&self.worker.stdio, deadline));
        writeln!(wire.get_mut(), "{request}").unwrap();
        assert_eq!(frame(&mut wire)["type"], "fatal"); // no ToolCall
        expect_eof(wire);
        expect_eof(Transfer::new(self.worker.side(), deadline)); // no Report
    }

    fn execute(&mut self, mut request: Value, effect: Option<&str>) -> Value {
        let is_eval = request["program"]["repl"]["op"] == "eval";
        if is_eval {
            self.image = None; // no fallback if this attempt fails
        }
        self.run += 1;
        let run_id = format!("r{}", self.run);
        request["runId"] = run_id.clone().into();
        request["preludes"] = json!(self.rows);
        let deadline = Instant::now() + EXCHANGE;
        let mut io = BufReader::new(Transfer::new(&self.worker.stdio, deadline));
        writeln!(io.get_mut(), "{request}").unwrap();
        if let Some(key) = effect {
            let call = frame(&mut io);
            assert!(
                call == json!({"type":"tool_call","runId":run_id,"callId":"1","request":{"kind":"path","path":["room","get"],"args":{"key":key}}})
            );
            let mut reply = answer(json!("accepted"));
            reply["runId"] = run_id.clone().into();
            writeln!(io.get_mut(), "{reply}").unwrap();
        }
        let done = frame(&mut io);
        assert!(done["type"] == "complete" && done["runId"] == run_id && done["ok"].is_boolean());
        assert!(io.buffer().is_empty());
        if !is_eval {
            return done;
        }
        let mut wire = Transfer::new(self.worker.side(), deadline);
        let report: Report = wire.receive().unwrap();
        let submission = request["program"]["repl"]["submissionId"]
            .as_u64()
            .unwrap_or(self.frontier.submission);
        assert!(
            report.launch == self.launch
                && report.run_id == run_id
                && report.frontier.attempt == self.frontier.attempt + 1
                && report.frontier.submission == submission
                && report.frontier.serial >= self.frontier.serial
                && report.frontier.serial <= i32::MAX as u32
        );
        self.frontier = report.frontier;
        match report.outcome {
            Outcome::Image { length } => {
                assert!((1..=MAX_BODY).contains(&(length as usize)));
                let mut body = vec![0; length as usize];
                wire.read_exact(&mut body).unwrap();
                self.image = Some(Image {
                    rows: self.rows.clone(),
                    offer: self.offer,
                    frontier: self.frontier,
                    body,
                });
            }
            Outcome::Unavailable(
                Issue::LimitBytes { .. }
                | Issue::LimitNodes { .. }
                | Issue::LimitSlots { .. }
                | Issue::LimitDepth { .. }
                | Issue::LimitDefsOrEnvs { .. },
            ) => (),
            Outcome::Unavailable(Issue::Unsupported { binding, detail }) => {
                panic!("unexpected unsupported state: binding={binding:?} detail={detail}")
            }
        }
        done
    }
}

#[test]
fn closures_and_retired_calls_across_three_workers() {
    let mut first = Parent::open(Boot::Fresh(vec![]));
    let mut setup = numbered(
        workflow(
            r#"
        (defn pair [x] (var n x) [(fn [] (set n (+ n 1))) (fn [] n)])
        (def [bump peek-n] (pair 0))
        (def twice :macro "Double a form." (fn [x] ~(+ ,x ,x)))
        (def cycle @{}) (def alias cycle) (put cycle :self alias)
        (def saved (get inputs "key")) (defn current [] (get inputs "key"))
        (def recall results/list) (def old room/get)
        (defn indirect [] (room/get "room/stale"))
        (def receipt (room/get "room/first")) (bump)"#,
        ),
        1,
    );
    setup["inputs"] = json!({"key":"saved","unused":"implicit-only-sentinel"});
    assert_eq!(
        first.execute(setup, Some("room/first"))["value"]["preview"],
        "1"
    );
    let failure = numbered(
        workflow(r#"(def kept (results/last)) (put alias :k 9) (bump) (error "stop")"#),
        2,
    );
    assert_eq!(first.execute(failure, None)["error"]["message"], "stop");
    let mut empty = execute("", false);
    empty["program"]["repl"] = json!({"op":"inspect"});
    assert_eq!(first.execute(empty.clone(), None)["ok"], true);
    let ceiling = first.frontier.serial;
    assert!(ceiling > 0 && first.frontier.attempt == 2 && first.frontier.submission == 2);
    let sentinel = b"implicit-only-sentinel";
    assert!(!first
        .image
        .as_ref()
        .unwrap()
        .body
        .windows(sentinel.len())
        .any(|s| s == sentinel));

    let mut second = first.restart();
    let mut check = numbered(
        execute(
            r#"[(length (recall)) (twice (peek-n)) (get-in cycle [:self :k]) kept receipt saved (current)]"#,
            false,
        ),
        3,
    );
    check["inputs"] = json!({"key":"fresh"});
    assert_eq!(
        second.execute(check, None)["value"]["preview"],
        r#"(0 4 9 1 "accepted" "saved" "fresh")"#
    );
    assert_eq!(second.frontier.serial, ceiling);
    let stale = |p: &mut Parent, id, code: &str| {
        let error = p.execute(numbered(workflow(code), id), None);
        assert_eq!(error["error"]["name"], "CapabilityNotFoundError");
    };
    stale(&mut second, 4, "(indirect)");
    let now = numbered(
        workflow(r#"(def recent room/get) (room/get "room/current")"#),
        5,
    );
    assert_eq!(second.execute(now, Some("room/current"))["ok"], true);
    assert_eq!(second.execute(empty, None)["ok"], true);
    assert_eq!(second.frontier.serial, ceiling * 2);

    let mut third = second.restart();
    stale(&mut third, 6, r#"(old "room/stale")"#);
    stale(&mut third, 7, r#"(recent "room/stale")"#);
    stale(&mut third, 8, "(indirect)");
    assert_eq!(third.frontier.serial, ceiling * 3);
    assert_eq!(
        third.execute(numbered(workflow("(bump)"), 9), None)["value"]["preview"],
        "3"
    );
    // Repeated launch-local run ID must fail before a call.
    third.rejected_call("r4", 10, &[]);
}

#[test]
fn refusal_keeps_the_completion_and_the_live_worker() {
    let mut parent = Parent::open(Boot::Fresh(vec![]));
    let large = numbered(
        workflow(r#"(room/get "room/once") (var data (string/repeat "x" 68000000)) 7"#),
        1,
    );
    let done = parent.execute(large, Some("room/once"));
    assert_eq!(done["value"]["preview"], "7");
    assert!(parent.image.is_none());
    let next = numbered(
        execute("(def size (length data)) (set data nil) size", false),
        2,
    );
    assert_eq!(parent.execute(next, None)["value"]["preview"], "68000000");
    // With no new evaluations, a repeated saved ID must already be refused.
    parent.restart().rejected_call("r1", 2, &[]);
}

#[test]
fn lost_save_does_not_replay_an_accepted_call() {
    let mut parent = Parent::open(Boot::Fresh(vec![]));
    let mut run = numbered(workflow(r#"(room/get "room/once") 7"#), 1);
    run["runId"] = "r1".into();
    let mut io = BufReader::new(Transfer::new(
        &parent.worker.stdio,
        Instant::now() + EXCHANGE,
    ));
    writeln!(io.get_mut(), "{run}").unwrap();
    let call = frame(&mut io);
    assert!(call["type"] == "tool_call" && call["callId"] == "1" && call["runId"] == "r1");
    // Close the parent side descriptor so the worker's save fails on every
    // Unix platform (on macOS/BSD, SHUT_RD is local-only and does not
    // disconnect the peer socket).
    drop(parent.worker.side.take());
    let mut reply = answer(json!("accepted"));
    reply["runId"] = "r1".into();
    writeln!(io.get_mut(), "{reply}").unwrap();
    let done = frame(&mut io);
    assert!(done["type"] == "complete" && done["value"]["preview"] == "7");
    assert_eq!(frame(&mut io)["type"], "fatal");
    expect_eof(io);
}

#[test]
fn ordinary_stdio_never_admits_images() {
    let (worker, _) = Worker::spawn(Port::Ordinary);
    let deadline = Instant::now() + EXCHANGE;
    let mut io = BufReader::new(Transfer::new(&worker.stdio, deadline));
    assert_eq!(frame(&mut io)["type"], "ready");
    let fake = json!({"type":"janet_restore", "launch":1, "start":{"Restore":{"length":10}}});
    let mut run = execute(r#"(print (get inputs "data")) 7"#, false);
    run["inputs"] = json!({"data":fake.to_string()});
    writeln!(io.get_mut(), "{run}").unwrap();
    assert_eq!(frame(&mut io)["type"], "console");
    assert_eq!(frame(&mut io)["value"]["preview"], "7");
    let tool = workflow(r#"(def data (room/get "room/demo")) 8"#);
    writeln!(io.get_mut(), "{tool}").unwrap();
    assert_eq!(frame(&mut io)["type"], "tool_call");
    writeln!(io.get_mut(), "{}", answer(fake.clone())).unwrap();
    assert_eq!(frame(&mut io)["value"]["preview"], "8");
    writeln!(io.get_mut(), "{fake}").unwrap();
    assert_eq!(frame(&mut io)["type"], "fatal");
    expect_eof(Transfer::new(worker.side(), deadline));
}

#[test]
fn selector_does_not_authorize_an_arbitrary_descriptor() {
    for port in [Port::Missing, Port::Pipe, Port::WrongPeer, Port::Alias] {
        let (worker, _) = Worker::spawn(port);
        expect_eof(Transfer::new(&worker.stdio, Instant::now() + EXCHANGE)); // before Ready
    }
}

#[test]
fn admission_rejects_wrong_identity() {
    for executable in [false, true] {
        let deadline = Instant::now() + STARTUP;
        let (w, mut offer) = Worker::offered(deadline);
        if executable {
            offer.executable[0] ^= 1;
        } else {
            offer.stamp[0] ^= 1;
        }
        Transfer::new(w.side(), deadline)
            .send(&Admission {
                launch: 1,
                offer,
                start: Start::Fresh,
                mounts: mount_id(b"[]"),
                mounts_len: 2,
                max_body: None,
            })
            .unwrap();
        // Invalid identity must fail on the header alone, before reading mounts.
        let failed = frame(&mut BufReader::new(Transfer::new(&w.stdio, deadline)));
        assert!(
            failed["type"] == "fatal"
                && failed["error"]["message"] == "Janet image admission failed"
        );
    }
}
