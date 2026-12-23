//! Same test executable, different host processes. The supervisor never opens the store.
use super::*;
use std::{
    env, io,
    os::unix::process::{CommandExt, ExitStatusExt},
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Orderly,
    InFlight,
    Volatile,
    Repaired,
    Rooms,
    Mounts,
    Views,
}

impl Case {
    fn socket(self) -> Option<rooms::Scenario> {
        match self {
            Self::Rooms => Some(rooms::Scenario::Rooms),
            Self::Mounts => Some(rooms::Scenario::Mounts),
            Self::Views => Some(rooms::Scenario::Views),
            _ => None,
        }
    }
}

#[test]
fn orderly() {
    pair(Case::Orderly);
}
#[test]
fn inflight() {
    pair(Case::InFlight);
}
#[test]
fn volatile() {
    pair(Case::Volatile);
}
#[test]
fn repaired() {
    pair(Case::Repaired);
}

#[test]
fn rooms() {
    pair(Case::Rooms);
}

#[test]
fn mounts() {
    pair(Case::Mounts);
}

#[test]
fn views() {
    pair(Case::Views);
}

const ROLE: &str = "JANET_RESTART_TEST_ROLE";

fn pair(case: Case) {
    let Ok(role) = env::var(ROLE) else {
        let root = tempfile::Builder::new()
            .permissions(fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        spawn(case, &root.path().canonicalize().unwrap(), "supervisor");
        root.close().unwrap();
        return;
    };
    assert!(env::args_os().any(|arg| arg == "--exact"));
    let root = env::current_dir().unwrap();
    assert_eq!(root, env::temp_dir());
    match role.as_str() {
        "supervisor" => {
            #[cfg(target_os = "linux")]
            {
                // Only this filtered, otherwise childless process adopts orphaned runners.
                // SAFETY: prctl takes a flag, no pointers. Never change the shared test harness.
                assert_eq!(
                    unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                    0
                );
            }
            spawn(case, &root, "seed");
            let mut expected = String::from("{\"once\":1}\n");
            assert_eq!(fs::read_to_string("effects").unwrap(), expected);
            spawn(case, &root, "recover");
            if case == Case::Orderly || case.socket().is_some() {
                expected.push_str("{\"fresh\":2}\n");
            }
            assert_eq!(fs::read_to_string("effects").unwrap(), expected);
        }
        "seed" | "recover" => {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    if let Some(scenario) = case.socket() {
                        return rooms::run(&root, role == "seed", scenario).await;
                    }
                    let mut d = Disk::open(&root);
                    capabilities::workspace::register(d.mgr.catalog());
                    d.on_call = record;
                    if role == "seed" {
                        seed(&mut d, case).await;
                    } else {
                        recover(&mut d, case).await;
                    }
                    d.close().await;
                });
        }
        _ => panic!("unknown test role"),
    }
    fs::write(role, b"done").unwrap();
}

fn spawn(case: Case, root: &Path, role: &str) {
    let supervisor = role == "supervisor";
    let mut command = Command::new(env::current_exe().unwrap());
    if supervisor {
        command.process_group(0);
    }
    command.env_clear();
    if case.socket().is_some() {
        command
            .env("USER", "demo")
            .env("CANT_CONFIG", root.join("cfg/config.json"))
            .env("CANT_DATA_DIR", root.join("state"))
            .env("CANT_POOL_DIR", root.join("pool"))
            .env("CANT_SOCKET", root.join("s"));
    }
    let mut child = command
        .args([
            "--exact",
            &format!("durable::restart::{case:?}").to_ascii_lowercase(),
            "--nocapture",
        ])
        .current_dir(root)
        .env("HOME", root)
        .env("TMPDIR", root)
        .env(ROLE, role)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    // The room case starts up to six workers sequentially per epoch.
    let budget = if case.socket().is_some() { 180 } else { 60 };
    let timed_out = !observe(&child, if supervisor { 2 * budget + 30 } else { budget });
    if supervisor {
        // process_group(0) made our direct child the private leader. WNOWAIT
        // pins its PID even if it died leaving a hung host or worker behind.
        let pid = child.id() as libc::pid_t;
        // SAFETY: never target the caller's group, a shared group, or a reaped PID.
        unsafe {
            assert!(pid > 1 && libc::getpgrp() != pid);
            let pgid = libc::getpgid(pid);
            #[cfg(target_os = "linux")]
            assert_eq!(pgid, pid);
            #[cfg(not(target_os = "linux"))]
            // On macOS (XNU), getpgid() uses proc_find(), which excludes un-reaped
            // zombies held by WNOWAIT and returns ESRCH; killpg() still targets the pgrp.
            if pgid != pid {
                let err = io::Error::last_os_error();
                assert!(
                    pgid < 0 && err.raw_os_error() == Some(libc::ESRCH),
                    "unexpected getpgid({pid}) = {pgid}: {err}"
                );
            }
            if libc::killpg(pid, libc::SIGKILL) != 0 {
                let err = io::Error::last_os_error();
                #[cfg(target_os = "linux")]
                assert_eq!(err.raw_os_error(), Some(libc::ESRCH));
                #[cfg(not(target_os = "linux"))]
                // On macOS (XNU), killpg1() can return EPERM when the process group
                // holds only an un-reaped WNOWAIT zombie (pgid < 0 above).
                if pgid < 0 {
                    assert!(
                        matches!(err.raw_os_error(), Some(libc::ESRCH) | Some(libc::EPERM)),
                        "unexpected killpg({pid}) after zombie getpgid: {err}"
                    );
                } else {
                    assert_eq!(err.raw_os_error(), Some(libc::ESRCH));
                }
            }
        }
    } else if timed_out {
        child.kill().unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "{role} failed to exit after kill"
        );
        std::thread::sleep(Duration::from_millis(10));
    };
    let crash = role == "seed" && matches!(case, Case::InFlight | Case::Volatile | Case::Repaired);
    #[cfg(target_os = "linux")]
    let adopted = if supervisor { 0 } else { reap_workers() };
    assert!(!timed_out, "{role} deadline");
    if crash {
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        #[cfg(target_os = "linux")]
        assert_eq!(adopted, 1, "expected exactly one worker at crash");
    } else {
        assert!(status.success(), "{role}: {status}");
        #[cfg(target_os = "linux")]
        assert_eq!(adopted, 0, "orderly shutdown left an orphaned worker");
    }
    // A libtest filter matching zero tests also exits successfully.
    assert_eq!(
        fs::read(root.join(role)).unwrap_or_else(|e| panic!("missing {role} receipt: {e}")),
        if crash { b"kill" } else { b"done" }
    );
}

// Observe only our direct child. No wait/try_wait before the group is cleaned up.
fn observe(child: &std::process::Child, seconds: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let flags = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;
    loop {
        // SAFETY: valid zeroed siginfo_t, with si_pid left zero for a live child.
        let mut info = unsafe { std::mem::zeroed::<libc::siginfo_t>() };
        if unsafe { libc::waitid(libc::P_PID, child.id(), &mut info, flags) } == 0 {
            if unsafe { info.si_pid() } != 0 {
                return true;
            }
        } else {
            let err = io::Error::last_os_error();
            assert_eq!(err.kind(), io::ErrorKind::Interrupted, "waitid: {err}");
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(target_os = "linux")]
fn reap_workers() -> usize {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut adopted = 0;
    loop {
        // A failure here exits the supervisor; its parent kills the private group.
        assert!(Instant::now() < deadline, "runner did not exit on host EOF");
        // SAFETY: the host was already waited; any remaining child is its worker.
        let pid = unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) };
        if pid < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            assert_eq!(err.raw_os_error(), Some(libc::ECHILD));
            return adopted;
        }
        if pid > 0 {
            adopted += 1;
        } else {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn crash() -> ! {
    fs::write("seed", b"kill").unwrap();
    // SAFETY: signal only this host, before running any destructors.
    unsafe {
        libc::raise(libc::SIGKILL);
    }
    unreachable!()
}

pub(super) fn record(args: &Value) {
    let mut journal = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open("effects")
        .unwrap();
    writeln!(journal, "{args}").unwrap();
    journal.sync_all().unwrap();
}

async fn seed(d: &mut Disk, case: Case) {
    let setup = d
        .run(ReplRequest::Eval {
            code: r#"
        (defn pair [x] (var n x) [(fn [] (set n (+ n 1))) (fn [] n)])
        (def [bump peek-n] (pair 0))
        (def twice :macro "Double." (fn [x] ~(+ ,x ,x)))
        (def old tools/demo/read)
        (def captured ((fn [f] (fn [] (f {}))) old))
        (def pin workspace/pin) (pin "demo" 9)
        (defn current [] (get inputs "key"))
        [(bump) (current) (length (workspace/pins))]"#
                .into(),
            inputs: [("key".into(), "value".into())].into(),
            tool_summary: None,
        })
        .await;
    assert_eq!(envelope(&setup)["preview"], r#"(1 "value" 1)"#);
    assert!(!setup.text.contains("Warning:"));
    fs::write("old-id", setup.workspace_id).unwrap();
    let effect = r#"(old {"once" 1})"#;
    if case == Case::InFlight {
        // Never resolve the accepted call or let a later failure mimic this crash.
        d.on_call = |args| {
            record(args);
            crash()
        };
        d.run(eval(effect)).await;
        panic!("invocation returned before crash");
    }
    if case == Case::Orderly {
        let reply = d.run(eval(&format!("{effect} (bump)"))).await;
        assert_eq!(envelope(&reply)["preview"], "2");
        assert!(!reply.text.contains("Warning:"));
        return;
    }
    let reply = d
        .run(eval(&format!(
            "{effect} (var data (peg/compile '(* \"a\" \"b\"))) 7"
        )))
        .await;
    assert_eq!(envelope(&reply)["preview"], "7");
    let (header, _) = reply.text.split_once("⇒ 7").unwrap();
    assert!(header.contains("Warning: this workspace is live only"));
    if case == Case::Repaired {
        let repaired = d.run(eval("(def size 100000) (set data nil) size")).await;
        assert_eq!(envelope(&repaired)["preview"], "100000");
        assert!(!repaired.text.contains("Warning:"));
    }
    crash();
}

async fn recover(d: &mut Disk, case: Case) {
    let old = fs::read_to_string("old-id").unwrap();
    match case {
        Case::Orderly => {
            assert!(
                d.run(ReplRequest::History {
                    id: Some(1),
                    offset: None,
                    limit: None
                })
                .await
                .is_error
            );
            let check = d
                .run(eval(
                    "[(bump) (twice (peek-n)) (length (results/list))
                     (current) (length (workspace/pins))]",
                ))
                .await;
            assert_eq!(envelope(&check)["preview"], "(3 6 0 nil 0)");
            assert!(check.text.contains("Restored Janet definitions"));
            assert_ne!(check.workspace_id, old);
            assert_eq!(check.submission_id, Some(3));
            for call in ["(old {})", "(captured)", r#"(pin "stale" 1)"#] {
                let expired = d.run(eval(call)).await;
                assert!(
                    expired.is_error && expired.text.contains("retired binding"),
                    "{}",
                    expired.text
                );
            }
            assert!(d.calls.is_empty());
            let fresh = d
                .run(eval(
                    r#"(tools/demo/read {"fresh" 2}) (length (workspace/pins))"#,
                ))
                .await;
            assert_eq!(envelope(&fresh)["preview"], "0");
            assert_eq!(d.calls, [json!({"fresh":2})]);
        }
        Case::Repaired => {
            let check = d.run(eval("[size data (bump)]")).await;
            assert_eq!(envelope(&check)["preview"], "(100000 nil 2)");
            assert!(check.text.contains("Restored Janet definitions"));
            assert_eq!(check.submission_id, Some(4));
            assert_ne!(check.workspace_id, old);
        }
        Case::Rooms | Case::Mounts | Case::Views => unreachable!("separate socket fixture"),
        Case::InFlight | Case::Volatile => {
            for code in ["(tools/demo/read {})", "42"] {
                let lost = d.run(eval(code)).await;
                assert_eq!(lost.status, "lost", "{}", lost.text);
                assert!(lost.text.contains("Reset explicitly"));
            }
            assert!(d.calls.is_empty());
            let reset = d.run(ReplRequest::Reset).await;
            assert!(!reset.is_error);
            let next = d.run(eval("42")).await;
            assert_eq!(envelope(&next)["preview"], "42");
            assert_eq!((next.generation, next.submission_id), (1, Some(1)));
            assert_ne!(next.workspace_id, reset.workspace_id);
            assert_eq!(d.run(eval("(bump)")).await.status, "error");
        }
    }
}
