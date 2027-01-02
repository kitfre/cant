//! Full 2-daemon live PQ-TLS 1.3 (`X25519MLKEM768`) + hybrid `Ed25519 + ML-DSA-65` E2E tests
//! exercising the REAL Hub (`NodeHub` + `spawn_node_server` + `PoolRuntime` + `SessionManager`)
//! against the REAL outbound `cant node` worker runtime (`join_hub` + `link_worker_repo` +
//! `run_worker` + `rotate_node_key`) with ZERO shared Git remote!

use crate::adapter::AdapterHub;
use crate::capabilities::register_builtin_capabilities;
use crate::capability::CapabilityCatalog;
use crate::comms::{OpenChannelOpts, SessionAdmission};
use crate::config::{CantConfig, PersistenceConfig, PoolConfig, RepoPoolConfig, SccacheMode};
use crate::jobs::driver::WorkerDriverRegistry;
use crate::jobs::JobManager;
use crate::language::StubLang;
use crate::node::crypto::HybridKeypair;
use crate::node::hub::{resolve_hub_ref_rev, NodeHub, NodeHubTimings};
use crate::node::server::spawn_node_server;
use crate::node::tls::load_or_generate_hub_cert;
use crate::node::worker::{join_hub, rotate_node_key, run_worker, WorkerRunOptions};
use crate::node::worker_config::{link_worker_repo, load_node_config};
use crate::pool::resolve_repo_git_dir;
use crate::repl::ReplManager;
use crate::sessions::driver::InteractiveLaunchConfig;
use crate::sessions::pi_rpc::PiLaunchConfig;
use crate::sessions::StartSessionOpts;
use crate::store::StateStore;
use cant_protocol::daemon::{AgentRole, NodeHealth, RepoKey, SessionStatus};
use cant_protocol::pool::{DirtyReason, PoolReply, Revision, SlotState, Vcs, WorkspaceOptions};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

struct LiveHub {
    _tmp: Option<tempfile::TempDir>,
    data_dir: PathBuf,
    addr: std::net::SocketAddr,
    mgr: Arc<ReplManager>,
    hub: Arc<NodeHub>,
    shutdown: CancellationToken,
    srv_task: Option<tokio::task::JoinHandle<()>>,
}

impl LiveHub {
    async fn start(hub_repo: &Path, repo_key: RepoKey) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("hub-data");
        let pool_dir = tmp.path().join("hub-pool");
        let mut h = Self::start_in_dir(
            hub_repo,
            repo_key,
            data_dir,
            pool_dir,
            "127.0.0.1:0".parse().unwrap(),
            false,
        )
        .await;
        h._tmp = Some(tmp);
        h
    }

    async fn start_in_dir(
        hub_repo: &Path,
        repo_key: RepoKey,
        data_dir: PathBuf,
        pool_dir: PathBuf,
        bind_addr: std::net::SocketAddr,
        run_boot_grace: bool,
    ) -> Self {
        fs::create_dir_all(&data_dir).unwrap();
        fs::create_dir_all(&pool_dir).unwrap();

        let mut repos = BTreeMap::new();
        repos.insert(
            hub_repo.canonicalize().unwrap(),
            RepoPoolConfig {
                key: Some(repo_key),
                slots: Some(1),
                base_ref: Some("trunk".into()),
                sccache: Some(SccacheMode::Off),
                ..Default::default()
            },
        );
        let cfg = CantConfig {
            persistence: PersistenceConfig {
                enabled: true,
                data_dir: Some(data_dir.clone()),
                ..Default::default()
            },
            pool_dir: Some(pool_dir),
            pool: PoolConfig {
                slots: 1,
                sccache: SccacheMode::Off,
                repos,
            },
            ..Default::default()
        };

        let (store, _) = StateStore::open(&cfg.persistence).unwrap();
        let store = Arc::new(store);
        let catalog = Arc::new(CapabilityCatalog::new());
        register_builtin_capabilities(&catalog);
        let jobs = Arc::new(JobManager::new(Arc::new(WorkerDriverRegistry::new())));
        let mgr = Arc::new(
            ReplManager::with_launch(
                Arc::new(StubLang),
                Arc::clone(&catalog),
                Arc::new(AdapterHub::new()),
                jobs,
                Arc::clone(&store),
                InteractiveLaunchConfig::default(),
            )
            .with_pool_config(cfg.clone()),
        );
        mgr.sessions().pool().boot(&mgr, &cfg).await.unwrap();

        let hub_kp =
            Arc::new(HybridKeypair::load_or_generate(&data_dir.join("node-identity.key")).unwrap());
        let tls_mat = load_or_generate_hub_cert(
            &data_dir.join("node-tls"),
            &["localhost".into(), "127.0.0.1".into()],
        )
        .unwrap();
        let hub = NodeHub::new(
            hub_kp,
            tls_mat.fingerprint_sha256,
            Arc::clone(&store),
            Arc::clone(mgr.sessions()),
            catalog,
            Vec::new(),
            NodeHubTimings {
                handshake_timeout: Duration::from_secs(10),
                ping_interval: Duration::from_secs(60),
                degraded_after: Duration::from_secs(120),
                offline_after: Duration::from_secs(180),
                boot_grace: Duration::from_secs(30),
                rpc_timeout: Duration::from_secs(10),
                land_timeout: Duration::from_secs(30),
            },
        );
        mgr.sessions().set_node_hub(Arc::clone(&hub));
        let shutdown = CancellationToken::new();
        if run_boot_grace {
            hub.start_boot_grace(shutdown.clone()).await;
        }
        let srv = spawn_node_server(
            bind_addr,
            &tls_mat,
            true,
            Arc::clone(&hub),
            shutdown.clone(),
        )
        .await
        .unwrap();

        Self {
            _tmp: None,
            data_dir,
            addr: srv.local_addr,
            mgr,
            hub,
            shutdown,
            srv_task: Some(srv.task),
        }
    }

    async fn shutdown(mut self) {
        self.shutdown.cancel();
        if let Some(task) = self.srv_task.take() {
            let _ = task.await;
        }
        self.mgr.shutdown().await;
    }
}

fn git_sync(dir: &Path, args: &[&str]) -> String {
    let out = StdCommand::new("git")
        .current_dir(dir)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env("GIT_AUTHOR_NAME", "Cant Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Cant Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {:?} in {} failed: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn jj_sync(dir: &Path, jj_home: &Path, args: &[&str]) -> String {
    let out = StdCommand::new("jj")
        .current_dir(dir)
        .env("JJ_CONFIG", "/dev/null")
        .env("HOME", jj_home)
        .env("XDG_CONFIG_HOME", jj_home.join("config"))
        .env("JJ_USER", "Cant Test")
        .env("JJ_EMAIL", "test@example.com")
        .args(["--no-pager", "--color=never"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "jj {:?} in {} failed: {}",
        args,
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn find_python3() -> PathBuf {
    let sys = PathBuf::from("/usr/bin/python3");
    if sys.is_file() {
        return sys;
    }
    PathBuf::from("python3")
}

/// Write a scripted mock `pi` RPC driver in Python 3 that:
/// - answers `get_state`
/// - on `prompt`, optionally invokes Hub `ControlCall` (`cant_room` set) and verifies admin
///   `ListNodes` is rejected on `$CANT_SOCKET`, commits a file in `$PWD` (Git or `jj`), emits
///   streaming `text_delta` + `usage` + `agent_end`!
fn write_mock_pi_driver(dir: &Path, script_body: &str) -> InteractiveLaunchConfig {
    let script = dir.join("mock_pi.py");
    let prelude = r#"import json as _mjson, sys as _msys
_mock_session_file = None
for _i, _a in enumerate(_msys.argv):
    if _a == "--session" and _i + 1 < len(_msys.argv):
        _mock_session_file = _msys.argv[_i + 1]
def _mock_reply_state(req_id):
    data = {"sessionId": "mock-pi-sess"}
    if _mock_session_file is not None:
        data["sessionFile"] = _mock_session_file
    print(_mjson.dumps({"id": req_id, "type": "response", "command": "get_state", "success": True, "data": data}), flush=True)
def _mock_reply_commands(req_id):
    cmds = [{
        "name": "cant-native-v1",
        "description": "Cant managed Native v1",
        "source": "extension",
        "sourceInfo": {
            "path": "/workspace/mock-pi/index.ts",
            "source": "cant-mock",
            "scope": "temporary",
            "origin": "top-level",
        },
    }]
    print(_mjson.dumps({"id": req_id, "type": "response", "command": "get_commands", "success": True, "data": {"commands": cmds}}), flush=True)
"#;
    let body = script_body
        .replace(
            r#"    if mtype == "get_state":
        print(json.dumps({"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {}}), flush=True)"#,
            r#"    if mtype == "get_state":
        _mock_reply_state(req_id)
    elif mtype == "get_commands":
        _mock_reply_commands(req_id)"#,
        )
        .replace(
            r#""command": "prompt", "success": True, "data": {}"#,
            r#""command": "prompt", "success": True, "data": {"disposition": "started"}"#,
        );
    fs::write(&script, format!("{prelude}\n{body}")).unwrap();
    InteractiveLaunchConfig {
        pi: PiLaunchConfig {
            program: find_python3().into_os_string(),
            prefix_args: vec!["-u".into(), script.into_os_string()],
        },
        ..Default::default()
    }
}

async fn wait_until<F, Fut>(timeout_dur: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout_dur;
    while tokio::time::Instant::now() < deadline {
        if pred().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition did not become true within {timeout_dur:?}");
}

#[tokio::test]
async fn two_daemon_e2e_git_unpushed_reverse_delta_control_call_diff_read_file_and_land() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-spindle");
    let worker_repo = tmp.path().join("worker-spindle");
    let worker_state = tmp.path().join("worker-state");
    fs::create_dir_all(&hub_repo).unwrap();

    // 1. Initialize Hub Git repo at C0, clone to worker, then REMOVE worker's `origin` remote!
    git_sync(&hub_repo, &["init", "-b", "trunk", "-q"]);
    fs::write(hub_repo.join("README.md"), "base v0\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "initial c0"]);
    let c0 = Revision(git_sync(&hub_repo, &["rev-parse", "HEAD"]));

    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            worker_repo.to_str().unwrap(),
        ],
    );
    git_sync(&worker_repo, &["remote", "remove", "origin"]);
    assert_eq!(
        Revision(git_sync(&worker_repo, &["rev-parse", "trunk"])),
        c0
    );

    // 2. Hub creates an UNPUSHED local commit C1 on Hub's `trunk` (NOT present on worker!).
    fs::write(hub_repo.join("hub_local.txt"), "unpushed on hub\n").unwrap();
    git_sync(&hub_repo, &["add", "hub_local.txt"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "unpushed hub c1"]);
    let c1 = Revision(git_sync(&hub_repo, &["rev-parse", "HEAD"]));
    assert_ne!(c0, c1);

    // 3. Boot real Hub with `nodeListen` and enroll real worker via `join_hub` + `link_worker_repo`.
    let repo_key = RepoKey::parse("spindle").unwrap();
    let hub = LiveHub::start(&hub_repo, repo_key.clone()).await;

    let (join_token, _) = hub
        .hub
        .create_enrollment_token(Some("mac-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(
        &worker_state,
        &join_token,
        "mac-worker".into(),
        vec!["arm64".into()],
        false,
    )
    .await
    .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key.clone(),
        &worker_repo,
        2,
        Some("trunk".into()),
    )
    .unwrap();

    // 4. Write scripted Pi driver that calls `$CANT_SOCKET` (`ControlCall` + rejected admin RPC),
    //    commits `remote_work.txt` atop Hub's unpushed `C1`, and emits streaming deltas + usage!
    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        r#"import json, os, socket, subprocess, sys

def uds_rpc(sock_path, payload):
    body = json.dumps(payload).encode("utf-8")
    req = (
        f"POST /v2/rpc HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("utf-8") + body
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(sock_path)
    s.sendall(req)
    chunks = []
    while True:
        d = s.recv(65536)
        if not d:
            break
        chunks.append(d)
    s.close()
    raw = b"".join(chunks)
    _, _, resp_body = raw.partition(b"\r\n\r\n")
    return json.loads(resp_body.decode("utf-8"))

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {}}), flush=True)
    elif mtype == "prompt":
        print(json.dumps({"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {}}), flush=True)
        sock = os.environ["CANT_SOCKET"]
        launch = os.environ["CANT_REPL_LAUNCH"]
        assert len(launch) >= 32, f"expected UUIDv4 CANT_REPL_LAUNCH, got {launch!r}"
        # Verify admin RPC is strictly blocked on the worker control proxy!
        forbidden = uds_rpc(sock, {"type": "list_nodes"})
        assert forbidden.get("type") == "error", f"expected error for admin RPC, got {forbidden}"
        # Verify foreign namespace write is rejected (Hub-authoritative handle `remote-peer`)!
        wrong_ns = uds_rpc(sock, {
            "type": "control_call",
            "session_id": "ignored-by-hub",
            "launch": launch,
            "cwd": os.getcwd(),
            "disabled_namespaces": [],
            "tool": "cant_room",
            "arguments": {"action": "set", "name": "other-peer/note", "value": "nope"},
        })
        assert wrong_ns.get("type") == "control_call" and wrong_ns.get("ok") is False, f"expected namespace rejection, got {wrong_ns}"
        # Invoke real proxied ControlCall (`cant_room` set + get) into Hub's Room Env!
        res = uds_rpc(sock, {
            "type": "control_call",
            "session_id": "ignored-by-hub",
            "launch": launch,
            "cwd": os.getcwd(),
            "disabled_namespaces": [],
            "tool": "cant_room",
            "arguments": {"action": "set", "name": "remote-peer/note", "value": "hello from remote worker"},
        })
        assert res.get("type") == "control_call" and res.get("ok") is True, f"control_call set failed: {res}"
        got = uds_rpc(sock, {
            "type": "control_call",
            "session_id": "ignored-by-hub",
            "launch": launch,
            "cwd": os.getcwd(),
            "disabled_namespaces": [],
            "tool": "cant_room",
            "arguments": {"action": "get", "key": "remote-peer/note"},
        })
        assert got.get("type") == "control_call" and got.get("ok") is True, f"control_call get failed: {got}"
        # Verify Hub's unpushed file `hub_local.txt` is checked out in this remote slot!
        assert os.path.exists("hub_local.txt"), "unpushed Hub commit must be checked out via reverse delta bundle!"
        with open("remote_work.txt", "w") as f:
            f.write("built on remote worker\nline 2\n")
        env = dict(os.environ)
        env.update({
            "GIT_AUTHOR_NAME": "Remote Worker",
            "GIT_AUTHOR_EMAIL": "worker@example.com",
            "GIT_COMMITTER_NAME": "Remote Worker",
            "GIT_COMMITTER_EMAIL": "worker@example.com",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
        })
        subprocess.run(["git", "add", "remote_work.txt"], check=True, env=env)
        subprocess.run(["git", "commit", "-q", "-m", "remote worker commit"], check=True, env=env)
        print(json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "remote "}}), flush=True)
        print(json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "done"}}), flush=True)
        print(json.dumps({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop", "usage": {"input": 42, "output": 17, "totalTokens": 59}}}), flush=True)
        print(json.dumps({"type": "agent_settled"}), flush=True)
"#,
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state.clone());
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    worker_opts.delta_coalesce = Duration::from_millis(20);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    // 5. Wait until Hub sees the real worker Online in ListNodes & PoolSnapshot.nodes!
    wait_until(Duration::from_secs(10), || async {
        let nodes = hub.hub.list_nodes().await.unwrap_or_default();
        let online = nodes
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online);
        let snap = hub.mgr.sessions().pool().snapshot_or_empty().ok();
        let in_pool_nodes = snap.is_some_and(|s| {
            s.nodes
                .iter()
                .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
        });
        online && in_pool_nodes
    })
    .await;

    let nodes = hub.hub.list_nodes().await.unwrap();
    assert_eq!(nodes[0].labels, vec!["arm64".to_string()]);
    assert!(!nodes[0].os.is_empty());
    assert!(nodes[0].cpu_cores >= 1);

    // 6. Open public room `#dev` and start a remote pooled session targeting `node: "mac-worker"`.
    let dev_ch = hub
        .mgr
        .comms()
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("dev".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let sess = hub
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_repo.display().to_string(),
                model: Some("demo/test".into()),
                guest: None,
                channel: Some(dev_ch.id.clone()),
                handle: Some("remote-peer".into()),
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("remote git e2e".into()),
                node: Some("mac-worker".into()),
                labels: vec!["arm64".into()],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .expect("start_pooled on remote worker with unpushed Hub commit must succeed via reverse delta bundle");
    assert_eq!(sess.node_id, Some(node_cfg.node_id.clone()));
    assert_eq!(sess.node_name.as_deref(), Some("mac-worker"));

    // Verify worker's own `trunk` branch was NEVER modified by reverse delta bundle import!
    assert_eq!(
        Revision(git_sync(&worker_repo, &["rev-parse", "trunk"])),
        c0
    );

    // Verify unified Hub PoolSnapshot now surfaces the leased remote slot with node metadata!
    wait_until(Duration::from_secs(10), || async {
        let snap = hub.mgr.sessions().pool().snapshot_or_empty().ok();
        snap.is_some_and(|s| {
            s.repos.iter().flat_map(|r| &r.slots).any(|sl| {
                sl.node_id.as_ref() == Some(&node_cfg.node_id)
                    && sl.node_name.as_deref() == Some("mac-worker")
                    && sl.node_labels == vec!["arm64".to_string()]
            })
        })
    })
    .await;

    // 7. Prompt the remote session and wait for it to finish, write Room Env, post reply, and log usage!
    hub.mgr
        .sessions()
        .prompt(&sess.id, "build remote_work.txt".into())
        .await
        .unwrap();

    wait_until(Duration::from_secs(15), || async {
        let env_val = hub
            .mgr
            .comms()
            .room_env_get("owner", Some(&dev_ch.id), "remote-peer/note", &dev_ch.id)
            .ok();
        let (_, msgs) = hub
            .mgr
            .comms()
            .read_channel(Some("owner"), &dev_ch.id, false, 20)
            .unwrap();
        let replied = msgs.iter().any(|m| m.body == "remote done");
        env_val.is_some() && replied
    })
    .await;

    // Verify Hub recorded usage JSONL row.
    let usage_dir = hub.data_dir.join("session-usage");
    wait_until(Duration::from_secs(5), || async {
        fs::read_dir(&usage_dir)
            .ok()
            .map(|d| d.filter_map(Result::ok).count() >= 1)
            .unwrap_or(false)
    })
    .await;

    // 8. Stop remote session -> worker releases slot cleanly -> slot becomes `ReadyToLand` in Hub PoolSnapshot!
    hub.mgr.sessions().stop_session(&sess.id).unwrap();

    let mut ready_slot = None;
    wait_until(Duration::from_secs(15), || {
        let snap = hub.mgr.sessions().pool().snapshot_or_empty().unwrap();
        let found = snap.repos.iter().flat_map(|r| &r.slots).find(|s| {
            s.node_id.as_ref() == Some(&node_cfg.node_id)
                && matches!(s.state, SlotState::ReadyToLand { .. })
        });
        if let Some(s) = found {
            ready_slot = Some(s.clone());
        }
        let ok = ready_slot.is_some();
        async move { ok }
    })
    .await;
    let ready_slot = ready_slot.unwrap();
    assert_eq!(ready_slot.base_rev.as_ref(), Some(&c1));
    let expected_head = ready_slot.head_rev.clone().unwrap();

    // 9. Remote `workspaces.diff` + `workspaces.read_file` (valid + escape rejection!).
    match hub
        .hub
        .remote_slot_diff(&node_cfg.node_id, &ready_slot, Some(65536))
        .await
        .unwrap()
    {
        PoolReply::Diff { diff, base_ref, .. } => {
            assert_eq!(base_ref, "trunk");
            assert!(
                diff.contains("built on remote worker"),
                "unexpected diff: {diff}"
            );
        }
        other => panic!("unexpected diff reply: {other:?}"),
    }

    match hub
        .hub
        .remote_slot_read_file(
            &node_cfg.node_id,
            ready_slot.id.clone(),
            "remote_work.txt".into(),
            Some(1),
            Some(1),
        )
        .await
        .unwrap()
    {
        PoolReply::FileContent {
            content,
            truncated,
            total_lines,
        } => {
            assert_eq!(content, "built on remote worker");
            assert!(truncated);
            assert_eq!(total_lines, 2);
        }
        other => panic!("unexpected read_file reply: {other:?}"),
    }

    // Traversal and `.git` reads MUST fail closed on the worker!
    for bad_path in ["../outside", ".git/config", "/etc/passwd"] {
        assert!(
            hub.hub
                .remote_slot_read_file(
                    &node_cfg.node_id,
                    ready_slot.id.clone(),
                    bad_path.into(),
                    None,
                    None,
                )
                .await
                .is_err(),
            "remote read_file must reject '{bad_path}'"
        );
    }

    // 10. Remote `workspaces.land` -> worker bundles C1..C2 -> PQ-TLS upload -> Hub verifies in quarantine
    //     and advances Hub's `trunk` to C2!
    let snap = hub.mgr.sessions().pool().snapshot_or_empty().unwrap();
    let hub_repo_summary = snap
        .repos
        .iter()
        .find(|r| r.repo_key.as_ref() == Some(&repo_key))
        .unwrap()
        .clone();
    hub.hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, ready_slot.version, None)
        .await
        .expect("remote workspaces.land must succeed and advance Hub trunk");

    let hub_head_after = Revision(git_sync(&hub_repo, &["rev-parse", "trunk"]));
    assert_eq!(hub_head_after, expected_head);
    assert_eq!(
        fs::read_to_string(hub_repo.join("remote_work.txt")).unwrap(),
        "built on remote worker\nline 2\n"
    );

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub.shutdown().await;
}

#[tokio::test]
async fn two_daemon_e2e_non_colocated_jj_reverse_delta_and_quarantined_land() {
    let tmp = tempfile::tempdir().unwrap();
    let jj_home = tmp.path().join("jj-home");
    fs::create_dir_all(&jj_home).unwrap();
    let hub_jj = tmp.path().join("hub-jj");
    let worker_jj = tmp.path().join("worker-jj");
    let worker_state = tmp.path().join("worker-state");
    fs::create_dir_all(&hub_jj).unwrap();

    // 1. Create pure NON-colocated Hub `jj` repo at C0 (`trunk`).
    jj_sync(&hub_jj, &jj_home, &["git", "init", "--no-colocate"]);
    fs::write(hub_jj.join("README.md"), "jj base v0\n").unwrap();
    jj_sync(&hub_jj, &jj_home, &["commit", "-m", "jj c0"]);
    jj_sync(
        &hub_jj,
        &jj_home,
        &["bookmark", "create", "trunk", "-r", "@-"],
    );
    jj_sync(&hub_jj, &jj_home, &["git", "export"]);
    let c0 = resolve_hub_ref_rev(&hub_jj, Vcs::Jj, "trunk")
        .await
        .unwrap();

    // Clone Hub's backing git store into a separate pure NON-colocated worker `jj` repo, then remove origin!
    let hub_git_dir = resolve_repo_git_dir(&hub_jj, Vcs::Jj).unwrap();
    jj_sync(
        tmp.path(),
        &jj_home,
        &[
            "git",
            "clone",
            "--no-colocate",
            hub_git_dir.to_str().unwrap(),
            worker_jj.to_str().unwrap(),
        ],
    );
    let _ = jj_sync(&worker_jj, &jj_home, &["git", "remote", "remove", "origin"]);
    // Ensure worker has a local `trunk` bookmark pointing at C0.
    jj_sync(
        &worker_jj,
        &jj_home,
        &[
            "bookmark",
            "set",
            "trunk",
            "-r",
            &format!("commit_id({})", c0.0),
        ],
    );
    assert_eq!(
        resolve_hub_ref_rev(&worker_jj, Vcs::Jj, "trunk")
            .await
            .unwrap(),
        c0
    );

    // 2. Hub creates an UNPUSHED local `jj` commit C1 on `trunk` (NOT present on worker!).
    fs::write(hub_jj.join("hub_jj_only.txt"), "unpushed jj commit\n").unwrap();
    jj_sync(&hub_jj, &jj_home, &["commit", "-m", "hub unpushed jj c1"]);
    jj_sync(&hub_jj, &jj_home, &["bookmark", "set", "trunk", "-r", "@-"]);
    let c1 = resolve_hub_ref_rev(&hub_jj, Vcs::Jj, "trunk")
        .await
        .unwrap();
    assert_ne!(c0, c1);

    // 3. Start real Hub + real worker.
    let repo_key = RepoKey::parse("spindle-jj").unwrap();
    let hub = LiveHub::start(&hub_jj, repo_key.clone()).await;
    let (join_token, _) = hub
        .hub
        .create_enrollment_token(Some("jj-node".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(&worker_state, &join_token, "jj-node".into(), vec![], false)
        .await
        .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key.clone(),
        &worker_jj,
        1,
        Some("trunk".into()),
    )
    .unwrap();

    let jj_home_str = jj_home.display().to_string();
    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        &format!(
            r#"import json, os, subprocess, sys

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({{"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {{}}}}), flush=True)
    elif mtype == "prompt":
        print(json.dumps({{"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {{}}}}), flush=True)
        assert os.path.exists("hub_jj_only.txt"), "unpushed Hub jj commit must be checked out!"
        with open("jj_remote.txt", "w") as f:
            f.write("remote non-colocated jj work\n")
        env = dict(os.environ)
        env.update({{
            "JJ_CONFIG": "/dev/null",
            "HOME": {jj_home_str:?},
            "XDG_CONFIG_HOME": os.path.join({jj_home_str:?}, "config"),
            "JJ_USER": "Remote JJ",
            "JJ_EMAIL": "jj@example.com",
        }})
        subprocess.run(["jj", "--no-pager", "--color=never", "commit", "-m", "remote jj work"], check=True, env=env)
        print(json.dumps({{"type": "message_end", "message": {{"role": "assistant", "stopReason": "stop"}}}}), flush=True)
        print(json.dumps({{"type": "agent_settled"}}), flush=True)
"#
        ),
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state.clone());
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        let nodes = hub.hub.list_nodes().await.unwrap_or_default();
        nodes
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    let sess = hub
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_jj.display().to_string(),
                model: None,
                guest: None,
                channel: None,
                handle: None,
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("remote jj e2e".into()),
                node: Some("jj-node".into()),
                labels: vec![],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .expect(
            "start_pooled on pure non-colocated jj worker must succeed via reverse delta bundle",
        );

    // Worker's own `trunk` bookmark must remain untouched at C0!
    assert_eq!(
        resolve_hub_ref_rev(&worker_jj, Vcs::Jj, "trunk")
            .await
            .unwrap(),
        c0
    );

    hub.mgr
        .sessions()
        .prompt(&sess.id, "write jj_remote.txt".into())
        .await
        .unwrap();

    wait_until(Duration::from_secs(15), || async {
        let (sessions, _) = hub.mgr.sessions().list_sessions();
        sessions
            .iter()
            .find(|s| s.id == sess.id)
            .is_some_and(|s| s.status == SessionStatus::Idle)
    })
    .await;

    hub.mgr.sessions().stop_session(&sess.id).unwrap();

    let mut ready_slot = None;
    wait_until(Duration::from_secs(15), || {
        let snap = hub.mgr.sessions().pool().snapshot_or_empty().unwrap();
        let found = snap.repos.iter().flat_map(|r| &r.slots).find(|s| {
            s.node_id.as_ref() == Some(&node_cfg.node_id)
                && matches!(s.state, SlotState::ReadyToLand { .. })
        });
        if let Some(s) = found {
            ready_slot = Some(s.clone());
        }
        let ok = ready_slot.is_some();
        async move { ok }
    })
    .await;
    let ready_slot = ready_slot.unwrap();
    let expected_head = ready_slot.head_rev.clone().unwrap();

    let snap = hub.mgr.sessions().pool().snapshot_or_empty().unwrap();
    let hub_repo_summary = snap
        .repos
        .iter()
        .find(|r| r.repo_key.as_ref() == Some(&repo_key))
        .unwrap()
        .clone();
    hub.hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, ready_slot.version, None)
        .await
        .expect("non-colocated jj remote workspaces.land must succeed");

    let hub_trunk_after = resolve_hub_ref_rev(&hub_jj, Vcs::Jj, "trunk")
        .await
        .unwrap();
    assert_eq!(hub_trunk_after, expected_head);
    let shown = jj_sync(
        &hub_jj,
        &jj_home,
        &["file", "show", "-r", "trunk", "jj_remote.txt"],
    );
    assert_eq!(shown, "remote non-colocated jj work");

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub.shutdown().await;
}

#[tokio::test]
async fn two_daemon_e2e_fencing_key_rotation_and_revocation() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-repo");
    let worker_repo = tmp.path().join("worker-repo");
    let worker_state = tmp.path().join("worker-state");
    fs::create_dir_all(&hub_repo).unwrap();

    git_sync(&hub_repo, &["init", "-b", "trunk", "-q"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "initial"]);

    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            worker_repo.to_str().unwrap(),
        ],
    );
    git_sync(&worker_repo, &["remote", "remove", "origin"]);

    let repo_key = RepoKey::parse("spindle").unwrap();
    let hub = LiveHub::start(&hub_repo, repo_key.clone()).await;

    let (join_token, _) = hub
        .hub
        .create_enrollment_token(Some("rot-worker".into()), Some(300), vec![], true)
        .await
        .unwrap();
    let node_cfg = join_hub(
        &worker_state,
        &join_token,
        "rot-worker".into(),
        vec!["linux".into()],
        false,
    )
    .await
    .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key.clone(),
        &worker_repo,
        1,
        Some("trunk".into()),
    )
    .unwrap();

    // 1. Live key rotation via `rotate_node_key` -> key_version becomes 2; worker connects with new keys!
    let new_ver = rotate_node_key(&worker_state).await.unwrap();
    assert_eq!(new_ver, 2);
    assert_eq!(load_node_config(&worker_state).unwrap().key_version, 2);

    // 2. Start worker with rotated keys and a driver that writes uncommitted work and waits.
    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        r#"import json, sys, time

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {}}), flush=True)
    elif mtype == "prompt":
        print(json.dumps({"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {}}), flush=True)
        with open("wip_uncommitted.txt", "w") as f:
            f.write("must not be silently discarded\n")
        print(json.dumps({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop"}}), flush=True)
        print(json.dumps({"type": "agent_settled"}), flush=True)
"#,
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state.clone());
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        let nodes = hub.hub.list_nodes().await.unwrap_or_default();
        nodes
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    // 3. Start a session in a private room, write uncommitted work, then flip `allow_private_rooms`
    //    to `false` -> Hub sends `RevokeAssignment` -> worker marks local slot `DirtyReason::Fenced`!
    let priv_ch = hub
        .mgr
        .comms()
        .create_private_room(
            "owner",
            "owner",
            &hub_repo,
            crate::comms::PrivateRoomOpts {
                name: Some("priv-fence".into()),
                ..Default::default()
            },
        )
        .unwrap();

    let sess = hub
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_repo.display().to_string(),
                model: None,
                guest: None,
                channel: Some(priv_ch.id.clone()),
                handle: Some("priv-worker".into()),
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("fence test".into()),
                node: Some("rot-worker".into()),
                labels: vec!["linux".into()],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();

    hub.mgr
        .sessions()
        .prompt(&sess.id, "create wip".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(10), || async {
        let (sessions, _) = hub.mgr.sessions().list_sessions();
        sessions
            .iter()
            .find(|s| s.id == sess.id)
            .is_some_and(|s| s.status == SessionStatus::Idle)
    })
    .await;

    // Revoking private-room access sends `RevokeAssignment` -> worker fences local slot to `DirtyReason::Fenced`!
    hub.hub
        .update_node_policy(node_cfg.node_id.clone(), Some(false), None, false)
        .await
        .unwrap();

    wait_until(Duration::from_secs(10), || async {
        let snap = hub.mgr.sessions().pool().snapshot_or_empty().ok();
        snap.is_some_and(|s| {
            s.repos.iter().flat_map(|r| &r.slots).any(|sl| {
                sl.node_id.as_ref() == Some(&node_cfg.node_id)
                    && matches!(
                        sl.state,
                        SlotState::Dirty {
                            reason: DirtyReason::Fenced,
                            ..
                        }
                    )
            })
        })
    })
    .await;

    // 4. Full node revocation -> drops live WS immediately and blocks reconnects!
    let revoked = hub
        .hub
        .update_node_policy(node_cfg.node_id.clone(), None, None, true)
        .await
        .unwrap();
    assert_eq!(revoked.status, NodeHealth::Revoked);

    // Subsequent `rotate_node_key` MUST fail closed because node is revoked!
    assert!(rotate_node_key(&worker_state).await.is_err());

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub.shutdown().await;
}

#[tokio::test]
async fn two_daemon_e2e_hub_restart_reconnect_event_replay_without_duplicates() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-replay");
    let worker_repo = tmp.path().join("worker-replay");
    let worker_state = tmp.path().join("worker-state");
    let hub_data = tmp.path().join("hub-data");
    let hub_pool = tmp.path().join("hub-pool");
    fs::create_dir_all(&hub_repo).unwrap();

    git_sync(&hub_repo, &["init", "-q", "-b", "trunk"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "c0"]);

    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            worker_repo.to_str().unwrap(),
        ],
    );
    git_sync(&worker_repo, &["remote", "remove", "origin"]);

    let repo_key = RepoKey::parse("replay-repo").unwrap();
    let hub1 = LiveHub::start_in_dir(
        &hub_repo,
        repo_key.clone(),
        hub_data.clone(),
        hub_pool.clone(),
        "127.0.0.1:0".parse().unwrap(),
        false,
    )
    .await;
    let hub_addr = hub1.addr;

    let (join_token, _) = hub1
        .hub
        .create_enrollment_token(Some("replay-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(
        &worker_state,
        &join_token,
        "replay-worker".into(),
        vec!["replay".into()],
        false,
    )
    .await
    .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key.clone(),
        &worker_repo,
        1,
        Some("trunk".into()),
    )
    .unwrap();

    let started_flag = tmp.path().join("turn_started");
    let resume_gate = tmp.path().join("resume_turn");
    let started_str = started_flag.display().to_string();
    let resume_str = resume_gate.display().to_string();
    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        &format!(
            r#"import json, os, sys, time

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({{"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {{}}}}), flush=True)
    elif mtype == "prompt":
        print(json.dumps({{"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {{}}}}), flush=True)
        print(json.dumps({{"type": "message_update", "assistantMessageEvent": {{"type": "text_delta", "delta": "part 1 "}}}}), flush=True)
        with open({started_str:?}, "w") as f:
            f.write("started")
        while not os.path.exists({resume_str:?}):
            time.sleep(0.02)
        print(json.dumps({{"type": "message_update", "assistantMessageEvent": {{"type": "text_delta", "delta": "part 2"}}}}), flush=True)
        print(json.dumps({{"type": "message_end", "message": {{"role": "assistant", "stopReason": "stop", "usage": {{"input": 30, "output": 10, "totalTokens": 40}}}}}}), flush=True)
        print(json.dumps({{"type": "agent_settled"}}), flush=True)
"#
        ),
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state.clone());
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    worker_opts.delta_coalesce = Duration::from_millis(10);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        hub1.hub
            .list_nodes()
            .await
            .unwrap_or_default()
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    let replay_ch = hub1
        .mgr
        .comms()
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("replay".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let sess = hub1
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_repo.display().to_string(),
                model: Some("demo/test".into()),
                guest: None,
                channel: Some(replay_ch.id.clone()),
                handle: Some("replay-peer".into()),
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("replay e2e".into()),
                node: Some("replay-worker".into()),
                labels: vec!["replay".into()],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();

    hub1.mgr
        .sessions()
        .prompt(&sess.id, "mid-turn restart test".into())
        .await
        .unwrap();

    wait_until(Duration::from_secs(10), || {
        let p = started_flag.clone();
        async move { p.exists() }
    })
    .await;
    // Let Hub #1 observe the live turn before cleanly shutting down Hub #1.
    tokio::time::sleep(Duration::from_millis(100)).await;
    hub1.shutdown().await;

    // While Hub is down, let the worker's driver finish the turn and buffer TurnTokenUsage + TurnComplete!
    fs::write(&resume_gate, "go").unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Restart Hub #2 on the SAME data_dir, pool_dir, and TCP address with boot_grace enabled!
    let hub2 = LiveHub::start_in_dir(
        &hub_repo,
        repo_key,
        hub_data.clone(),
        hub_pool,
        hub_addr,
        true,
    )
    .await;

    // Worker reconnects -> receives ReconcileAction::Keep -> replays buffered ring -> Hub #2 posts reply ONCE!
    wait_until(Duration::from_secs(15), || async {
        let msgs = hub2
            .mgr
            .comms()
            .read_channel(Some("owner"), &replay_ch.id, false, 20)
            .map(|(_, m)| m)
            .unwrap_or_default();
        let reply_count = msgs.iter().filter(|m| m.body == "part 1 part 2").count();
        let (sessions, _) = hub2.mgr.sessions().list_sessions();
        let is_idle = sessions
            .iter()
            .find(|s| s.id == sess.id)
            .is_some_and(|s| s.status == SessionStatus::Idle);
        reply_count == 1 && is_idle
    })
    .await;

    // Wait briefly to confirm no duplicate replay arrives and exactly 1 usage JSONL line was recorded!
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (_, msgs) = hub2
        .mgr
        .comms()
        .read_channel(Some("owner"), &replay_ch.id, false, 20)
        .unwrap();
    let reply_count = msgs.iter().filter(|m| m.body == "part 1 part 2").count();
    assert_eq!(
        reply_count, 1,
        "replayed TurnComplete must post exactly once"
    );

    let usage_dir = hub_data.join("session-usage");
    let mut usage_lines = 0usize;
    if let Ok(entries) = fs::read_dir(&usage_dir) {
        for entry in entries.flatten() {
            if let Ok(txt) = fs::read_to_string(entry.path()) {
                usage_lines += txt.lines().filter(|l| !l.trim().is_empty()).count();
            }
        }
    }
    assert_eq!(
        usage_lines, 1,
        "replayed TurnTokenUsage must write exactly one usage row"
    );

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub2.shutdown().await;
}

#[tokio::test]
async fn join_hub_refuses_overwrite_and_writes_nothing_on_failure() {
    use crate::node::worker_config::{node_config_path, node_identity_path};

    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-join");
    fs::create_dir_all(&hub_repo).unwrap();
    git_sync(&hub_repo, &["init", "-q", "-b", "trunk"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "c0"]);

    let repo_key = RepoKey::parse("join-guard").unwrap();
    let hub = LiveHub::start(&hub_repo, repo_key).await;

    // 1. Failed enrollment (already-used / expired token) must write NEITHER node.json NOR node-identity.key!
    let (tok_fail, _) = hub
        .hub
        .create_enrollment_token(Some("w-fail".into()), Some(300), vec![], false)
        .await
        .unwrap();
    // Consume token once in a separate state dir so it becomes invalid for `fail_state`.
    let throwaway = tmp.path().join("throwaway");
    join_hub(&throwaway, &tok_fail, "w-first".into(), vec![], false)
        .await
        .unwrap();

    let fail_state = tmp.path().join("fail-state");
    let err = join_hub(&fail_state, &tok_fail, "w-fail".into(), vec![], false)
        .await
        .unwrap_err();
    assert!(!err.is_empty(), "reused token must fail enrollment");
    assert!(
        fs::symlink_metadata(node_config_path(&fail_state)).is_err(),
        "failed join_hub must not write node.json"
    );
    assert!(
        fs::symlink_metadata(node_identity_path(&fail_state)).is_err(),
        "failed join_hub must not write node-identity.key"
    );

    // 2. Valid enrollment writes both files; a second join_hub into the SAME state_dir must fail
    //    closed without overwriting node.json or node-identity.key!
    let (tok1, _) = hub
        .hub
        .create_enrollment_token(Some("w-live".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let (tok2, _) = hub
        .hub
        .create_enrollment_token(Some("w-overwrite".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let enrolled_state = tmp.path().join("enrolled-state");
    join_hub(&enrolled_state, &tok1, "w-live".into(), vec![], false)
        .await
        .unwrap();
    let orig_cfg = fs::read(node_config_path(&enrolled_state)).unwrap();
    let orig_key = fs::read(node_identity_path(&enrolled_state)).unwrap();

    let overwrite_err = join_hub(&enrolled_state, &tok2, "w-overwrite".into(), vec![], false)
        .await
        .unwrap_err();
    assert!(
        overwrite_err.contains("already contains enrollment state"),
        "expected overwrite refusal, got: {overwrite_err}"
    );
    assert_eq!(
        fs::read(node_config_path(&enrolled_state)).unwrap(),
        orig_cfg
    );
    assert_eq!(
        fs::read(node_identity_path(&enrolled_state)).unwrap(),
        orig_key
    );

    // 3. State dir with ONLY a pre-existing node-identity.key (no node.json) must ALSO fail closed!
    let orphan_key_state = tmp.path().join("orphan-key");
    fs::create_dir_all(&orphan_key_state).unwrap();
    HybridKeypair::generate()
        .unwrap()
        .save_to_path(&node_identity_path(&orphan_key_state))
        .unwrap();
    let orphan_err = join_hub(&orphan_key_state, &tok2, "w-orphan".into(), vec![], false)
        .await
        .unwrap_err();
    assert!(
        orphan_err.contains("already contains enrollment state"),
        "expected orphan key refusal, got: {orphan_err}"
    );
    assert!(
        fs::symlink_metadata(node_config_path(&orphan_key_state)).is_err(),
        "must not write node.json when refusing orphan key"
    );

    hub.shutdown().await;
}

#[tokio::test]
async fn control_proxy_requires_launch_token_and_scrubs_node_env() {
    use crate::sessions::driver::InteractiveSpawnEnv;
    use crate::sessions::skills::SessionSkillLaunch;
    use cant_protocol::daemon::ReplLaunchId;

    // 1. Unit check: `InteractiveSpawnEnv::apply_to` with `isolate_node_env: true` strips
    //    `CANT_DATA_DIR`, `CANT_CONFIG`, and all `CANT_NODE_*` keys while stamping `CANT_REPL_LAUNCH`.
    let env = InteractiveSpawnEnv {
        repl_guest: crate::config::SessionGuest::Native,
        launch: Some(ReplLaunchId("11111111-2222-4333-8444-555555555555".into())),
        daemon_socket: Some(PathBuf::from("/tmp/worker-test.sock")),
        slot_env: [
            ("CANT_DATA_DIR".into(), "/secret/data".into()),
            ("CANT_CONFIG".into(), "/secret/config.json".into()),
        ]
        .into(),
        session_id: "sess-env".into(),
        room_channel: None,
        model: None,
        system_prompt: None,
        session_skills: SessionSkillLaunch::default(),
        pi_session_file: None,
        resume_handle: None,
        strict_native: false,
        isolate_node_env: true,
    };
    let mut cmd = tokio::process::Command::new("fixture");
    env.apply_to(&mut cmd);
    let get_env = |key: &str| {
        cmd.as_std()
            .get_envs()
            .find(|(k, _)| *k == key)
            .and_then(|(_, v)| v)
            .and_then(std::ffi::OsStr::to_str)
    };
    assert_eq!(get_env("CANT_DATA_DIR"), None);
    assert_eq!(get_env("CANT_CONFIG"), None);
    assert_eq!(
        get_env("CANT_REPL_LAUNCH"),
        Some("11111111-2222-4333-8444-555555555555")
    );

    // 2. Live worker E2E: mock Pi driver asserts:
    //    - `CANT_REPL_LAUNCH` is populated (matching native MCP requirements),
    //    - `CANT_DATA_DIR`, `CANT_CONFIG`, and `CANT_NODE_*` are absent in child env,
    //    - missing & wrong `launch` on ControlTools & ControlCall are rejected with HTTP 403,
    //    - exact `CANT_REPL_LAUNCH` succeeds with HTTP 200!
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-auth");
    let worker_repo = tmp.path().join("worker-auth");
    let worker_state = tmp.path().join("worker-state");
    fs::create_dir_all(&hub_repo).unwrap();
    git_sync(&hub_repo, &["init", "-q", "-b", "trunk"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "c0"]);
    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            worker_repo.to_str().unwrap(),
        ],
    );
    git_sync(&worker_repo, &["remote", "remove", "origin"]);

    let repo_key = RepoKey::parse("auth-repo").unwrap();
    let hub = LiveHub::start(&hub_repo, repo_key.clone()).await;
    let (tok, _) = hub
        .hub
        .create_enrollment_token(Some("auth-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(&worker_state, &tok, "auth-worker".into(), vec![], false)
        .await
        .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key,
        &worker_repo,
        1,
        Some("trunk".into()),
    )
    .unwrap();

    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        r#"import json, os, socket, sys

def uds_rpc_raw(sock_path, payload):
    body = json.dumps(payload).encode("utf-8")
    req = (
        f"POST /v2/rpc HTTP/1.1\r\n"
        f"Host: localhost\r\n"
        f"Content-Type: application/json\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("utf-8") + body
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(sock_path)
    s.sendall(req)
    chunks = []
    while True:
        d = s.recv(65536)
        if not d:
            break
        chunks.append(d)
    s.close()
    raw = b"".join(chunks)
    head, _, resp_body = raw.partition(b"\r\n\r\n")
    status = int(head.splitlines()[0].split()[1])
    return status, json.loads(resp_body.decode("utf-8"))

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {}}), flush=True)
    elif mtype == "prompt":
        print(json.dumps({"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {}}), flush=True)
        sock = os.environ["CANT_SOCKET"]
        launch = os.environ["CANT_REPL_LAUNCH"]
        assert len(launch) >= 32
        assert os.environ.get("CANT_WORKER") == "1"
        assert "CANT_WORKER_SESSION_ID" in os.environ
        assert "CANT_DATA_DIR" not in os.environ, "CANT_DATA_DIR leaked into worker child!"
        assert "CANT_CONFIG" not in os.environ, "CANT_CONFIG leaked into worker child!"
        for k in os.environ:
            assert not k.startswith("CANT_NODE_"), f"{k} leaked into worker child!"

        # Missing launch -> 403 error on ControlTools & ControlCall
        st1, r1 = uds_rpc_raw(sock, {"type": "control_tools", "disabled_namespaces": []})
        assert st1 == 403 and r1.get("type") == "error", f"expected 403 missing launch tools, got {st1} {r1}"
        st2, r2 = uds_rpc_raw(sock, {
            "type": "control_call",
            "disabled_namespaces": [],
            "tool": "cant_room",
            "arguments": {"action": "list"},
        })
        assert st2 == 403 and r2.get("type") == "error", f"expected 403 missing launch call, got {st2} {r2}"

        # Wrong launch -> 403 error on ControlTools & ControlCall
        st3, r3 = uds_rpc_raw(sock, {"type": "control_tools", "launch": "wrong-token", "disabled_namespaces": []})
        assert st3 == 403 and r3.get("type") == "error", f"expected 403 wrong launch tools, got {st3} {r3}"
        st4, r4 = uds_rpc_raw(sock, {
            "type": "control_call",
            "launch": "wrong-token",
            "disabled_namespaces": [],
            "tool": "cant_room",
            "arguments": {"action": "list"},
        })
        assert st4 == 403 and r4.get("type") == "error", f"expected 403 wrong launch call, got {st4} {r4}"

        # Exact launch -> 200 success on BOTH ControlTools & ControlCall!
        st5, r5 = uds_rpc_raw(sock, {"type": "control_tools", "launch": launch, "disabled_namespaces": []})
        assert st5 == 200 and r5.get("type") == "control_tools", f"expected 200 control_tools, got {st5} {r5}"
        st6, r6 = uds_rpc_raw(sock, {
            "type": "control_call",
            "launch": launch,
            "disabled_namespaces": [],
            "tool": "cant_room",
            "arguments": {"action": "set", "name": "auth-peer/verified", "value": "launch-ok"},
        })
        assert st6 == 200 and r6.get("type") == "control_call" and r6.get("ok") is True, f"expected 200 control_call, got {st6} {r6}"

        print(json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "launch-verified"}}), flush=True)
        print(json.dumps({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop", "usage": {"input": 5, "output": 5, "totalTokens": 10}}}), flush=True)
        print(json.dumps({"type": "agent_settled"}), flush=True)
"#,
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state);
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        hub.hub
            .list_nodes()
            .await
            .unwrap_or_default()
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    let ch = hub
        .mgr
        .comms()
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("auth-ch".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let sess = hub
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_repo.display().to_string(),
                model: Some("demo/test".into()),
                guest: None,
                channel: Some(ch.id.clone()),
                handle: Some("auth-peer".into()),
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("launch auth".into()),
                node: Some("auth-worker".into()),
                labels: vec![],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();

    hub.mgr
        .sessions()
        .prompt(&sess.id, "verify launch auth".into())
        .await
        .unwrap();

    wait_until(Duration::from_secs(15), || async {
        let msgs = hub
            .mgr
            .comms()
            .read_channel(Some("owner"), &ch.id, false, 20)
            .map(|(_, m)| m)
            .unwrap_or_default();
        msgs.iter().any(|m| m.body == "launch-verified")
    })
    .await;

    let (_, outcome) = hub
        .mgr
        .comms()
        .room_env_get("owner", Some(&ch.id), "auth-peer/verified", &ch.id)
        .unwrap();
    assert!(
        format!("{outcome:?}").contains("launch-ok"),
        "expected room env value launch-ok, got {outcome:?}"
    );

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub.shutdown().await;
}

#[tokio::test]
async fn reconnect_replay_over_256_events_and_hub_restart_after_turn1_no_duplication() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-burst");
    let worker_repo = tmp.path().join("worker-burst");
    let worker_state = tmp.path().join("worker-state");
    let hub_data = tmp.path().join("hub-data");
    let hub_pool = tmp.path().join("hub-pool");
    fs::create_dir_all(&hub_repo).unwrap();

    git_sync(&hub_repo, &["init", "-q", "-b", "trunk"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "c0"]);
    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            worker_repo.to_str().unwrap(),
        ],
    );
    git_sync(&worker_repo, &["remote", "remove", "origin"]);

    let repo_key = RepoKey::parse("burst-repo").unwrap();
    let hub1 = LiveHub::start_in_dir(
        &hub_repo,
        repo_key.clone(),
        hub_data.clone(),
        hub_pool.clone(),
        "127.0.0.1:0".parse().unwrap(),
        false,
    )
    .await;
    let hub_addr = hub1.addr;

    let (tok, _) = hub1
        .hub
        .create_enrollment_token(Some("burst-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(&worker_state, &tok, "burst-worker".into(), vec![], false)
        .await
        .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key.clone(),
        &worker_repo,
        1,
        Some("trunk".into()),
    )
    .unwrap();

    let burst_started = tmp.path().join("burst_started");
    let burst_go = tmp.path().join("burst_go");
    let burst_done = tmp.path().join("burst_done");
    let burst_started_s = burst_started.display().to_string();
    let burst_go_s = burst_go.display().to_string();
    let burst_done_s = burst_done.display().to_string();

    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        &format!(
            r#"import json, os, sys, time

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({{"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {{}}}}), flush=True)
    elif mtype == "prompt":
        text = msg.get("message", "")
        print(json.dumps({{"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {{}}}}), flush=True)
        if "turn1" in text:
            print(json.dumps({{"type": "message_update", "assistantMessageEvent": {{"type": "text_delta", "delta": "turn1-reply"}}}}), flush=True)
            print(json.dumps({{"type": "message_end", "message": {{"role": "assistant", "stopReason": "stop", "usage": {{"input": 10, "output": 5, "totalTokens": 15}}}}}}), flush=True)
            print(json.dumps({{"type": "agent_settled"}}), flush=True)
        elif "turn2" in text:
            print(json.dumps({{"type": "message_update", "assistantMessageEvent": {{"type": "text_delta", "delta": "turn2-reply"}}}}), flush=True)
            print(json.dumps({{"type": "message_end", "message": {{"role": "assistant", "stopReason": "stop", "usage": {{"input": 20, "output": 5, "totalTokens": 25}}}}}}), flush=True)
            print(json.dumps({{"type": "agent_settled"}}), flush=True)
        elif "burst320" in text:
            with open({burst_started_s:?}, "w") as f:
                f.write("started")
            while not os.path.exists({burst_go_s:?}):
                time.sleep(0.02)
            # Emit 320 distinct tool_execution_start events (>256 channel capacity!) while Hub is down,
            # followed by final TurnTokenUsage + TurnComplete!
            for i in range(320):
                print(json.dumps({{"type": "tool_execution_start", "toolCallId": f"tc-{{i}}", "toolName": "step", "args": {{"i": i}}}}), flush=True)
            print(json.dumps({{"type": "message_update", "assistantMessageEvent": {{"type": "text_delta", "delta": "turn3-after-320-events"}}}}), flush=True)
            print(json.dumps({{"type": "message_end", "message": {{"role": "assistant", "stopReason": "stop", "usage": {{"input": 30, "output": 10, "totalTokens": 40}}}}}}), flush=True)
            print(json.dumps({{"type": "agent_settled"}}), flush=True)
            with open({burst_done_s:?}, "w") as f:
                f.write("done")
"#
        ),
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state);
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    worker_opts.delta_coalesce = Duration::from_millis(10);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        hub1.hub
            .list_nodes()
            .await
            .unwrap_or_default()
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    let ch = hub1
        .mgr
        .comms()
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("burst-ch".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let sess = hub1
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_repo.display().to_string(),
                model: Some("demo/test".into()),
                guest: None,
                channel: Some(ch.id.clone()),
                handle: Some("burst-peer".into()),
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("burst replay".into()),
                node: Some("burst-worker".into()),
                labels: vec![],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();

    // Part A: Complete Turn 1 BEFORE Hub #1 shuts down.
    hub1.mgr
        .sessions()
        .prompt(&sess.id, "turn1".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(15), || async {
        let msgs = hub1
            .mgr
            .comms()
            .read_channel(Some("owner"), &ch.id, false, 20)
            .map(|(_, m)| m)
            .unwrap_or_default();
        let (sessions, _) = hub1.mgr.sessions().list_sessions();
        let idle = sessions
            .iter()
            .find(|s| s.id == sess.id)
            .is_some_and(|s| s.status == SessionStatus::Idle);
        msgs.iter().any(|m| m.body == "turn1-reply") && idle
    })
    .await;

    // Restart Hub #2 AFTER Turn 1 completed! Persisted `last_event_seq` must prevent replaying Turn 1.
    hub1.shutdown().await;
    let hub2 = LiveHub::start_in_dir(
        &hub_repo,
        repo_key.clone(),
        hub_data.clone(),
        hub_pool.clone(),
        hub_addr,
        true,
    )
    .await;

    wait_until(Duration::from_secs(15), || async {
        hub2.hub
            .list_nodes()
            .await
            .unwrap_or_default()
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Turn 2 on Hub #2 delivers cleanly while Turn 1 is NOT duplicated!
    hub2.mgr
        .sessions()
        .prompt(&sess.id, "turn2".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(15), || async {
        let msgs = hub2
            .mgr
            .comms()
            .read_channel(Some("owner"), &ch.id, false, 20)
            .map(|(_, m)| m)
            .unwrap_or_default();
        msgs.iter().any(|m| m.body == "turn2-reply")
    })
    .await;

    let count_usage_lines = |data_dir: &Path| -> usize {
        let usage_dir = data_dir.join("session-usage");
        let mut total = 0usize;
        if let Ok(entries) = fs::read_dir(&usage_dir) {
            for entry in entries.flatten() {
                if let Ok(txt) = fs::read_to_string(entry.path()) {
                    total += txt.lines().filter(|l| !l.trim().is_empty()).count();
                }
            }
        }
        total
    };
    let (_, msgs_after_t2) = hub2
        .mgr
        .comms()
        .read_channel(Some("owner"), &ch.id, false, 50)
        .unwrap();
    assert_eq!(
        msgs_after_t2
            .iter()
            .filter(|m| m.body == "turn1-reply")
            .count(),
        1,
        "Turn 1 must NOT be duplicated after Hub restart"
    );
    assert_eq!(
        msgs_after_t2
            .iter()
            .filter(|m| m.body == "turn2-reply")
            .count(),
        1
    );
    assert_eq!(
        count_usage_lines(&hub_data),
        2,
        "expected exactly 2 usage rows after Turn 1 + restart + Turn 2"
    );

    // Part B: Start Turn 3 (`burst320`), shut down Hub #2 while Turn 3 emits >320 events (>256
    // outbound channel cap!), then restart Hub #3 and verify ALL unacked events + TurnComplete arrive!
    hub2.mgr
        .sessions()
        .prompt(&sess.id, "burst320".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(10), || {
        let p = burst_started.clone();
        async move { p.exists() }
    })
    .await;

    hub2.shutdown().await;
    fs::write(&burst_go, "go").unwrap();
    wait_until(Duration::from_secs(15), || {
        let p = burst_done.clone();
        async move { p.exists() }
    })
    .await;
    // Allow worker's emit_task to push all 320+ events into `event_ring`.
    tokio::time::sleep(Duration::from_millis(250)).await;

    let hub3 = LiveHub::start_in_dir(
        &hub_repo,
        repo_key,
        hub_data.clone(),
        hub_pool,
        hub_addr,
        true,
    )
    .await;

    wait_until(Duration::from_secs(20), || async {
        let msgs = hub3
            .mgr
            .comms()
            .read_channel(Some("owner"), &ch.id, false, 50)
            .map(|(_, m)| m)
            .unwrap_or_default();
        let (sessions, _) = hub3.mgr.sessions().list_sessions();
        let idle = sessions
            .iter()
            .find(|s| s.id == sess.id)
            .is_some_and(|s| s.status == SessionStatus::Idle);
        msgs.iter().any(|m| m.body == "turn3-after-320-events") && idle
    })
    .await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    let (_, msgs_final) = hub3
        .mgr
        .comms()
        .read_channel(Some("owner"), &ch.id, false, 50)
        .unwrap();
    assert_eq!(
        msgs_final
            .iter()
            .filter(|m| m.body == "turn1-reply")
            .count(),
        1
    );
    assert_eq!(
        msgs_final
            .iter()
            .filter(|m| m.body == "turn2-reply")
            .count(),
        1
    );
    assert_eq!(
        msgs_final
            .iter()
            .filter(|m| m.body == "turn3-after-320-events")
            .count(),
        1,
        "TurnComplete after >256 buffered events must arrive intact without being dropped"
    );
    assert_eq!(count_usage_lines(&hub_data), 3);

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub3.shutdown().await;
}

#[tokio::test]
async fn handle_slot_create_bundle_rejects_dirty_slot_even_when_head_matches() {
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-dirty");
    let worker_repo = tmp.path().join("worker-dirty");
    let worker_state = tmp.path().join("worker-state");
    fs::create_dir_all(&hub_repo).unwrap();

    git_sync(&hub_repo, &["init", "-q", "-b", "trunk"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "c0"]);
    let trunk_before = resolve_hub_ref_rev(&hub_repo, Vcs::Git, "trunk")
        .await
        .unwrap();

    git_sync(
        tmp.path(),
        &[
            "clone",
            "-q",
            hub_repo.to_str().unwrap(),
            worker_repo.to_str().unwrap(),
        ],
    );
    git_sync(&worker_repo, &["remote", "remove", "origin"]);

    let repo_key = RepoKey::parse("dirty-land").unwrap();
    let hub = LiveHub::start(&hub_repo, repo_key.clone()).await;
    let (tok, _) = hub
        .hub
        .create_enrollment_token(Some("dirty-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(&worker_state, &tok, "dirty-worker".into(), vec![], false)
        .await
        .unwrap();
    link_worker_repo(
        &worker_state,
        repo_key.clone(),
        &worker_repo,
        1,
        Some("trunk".into()),
    )
    .unwrap();

    let mock_pi = write_mock_pi_driver(
        tmp.path(),
        r#"import json, os, subprocess, sys

for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    msg = json.loads(line)
    req_id = msg.get("id", "req")
    mtype = msg.get("type")
    if mtype == "get_state":
        print(json.dumps({"id": req_id, "type": "response", "command": "get_state", "success": True, "data": {}}), flush=True)
    elif mtype == "prompt":
        print(json.dumps({"id": req_id, "type": "response", "command": "prompt", "success": True, "data": {}}), flush=True)
        with open("committed.txt", "w") as f:
            f.write("committed change\n")
        env = dict(os.environ)
        env.update({
            "GIT_AUTHOR_NAME": "Worker",
            "GIT_AUTHOR_EMAIL": "worker@example.com",
            "GIT_COMMITTER_NAME": "Worker",
            "GIT_COMMITTER_EMAIL": "worker@example.com",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
        })
        subprocess.run(["git", "add", "committed.txt"], check=True, env=env)
        subprocess.run(["git", "commit", "-q", "-m", "worker commit"], check=True, env=env)
        print(json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "committed"}}), flush=True)
        print(json.dumps({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop", "usage": {"input": 5, "output": 5, "totalTokens": 10}}}), flush=True)
        print(json.dumps({"type": "agent_settled"}), flush=True)
"#,
    );

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state);
    worker_opts.launch_config = mock_pi;
    worker_opts.reconnect_base = Duration::from_millis(50);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        hub.hub
            .list_nodes()
            .await
            .unwrap_or_default()
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    let ch = hub
        .mgr
        .comms()
        .open_channel(
            "owner",
            &hub_repo,
            OpenChannelOpts {
                name: Some("dirty-ch".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .channel;

    let sess = hub
        .mgr
        .sessions()
        .start_pooled(
            StartSessionOpts {
                driver: "pi".into(),
                cwd: hub_repo.display().to_string(),
                model: Some("demo/test".into()),
                guest: None,
                channel: Some(ch.id.clone()),
                handle: Some("dirty-peer".into()),
                parent_session_id: None,
                role: AgentRole::Peer,
                system_prompt: None,
                workbench_skills: None,
            },
            WorkspaceOptions {
                base_ref: Some("trunk".into()),
                task: Some("dirty land guard".into()),
                node: Some("dirty-worker".into()),
                labels: vec![],
            },
            SessionAdmission::LocalAdmin,
        )
        .await
        .unwrap();

    hub.mgr
        .sessions()
        .prompt(&sess.id, "commit".into())
        .await
        .unwrap();
    wait_until(Duration::from_secs(15), || async {
        let msgs = hub
            .mgr
            .comms()
            .read_channel(Some("owner"), &ch.id, false, 20)
            .map(|(_, m)| m)
            .unwrap_or_default();
        msgs.iter().any(|m| m.body == "committed")
    })
    .await;

    // Stop session cleanly so remote slot transitions to ReadyToLand with cached head_rev!
    hub.mgr.sessions().stop_session(&sess.id).unwrap();
    wait_until(Duration::from_secs(10), || async {
        let snap = hub.mgr.sessions().pool().snapshot_or_empty().unwrap();
        snap.repos.iter().flat_map(|r| r.slots.iter()).any(|s| {
            s.node_id.as_ref() == Some(&node_cfg.node_id)
                && matches!(s.state, SlotState::ReadyToLand { .. })
        })
    })
    .await;

    let snap = hub.mgr.sessions().pool().snapshot_or_empty().unwrap();
    let hub_repo_summary = snap
        .repos
        .iter()
        .find(|r| r.repo_key.as_ref() == Some(&repo_key))
        .unwrap()
        .clone();
    let ready_slot = snap
        .repos
        .iter()
        .flat_map(|r| r.slots.iter())
        .find(|s| s.node_id.as_ref() == Some(&node_cfg.node_id))
        .cloned()
        .unwrap();

    // Now dirty the remote slot's working tree on disk WITHOUT changing HEAD!
    // Hub's cached snapshot still sees `ReadyToLand` at `ready_slot.version`, so Hub will request
    // `SlotCreateBundle`, and the worker MUST call `pool.refresh`, detect `Dirty`, and refuse!
    fs::write(ready_slot.path.join("uncommitted.txt"), "dirty worktree\n").unwrap();

    let land_err = hub
        .hub
        .remote_slot_land(&hub_repo_summary, &ready_slot, ready_slot.version, None)
        .await
        .unwrap_err();
    let land_err_str = format!("{land_err:?}");
    assert!(
        land_err_str.contains("ReadyToLand") || land_err_str.contains("Dirty"),
        "expected worker to reject dirty slot before bundling, got: {land_err_str}"
    );
    let trunk_after = resolve_hub_ref_rev(&hub_repo, Vcs::Git, "trunk")
        .await
        .unwrap();
    assert_eq!(
        trunk_after, trunk_before,
        "Hub trunk must remain unchanged when dirty remote slot is rejected"
    );

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub.shutdown().await;
}

#[tokio::test]
async fn rotate_node_key_handles_interleaved_ping_and_lock_blocks_collision() {
    use crate::node::crypto::{
        encode_hex_32, random_bytes_32, transcript_hub_challenge, JoinToken,
    };
    use crate::node::tls::build_server_config;
    use crate::node::worker_config::{save_node_config, save_node_identity, WorkerNodeConfig};
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use cant_protocol::daemon::{NodeId, NodePolicySummary, WsNodeClientFrame, WsNodeHubFrame};
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;
    use tokio_tungstenite::tungstenite::Message;

    // Part A: `rotate_node_key` must cleanly refuse to run while a live `run_worker` holds `.node.lock`!
    let tmp = tempfile::tempdir().unwrap();
    let hub_repo = tmp.path().join("hub-lock");
    let worker_state = tmp.path().join("worker-lock");
    fs::create_dir_all(&hub_repo).unwrap();
    git_sync(&hub_repo, &["init", "-q", "-b", "trunk"]);
    fs::write(hub_repo.join("README.md"), "base\n").unwrap();
    git_sync(&hub_repo, &["add", "README.md"]);
    git_sync(&hub_repo, &["commit", "-q", "-m", "c0"]);

    let repo_key = RepoKey::parse("lock-repo").unwrap();
    let hub = LiveHub::start(&hub_repo, repo_key).await;
    let (tok, _) = hub
        .hub
        .create_enrollment_token(Some("lock-worker".into()), Some(300), vec![], false)
        .await
        .unwrap();
    let node_cfg = join_hub(&worker_state, &tok, "lock-worker".into(), vec![], false)
        .await
        .unwrap();

    let worker_shutdown = CancellationToken::new();
    let mut worker_opts = WorkerRunOptions::new(worker_state.clone());
    worker_opts.reconnect_base = Duration::from_millis(50);
    let worker_task = tokio::spawn(run_worker(worker_opts, worker_shutdown.clone()));

    wait_until(Duration::from_secs(10), || async {
        hub.hub
            .list_nodes()
            .await
            .unwrap_or_default()
            .iter()
            .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online)
    })
    .await;

    let lock_err = rotate_node_key(&worker_state).await.unwrap_err();
    assert!(
        lock_err.contains("locked by another"),
        "expected advisory lock refusal while worker is running, got: {lock_err}"
    );
    // Worker must still be Online (not kicked by the refused rotate-key call!).
    assert!(hub
        .hub
        .list_nodes()
        .await
        .unwrap()
        .iter()
        .any(|n| n.id == node_cfg.node_id && n.status == NodeHealth::Online));

    worker_shutdown.cancel();
    let _ = worker_task.await;
    hub.shutdown().await;

    // Part B: Interleaved Hub `Ping` + unrelated `ControlResponse` frames between `RotateKey`
    // and `ControlResponse { call_id: "rotate_key", ok: true }` must be handled seamlessly!
    let mock_tls_dir = tmp.path().join("mock-tls");
    let tls_mat =
        load_or_generate_hub_cert(&mock_tls_dir, &["127.0.0.1".into(), "localhost".into()])
            .unwrap();
    let server_tls = build_server_config(&tls_mat, true).unwrap();
    let acceptor = TlsAcceptor::from(server_tls);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();

    let hub_kp = HybridKeypair::generate().unwrap();
    let node_kp = HybridKeypair::generate().unwrap();
    let mock_state = tmp.path().join("mock-rotate-state");
    fs::create_dir_all(&mock_state).unwrap();
    save_node_identity(&mock_state, &node_kp).unwrap();
    let dummy_token = JoinToken::from_parts(
        format!("wss://127.0.0.1:{}/v2/node", mock_addr.port()),
        hub_kp.public_key(),
        &tls_mat.fingerprint_sha256,
        &random_bytes_32().unwrap(),
    )
    .unwrap();
    let cfg = WorkerNodeConfig::from_join_token(
        &dummy_token,
        node_kp.node_id(),
        "ping-worker".into(),
        vec![],
        true,
        false,
    )
    .unwrap();
    save_node_config(&mock_state, &cfg).unwrap();

    let tls_fp = tls_mat.fingerprint_sha256;
    let hub_id = hub_kp.hub_id();
    let expected_node_id: NodeId = node_kp.node_id();
    let server_task = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = acceptor.accept(tcp).await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tls).await.unwrap();

        // 1. Read Hello
        let Message::Text(hello_txt) = ws.next().await.unwrap().unwrap() else {
            panic!("expected Hello");
        };
        let WsNodeClientFrame::Hello {
            node_id,
            client_nonce,
            ..
        } = serde_json::from_str(&hello_txt).unwrap()
        else {
            panic!("expected Hello frame");
        };
        assert_eq!(node_id, expected_node_id);
        let client_nonce_bytes: [u8; 32] = URL_SAFE_NO_PAD
            .decode(client_nonce.as_bytes())
            .unwrap()
            .try_into()
            .unwrap();
        let hub_nonce = random_bytes_32().unwrap();
        let conn_id = "conn_ping_test".to_owned();
        let t_ch = transcript_hub_challenge(
            &hub_id,
            &node_id,
            &tls_fp,
            &client_nonce_bytes,
            &hub_nonce,
            &conn_id,
        );
        let hub_sig = hub_kp.sign(&t_ch).unwrap();
        ws.send(Message::Text(
            serde_json::to_string(&WsNodeHubFrame::Challenge {
                hub_id: hub_id.clone(),
                hub_nonce: URL_SAFE_NO_PAD.encode(hub_nonce),
                conn_id,
                hub_ed25519_sig: URL_SAFE_NO_PAD.encode(&hub_sig.ed25519_sig),
                hub_mldsa65_sig: URL_SAFE_NO_PAD.encode(&hub_sig.mldsa65_sig),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        // 2. Read Authenticate -> send Ready
        let Message::Text(auth_txt) = ws.next().await.unwrap().unwrap() else {
            panic!("expected Authenticate");
        };
        assert!(matches!(
            serde_json::from_str::<WsNodeClientFrame>(&auth_txt).unwrap(),
            WsNodeClientFrame::Authenticate { .. }
        ));
        ws.send(Message::Text(
            serde_json::to_string(&WsNodeHubFrame::Ready {
                epoch: "ep-1".into(),
                hub_time_ms: 1,
                policy: NodePolicySummary {
                    allowed_repos: vec![],
                    allow_private_rooms: false,
                    max_concurrent_sessions: None,
                },
                reconcile: vec![],
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        // 3. Read RotateKey -> send 2 interleaved Pings + unrelated ControlResponse BEFORE ack!
        let Message::Text(rot_txt) = ws.next().await.unwrap().unwrap() else {
            panic!("expected RotateKey");
        };
        assert!(matches!(
            serde_json::from_str::<WsNodeClientFrame>(&rot_txt).unwrap(),
            WsNodeClientFrame::RotateKey { .. }
        ));

        for ts in [101u64, 202u64] {
            ws.send(Message::Text(
                serde_json::to_string(&WsNodeHubFrame::Ping { ts_ms: ts })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let Message::Text(pong_txt) = ws.next().await.unwrap().unwrap() else {
                panic!("expected Pong");
            };
            assert!(matches!(
                serde_json::from_str::<WsNodeClientFrame>(&pong_txt).unwrap(),
                WsNodeClientFrame::Pong { ts_ms } if ts_ms == ts
            ));
        }

        ws.send(Message::Text(
            serde_json::to_string(&WsNodeHubFrame::ControlResponse {
                call_id: "unrelated_call".into(),
                ok: false,
                value: None,
                error: Some("ignore me".into()),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        ws.send(Message::Text(
            serde_json::to_string(&WsNodeHubFrame::ControlResponse {
                call_id: "rotate_key".into(),
                ok: true,
                value: None,
                error: None,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let _ = encode_hex_32(&tls_fp);
    });

    let new_ver = rotate_node_key(&mock_state).await.unwrap();
    assert_eq!(new_ver, 2);
    server_task.await.unwrap();
    let updated_cfg = load_node_config(&mock_state).unwrap();
    assert_eq!(updated_cfg.key_version, 2);
}
