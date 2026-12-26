#!/usr/bin/env python3
"""Unit tests for scripts/bounce-cant.py using synthetic sockets and fake daemons."""
from contextlib import closing
import importlib.util
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("bounce-cant.py")
UPGRADE_SCRIPT = Path(__file__).with_name("upgrade-cant.py")
spec = importlib.util.spec_from_file_location("bounce_cant", SCRIPT)
bc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bc)


FAKE_DAEMON = r'''#!/usr/bin/python3 -I
import json, os, socket, sys
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("cant 0.1.0")
    raise SystemExit(0)

sock_path = Path(args[args.index("--socket") + 1])
log_path = Path(os.environ["CANT_DATA_DIR"]) / "prompts.jsonl"
mode = os.environ.get("FAKE_MODE", "ok")
sock = socket.socket(socket.AF_UNIX)
if sock_path.exists():
    sock_path.unlink()
sock.bind(str(sock_path))
sock.listen(16)
lock_path = Path(str(sock_path) + ".lock")
lock_fh = lock_path.open("w")
import fcntl
fcntl.flock(lock_fh, fcntl.LOCK_EX)

while True:
    conn, _ = sock.accept()
    with conn:
        line = conn.makefile("rb").readline()
        if not line:
            continue
        req = json.loads(line)
        t = req["type"]
        if t == "ping":
            resp = {"type": "pong", "languages": ["janet"]}
        elif t == "list_sessions":
            st = "running" if mode == "busy" else "idle"
            resp = {"type": "sessions", "sessions": [{"id": "sess_steward", "status": st}], "pending_permissions": []}
        elif t == "list_jobs":
            resp = {"type": "jobs", "jobs": []}
        elif t == "session_prompt":
            with log_path.open("a") as f:
                f.write(json.dumps(req) + "\n")
            resp = {"type": "ok"}
        elif t == "repl":
            q = req["request"]["query"]
            resp = {"type": "repl", "isError": False, "generation": 1, "workspaceId": "ws-1",
                    "rawValue": {"items": [{"name": q, "provenance": "capability-catalog"}]}}
        elif t == "drain_shutdown":
            resp = {"type": "draining", "total": 0, "queued": 0, "remaining_ms": 300000, "sessions": []}
            conn.sendall((json.dumps(resp) + "\n").encode())
            sock.close()
            sock_path.unlink()
            fcntl.flock(lock_fh, fcntl.LOCK_UN)
            raise SystemExit(0)
        else:
            resp = {"type": "error", "message": f"unknown {t}"}
        conn.sendall((json.dumps(resp) + "\n").encode())
'''


class BounceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.bin = self.tmp / "bin"
        self.cand = self.tmp / "cand"
        self.data = self.tmp / "data"
        self.backup = self.tmp / "backup"
        self.sock = self.tmp / "cant.sock"
        self.cfg = self.tmp / "config.json"
        self.manifest = self.tmp / "manifest.json"
        for d in (self.bin, self.cand, self.data):
            d.mkdir(mode=0o700)
        self.cfg.write_text('{"language":"janet"}\n')
        self.cfg.chmod(0o600)

        for name in ("cant", "cant-janet-runner", "cant-monty-runner", "cant-psychoscript-runner",
                     "cant-janet-runner-previous"):
            (self.bin / name).write_text(FAKE_DAEMON if name == "cant" else f"old-{name}\n")
            (self.bin / name).chmod(0o700)
        for name in ("cant", "cant-janet-runner", "cant-monty-runner", "cant-psychoscript-runner"):
            (self.cand / name).write_text(
                (FAKE_DAEMON + "# new\n") if name == "cant" else f"new-{name}\n"
            )
            (self.cand / name).chmod(0o700)

        self.write_manifest()
        self.init_db()
        self.procs = []

    def tearDown(self):
        for p in self.procs:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()

    def write_manifest(self):
        old = {p.name: bc.sha(p) for p in self.bin.iterdir()}
        new = {p.name: bc.sha(p) for p in self.cand.iterdir()}
        self.manifest.write_text(json.dumps({"installed": old, "candidate": new}, sort_keys=True))
        self.manifest_sha = bc.sha(self.manifest)

    def init_db(self):
        (self.data / "cant.db.lock").touch(mode=0o600)
        (self.data / "janet.key").write_bytes(b"k" * 32)
        (self.data / "checkpoints").mkdir(mode=0o700)
        with closing(sqlite3.connect(self.data / "cant.db")) as db:
            db.execute("PRAGMA user_version = 29")
            db.execute("CREATE TABLE repl_checkpoints(owner TEXT, phase TEXT)")
            db.execute("CREATE TABLE sessions(id TEXT, status TEXT, repl_guest TEXT, next_turn_seq INT, interrupted_turn_seq INT, in_flight_turn_seq INT)")
            db.execute("CREATE TABLE backend_policy(channel_id TEXT, guest TEXT)")
            db.execute("CREATE TABLE coordination(wake_eligible INT)")
            db.execute("INSERT INTO sessions VALUES ('sess_steward','idle','janet',1,NULL,NULL)")
            db.execute("INSERT INTO repl_checkpoints VALUES ('sess_steward','clean')")
            db.execute("INSERT INTO backend_policy VALUES (NULL,'janet')")
            db.commit()

    def start_fake_daemon(self, mode="ok"):
        env = dict(os.environ, CANT_DATA_DIR=str(self.data), FAKE_MODE=mode)
        p = subprocess.Popen([str(self.bin / "cant"), "--socket", str(self.sock), "daemon"],
                             env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.procs.append(p)
        bc.wait_boot(p, self.sock, timeout_secs=10)
        return p

    def base_argv(self, **overrides):
        opts = dict(
            bin_dir=str(self.bin),
            candidate_bin=str(self.cand),
            data_dir=str(self.data),
            config=str(self.cfg),
            socket=str(self.sock),
            manifest=str(self.manifest),
            expect_manifest=self.manifest_sha,
            upgrade_script=str(UPGRADE_SCRIPT),
            backup=str(self.backup),
            notify_session="sess_steward",
            quiet_secs="1",
            wait_secs="3",
            drain_ms="10000",
        )
        opts.update(overrides)
        argv = []
        for k, v in opts.items():
            argv.extend(["--" + k.replace("_", "-"), v])
        argv.append("--skip-exe-check")
        return argv

    def read_prompts(self):
        p = self.data / "prompts.jsonl"
        if not p.exists():
            return []
        return [json.loads(line)["prompt"] for line in p.read_text().splitlines() if line.strip()]

    def test_happy_path_bounces_cleans_legacy_and_notifies(self):
        self.start_fake_daemon()
        argv = self.base_argv() + ["--check-discovery", "modules/save=modules/save"]
        rc = bc.main(argv)
        self.assertEqual(rc, 0)
        self.assertFalse((self.bin / "cant-janet-runner-previous").exists())
        self.assertTrue((self.backup / "bin" / "cant-janet-runner-previous").is_file())
        prompts = self.read_prompts()
        self.assertEqual(len(prompts), 1)
        self.assertIn("Graceful bounce complete", prompts[0])
        # Shut down the newly launched fake daemon cleanly.
        bc.rpc(self.sock, None, "drain_shutdown", drain_ms=5000)

    def test_wake_on_manifest_mismatch_never_leaves_steward_idle(self):
        self.start_fake_daemon()
        rc = bc.main(self.base_argv(expect_manifest="0" * 64))
        self.assertEqual(rc, 1)
        prompts = self.read_prompts()
        self.assertEqual(len(prompts), 1)
        self.assertIn("BLOCKED", prompts[0])
        self.assertIn("manifest SHA-256 mismatch", prompts[0])

    def test_wake_on_busy_quiet_timeout_without_touching_daemon(self):
        self.start_fake_daemon(mode="busy")
        rc = bc.main(self.base_argv(wait_secs="2"))
        self.assertEqual(rc, 1)
        prompts = self.read_prompts()
        self.assertEqual(len(prompts), 1)
        self.assertIn("BLOCKED", prompts[0])
        self.assertIn("quiet", prompts[0])
        self.assertTrue((self.bin / "cant-janet-runner-previous").exists())

    def test_wake_on_post_boot_failure(self):
        self.start_fake_daemon()
        with patch.object(bc, "check_fresh_discovery", side_effect=RuntimeError("synthetic post-boot fail")):
            rc = bc.main(self.base_argv())
        self.assertEqual(rc, 1)
        prompts = self.read_prompts()
        self.assertEqual(len(prompts), 1)
        self.assertIn("BLOCKED", prompts[0])
        self.assertIn("synthetic post-boot fail", prompts[0])
        bc.rpc(self.sock, None, "drain_shutdown", drain_ms=5000)

    def test_upgrade_declined_restores_old_daemon_and_wakes_steward(self):
        self.start_fake_daemon()
        calls = {"n": 0}
        real_run_upgrade = bc.run_upgrade

        def fail_on_apply(args, data_dir, extra):
            calls["n"] += 1
            if "--apply" in extra:
                raise RuntimeError("synthetic apply decline")
            return real_run_upgrade(args, data_dir, extra)

        with patch.object(bc, "run_upgrade", side_effect=fail_on_apply):
            rc = bc.main(self.base_argv())
        self.assertEqual(rc, 1)
        self.assertTrue((self.bin / "cant-janet-runner-previous").exists())
        prompts = self.read_prompts()
        self.assertEqual(len(prompts), 1)
        self.assertIn("upgrade declined after drain", prompts[0])
        bc.rpc(self.sock, None, "drain_shutdown", drain_ms=5000)

    def test_wake_on_cli_arg_parse_error(self):
        self.start_fake_daemon()
        rc = bc.main(["--socket", str(self.sock), "--notify-session", "sess_steward", "--bogus-flag"])
        self.assertEqual(rc, 1)
        prompts = self.read_prompts()
        self.assertEqual(len(prompts), 1)
        self.assertIn("BLOCKED", prompts[0])

    def test_mixed_binaries_after_failed_upgrade_keeps_daemon_stopped(self):
        self.start_fake_daemon()
        real_run_upgrade = bc.run_upgrade

        def corrupt_on_apply(args, data_dir, extra):
            if "--apply" in extra:
                (self.bin / "cant-janet-runner").write_text("corrupted-mixed\n")
                raise RuntimeError("partial swap")
            return real_run_upgrade(args, data_dir, extra)

        with patch.object(bc, "run_upgrade", side_effect=corrupt_on_apply):
            rc = bc.main(self.base_argv())
        self.assertEqual(rc, 1)
        self.assertFalse(self.sock.exists(), "must not restart daemon when binaries are mixed/corrupted")


if __name__ == "__main__":
    unittest.main()
