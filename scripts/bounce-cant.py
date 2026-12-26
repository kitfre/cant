#!/usr/bin/env python3
"""Guarded drain, upgrade-cant.py handoff, daemon bounce, and wake-on-error helper.

Linux, Python 3.11+. Designed to run inside a detached systemd user unit so the
replacement Cant daemon survives outside the caller's cgroup. On any failure or
early exit, notifies `--notify-session` (best-effort) so a waiting steward is
never left silently idle or hibernated.
"""
import argparse
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import select
import shutil
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time

LEGACY_PREVIOUS = {
    "cant-janet-runner-previous",
    "cant-janet-runner-previous-2",
    "cant-janet-runner-previous-3",
    "cant-janet-runner-previous-4",
}


def sha(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def peer_pid(sock_path: Path, exe: Path | None = None) -> int:
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(15)
        s.connect(str(sock_path))
        pid, uid, _ = struct.unpack("iII", s.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        if uid != os.getuid():
            raise RuntimeError(f"socket peer uid {uid} != {os.getuid()}")
        if exe is not None and not exe.samefile(f"/proc/{pid}/exe"):
            raise RuntimeError(f"socket peer pid {pid} does not match {exe}")
        return pid


def rpc(sock_path: Path, expected_pid: int | None, kind: str, **values):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(15)
        s.connect(str(sock_path))
        pid, uid, _ = struct.unpack("iII", s.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        if uid != os.getuid():
            raise RuntimeError(f"socket peer uid {uid} != {os.getuid()}")
        if expected_pid is not None and pid != expected_pid:
            raise RuntimeError(f"socket peer pid {pid} != expected {expected_pid}")
        s.sendall((json.dumps(dict(type=kind, **values)) + "\n").encode())
        with s.makefile("rb") as f:
            line = f.readline()
        if not line:
            raise RuntimeError(f"empty reply for {kind}")
        result = json.loads(line)
        if result.get("type") == "error":
            raise RuntimeError(f"{kind}: {result.get('message', 'error')}")
        return result


def ro_db(data_dir: Path, *, immutable: bool = False):
    query = "mode=ro&immutable=1" if immutable else "mode=ro"
    return sqlite3.connect((data_dir / "cant.db").as_uri() + "?" + query, uri=True)


def check_bins(bin_dir: Path, expected: dict[str, str], *, allow_legacy: bool):
    for name, digest in expected.items():
        if sha(bin_dir / name) != digest:
            raise RuntimeError(f"binary digest mismatch for {name}")
    found_prev = {p.name for p in bin_dir.glob("cant-janet-runner-previous*")}
    expected_prev = set(expected) & LEGACY_PREVIOUS
    if not allow_legacy and found_prev:
        raise RuntimeError(f"stale legacy runners remain: {sorted(found_prev)}")
    if allow_legacy and found_prev != expected_prev:
        raise RuntimeError(f"unexpected legacy runners: {sorted(found_prev)} != {sorted(expected_prev)}")


def check_db_integrity(data_dir: Path, *, immutable: bool = False):
    with closing(ro_db(data_dir, immutable=immutable)) as c:
        version, = c.execute("PRAGMA user_version").fetchone()
        if version != 29:
            raise RuntimeError(f"unexpected schema version {version}")
        if c.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise RuntimeError("database quick_check failed")
        if c.execute("PRAGMA foreign_key_check").fetchall():
            raise RuntimeError("database foreign_key_check failed")


def interruptions(data_dir: Path, *, immutable: bool = False):
    with closing(ro_db(data_dir, immutable=immutable)) as c:
        return set(c.execute(
            "SELECT id, interrupted_turn_seq FROM sessions "
            "WHERE status='interrupted' OR interrupted_turn_seq IS NOT NULL"
        ))


def session_pins_and_routes(data_dir: Path, *, immutable: bool = False):
    with closing(ro_db(data_dir, immutable=immutable)) as c:
        pins = dict(c.execute("SELECT id, repl_guest FROM sessions"))
        routes = set(c.execute("SELECT channel_id, guest FROM backend_policy"))
        return pins, routes


def marker(data_dir: Path):
    with closing(ro_db(data_dir)) as c:
        return c.execute(
            "SELECT id, status, next_turn_seq, interrupted_turn_seq FROM sessions ORDER BY id"
        ).fetchall()


def is_quiet(sock_path: Path, pid: int, data_dir: Path, notify_sid: str | None) -> bool:
    sessions = rpc(sock_path, pid, "list_sessions")
    with closing(ro_db(data_dir)) as c:
        if c.execute("SELECT 1 FROM coordination WHERE wake_eligible=1 LIMIT 1").fetchone():
            return False
        if c.execute("SELECT 1 FROM sessions WHERE in_flight_turn_seq IS NOT NULL LIMIT 1").fetchone():
            return False
        if c.execute(
            "SELECT 1 FROM repl_checkpoints r JOIN sessions s ON s.id=r.owner "
            "WHERE r.phase!='clean' AND s.status!='stopped' LIMIT 1"
        ).fetchone():
            return False
    states = {s["id"]: s["status"] for s in sessions["sessions"] if s["status"] != "stopped"}
    if notify_sid and states.get(notify_sid) not in ("idle", "hibernated"):
        return False
    if not set(states.values()) <= {"idle", "hibernated", "interrupted", "error"}:
        return False
    if sessions.get("pending_permissions"):
        return False
    jobs = rpc(sock_path, pid, "list_jobs").get("jobs", [])
    if any(j.get("status") in ("running", "queued", "starting") for j in jobs):
        return False
    return True


def acquire_lock(fh, timeout_secs: float):
    end = time.monotonic() + timeout_secs
    while True:
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            if time.monotonic() >= end:
                raise RuntimeError(f"lock timeout on {fh.name}")
            time.sleep(0.1)


def run_upgrade(args, data_dir: Path, extra: list[str]):
    if sha(args.manifest) != args.expect_manifest:
        raise RuntimeError("manifest digest changed")
    if args.expect_upgrade_script and sha(args.upgrade_script) != args.expect_upgrade_script:
        raise RuntimeError("upgrade script digest changed")
    cmd = [
        sys.executable, "-I", "-B", str(args.upgrade_script),
        "--bin-dir", str(args.bin_dir),
        "--candidate-bin", str(args.candidate_bin),
        "--data-dir", str(data_dir),
        "--manifest", str(args.manifest),
        "--expect-manifest", args.expect_manifest,
        *extra,
    ]
    res = subprocess.run(
        cmd,
        cwd=str(args.manifest.parent),
        env=dict(PATH="/usr/bin:/bin", HOME=str(Path.home()), TMPDIR=tempfile.gettempdir()),
        capture_output=True, text=True, timeout=None if extra else 360,
    )
    if res.returncode != 0:
        detail = (res.stderr or res.stdout).strip()
        raise RuntimeError(f"upgrade-cant.py failed ({res.returncode}): {detail}")
    print(res.stdout.strip(), flush=True)


def launch_daemon(exe: Path, config: Path, sock_path: Path, data_dir: Path, daemon_log: Path):
    env = {
        k: v for k, v in os.environ.items()
        if not k.startswith(("CANT_", "INVOCATION_ID", "NOTIFY_SOCKET", "WATCHDOG_"))
    }
    env.update(CANT_CONFIG=str(config), CANT_SOCKET=str(sock_path), CANT_DATA_DIR=str(data_dir))
    with daemon_log.open("ab") as log:
        return subprocess.Popen(
            [str(exe), "--socket", str(sock_path), "daemon"],
            env=env, cwd=str(Path.home()),
            stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
        )


def wait_boot(proc, sock_path: Path, timeout_secs: float = 30.0):
    end = time.monotonic() + timeout_secs
    while time.monotonic() < end:
        if proc.poll() is not None:
            raise RuntimeError(f"daemon exited early ({proc.returncode})")
        if sock_path.exists():
            try:
                reply = rpc(sock_path, proc.pid, "ping")
                if reply.get("type") == "pong":
                    return reply
            except (ConnectionRefusedError, FileNotFoundError, OSError):
                pass
        time.sleep(0.1)
    raise RuntimeError("daemon boot timeout")


def notify_session(sock_path: Path, session_id: str, message: str) -> bool:
    try:
        res = rpc(sock_path, None, "session_prompt", session_id=session_id, prompt=message)
        return res.get("type") == "ok"
    except Exception as err:
        print(f"wake notification failed: {err}", file=sys.stderr, flush=True)
        return False


def check_fresh_discovery(sock_path: Path, pid: int, workdir: Path, queries: list[tuple[str, str]]):
    if not queries:
        return
    with tempfile.TemporaryDirectory(dir=workdir) as cwd:
        key = dict(sessionId="discovery-" + os.urandom(8).hex(), cwd=cwd, language="janet")
        for query, expected_name in queries:
            reply = rpc(sock_path, pid, "repl", key=key,
                        request=dict(op="search", query=query, origin="all", limit=1))
            if reply.get("type") != "repl" or reply.get("isError") or "submissionId" in reply:
                raise RuntimeError(f"fresh discovery failed for {query!r}: {reply}")
            items = reply.get("rawValue", {}).get("items", [])
            if not items or items[0].get("name") != expected_name:
                raise RuntimeError(f"fresh discovery mismatch for {query!r}: {items}")
            print(f"fresh {query} -> {expected_name}", flush=True)


def run_bounce(args) -> str:
    if sha(args.manifest) != args.expect_manifest:
        raise RuntimeError("manifest SHA-256 mismatch")
    if args.expect_upgrade_script and sha(args.upgrade_script) != args.expect_upgrade_script:
        raise RuntimeError("upgrade script SHA-256 mismatch")
    doc = json.loads(args.manifest.read_text())
    old_bins, new_bins = doc["installed"], doc["candidate"]
    exe = args.bin_dir / "cant"
    config_sha = sha(args.config)

    check_bins(args.bin_dir, old_bins, allow_legacy=True)
    check_db_integrity(args.data_dir)
    old_pid = peer_pid(args.socket, exe=None if args.skip_exe_check else exe)
    rpc(args.socket, old_pid, "ping")

    # Preflight on a read-only sqlite3.backup() snapshot
    with tempfile.TemporaryDirectory(dir=args.manifest.parent) as tmp:
        snap = Path(tmp)
        with closing(ro_db(args.data_dir)) as src, closing(sqlite3.connect(snap / "cant.db")) as dst:
            src.backup(dst)
        (snap / "cant.db.lock").touch(mode=0o600)
        for name in ("janet.key",):
            if (args.data_dir / name).exists():
                shutil.copy2(args.data_dir / name, snap / name)
        if (args.data_dir / "checkpoints").exists():
            shutil.copytree(args.data_dir / "checkpoints", snap / "checkpoints", symlinks=True)
        run_upgrade(args, snap, [])

    if args.precheck_only:
        return f"Precheck passed against pid {old_pid}; no installation performed."

    if args.backup is None:
        raise RuntimeError("--backup is required unless --precheck-only is set")
    if args.backup.exists():
        raise RuntimeError(f"backup path already exists: {args.backup}")
    if not args.backup.parent.is_dir():
        raise RuntimeError(f"backup parent directory missing: {args.backup.parent}")
    cfg_backup = args.backup.parent / (args.backup.name + ".config.json")
    if cfg_backup.exists():
        raise RuntimeError(f"config backup path already exists: {cfg_backup}")

    print(f"waiting for {args.quiet_secs}s quiet window (pid {old_pid})...", flush=True)
    stable = 0
    stamp = None
    deadline = time.monotonic() + args.wait_secs
    while time.monotonic() < deadline:
        current = marker(args.data_dir) if is_quiet(args.socket, old_pid, args.data_dir, args.notify_session) else None
        stable = stable + 1 if current is not None and stamp == current else 0
        stamp = current
        if stable >= args.quiet_secs:
            break
        time.sleep(1)
    else:
        raise RuntimeError("timed out waiting for quiet sessions/jobs before drain")

    before_interrupt = interruptions(args.data_dir)
    before_pins, before_routes = session_pins_and_routes(args.data_dir)

    sock_lock_path = Path(str(args.socket) + ".lock")
    cfg_lock_path = args.config.with_suffix(".lock")
    for lp in (sock_lock_path, cfg_lock_path):
        lp.touch(mode=0o600, exist_ok=True)

    def proc_stat_fields(pid: int) -> list[str]:
        # rsplit(')', 1) safely handles process comm names containing spaces or ')'.
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()

    daemon_log = args.daemon_log or (args.backup.parent / "daemon.log")
    old_start = proc_stat_fields(old_pid)[19]
    pidfd = os.pidfd_open(old_pid) if hasattr(os, "pidfd_open") else None
    try:
        with sock_lock_path.open("r+") as lk, cfg_lock_path.open("r+") as cl:
            acquire_lock(cl, 5)
            if not is_quiet(args.socket, old_pid, args.data_dir, args.notify_session) or marker(args.data_dir) != stamp:
                raise RuntimeError("activity arrived at final pre-drain gate; aborted before shutdown")
            if sha(args.config) != config_sha:
                raise RuntimeError("config changed before drain")

            print("requesting graceful drain_shutdown...", flush=True)
            resp = rpc(args.socket, old_pid, "drain_shutdown", drain_ms=args.drain_ms)
            if resp.get("type") != "draining":
                raise RuntimeError(f"unexpected drain response: {resp}")

            acquire_lock(lk, (args.drain_ms / 1000.0) + 20.0)
            try:
                if pidfd is not None:
                    poller = select.poll()
                    poller.register(pidfd, select.POLLIN)
                    if not poller.poll(10_000):
                        raise RuntimeError(f"old daemon pid {old_pid} did not exit after drain")
                else:
                    end = time.monotonic() + 10.0
                    while time.monotonic() < end:
                        try:
                            cur = proc_stat_fields(old_pid)
                            if cur[0] == "Z" or cur[19] != old_start:
                                break
                        except FileNotFoundError:
                            break
                        time.sleep(0.05)
                    else:
                        raise RuntimeError(f"old daemon pid {old_pid} did not exit after drain")
                if args.socket.exists():
                    raise RuntimeError("socket still exists after daemon exit")
                for ext in ("-wal", "-journal"):
                    side = args.data_dir / ("cant.db" + ext)
                    if side.exists() and side.stat().st_size != 0:
                        raise RuntimeError(f"nonempty {side.name} after drain")
                check_db_integrity(args.data_dir, immutable=True)

                def restore_old_if_intact(reason: Exception):
                    # Never start a mixed or partially swapped binary set.
                    if list(args.bin_dir.glob(".cant-upgrade-*")):
                        raise RuntimeError(
                            f"upgrade failed with retained staging; keeping daemon stopped for manual recovery: {reason}"
                        ) from reason
                    try:
                        check_bins(args.bin_dir, old_bins, allow_legacy=True)
                    except Exception as bin_err:
                        raise RuntimeError(
                            f"upgrade failed and installed binaries are not intact ({bin_err}); "
                            f"keeping daemon stopped for manual recovery: {reason}"
                        ) from reason
                    print(f"post-drain abort ({reason}); restarting verified unchanged daemon...", flush=True)
                    fcntl.flock(cl, fcntl.LOCK_UN)
                    fcntl.flock(lk, fcntl.LOCK_UN)
                    proc = launch_daemon(exe, args.config, args.socket, args.data_dir, daemon_log)
                    wait_boot(proc, args.socket)
                    raise RuntimeError(
                        f"upgrade declined after drain (old daemon restored as pid {proc.pid}): {reason}"
                    ) from reason

                try:
                    if interruptions(args.data_dir, immutable=True) > before_interrupt:
                        raise RuntimeError("new session interruption recorded during drain")
                    shutil.copy2(args.config, cfg_backup)
                    run_upgrade(args, args.data_dir, [])
                    run_upgrade(args, args.data_dir, ["--apply", "--backup", str(args.backup)])
                    check_bins(args.bin_dir, new_bins, allow_legacy=False)
                except Exception as up_err:
                    restore_old_if_intact(up_err)
            finally:
                try:
                    fcntl.flock(lk, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    fcntl.flock(cl, fcntl.LOCK_UN)
                except OSError:
                    pass
    finally:
        if pidfd is not None:
            os.close(pidfd)

    proc = launch_daemon(exe, args.config, args.socket, args.data_dir, daemon_log)
    wait_boot(proc, args.socket)
    if not args.skip_exe_check and sha(Path(f"/proc/{proc.pid}/exe")) != new_bins["cant"]:
        raise RuntimeError(f"new daemon pid {proc.pid} exe digest mismatch")
    if sha(args.config) != config_sha:
        raise RuntimeError("config changed during bounce")
    check_bins(args.bin_dir, new_bins, allow_legacy=False)
    check_bins(args.backup / "bin", old_bins, allow_legacy=True)
    check_db_integrity(args.data_dir)
    after_pins, after_routes = session_pins_and_routes(args.data_dir)
    if after_routes != before_routes or not (before_pins.items() <= after_pins.items()):
        raise RuntimeError("session pins or backend routes changed during bounce")
    if interruptions(args.data_dir) > before_interrupt:
        raise RuntimeError("new session interruption after boot")

    queries = []
    for item in args.check_discovery:
        q, _, expected = item.partition("=")
        queries.append((q, expected or q))
    check_fresh_discovery(args.socket, proc.pid, args.manifest.parent, queries)

    return (
        f"Graceful bounce complete: new pid {proc.pid}, candidate cant {new_bins['cant'][:12]}, "
        f"{len(new_bins)} binaries installed (zero legacy previous*), backup at {args.backup}, "
        f"{len(before_pins)} session pins & {len(before_routes)} routes preserved."
    )


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--bin-dir", required=True, type=Path)
    parser.add_argument("--candidate-bin", required=True, type=Path)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--expect-manifest", required=True)
    parser.add_argument("--upgrade-script", type=Path, default=Path(__file__).with_name("upgrade-cant.py"))
    parser.add_argument("--expect-upgrade-script")
    parser.add_argument("--backup", type=Path)
    parser.add_argument("--daemon-log", type=Path)
    parser.add_argument("--notify-session")
    parser.add_argument("--notify-prefix", default="[coordination #cant] Cant bounce:")
    parser.add_argument("--quiet-secs", type=int, default=15)
    parser.add_argument("--wait-secs", type=int, default=480)
    parser.add_argument("--drain-ms", type=int, default=300000)
    parser.add_argument("--precheck-only", action="store_true")
    parser.add_argument("--skip-exe-check", action="store_true")
    parser.add_argument("--check-discovery", action="append", default=[])
    return parser.parse_args(argv)


def _extract_raw_flag(argv: list[str], name: str) -> str | None:
    prefix = name + "="
    for i, tok in enumerate(argv):
        if tok == name and i + 1 < len(argv):
            return argv[i + 1]
        if tok.startswith(prefix):
            return tok[len(prefix):]
    return None


def main(argv=None) -> int:
    os.umask(0o077)
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    args = None
    notified = False
    try:
        args = parse_args(raw_argv)
        outcome = run_bounce(args)
        print(outcome, flush=True)
        if args.notify_session and not args.precheck_only:
            notified = notify_session(args.socket, args.notify_session, f"{args.notify_prefix} {outcome}")
        return 0
    except BaseException as err:
        if isinstance(err, SystemExit) and err.code == 0:
            return 0
        prefix = args.notify_prefix if args else (_extract_raw_flag(raw_argv, "--notify-prefix") or "[coordination #cant] Cant bounce:")
        precheck_only = args.precheck_only if args else ("--precheck-only" in raw_argv)
        notify_sid = args.notify_session if args else _extract_raw_flag(raw_argv, "--notify-session")
        sock_val = args.socket if args else (_extract_raw_flag(raw_argv, "--socket") and Path(_extract_raw_flag(raw_argv, "--socket")))
        msg = f"{prefix} BLOCKED ({type(err).__name__}: {err})"
        print(msg, file=sys.stderr, flush=True)
        if notify_sid and sock_val and not precheck_only and not notified:
            notified = notify_session(sock_val, notify_sid, msg)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
