#!/usr/bin/env python3
"""Atomic live swap into bin-dir with .prev backup, one-shot rollback marker, and cant restart.

Linux, Python 3.11+. Designed for systemd-supervised Cant (`cant.service` with
`Type=notify`, `RestartForceExitStatus=75`, `ExecStartPost=rollback-cant.py --mark-healthy`,
and `OnFailure=cant-rollback.service`), while still working cleanly on standalone daemons.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time

REQUIRED = {"cant", "cant-janet-runner", "cant-monty-runner"}
CANDIDATE = REQUIRED | {"cant-lua-runner", "cant-psychoscript-runner"}
LEGACY_PREVIOUS = (
    "cant-janet-runner-previous",
    "cant-janet-runner-previous-2",
    "cant-janet-runner-previous-3",
    "cant-janet-runner-previous-4",
)
MANAGED = CANDIDATE | set(LEGACY_PREVIOUS)


def require(ok: bool, msg: str):
    if not ok:
        raise ValueError(msg)


def sha(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def check_regular_exec(path: Path) -> str:
    info = path.lstat()
    require(
        stat.S_ISREG(info.st_mode)
        and info.st_nlink == 1
        and info.st_uid == os.geteuid()
        and bool(info.st_mode & 0o100)
        and not (info.st_mode & 0o6022),
        f"unsafe or non-regular executable: {path}",
    )
    return sha(path)


def sync_dir(path: Path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def copy_atomic(src: Path, dst: Path):
    """Copy src to a same-dir temp file, fsync, chmod 0700, and atomically os.replace(tmp, dst)."""
    tmp = dst.parent / f".cant-swap-{dst.name}-{os.getpid()}-{os.urandom(4).hex()}.tmp"
    try:
        with src.open("rb") as fin, tmp.open("xb") as fout:
            shutil.copyfileobj(fin, fout)
            fout.flush()
            os.fchmod(fout.fileno(), 0o700)
            os.fsync(fout.fileno())
        os.replace(tmp, dst)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def write_json_atomic(path: Path, data: dict):
    tmp = path.parent / f".{path.name}.{os.getpid()}.{os.urandom(4).hex()}.tmp"
    raw = (json.dumps(data, indent=2, sort_keys=True) + "\n").encode("utf-8")
    try:
        with tmp.open("xb") as f:
            f.write(raw)
            f.flush()
            os.fchmod(f.fileno(), 0o600)
            os.fsync(f.fileno())
        os.replace(tmp, path)
        sync_dir(path.parent)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def validate_candidate(cand_dir: Path, bin_dir: Path, manifest_path: Path | None, expect_manifest: str | None) -> dict[str, str]:
    require(cand_dir.is_dir() and not cand_dir.is_symlink(), f"invalid candidate dir: {cand_dir}")
    require(bin_dir.is_dir() and not bin_dir.is_symlink(), f"invalid bin dir: {bin_dir}")

    present = {p.name for p in cand_dir.iterdir() if p.name in MANAGED}
    require(REQUIRED <= present <= CANDIDATE, f"unexpected candidate binary set: {sorted(present)}")
    if (bin_dir / "cant-lua-runner").exists():
        require("cant-lua-runner" in present, "cannot drop installed cant-lua-runner")
    if (bin_dir / "cant-psychoscript-runner").exists():
        require("cant-psychoscript-runner" in present, "cannot drop installed cant-psychoscript-runner")

    cand_hashes = {name: check_regular_exec(cand_dir / name) for name in sorted(present)}

    if manifest_path is not None or expect_manifest is not None:
        require(manifest_path is not None and expect_manifest is not None,
                "--manifest and --expect-manifest must be used together")
        raw = manifest_path.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == expect_manifest, "manifest SHA-256 mismatch")
        doc = json.loads(raw)
        expected = doc.get("candidate")
        require(
            isinstance(expected, dict)
            and set(expected) == set(cand_hashes)
            and all(isinstance(v, str) and re.fullmatch("[0-9a-f]{64}", v) for v in expected.values()),
            "invalid candidate section in manifest",
        )
        require(expected == cand_hashes, "candidate binary digests do not match manifest")

    # Smoke-check candidate host + native Janet and optional Lua siblings in an isolated temp dir
    # before touching bin_dir so any host/runner contract skew fails staging.
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        env = {
            "PATH": "/usr/bin:/bin",
            "HOME": tmp,
            "TMPDIR": tmp,
            "LC_ALL": "C",
            "XDG_CONFIG_HOME": str(tmp_path / "config"),
            "XDG_DATA_HOME": str(tmp_path / "data"),
            "XDG_STATE_HOME": str(tmp_path / "state"),
            "XDG_RUNTIME_DIR": str(tmp_path / "run"),
        }
        for sub in ("config/cant", "data/cant", "state/cant", "run"):
            d = tmp_path / sub
            d.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.chmod(d, 0o700)
        res = subprocess.run(
            [str(cand_dir / "cant"), "--version"],
            cwd=tmp,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
        )
        require(res.returncode == 0 and bool(res.stdout.strip()),
                f"candidate smoke check failed ({res.returncode}): {res.stderr.strip()}")

        guests = ["janet"]
        if "cant-lua-runner" in present:
            guests.append("lua")
        for guest in guests:
            (tmp_path / "config/cant/config.json").write_text(json.dumps({"language": guest}))
            sock = tmp_path / "run/smoke.sock"
            daemon = subprocess.Popen(
                [str(cand_dir / "cant"), "--socket", str(sock), "daemon"],
                cwd=tmp,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                deadline = time.monotonic() + 15.0
                ready = False
                while time.monotonic() < deadline:
                    if daemon.poll() is not None:
                        break
                    ping = subprocess.run(
                        [str(cand_dir / "cant"), "--socket", str(sock), "ping"],
                        cwd=tmp,
                        env=env,
                        stdin=subprocess.DEVNULL,
                        capture_output=True,
                        text=True,
                        timeout=5,
                    )
                    if ping.returncode == 0:
                        ready = True
                        break
                    time.sleep(0.05)
                if not ready:
                    daemon.terminate()
                    _, derr = daemon.communicate(timeout=5)
                    raise ValueError(f"candidate daemon failed smoke startup: {derr.strip()}")

                ev = subprocess.run(
                    [
                        str(cand_dir / "cant"),
                        "--socket",
                        str(sock),
                        "repl",
                        "--session",
                        "smoke",
                        "--cwd",
                        tmp,
                        "1 + 1" if guest == "lua" else "(+ 1 1)",
                    ],
                    cwd=tmp,
                    env=env,
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                combined = f"{ev.stdout}\n{ev.stderr}"
                require(
                    ev.returncode == 0
                    and "2" in ev.stdout
                    and "lost" not in combined.lower()
                    and "unavailable" not in combined.lower(),
                    f"candidate {guest} smoke eval failed ({ev.returncode}): {combined.strip()}",
                )
            finally:
                try:
                    subprocess.run(
                        [str(cand_dir / "cant"), "--socket", str(sock), "shutdown"],
                        cwd=tmp,
                        env=env,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=5,
                    )
                except (OSError, subprocess.SubprocessError):
                    pass
                if daemon.poll() is None:
                    daemon.terminate()
                    try:
                        daemon.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        daemon.kill()
                        daemon.wait(timeout=5)
                if daemon.stderr is not None:
                    daemon.stderr.close()
    return cand_hashes


def backup_prev(bin_dir: Path, rollback_dir: Path) -> dict[str, str]:
    rollback_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(rollback_dir, 0o700)
    installed = {p.name: check_regular_exec(p) for p in bin_dir.iterdir() if p.name in MANAGED}
    require(REQUIRED <= set(installed), f"incomplete installed binary set in {bin_dir}: {sorted(installed)}")

    prev_dir = rollback_dir / "prev"
    staging = rollback_dir / f".prev-staging-{os.getpid()}-{os.urandom(4).hex()}"
    old_prev = rollback_dir / f".prev-old-{os.getpid()}-{os.urandom(4).hex()}"
    staging.mkdir(mode=0o700)
    try:
        for name, expected_sha in sorted(installed.items()):
            copy_atomic(bin_dir / name, staging / name)
            require(sha(staging / name) == expected_sha, f"backup digest mismatch for {name}")
        write_json_atomic(staging / "manifest.json", {"binaries": installed})
        sync_dir(staging)
        if prev_dir.exists():
            os.replace(prev_dir, old_prev)
        os.replace(staging, prev_dir)
        sync_dir(rollback_dir)
        if old_prev.exists():
            shutil.rmtree(old_prev, ignore_errors=True)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return installed


def install_and_restart(args) -> dict:
    cand_hashes = validate_candidate(args.candidate_bin, args.bin_dir, args.manifest, args.expect_manifest)
    prev_hashes = backup_prev(args.bin_dir, args.rollback_dir)

    # Arm the one-shot rollback marker BEFORE replacing any binary in bin_dir.
    marker_path = args.rollback_dir / "pending.json"
    marker = {
        "bin_dir": str(args.bin_dir),
        "prev_dir": str(args.rollback_dir / "prev"),
        "swapped_at": int(time.time()),
        "candidate": cand_hashes,
        "previous": prev_hashes,
    }
    write_json_atomic(marker_path, marker)

    # Swap candidate binaries atomically into bin_dir while Cant is running (cant host last).
    # Restore from prev_dir and disarm pending.json if the swap fails partway through.
    swapped: list[str] = []
    try:
        for name in sorted(cand_hashes, key=lambda n: (n == "cant", n)):
            copy_atomic(args.candidate_bin / name, args.bin_dir / name)
            require(sha(args.bin_dir / name) == cand_hashes[name], f"installed digest mismatch for {name}")
            swapped.append(name)

        # Clean up any legacy cant-janet-runner-previous* binaries (already backed up in prev/).
        for legacy in LEGACY_PREVIOUS:
            p = args.bin_dir / legacy
            if p.exists():
                p.unlink()
        sync_dir(args.bin_dir)
    except BaseException:
        prev_dir = args.rollback_dir / "prev"
        for name in sorted(prev_hashes, key=lambda n: (n == "cant", n)):
            src = prev_dir / name
            if src.is_file():
                try:
                    copy_atomic(src, args.bin_dir / name)
                except OSError:
                    pass
        for name in swapped:
            if name not in prev_hashes:
                try:
                    (args.bin_dir / name).unlink(missing_ok=True)
                except OSError:
                    pass
        try:
            sync_dir(args.bin_dir)
        except OSError:
            pass
        marker_path.unlink(missing_ok=True)
        raise

    restarted = False
    if not args.no_restart:
        cmd = [str(args.bin_dir / "cant")]
        if args.socket:
            cmd.extend(["--socket", str(args.socket)])
        cmd.append("restart")
        if args.drain_secs is not None:
            cmd.extend(["--drain", str(args.drain_secs)])
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=args.restart_timeout)
        require(res.returncode == 0, f"cant restart failed ({res.returncode}): {(res.stderr or res.stdout).strip()}")
        restarted = True

        # Verify candidate binaries stayed installed (if systemd failed startup and
        # rollback-cant.py restored .prev while `cant restart` waited, fail loudly).
        mismatched = [
            name
            for name, expected in sorted(cand_hashes.items())
            if not (args.bin_dir / name).is_file() or sha(args.bin_dir / name) != expected
        ]
        require(
            not mismatched,
            f"candidate did not remain installed after restart (automatic rollback triggered; mismatched: {', '.join(mismatched)})",
        )

        # Under systemd, ExecStartPost clears pending.json after READY=1. For non-systemd
        # daemons, verify ping reports supervised=False and clear the marker here.
        ping_cmd = [str(args.bin_dir / "cant")]
        if args.socket:
            ping_cmd.extend(["--socket", str(args.socket)])
        ping_cmd.append("ping")
        ping_res = subprocess.run(ping_cmd, capture_output=True, text=True, timeout=15)
        if ping_res.returncode == 0:
            try:
                pong = json.loads(ping_res.stdout)
                if not pong.get("supervised", False):
                    marker_path.unlink(missing_ok=True)
            except json.JSONDecodeError:
                pass

    return {
        "installed": cand_hashes,
        "previous": prev_hashes,
        "rollback_dir": str(args.rollback_dir),
        "restarted": restarted,
    }


def main(argv=None) -> int:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--candidate-bin", required=True, type=Path)
    parser.add_argument("--bin-dir", type=Path, default=Path.home() / ".cargo/bin")
    parser.add_argument("--rollback-dir", type=Path, default=Path.home() / ".local/state/cant/rollback")
    parser.add_argument("--socket", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--expect-manifest")
    parser.add_argument("--drain-secs", type=int)
    parser.add_argument("--restart-timeout", type=int, default=120)
    parser.add_argument("--no-restart", action="store_true")
    args = parser.parse_args(argv)
    try:
        result = install_and_restart(args)
    except (ValueError, OSError, subprocess.TimeoutExpired) as err:
        print(f"install-cant error: {err}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
