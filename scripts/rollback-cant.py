#!/usr/bin/env python3
"""One-shot automatic rollback & healthy-marker clearer for systemd-supervised Cant.

- `--mark-healthy` (called from `cant.service` ExecStartPost after `READY=1`):
  removes `<rollback-dir>/pending.json` so later unrelated crashes never roll back.
- Default mode (called from `OnFailure=cant-rollback.service`):
  atomically consumes `<rollback-dir>/pending.json` FIRST (guaranteeing at-most-once
  rollback and zero infinite loops even if both new and `.prev` fail), verifies and
  restores `<rollback-dir>/prev` binaries into `--bin-dir`, and starts `cant.service`.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import time

REQUIRED = {"cant", "cant-janet-runner", "cant-monty-runner"}
LEGACY_PREVIOUS = (
    "cant-janet-runner-previous",
    "cant-janet-runner-previous-2",
    "cant-janet-runner-previous-3",
    "cant-janet-runner-previous-4",
)
MANAGED = REQUIRED | {"cant-lua-runner", "cant-psychoscript-runner", *LEGACY_PREVIOUS}


def require(ok: bool, msg: str):
    if not ok:
        raise ValueError(msg)


def sha(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def sync_dir(path: Path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def check_owned_dir(path: Path, label: str):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode), f"{label} must be a real directory (not a symlink): {path}")
    require(info.st_uid == os.geteuid(), f"{label} must be owned by current user: {path}")
    require((info.st_mode & 0o6022) == 0, f"{label} must not be group/world writable or setuid/setgid: {path}")


def write_json_atomic(dst: Path, payload: dict):
    tmp = dst.parent / f".cant-rollback-{dst.name}-{os.getpid()}-{os.urandom(4).hex()}.tmp"
    data = (json.dumps(payload, indent=2, sort_keys=True) + "\n").encode("utf-8")
    try:
        with tmp.open("xb") as fout:
            fout.write(data)
            fout.flush()
            os.fchmod(fout.fileno(), 0o600)
            os.fsync(fout.fileno())
        os.replace(tmp, dst)
        sync_dir(dst.parent)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def copy_atomic(src: Path, dst: Path):
    tmp = dst.parent / f".cant-rollback-{dst.name}-{os.getpid()}-{os.urandom(4).hex()}.tmp"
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


def mark_healthy(rollback_dir: Path) -> int:
    marker = rollback_dir / "pending.json"
    try:
        marker.unlink()
        sync_dir(rollback_dir)
        print(f"Cleared pending swap marker: {marker}")
    except FileNotFoundError:
        pass
    return 0


def rollback_once(args) -> int:
    rollback_dir = args.rollback_dir
    marker = rollback_dir / "pending.json"
    claimed = rollback_dir / f".claimed-{os.getpid()}-{os.urandom(4).hex()}.json"

    # Atomically claim & remove the one-shot marker BEFORE touching any binary.
    # If absent (already rolled back or never swapped), exit 0 to prevent loops.
    try:
        os.replace(marker, claimed)
        sync_dir(rollback_dir)
    except FileNotFoundError:
        print("No pending swap marker; skipping rollback (anti-loop guard).")
        return 0

    try:
        doc = json.loads(claimed.read_bytes())
    finally:
        claimed.unlink(missing_ok=True)

    bin_dir = args.bin_dir or Path(doc["bin_dir"])
    prev_dir = Path(doc.get("prev_dir") or (rollback_dir / "prev"))
    check_owned_dir(bin_dir, "bin_dir")
    check_owned_dir(prev_dir, "prev_dir")
    manifest_path = prev_dir / "manifest.json"
    require(manifest_path.is_file() and not manifest_path.is_symlink(), f"missing prev backup at {prev_dir}")

    prev_manifest = json.loads(manifest_path.read_bytes()).get("binaries", {})
    require(
        isinstance(prev_manifest, dict) and REQUIRED <= set(prev_manifest) <= MANAGED,
        f"invalid prev manifest binary set: {sorted(prev_manifest)}",
    )
    for name, expected_sha in sorted(prev_manifest.items()):
        src = prev_dir / name
        info = src.lstat()
        require(
            stat.S_ISREG(info.st_mode)
            and info.st_nlink == 1
            and info.st_uid == os.geteuid()
            and (info.st_mode & 0o6022) == 0,
            f"invalid prev file: {src}",
        )
        require(sha(src) == expected_sha, f"prev backup digest mismatch for {name}")

    # Restore previous binaries atomically (cant host last).
    for name in sorted(prev_manifest, key=lambda n: (n == "cant", n)):
        copy_atomic(prev_dir / name, bin_dir / name)
        require(sha(bin_dir / name) == prev_manifest[name], f"restored digest mismatch for {name}")

    # Remove any newly introduced managed sibling that wasn't in prev.
    for p in list(bin_dir.iterdir()):
        if p.name in MANAGED and p.name not in prev_manifest:
            p.unlink(missing_ok=True)
    sync_dir(bin_dir)

    write_json_atomic(
        rollback_dir / "last-rollback.json",
        {
            "rolled_back_at": int(time.time()),
            "bin_dir": str(bin_dir),
            "restored": prev_manifest,
            "failed_candidate": doc.get("candidate"),
        },
    )
    print(f"Restored {len(prev_manifest)} previous binaries into {bin_dir}.")

    if not args.no_start:
        # Clear start-limit-hit / failed state before starting so systemd accepts the
        # rolled-back service start. Safe against loops because pending.json was already
        # atomically claimed and removed above.
        subprocess.run(
            [str(args.systemctl), "--user", "reset-failed", args.service],
            capture_output=True,
            text=True,
            timeout=30,
        )
        res = subprocess.run(
            [str(args.systemctl), "--user", "start", args.service],
            capture_output=True,
            text=True,
            timeout=60,
        )
        if res.returncode != 0:
            print(f"rollback restart failed ({res.returncode}): {res.stderr.strip()}", file=sys.stderr)
            return 1
        print(f"Started {args.service} on rolled-back binaries.")
    return 0


def main(argv=None) -> int:
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--rollback-dir", type=Path, default=Path.home() / ".local/state/cant/rollback")
    parser.add_argument("--bin-dir", type=Path)
    parser.add_argument("--service", default="cant.service")
    parser.add_argument("--systemctl", type=Path, default=Path("/usr/bin/systemctl"))
    parser.add_argument("--mark-healthy", action="store_true")
    parser.add_argument("--no-start", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.mark_healthy:
            return mark_healthy(args.rollback_dir)
        return rollback_once(args)
    except (ValueError, OSError, KeyError, json.JSONDecodeError, subprocess.TimeoutExpired) as err:
        print(f"rollback-cant error: {err}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
