#!/usr/bin/env python3
"""Check a trusted candidate against stopped local Cant state. Linux, Python 3.11+.

Default: verify only. --apply requires --backup. See docs/operations.md for
manifest format, exclusion of outside installers and manual crash recovery.
"""
import argparse
from contextlib import closing, contextmanager, ExitStack
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile

REQUIRED = {"cant", "cant-janet-runner", "cant-monty-runner"}
CANDIDATE = REQUIRED | {"cant-lua-runner", "cant-psychoscript-runner"}
LEGACY_PREVIOUS = ("cant-janet-runner-previous", "cant-janet-runner-previous-2",
                   "cant-janet-runner-previous-3", "cant-janet-runner-previous-4")
MANAGED = CANDIDATE | set(LEGACY_PREVIOUS)
STORE = {"cant.db", "cant.db.lock", "cant.db-wal", "cant.db-shm", "cant.db-journal",
         "janet.key", "checkpoints"}
PHASES = {"clean": "verified", "flight": "inFlight", "unavailable": "unavailable", "evicted": "evicted"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON field")
    return result


def directory(path, *, private=False):
    info = path.lstat()
    require(path.is_absolute() and path.resolve(strict=True) == path and stat.S_ISDIR(info.st_mode)
            and info.st_uid == os.geteuid() and not info.st_mode & 0o022
            and (not private or stat.S_IMODE(info.st_mode) == 0o700), "unsafe directory")


def regular(path):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid(),
            "expected a singly linked owned file")
    return info


def manifest(args):
    path = args.manifest
    require(path.is_absolute() and path.resolve(strict=True) == path and regular(path).st_size <= 8192,
            "invalid manifest path or size")
    raw = path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == args.expect_manifest, "unexpected manifest digest")
    doc = json.loads(raw, object_pairs_hook=unique)
    require(isinstance(doc, dict) and doc.keys() == {"installed", "candidate"}, "invalid manifest")
    old, new = doc["installed"], doc["candidate"]
    for bins, allowed in ((old, MANAGED), (new, CANDIDATE)):
        require(isinstance(bins, dict) and REQUIRED <= bins.keys() <= allowed and
                all(isinstance(h, str) and re.fullmatch("[0-9a-f]{64}", h) for h in bins.values()),
                "invalid binary set or digest")
    require((old.keys() - set(LEGACY_PREVIOUS)) <= new.keys(), "cannot drop an installed runner")
    return old, new


@contextmanager
def locked(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


def sync_dir(path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def digest(path):
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def copy(src, dst):
    with src.open("rb") as source, dst.open("xb") as target:
        shutil.copyfileobj(source, target)
        target.flush()
        os.fchmod(target.fileno(), stat.S_IMODE(os.fstat(source.fileno()).st_mode) & 0o777)
        os.fsync(target.fileno())


def binary_hash(path):
    info = regular(path)
    require(info.st_mode & 0o100 and not info.st_mode & 0o6022, "unsafe executable permissions")
    return digest(path)


def check_bins(root, expected, *, shared=False):
    directory(root)
    names = set(os.listdir(root))
    require((names & MANAGED if shared else names) == expected.keys(), "unexpected binary set")
    for name, sha in expected.items():
        require(binary_hash(root / name) == sha, f"unexpected {name} digest")


def stage(root, expected, dest):
    dest.mkdir(mode=0o700)
    for name in expected:
        copy(root / name, dest / name)
    sync_dir(dest)
    check_bins(dest, expected)


def snapshot(root, dest=None, *, minimal=False):
    """Copy/hash state without traversing links. Only the backup needs unrelated data."""
    directory(root, private=True)
    regular(root / "cant.db")
    regular(root / "cant.db.lock")
    result = {}

    def visit(src, dst):
        if dst:
            dst.mkdir(mode=0o700)
        for item in src.iterdir():
            if src == root:
                if minimal and item.name not in STORE:
                    continue
                if item.name in ("cant.db-wal", "cant.db-journal"):
                    require(regular(item).st_size == 0, "expected a clean shutdown without WAL or journal data")
            rel = item.relative_to(root)
            info = item.lstat()
            if stat.S_ISDIR(info.st_mode):
                directory(item, private=rel.parts[0] == "checkpoints")
                result[rel] = None
                visit(item, dst / item.name if dst else None)
            else:
                regular(item)
                result[rel] = (stat.S_IMODE(info.st_mode), digest(item))
                if dst:
                    copy(item, dst / item.name)
        if dst:
            sync_dir(dst)

    visit(root, dest)
    return result


def admit(work):
    data = work / "data"
    counts = dict.fromkeys(PHASES.values(), 0)
    # Never create WAL/SHM, even on the disposable copy.
    uri = (data / "cant.db").as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        version, = db.execute("PRAGMA user_version").fetchone()
        require(29 <= version <= 33, f"unexpected schema version {version}")
        require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)], "database quick_check failed")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "database foreign_key_check failed")
        for phase, n in db.execute("SELECT phase, count(*) FROM repl_checkpoints GROUP BY phase"):
            require(phase in PHASES, "unknown checkpoint phase")
            counts[PHASES[phase]] = n
    result = subprocess.run([work / "bin/cant", "--version"], cwd=work,
                            env=dict(HOME=str(work), TMPDIR=str(work), PATH="/usr/bin:/bin", LC_ALL="C"),
                            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
    require(result.returncode == 0 and result.stdout.strip(), "candidate version check failed")
    return counts


def move(src, dst, exchange=False):
    # Linux RENAME_EXCHANGE retains displaced files; NOREPLACE protects new siblings/backups.
    rename = ctypes.CDLL(None, use_errno=True).renameat2
    if rename(-100, os.fsencode(src), -100, os.fsencode(dst), 2 if exchange else 1):
        raise OSError(ctypes.get_errno(), "could not publish upgrade file")


def install(root, staged, old, new):
    changed = []
    try:
        for name in sorted(new, key=lambda n: (n == "cant", n)):
            src, dst = staged / name, root / name
            require(binary_hash(src) == new[name], "staged image changed")
            kind = "exchange" if name in old else "add"
            move(src, dst, exchange=(kind == "exchange"))
            changed.append((name, kind))
            if kind == "exchange":
                require(binary_hash(src) == old[name], "concurrent installer detected")
        for name in sorted(set(old) - set(new)):
            src, dst = root / name, staged / name
            move(src, dst, exchange=False)
            changed.append((name, "remove"))
            require(binary_hash(dst) == old[name], "concurrent installer detected")
        check_bins(root, new, shared=True)
        sync_dir(root)
    except BaseException:
        for name, kind in reversed(changed):
            if kind == "remove":
                regular(staged / name)
                move(staged / name, root / name, exchange=False)
            else:
                require(binary_hash(root / name) == new[name], "concurrent change; recover from backup")
                move(root / name, staged / name, exchange=(kind == "exchange"))
                require(binary_hash(staged / name) == new[name], "concurrent change during rollback")
        sync_dir(root)
        raise


def upgrade(args):
    root, data, candidate, backup = args.bin_dir, args.data_dir, args.candidate_bin, args.backup
    require(sys.platform == "linux" and args.apply == (backup is not None),
            "Linux only; --apply and --backup must be used together")
    directory(root)
    directory(candidate)
    directory(data, private=True)
    paths = [root, candidate, data]
    if backup:
        directory(backup.parent, private=True)
        require(not os.path.lexists(backup), "expected a new backup path")
        paths.append(backup)
    for path in paths:
        require(sum(path.is_relative_to(p) for p in paths) == 1, "overlapping paths")
    lock = data / "cant.db.lock"
    regular(lock)
    with locked(root) as bins_fd, locked(lock) as db_fd, ExitStack() as stack:
        old, new = manifest(args)

        def guard():
            require(os.path.samefile(root, bins_fd) and os.path.samefile(lock, db_fd), "lock identity changed")
            require(manifest(args) == (old, new), "manifest changed")
            check_bins(root, old, shared=True)
            check_bins(candidate, new)

        guard()
        cleanup = stack.enter_context(ExitStack())
        work = Path(tempfile.mkdtemp(dir=root, prefix=".cant-upgrade-"))
        cleanup.callback(shutil.rmtree, work)
        stage(candidate, new, work / "bin")
        source = data
        if backup:
            save = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=backup.parent))) / "backup"
            save.mkdir(mode=0o700)
            stage(root, old, save / "bin")
            source = save / "data"
            original = snapshot(data, source)
            sync_dir(save)
        checked = snapshot(source, work / "data", minimal=True)
        require(snapshot(work / "data", minimal=True) == checked, "incomplete verification copy")
        report = admit(work)
        shutil.rmtree(work / "data")
        if backup:
            require(snapshot(source) == original, "incomplete state backup")
        require(snapshot(data, minimal=not backup) == (original if backup else checked), "state changed")
        check_bins(work / "bin", new)
        guard()
        if backup:
            check_bins(save / "bin", old)
            move(save, backup)
            sync_dir(backup.parent)
            try:
                install(root, work / "bin", old, new)
            except BaseException as error:
                # An interrupted exchange may have displaced an outside writer's only copy.
                cleanup.pop_all()
                raise ValueError(f"{error}; keep stopped; retained staging at {work}") from error
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in ("bin-dir", "candidate-bin", "data-dir", "manifest"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--expect-manifest", required=True, metavar="SHA256")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--backup", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        report = upgrade(args)
    except (ValueError, OSError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        parser.error(error.strerror if isinstance(error, OSError) else str(error))
    print("Installed." if args.apply else "Preflight only.", "State verified:",
          json.dumps(report))


if __name__ == "__main__":
    main()
