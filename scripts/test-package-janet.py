#!/usr/bin/env python3
"""Private Linux acceptance only: python3 -I -B inside the offline bwrap PID sandbox.

Mount the reviewed checkout at /repo, and either the candidate at /candidate
or the separate, deliberately unbound CLI at /control (all read-only). Supply
an independent digest of SHA256SUMS or of the control executable respectively.
Both invocations are mandatory; the control is never a release artifact.
For an upgrade, also mount the approved package at /previous (read-only) and
supply --expect-previous with its independently retained digest.
"""
import argparse
from contextlib import contextmanager, suppress
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import runpy
import select
import shlex
import shutil
import signal
import socket
import struct
import subprocess as sp
import sys
import tempfile
from time import monotonic

SCRIPTS = Path(__file__).resolve().parent
LIBC = ctypes.CDLL(None)
LIMIT = 1 << 20
ENV = dict(PATH="/usr/bin:/bin", LC_ALL="C.UTF-8", USER="demo")


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def remaining(end):
    seconds = end - monotonic()
    if seconds <= 0:
        raise TimeoutError("operation expired")
    return seconds


def ready(read, write, end):
    r, w, _ = select.select(read, write, [], remaining(end))
    if not r and not w:
        raise TimeoutError("no progress")
    return r, w


class Pipes:
    """One reader per child. Drain both outputs even when waiting for a prompt."""

    def __init__(self, child):
        self.child = child
        self.buffers = {child.stdout: bytearray(), child.stderr: bytearray()}
        self.open = set(self.buffers)
        for stream in (child.stdin, *self.open):
            if stream:
                os.set_blocking(stream.fileno(), False)

    def pump(self, end, data=b""):
        r, w = ready(list(self.open), [self.child.stdin] if data else [], end)
        for stream in r:
            block = os.read(stream.fileno(), 65536)
            if not block:
                self.open.remove(stream)
            self.buffers[stream].extend(block)
            check(len(self.buffers[stream]) <= LIMIT, "client output overflow")
        return os.write(w[0].fileno(), data) if w else 0

    def send(self, data):
        end = monotonic() + 30
        data = memoryview(data)
        while data:
            data = data[self.pump(end, data):]

    def through(self, delimiter, stderr=False):
        check(delimiter, "empty delimiter")
        end = monotonic() + 30
        stream = self.child.stderr if stderr else self.child.stdout
        buf = self.buffers[stream]
        while (index := buf.find(delimiter)) < 0:
            check(stream in self.open, "unexpected client EOF")
            self.pump(end)
        stop = index + len(delimiter)
        result = bytes(buf[:stop])
        del buf[:stop]
        return result

    def finish(self):
        end = monotonic() + 30
        if self.child.stdin is not None:
            self.child.stdin.close()
        while self.open:
            self.pump(end)
        rc = self.child.wait(timeout=remaining(end))
        return bytes(self.buffers[self.child.stdout]), bytes(self.buffers[self.child.stderr]), rc


@contextmanager
def process(argv, cwd, env, *, stdin=sp.DEVNULL, output=sp.PIPE):
    child = sp.Popen(argv, cwd=cwd, env=env, start_new_session=True, bufsize=0,
                     stdin=stdin, stdout=output, stderr=output)
    try:
        yield child
        check(child.returncode is not None, "unfinished child")
    finally:
        for stream in (child.stdin, child.stdout, child.stderr):
            if stream:
                stream.close()
        if child.returncode is None:
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)
            child.wait(timeout=5)


def children(pid):
    result = set()
    for path in Path(f"/proc/{pid}/task").glob("*/children"):
        with suppress(FileNotFoundError):  # a runtime thread may have exited
            result.update(map(int, path.read_text().split()))
    return result


@contextmanager
def listening(path):
    # Cant chmods the socket *after* listen. Watch before launch, then require
    # a real Ping; neither file creation nor a timer indicates readiness.
    with os.fdopen(LIBC.inotify_init1(os.O_CLOEXEC), "rb", buffering=0) as events:
        check(LIBC.inotify_add_watch(events.fileno(), os.fsencode(path.parent), 4) >= 0,
              "cannot watch daemon startup")  # IN_ATTRIB

        def wait(pid):
            end = monotonic() + 30
            with os.fdopen(os.pidfd_open(pid), "rb", buffering=0) as exited:
                while True:
                    r, _ = ready([events, exited], [], end)
                    check(exited not in r, "daemon exited during startup")
                    block = events.read(4096)
                    while block:
                        _, mask, _, size = struct.unpack_from("iIII", block)
                        if mask & 4 and block[16:16 + size].rstrip(b"\0") == os.fsencode(path.name):
                            return
                        block = block[16 + size:]
        yield wait


class Profile:
    pipes = Pipes

    def __init__(self, root, cant, expected):
        self.cwd = root / "work"
        self.config = root / "config.json"
        self.data = root / "data"
        self.socket = root / "rpc"
        self.alias = root / "client"
        self.cant = cant
        self.digest = expected
        self.server = None
        self.pids = set()
        self.cwd.mkdir()
        self.data.mkdir()
        self.env = dict(ENV, CANT_CONFIG=str(self.config), CANT_DATA_DIR=str(self.data),
                        CANT_SOCKET=str(self.socket))
        for name in ("HOME", "TMPDIR", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
                     "XDG_RUNTIME_DIR", "XDG_STATE_HOME", "XDG_DATA_HOME"):
            (root / name).mkdir()
            self.env[name] = str(root / name)

    def ping(self):
        check(self.server is not None, "no owned daemon")
        pid = self.server.pid
        with socket.socket(socket.AF_UNIX) as s:
            end = monotonic() + 10
            s.settimeout(remaining(end))
            s.connect(str(self.socket))
            peer, uid, _ = struct.unpack("iII", s.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            check(peer == pid and uid == os.geteuid() and self.cant.samefile(f"/proc/{pid}/exe"),
                  "wrong daemon process")
            body = b'{"type":"ping"}'
            req = (
                f"POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\n"
                f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode() + body
            s.sendall(req)
            reply = bytearray()
            while True:
                s.settimeout(remaining(end))
                block = s.recv(4096)
                if not block:
                    break
                check(len(reply) + len(block) <= 16384, "invalid ping frame")
                reply.extend(block)
        head, sep, payload = bytes(reply).partition(b"\r\n\r\n")
        check(bool(sep) and head.startswith(b"HTTP/1.1 200"), f"invalid ping response: {head!r}")
        pong = json.loads(payload)
        drivers = ["agy", "codex"] if self.lang == "janet" else ["agy", "codex", "pi"]
        check(pong["type"] == "pong" and pong["pid"] == pid and
              pong["languages"] == [self.lang] and pong["drivers"] == drivers, "wrong daemon selection")
        return pong

    def _run(self, *args, expect=0, env=None):
        with process([self.cant, *args], self.cwd, env or self.env) as child:
            out, err, rc = Pipes(child).finish()
            check(rc == expect, f"{args[0]}: expected exit {expect}, got {rc}")
            return sp.CompletedProcess(child.args, rc, out.decode(), err.decode())

    def _client_env(self, args):
        check(args[0] in ("repl", "mcp", "workspaces") and
              not any(str(arg).split("=")[0] == "--socket" for arg in args), "unexpected client")
        self.ping()
        return dict(self.env, CANT_SOCKET=str(self.alias))

    def call(self, *args, expect=0):
        result = self._run(*args, expect=expect, env=self._client_env(args))
        self.ping()
        return result

    @contextmanager
    def client(self, *args):
        with process([self.cant, *args], self.cwd, self._client_env(args), stdin=sp.PIPE) as child:
            yield child

    @contextmanager
    def daemon(self, lang):
        cfg = json.loads(self.config.read_bytes()) if self.config.exists() else {}
        check(self.server is None and cfg.get("language", "janet") == lang, "wrong fixture selector")
        with listening(self.socket) as wait, process([self.cant, "daemon"], self.cwd, self.env,
                                                     output=sp.DEVNULL) as child:
            wait(child.pid)
            check(child.pid not in self.pids and digest(Path(f"/proc/{child.pid}/exe")) == self.digest,
                  "daemon identity mismatch")
            self.pids.add(child.pid)
            self.server, self.lang = child, lang
            self.ping()
            try:
                yield child.pid
            finally:
                self.ping()
                self._run("shutdown")
                check(child.wait(timeout=10) == 0 and not self.socket.exists(), "unclean shutdown")
                self.server = None


def copy(source, dest, expected):
    shutil.copyfile(source, dest)
    dest.chmod(0o700)
    check(digest(dest) == expected, "wrong staged bytes")


def smoke(p, hashes):
    (p.cwd / "note").write_text("callback-ok")
    for lang, source in [
        ("janet", '(get (files/read "note") :text)'),
        ("monty", 'files.read("note").text'),
    ]:
        if lang != "janet":
            p.config.write_text(json.dumps({"language": lang}))
        with p.daemon(lang) as pid:
            other = "monty" if lang == "janet" else "janet"
            refused = p.call("repl", "--language", other, "42", expect=1)
            check(not refused.stdout and f"uses {lang}, not {other}" in refused.stderr,
                  "wrong language assertion")
            check("⇒ 42" in p.call("repl", "42").stdout, "literal eval")
            check("callback-ok" in p.call("repl", source).stdout, "host callback")
            worker = f"cant-{lang}-runner"
            check_workers(pid, 1, hashes[worker])
            if lang == "janet":
                # Only this disposable bin directory changes. Each new SID needs
                # a new runner, not just a reply from the warm workspace.
                sibling = p.cant.with_name(worker)
                sibling.rename(saved := sibling.with_suffix(".original"))
                try:
                    copy(p.cant.with_name("cant-monty-runner"), sibling, hashes["cant-monty-runner"])
                    for count, sid in [(2, "changed"), (3, "missing")]:
                        if sid == "missing":
                            sibling.unlink()
                        check("callback-ok" in p.call("repl", "--session", sid, source).stdout,
                              "lost pinned runner")
                        check_workers(pid, count, hashes[worker])
                finally:
                    saved.replace(sibling)


def check_workers(pid, count, expected):
    runners = children(pid)
    check(len(runners) == count, "wrong live worker count")
    for runner in runners:
        check(digest(Path(f"/proc/{runner}/exe")) == expected, "wrong live runner bytes")


def refusals(root, cant, sha, unbound):
    worker = cant.with_name("cant-janet-runner")
    marker = root / "executed"
    decoy = root / worker.name
    decoy.write_text(f"#!/bin/sh\n: > {shlex.quote(str(marker))}\nexit 1\n")
    decoy.chmod(0o700)
    cases = ["unbound"] if unbound else ["missing", "mixed", "changed", "mode", "link", "decoy"]
    for case in cases:
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            p = Profile(Path(tmp), cant, sha)
            p.config.write_text('{"language":"janet"}')
            sibling = worker.with_suffix(".original")
            if not unbound:
                worker.rename(sibling)
            try:
                if case == "mixed":
                    shutil.copy(cant.with_name("cant-monty-runner"), worker)
                elif case in ("changed", "mode"):
                    shutil.copy(sibling, worker)
                    if case == "mode":
                        worker.chmod(0o720)
                    else:
                        with worker.open("r+b") as f:
                            byte = f.read(1)[0]
                            f.seek(0)
                            f.write(bytes([byte ^ 1]))
                elif case == "link":
                    worker.symlink_to(sibling)
                elif case != "missing":
                    shutil.copy(decoy, worker)
                fake = digest(decoy if case == "missing" else worker)
                worker.with_suffix(".sha256").write_text(fake + "\n")
                p.env.update(PATH=f"{root}:/usr/bin:/bin", CANT_BUILD_JANET_SHA256=fake,
                             CANT_JANET_RUNNER=str(decoy))
                rejection(p, case, marker)
            finally:
                worker.unlink(missing_ok=True)
                if not unbound:
                    sibling.rename(worker)


def rejection(p, case, marker):
    expected = "Cannot pin packaged Janet runner: "
    if case == "unbound":
        expected = "Janet requires a packaged runner pin (CANT_BUILD_JANET_SHA256)"
    elif case in ("mixed", "changed", "decoy"):
        expected += "Janet runner digest mismatch"
    elif case == "missing":
        expected += "No such file or directory"
    elif case == "link":
        expected += "Too many levels of symbolic links"
    elif case == "mode":
        expected += "permission denied"
    before = p.data.stat()

    def reject(*args):
        result = p._run(*args, expect=1)
        check(not result.stdout and f"cant error: {expected}" in result.stderr,
              f"{case}: wrong preflight diagnostic")
        check(not marker.exists() and not any(p.data.iterdir()) and
              before.st_ctime_ns == p.data.stat().st_ctime_ns, f"{case}: unexpected side effect")

    reject("daemon")
    check(p.socket.with_suffix(".lock").is_file() and not p.socket.exists(), "missing bind witness")
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(str(p.socket))
        listener.listen()
        # Prove the actual address is reachable, then require NO connection.
        with socket.socket(socket.AF_UNIX) as probe:
            probe.settimeout(2)
            probe.connect(str(p.socket))
            listener.setblocking(False)
            listener.accept()[0].close()
        reject("restart", "--force")
        reject("restart", "--drain", "1")
        check(not select.select([listener], [], [], 0)[0], f"{case}: reached listener")


def source(control):
    def git(*args):
        return sp.run(["git", "--no-optional-locks", "--no-replace-objects", *args],
                      cwd="/repo", capture_output=True, timeout=10, check=True,
                      env=dict(ENV, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null",
                               GIT_ALLOW_PROTOCOL="", GIT_NO_LAZY_FETCH="1")).stdout

    commit, tree = git("rev-parse", "HEAD", "HEAD^{tree}").decode().splitlines()
    for name in ["test-package-janet.py", "package-janet.py"] + (
            [] if control else ["janet_cli.py", "janet_mcp.py"]):
        check(git("show", f"{commit}:scripts/{name}") == (SCRIPTS / name).read_bytes(),
              "wrong acceptance source")
    lock = hashlib.sha256(git("show", f"{commit}:Cargo.lock")).hexdigest()
    check(lock == digest(Path("/repo/Cargo.lock")), "wrong lock file")
    return dict(commit=commit, tree=tree, target=f"{platform.machine()}-unknown-linux-gnu",
                cargo_lock_sha256=lock)


def expire(*_):
    raise TimeoutError("suite deadline expired")


def reap():
    # Adopt even accidental setsid descendants. Never pass by relying on
    # namespace destruction to clean up a leaked child.
    leftovers = children(os.getpid())
    if leftovers:
        signal.alarm(5)
        while leftovers:
            for pid in leftovers:
                with suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
            for pid in leftovers:
                os.waitpid(pid, 0)
            leftovers = children(os.getpid())
        raise ValueError("unreaped descendants")


def upgrade(p, expected):
    previous = Path("/previous")
    prior = package["verify"](previous, expected)
    cli = runpy.run_path(str(SCRIPTS / "janet_cli.py"))
    effects = p.cwd / "effects"
    effects.write_bytes(b"s")
    p.config.write_text('{"language":"janet"}')
    current = p.cant, p.digest
    p.cant, p.digest = previous / "bin/cant", prior["binaries"]["cant"]
    with p.daemon("janet"):
        old = p.call("repl", f'(var n 40) {cli["COUNT"]} n').stdout
        cli["reply"](old, "g1/#1", 40)
    p.cant, p.digest = current
    with p.daemon("janet"):
        restored = p.call("repl", "(set n (+ n 1)) n").stdout
        cli["reply"](restored, "g1/#2", 41)
        check("Restored Janet definitions" in restored, "missing upgrade notice")
    with p.daemon("janet"):
        cli["reply"](p.call("repl", "(+ n 1)").stdout, "g1/#3", 42)
    check(effects.read_bytes() == b"sx", "upgrade dropped or replayed an effect")


def suite(args, receipt, name):
    def verify():
        check(source(args.unbound) == receipt, "source changed")
        if args.unbound:
            package["regular"](args.unbound, cargo_output=True)  # Cargo hardlinks its output
            check(digest(args.unbound) == args.expect, "wrong control")
            return {"cant": args.expect}
        manifest = package["verify"](args.candidate, args.expect)
        check(receipt.items() <= manifest.items(), "wrong build revision or platform")
        return manifest["binaries"]

    hashes = verify()
    with tempfile.TemporaryDirectory(dir=args.scratch) as tmp:
        root = Path(tmp)
        bins = root / "bin"
        bins.mkdir()
        for binary, sha in hashes.items():
            copy(args.unbound or args.candidate / "bin" / binary, bins / binary, sha)
        cant = bins / "cant"
        try:
            if name in ("unbound", "refusals"):
                refusals(root, cant, hashes["cant"], args.unbound)
            else:
                p = Profile(root, cant, hashes["cant"])
                # A client may connect, but a racing auto-start must never bind.
                p.alias.symlink_to(p.socket)
                with p.alias.with_suffix(".lock").open("xb") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX)
                    if name == "smoke":
                        smoke(p, hashes)
                    elif name == "upgrade":
                        upgrade(p, args.expect_previous)
                    else:
                        runpy.run_path(str(SCRIPTS / f"{name}.py"))["exercise"](p)
        finally:
            try:
                reap()
            finally:
                verify()
                for binary, sha in hashes.items():
                    staged = bins / binary
                    check(package["regular"](staged).st_mode & 0o7777 == 0o700 and
                          digest(staged) == sha, "staged executable changed")


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--candidate", type=Path)
    mode.add_argument("--unbound", type=Path)
    parser.add_argument("--expect", required=True)
    parser.add_argument("--expect-previous")
    parser.add_argument("--scratch", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    target = args.unbound or args.candidate
    check(sys.version_info >= (3, 11) and sys.flags.isolated and sys.dont_write_bytecode and
          sys.platform == "linux" and os.getpid() == 2 and os.getppid() == 1 and
          os.readlink("/proc/self") == "2" and Path("/proc/1/comm").read_text().strip() == "bwrap",
          "require python3 -I -B in a fresh bwrap PID namespace")
    check(platform.machine() in ("x86_64", "aarch64") and SCRIPTS == Path("/repo/scripts")
          and target == Path("/control" if args.unbound else "/candidate")
          and all(os.statvfs(d).f_flag & os.ST_RDONLY for d in (SCRIPTS, target))
          and args.scratch.is_relative_to("/tmp"), "wrong sandbox mounts")
    check(LIBC.prctl(36, 1, 0, 0, 0) == 0, "PR_SET_CHILD_SUBREAPER failed")
    signal.signal(signal.SIGALRM, expire)
    global package, digest
    package = runpy.run_path(str(SCRIPTS / "package-janet.py"))
    digest = package["digest"]
    package["real_dir"](args.scratch, private=True)
    receipt = source(args.unbound)
    names = ["unbound"] if args.unbound else ["smoke", "refusals", "janet_cli", "janet_mcp"]
    if args.candidate:
        manifest = package["verify"](args.candidate, args.expect)
        producers = manifest.get("janet_producers", [])
        check(bool(producers) == bool(args.expect_previous), "expected matching upgrade inputs")
        if producers:
            previous = Path("/previous")
            check(os.statvfs(previous).f_flag & os.ST_RDONLY, "previous package must be read-only")
            prior = package["verify"](previous, args.expect_previous)
            check(manifest["previous_package_sha256"] == args.expect_previous and
                  producers == [prior["binaries"]["cant"], *prior.get("janet_producers", [])] and
                  manifest["janet_sha256"] == prior["janet_sha256"], "wrong upgrade pair")
            names.append("upgrade")
    for name in names:
        signal.alarm(180)
        try:
            suite(args, receipt, name)
        finally:
            signal.alarm(0)
    print(json.dumps(dict(receipt, expect=args.expect, passed=names), sort_keys=True))


if __name__ == "__main__":
    main()
