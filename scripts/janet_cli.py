"""Staged CLI lifecycle, driven only by test-package-janet.py's private profile."""
from contextlib import ExitStack
import json


# Read anew on every execution: replay must add another byte, not repeat an
# idempotent write or fail a precondition on the original file contents.
COUNT = ('(let [r (files/read "effects")] '
         '(files/replace "effects" (string (get r :text) "x") :expected-sha256 (get r :sha256)))')
PROMPT = b"cant> "


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def reply(text, turn, value=None, workspace=None, *, status="ok", live_only=False):
    lines = text.splitlines()
    prefix, wid, actual, outcome = lines[0].split(" · ")
    check(prefix == "repl" and wid and (actual, outcome) == (turn, status),
          f"expected REPL {turn} {status}")
    check(workspace is None or wid == workspace, f"wrong workspace at {turn}")
    if status == "ok":
        check(("Warning:" in text) == live_only, f"unexpected durability at {turn}")
    if value is not None:
        check(f"⇒ {value}" in lines, f"expected {value} at {turn}")
    return wid


def listed(p, **expected):
    listing = json.loads(p.call("workspaces").stdout)
    rows = listing["workspaces"]
    check(listing["type"] == "workspaces" and len(rows) == len(expected), "workspace count")
    for row in rows:
        check(row["active"] is True and row["cwd"] == str(p.cwd) and row["language"] == "janet",
              "expected active Janet workspace in fixture directory")
    check({r["sessionId"]: r["workspaceId"] for r in rows} == expected, "workspace routing")


def discovery(p, target):
    meta = p.call(*target, "--op", "describe", "--name", "files/read").stdout
    wid = reply(meta, "g1")
    info = json.loads(meta.splitlines()[-1])
    doc, sig = info["doc"], info["signature"]
    check("FileRead" in sig and ":limit" in sig and
          doc.startswith(sig) and "Wire: files.read." in doc,
          "files/read descriptor")
    exact = p.call(*target, "(doc files/read)").stdout
    reply(exact, "g1/#1", workspace=wid)
    check(" ".join(doc.split()) in " ".join(exact.split()), "native doc differs from describe")
    search = p.call(*target, '(doc "files/")').stdout
    reply(search, "g1/#2", workspace=wid)
    check("files/read" in search, "native doc search")
    return wid


def exercise(p):
    effects = p.cwd / "effects"
    effects.write_bytes(b"s")
    previous = b'{"language":"monty"}'
    direct = ("repl", "--cwd", p.cwd, "--session", "qa")
    janet = ("repl", "--language", "janet")
    a = (*direct, "--language", "janet")
    b = (*janet, "--cwd", p.cwd, "--session", "qb")
    attach = (*janet, "--cwd", p.cwd, "--attach")

    def reject(reason, *args):
        result = p.call(*args, COUNT, expect=1)
        check(not result.stdout and reason in result.stderr, f"expected rejection: {reason}")

    with ExitStack() as clients:
        p.config.write_bytes(previous)
        with p.daemon("monty") as before:
            reply(p.call(*direct, "6 * 5").stdout, "g1/#1", 30)
            legacy = p.pipes(clients.enter_context(p.client(*direct)))
            check(b":jobs" in legacy.through(PROMPT), "missing Monty jobs command")

        p.config.write_bytes(b'{"language":"janet"}')
        with p.daemon("janet") as first:
            legacy.send(b":jobs\n:quit\n")
            out, err, rc = legacy.finish()
            check(rc == 0 and out == PROMPT and b"uses janet, not monty" in err,
                  "held Monty client did not refuse jobs on Janet")

            old = reply(p.call(*direct, f"(var n 40) {COUNT} n").stdout, "g1/#1", 40)
            check(effects.read_bytes() == b"sx", "initial effect")
            other = discovery(p, b)
            reply(p.call(*b, "(def n 93) n").stdout, "g1/#3", 93, other)
            check(old != other, "co-located sessions shared an ID")
            listed(p, qa=old, qb=other)
            bound = (*attach, "--workspace-id", old)
            reject("Janet --attach requires --workspace-id", *attach)
            reject("No matching active workspace", *bound, "--session", "qb")
            reject("non-reserved direct Janet session ID", *janet, "--session", "codex-demo")
            reject("existing absolute UTF-8 directory", *janet, "--cwd", ".")

            held = p.pipes(clients.enter_context(p.client(*bound)))
            banner = held.through(PROMPT)
            check(b"session=qa, lang=janet" in banner and b":jobs" not in banner, "attach banner")
            held.send(b":help\n:jobs\n(set n (+ n 1)) n\n")
            help_text = held.through(PROMPT)
            check(b":reset" in help_text and b":jobs" not in help_text, "Janet help")
            check(held.through(PROMPT) == PROMPT and
                  b":jobs is unavailable under Janet" in held.through(b"\n", stderr=True),
                  "Janet jobs admission")
            reply(held.through(PROMPT).decode(), "g1/#2", 41, old)
            volatile = p.call(*b, "(var data (range 100000)) 7").stdout
            reply(volatile, "g1/#4", 7, other, live_only=True)
            check("live only" in volatile, "missing volatile workspace warning")
            check(effects.read_bytes() == b"sx", "unexpected effect before shutdown")

        with p.daemon("janet") as second:
            history = p.call(*a, "--op", "history").stdout
            current = reply(history, "g1")
            page = json.loads(history.splitlines()[-1])
            check(page["total"] == 0 and page["items"] == [], "history survived restart")
            restored = p.call(*a, "[n (length (results/list))]").stdout
            reply(restored, "g1/#3", "(41 0)", current)
            check(current not in (old, other) and "Restored Janet definitions" in restored,
                  "cold restoration missing or reused workspace ID")
            listed(p, qa=current)
            check(effects.read_bytes() == b"sx", "effect replayed on restore")
            reject("Workspace ID is no longer listed", *bound)
            held.send(f"{COUNT}\n".encode())
            check(held.through(PROMPT) == PROMPT and
                  b"Janet workspace expired" in held.through(b"\n\n", stderr=True),
                  "held attachment followed replacement workspace")
            check(effects.read_bytes() == b"sx", "stale effect")

            # No fallback to qb's earlier, checkpointable n, even on a second request.
            lost = None
            for code in (COUNT, f"{COUNT} n"):
                failure = p.call(*b, code, expect=1).stdout
                lost = reply(failure, "g1", workspace=lost, status="lost")
                check("Reset explicitly" in failure and "⇒" not in failure, "ambiguous loss")
            check(lost not in (old, other, current), "lost workspace reused ID")
            check(effects.read_bytes() == b"sx", "lost workspace executed code")
            reset = p.call(*b, "--op", "reset").stdout
            reply(reset, "g2", workspace=lost)
            check(json.loads(reset.splitlines()[-1]) == {"workspace": "empty"}, "reset failed")
            fresh = reply(p.call(*b, "42").stdout, "g1/#1", 42)
            check(fresh not in (lost, old, other, current), "reset reused ID")
            missing = p.call(*b, "n", expect=1).stdout
            reply(missing, "g1/#2", workspace=fresh, status="error")
            check("unknown symbol n" in missing, "old binding survived reset")
            listed(p, qa=current, qb=fresh)
            repeat = p.call(*attach, "--workspace-id", current, f"{COUNT} n").stdout
            reply(repeat, "g1/#4", 41, current)
            check(effects.read_bytes() == b"sxx", "deliberate repeat did not add exactly one byte")

            # Roll back the selector, not the package. Explicit Janet still reaches J2.
            p.config.write_bytes(previous)
            reject("Janet selection differs from the active daemon", *direct)
            explicit = p.call(*a, "n")
            reply(explicit.stdout, "g1/#5", 41, current)
            check("Using active daemon language janet" in explicit.stderr, "missing drift warning")

        with p.daemon("monty") as after:
            check(len({before, first, second, after}) == 4, "expected four distinct daemon PIDs")
            reply(p.call(*direct, "6 * 7").stdout, "g1/#1", 42)
            reject("uses monty, not janet", *a)
            held.send(f"{COUNT}\n:quit\n".encode())
            out, err, rc = held.finish()
            check(rc == 0 and out == PROMPT and
                  b"Requested REPL language 'janet', but this daemon runs Monty" in err,
                  "held Janet client did not reject Monty")
        check(effects.read_bytes() == b"sxx", "effect during rollback")
