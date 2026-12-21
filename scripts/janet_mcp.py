"""Staged stdio acceptance. Only test-package-janet.py owns the private profile."""
import json
from contextlib import ExitStack
from pathlib import Path


SID = "demo"
CANARY = '(files/write "mcp-canary" "x")'
SESSION_REQUIRED = "Janet MCP requires an explicit --session."


def check(ok, message):
    if not ok:
        raise ValueError(message)


def frame(tag, method, **params):
    return (json.dumps(dict(jsonrpc="2.0", id=tag, method=method, params=params)) + "\n").encode()


def call(tag, code, **fields):
    return frame(tag, "tools/call", name="repl", arguments=dict(op="eval", code=code, **fields))


def reply(line, tag, error=None):
    msg = json.loads(line)
    field = "result" if error is None else "error"
    check(msg.keys() == {"jsonrpc", "id", field} and msg["jsonrpc"] == "2.0" and msg["id"] == tag,
          f"unexpected MCP reply to {tag}")
    if error is not None:
        check(msg[field]["code"] == error, f"wrong MCP error for {tag}")
        return msg[field]["message"]
    return msg[field]


def request(io, data, error=None):
    io.send(data)
    return reply(io.through(b"\n"), json.loads(data)["id"], error)


def text(result, failed=False):
    item, = result["content"]
    check(result["isError"] is failed and item["type"] == "text", "unexpected REPL tool outcome")
    return item["text"]


def start(p, child, direct):
    io = p.pipes(child)
    init = request(io, frame("init", "initialize", protocolVersion="2025-03-26",
                             capabilities={}, clientInfo={"name": "demo", "version": "1"}))
    caps = {"tools": {"listChanged": False}}
    if not direct:
        caps["resources"] = {}
    check(init["capabilities"] == caps, "wrong MCP capabilities")
    io.send(b'{"jsonrpc":"2.0","method":"notifications/initialized"}\n')
    return io


def finish(io, pending=None):
    out, _, rc = io.finish()
    check(rc == 0, "MCP did not exit cleanly")
    if pending is not None:
        check(out.endswith(b"\n") and out.count(b"\n") == 1, "expected one reply after EOF")
        return reply(out, pending)
    check(not out, "unexpected trailing MCP output")


def selectors(p):
    for args, reason in [
        (("--language", "janet"), SESSION_REQUIRED),
        (("--session", "mcp-42"), "Expected a stable, non-reserved direct Janet session ID."),
        (("--session", SID, "--language", "monty"),
         "MCP --session requires Janet and conflicts with Monty."),
    ]:
        r = p.call("mcp", *args, expect=1)
        check(not r.stdout and r.stderr.strip() == f"cant error: {reason}", "wrong MCP selector error")
    for args in [("--driver", "codex"), ("--background-tool",)]:
        r = p.call("mcp", "--session", SID, *args, expect=2)
        diagnostic = r.stderr.split("\n\n", 1)[0]
        conflict = ("--session", "cannot be used with", args[0])
        check(not r.stdout and all(s in diagnostic for s in conflict),
              "missing MCP flag conflict")
    with p.client("mcp") as child:
        io = start(p, child, direct=False)
        check(request(io, frame("bare", "tools/list"), -32603) == SESSION_REQUIRED,
              "configured Janet silently selected direct MCP")
        finish(io)


def legacy(p, guest, code):
    with p.client("mcp", "--language", guest) as child:
        io = start(p, child, direct=False)
        tools = request(io, frame("list", "tools/list"))["tools"]
        check([t["name"] for t in tools] == ["repl", "jobs"] and
              tools[0]["inputSchema"]["properties"]["language"]["enum"] == [guest], "legacy tool list")
        check(text(request(io, call("eval", code))).endswith("\n\n⇒ 42"), "legacy evaluation")
        if guest == "monty":
            text(request(io, call("control", 'files.write("mcp-canary", "x")')))
        finish(io)


def workspaces(p):
    listing = json.loads(p.call("workspaces").stdout)
    check(listing["type"] == "workspaces", "expected live workspace listing")
    return listing["workspaces"]


def janet(p, io, canary):
    for tag, fields in [("missing", {}), ("case", {"language": "Janet"}),
                        ("other", {"language": "monty"})]:
        request(io, call(tag, CANARY, **fields), -32602)
    check(not canary.exists() and not workspaces(p), "rejected request opened a workspace")

    # Complete a call *before* listing. A routing-looking literal is still just data.
    code = '(def n 40) (+ n (length (get inputs "sessionId")))'
    first = text(request(io, call("first", code, language="janet", inputs={"sessionId": "xx"})))
    row, = workspaces(p)
    route = row["sessionId"], row["cwd"], row["language"]
    check(row["active"] and route == (SID, str(p.cwd), "janet"), "wrong direct workspace")
    header = f"repl · {row['workspaceId']} · g1/#"
    check(first == header + "1 · ok\n\n⇒ 42", "Janet call before list")

    io.send(frame("list", "tools/list") + call("second", "(+ n 3)", language="janet"))
    lines = [io.through(b"\n") for _ in range(2)]
    by_id = {json.loads(line)["id"]: line for line in lines}
    check(by_id.keys() == {"list", "second"}, "missing or repeated pipeline response")
    check(text(reply(by_id["second"], "second")) == header + "2 · ok\n\n⇒ 43", "pipeline lost state")
    listing = reply(by_id["list"], "list")
    tool, = listing["tools"]
    schema = tool["inputSchema"]
    props = schema["properties"]
    check(tool.keys() == {"name", "description", "inputSchema"} and tool["name"] == "repl" and
          tool["description"].strip() and schema["type"] == "object" and
          schema["additionalProperties"] is False and schema["required"] == ["op", "language"] and
          props.keys() == set("op code inputs name query origin id offset limit language".split()) and
          props["language"]["enum"] == ["janet"] and
          props["op"]["enum"] == "eval inspect search describe history reset close".split(),
          "unexpected direct tool, hint or selector")

    for key in ("sessionId", "cwd", "launch", "toolSummary"):
        request(io, call(key, CANARY, language="janet", **{key: None}), -32602)
    args = dict(op="eval", language="janet", code=CANARY)
    request(io, frame("meta", "tools/call", name="repl", arguments=args, _meta={}), -32602)
    duplicate = call("duplicate", CANARY, language="janet").replace(
        b'"language":', br'"langu\u0061ge":"monty","language":')
    request(io, duplicate, -32602)
    request(io, frame("reset", "tools/call", name="repl", arguments={"op": "reset"}), -32602)
    for name in ("jobs", "background"):
        request(io, frame(name, "tools/call", name=name, arguments={}), -32602)
    request(io, frame("resource", "resources/list"), -32601)
    check(not canary.exists(), "invalid direct request ran code")

    # A second process, same exact route. EOF must not cancel the pending reply.
    with p.client("mcp", "--session", SID, "--language", "janet") as child:
        other = start(p, child, direct=True)
        other.send(call("last", "n", language="janet"))
        last = text(finish(other, pending="last"))
        check(last == header + "3 · ok\n\n⇒ 40", "rejected call changed state or EOF lost reply")
    text(request(io, call("control", CANARY, language="janet")))
    check(canary.read_bytes() == b"x", "Janet canary control")
    canary.unlink()
    return listing


def antigravity(p):
    config = Path("/repo/adapters/antigravity/mcp_config.json")
    plugin = json.loads(config.read_bytes())["mcpServers"]["cant"]
    with p.client(*plugin["args"]) as child:
        io = p.pipes(child)
        tools = request(io, frame("list", "tools/list", _meta={}))["tools"]
        check({t["name"] for t in tools} == {"repl", "jobs", "background"}, "wrong agy tools")
        args = dict(op="eval", code="(def answer 42) answer", toolSummary="Test Janet")
        ctx = dict(sessionId="conv-demo", cwd=str(p.cwd))
        result = request(io, frame("agy", "tools/call", name="repl", arguments={**args, **ctx}))
        check(text(result).endswith("\n\n⇒ 42"), "agy eager call")
        request(io, call("wrong", "(def answer 0)", language="monty", **ctx), -32602)
        check(text(request(io, call("again", "answer", language="janet", **ctx))).endswith("\n\n⇒ 42"),
              "agy lost state")
        check(any(w["sessionId"] == ctx["sessionId"] and w["cwd"] == ctx["cwd"]
                  for w in workspaces(p)), "wrong agy workspace")
        finish(io)


def exercise(p):
    canary = p.cwd / "mcp-canary"
    p.config.write_text('{"language":"monty"}')
    with p.daemon("monty"):
        legacy(p, "monty", "40 + 2")

    # Keep one verified Janet client alive across an orderly daemon replacement.
    with ExitStack() as clients:
        p.config.write_text('{"language":"janet"}')
        with p.daemon("janet"):
            selectors(p)
            io = start(p, clients.enter_context(p.client("mcp", "--session", SID)), direct=True)
            listing = janet(p, io, canary)
            antigravity(p)

        p.config.write_text('{"language":"monty"}')
        with p.daemon("monty"):
            p.ping()
            check(request(io, frame("cached", "tools/list")) == listing, "held client changed tools")
            stale = text(request(io, call("stale", CANARY, language="janet")), failed=True)
            check(stale.startswith("Requested REPL language 'janet', but this daemon runs Monty.") and
                  "⇒" not in stale, "held client did not reject the replacement guest")
            finish(io)
            clients.close()
            with p.client("mcp", "--session", SID) as child:
                fresh = start(p, child, direct=True)
                check(request(fresh, frame("fresh", "tools/list"), -32603) ==
                      "Janet MCP requires a running Janet daemon.", "wrong fresh discovery failure")
                finish(fresh)
            check(not canary.exists() and not workspaces(p), "rejected client reached Monty")
            legacy(p, "monty", "40 + 2")
            check(canary.read_bytes() == b"x", "Monty canary control")
