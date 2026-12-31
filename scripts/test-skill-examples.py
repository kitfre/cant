"""Exercise selected documentation against a matched Cant release, not CPython."""

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import socket
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]


def fences(path, language, heading):
    text = path.read_text().split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]
    return re.findall(rf"^```{language}\n(.*?)^```$", text, re.M | re.S)


def rpc(path, **message):
    body = json.dumps(message).encode()
    req = (
        f"POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
        f"Connection: close\r\n\r\n"
    ).encode() + body
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(30)
        client.connect(str(path))
        client.sendall(req)
        chunks = []
        while True:
            chunk = client.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    raw = b"".join(chunks)
    _, sep, payload = raw.partition(b"\r\n\r\n")
    if not sep:
        raise RuntimeError(f"malformed HTTP response from {path}")
    return json.loads(payload)


# These are fixtures, not guide snippets. Only --check-runtime starts jobs or writes room data.
CELLS = {
    "janet": dict(
        seed='(files/write "sample" "seed") (def saved (get (files/read "sample") :text)) saved',
        start='(def task (jobs/start ["cat" "sample"] :notify :off))',
        status='(get (jobs/tail (get task :id)) :status)',
        output='(get (jobs/tail (get task :id)) :output)',
        publish='(channels/open :name "orchard") (room/put "room/sample" saved :channel "#orchard" :based-on 0)',
        receive='(channels/join "#orchard") (room/get "room/sample" :channel "#orchard")',
        cold='(string saved ":" (get (files/read "sample") :text))',
    ),
    "monty": dict(
        seed='files.write("sample", "seed")\nsaved = files.read("sample").text\nsaved',
        start='task = jobs.start(["cat", "sample"], notify="off")',
        status='jobs.tail(task.id).status',
        output='jobs.tail(task.id).output',
        publish='channels.open(name="orchard")\nroom.set("room/sample", saved, channel="#orchard", based_on=0)',
        receive='channels.join("#orchard")\nroom.get("room/sample", channel="#orchard")',
        cold='saved + ":" + files.read("sample").text',
    ),
    "lua": dict(
        seed='files.write{path="sample", content="seed"}; saved = files.read{path="sample"}.text; return saved',
        start='task = background.start{script="cat", args={"sample"}, notify="off"}',
        status='jobs.tail{id=task.id}.status',
        output='jobs.tail{id=task.id}.output',
        publish='channels.open{name="orchard"}; room.set{name="room/sample", value=saved, channel="#orchard", basedOn=0}',
        receive='channels.join{channel="#orchard"}; return room.get{key="room/sample", channel="#orchard"}',
        cold='saved .. ":" .. files.read{path="sample"}.text',
    ),
    "psychoscript": dict(
        seed='cant().files.write({path:"sample", content:"seed"}); '
             'const saved = cant().files.read({path:"sample"}).text; saved',
        start='const task = cant().background.start({script:"cat", args:["sample"], notify:"off"})',
        status='cant().jobs.tail({id:task.id}).status',
        output='cant().jobs.tail({id:task.id}).output',
        publish='cant().channels.open({name:"orchard"}); '
                'cant().room.set({name:"room/sample", value:saved, channel:"#orchard", basedOn:0})',
        receive='cant().channels.join({channel:"#orchard"}); '
                'cant().room.get({key:"room/sample", channel:"#orchard"})',
        cold='saved + ":" + cant().files.read({path:"sample"}).text',
    ),
}


def exercise_runtime(guest, work, submit, cli, pid):
    cells = CELLS[guest]

    def evaluate(name, session="writer"):
        reply = submit(dict(op="eval", code=cells[name]), session)
        assert reply.get("status") == "ok", (guest, name, reply)
        return reply["rawValue"]["preview"]

    def text(value):
        return value if guest == "monty" else json.dumps(value)

    sample = work / "sample"
    denied = submit(dict(op="eval", code=cells["seed"]), "restricted", ["files.write"])
    assert denied.get("status") == "error" and "write" in denied["text"], denied
    assert not sample.exists(), guest
    assert evaluate("seed") == text("seed") and sample.read_text() == "seed", guest
    evaluate("start")
    deadline = time.monotonic() + 10
    while (status := evaluate("status")) == text("running") and time.monotonic() < deadline:
        time.sleep(0.05)
    assert status == text("succeeded"), (guest, status)
    assert evaluate("output") == text("seed"), guest
    evaluate("publish")
    assert evaluate("receive", "reader") == text("seed"), guest

    # A fresh workspace loses saved; replaying the seed cell overwrites the marker.
    cli("shutdown")
    sample.write_text("changed")
    pong = json.loads(cli("ping"))
    assert pong["languages"] == [guest] and pong["pid"] != pid, pong
    assert evaluate("cold") == text("seed:changed"), guest
    print(f"{guest}: files, denied write, job, two-session room and cold restore without replay passed")


def exercise(cant, guest, work, check_runtime):
    runner = cant.with_name(f"cant-{guest}-runner").resolve(strict=True)
    config = work / "config.json"
    config.write_text(json.dumps({"language": guest}))
    path = work / "cant.sock"
    data = work / "data"
    data.mkdir(mode=0o700)
    env = dict(PATH=os.defpath, HOME=str(work), TMPDIR=str(work), XDG_CONFIG_HOME=str(work),
               CANT_SOCKET=str(path), CANT_CONFIG=str(config), CANT_DATA_DIR=str(data))
    (work / "README.md").write_text("# Sample\n## Install\n")
    (work / "src").mkdir()
    (work / "tests").mkdir()
    (work / "src/demo.rs").write_text("// TODO: sample\nstruct Demo;\n")

    def run(*argv, data=None):
        return subprocess.run(argv, cwd=work, env=env, check=True, timeout=30,
                              input=data, stdout=subprocess.PIPE).stdout

    def submit(body, session, disabled=()):
        key = dict(sessionId=session, cwd=str(work), language=guest, disabledNamespaces=disabled)
        return rpc(path, type="repl", key=key, request=body)

    def reply_for(body, session="guide", disabled=()):
        reply = submit(body, session, disabled)
        assert reply.get("status") == "ok", reply
        return reply

    def request(body, session="guide", disabled=()):
        return reply_for(body, session=session, disabled=disabled)["rawValue"]

    def evaluate(code):
        return request(dict(op="eval", code=code))

    # Use only these read-only sections. Other examples send messages or start jobs.
    guide = ROOT / "skills/repl/references" / guest
    readme = ROOT / "docs/walkthrough.md"
    protocol = ROOT / "docs/client-protocol.md"
    monty = guest == "monty"
    try:
        pong = json.loads(run(cant, "ping"))
        assert pong["languages"] == [guest], pong
        if check_runtime:
            exercise_runtime(guest, work, submit, lambda cmd: run(cant, cmd), pong["pid"])

        # Probe the profile's public spellings without invoking any of them.
        for profile, filename in [("codex", ".mcp.json"), ("antigravity", "mcp_config.json")]:
            mcp = json.loads((ROOT / "adapters" / profile / filename).read_text())
            args = mcp["mcpServers"]["cant"]["args"]
            disabled = [args[i + 1] for i, arg in enumerate(args) if arg == "--disable"]
            names = ["agents.start", "jobs.start", "web.search", "jobs.list"]
            if guest == "janet":
                names = [name.replace(".", "/") for name in names]
            elif guest in ("lua", "psychoscript"):
                names[1] = "background.start"
            for name, visible in zip(names, [False, profile == "codex", profile == "codex", True]):
                reply = submit(dict(op="describe", name=name), profile, disabled)
                found = reply.get("status") == "ok" and reply["rawValue"]["kind"] != "missing"
                assert found == visible, (profile, name, reply)

        if guest == "lua":
            code, = fences(guide / "index.md", "lua", "Read a few lines")
            assert "## Install" in evaluate(code)["preview"]
            assert request(dict(op="describe", name="files.read"))["capability"]["apiPath"] == "files.read"
            mounts = map(json.loads, fences(protocol, "json", "Client-mounted helpers and previews"))
            mount, = [m for m in mounts if m["language"] == guest]
            assert rpc(path, **mount)["type"] == "prelude_mounted"
            expected = {"kind": "demo.card/v1", "text": "North"}
            result = request(dict(op="eval", code='card=demo.card; return card("North")'), "helpers")
            assert result["value"] == expected and "view" not in result, result
            run(cant, "shutdown")
            run(cant, "ping")
            assert request(dict(op="eval", code='card("North")'), "helpers")["value"] == expected
            payload = dict(language=guest, source="function(s) return demo.card(s.label) end",
                           state={"label": "North"}, preludes=rpc(path, type="list_preludes")["preludes"])
            assert json.loads(run(runner, "--room-compute", data=json.dumps(payload).encode())) == expected
            print("lua: skill examples, profile discovery, cold mount and one-shot compute passed")
            return
        if guest == "psychoscript":
            examples = fences(guide / "index.md", "json", "Start small")
            search, describe, read = map(json.loads, examples)
            assert "files.read" in reply_for(search)["text"]
            assert request(describe)["capability"]["apiPath"] == "files.read"
            assert "## Install" in request(read)["preview"]
            assert "## Install" in evaluate('readText("README.md")')["preview"]
            print(f"{guest}: skill examples and profile discovery passed")
            return
        if monty:
            start, headings = fences(guide / "index.md", "python", "Start small")
            assert "## Install" in evaluate(start)["preview"]
            assert "## Install" in evaluate(headings)["preview"]
            # files.read counts the empty line after the final newline.
            totals = "cant.to_wire(readme)['totalLines'] == readme.total_lines == 3"
            assert evaluate(totals)["preview"] == "True"
            scan, = fences(guide / "files.md", "python", "Search by pattern")
            assert "demo.rs" in evaluate(scan)["preview"]
            assert evaluate("scan.matches[0].line")["preview"] == "1"
            snapshot, = fences(guide / "channels.md", "python", "Shared rooms")
            assert "pending" in evaluate(snapshot)["preview"]
            literal, = fences(guide / "index.md", "json", "Start small")
            assert request(json.loads(literal))["preview"] == "[7]"
            assert evaluate("results.last()[0]")["preview"] == "7"
        else:
            read_lines, doc_call = fences(guide / "index.md", "janet", "Read a few lines")
            assert "## Install" in evaluate(read_lines)["preview"]
            assert "(files/read" in reply_for(dict(op="eval", code=doc_call))["text"]
            scan, = fences(guide / "files.md", "janet", "Find the relevant lines")
            evaluate(scan)
            literal, = fences(guide / "repl.md", "json", "Pass text without quoting it as code")
            assert "(+ 1 2)" in request(json.loads(literal))["preview"]

        # Check the CLI examples as two guest submissions, never as a shell script.
        janet_sh, python = fences(readme, "sh", "1. Keep state between runs")[:2]
        words = shlex.split(python if monty else janet_sh)
        assert len(words) == 10
        for offset, expected in [(0, "1"), (5, "## Install")]:
            assert words[offset:offset + 4] == ["cant", "repl", "--language", guest]
            assert expected in evaluate(words[offset + 4])["preview"]
        code = 'len(inputs["label"])' if monty else '(length (get inputs "label"))'
        assert f"`{code}`" in readme.read_text()
        assert request(dict(op="eval", code=code, inputs={"label": "hello"}))["preview"] == "5"

        # Use a fresh workspace after mounting. Compute separately, with no live bridge.
        mounts = map(json.loads, fences(protocol, "json", "Client-mounted helpers and previews"))
        mount, = [m for m in mounts if m["language"] == guest]
        assert rpc(path, **mount)["type"] == "prelude_mounted"
        code = 'demo.card("North")' if monty else '(demo/card "North")'
        assert f"`{code}`" in protocol.read_text()
        card = request(dict(op="eval", code=code), "preview")
        expected = {"kind": "demo.card/v1", "text": "North"}
        assert card["view"] == expected
        if monty:
            assert "view" not in request(dict(op="eval", code=json.dumps(expected)), "preview")
        source = ("lambda state: demo.card(state['label'])" if monty
                  else '(fn [s] (demo/card (get s "label")))')
        payload = dict(language=guest, source=source, state={"label": "North"},
                       preludes=rpc(path, type="list_preludes")["preludes"])
        assert json.loads(run(runner, "--room-compute", data=json.dumps(payload).encode())) == expected
    finally:
        run(cant, "shutdown")
    print(f"{guest}: skill examples, profile discovery, preview and one-shot compute passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cant", required=True, type=Path)
    parser.add_argument("--with-psychoscript", action="store_true", help="also exercise the optional JS runner")
    parser.add_argument("--check-runtime", action="store_true", help="probe all registered guests, including jobs, rooms and cold restore")
    args = parser.parse_args()
    cant = args.cant.resolve(strict=True)
    if not __debug__:
        raise SystemExit("Run without Python optimization so assertions are enabled")
    with tempfile.TemporaryDirectory(prefix="cant-guide-", dir="/var/tmp") as tmp:
        env = dict(PATH=os.defpath, HOME=tmp, TMPDIR=tmp, XDG_CONFIG_HOME=tmp)
        subprocess.run([sys.executable, "-I", "scripts/skills.py", "--cant", cant, "--check"],
                       check=True, cwd=ROOT, env=env)
        if args.check_runtime:
            catalog = json.loads(subprocess.check_output([cant, "sdk", "catalog"], env=env, timeout=30))
            guests = [entry["id"] for entry in catalog["guests"]]
            assert set(guests) == CELLS.keys(), ("runtime fixtures differ from catalog", guests, list(CELLS))
        else:
            guests = ["janet", "monty", "lua"]
            if args.with_psychoscript:
                guests.append("psychoscript")
        for guest in guests:
            work = Path(tmp).resolve() / guest
            work.mkdir()
            exercise(cant, guest, work, args.check_runtime)


if __name__ == "__main__":
    main()
