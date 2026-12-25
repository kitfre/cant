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


ROOT = Path(__file__).resolve().parents[1]


def fences(path, language, heading):
    text = path.read_text().split(f"## {heading}\n", 1)[1].split("\n## ", 1)[0]
    return re.findall(rf"^```{language}\n(.*?)^```$", text, re.M | re.S)


def rpc(path, **message):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(30)
        client.connect(str(path))
        client.sendall(json.dumps(message).encode() + b"\n")
        with client.makefile("rb") as replies:
            return json.loads(replies.readline())


def exercise(cant, guest, work):
    runner = cant.with_name(f"cant-{guest}-runner").resolve(strict=True)
    config = work / "config.json"
    config.write_text(json.dumps({"language": guest}))
    path = work / "cant.sock"
    data = work / "data"
    data.mkdir(mode=0o700)
    env = dict(PATH=os.defpath, HOME=str(work), TMPDIR=str(work), CANT_SOCKET=str(path),
               CANT_CONFIG=str(config), CANT_DATA_DIR=str(data))
    (work / "README.md").write_text("# Sample\n## Install\n")
    (work / "src").mkdir()
    (work / "tests").mkdir()
    (work / "src/demo.rs").write_text("// TODO: sample\nstruct Demo;\n")

    def run(*argv, data=None):
        return subprocess.run(argv, cwd=work, env=env, check=True, timeout=30,
                              input=data, stdout=subprocess.PIPE).stdout

    def reply_for(body, session="guide", disabled=()):
        key = dict(sessionId=session, cwd=str(work), language=guest, disabledNamespaces=disabled)
        reply = rpc(path, type="repl", key=key, request=body)
        assert reply.get("status") == "ok", reply
        return reply

    def request(body, session="guide", disabled=()):
        return reply_for(body, session=session, disabled=disabled)["rawValue"]

    def evaluate(code):
        return request(dict(op="eval", code=code))

    # Use only these read-only sections. Other examples send messages or start jobs.
    guide = ROOT / "skills/repl/references" / guest
    readme = ROOT / "README.md"
    protocol = ROOT / "docs/client-protocol.md"
    monty = guest == "monty"
    try:
        assert json.loads(run(cant, "ping"))["languages"] == [guest]
        # Probe the profile's public spellings without invoking any of them.
        for profile, filename in [("codex", ".mcp.json"), ("antigravity", "mcp_config.json")]:
            mcp = json.loads((ROOT / "adapters" / profile / filename).read_text())
            args = mcp["mcpServers"]["cant"]["args"]
            disabled = [args[i + 1] for i, arg in enumerate(args) if arg == "--disable"]
            names = ["agents.start", "jobs.start", "web.search", "jobs.list"]
            if guest == "janet":
                names = [name.replace(".", "/") for name in names]
            elif guest == "psychoscript":
                names[1] = "background.start"
            for name, visible in zip(names, [False, profile == "codex", profile == "codex", True]):
                reply = rpc(path, type="repl",
                            key=dict(sessionId=profile, cwd=str(work), language=guest,
                                     disabledNamespaces=disabled),
                            request=dict(op="describe", name=name))
                found = reply.get("status") == "ok" and reply["rawValue"]["kind"] != "missing"
                assert found == visible, (profile, name, reply)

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
        janet_sh, python = fences(readme, "sh", "Keeping data across turns")
        words = shlex.split(python if monty else janet_sh)
        assert len(words) == 10
        for offset, expected in [(0, "1"), (5, "## Install")]:
            assert words[offset:offset + 4] == ["cant", "repl", "--language", guest]
            assert expected in evaluate(words[offset + 4])["preview"]
        code = "len(inputs['label'])" if monty else '(length (get inputs "label"))'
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
    args = parser.parse_args()
    cant = args.cant.resolve(strict=True)
    if not __debug__:
        raise SystemExit("Run without Python optimization so assertions are enabled")
    with tempfile.TemporaryDirectory(prefix="cant-guide-", dir="/var/tmp") as tmp:
        subprocess.run([sys.executable, "-I", "scripts/skills.py", "--cant", cant, "--check"],
                       check=True, cwd=ROOT, env=dict(PATH=os.defpath, HOME=tmp, TMPDIR=tmp))
        guests = ["janet", "monty"]
        if args.with_psychoscript:
            guests.append("psychoscript")
        for guest in guests:
            work = Path(tmp).resolve() / guest
            work.mkdir()
            exercise(cant, guest, work)


if __name__ == "__main__":
    main()
