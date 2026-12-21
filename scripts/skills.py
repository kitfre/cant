"""Generate or check Cant's plain, checked-in native skill bundles from the repo root."""

import argparse
import ast
import json
from pathlib import Path
import re
import subprocess


SOURCES = Path("skill-sources")
LEGACY = ("steel", "monty")
NATIVE = (*LEGACY, "janet")
PROFILES = {"pi": NATIVE, "codex": LEGACY, "antigravity": NATIVE}
JANET_PAGES = {"index.md", "repl.md", "files.md", "channels.md", "room-env.md", "jobs.md"}
REPL_HEADER = """---
name: cant-repl
description: Use Cant’s active REPL to browse and edit files, analyze data, run commands and jobs, recover results and coordinate sessions in rooms.
---
"""
POOL_INTRO = """
Use `cant pool config --json` to inspect configuration and `cant pool status --json`
to check slots. A lease is exclusive, not a sandbox. Never share lease credentials.
"""
ROUTER = """
Read **only** the guide matching the language named by the active Cant `repl` tool:

{links}

For sibling links in that guide, use the same `references/<language>/` directory
under this skill. Use only enabled operations.
If the language is missing, conflicting or stale, stop and check the connection.
Never guess from the harness, switch languages or retry code in another guest.
"""


def router(guests):
    entries = "\n".join(
        f"- `{guest}` ({guest.title()}) → [{guest.title()} guide](references/{guest}/index.md)"
        for guest in guests
    )
    return ROUTER.format(links=entries)


def links(text):
    return re.findall(r"\]\(([^)#]+\.md)(?:#[^)]*)?\)", text)


def render(cant, name, guest):
    source = (SOURCES / name).read_bytes()
    data = subprocess.check_output(
        [cant, "skills", "render", "--language", guest], input=source
    ).decode()
    # The shared sources use Cant's strict four-line workbench header. Only
    # landing pages get frontmatter; references aren't discoverable skills.
    header, end, body = data.partition("\n---\n")
    if not end or not body.strip():
        raise SystemExit(f"{name}: invalid {guest} projection")
    return header + end, body.lstrip("\n")


def disabled_calls(profile):
    if profile == "pi":
        return []
    disabled = {"agents": r"\bagents[/_.][\w*]"}
    if profile == "antigravity":
        config = Path("adapters/antigravity/mcp_config.json")
        disabled.update({
            "web": r"\bweb[/_.][\w*]",
            "background.start": r"\b(?:background|jobs)[/_.]start\b",
        })
    else:
        config = Path("adapters/codex/.mcp.json")
    args = json.loads(config.read_bytes())["mcpServers"]["cant"]["args"]
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--disable", action="append", default=[])
    parser.add_argument("--background-tool", action="store_true")
    parser.add_argument("--driver")
    flags, _ = parser.parse_known_args(args)
    if set(flags.disable) != disabled.keys() or flags.background_tool != (profile == "antigravity"):
        raise SystemExit(f"{config}: unexpected MCP profile {args}")
    if profile == "antigravity" and flags.driver != "agy":
        raise SystemExit(f"{config}: expected --driver agy")
    return disabled.values()


def guide(cant, guest, profile):
    docs = {p.name: p.read_bytes().decode() for p in sorted((SOURCES / guest).glob("*.md"))}
    if guest == "janet":
        siblings = JANET_PAGES - {"index.md"}
        if docs.keys() != JANET_PAGES or not siblings.issubset(links(docs["index.md"])):
            raise SystemExit("Expected six Janet pages with sibling links from index.md")
    if profile == "pi":
        return docs

    # Both MCP packages disable delegates. Antigravity also uses its own
    # background tool and disables web search. Strip Pi-only Steel sections.
    _, docs["jobs.md"] = render(cant, f"{profile}-jobs.md", guest)
    if guest == "steel":
        text = docs["channels.md"]
        start = text.index("## Spawning Workers With `#:channel`")
        end = text.index("## Managed Sessions & Shared Rooms", start)
        docs["channels.md"] = text[:start] + text[end:]
        if profile == "antigravity":
            before, heading, web = docs["http.md"].partition("\n## Public web search and pages\n")
            if not heading or re.search(r"^ {0,3}#{1,2}(?:[ \t]|$)", web, re.MULTILINE):
                raise SystemExit("http.md: expected public web to be the final section")
            docs["http.md"] = before
    return docs


def check_content(root, docs, disabled):
    wrong_guest = {
        "steel": r"```python|\bMonty\b|\b\w+_\w+\s*\(|\bresults?\(|\b\w+\.\w+\(|\binputs\[",
        "monty": r"```scheme|\bSteel\b|#[tf]\b|#:|\((?:define\b|[\w-]+/|last-result\b|results?\b(?!\.))",
        "janet": (r"```(?:python|scheme)|\b(?:Steel|Monty)\b|#[tf]\b|#:|\binputs\[|\b\w+\.\w+\("
                  r"|\b\w+_\w+\(|\((?:define|lambda|last-result|room/set(?:-fn)?|background/start|system/exec)\b"),
    }
    for name, text in docs.items():
        forbidden = ["<!--cant:", *disabled]
        if name != Path("SKILL.md"):
            guest = name.parent.name
            forbidden.extend([wrong_guest[guest], r"\A---\r?\n"])
            if name.name == "SKILL.md":
                raise SystemExit(f"{root / name}: nested native skill")
            if not text.strip():
                raise SystemExit(f"{root / name}: empty reference")
            if guest != "janet":
                forbidden.append(r"```janet|\bJanet\b|\((?:defn?|doc|room/put|room/publish-fn|results/last)\b")
            if guest == "monty":
                # Also check inline examples and code embedded in JSON requests.
                # Allow dotted methods like files.read_many and keyword options.
                forbidden.append(r"(?<![.\w])(?:[a-z]\w*_\w+|results?)\s*\(")
            for code in re.findall(r"^```python\n(.*?)^```", text, re.M | re.S):
                ast.parse(code, filename=str(root / name))
        for pattern in forbidden:
            if match := re.search(pattern, text):
                raise SystemExit(f"{root / name}: unexpected {match[0]!r}")
        for link in links(text):
            if name != Path("SKILL.md") and Path(link).name != link:
                raise SystemExit(f"{root / name}: expected sibling reference {link!r}")
            if name.parent / link not in docs:
                raise SystemExit(f"{root / name}: missing reference {link!r}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="report drift without writing")
    parser.add_argument("--cant", default="target/debug/cant")
    args = parser.parse_args()
    pi = json.loads(Path("adapters/pi/package.json").read_bytes())["pi"]
    if pi["skills"] != ["../../skills/repl", "../../skills/pools"]:
        raise SystemExit("Unexpected Pi skill registration")
    pools = {guest: render(args.cant, "pools.md", guest) for guest in NATIVE}
    pool_header = pools["steel"][0]
    if any(header != pool_header for header, _ in pools.values()):
        raise SystemExit("Expected one neutral pool header")
    problems = []
    for profile, guests in PROFILES.items():
        landing = router(guests)
        disabled = disabled_calls(profile)
        parent = Path("skills") if profile == "pi" else Path("adapters") / profile / "skills"
        bundles = {
            "repl": {Path("SKILL.md"): REPL_HEADER + landing},
            "pools": {Path("SKILL.md"): pool_header + POOL_INTRO + landing},
        }
        for guest in guests:
            refs = Path("references") / guest
            bundles["pools"][refs / "index.md"] = pools[guest][1]
            for file, text in guide(args.cant, guest, profile).items():
                bundles["repl"][refs / file] = text

        expected = {}
        for name, docs in bundles.items():
            root = parent / (name if profile == "pi" else f"cant-{name}")
            check_content(root, docs, disabled)
            expected.update({root / rel: text.encode() for rel, text in docs.items()})
        # Check the whole native directory, including obsolete guest bundles.
        for file in [parent, *parent.rglob("*")]:
            if file.is_symlink() or (file.is_file() and file not in expected):
                raise SystemExit(f"Unexpected native skill file: {file}")
        for file, data in expected.items():
            if file.is_file() and file.read_bytes() == data:
                continue
            if args.check:
                problems.append(str(file))
            else:
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(data)
    if problems:
        raise SystemExit("Missing or stale skill files:\n" + "\n".join(problems))


if __name__ == "__main__":
    main()
