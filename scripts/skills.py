"""Generate or check Cant's plain, checked-in Steel skill bundles from the repo root."""

import argparse
from pathlib import Path
import re
import subprocess


SOURCES = Path("skill-sources")
PI = Path("skills")


def steel_docs(profile):
    # Pi's discoverable Steel-only guide and references are already plain Markdown.
    root = PI / "steel"
    docs = {p.relative_to(root): p.read_bytes() for p in sorted(root.rglob("*.md"))}
    if profile == "pi":
        return docs

    # Both MCP packages disable delegates. Antigravity also uses its own
    # background tool and disables web search. These are not guest variants.
    refs = Path("references")
    docs[refs / "jobs.md"] = (SOURCES / f"{profile}-jobs.md").read_bytes()
    channels = refs / "channels.md"
    text = docs[channels]
    start = text.index(b"## Spawning Workers With `#:channel`")
    end = text.index(b"## Managed Sessions & Shared Rooms", start)
    docs[channels] = text[:start] + text[end:]
    if profile == "antigravity":
        http = refs / "http.md"
        text = docs[http]
        docs[http] = text[:text.index(b"\n## Public web search and pages")]
    return docs


def check_content(profile, docs):
    forbidden = [b"<!--cant:"]
    if profile != "pi":
        forbidden += [b"(agents/"]
    if profile == "antigravity":
        forbidden += [b"(web/", b"(background/start"]
    for name, data in docs.items():
        for token in forbidden:
            if token in data:
                raise SystemExit(f"{profile}/{name}: unexpected {token!r}")
        for link in re.findall(rb"\]\(([^)#]+\.md)(?:#[^)]*)?\)", data):
            if name.parent / link.decode() not in docs:
                raise SystemExit(f"{profile}/{name}: missing reference {link!r}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="report drift without writing")
    parser.add_argument("--cant", default="target/debug/cant")
    args = parser.parse_args()
    pools = subprocess.check_output(
        [args.cant, "skills", "render", "--language", "steel"],
        input=(SOURCES / "pools.md").read_bytes(),
    )
    problems = []
    for profile in ("pi", "codex", "antigravity"):
        parent = PI if profile == "pi" else Path("adapters") / profile / "skills"
        for name, docs in (("steel", steel_docs(profile)), ("pools", {Path("SKILL.md"): pools})):
            root = parent / (name if profile == "pi" else f"cant-{name}")
            check_content(profile, docs)
            for file in sorted(root.rglob("*")):
                if file.is_symlink() or (file.is_file() and file.relative_to(root) not in docs):
                    raise SystemExit(f"Unexpected native skill file: {file}")
            for rel, data in docs.items():
                file = root / rel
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
