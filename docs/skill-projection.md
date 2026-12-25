# Skill sources and native bundles

A managed skill can share prose and name just the places where guest syntax
matters. Register the **source**, not a rendered copy, as a workbench snapshot
or a room/workspace `skills` registration. Keep templates outside native skill
discovery. Here is a complete three-language example:

```markdown
---
name: demo
description: Read the example file
---
<!--cant:skill-v1-->
Inspect it with <!--cant:slot read janet-->`(get (files/read "example.txt") :text)`<!--cant:or monty-->`files.read("example.txt").text`<!--cant:or psychoscript-->`cant().files.read({path: "example.txt"}).text`<!--cant:end-->.
```

Use the strict four-line workbench header with a language-neutral, plain
one-line description. The version marker must be the first body line with no
intervening whitespace. Cant removes that line including its newline. A leading
`<!--cant:skill-` declaration with the wrong version or placement is an error.
Ordinary skills are unchanged, including literal `{{name}}` and examples of
markers in prose. Inside a template `<!--cant:` is reserved, even in code.

Each slot has a unique name and one or more distinct language IDs. Both use
lowercase ASCII slugs (start with a letter, digits and single hyphens allowed,
64 bytes max). Only the selected bytes replace the slot; put entire fenced
examples, including their language labels, inside it. There are no includes,
nested slots, code execution, Markdown parsing, escaping or recursive
substitutions. Include every guest the template supports in **every** slot:
`janet`, `monty` and `psychoscript` for the shared pool and profile jobs guides.
Older readers do not select variants.

```sh
cargo build --locked -p cant --bin cant
target/debug/cant skills render --language janet < skill-sources/pools.md
target/debug/cant skills render --language monty < skill-sources/pools.md
target/debug/cant skills render --language psychoscript < skill-sources/pools.md
```

The offline command reads one complete UTF-8 skill (at most 256 KiB) and writes
only the selected document, header included. Invalid input, duplicate or missing
variants, malformed markers or an empty projected body fail with a diagnostic
and no Markdown. The renderer only removes bytes. `--language` here exercises
the renderer; it does not select or install a runtime.

## Delivery

Cant keeps original bytes across restart. After scope and membership checks it
resolves duplicates, conflicts and overrides by **source**, then projects for
the active REPL guest ID, not the harness. Two different sources conflict
even if they render alike. The digest in `skills/list` and `skills/read` still
identifies reviewed source. A missing or invalid projection is unavailable even
if explicitly enabled. The bounded launch notice names withheld templates. Live
reads resolve again; the launch index and Pi staging are process snapshots. Pi
normalizes the header as usual but stages only the selected body. Managed
registrations have no filesystem path or bundled reference resolver.

Native harnesses read files independently. Use only **plain Markdown** there.
Cant does not rewrite local files or mediate direct reads. It withholds discovered
templates from its catalog delivery and Pi package replay; suppression for native
Codex and Antigravity skills is advisory, not an access boundary. Don't register
a plain native copy alongside its same-named managed source.

Each bundled profile exposes one `cant-repl` and one `cant-pools` landing page.
Both point to plain `references/<guest>/index.md` guides for Janet, Monty and
PsychoScript. Only follow the one matching the live tool. Reference files are
not skills. Do not advertise a second guest or bypass disabled, conflicted or
unavailable skills via other copies.

## Regenerating the checked-in files

From the repo root after building `cant`:

```sh
python3 scripts/skills.py
python3 scripts/skills.py --check  # also runs in CI
```

- Edit `skill-sources/{janet,monty,psychoscript}/` for guest-specific REPL
  guides. Use sibling links. The generator writes `skills/{repl,pools}/` for
  Pi and `adapters/{codex,antigravity}/skills/cant-{repl,pools}/` for MCP clients.
- Edit `skill-sources/pools.md` for shared pool guidance. The generator uses
  the offline renderer to produce all three guides from one template. Likewise,
  `skill-sources/{codex,antigravity}-jobs.md` replace the default jobs page
  with the corresponding profile's guidance. Only the body goes in a reference.
  Neither MCP profile offers Cant one-shot delegates. Antigravity disables
  web search and starts commands via its `background` MCP tool, not inside
  the REPL. Pi and Codex use `cant().background.start` for JavaScript. The
  live tool catalog and caller permissions still apply; a guide does not
  enable a driver, worker or session operation.
- Check mode compares file sets and bytes, Pi registration, local Markdown
  links, reserved markers, guest syntax, retired call forms and profile exclusions.
  Remove obsolete bundles explicitly; the script never deletes unexpected files. Use
  `--cant PATH` for another local build. No runtime or install-time generation is needed.

For opt-in runtime checks, use matching builds from a trusted checkout. The
default check uses Janet and Monty. For `--with-psychoscript`, put **all three**
runners beside `cant`: `cant-janet-runner`, `cant-monty-runner` and the optional
[`cant-psychoscript-runner`](psychoscript.md).

```sh
python3 scripts/test-skill-examples.py --cant target/release/cant
python3 scripts/test-skill-examples.py --cant target/debug/cant --with-psychoscript
```

This checks the generated bundles, then exercises profile discovery and
selected read-only examples in separate temporary workspaces and daemons.
PsychoScript coverage is limited to profile discovery and the read-only guide:
the three JSON requests under **Start small**, then a second call to `readText`.
It does not test JavaScript apps. Only Janet and Monty exercise preview mounts
and one-shot computations. No job, network, pool or delegation recipes run.

When switching guests, refresh cached plugin copies and stale workbench
registrations, reload clients and restage managed sessions. Cant cannot infer
the language of an old unmarked document, and `skills/read` cannot switch a
plugin's files.
