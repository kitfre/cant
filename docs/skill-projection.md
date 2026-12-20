# Skill sources and native bundles

A managed skill can share prose and name just the places where guest syntax
matters. Register the **source**, not a rendered copy, as a workbench snapshot
or a room/workspace `skills` registration. Keep templates outside native skill
discovery. Here is a complete single-language example:

```markdown
---
name: demo
description: Read the example file
---
<!--cant:skill-v1-->
Inspect it with <!--cant:slot read steel-->`(files/read "example.txt")`<!--cant:end-->.
```

Use the strict four-line workbench header with a language-neutral, plain
one-line description. The version marker must be the first body line with no
intervening whitespace. Cant removes that line including its newline. A leading
`<!--cant:skill-` declaration with the wrong version or placement is an error.
Ordinary skills are unchanged, including literal `{{name}}` and examples of
markers in prose. Inside a template `<!--cant:` is reserved, even in code.

Each slot has a unique name and one or more distinct language IDs. Both use
lowercase ASCII slugs (start with a letter, digits and single hyphens allowed,
64 bytes max). For example, a test fixture can use
`` <!--cant:slot invocation steel-->`(f 1)`<!--cant:or mock-->`f(1)`<!--cant:end--> ``.
Only the selected bytes replace the slot; put entire fenced examples, including
their language labels, inside it. There are no includes, nested slots, code
execution, Markdown parsing, escaping or recursive substitutions. Use only
Steel variants in shipped sources today. Older readers do not select variants.

```sh
cargo build --locked -p cant --bin cant
target/debug/cant skills render --language steel < skill-sources/pools.md
```

The offline command reads one complete UTF-8 skill (at most 256 KiB) and writes
only the selected document, header included. Invalid input, duplicate or missing
variants, malformed markers or an empty projected body fail with a diagnostic
and no Markdown. The renderer only removes bytes. `--language` here exercises
the renderer; it does not select or install a runtime.

## Delivery

Cant keeps original bytes across restart. After scope and membership checks it
resolves duplicates, conflicts and overrides by **source**, then projects for
the injected REPL guest ID, not the harness. Two different sources conflict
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

## Regenerating the checked-in files

From the repo root after building `cant`:

```sh
python3 scripts/skills.py
python3 scripts/skills.py --check  # also runs in CI
```

- Edit `skill-sources/pools.md` for shared guidance. The script calls the same
  offline renderer to produce `skills/pools/SKILL.md` and both plugin copies.
- `skills/steel/` is the canonical **Steel-only** guide and reference tree,
  already plain for Pi. The script copies it into the two plugin bundles,
  excluding the delegate section for both and public web for Antigravity.
  `skill-sources/{codex,antigravity}-jobs.md` replace the jobs page according
  to the bundled MCP tool profiles. This is independent of guest selection.
- Check mode compares file sets and bytes, local Markdown links, reserved
  markers and profile exclusions. Use `--cant PATH` for another local build.
  There is no generation step at package install, build or runtime.

A new guest requires its own provider, alternatives for every shared slot,
and corresponding native guides and references. Before switching guests,
select matching native bundles and prompts together and refresh stale plain
snapshots and running processes. Cant cannot infer the language of an old
unmarked document, and `skills/read` cannot switch a plugin's files.
