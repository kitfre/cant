---
name: cant-steel
description: "Use Cant’s Steel REPL to search and browse source (grep, excerpt, ls), filter, group, join and summarize records or CSV/JSONL, explore large results and logs, recover work, edit files, run processes and coordinate agents."
---

# Cant Steel Scheme REPL

Use native slash/kebab-case procedures in the `cant` `repl` tool. Load targeted references in `references/` when needed:

- [Language and values](references/language.md) — discovery, records, inputs, macros, errors, bindings.
- [Text and data](references/data.md) — string/JSON/collection recipes.
- [Repository files](references/files.md) — exact reads, batching, guarded mutations.
- [Processes and output](references/shell-and-output.md) — argv, pipelines, bounded output.
- [Scripts](references/scripts.md) — executable files and inline interpreters.
- [REPL](references/repl.md) — retained state, inspection, native redefinition, explicit loss.
- [Network](references/http.md) — HTTP requests and optional web search/fetch.
- [Jobs](references/jobs.md) — background processes and delegated work.
- [Peers and channels](references/channels.md) — discovering other local agents, opening channels/rooms, workbench rooms, waiting for replies, and attaching spawned workers.
- [Shared room environment](references/room-env.md) — publishing live values/functions (`room/def`, `room/share`, `room/use`), pinning room computations, deltas, stale reads, and `room/watch` wakeups.

## Browse source first

Prefer these views over shelling out to `rg`, `sed -n`, `cat` or `ls`. They print compactly and keep structured results. Use them alone or together:

```scheme
(parallel-calls
  (grep "TODO|FIXME" "src" "tests" #:context 2 #:limit 30)
  (excerpt "README.md" 1 20)
  (ls "src"))
```

`grep` uses ripgrep and returns a list of hits. `excerpt` reads **1-based, inclusive** lines; `slice` is for lists. `ls` returns a record with `entries`. Use `op=describe` on each name or see [file recipes](references/files.md).

## Start with the data

Prefer a small Steel pipeline over a script for routine analysis. `->>` threads the list last. Projectors such as `group-by`, `pluck` and `sort-by` accept a field name or a function **first**. Use `op: "describe", name: "group-by"` for pure library help and `capabilities/describe` for host calls.

```scheme
(define rows (json-parse (input 'rows)))
(define valid (filter (lambda (row) (get row 'ok)) rows))
(->> valid (group-by 'team)
     (map-values (lambda (xs) (stats/describe (pluck 'score xs)))))
```

- **Count or rank:** `(frequencies (pluck 'team rows))`, `(page (sort-by 'score rows) #:limit 5)`, `(distinct-by 'id rows)`, `(get-in row '(meta id))`. See [data](references/data.md) for CSV, JSONL, joins, stats and templates.
- **Inspect, don't rerun:** `(results)` lists recent data; use `(shape (result 42))`, `(page rows #:offset 20)`, `(table rows #:columns '(team score))`, `(lines text #:start 50)`. Use `define` to keep important values. See [recovery](references/repl.md).
- **Large logs:** opt into `#:capture #t` on `system/exec` or `scripts/run` and use `output/search` on the artifact ID. A retained preview cannot undo process truncation. See [output](references/shell-and-output.md).

## Quick Rules

- Prefer discovered slash/kebab-case procedures: `(files/read "README.md" #:limit 80)`. Use `(capabilities/describe 'files/read)` (or `op=describe`) to check exact `resultShape` and schemas.
- Prefer pure descriptor constructors (`scripts/inline`, `scripts/file`, `system/exec-step`, `system/script-step`, `replace-text`) over manually spelling JSON tags.
- Use `(get rec 'k default)` for optional fields, `(has? rec 'k)` / `(keys rec)` to inspect hashes, and `(bound? 'sym)` to check whether a symbol or macro is defined.
- Ordinary calls and `map`/`apply` are sequential; use `(parallel-calls #:limit 4 ...)` for concurrent independent capability calls.
- Put multi-line text, edits, prompts, or regexes in `inputs` instead of escaping strings—e.g. `inputs: {"old": "...", "new": "..."}` with `(files/edit "f.rs" (list (replace-text (input 'old) (input 'new))))` or `(sessions/prompt id (input 'prompt))`.
- Keep intermediates in `let` and return compact summaries; define reusable bindings with `define`.
