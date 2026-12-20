# Steel REPL

Definitions persist between evaluations in the same workspace.

## Small, explicit submissions

Call `repl` with `op: "eval"`, `code`, and optional literal-string `inputs`:

```json
{"op":"eval","code":"(define items (json-parse (input 'source))) (length items)","inputs":{"source":"[1,2,3]"}}
```

Later in the same live workspace:

```json
{"op":"eval","code":"(map (lambda (x) (* x 2)) items)"}
```

Submissions are sequential. Inputs refresh each time; a saved procedure using the supplied
`input` helper sees current inputs. Use `define` for long-lived data; recent result snapshots are bounded. Results are bounded native Steel text, not JSON envelopes. Top-level strings display
as multiline text; nested strings remain quoted. Return `(get (files/read "path") 'text)` for
file contents. Use `(print value ...)` for explicit bounded output; `console-log` remains a
JSON-only compatibility name. Ordinary port writers are still discarded. A compact header identifies
the workspace, generation/submission (g1/#5), and outcome. Previews are not replayable source.

## Look before executing

- `{"op":"inspect","origin":"user","offset":0,"limit":20}` inventories user bindings.
- `{"op":"inspect","name":"items"}` targets one binding.
- `{"op":"search","query":"map","origin":"all","offset":0,"limit":20}` searches known metadata.
- `{"op":"describe","name":"map"}` asks for available metadata, not an inferred perfect signature.
- `{"op":"history","offset":0,"limit":20}` lists retained submissions; use `id` to retrieve source.
- `{"op":"reset"}` discards the workspace/history and starts a new generation.
- `{"op":"close"}` releases state; a later explicit eval can start fresh.

`inspect`, `search`, and `describe` are passive and bounded. They do not evaluate expressions
or expand executable macros. Missing metadata is unknown, not proof of a missing callable.
An inventory is neither a complete lexical environment nor a complete executable-macro list.
Follow pagination/truncation markers; do not dump the whole standard library or all captures.
History preserves submitted source, not reconstructed closure dependencies, and never replays it.

## Redefinition is native Steel

```scheme
;; First submission
(define x 10)
(define (read-x) x)
;; Later submission
(define x 20)
(list x (read-x)) ; (20 10)
```

Old compiled closures can retain old bindings. Redefine dependents explicitly if needed.
`set!` is not a repair for closures after shadowing. Do not blindly rerun definitions that
perform host effects, and do not assume builtin docs still describe a shadowed binding.

## Explore a result without repeating work

Look at the `g2/#42` header: 42 is the submission ID. `(results)` lists recent retained IDs, types and sizes newest first. `(result 42)` retrieves that value, not its preview. `(last-result)` retrieves the newest retained value, not necessarily the previous submission. Even inventory and inspection **expressions** can become new results; `define` a useful value promptly. Avoid naming variables `result`, `lines` or `table` as this shadows the helpers.

```scheme
(define rows (result 42))
(shape rows #:depth 2)                  ; bounded, sampled; not a schema guarantee
(page rows #:offset 20 #:limit 10)       ; list/vector, zero-based
(sample rows 5)                         ; evenly spaced, not random
(table rows #:columns '(id score) #:limit 8)
(lines (input 'log) #:start 1 #:count 40) ; one-based text lines
```

Up to 16 successful non-void immutable data snapshots, 4 MiB total, FIFO. Values over 65,536 nodes or depth 64, executable/opaque or mutable values can be skipped. Missing IDs error. `page`, `sample` and `lines` accept at most 4096 items; `table` renders up to 16 columns and 100 rows. Display limits still apply. If a command's `stdoutTruncated` is true, use an existing output artifact or change the capture strategy, not `result`.

## Recovery is explicit

Adapter and reply operations can appear, disappear and reconnect without resetting Steel. A saved procedure can work again when the same contract returns. `bound?` tests for a binding, not permission or availability. Check `capabilities/describe` for the current compatible operations. A conflicting name, owner, tool, input schema or positional contract is withheld for this generation; use a fresh name and path instead.

`AdapterBusyError` means that call was not sent; other actions in the evaluation may already have run. A `ReplPreparationError` for an oversized runner frame means nothing was submitted. Shorten the input or reduce the adapter catalog; your bindings and submission number are unchanged.

An evaluation error can leave partial state; inspect before retrying. Each submission has 120 s excluding outstanding host calls and a 62-minute absolute wall limit. The native runner also has a separate lifetime CPU limit. Prefer `background/start` for long jobs. On a runner crash or a change to built-in bindings (`catalog_changed`), bindings, results and output captures are lost. Bounded source history (100 submissions / 1 MiB) retains generation and status, not literal inputs or closure dependencies. Check `sourceTruncated` before using a history entry. Host effects are never rolled back or replayed.

`(workspace/stats)` reports this generation's lifetime usage (`evaluations`/`maxEvaluations`, `sourceBytes`/`maxSources`, as of the last completed submission) and this session's restarts within the daemon's retained 500-event log (for monotonic daemon-wide totals across all sessions, see `cant status`). Exhausting either cap (10,000 evaluations or 1 GiB cumulative/retained source) restarts the workspace with reason `budget_evaluations` or `budget_sources`; on Linux, the runner also enforces a separate 512 MiB address-space limit (`RLIMIT_AS`), which live retained heap/closures can hit first as `runtime_failure`.

```scheme
(workspace/pin "report" (obj (rows rows) (helperSource (input 'helper))))
;; After accidental runner loss, inspect before restoring selected data:
(define report (get (workspace/pins) 'report))
(define restored (get report 'rows))
(workspace/unpin "report")
```

Pins are workspace-local JSON data (128 keys / 96 KiB total), not closures. Pin exact source as text if needed. Review it and resubmit only definitions you trust. Reset, close and daemon shutdown discard in-memory pins and history. With file permissions, explicitly persist selected data across sessions:

```scheme
(workspace/save "snapshot.json" (workspace/pins)) ; creates a new file only
(define saved (workspace/load "snapshot.json"))   ; JSON data, no replay
```

Use a private, untracked path, not a file in a public checkout. Do not save credentials. The standard file and JSON limits apply. Load never installs bindings. Explicitly rebind selected values.

## Durable context frames & checkpoints (`ctx/*`)

User turns, assistant replies, and REPL evaluations are recorded automatically in an append-only durable frame log that survives runner restarts and session rotations:

- `(ctx/log [#:since cp] [#:kind kind] [#:limit n] [#:pinned #t/#f])` — list cheap frame metadata without dumping raw bodies.
- `(ctx/frame id [#:offset n] [#:limit n])` — fetch a frame's lossless body on demand (paged in 64 KiB chunks).
- `(ctx/pin id)` / `(ctx/unpin id)` — keep important frames full in observation-masked projections and protected from retention GC.
- `(ctx/fold ids #:as summary)` — append a lossless `fold` frame summarizing `ids` while keeping originals readable via `(ctx/frame id)`.
- `(ctx/slice [#:since cp] [#:kinds '(...)] [#:frames '(...)] [#:recent n] [#:max-tokens n])` — preview an observation-masked projection.
- `(ctx/checkpoint! [#:brief text] [#:since cp] [#:recent n] [#:max-tokens n] [#:rotate #t])` — create an immutable checkpoint (capturing `workspace/pins` and room digest revision) and optionally schedule clean deferred idle-boundary rotation.
- `(ctx/checkpoints [#:limit n])` / `(ctx/inspect cp-id [#:offset n] [#:limit n] [#:order "pinned_first"|"recent"|"chronological"])` / `(ctx/branch cp-id [#:handle ...] [#:driver ...] [#:workspace (obj (baseRef ...) (task ...))] [#:prompt ...])` — inspect your checkpoints (pinned-first newest-first by default with `pinnedCount`) or branch a new peer seeded with an owned snapshot of a checkpoint (`#:workspace` derives the repo from `cwd`).
