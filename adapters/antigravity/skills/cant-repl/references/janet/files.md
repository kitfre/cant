# Files and commands in Janet

Restored Janet images keep their original catalog. Check [live help](repl.md) for newer tools such as `json/`, `sqlite/`, `pty/` and `unix/`.

## Read by line

Use workspace-relative paths. For UTF-8 text, `:offset` is a one-based line number and `:limit` is a line count (1–2000). Start small:

```janet
(let [page (files/read "README.md" :limit 1)]
  [(get page :text) (get page :complete) (get page :next-offset)])
```

If `:next-offset` is present, use its value as the next `:offset`. A chunk can stop early at 128 KiB. `:complete` describes this read; `:coverage-complete` tracks cumulative coverage for this file digest. Check `:sha256` across pages. If it changes, start the review over. Omitting both options requests the whole file (up to 256 KiB).

## Find the relevant lines

```janet
(let [hits (files/grep "# Build" :literal true :path "README.md" :limit 5)]
  [(get-in hits [:matches 0 :line]) (get hits :limit-reached)])
```

Use `:ignore-case true` for case-insensitive matching. Pass `:count-only true` (without `:context`) for exact per-file hit counts sorted by descending count then path (`:counts`, `:total-matches`, `:limit-reached`). Use `(files/stats "src")` (or `:paths [...]`) to count text files, lines, bytes and skipped binary files while respecting `.gitignore`. Narrow the search if it hits the limit. Read around a match before editing; matching lines may be clipped.

## Query SQLite

Check `(doc "sqlite/")`. Use an existing database file, not a URI. Both queries and backups require `files.read`. Every backup requires `files.write`, as does any query on a WAL-mode database: SQLite may create or update `-wal` and `-shm` files even for a read-only query.

Run one read-only `SELECT` (a `WITH` clause is fine). Bind scalar values with `?` and `:params` instead of building SQL from input.

```janet
(let [result (sqlite/query "demo.db" "select name from items where id = ?" :params [7])]
  [(get result :columns) (get result :rows) (get result :truncated)])
```

Rows follow column order, so duplicate names stay distinct. Check `:truncated` even with an explicit `:limit` (default 100 rows, maximum 1000). Use `hex()` for BLOBs. PRAGMAs and virtual tables aren't supported.

**With approval**, `(sqlite/backup "demo.db" "snapshot.db")` creates a consistent snapshot (up to 256 MiB) including committed WAL changes. It never overwrites a file. The receipt gives the absolute `:path` and size in `:bytes`.

## Edit only with approval

**Mutation example.** For a small file, save the read with `(def reviewed (files/read "README.md"))`. Review the text and its digest together. Only then, if authorized, apply the change in the same workspace:

```janet
(files/edit "README.md"
  [{"oldText" "# Build" "newText" "# Build and test"}]
  :expected-sha256 (get reviewed :sha256))
```

Each literal anchor must be unique and edits must not overlap. The edit objects are JSON: keep the quoted keys. On a conflict, re-read and review the new version; don't just substitute a new digest. `files/write` creates only. `files/replace` needs complete read coverage and the matching digest.

## Run an approved command

Use `system/run` for a short command or see [jobs](jobs.md) for background work. Check the program and arguments first. Pass one nonempty argv sequence, not a shell string.

```janet
(let [r (system/run ["wc" "-l" "README.md"]
          :timeout-seconds 5 :max-output-bytes 1024)]
  [(get r :ok) (get r :stdout) (get r :stdout-truncated)])
```

The byte limit bounds the preview, not what a command can produce or write. Check `:exit-code`, `:timed-out` and stderr on failure. Avoid sensitive output; full streams may spill to files.

## Drive an interactive terminal

For an approved program that needs a terminal, check `(doc "pty/")`. Wait for a marker only the program prints (`ready`), not the echoed input (`go`):

```janet
(let [tty (get (pty/start ["sh" "-c" "read line && echo ready"]) :id)]
  (pty/resize tty 24 100)
  (pty/send tty "go\n")
  (def reply (pty/read-until tty "ready" :timeout-ms 1000))
  (pty/close tty)
  reply)
```

`pty/read-until` looks for a nonempty literal in raw UTF-8 text (including control sequences), not a rendered screen. When `:reason` is `"matched"`, `:output` includes everything through the first match, even across chunks. The rest stays available for the next read. `:timeout-ms` covers the whole call. On `"timeout"`, `"limit"` or `"eof"`, keep any partial output.

For one chunk, use `(pty/read tty)`; empty output with `:eof` false isn't completion. Keep the ID in the same live workspace and close it when done, even after EOF. A restored ID won't reconnect to a terminal.

## Request JSON over a Unix socket

Use only a trusted, authorized filesystem socket, never the Cant daemon. Paths
can be absolute or relative to the working directory. The host must allow
`unix.request`, `system.exec` and `http.request`.

```janet
(unix/request "demo.sock" {"op" "status"} :timeout-ms 1000 :max-bytes 4096)
```

Pass a value, not pre-encoded text. Cant sends one compact JSON line and
returns the decoded JSON value of the first LF-terminated reply line.
Object keys keep their exact spelling; JSON null is `cant/null`, not `nil`.

Optional integer limits: `:timeout-ms` covers the whole call (default 5000 ms,
range 1–30000); `:max-bytes` applies separately to each direction, excluding
LF (default 262144, range 1–262144). Cant never retries. If a timeout follows
a write, the peer may have acted. Check before repeating the request.

Prefer `unix/request` for this protocol. Raw `net/write`, `net/read` or `net/accept` can raise an uncaught Janet signal when they yield in Cant.
