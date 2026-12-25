# Working in Janet

## Find the callable name

With a string, `doc` searches names; `(doc files/read)` shows help for one symbol.

```janet
(doc "files/")
```

Use `op=search` with an empty `query` for the current workspace’s `Here:` map. Try a namespace (`pty`) or a task (`resize terminal`, `read a file`, `decode json`). Search can match words across a name and its help text. Pass the exact result `name` to `op=describe`. Use `op=inspect` for your own definitions. These are tool operations, not Janet calls.

Startup help may be conservative or stale. Older workspaces can retain earlier bindings and search order. Check the current session with `{"op":"search","query":"unix/request"}`, then `op=describe` on the exact name if found.

Where available, **Upgrade REPL** parks the original workspace and opens a fresh one with current tools. **Restore** parks the upgraded workspace and reopens the original. Upgrading again reopens that exact parked workspace, which may not have the latest tools. The conversation and room stay; definitions stay separate. Nothing is merged or replayed.

**Before switching:** both workspaces need saved state and matching pinned workers. Save workspace pins externally, remove them with `(workspace/unpin key)` and close open PTYs with `(pty/close id)`. Check `op=history` and save needed results and output: history, result IDs and output handles don't carry over.

For host calls only, try `(capabilities/search "interactive terminal" :limit 1)`. The catalog doesn't include your definitions, which can shadow host names. To check a file reader **without reading a file**:

```janet
(let [info (capabilities/describe "files/read")]
  (if (= info cant/null) "unavailable"
    [(get info :binding) (get info :api-path)]))
```

Use `:binding` for the Janet name. In the catalog, `:name` and `:api-path` identify the underlying operation. A `Wire:` line is metadata. Use only currently available calls. If a binding retires, check availability again; don't invoke a saved alias or try another spelling to bypass a restriction.

## Pass text without quoting it as code

These are `repl` tool arguments, not source. Direct stdio MCP needs an explicit `--session` at launch and `"language":"janet"` in the arguments of every `repl` call. The Antigravity plugin instead uses the managed launch or its standalone hook for routing; it pins Janet and accepts an omitted language tag.

```json
{"op":"eval","language":"janet","code":"(get inputs \"body\")","inputs":{"body":"(+ 1 2)"}}
```

Read `inputs` by string key, not keyword. Its literal strings are fresh each evaluation. Never splice a payload into source. Saving a value with `def` can keep it beyond this call. Keep sensitive data out of code, output and saved state.

Janet double-quoted strings strip raw newlines; use `inputs` or backtick long strings (``` ``...`` ```) for multiline text or scripts.

## Work with values

Keep intermediate values local with `let`. Here `->>` passes the previous value as the last argument of each step:

```janet
(let [headings (->> (get (files/read "README.md" :limit 20) :text)
                    (string/split "\n")
                    (filter (partial string/has-prefix? "# ")))]
  (string/join (map string/trim headings) " | "))
```

## Round-trip JSON

Check `(doc "json/")` for limits. `json/encode` returns text; `json/decode` parses it. Use strings for large integer IDs.

Declared result fields use keywords like `:next-offset`. JSON objects keep exact string keys, even inside a record. JSON null is `cant/null`; a missing key gives `nil`, not `false`.

```janet
(let [text (json/encode {"buildID" "A7" "ready" false "note" cant/null})
      row (json/decode text)]
  [(get row "buildID") (get row "ready")
   (= (get row "note") cant/null) (nil? (get row "missing"))])
```

## Know what survives

- **Preview:** a clipped display isn't the value. `(results/list)` lists retained results newest first. Use `(results/get id)` with a listed submission ID or `(results/last)` for the latest retained value. Both error on a miss. Retention is bounded by 16 entries and a 4 MiB budget.
- **Live workspace:** `op=history` shows recent submissions, not saved values. `(workspace/pins)` reads local JSON scratch data. Neither history nor pins are backups.
- **Definitions:** use `(def n 40)` for a name you need later. A compatible checkpoint can restore definitions in the same session, directory and scope. Don't assume compatibility across builds or changed mounts. After restore, check the new workspace ID and live bindings. Earlier results, history, captured output and pins aren't restored.
- **Captured calls:** a restored helper that captured `system/run` can report `retired binding` even when a direct call still works. Check `system/run` with `op=describe`. If available, redefine just the helper using the current binding. No reset is needed.
- **Warnings:** “live only” means the latest state won't survive worker exit. If Cant reports loss, check external effects and get approval before an explicit reset. Nothing is replayed and Cant won't fall back to an older checkpoint. **Save first:** an explicit REPL `reset` or `close` discards **both the active and parked workspaces**. Neither undoes external writes. Don't retry an ambiguous action.
