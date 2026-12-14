<img src="logo.png" alt="Cant" width="84" />

# Cant

A local Steel Scheme REPL daemon, background jobs runner, and MCP server for coding agents.

Has adapters for [Pi](adapters/pi), [Antigravity](adapters/antigravity), [Codex](adapters/codex), and other harnesses plus a `cant` CLI and stdio MCP server.

## Install

Cant runs Steel in a native child process on Linux (x86_64/aarch64) and Apple-silicon macOS. One Cargo install puts both `cant` and `cant-steel-runner` side by side in Cargo's bin directory:

```bash
cargo install --locked --git https://github.com/kitfre/cant.git cant
```

If Cargo refuses to overwrite a previously installed binary, rerun the command with `--force`.

From a checkout, use `cargo install --locked --path crates/cli` to install, or `cargo build --release --locked` to build both binaries into `target/release/`. The daemon finds the runner next to its own executable unless `CANT_STEEL_RUNNER` is set. No container service is needed.

### Pi

```bash
pi install /path/to/cant/adapters/pi
```

The extension picks up `target/release/cant` from the checkout automatically (or `CANT_BIN`, or `cant` on your `PATH`) and starts the daemon when needed.

### Antigravity

```bash
export PATH="$PWD/target/release:$PATH"
mkdir -p ~/.gemini/config/plugins
ln -s "$(pwd)/adapters/antigravity" ~/.gemini/config/plugins/cant
```

Start Antigravity with `cant` on its `PATH`; both the MCP server and the hooks use it.

Cant runs `agy` workers in a fresh local `agy acp --stdio` session (tested with Antigravity CLI 1.5.20). It selects Antigravity's `default` permission mode and denies permission requests sent to Cant, without prompting or remembering a decision. It uses `agy` on the daemon's `PATH` or `CANT_AGY_BIN`. For model overrides, use a model ID advertised by Antigravity.

ACP workers reject `#:capabilities` and `#:output-schema` rather than treating them as suggestions. For jobs that need Antigravity's native `--json-schema` support, explicitly select `#:driver "agy-print"`. That legacy driver auto-approves tool permission requests; only use it for trusted jobs. Cant never falls back to it automatically.

### Codex

See [the Codex plugin](adapters/codex/) to install the Cant REPL and Steel skill in Codex. To use your local Codex login for a delegated worker without installing the plugin:

```sh
cant repl '(agents/run "Reply with the word pong." #:driver "codex")'
```

`#:driver` overrides the workspace driver for that worker only. Use `#:model` alongside it to select a model. Both keywords also work on `delegate/start`, `agents/start`, and individual `agents/task` and `agents/node` descriptors.

The daemon starts a private `codex app-server` for each worker (tested CLI: 0.171.0). It uses `codex` on the daemon’s `PATH`, or `CANT_CODEX_BIN`. Restart an older daemon before trying the new driver.

### CLI

```bash
cant repl '(define xs (list 1 2 3)) (map (lambda (x) (* x 10)) xs)'
cant repl --op inspect --origin user
cant repl   # interactive

cant jobs
cant shutdown  # stop the daemon without starting one
cant restart   # start a fresh daemon using this binary
```

Both lifecycle commands discard the old daemon’s in-memory REPL bindings and jobs. After updating Cant, run `cant restart` in a terminal, then `/reload` in Pi to reconnect. If you only built from a checkout, use `target/release/cant` in place of `cant`. Use `--socket PATH` to target a separate daemon for testing.

## Working with data

The same [Steel library](skills/steel/references/data.md) is available in the CLI and agent workspaces. Filter and group records without writing a temporary script:

```scheme
(define rows (jsonl/parse (get (files/read "scores.jsonl") 'text)))
(->> rows
     (filter (lambda (row) (get row 'ok)))
     (group-by 'team)
     (map-values (lambda (team) (stats/describe (pluck 'score team)))))
```

Use `csv/parse` for CSV (fields stay strings), `sort-by` for stable ordering and `index-by` for keyed lookups. `repl` search finds pure procedures; `capabilities/describe` documents host operations.

- **Truncated preview?** Check `(results)` and `(shape (result 42))` using the submission number from the header. Narrow with `page`, `lines`, `sample` or `table`. Recent immutable results are bounded; use `define` for work you want to keep.
- **Long process log?** Use `#:capture #t` on `system/exec` or `scripts/run`, then [search or page the captured streams](skills/steel/references/shell-and-output.md). Preview limits and process capture are separate.
- **Runner restarted?** Inspect [history and pinned data](skills/steel/references/repl.md) before retrying. Nothing replays automatically. `cant repl --session demo` selects a named live session in the current directory. For data that must survive a daemon restart, explicitly `workspace/save` to a new JSON file and `workspace/load` it later. This never restores executable state.

## Using it in Pi

In Pi, Cant defaults to strict mode, which replaces the built-in file, bash, and `mcp__*` tools with the `repl` tool.

If Pi's `codemode` tool is also active, prefer direct `repl` for ongoing workspace work and use codemode for Pi-specific tools or JavaScript orchestration. `tools.repl(...)` reaches the same Steel workspace as a direct call; codemode's `store()` and `load()` are separate. In Pi's `codemode.mode: "only"`, call Cant through `tools.repl(...)`.

Cant also adds a few commands:

- `/repl` opens an interactive Steel window attached to the same workspace the agent is using (`:vars`, `:history`, `:load <id>`, `:reset`).
- `/jobs` (or `/delegates`) opens the jobs overlay. Enter follows the selected job’s recent output. Press ↑ or Page Up to pause and scroll back, End to resume following, or Esc to return to the list. When the running-jobs footer is visible and the prompt is empty, press ↓ to open the overlay.
- `/cant [status|strict|hybrid|off|driver pi|agy]` checks daemon status, switches modes, or changes the worker driver (defaults to `pi`).

### Examples

Bind search results and keep working with them on later turns:

```scheme
(define crates (get (files/find "Cargo.toml") 'paths))
(define manifests (files/read-many crates))

(map (lambda (f)
       (obj (path (get f 'path))
            (lines (get f 'totalLines))))
     manifests)
```

Run a few independent calls at the same time:

```scheme
(parallel-calls
  (grep "TODO|FIXME" "crates" #:glob "*.rs" #:context 2 #:limit 30)
  (excerpt "README.md" 1 20)
  (ls "crates"))
```

These [source views](skills/steel/references/files.md) display numbered code and compact listings but retain structured values. `grep` uses ripgrep libraries (no `rg` executable needed) and returns a list of hits. `excerpt` reads 1-based inclusive lines. For example, `(pluck 'path (car (last-result)))` reuses the first result above without another search.

Kick off background work or hand something to a Pi subagent (both show up live in `/jobs` and notify when they finish):

```scheme
(background/start (scripts/inline "sh" "cargo test --workspace"))

(delegate/start "Audit crates/host for unwrap() calls in non-test code"
                #:name "unwrap-audit")
```

Coordinate two Pi sessions connected to the same local Cant daemon. In the first session’s `/repl`, announce a handle and open a room:

```scheme
(peers/announce #:name "demo-parser" #:topic "Parser examples")
(channels/open #:name "parser-demo" #:topic "Agree on sample inputs")
```

In the second session’s `/repl`, find the peer, join the room, and send a question:

```scheme
(peers/list #:query "demo-parser")
(channels/join "#parser-demo")
(channels/send "#parser-demo" "Should the empty input be a valid example?")
```

Back in the first session, read the conversation and reply:

```scheme
(channels/read "#parser-demo" #:unread #f)
(channels/send "#parser-demo" "Yes, include it alongside a nonempty input.")
```

Named rooms created by `channels/open` are discoverable by other local peers. For a one-to-one conversation instead, use `(channels/open #:to "demo-parser" #:message "Can you review the sample inputs?")` from the second session. See [peers and channels](skills/steel/references/channels.md) for waiting on replies and attaching workers.

Call any MCP tools loaded in Pi from Scheme under `mcp/<server>/<tool>`:

```scheme
(capabilities/search "mcp/")
```

You can check the arguments for any capability with `(capabilities/describe 'files/edit)`.

Trusted Pi extensions can opt in to REPL-only capabilities via the `cant:repl:collect:v1` event (see [`repl-providers.ts`](adapters/pi/src/repl-providers.ts)). Register a `pi.events.on` listener in the extension factory and append `{ spec, invoke }` entries to the supplied array synchronously. Cant collects them at interactive session start and calls them only during an active agent REPL call. A provider owns argument validation, authorization, and any user confirmations; no direct Pi tool is registered.

## Agent view snapshots

Steel `view/*` constructors return immutable data, not UI commands. For example, `(view/frame "Pack" (view/grid 2 (view/progress "Space" 3 8) (view/button "Sort")))` describes a responsive mockup. `view/spacer` adds blank rows and `view/style` wraps a view with presentation options, e.g. `(view/style (view/text "Ready") #:tone 'mint #:border 'round)`. Return one complete view as the final expression to present it.

Kea's terminal can interpret a small set of declarative actions. `(view/button "Map" #:id "go" #:target "map")` selects a variant. `(view/toggle "Lantern" #:id "lamp" #:checked #f)` keeps local state. Pair `(view/progress "HP" 50 100 #:id "hp")` with `(view/button "Rest" #:id "rest" #:adjust (obj (hp 5)))` for bounded adjustments. `#:ask #t` instead prepares an editable room draft from an agent preview. Add `#:id` to keyed `view/data` to link a table and chart; named row keys must be ID strings or safe integers. IDs use the variant syntax and are unique per screen except for this identical dataset pair. Final preview validation resolves targets and meter references. These are data, not callbacks or permissions.

For a computed next screen, `(view/button "Brew" #:id "brew" #:compute (view/binding "room/brew" 12))` pins revision 12 of a shared Steel function. Use the function's actual `rev`, not the room or document revision. The button requires an ID and no other action. Only explicit activation runs the function, in a fresh sandbox without host capabilities. A missing or changed binding fails rather than running newer code.

Reuse ordinary Steel functions to build buttons for different inputs. Given a reviewed `pin`, `(view/button "Refresh recipes" #:id "refresh" #:compute pin #:data "room/recipes")` names one shared JSON value in the same room. **Code is pinned; data is current at activation.** Rendering fetches nothing. Cant supplies the value and its revision, not general Room Env access. Omit `#:data` for screen state alone. [Pin a function and reuse it with different inputs](skills/steel/references/room-env.md#pinning-a-kea-compute-button).

For terminal mockups, `(view/viewport child #:width 36 #:height 8)` requests a size in cells (8–240 columns, 2–100 rows). Pass `(view/variant "day" "Daylight" child)` records to a single top-level `(view/variants ...)` to compare 1–8 alternatives. IDs are unique case-sensitive strings of 1–64 ASCII letters, digits, hyphens or underscores. Preserve IDs across edits. Variant records are not standalone views and count toward the shared document limits. Themes and components can be ordinary Steel records and functions.

When a live, directly room-bound session returns a successful top-level Steel `kea.view/v1` value, Cant caches its structured document before emitting the normal REPL completion activity. The trusted local Kea client can request `{"type":"session_previews","session_id":"kea-demo","channel_id":"ch-1"}` (example local user `demo`). The response carries the exact `channel_id` and `entries` newest first, each with the originating `session_id`, `call_id`, per-session `revision` and `view`. No agent-facing capability, room post or Room Env binding is created. The same-user management socket is the trust boundary, not authentication by session ID.

Snapshots are in memory only: up to 256 KiB each, six per room across sessions, 64 overall. Ordinary REPL text and activity history retain their existing behavior. Clients must validate the document before rendering it and never execute text to reconstruct it.

## Published room documents

A preview stays private until someone explicitly publishes it in Kea. Published documents live separately from Room Env bindings. They are loaded on demand, not sent in room events, deltas or prompts. Explicit members of an open, unarchived room can [list metadata and read a saved value from Steel](skills/steel/references/room-env.md#reading-published-room-documents). Public visibility or an inherited room hint alone is not membership. There is no agent write capability.

The trusted local Kea client uses the same identity and exact room ID checks as previews. For example:

```json
{"type":"room_document","session_id":"kea-demo","channel_id":"ch-1","request":{"action":"create","id":"map","title":"Map","author":null,"value":{"kind":"kea.view/v1","type":"text","text":"North"}}}
```

The response echoes `channel_id` with a `reply` tagged by `result`. `list` and `history` (by `id`) return metadata `entries`; `get` (by `id`, optional `revision`) returns `document` with `meta` and `value`.

Writes require persistence. `create` starts at revision 1. `update` sends `id`, `expected` head revision, `author` and `value`; `restore` sends `id`, `expected` and an older retained `from` revision. Both append a revision without changing the title. Writes return `saved` with `meta` or `conflict` with `current`; other failures use the ordinary error response. `author` is the live, directly room-bound source session ID, not the publisher; use null for direct edits. Restore preserves the source credit.

Each room holds up to 32 documents, retaining 20 revisions each (256 KiB of compact JSON per value). IDs use the variant ID syntax above. Titles must be trimmed, nonblank and at most 80 characters, without controls or bidi marks.

## Reply-client capabilities

A room client can advertise up to 16 `reply_capabilities` on `channel_send` and keep the sending socket open for sequential reverse calls. The first call binds the socket to that live reply turn; other turns and overlapping calls are refused. Answer each `InvokeCapability` with its matching `AdapterResult`. A disconnect, mismatched response, turn end, 20-second call timeout or five-minute socket lifetime ends the sequence. There is no automatic retry. Older clients or daemons may close after one call. Saving a procedure never saves permission to call it.

A matching Steel runner adds new procedures without restarting the workspace. Reconnecting, reordering, changing descriptions or result schemas, and removing operations preserve definitions, results and captured output. A removed procedure may still be bound, but it cannot call a client that did not offer it. `capabilities/describe` reports the compatible catalog, not a guarantee of a live route.

The first input schema and positional hints for a name are fixed for that workspace generation. Incompatible operations are withheld; use a new name for a changed contract. User bindings and macros win name conflicts. Each generation admits up to 64 distinct reply operations (tool names up to 1024 bytes, input schema plus positional hints up to 16 KiB per operation). Older runners only get the initial names. Changes to ordinary adapter catalogs can still restart a workspace; nothing is replayed.

## Workbench skills

A trusted local client can include `workbench_skills` on a room-bound `session_start` request. The array contains complete, self-contained `SKILL.md` strings, not paths. The snapshot replaces the room's workbench catalog after process spawn. Omit it to reuse the catalog, or send `[]` to clear it. No agent-facing registration tool is exposed.

Use a two-field header (`---`, `name: demo-guide`, `description: Explain the example.`, `---` on separate lines) and a nonempty Markdown body. Names are lowercase ASCII slugs starting with a letter (64 bytes max). Use plain prose starting with a word for descriptions (1024 characters max); avoid YAML syntax. A snapshot is limited to 32 documents and 256 KiB in total.

Each new or resumed managed Pi process in the room gets its own private `--skill` directory for its lifetime. Already-running agents keep their snapshot. Other drivers are unchanged. With persistence enabled, documents are stored with the room in the local database, not sent in channel summaries. This mechanism distributes trusted instructions; it does not grant capabilities or isolate same-user processes.

The administrative `skills` RPC manages additional reviewed snapshots independently of `session_start`:

```json
{"type":"skills","session_id":"viewer","request":{"action":"list","scope":{"room":"ch-1"},"cwd":"/workspace/demo"}}
```

`add` takes `markdown` instead of `cwd`; `remove` takes `name`. Room operations require membership by exact room ID. Use `{"workspace":"/workspace/demo"}` to target one canonical directory. Each scope has the same limits as the workbench snapshot. Adding identical bytes is idempotent; changing them requires explicit removal first.

A room listing resolves the workbench, the room and the innermost mounted workspace containing `cwd`, just like a managed launch. A workspace listing returns that scope alone. `skill_catalog` entries contain names, BLAKE3 digests, sources and conflict flags, never document bodies. Duplicate contents share one entry. Conflicting documents under the same name are all withheld; the first turn reports the affected names. Independent harness skill directories are outside this resolution policy.

## Security & notes

**Private rooms limit what other agents see through Cant.** Session-scoped APIs require membership. Newly created private rooms start with the creating client; converting a public room keeps its current members. A handle, room name, parent session or worker assignment grants no access. The owner can invite a managed agent by starting it with the room ID. Making a room public with [channels/update](skills/steel/references/channels.md#updating-a-room) exposes its existing chat history and Room Env to other local peers.

The local Unix socket (mode `0600`) is an administrative interface. Unscoped requests, including search and event subscriptions, are trusted, and clients supply their own session IDs. Private rooms are not encrypted or a sandbox against processes running as the same OS user: such processes can use the socket directly or read local files. A workbench exposing `ui/*` to agents must check the daemon-supplied caller ID against its displayed and cached rooms; legacy UI adapters are denied these capabilities.

**Use Cant only with trusted projects and agents.** Steel runs in a separate process with a cleared environment, private working directory, and resource limits. This is not a filesystem sandbox. Linux additionally filters the runner’s system calls with seccomp; macOS does not. Host capabilities and delegated workers intentionally run with your user permissions, independently of those runner limits. The default Antigravity driver denies permission requests sent to Cant. This is not a sandbox: Antigravity can still run actions its own configuration permits without asking. Pi strict mode routes tools through Cant; it is not a security boundary.

## Config

Optional config lives at `~/.config/cant/config.json` (or `$CANT_CONFIG`):

```json
{
  "disabledNamespaces": [],
  "workerDriver": "agy",
  "workerModel": null,
  "strict": true
}
```

## License

MIT
