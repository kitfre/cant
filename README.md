<img src="logo.png" alt="Cant" width="84" />

# Cant

A local Steel Scheme REPL daemon, background jobs runner, and MCP server for coding agents.

Has adapters for [Pi](adapters/pi), [Antigravity](adapters/antigravity), [Codex](adapters/codex), and other harnesses plus a `cant` CLI and stdio MCP server.

## Install

Cant runs Steel in a native child process on Linux and macOS. One Cargo install puts both `cant` and `cant-steel-runner` side by side in Cargo's bin directory:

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

ACP workers reject `#:capabilities` and `#:output-schema` rather than treating them as suggestions.

### Codex

See [the Codex plugin](adapters/codex/) to install the Cant REPL and Steel skill in Codex. To use your local Codex login for a delegated worker without installing the plugin:

```sh
cant repl '(agents/run "Reply with the word pong." #:driver "codex")'
```

`#:driver` overrides the workspace driver for that worker only. Use `#:model` alongside it to select a model. Both keywords also work on `agents/start`.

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

(define audit (agents/start "Audit crates/host for unwrap() calls in non-test code"
                            #:name "unwrap-audit"))
;; After completion:
(agents/result (get audit 'id))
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

You can check the arguments for any capability with `(capabilities/describe 'files/edit)`. For implementation details, see [how Cant projects capability bindings](docs/capability-bindings.md).

Trusted Pi extensions can opt in to REPL-only capabilities via the `cant:repl:collect:v1` event (see [`repl-providers.ts`](adapters/pi/src/repl-providers.ts)). Register a `pi.events.on` listener in the extension factory and append `{ spec, invoke }` entries to the supplied array synchronously. Cant collects them at interactive session start and calls them only during an active agent REPL call. A provider owns argument validation, authorization, and any user confirmations; no direct Pi tool is registered.

## Client-mounted Steel preludes and previews

Trusted local clients can install pure Steel helpers across workspaces using the daemon socket. For example:

```json
{"type":"mount_prelude","name":"demo.card","language":"steel","preview_kinds":["demo.card/v1"],"source":"(define (demo/card label) (obj (kind \"demo.card/v1\") (text label)))","exports":[{"name":"demo/card","signature":"(demo/card label)","doc":"Build a labeled card."}]}
```

The host hashes the language, preview kinds, source and exports, checks changed source in a fresh sandboxed Steel VM process without host capabilities, then saves it. The `prelude_mounted` reply includes `name`, `sha256` and `updated`. An unchanged mount skips validation and writing. `{"type":"list_preludes"}` returns the active set including source; `{"type":"unmount_prelude","name":"demo.card"}` removes a mount. Every definition, including private helpers and syntax-rules macros, must be distinct from built-ins and other mounts. Live user bindings take precedence. If installation fails in a workspace, the request fails without resetting it; update or remove the failing mount before retrying. Only install trusted source: the check is not a proof of purity. Mounts run in live workspaces on the next request and in fresh room computations. Existing user closures may retain previous bindings.

Names match `[a-z][a-z0-9._-]{0,63}`. Each mount supports up to 64 KiB of source, 8 preview kinds and 128 documented exports; the full set is limited to 32 mounts and 512 KiB of encoded JSON. `describe` and `search` expose signatures and docs. Mounted bindings are excluded from the default user inventory.

A successful top-level Steel record with a registered string `kind` can carry a structured JSON preview independent of display truncation. Printed text, nested records and non-JSON results never opt in. The client owns schema validation and rendering. A live, directly room-bound session also caches these previews in memory: 512 KiB per preview, six per room across sessions, 32 overall, at most 1.5 MiB of documents per response. Unmounting hides snapshots of unregistered kinds; registering the kind again reveals any that have not been evicted. No room post or Room Env binding is created.

The trusted local viewer can request `{"type":"session_previews","session_id":"kea-demo","channel_id":"ch-1"}` (example local user `demo`). The response carries the exact `channel_id` and `entries` newest first, each with the originating `session_id`, `call_id`, per-session `revision` and `view`. The same-user management socket is the trust boundary, not authentication by session ID.

## Published room documents

A preview stays private until someone explicitly publishes it in Kea. Published documents live separately from Room Env bindings. They are loaded on demand, not sent in room events, deltas or prompts. Explicit members of an open, unarchived room can [list metadata and read a saved value from Steel](skills/steel/references/room-env.md#reading-published-room-documents). Public visibility or an inherited room hint alone is not membership. There is no agent write capability.

The trusted local Kea client uses the same identity and exact room ID checks as previews. For example:

```json
{"type":"room_document","session_id":"kea-demo","channel_id":"ch-1","request":{"action":"create","id":"map","title":"Map","author":null,"value":{"kind":"demo.card/v1","type":"text","text":"North"}}}
```

The response echoes `channel_id` with a `reply` tagged by `result`. `list` and `history` (by `id`) return metadata `entries`; `get` (by `id`, optional `revision`) returns `document` with `meta` and `value`.

Writes require persistence. `create` starts at revision 1. `update` sends `id`, `expected` head revision, `author` and `value`; `restore` sends `id`, `expected` and an older retained `from` revision. Both append a revision without changing the title. Writes return `saved` with `meta` or `conflict` with `current`; other failures use the ordinary error response. `author` is the live, directly room-bound source session ID, not the publisher; use null for direct edits. Restore preserves the source credit.

Each room holds up to 32 documents, retaining 20 revisions each (256 KiB of compact JSON per value). IDs are 1–64 ASCII letters, digits, hyphens or underscores. Titles must be trimmed, nonblank and at most 80 characters, without controls or bidi marks.

## Reply-client capabilities

A room client can advertise up to 16 `reply_capabilities` on `channel_send` and keep the sending socket open for sequential reverse calls. The first call binds the socket to that live reply turn; other turns and overlapping calls are refused. Answer each `InvokeCapability` with its matching `AdapterResult`. A disconnect, mismatched response, turn end, 20-second call timeout or five-minute socket lifetime ends the sequence. There is no automatic retry. Older clients or daemons may close after one call. Saving a procedure never saves permission to call it.

## Live capability changes

A matching Steel runner adds adapter and reply procedures without restarting the workspace. Reordering, reconnecting, changing descriptions or result schemas, and removing operations preserve definitions, results and captured output. `bound?` can stay true after removal. Check `capabilities/describe` for the compatible catalog; it does not guarantee a live route. If an adapter registration changes before dispatch, the call fails rather than switching clients or retrying. Calls already dispatched are not revoked. A full adapter queue returns `AdapterBusyError` immediately, without sending the call.

Within one generation, each path reserves its tool and normalized Steel name, owner (session adapter, global adapter or reply), input schema and argument hints. A compatible return can revive a saved procedure. If two new adapter paths normalize to the same Steel name, neither is installed until the ambiguity clears. Conflicts are withheld from discovery and calls; use fresh names and paths for incompatible operations. User bindings and macros win name conflicts. Disabled namespaces still apply on every request.

Exact tool names take precedence over dotted or slash path fallbacks, independent of registration order. If an exact target is disabled or incompatible, its competing external path is withheld too. External paths beginning with the literal `tools.` namespace are withheld because that prefix already addresses dotted bindings.

The entire runner request (including projected bindings, preludes, source and inputs) must fit in 2 MiB. Oversize requests fail before submission without consuming an ID, reserving names or resetting Steel. If even an empty evaluation would exceed the limit, `tool_info` returns an error instead of advertising that projection.

The generation limit is 4096 paths including built-ins and retired procedures, with 4 MiB for serialized external call contracts. At most 64 are reply operations (tool names up to 1024 bytes, input schema plus positional hints up to 16 KiB each). Older runners only get initial names. A change to built-ins or which built-ins are visible still restarts the workspace before submission. Nothing is replayed.

## Skills catalog & cross-harness delivery

A trusted local client can include `workbench_skills` on a room-bound `session_start` request. The array contains complete, self-contained `SKILL.md` strings, not paths. The snapshot replaces the room's workbench catalog after process spawn. Omit it to reuse the catalog, or send `[]` to clear it. No agent-facing registration tool is exposed.

Workbench snapshots use a strict two-field header (`---`, `name: demo-guide`, `description: Explain the example.`, `---` on separate lines) and a nonempty Markdown body. Names are lowercase ASCII slugs starting with a letter (64 bytes max). A snapshot is limited to 32 documents and 256 KiB in total.

[Language-aware skill sources](docs/skill-projection.md) can opt into literal named slots. Cant stores and compares the original documents, then selects snippets for the REPL guest before delivery. Keep native skill directories plain; see the same guide for regenerating and checking the shipped bundles.

Cant also performs bounded, read-only discovery across shared directories (`~/.agents/skills`, `<cwd>/.agents/skills`) and harness-local directories (`~/.gemini/skills`, `~/.pi/agent/skills`, `<cwd>/.pi/skills`, `~/.codex/skills`, `~/.claude/skills`), enforcing canonical root containment so symlinks cannot escape a skill root. Shared, workbench, room, and workspace skills default enabled; harness-local skills default disabled in the cross-harness union unless opted in (while a harness's own local directory continues to load natively on that harness unless explicitly disabled).

The administrative `skills` RPC manages reviewed snapshots and non-destructive SQLite enable/disable overrides (`room > workspace > default`, never mutating files under `~` or workspaces):

```json
{"type":"skills","session_id":"viewer","request":{"action":"list","scope":{"room":"ch-1"},"cwd":"/workspace/demo"}}
```

`add` takes `markdown` instead of `cwd`; `remove` takes `name`; `set_enabled` takes `name` and `enabled` (`true`, `false`, or `null` to clear). Room operations require membership by exact room ID. Use `{"workspace":"/workspace/demo"}` to target one canonical directory. Sessions running in pooled workspace slots resolve workspace overrides against their bound source repository while discovering repository `.agents/skills` from the active slot checkout.

`skill_catalog` entries contain names, 1-line descriptions, BLAKE3 digests, origins, sources, override flags, effective state, per-driver delivery modes (`pi`, `agy`, `codex`), and conflict flags — never document bodies. Identical contents merge into one entry; divergent documents under the same name are withheld and reported.

Cross-harness delivery is honest about driver capabilities:
- **Pi**: stages validated, normalized `SKILL.md` snapshots into a private `0700` `--skill` directory for the process lifetime, passing `--no-skills` when at least one Pi-native or package skill is disabled or conflicted, or as a fail-closed fallback if skill discovery errors or hits its scan limit (reserving slots for trusted local Pi package skills unless disabled/conflicted).
- **Antigravity (`agy`) & Codex**: bridges non-native active skills via a bounded `[room skills]` launch index and marks disabled native skills via `[disabled room skills]`, reporting delivery modes from the final bounded launch plan.
- **Steel REPL**: live managed sessions can inspect and read their authorized effective-enabled skills via read-only `(skills/list)` and `(skills/read "<name>")` (bridging managed Codex MCP `codex-<thread>` callers from their live thread binding before pool admission; liveness gates room scope). With persistence enabled, skill documents and overrides live in Cant's local SQLite store and never appear in channel summaries. This mechanism distributes trusted instructions; it does not grant capabilities or isolate same-user processes.

## Pure sub-LM calls (`llm/ask` & `llm/map`)

Cant exposes a depth-1 pure sub-LM namespace (`llm`) so any harness (`agy`, `pi`, or `codex`) can classify, extract, or map/reduce chunks in Steel outside its main chat window:

- `(llm/ask prompt [#:input data] [#:driver driver] [#:model model] [#:schema json-schema] [#:timeout-seconds secs])` — single pure turn returning `{ok, value, text, structured, model, durationMs, usage, error?}` (`value` holds the structured result when `#:schema` is passed, else `text`).
- `(llm/map prompt items [#:driver driver] [#:model model] [#:schema json-schema] [#:concurrency n] [#:max-items n] [#:timeout-seconds secs])` — bounded concurrent map (default concurrency `4`, hard max `8`; default `max-items` `64`, hard max `128`; `128 KiB` per serialized item; `32 KiB` prompt; `5..=300s` timeout) preserving input order with per-item error isolation.
- **Selection:** `#:driver` (`"agy"` or `"pi"`) overrides `llm.defaultDriver` (default `"agy"`), independent of `workerDriver`. `#:model` wins on either driver. Otherwise `llm.defaultModel` applies only to the configured driver; switching drivers uses that driver's built-in default. There is no failover.
- **AGY** defaults to `gemini-helium-low`. Run `agy models` under your Google-account OAuth login for other slugs. `llm.binary` and `$CANT_AGY_BIN` select only the AGY executable. `#:schema` uses AGY's `structured_output`.
- **Pi** defaults to `openai-codex/gpt-6-luna`. Use an exact built-in `provider/model` (up to 128 bytes; each `/`-separated segment must match `[A-Za-z0-9][A-Za-z0-9_.-]*`, so `:suffix` IDs are unsupported) with a current Pi OAuth login; no fuzzy matching, API keys, custom providers or credential refresh. Pi requests disable catalog fallbacks, reject reported model substitutions and omit commentary from the answer. If a login is missing or needs refresh, renew it in Pi. Example: `(llm/ask "Return only the sum" #:driver "pi" #:input "2 + 3")`.
- **Pi `#:schema`** uses native strict JSON Schema on `openai-codex` Responses models only. Use an inline object schema (max `32 KiB`), with `additionalProperties: false` and every property listed in `required` on every object. Use typed properties, `items` for arrays and nested `anyOf` for alternatives; no references. Use strings for integers outside JavaScript's safe range. Unsupported providers and invalid root shapes raise upfront, even for empty maps. Pi's installed `pi-schema` checks each answer locally without coercion; missing validation support, schema compilation failures and malformed or mismatched answers yield `error.kind = "schema"`. No prompt or tool fallback.
- **Pi installation:** requires a trusted Node >=22.19 on the daemon's `PATH` and a managed or npm Pi installation with the `ModelRuntime` SDK (tested with Pi 1.10.0). Cant locates that SDK via the absolute `$CANT_PI_BIN` or `pi` on `PATH`; point directly at the launcher, not a shim. Login location: `$PI_CODING_AGENT_DIR/auth.json` (absolute profile directory) or `~/.pi/agent/auth.json`. These paths come from the daemon, not call arguments.
- **Runner protocol ceilings:** Steel-to-host tool requests are capped at `2 MiB` aggregate per call (`DEFAULT_MAX_PROTOCOL_BYTES`), and `llm/*` replies are budgeted to `1920 KiB` aggregate (dropping duplicate `text` before converting excess rows to bounded `error.kind = "size"` entries so successful siblings are never lost).
- **Isolation:** each turn has an empty temporary `HOME` / `XDG_*` profile and private working directory. `agy --no-server` stages only cached OAuth credentials, a tool-less agent and deny-all settings, with slash commands disabled. Pi uses one SDK completion, **not** a CLI or agent session. Its Node child has a cleared environment, read permission for installed modules and the login file, no filesystem writes or child processes, and no settings, extensions, context files, tools, MCP or session persistence. Both receive prompts over stdin, run in supervised process groups killed on exit/timeout/cancellation, and set `CANT_SUB_LLM=1` to block nested Cant calls. This is profile isolation, not an OS sandbox against arbitrary same-user processes.

```scheme
(define ticket-shape
  (obj (type "object") (properties (obj (ticket (obj (type "integer")))))
       (required '("ticket")) (additionalProperties #f)))
(llm/ask "Extract the ticket number" #:input "Ticket 427" #:driver "pi" #:schema ticket-shape)
(llm/map "Extract the ticket number" '("Ticket 427" "Ticket 512") #:driver "pi" #:schema ticket-shape)
```

## Durable context frames, checkpoints & auto-rotation (`ctx/*`)

Cant records an append-only durable frame log in SQLite (schema v20: `context_frames` and `context_checkpoints`, spilling large bodies to `blobs/` and redacting pool/handle credentials) across all three interactive harnesses (`agy`, `pi`, `codex`):

- **Passive capture:** `user` and `assistant` turns plus session-scoped `repl_eval` executions (with bounded 256 KiB bodies and per-session retention GC that preserves pinned frames and checkpoint-cited frames) are recorded automatically.
- **Steel `ctx/*` capabilities:**
  - `(ctx/log [#:since cp] [#:kind kind] [#:limit n] [#:pinned #t/#f])` — cheap metadata inventory (never dumps raw bodies).
  - `(ctx/frame id [#:offset n] [#:limit n])` — lossless full-body fetch with UTF-8 byte paging (`nextOffset`).
  - `(ctx/pin id)` / `(ctx/unpin id)` — protect owned frames from observation masking and retention GC.
  - `(ctx/fold ids #:as summary)` — append a lossless `fold` frame citing `ids` (originals stay readable via `ctx/frame`).
  - `(ctx/slice [#:since cp] [#:kinds '(...)] [#:frames '(...)] [#:recent n] [#:max-tokens n])` — deterministic observation-masked projection (`full` / `stub` / `fold` breakdown and `seedText`).
  - `(ctx/checkpoint! [#:brief text] [#:since cp] [#:recent n] [#:max-tokens n] [#:rotate #t])` (alias of `ctx/checkpoint`) — create an immutable checkpoint capturing frames, `workspace/pins`, and room digest revision, optionally scheduling deferred idle-boundary session rotation.
  - `(ctx/checkpoints [#:limit n])` / `(ctx/inspect cp-id [#:offset n] [#:limit n] [#:order "pinned_first"|"recent"|"chronological"])` — list and inspect structured checkpoint breakdowns (owner-scoped, paged; pinned-first newest-first by default with `pinnedCount`).
  - `(ctx/branch cp-id [#:handle name] [#:driver ...] [#:model ...] [#:cwd ...] [#:workspace (obj (baseRef ...) (task ...))] [#:prompt ...])` — spawn a new peer seeded with an owned snapshot of your checkpoint (`#:workspace` derives the repo from `cwd`).
- **Deferred idle-boundary rotation & configurable per-harness auto-rotation:** configured via `context` in `config.json` (`autoRotatePercent` default `80`, `drivers` per-driver override map e.g. `{"agy": 80, "pi": 85, "codex": null}`, `recentFullFrames` default `8`, `maxSeedTokens` default `12000`). Auto-rotation triggers strictly on `Exact` context usage (never `Estimated`) at clean turn end with an anti-loop guard, stops the old native handle while preserving room membership, watches, cursors, and turn history, allocates a brand-new unused Pi JSONL file on Pi rotation, and injects the checkpoint's `projected_seed` once on the next wake.

## Security & notes

**Private rooms limit what other agents see through Cant.** Session-scoped APIs require membership. Newly created private rooms start with the creating client; converting a public room keeps its current members. A handle, room name, parent session or worker assignment grants no access. The owner can invite a managed agent by starting it with the room ID. Making a room public with [channels/update](skills/steel/references/channels.md#updating-a-room) exposes its existing chat history and Room Env to other local peers.

The local Unix socket (mode `0600`) is an administrative interface. Unscoped requests, including search and event subscriptions, are trusted, and clients supply their own session IDs. Private rooms are not encrypted or a sandbox against processes running as the same OS user: such processes can use the socket directly or read local files. A workbench exposing `ui/*` to agents must check the daemon-supplied caller ID against its displayed and cached rooms; legacy UI adapters are denied these capabilities.

**Use Cant only with trusted projects and agents.** Steel runs in a separate process using Steel’s sandboxed VM (`Engine::new_sandboxed()`), with a cleared environment, private working directory, `/dev/null` stdio, resource limits, and timeouts. This is not an OS-level or filesystem sandbox; OS sandboxing belongs at a higher layer (e.g. containers or VM isolation). Host capabilities and delegated workers intentionally run with your user permissions, independently of those runner limits. The default Antigravity driver denies permission requests sent to Cant. This is not a sandbox: Antigravity can still run actions its own configuration permits without asking. Pi strict mode routes tools through Cant; it is not a security boundary.

## Config

Optional config lives at `~/.config/cant/config.json` (or `$CANT_CONFIG`):

```json
{
  "disabledNamespaces": [],
  "workerDriver": "agy",
  "workerModel": null,
  "strict": true,
  "llm": {
    "defaultDriver": "agy",
    "defaultModel": "gemini-helium-low",
    "maxConcurrency": 8,
    "defaultTimeoutSeconds": 60,
    "binary": null
  }
}
```

## License

MIT
