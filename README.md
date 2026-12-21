<img src="logo.png" alt="Cant" width="84" />

# Cant

Cant is a local workbench for coding agents. Search a repository, keep the matches in a live REPL, then filter them on the next turn without rereading the files. Run jobs in the background and share selected data with other sessions on the same machine.

Use the CLI, stdio MCP server, or adapters for [Pi](#pi), [Antigravity](#antigravity) and [Codex](adapters/codex/). A daemon runs one guest: **Steel** (Scheme, the default), **Monty** (a Python subset), or [**Janet**](#janet-on-linux) in an opt-in Linux build. Available operations depend on the client and policy.

## Install

On Linux or macOS with Rust 1.98 or newer:

```sh
cargo install --locked --git https://github.com/kitfre/cant.git cant
```

From a checkout, use `cargo install --locked --path crates/cli` instead. For a local build, run `cargo build --release --locked` and put `"$PWD/target/release"` first on `PATH`. Keep `cant`, `cant-steel-runner` and `cant-monty-runner` together from the same build. No Python installation or container service is needed to evaluate code.

Use only [trusted projects and agents](#security--notes): host operations run with your permissions.

## Quickstart

On a fresh install, `cant repl` starts the daemon when needed. These two commands share the default CLI session in the current directory:

```sh
cant repl --language steel '(define timings (list 11 5 8)) (apply + timings)'
cant repl --language steel '(filter (lambda (ms) (> ms 7)) timings)'
```

Expect `24`, then the two measurements `11` and `8`. To try Python **without changing your normal daemon**, run this in a terminal:

```sh
(
  set -eu
  demo=$(mktemp -d /tmp/cant-demo.XXXXXXXX)
  export CANT_CONFIG="$demo/config.json" CANT_SOCKET="$demo/cant.sock" CANT_DATA_DIR="$demo/data"
  printf 'Demo socket: %s\n' "$CANT_SOCKET"
  printf '%s\n' '{"language":"monty"}' > "$CANT_CONFIG"
  cant repl --language monty 'timings = [11, 5, 8]
sum(timings)'
  cant repl --language monty '[ms for ms in timings if ms > 7]'
  cant shutdown
  rm -r "$demo"
)
```

The Python example returns the same values. For an interactive session, insert `cant repl` before `cant shutdown`. The terminal accepts one line at a time; pass multiline code as a single quoted argument as above. Use `:vars` and `:history` to look around, or `cant repl --session demo` for a different workspace. If the demo stops early, shut down its daemon with `cant --socket /path/to/demo/cant.sock shutdown` before deleting the temporary directory.

## Switching languages

1. Choose the daemon and save anything you need from its live sessions. Finish jobs first. To change your normal daemon, **merge** `"language": "monty"` into the top-level [config](#config) object. Standard builds accept `steel` and `monty`, lowercase. Omission selects Steel on startup. `python` and `scheme` are program formats, not selectors.
2. From a terminal with the intended binary and environment, run `cant restart --drain 30`. This replaces the daemon on that socket, waiting up to 30 seconds for admitted turns. Work still running can be interrupted. Editing config alone doesn't switch a running daemon.
3. Check `cant ping` for `"languages": ["monty"]`, then verify with `cant repl --language monty '2 + 3'` (expect `5`). `cant repl --language steel` now rejects the mismatch. `cant mcp --language steel` checks when the bridge first needs the REPL, not necessarily at process startup. The flag asserts a language; it never changes one. For Steel and Monty, clients without a flag use the sole language reported by the daemon, not the driver, source syntax or edited config. Offline `cant skills render --language …` selects documentation only.
4. Reopen interactive terminals, restart MCP bridges and their clients, and reload Pi (`/reload`, or restart Pi for environment changes). Refresh cached plugins after upgrades. Clients pin the language for their lifetime. Wait for fresh tool help; don't resend old source on a timeout or mismatch. In a managed room, refresh [skills and processes](#skills-catalog--cross-harness-delivery) too.

**Roll back** by setting `"language": "steel"`, restarting and refreshing clients the same way, then checking `cant repl --language steel '(+ 2 3)'`. Use the **new binaries** in both directions. The v22 database migration scopes installed helpers by language; changing the selector does not downgrade the database.

**Troubleshooting:** Check `command -v cant` in the launching environment. Use an absolute executable path if another installation shadows it. The daemon looks for runners beside itself unless `CANT_STEEL_RUNNER` or `CANT_MONTY_RUNNER` overrides the corresponding path. An invalid `language` is an error, not a fallback to Steel. Correct the config and stale overrides; reinstall missing or mismatched runners together. A reachable socket alone doesn't prove evaluation works. If a restart is slow, check `cant status` and the expected socket before issuing another command. Don't switch interpreters to recover a failed request.

**Custom clients:** require exactly one supported ID in `Ping`'s `languages` reply. Carry it explicitly on workspace keys, including for inspection, reset and close. If the route changes, reconnect and obtain fresh help rather than guessing a language or replaying a request.

Use `--socket PATH` or `CANT_SOCKET` to target a daemon. A different socket alone does **not** isolate durable state. For parallel trials give each daemon its own absolute `CANT_CONFIG`, `CANT_SOCKET` and `CANT_DATA_DIR`, as in the demo. The working files and user permissions are still shared.

## Janet on Linux

Janet can restore compatible definitions after a restart without replaying your code. Try `cant repl --language janet '(doc files/read)'` and `(doc "files/")` on a running Janet daemon. See the [Janet guide](skills/repl/references/janet/index.md) for examples.

- **Build:** Use [the package builder](scripts/package-janet.py) with an approved clean checkout and prefetched registry in an offline sandbox. It embeds the final worker digest in `cant`; `cargo build --features janet` alone does not. Retain the printed digest separately and run [package acceptance](scripts/test-package-janet.py) before installing all four binaries together. Keep the license notices.
- **Upgrade without replay:** Keep the installed release’s full package directory and its independently recorded digest. For a compatible update, mount that directory read-only at `/previous`. Pass `--upgrade-from /previous --expect-previous DIGEST` to the builder and `--expect-previous DIGEST` to candidate acceptance. This carries forward the exact Janet runner and authorizes earlier releases in that package’s lineage (up to 64) as checkpoint producers. Acceptance saves a definition with the old host, restores and updates it with the new one, then restarts again. Keep the new package and receipt for the next update. A fresh build does **not** import old workspaces. If compatibility checks fail, keep the old installation and backup; never reset just to try an upgrade.
- **Switch:** Finish work first. With Cant stopped, back up the entire private state directory including its key. Use a pre-existing, owned `0700` directory (absolute `CANT_DATA_DIR`), merge `"language":"janet"` into config, start the packaged daemon, and verify `cant ping` and the example above. A CLI language flag asserts the guest, not a switch. To roll back, restore the previous selector on the **new** binaries, not an older reader of the v23 database.
- **Clients:** Use managed interactive Pi, [Antigravity over MCP](#antigravity), or direct stdio `cant mcp --session demo` with `"language":"janet"` on every `repl` call. Standalone Pi, Pi one-shot workers, reverse Pi tools and the bundled Codex adapter do not support Janet. Reconnect after switching; never retry an ambiguous effect.
- **Recovery:** Checkpoints are bounded (128 rows, at most 32 MiB). History, result IDs and captured output are not restored. Heed live-only warnings. If state is lost, check external effects before explicitly discarding the workspace with `--op reset`. Treat definitions and backups as private data.

## Working with data

From this checkout's root, run just the block for the active language. Find the install section, then read its heading using the saved line number on the next turn:

**Steel**

```sh
cant repl --language steel '(define hits (get (files/grep "^## Install$" #:path "README.md") "matches")) (length hits)'
cant repl --language steel '(get (files/read "README.md" #:offset (get (car hits) "line") #:limit 1) "text")'
```

**Monty**

```sh
cant repl --language monty 'from cant import files
scan = files.grep("^## Install$", path="README.md")
len(scan.matches)'
cant repl --language monty 'files.read("README.md", offset=scan.matches[0].line, limit=1).text'
```

Expect `1`, then the line `## Install`. For a `repl` **tool** call, pass literal strings in `inputs` instead of interpolating them into source. Use the first request in Steel or the second in Monty; both return `5`:

```json
{"op":"eval","code":"(string-length (input 'label))","inputs":{"label":"north"}}
```

```json
{"op":"eval","code":"len(inputs['label'])","inputs":{"label":"north"}}
```

Inputs last one submission. `cant repl --op search --query files` finds operations; describe a name with `cant repl --op describe --name files/read` (Steel) or `cant repl --op describe --name files.read` (Monty). Use `cant repl --op inspect --origin user` for your own bindings. Examples of the live tool's signatures:

| Task | Steel | Monty |
| --- | --- | --- |
| Inspect a command result | `(get (system/exec "git" '("status" "--short")) 'exitCode)` | `system.run(["git", "status", "--short"]).exit_code` |
| List active jobs | `(jobs/list #:active-only #t)` | `jobs.list(active_only=True)` |
| Find local peers | `(peers/list)` | `peers.list()` |
| List recent results | `(results)` | `results.list()` |
| Revisit submission 3 | `(result 3)` | `results.get(3)` |
| Recall the last result | `(last-result)` | `results.last()` |

[Steel](skills/repl/references/steel/index.md) uses slash/kebab-case names and includes [data helpers](skills/repl/references/steel/data.md) and [source views](skills/repl/references/steel/files.md).

[Monty](skills/repl/references/monty/index.md) prebinds enabled namespaces like `files` and supports explicit imports from `cant`. Use dotted names and keyword options (`in_` for Python's `in`). Known results are frozen records: after `page = files.read("README.md", limit=1)`, read `page.total_lines` and check `page.next_offset` for `None`. Open dictionaries keep their exact keys. Use `cant.to_wire(page)` for the original JSON shape, including `totalLines`. Attribute reads never invoke an operation. See [capability bindings](docs/capability-bindings.md) for errors, discovery and `cant sdk stubs`.

Monty is not CPython: don't assume the full standard library, installed packages, local imports or direct OS access. Use host operations for files, processes and HTTP. Running an external Python script is a separate host process, not part of the REPL.

### What survives?

- **Next submission:** define or assign values in the same session and directory. Recent results are bounded. A truncated display need not mean a truncated value; process output limits are separate. Request capture on supported commands for large logs and use the output operations to search them.
- **Runner loss:** bindings, recent results and captured output can disappear. Inspect `cant repl --op history` and explicit data pins (`workspace/pins` or `workspace.pins`). A failed evaluation may already have changed state or run commands. Cant doesn't undo or replay those effects.
- **Reset, close or daemon restart:** even the live history and pins go away. `cant shutdown` stops the daemon without starting one. Save important data explicitly, for example as a JSON file. With persistence enabled, room data, published documents and context records are stored separately under retention limits. They don't restore a live interpreter or running jobs.

## Connect an agent

For a generic MCP client, configure `cant mcp` as a stdio server with `cant` on the client's `PATH`. Use `cant-repl` in the bundled adapters and follow only the references selected by the live tool. For native names, permissions and fallbacks, see [capability bindings](docs/capability-bindings.md).

### Pi

From a checkout:

```sh
pi install "$PWD/adapters/pi"
```

Set `CANT_BIN` to the absolute path of the intended `cant` before launching Pi if needed. By default strict mode replaces the built-in file, bash and `mcp__*` tools with `repl`. If Pi's codemode is active, `tools.repl(...)` reaches the same workspace as a direct call; codemode's `store()` and `load()` are separate. In `codemode.mode: "only"`, use `tools.repl(...)`.

- `/repl` opens the agent's workspace (`:vars`, `:history`, `:load <id>`, `:reset`).
- `/jobs` (or `/delegates`) opens the jobs overlay. Enter follows recent output; ↑ or Page Up pauses, End resumes, Esc returns to the list.
- `/cant [status|strict|hybrid|off|driver pi|agy]` checks status, switches modes or changes the worker driver, not the REPL language.

For a Pi SDK worker, omit `capabilities` to give it only the REPL, with `agents` and `background` disabled. Pass `[]` for a worker without tools. Pi rejects nonempty capability lists before starting the worker.

Trusted Pi extensions can opt in to REPL-only capabilities via the `cant:repl:collect:v1` event (see [`repl-providers.ts`](adapters/pi/src/repl-providers.ts)). Register a `pi.events.on` listener in the extension factory and append `{ spec, invoke }` entries to the supplied array synchronously. Cant collects them at interactive session start and calls them only during an active agent REPL call. A provider owns argument validation, authorization, and any user confirmations; no direct Pi tool is registered.

### Antigravity

With `cant` on `PATH` for both the MCP server and hooks, link the plugin from the checkout root:

```sh
mkdir -p ~/.gemini/config/plugins
ln -s "$PWD/adapters/antigravity" ~/.gemini/config/plugins/cant
```

For Janet, start the Janet daemon first and restart Antigravity after switching languages. The bundled `cant mcp --driver agy` uses Janet when it’s configured locally. Managed interactive sessions use the launching session’s workspace; standalone sessions need the plugin’s pre-tool hook to supply the conversation ID and working directory. Try `(doc files/read)` in `repl`. Cant’s one-shot `agy` workers do not get a Janet REPL.

Use native Antigravity subagents and its background MCP tool in the plugin. Separately, Cant's `agy` workers use a fresh local `agy acp --stdio` session (tested with Antigravity CLI 1.5.20). The daemon uses `agy` on its `PATH` or `CANT_AGY_BIN`, selects the `default` permission mode and denies permission requests sent to Cant without prompting or remembering a decision. Use an advertised model ID. ACP workers reject explicit capability lists and output schemas.

### Codex

See the [Codex plugin](adapters/codex/) for installation, hook approval, statusline, terminal attachment and a separate CLI worker example. The plugin uses native subagents. For Cant delegates the daemon starts a private `codex app-server` for each worker (tested CLI: 0.171.0), using `codex` on its `PATH` or `CANT_CODEX_BIN`.

## Background work and rooms

Use `cant jobs` to inspect ongoing work. Where enabled, start a build with `(background/start "cargo" '("check"))` or `build = jobs.start(["cargo", "check"])` (Monty). The receipt is a snapshot; use `jobs.output(build.id)` after completion. For delegates the `driver` and `model` options apply to that worker only. Use completion notifications instead of polling.

Sessions on the same daemon can discover peers, open channels and coordinate in rooms. Named public rooms are discoverable by other local peers. See the [Steel](skills/repl/references/steel/channels.md) or [Monty](skills/repl/references/monty/channels.md) channel guide and the [workspace pool guide](docs/workspace-pool.md) for separate checkouts.

A room can hold shared JSON values and source-backed functions. Plain data remains data across a language switch. A function belongs to the guest that published it (legacy entries are Steel). Switching doesn't translate it or authorize running it under another guest. To use a different implementation, review and publish matching source deliberately.

Clients can explicitly invoke a **room computation** pinned to a shared function's key and exact revision. Use a self-contained function expression such as `(lambda (state) (get state 'label))` in Steel or `lambda state: state["label"]` in Monty. Each call uses a fresh runner with matching mounts, not live bindings, history or host operations. The client supplies a JSON object; only Cant may inject `state.data` from a shared value. Limits are 64 KiB of input and 512 KiB of JSON output. See [Steel](skills/repl/references/steel/room-env.md) or [Monty](skills/repl/references/monty/room-env.md) for publication and revision checks.

## Client-mounted helpers and previews

A trusted local client can install helpers over the daemon socket. Send only the version matching the active guest. For example, these requests define the same card format:

```json
{"type":"mount_prelude","name":"demo.card","language":"steel","preview_kinds":["demo.card/v1"],"source":"(define (demo/card label) (obj (kind \"demo.card/v1\") (text label)))","exports":[{"name":"demo/card","signature":"(demo/card label)","doc":"Build a labeled card."}]}
```

```json
{"type":"mount_prelude","name":"demo.card","language":"monty","preview_kinds":["demo.card/v1"],"source":"def _demo__card(label) -> 'preview:Card':\n    return Card({'kind': 'demo.card/v1', 'text': label})\n","exports":[{"name":"demo.card","signature":"demo.card(label)","doc":"Build a labeled card."}]}
```

The host hashes the language, preview kinds, source and exports, and checks changed source in a fresh runner without host capabilities before saving. This check isn't proof of purity. `prelude_mounted` includes `name`, `sha256` and `updated`. An unchanged mount skips validation and writing. `{"type":"list_preludes"}` lists the active set including source; `{"type":"unmount_prelude","name":"demo.card"}` removes the active guest's mount, not the other guest's copy.

- Keep definition names distinct. Monty exports use a single root per mount and two or three dotted components. Define `demo.card` as `_demo__card` or `demo.panel.draw` as `_demo__panel__draw`, with the public path in both export name and signature. Use plain top-level functions with literal defaults, no decorators or parameter annotations. Private helpers start with `_`, without `__`; `_host`, `_cap_…` and `_cant_…` are reserved. The optional return tag declares a `data:Name` or `preview:Name` wrapper for a dictionary.
- Republish older unqualified Monty mounts with qualified exports; existing rows stay inert. A changed Monty mount set requires a fresh workspace generation. Steel can update helpers on the next request, but existing closures may retain older definitions. Switching a name between a mounted export and an adapter requires a fresh generation. Cant reports `catalog_changed` before executing the request; nothing is replayed.
- Mount names match `[a-z][a-z0-9._-]{0,63}`. Limits: 64 KiB of source, 8 preview kinds and 128 documented exports per mount; 32 mounts and 512 KiB of encoded JSON per active set. Use `search` and `describe` to discover exports. Don't assume client helpers exist on a standalone daemon.

A successful top-level Steel record or Monty preview role can carry a structured JSON preview independent of display truncation. The `kind` must be registered; for Monty it must belong to that role’s mount. A plain Python dictionary does not qualify. Printed text, nested records and non-JSON results never opt in. The client owns schema validation and rendering. A live, directly room-bound session also caches these previews in memory: 512 KiB per preview, six per room across sessions, 32 overall, at most 1.5 MiB of documents per response. Unmounting hides snapshots of unregistered kinds; registering the kind again reveals any that have not been evicted. No room post or Room Env binding is created. To try the examples, return `(demo/card "North")` or `demo.card("North")` directly after mounting. The client should receive a `demo.card/v1` view in the matching `scheme` or `python` result.

The trusted local viewer can request `{"type":"session_previews","session_id":"kea-demo","channel_id":"ch-1"}` (example local user `demo`). The response carries the exact `channel_id` and `entries` newest first, each with the originating `session_id`, `call_id`, per-session `revision` and `view`. The same-user management socket is the trust boundary, not authentication by session ID.

## Published room documents

A preview stays private until someone explicitly publishes it through a client. Published documents live separately from Room Env bindings. They are loaded on demand, not sent in room events, deltas or prompts. Explicit members of an open, unarchived room can list metadata and read a saved value (`room/documents` and `room/document` in Steel; `room.documents` and `room.document` in Monty). Public visibility or an inherited room hint alone is not membership. There is no agent write capability.

The trusted local client uses the same identity and exact room ID checks as previews. For example:

```json
{"type":"room_document","session_id":"kea-demo","channel_id":"ch-1","request":{"action":"create","id":"map","title":"Map","author":null,"value":{"kind":"demo.card/v1","type":"text","text":"North"}}}
```

The response echoes `channel_id` with a `reply` tagged by `result`. `list` and `history` (by `id`) return metadata `entries`; `get` (by `id`, optional `revision`) returns `document` with `meta` and `value`.

Writes require persistence. `create` starts at revision 1. `update` sends `id`, `expected` head revision, `author` and `value`; `restore` sends `id`, `expected` and an older retained `from` revision. Both append a revision without changing the title. Writes return `saved` with `meta` or `conflict` with `current`; other failures use the ordinary error response. `author` is the live, directly room-bound source session ID, not the publisher; use null for direct edits. Restore preserves the source credit.

Each room holds up to 32 documents, retaining 20 revisions each (256 KiB of compact JSON per value). IDs are 1–64 ASCII letters, digits, hyphens or underscores. Titles must be trimmed, nonblank and at most 80 characters, without controls or bidi marks.

## Reply-client capabilities

A room client can advertise up to 16 `reply_capabilities` on `channel_send` and keep the sending socket open for sequential reverse calls. The first call binds the socket to that live reply turn; other turns and overlapping calls are refused. Answer each `InvokeCapability` with its matching `AdapterResult`. A disconnect, mismatched response, turn end, 20-second call timeout or five-minute socket lifetime ends the sequence. There is no automatic retry. Older clients or daemons may close after one call. Saving a procedure never saves permission to call it.

## Live capability changes

Matching runners can add adapter and reply functions without restarting the workspace. Reordering, reconnecting, changing descriptions or result schemas, and removing operations preserve definitions, results and captured output. A saved name isn't proof of availability. Check `capabilities/describe` or `capabilities.describe` for the compatible catalog; it does not guarantee a live route. If an adapter registration changes before dispatch, the call fails rather than switching clients or retrying. Calls already dispatched are not revoked. A full adapter queue returns `AdapterBusyError` immediately, without sending the call.

Within one generation, each path reserves its tool and normalized guest name, owner (session adapter, global adapter or reply), input schema and argument hints. In Steel a compatible return can revive a saved procedure. In Monty a saved method stays invalid after an observed removal or adapter replacement, even if the same signature returns. Check discovery and fetch the current method. If two new adapter paths normalize to the same guest name, neither is installed until the ambiguity clears. Conflicts are withheld from discovery and calls; use fresh names and paths for incompatible operations. Disabled namespaces still apply on every request.

Exact tool names take precedence over dotted or slash path fallbacks, independent of registration order. If an exact target is disabled or incompatible, its competing external path is withheld too. External paths beginning with the literal `tools.` namespace are withheld because that prefix already addresses dotted bindings.

The entire runner request (including projected bindings, preludes, source and inputs) must fit in 2 MiB. Oversize requests fail before submission without consuming an ID, reserving names or resetting the workspace. If even an empty evaluation would exceed the limit, `tool_info` returns an error instead of advertising that projection.

The generation limit is 4096 paths including built-ins and retired procedures, with 4 MiB for serialized external call contracts. At most 64 are reply operations (tool names up to 1024 bytes, input schema plus positional hints up to 16 KiB each). Changing the built-in catalog restarts the workspace before submission. Changing only its visibility restarts Steel, but Monty refreshes its namespaces in place. Nothing is replayed.

## Skills catalog & cross-harness delivery

A trusted local client can include `workbench_skills` on a room-bound `session_start` request. The array contains complete, self-contained `SKILL.md` strings, not paths. The snapshot replaces the room's workbench catalog after process spawn. Omit it to reuse the catalog, or send `[]` to clear it. No agent-facing registration tool is exposed.

**After an upgrade or language switch**, don't rely on a cached plain skill containing examples for the other guest. Before resuming existing managed sessions, have the trusted client register the complete current workbench sources on a new authorized room launch. Prompt sync and remounting helpers don't replace that catalog. Start fresh driver processes to restage skills and verify the active references and live skill reads. Respect disabled, conflicting or unavailable skills.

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
- **REPL**: live managed sessions can inspect enabled skills via read-only `(skills/list)` and `(skills/read "demo-guide")` or `skills.list()` and `skills.read("demo-guide")` (bridging managed Codex MCP `codex-<thread>` callers from their live thread binding before pool admission; liveness gates room scope). With persistence enabled, skill documents and overrides live in Cant's local SQLite store and never appear in channel summaries. This mechanism distributes trusted instructions; it does not grant capabilities or isolate same-user processes.

## Pure sub-LM calls (`llm/ask` & `llm/map`)

Cant exposes a depth-1 pure sub-LM namespace (`llm`) so any harness (`agy`, `pi`, or `codex`) can classify, extract, or map/reduce chunks outside its main chat window. These calls send data to the selected model provider. Signatures below are Steel; in Monty use `llm.ask(prompt, input=data)` and `llm.map(prompt, items, concurrency=4)`.

- `(llm/ask prompt [#:input data] [#:driver driver] [#:model model] [#:schema json-schema] [#:timeout-seconds secs])` — single pure turn returning `{ok, value, text, structured, model, durationMs, usage, error?}` (`value` holds the structured result when `#:schema` is passed, else `text`).
- `(llm/map prompt items [#:driver driver] [#:model model] [#:schema json-schema] [#:concurrency n] [#:max-items n] [#:timeout-seconds secs])` — bounded concurrent map (default concurrency `4`, hard max `8`; default `max-items` `64`, hard max `128`; `128 KiB` per serialized item; `32 KiB` prompt; `5..=300s` timeout) preserving input order with per-item error isolation.
- **Selection:** `#:driver` (`"agy"` or `"pi"`) overrides `llm.defaultDriver` (default `"agy"`), independent of `workerDriver`. `#:model` wins on either driver. Otherwise `llm.defaultModel` applies only to the configured driver; switching drivers uses that driver's built-in default. There is no failover.
- **AGY** defaults to `gemini-helium-low`. Run `agy models` under your Google-account OAuth login for other slugs. `llm.binary` and `$CANT_AGY_BIN` select only the AGY executable. `#:schema` uses AGY's `structured_output`.
- **Pi** defaults to `openai-codex/gpt-6-luna`. Use an exact built-in `provider/model` (up to 128 bytes; each `/`-separated segment must match `[A-Za-z0-9][A-Za-z0-9_.-]*`, so `:suffix` IDs are unsupported) with a current Pi OAuth login; no fuzzy matching, API keys, custom providers or credential refresh. Pi requests disable catalog fallbacks, reject reported model substitutions and omit commentary from the answer. If a login is missing or needs refresh, renew it in Pi. Example: `(llm/ask "Return only the sum" #:driver "pi" #:input "2 + 3")`.
- **Pi `#:schema`** uses native strict JSON Schema on `openai-codex` Responses models only. Use an inline object schema (max `32 KiB`), with `additionalProperties: false` and every property listed in `required` on every object. Use typed properties, `items` for arrays and nested `anyOf` for alternatives; no references. Use strings for integers outside JavaScript's safe range. Unsupported providers and invalid root shapes raise upfront, even for empty maps. Pi's installed `pi-schema` checks each answer locally without coercion; missing validation support, schema compilation failures and malformed or mismatched answers yield `error.kind = "schema"`. No prompt or tool fallback.
- **Pi installation:** requires a trusted Node >=22.19 on the daemon's `PATH` and a managed or npm Pi installation with the `ModelRuntime` SDK (tested with Pi 1.10.0). Cant locates that SDK via the absolute `$CANT_PI_BIN` or `pi` on `PATH`; point directly at the launcher, not a shim. Login location: `$PI_CODING_AGENT_DIR/auth.json` (absolute profile directory) or `~/.pi/agent/auth.json`. These paths come from the daemon, not call arguments.
- **Runner protocol ceilings:** Runner-to-host tool requests are capped at `2 MiB` aggregate per call (`DEFAULT_MAX_PROTOCOL_BYTES`), and `llm/*` replies are budgeted to `1920 KiB` aggregate (dropping duplicate `text` before converting excess rows to bounded `error.kind = "size"` entries so successful siblings are never lost).
- **Isolation:** each turn has an empty temporary `HOME` / `XDG_*` profile and private working directory. `agy --no-server` stages only cached OAuth credentials, a tool-less agent and deny-all settings, with slash commands disabled. Pi uses one SDK completion, **not** a CLI or agent session. Its Node child has a cleared environment, read permission for installed modules and the login file, no filesystem writes or child processes, and no settings, extensions, context files, tools, MCP or session persistence. Both receive prompts over stdin, run in supervised process groups killed on exit/timeout/cancellation, and set `CANT_SUB_LLM=1` to block nested Cant calls. This is profile isolation, not an OS sandbox against arbitrary same-user processes.

```scheme
(define ticket-shape
  (obj (type "object") (properties (obj (ticket (obj (type "integer")))))
       (required '("ticket")) (additionalProperties #f)))
(llm/ask "Extract the ticket number" #:input "Ticket 427" #:driver "pi" #:schema ticket-shape)
(llm/map "Extract the ticket number" '("Ticket 427" "Ticket 512") #:driver "pi" #:schema ticket-shape)
```

## Durable context frames, checkpoints & auto-rotation (`ctx/*`)

Cant records an append-only durable frame log in SQLite (`context_frames` and `context_checkpoints`, spilling large bodies to `blobs/` and redacting pool/handle credentials) across all three interactive harnesses (`agy`, `pi`, `codex`):

- **Passive capture:** `user` and `assistant` turns plus session-scoped `repl_eval` executions (with bounded 256 KiB bodies and per-session retention GC that preserves pinned frames and checkpoint-cited frames) are recorded automatically.
- **Context operations** (Steel signatures below; Monty examples: `ctx.log(limit=10)`, `ctx.frame(frame_id)`, `ctx.checkpoint(brief="Review tests", rotate=False)`):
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

**Private rooms limit what other agents see through Cant.** Session-scoped APIs require membership. Newly created private rooms start with the creating client; converting a public room keeps its current members. A handle, room name, parent session or worker assignment grants no access. The owner can invite a managed agent by starting it with the room ID. Making a room public with `channels/update` or `channels.update` exposes its existing chat history and Room Env to other local peers.

The local Unix socket (mode `0600`) is an administrative interface. Unscoped requests, including search and event subscriptions, are trusted, and clients supply their own session IDs. Private rooms are not encrypted or a sandbox against processes running as the same OS user: such processes can use the socket directly or read local files. A workbench exposing `ui/*` to agents must check the daemon-supplied caller ID against its displayed and cached rooms; legacy UI adapters are denied these capabilities.

**Use Cant only with trusted projects and agents.** Each guest runs in a separate native process with a cleared environment, private working directory, resource limits and timeouts. This is not an OS-level or filesystem sandbox; OS sandboxing belongs at a higher layer (e.g. containers or VM isolation). Host capabilities and delegated workers intentionally run with your user permissions, independently of those runner limits. The default Antigravity driver denies permission requests sent to Cant. This is not a sandbox: Antigravity can still run actions its own configuration permits without asking. Pi strict mode routes tools through Cant; it is not a security boundary.

## Config

Config lookup: `$CANT_CONFIG`, then `$XDG_CONFIG_HOME/cant/config.json` if set, otherwise `~/.config/cant/config.json`. State directory: `$CANT_DATA_DIR`, then `persistence.dataDir`, then `$XDG_DATA_HOME/cant` or `~/.local/share/cant`. Example config:

```json
{
  "language": "steel",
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

Cant is [MIT-licensed](LICENSE). When redistributing `cant-monty-runner`, include the [Monty 1.7.0 MIT license](third-party/monty/LICENSE) and the [CPython license](third-party/monty/stdlib/LICENSE) and [modification notice](third-party/monty/stdlib/NOTICE) for its embedded standard library modules. These files are reproduced from the [Monty crate](https://crates.io/crates/monty/1.7.0), which vendors selected modules from CPython 3.14.10.
