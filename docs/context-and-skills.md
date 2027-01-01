# Context Frames, Sub-LM Calls & Skills Delivery

This document covers Cant's cross-harness skill catalog, pure depth-1 sub-LM operations (`llm/ask` & `llm/map`), and durable context frames and checkpoints (`ctx/*`).

## Skills catalog & cross-harness delivery

A trusted local client can include `workbench_skills` on a room-bound `session_start` request. The array contains complete, self-contained `SKILL.md` strings, not paths. The snapshot replaces the room's workbench catalog after process spawn. Omit it to reuse the catalog, or send `[]` to clear it. No agent-facing registration tool is exposed.

A WebSocket adapter can supply the same snapshot on `attach_adapter`, then replace it on `update_capabilities`. Omit `workbench_skills` on update to preserve it or send `[]` to clear it. Invalid snapshots reject the request before registration or updates. Session adapters contribute only to their session; global adapters need `private_room_aware: true` to contribute to private rooms. A live copy supersedes a same-name room workbench snapshot until disconnect, without modifying it. Divergent copies from two live adapters or another origin still conflict.

**After an upgrade or language switch**, don't rely on a cached plain skill containing examples for the other guest. Have the trusted client register current workbench sources on a new authorized room launch or use the reviewed room bounce below. Prompt sync and remounting helpers don't replace that catalog. Respect disabled, conflicting, or unavailable skills.

**Room bounce** is local administration, not an agent tool. Send `channel_bounce_preview` with the exact `channel_id`, review the plan, then send `channel_bounce` with the same ID, opaque `revision`, and complete `documents` snapshot. A stale plan must be reviewed again. Registration precedes process restarts; individual failures don't undo the catalog update. No prompts are written. Edit the room's stored instructions separately **before** previewing if they need to change.

Eligible idle agents restart in place; `restarting` means launched, not initialized. Check session events for readiness. Hibernated agents reload on their next wake. Busy, paused or interrupted agents need another review once idle. A bounce flushes deferred managed REPL saves and refuses to retire a writer with live-only bindings. It keeps Cant history, guest pins and normal driver resume rules (including context replay when native resume is unavailable and not required). The first real turn gets current room and role guidance, including on native resume; bounce never submits a turn.

Workbench snapshots use a strict two-field header (`---`, `name: demo-guide`, `description: Explain the example.`, `---` on separate lines) and a nonempty Markdown body. Names are lowercase ASCII slugs starting with a letter (64 bytes max). A snapshot is limited to 32 documents and 256 KiB in total.

[Language-aware skill sources](skill-projection.md) can opt into literal named slots. Cant stores and compares the original documents, then selects snippets for the REPL guest before delivery. Keep native skill directories plain; see the same guide for regenerating and checking the shipped bundles.

Cant also performs bounded, read-only discovery across shared directories (`~/.agents/skills`, `<cwd>/.agents/skills`) and harness-local directories (`~/.gemini/skills`, `~/.pi/agent/skills`, `<cwd>/.pi/skills`, `~/.codex/skills`, `~/.claude/skills`), enforcing canonical root containment so symlinks cannot escape a skill root. Shared, workbench, room, and workspace skills default enabled; harness-local skills default disabled in the cross-harness union unless opted in (while a harness's own local directory continues to load natively on that harness unless explicitly disabled).

The administrative `skills` RPC manages reviewed snapshots and non-destructive SQLite enable/disable overrides (`room > workspace > default`, never mutating files under `~` or workspaces):

```json
{"type":"skills","session_id":"viewer","request":{"action":"list","scope":{"room":"ch-1"},"cwd":"/workspace/demo"}}
```

`add` takes `markdown` instead of `cwd`; `remove` takes `name`; `set_enabled` takes `name` and `enabled` (`true`, `false`, or `null` to clear). Room operations require membership by exact room ID. Use `{"workspace":"/workspace/demo"}` to target one canonical directory. Sessions running in pooled workspace slots resolve workspace overrides against their bound source repository while discovering repository `.agents/skills` from the active slot checkout.

`skill_catalog` entries contain names, 1-line descriptions, BLAKE3 digests, origins, sources, override flags, effective state, per-driver delivery modes (`pi`, `agy`, `codex`), and conflict flags — never document bodies. Identical contents merge into one entry with a primary `origin`, ordered `all_origins` and `sources` (including `adapter:<id>`); divergent documents under the same name are withheld and reported.

Cross-harness delivery is honest about driver capabilities:

- **Pi:** stages validated, normalized `SKILL.md` snapshots into a private `0700` `--skill` directory for the process lifetime, passing `--no-skills` when at least one Pi-native or package skill is disabled or conflicted, or as a fail-closed fallback if skill discovery errors or hits its scan limit (reserving slots for trusted local Pi package skills unless disabled/conflicted).
- **Antigravity (`agy`) & Codex:** bridges non-native active skills via a bounded `[room skills]` launch index and marks disabled native skills via `[disabled room skills]`, reporting delivery modes from the final bounded launch plan.
- **All three drivers:** before each turn, a bounded `[room skills updated]` block reports additions (+), changes (~), and removals (-) since launch or the last successful turn. It advertises names and short descriptions, never bodies. Read current documents through the REPL or `cant_skills` in native mode; updates do not rewrite native skill files or erase previously loaded instructions.
- **Native sessions:** On a mixed host select `guest: "native"` to use Pi, Agy or Codex coding tools without a Cant REPL. `cant_skills` (actions `list` and `read`) shares the live catalog. Templates without a native variant are skipped. `cant_room`, `cant_channels`, `cant_ctx`, authorized session and workspace tools, and attached adapter tools remain available. The managed MCP bridge detects this mode automatically; standalone clients can use `cant mcp --mode native`. Context checkpoints remain available, but no guest state runs or restores.
- **REPL:** live managed sessions can inspect enabled skills via read-only `(skills/list)` and `(skills/read "demo-guide")` or `skills.list()` and `skills.read("demo-guide")` (bridging managed Codex MCP `codex-<thread>` callers from their live thread binding before pool admission; liveness gates room scope). With persistence enabled, registered room/workspace documents and overrides live in Cant's local SQLite store and never appear in channel summaries. This mechanism distributes trusted instructions; it does not grant capabilities or isolate same-user processes.

## Pure sub-LM calls (`llm/ask` & `llm/map`)

Cant exposes a depth-1 pure sub-LM namespace (`llm`) so any harness (`agy`, `pi`, or `codex`) can classify, extract, or map/reduce chunks outside its main chat window. These calls send data to the selected model provider. Signatures below are Janet; in Monty use `llm.ask(prompt, input=data)` and `llm.map(prompt, items, concurrency=4)`.

- `(llm/ask prompt [:input data] [:driver driver] [:model model] [:schema json-schema] [:timeout-seconds secs])` — single pure turn returning `{:ok :value :text :structured :model :duration-ms :usage :error}` (`:value` holds the structured result when `:schema` is passed, else `:text`).
- `(llm/map prompt items [:driver driver] [:model model] [:schema json-schema] [:concurrency n] [:max-items n] [:timeout-seconds secs])` — bounded concurrent map (default concurrency `4`, hard max `8`; default `max-items` `64`, hard max `128`; `128 KiB` per serialized item; `32 KiB` prompt; `5..=300s` timeout) preserving input order with per-item error isolation.
- **Selection:** `:driver` (`"agy"` or `"pi"`) overrides `llm.defaultDriver` (default `"agy"`), independent of `workerDriver`. `:model` wins on either driver. Otherwise `llm.defaultModel` applies only to the configured driver; switching drivers uses that driver's built-in default. There is no failover.
- **AGY:** defaults to `gemini-helium-low`. Run `agy models` under your Google-account OAuth login for other slugs. `llm.binary` and `$CANT_AGY_BIN` select only the AGY executable. `:schema` uses AGY's `structured_output`.
- **Pi:** defaults to `openai-codex/gpt-6-luna`. Use an exact built-in `provider/model` (up to 128 bytes; each `/`-separated segment must match `[A-Za-z0-9][A-Za-z0-9_.-]*`, so `:suffix` IDs are unsupported) with a current Pi OAuth login; no fuzzy matching, API keys, custom providers, or credential refresh. Pi requests disable catalog fallbacks, reject reported model substitutions, and omit commentary from the answer. If a login is missing or needs refresh, renew it in Pi. Example: `(llm/ask "Return only the sum" :driver "pi" :input "2 + 3")`.
- **Pi `:schema`:** uses native strict JSON Schema on `openai-codex` Responses models only. Use an inline object schema (max `32 KiB`), with `additionalProperties: false` and every property listed in `required` on every object. Use typed properties, `items` for arrays, and nested `anyOf` for alternatives; no references. Use strings for integers outside JavaScript's safe range. Unsupported providers and invalid root shapes raise upfront, even for empty maps. Pi's installed `pi-schema` checks each answer locally without coercion; missing validation support, schema compilation failures, and malformed or mismatched answers yield `error.kind = "schema"`. No prompt or tool fallback.
- **Pi installation:** requires a trusted Node >=22.19 on the daemon's `PATH` and a managed or npm Pi installation with the `ModelRuntime` SDK (tested with Pi 1.10.0). Cant locates that SDK via the absolute `$CANT_PI_BIN` or `pi` on `PATH`; point directly at the launcher, not a shim. Login location: `$PI_CODING_AGENT_DIR/auth.json` (absolute profile directory) or `~/.pi/agent/auth.json`. These paths come from the daemon, not call arguments.
- **Runner protocol ceilings:** Runner-to-host tool requests are capped at `2 MiB` aggregate per call (`DEFAULT_MAX_PROTOCOL_BYTES`), and `llm/*` replies are budgeted to `1920 KiB` aggregate (dropping duplicate `text` before converting excess rows to bounded `error.kind = "size"` entries so successful siblings are never lost).
- **Isolation:** each turn has an empty temporary `HOME` / `XDG_*` profile and private working directory. `agy --no-server` stages only cached OAuth credentials, a tool-less agent, and deny-all settings, with slash commands disabled. Pi uses one SDK completion, **not** a CLI or agent session. Its Node child has a cleared environment, read permission for installed modules and the login file, no filesystem writes or child processes, and no settings, extensions, context files, tools, MCP, or session persistence. Both receive prompts over stdin, run in supervised process groups killed on exit/timeout/cancellation, and set `CANT_SUB_LLM=1` to block nested Cant calls. This is profile isolation, not an OS sandbox against arbitrary same-user processes.

```janet
(def ticket-shape
  {"type" "object" "properties" {"ticket" {"type" "integer"}}
   "required" ["ticket"] "additionalProperties" false})
(llm/ask "Extract the ticket number" :input "Ticket 427" :driver "pi" :schema ticket-shape)
(llm/map "Extract the ticket number" ["Ticket 427" "Ticket 512"] :driver "pi" :schema ticket-shape)
```

## Durable context frames, checkpoints & auto-rotation (`ctx/*`)

Cant records an append-only durable frame log in SQLite (`session_events` and `context_checkpoints`, spilling large bodies to `blobs/` and redacting pool/handle credentials) across all three interactive harnesses (`agy`, `pi`, `codex`):

- **Passive capture:** `user` and `assistant` turns plus session-scoped `repl_eval` executions (with bounded 256 KiB bodies and per-session retention GC that preserves pinned frames and checkpoint-cited frames) are recorded automatically.
- **Context operations** (Janet signatures below; Monty examples: `ctx.log(limit=10)`, `ctx.frame(frame_id)`, `ctx.checkpoint(brief="Review tests", rotate=False)`):
  - `(ctx/log [:since cp] [:kind kind] [:limit n] [:pinned true|false])` — cheap metadata inventory (never dumps raw bodies).
  - `(ctx/frame id [:offset n] [:limit n])` — lossless full-body fetch with UTF-8 byte paging (`:next-offset`).
  - `(ctx/pin id)` / `(ctx/unpin id)` — protect owned frames from observation masking and retention GC.
  - `(ctx/fold ids :as summary)` — append a lossless `fold` frame citing `ids` (originals stay readable via `ctx/frame`).
  - `(ctx/slice [:since cp] [:kinds [...]] [:frames [...]] [:recent n] [:max-tokens n])` — deterministic observation-masked projection (`:full` / `:stub` / `:fold` breakdown and `:seed-text`).
  - `(ctx/checkpoint [:brief text] [:since cp] [:recent n] [:max-tokens n] [:rotate true])` — create an immutable checkpoint capturing frames, `workspace/pins`, and room digest revision, optionally scheduling deferred idle-boundary session rotation.
  - `(ctx/checkpoints [:limit n])` / `(ctx/inspect cp-id [:offset n] [:limit n] [:order :pinned_first|:recent|:chronological])` — list and inspect structured checkpoint breakdowns (owner-scoped, paged; pinned-first newest-first by default with `:pinned-count`).
  - `(ctx/branch cp-id [:handle name] [:driver ...] [:model ...] [:cwd ...] [:workspace {"baseRef" ... "task" ...}] [:prompt ...])` — spawn a new peer seeded with an owned snapshot of your checkpoint (`:workspace` derives the repo from `cwd`).
- **Deferred idle-boundary rotation & configurable per-harness auto-rotation:** configured via `context` in `config.json` (`autoRotatePercent` default `80`, `drivers` per-driver override map e.g. `{"agy": 80, "pi": 85, "codex": null}`, `recentFullFrames` default `8`, `maxSeedTokens` default `12000`). Auto-rotation triggers strictly on `Exact` context usage (never `Estimated`) at clean turn end with an anti-loop guard, stops the old native handle while preserving room membership, watches, cursors, and turn history, allocates a brand-new unused Pi JSONL file on Pi rotation, and injects the checkpoint's `projected_seed` once on the next wake.
