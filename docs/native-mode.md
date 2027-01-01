# Native mode (using Cant without the REPL)

Cant's persistent REPL is **on by default**, and **optional**.

When you want Cant's control plane—channels, Room Env and watches, live skills, context checkpoints, workspace pools, and attached client/adapter tools—without replacing your harness's own coding tools or spawning a guest VM, switch a session, room, or MCP client to **`native` mode**.

This is useful when:
- You are integrating Cant into your own harness or keeping a harness's built-in `read`/`edit`/`bash` tools.
- You want to compose Cant's coordination and workspace pools with a local code mode (such as Pi's built-in `codemode`).
- You want to A/B test Cant's persistent REPL guests (`janet`, `lua`, `monty`, `psychoscript`) against native harness tools under the exact same rooms, prompts, and telemetry.

## Turning the REPL off

### 1. Standalone MCP clients (Claude Code, Codex, custom harnesses)

Start the stdio MCP bridge with `--mode native`:

```sh
cant mcp --mode native --session demo
```

For Claude Code:

```sh
claude mcp add cant -- cant mcp --mode native --session demo
```

In `--mode native`, `cant mcp` never resolves a guest language, never spawns a runner process, and never registers the `repl` tool.

### 2. Managed sessions and rooms (`"mixedGuests": true`)

When `"mixedGuests": true` is enabled in `config.json`, `"native"` is available alongside the four REPL guests (`"janet"`, `"lua"`, `"monty"`, `"psychoscript"`):

- **Per-session:** pass `"guest": "native"` to `SessionStart` / `SessionStartPooled` (or `:guest "native"` in REPL `sessions/start`).
- **Per-room or host default:** select `"native"` through `SetBackend` (the daemon's primary REPL default stays on unless explicitly switched).
- **Policy-driven / A/B:** `GuestPolicyV1` receives `"native"` in `available` under `"mixedGuests": true`, so adapters can randomly assign or re-roll between REPL guests and `"native"` on new sessions and clean context rotations.

## What `native` mode exposes (the control-plane seam)

Instead of `repl`, `native` mode exposes Cant's control plane through `ControlTools` / `ControlCall` as compact, role-filtered MCP tools:

| Tool | Covers | Availability |
| --- | --- | --- |
| `cant_room` | `room/*` (`get`, `set`, `list`, `delete`, `watch`, `unwatch`, `watches`, `history`, `documents`, `document`) | All authorized sessions |
| `cant_channels` | `channels/*` and `peers/*` | All authorized sessions |
| `cant_skills` | `skills/list` and `skills/read` | All authorized sessions |
| `cant_ctx` | `ctx/*` (`log`, `frame`, `pin`, `unpin`, `fold`, `slice`, `checkpoint`, `checkpoints`, `inspect`, `branch`) | All authorized sessions (`branch` omitted for `peer` role) |
| `cant_sessions` | `sessions/*` | Stewards / non-peer callers (when not disabled) |
| `cant_workspaces` | `workspaces/*` | Stewards / non-peer callers (when not disabled) |
| Attached adapter tools | Live external capabilities (e.g. `ui_*`, `project_*`, `board_*`) | Scoped by `AdapterScope`, `private_room_aware`, and `disabledNamespaces` |

Key invariants:
- **Zero coding-plane leakage:** `files/*`, `system/*`, `scripts/*`, `http/*`, `sqlite/*`, `pty/*`, `unix/*`, `modules/*`, `workspace/*`, `llm/*`, `daemon/*`, and `room/publish-fn` are never exposed through `ControlTools` or `ControlCall`.
- **Zero-REPL enforcement:** Managed `native` launches stamp a control-only launch token that authenticates `ControlTools`/`ControlCall` and is rejected by all REPL eval paths.
- **Schema normalization:** External adapter tools with non-object parameter schemas (for example, a single `"type": "string"` parameter) are automatically wrapped as `{"type": "object", "properties": {"value": ...}, "required": ["value"], "additionalProperties": false}` for MCP/OpenAI/Codex JSON Schema compatibility and unwrapped before reaching the adapter.
- **Live deltas stay identical:** `[room-env ...]`, `[room-watch ...]`, `[room skills]`, `[room skills updated]`, and `[context recovery · native]` work identically to REPL sessions.

## Harness behavior

- **Pi:** In managed `native` sessions, `adapters/pi` keeps Pi's native coding tools (`read`, `bash`, `edit`, `write`) and registers Cant's control tools directly without registering `repl`. If you enable Pi's built-in `codemode` (`"defaultTools": ["+codemode"]` in `~/.pi/agent/settings.json`), `native` sessions can call both Pi tools and Cant control tools from inside `codemode`, while managed Cant REPL sessions automatically pass `--exclude-tools codemode` so REPL sessions stay isolated to Cant's REPL.
- **Antigravity & Codex:** Managed `native` launches set `CANT_REPL_GUEST=native` and `CANT_STRICT=0` (stripped automatically when spawning child REPL sessions). `cant mcp` auto-routes stamped native launches to control-plane mode even with static plugin configs, and `cant hook pre-tool --strict` lets native file, edit, patch, and shell tools run without blocking.

## What stays REPL-only

The following features require an active guest VM (`janet`, `lua`, `monty`, or `psychoscript`) and are intentionally unavailable in `native` mode:
- `cant repl` and stateless `EvalScript` (`CodeBackend` rejects `"native"` at deserialization)
- Durable in-memory bindings, `modules/*` drafts/promotion, `workspace/pins`, and `room/publish-fn`
- Cant's built-in host coding capabilities (`files/*`, `system/*`, `sqlite/*`, `pty/*`, `http/*`, `output/*`)

## Measuring REPL vs. `native` efficacy

Every completed or billed managed-session turn logs an append-only JSONL row to `<data_dir>/session-usage/YYYY-MM.jsonl` tagged with `"language"` (`"janet"`, `"lua"`, `"monty"`, `"psychoscript"`, or `"native"`). Alongside token counts and optional cost, rows include optional per-turn efficacy fields so you can evaluate real trade-offs beyond raw token totals:

| Field | Meaning |
| --- | --- |
| `handle_turn` | 1-indexed turn count on the current context handle |
| `rotated` | `"usage"`, `"compacted"`, or `"manual"` on the turn that committed a rotation (omitted otherwise) |
| `context_tokens`, `context_percent` | Post-turn exact context fill (omitted when unavailable) |
| `tool_calls`, `tool_errors` | Tool calls and structured tool failures during the turn |
| `turn_ms`, `tool_ms` | Total wall-clock turn duration and active tool-execution time |

Together with `role` (`peer` vs. `steward`) and `driver`, these let you compare **turns until rotation**, **context growth per turn**, **tool round-trips and error rate**, and **cost per completed task** across all four REPL guests and `native` mode.
