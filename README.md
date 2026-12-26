<img src="logo.png" alt="Cant" width="84" />

# Cant

A local daemon and persistent REPL for coding agents.

Coding agents usually start from scratch on every tool call and stay trapped inside one harness. Cant puts a shared local runtime underneath them over HTTP/1.1 and WebSocket (local Unix socket by default, plus an opt-in loopback TCP listener): a serializable REPL, file-backed reusable helpers, multi-agent rooms, durable context, and isolated Git/`jj` checkouts. Connect it to [Pi](#connect-an-agent), [Antigravity](#connect-an-agent), [Codex](#connect-an-agent), [Claude Code](#connect-an-agent), the CLI, stdio MCP, or your own frontend.

```text
Clients (CLI, MCP, TUIs, mobile/web frontends)
        │  HTTP/1.1 + WebSocket (UDS or 127.0.0.1)
        ▼
┌──────────── Cant ────────────┐
│  REPLs       Janet, Monty, JS│
│  Modules     drafts → repo   │
│  Context     frames, branch  │
│  Rooms       chat, env, watch│
│  Workspaces  Git / jj leases │
└──────────────────────────────┘
        │
        ▼
Harnesses (Pi, Antigravity, Codex, Claude Code)
```

## What's in it

- **Serializable REPLs:** Keep parsed files, grep matches, PTYs, SQLite snapshots, and helper functions live across turns in **Janet** (default), **Monty** (embedded Python subset), or **PsychoScript** (JavaScript). Compatible definitions restore across restarts without replaying side effects.
- **File-backed modules:** Agents can save reusable helpers as plain `.janet`, `.py`, or `.js` files (`modules/*`), edit and reload them explicitly (broken edits keep the last working version), and promote proven helpers to `.cant/modules/` so future sessions discover and import them.
- **Shared host capabilities:** Files, processes, HTTP, PTYs, SQLite, Unix sockets, background jobs, and sub-LM calls (`llm/ask`, `llm/map`) are defined once in the daemon and projected into whichever guest is active.
- **Rooms, context & workspaces:** Mix harnesses in the same room (`channels/*`), share CAS-guarded state (`room/*`), keep append-only context frames (`ctx/*` pin, fold, checkpoint, branch, auto-rotate), and lease isolated Git or `jj` slots (`workspaces/*`) for parallel workers.
- **Supervised local restarts (Linux):** Ships with `systemd` `Type=notify` units, a real SQLite/socket watchdog, `cant restart` / `(daemon/restart)`, and atomic live swaps with automatic rollback if a new build fails to boot.

## Install

Prebuilt tarballs for Linux (`x86_64`, `aarch64`) and macOS (`aarch64`) are published on [GitHub Releases](https://github.com/kitfre/cant/releases) for tagged builds, or install from source on Linux or macOS with Rust 1.98+:

```sh
cargo install --locked --git https://github.com/kitfre/cant.git cant
```

From a local checkout, run `cargo install --locked --path crates/cli` (or `cargo build --release --locked` and put `"$PWD/target/release"` first on `PATH`). Both `cargo install` and release tarballs bundle `cant`, `cant-janet-runner`, and `cant-monty-runner` from the same build; no system Python, Janet, or container runtime is required. The optional PsychoScript (JavaScript) runner requires Bun and is built separately with `just build-psychoscript`.

For continuous use or self-iterating on Linux, install [`cant.service`](docs/systemd/cant.service) and [`cant-rollback.service`](docs/systemd/cant-rollback.service) and swap builds live with `scripts/install-cant.py` (see [operations](docs/operations.md#self-healing-systemd-supervision--live-swap-linux)).

Use only [trusted projects and agents](#security--notes): host operations run with your user permissions.

## Quickstart

`cant repl` starts the daemon on first use. Commands in the same directory share a session:

```sh
cant repl --language janet '(def timings [11 5 8]) (+ ;timings)'
cant repl --language janet '(filter |(> $ 7) timings)'
```

Expect `24`, then `@[11 8]`. Run `cant repl` with no arguments for an interactive prompt (`:vars`, `:history`, `:reset`), or pass `--session demo` for an isolated workspace.

### Keeping data across turns

Search once, keep the matches in the REPL, and read using the saved line number on the next call:

**Janet**

```sh
cant repl --language janet '(def hits (get (files/grep "^## Install$" :path "README.md") :matches)) (length hits)'
cant repl --language janet '(get (files/read "README.md" :offset (get (get hits 0) :line) :limit 1) :text)'
```

**Monty**

```sh
cant repl --language monty 'from cant import files
scan = files.grep("^## Install$", path="README.md")
len(scan.matches)'
cant repl --language monty 'files.read("README.md", offset=scan.matches[0].line, limit=1).text'
```

Expect `1`, then `## Install`. For `repl` tool calls, pass literal strings via `inputs` instead of interpolating into code (`(length (get inputs "label"))` in Janet, `len(inputs['label'])` in Monty).

Inspect available calls live with `(doc "files/")` / `(doc files/read)` in Janet, or `cant repl --op search --query files`, `--op describe --name …`, and `--op inspect --origin user`.

| Task | Janet | Monty |
| --- | --- | --- |
| Run a command | `(get (system/run ["git" "status" "--short"]) :exit-code)` | `system.run(["git", "status", "--short"]).exit_code` |
| List active jobs | `(jobs/list :active-only true)` | `jobs.list(active_only=True)` |
| Find local peers | `(peers/list)` | `peers.list()` |
| Revisit submission 3 | `(results/get 3)` | `results.get(3)` |
| Recall the last result | `(results/last)` | `results.last()` |

### Reusable modules

Save a helper privately as an ordinary `0600` file (`(modules/directory)` shows where it lives), test and reload it explicitly, then promote it to `.cant/modules/` when it earns a place in the repo:

```janet
;; .cant/modules/terminal.janet
(defn wait-for
  "Wait for literal text in a terminal."
  [id marker]
  (pty/read-until id marker :timeout-ms 5000 :max-bytes 65536))
```

```janet
(import cant/terminal)
(terminal/wait-for tty "Ready")
(reload cant/terminal) ; after editing — failed reloads keep the last working version
```

Discovery never executes module code. `(modules/promote "terminal" rev)` publishes a private draft to `.cant/modules/` without overwriting existing files. Monty (`from cant import terminal`) and PsychoScript (`import { terminal } from "cant"`) use the same workflow in their native syntax.

## Runtimes

A daemon serves one default guest at a time (`"language"` in config, defaulting to `"janet"`). See [switching languages](docs/operations.md#switching-languages) or try Monty in a temp directory without touching your main daemon.

- **Janet (default, Linux & macOS):** Embedded Janet 1.43.1 with slash/kebab names, keyword options, macros, and `(doc)`. Supported by the CLI, managed Pi, [Antigravity](#antigravity), and `cant mcp --session demo`. See the [Janet guide](skills/repl/references/janet/index.md).
- **Monty (Python subset):** Embedded Monty 1.7.0 with `from cant import …` and frozen result records (`cant.to_wire(x)` for raw JSON). Not CPython; use host operations for I/O. Needed for standalone Pi, Pi one-shot workers, and the standalone Codex plugin. See the [Monty guide](skills/repl/references/monty/index.md).
- **PsychoScript (optional JS):** Persistent JavaScript guest built with `just build-psychoscript` (bundles Bun). Runs standalone or in [mixed mode](docs/psychoscript.md#opt-into-a-mixed-host) on a Janet host.

Host capabilities are defined once in the [capability catalog](docs/capability-bindings.md) (`cant sdk catalog --language janet --markdown`). On Linux with Rust and Bun 1.4+, `just guest-check` tests all three guests in isolated workspaces without a running daemon or model login.

### What survives

- **Between turns:** bindings and definitions stay live; recent results and captured output are bounded (`output/*` searches large logs).
- **Across restarts:** Janet and PsychoScript checkpoint definitions (Monty checkpoints when using the pinned bundled runner). Checkpoints restore definitions, not history, permissions, or result IDs, and never replay side effects. If a runner upgrade invalidates an old checkpoint, Cant fails closed and tells the agent to run `op="reset"`.
- **On reset/close:** live REPL state, history, and workspace pins clear. Private module files, room state, published documents, and `ctx/*` frames live separately and survive resets.

## Connect an agent

For stdio MCP (Janet or Monty), run `cant mcp` with `cant` on `PATH` (for Janet, pass `--session <name>` and `"language": "janet"` on each `repl` call).

- **Pi:** `pi install "$PWD/adapters/pi"` (set `CANT_BIN` if needed). Strict mode replaces built-in file/bash/MCP tools with `repl`. Use `/repl`, `/jobs`, and `/cant [status|strict|hybrid|off|driver pi|agy]`. Extensions can register REPL providers via `cant:repl:collect:v1` ([`repl-providers.ts`](adapters/pi/src/repl-providers.ts)).
- **Claude Code:** Register Cant over stdio MCP with `claude mcp add cant -- cant mcp --session demo` (or pass `--language monty` if you run a Monty daemon).
- **Antigravity:** `mkdir -p ~/.gemini/config/plugins && ln -s "$PWD/adapters/antigravity" ~/.gemini/config/plugins/cant`. Start the Janet daemon first. Cant's own `agy` workers run `agy acp --stdio` (`CANT_AGY_BIN` overrides `agy`) with permissions denied by default.
- **Codex:** See [`adapters/codex/`](adapters/codex/) for managed JavaScript and standalone Monty setup. Delegated workers run a private `codex app-server` (`CANT_CODEX_BIN` overrides `codex`).

## Build a client or harness

Cant exposes one HTTP/1.1 + WebSocket control plane ([Protocol v2](docs/protocol-v2.md)) over both the local Unix socket and an opt-in loopback TCP address (`cant daemon --listen 127.0.0.1:7420`, `CANT_HTTP_LISTEN`, or `http.listen` in `config.json`).

- `GET /v2/health` returns daemon metadata and the current event-log frontier (`epoch`, `earliest_seq`, `latest_seq`).
- `POST /v2/rpc` handles stateless JSON RPCs (`Content-Type: application/json`, fixed `Content-Length`, optional `Idempotency-Key`).
- `GET /v2/ws` upgrades to RFC 6455 WebSocket for cursor-based event sync (`sync` / `event` / `resync_required` / `synced`), multiplexed requests, and bidirectional adapter hooks (`attach_adapter`, `invoke_capability`, `rotation_policy_v1`).

```sh
# Start a daemon with an opt-in loopback listener alongside the Unix socket
cant daemon --listen 127.0.0.1:7420

# Probe health or call an RPC from curl or the CLI
curl -s http://127.0.0.1:7420/v2/health
curl -s http://127.0.0.1:7420/v2/rpc \
  -H 'Content-Type: application/json' \
  -d '{"type":"ping"}'
cant --url http://127.0.0.1:7420 status
```

To expose the loopback listener to a phone or remote terminal, put it behind Tailscale Serve (`tailscale serve https / http://127.0.0.1:7420`) or an SSH tunnel. See [Protocol v2](docs/protocol-v2.md), [Client protocol](docs/client-protocol.md), and [Capability bindings](docs/capability-bindings.md) for wire types and extension hooks.

## Jobs, rooms & workspaces

Start async commands instead of polling: `(jobs/start ["cargo" "check"])` in Janet, `jobs.start(["cargo", "check"])` in Monty, `cant().background.start({script: "cargo", args: ["check"]})` in PsychoScript (or the `background` MCP tool in Antigravity). Inspect with `cant jobs`.

Sessions on the same daemon can discover peers (`peers/list`), talk in channels (`channels/*`), share guarded room state (`room/*`), and lease isolated Git/`jj` checkouts (`workspaces/*`). Plain JSON values cross language switches; published room functions belong to the guest that published them.

## Documentation

- [Protocol v2](docs/protocol-v2.md) — HTTP/1.1 + WebSocket control plane, sync cursors, idempotency, loopback TCP
- [Capability bindings & Monty SDK](docs/capability-bindings.md)
- [Client protocol](docs/client-protocol.md) — mounted helpers, previews, room documents, live capability updates
- [Context, sub-LM calls & skills](docs/context-and-skills.md) — `ctx/*`, `llm/ask`, `llm/map`, skill delivery
- [Operations](docs/operations.md) — switching languages, `systemd` supervision & rollback, parallel daemons, packaging
- [Workspace pools](docs/workspace-pool.md) — Git/`jj` slot leases
- [Skill projection](docs/skill-projection.md) — language-aware `SKILL.md` generation
- Guest guides: [Janet](skills/repl/references/janet/index.md) · [Monty](skills/repl/references/monty/index.md) · [PsychoScript](skills/repl/references/psychoscript/index.md)

## Config

Lookup order: `$CANT_CONFIG`, `$XDG_CONFIG_HOME/cant/config.json`, `~/.config/cant/config.json`. Data dir: `$CANT_DATA_DIR`, `persistence.dataDir`, `$XDG_DATA_HOME/cant`, `~/.local/share/cant`.

```json
{
  "language": "janet",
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

## Security & notes

- **Not a sandbox:** Guest runners use separate processes with cleared environments, resource limits, and timeouts, but host capabilities and delegated workers run with your user permissions. Use Cant only with trusted projects and agents; put OS sandboxing in a container or VM.
- **Socket & loopback boundary:** The `0600` Unix socket is a same-user admin interface. When `http.listen` is enabled, Cant refuses non-loopback bind addresses (`127.0.0.1` / `[::1]` only), requires `Content-Type: application/json` on `POST /v2/rpc` (`415` otherwise, blocking simple-request CSRF), and checks `Origin` against `Host` on `GET /v2/ws` (`403` on mismatch). Private rooms scope what agents see via Cant, but are not isolated from other processes running as your OS user.
- **Roadmap — scoped capability tokens:** Per-client bearer tokens (`admin`, `ui`, `worker`, `adapter`) are deferred and tracked in [docs/protocol-v2.md](docs/protocol-v2.md#deferred-scoped-capability-tokens). Non-loopback binds stay disabled until scoped tokens land.

## License

MIT ([LICENSE](LICENSE)). Redistributed binaries containing embedded runtimes must also include:

- [Janet 1.43.1 MIT license](third-party/janet/LICENSE) (`cant-janet-runner`)
- [Monty 1.7.0 MIT license](third-party/monty/LICENSE), [CPython 3.14.10 license](third-party/monty/stdlib/LICENSE), and [modification notice](third-party/monty/stdlib/NOTICE) (`cant-monty-runner`)
