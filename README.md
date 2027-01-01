<img src="logo.png" alt="Cant" width="84" />

# Cant

A cross-harness, code-first runtime for coding agents, powered by serializable REPL state.

Code mode works because writing a short program beats chaining stateless tool calls. Cant pushes code mode all the way: agents run small programs against your files, processes, databases, terminals, MCP servers, and other agents inside a persistent REPL, keeping live bindings across turns in Janet, Lua 5.4, Monty (an embedded Python subset), or PsychoScript (JavaScript). Compatible definitions serialize into checkpoints and survive daemon restarts without replaying side effects.

Cant runs as a single local daemon over HTTP/1.1 and WebSocket (a Unix socket by default, with an opt-in loopback TCP listener). It is built to be the shared runtime foundation underneath your agent harnesses, terminal UIs, scheduled automations, and custom clients.

```text
Clients (CLI, MCP, TUIs, automations, custom frontends)
        │  HTTP/1.1 + WebSocket (UDS or 127.0.0.1)
        ▼
┌─────────────────── Cant ────────────────────┐
│  REPLs       Janet, Lua, Monty, PsychoScript│
│              (on by default; optional)      │
│  Tools/MCP   auto-projected or native MCP   │
│  Modules     drafts -> .agents/modules      │
│  Rooms       channels, Room Env, watches    │
│  Context     frames, pin, fold, branch      │
│  Workspaces  Git / jj slot leases           │
└─────────────────────────────────────────────┘
        │
        ▼
Harnesses (Pi, Claude Code, Antigravity, Codex)
```

The REPL is **on by default**, and **optional**: pass `--mode native` (or pick the `"native"` session backend on a mixed host) to keep Cant's rooms, Room Env, live skills, checkpoints, workspace pools, and adapter tools over standard MCP tools while using your harness's own native coding tools or local code mode. See [Native mode (no REPL)](docs/native-mode.md).

## Install

Prebuilt tarballs for Linux (`x86_64`, `aarch64`) and macOS (`aarch64`) are published on [GitHub Releases](https://github.com/kitfre/cant/releases) for tagged versions. To build from source on Linux or macOS with Rust 1.98+:

```sh
cargo install --locked --git https://github.com/kitfre/cant.git cant
```

From a local checkout, run `cargo install --locked --path crates/cli` (or `cargo build --release --locked` and put `"$PWD/target/release"` first on `PATH`). Both `cargo install` and release tarballs include `cant`, `cant-janet-runner`, `cant-lua-runner`, and `cant-monty-runner` from the same build. No system Python, Janet, or container runtime is required. The optional PsychoScript runner needs Bun and is built separately with `just build-psychoscript`.

Use Cant only with trusted projects and agents. Host operations run with your user permissions (see [Security and limits](#security-and-limits)).

## Features

- **Persistent, serializable REPLs:** Keep variables, parsed data, and helper functions live across turns in Janet (default), Lua 5.4, Monty (Python subset), or PsychoScript (JavaScript), including mixed-guest hosts. Definitions survive daemon restarts without replaying side effects.
- **Cross-harness runtime with automatic MCP projection:** Connect Pi, Claude Code, Antigravity, Codex, stdio MCP, or the CLI to the same daemon. Configured MCP servers and mounted client tools project automatically into typed, discoverable calls in your chosen guest language (`op="search"`, `op="describe"`).
- **Reusable modules:** Prototype helpers as private workspace drafts (`modules/*`), review and reload explicitly, promote to `.agents/modules/<lang>/` for the repository, or keep personal helpers globally in `~/.agents/modules/<lang>/` (project overrides global).
- **Collaborative agent environments:** Coordinate peers across channels and hub/subchannel groups (`channels/*`), share CAS-guarded state and watches in Room Env (`room/*`), manage append-only context frames and checkpoints (`ctx/*`), and lease isolated Git or `jj` worktrees (`workspaces/*`).
- **Local HTTP/WS control plane & stateless scripts:** Drive Cant from scripts, TUIs, or remote frontends over [Protocol v2](docs/protocol-v2.md) (with a canonical JSON Schema in [`docs/protocol/v2.schema.json`](docs/protocol/v2.schema.json)), run stateless one-shot scripts with `EvalScript` for bounded JSON results, and supervise continuous Linux installs with `systemd` live-swap rollback.

New to Cant? Start with the [Walkthrough](docs/walkthrough.md) to run your first stateful REPL cells, promote a module, and talk to the daemon over HTTP/WS.

## Runtimes and persistence

A daemon serves one default guest (`"language"` in `config.json`, defaulting to `"janet"`), or runs multiple guests side by side when `"mixedGuests": true` is enabled. See [Operations](docs/operations.md#switching-languages) for switching guests or running isolated daemons.

- **Janet 1.43.1** (default on Linux and macOS): Slash and kebab names, keyword options, macros, and `(doc)`. Works with the CLI, managed Pi, Antigravity, and `cant mcp --session demo`. See the [Janet guide](skills/repl/references/janet/index.md).
- **Lua 5.4.9**: Sandboxed Lua with dotted host calls, shared mutable closures and graph checkpoints. Set "language" to "lua" and restart, then try `cant repl --language lua 'files.read{path="README.md", limit=5}.text'`. See the [Lua guide](skills/repl/references/lua/index.md).
- **Monty 1.7.0**: Embedded Python subset with `from cant import ...` and frozen result records (`cant.to_wire(x)` converts records to plain JSON). File and process I/O go through Cant host calls rather than CPython. See the [Monty guide](skills/repl/references/monty/index.md).
- **PsychoScript** (optional): JavaScript guest built with `just build-psychoscript` (bundles Bun). Runs standalone or in mixed mode alongside Janet, Lua and Monty. See [docs/psychoscript.md](docs/psychoscript.md) and the [PsychoScript guide](skills/repl/references/psychoscript/index.md).
- **Native** (no REPL, optional): Keeps the harness's built-in file/shell tools (or a local code mode like Pi's `codemode`) and exposes Cant's control plane—`cant_room`, `cant_channels`, `cant_skills`, `cant_ctx`, plus `cant_sessions`/`cant_workspaces` for stewards and live adapter tools—as grouped MCP tools with no guest VM or checkpoints. See [docs/native-mode.md](docs/native-mode.md).

Between turns, bindings and definitions stay live while large tool output stays bounded (`output/*` searches saved logs). Across daemon restarts, all four runners checkpoint definitions with ABI-versioned compatibility stamps and restore them without replaying side effects, history, permissions, or result IDs; on clean incompatible upgrades, Cant starts a fresh workspace automatically with a one-line notice (reserving `lost` + explicit `op="reset"` for ambiguous mid-eval crashes or integrity failures). Reset and close clear live REPL bindings, history, and workspace pins; private module drafts, room state, published documents, and `ctx/*` frames live separately and survive resets.

On Linux with Rust and Bun 1.4+, `just guest-check` verifies all four guests in isolated workspaces without a running daemon or model login.

## Supported agents

Cant exposes the same REPL, capabilities, and projected MCP tools across harnesses:

| Harness | Integration | Notes |
| --- | --- | --- |
| **Pi** | `pi install "$PWD/adapters/pi"` | Strict mode replaces built-in file, bash, and MCP tools with `repl`; managed `native` sessions keep Pi's built-in tools (and Pi's `codemode` if enabled) plus Cant's control tools, while managed REPL sessions pass `--exclude-tools codemode`. Commands: `/repl`, `/jobs`, `/cant [status\|strict\|hybrid\|off\|driver pi\|agy]`. Extensions can add REPL providers via `cant:repl:collect:v1` ([`repl-providers.ts`](adapters/pi/src/repl-providers.ts)). |
| **Claude Code** | `claude mcp add cant -- cant mcp --session demo` | Connects over stdio MCP (pass `--language monty` against a Monty daemon, or `--mode native` to use Cant's control plane without the REPL). |
| **Antigravity** | `mkdir -p ~/.gemini/config/plugins && ln -s "$PWD/adapters/antigravity" ~/.gemini/config/plugins/cant` | Start the Janet daemon first. Delegated `agy` workers run `agy acp --stdio` (`CANT_AGY_BIN` overrides `agy`) with permissions denied by default; managed `native` sessions auto-route to control tools and allow native file/shell tools. |
| **Codex** | See [`adapters/codex/`](adapters/codex/) | Supports managed REPL, managed `native`, and standalone setups. Delegated workers run a private `codex app-server` (`CANT_CODEX_BIN` overrides `codex`). |
| **Any MCP client / CLI** | `cant mcp --session <name>` or `cant repl` | Works over stdio MCP (`--mode native` for REPL-free control-plane tools; pass `"language": "janet"` on `repl` calls for Janet) or directly from the shell and Protocol v2 HTTP/WS. |

## Documentation

- [Walkthrough](docs/walkthrough.md): stateful REPL cells, drafting and promoting a module, HTTP/WS examples, and quick reference
- [Native mode (no REPL)](docs/native-mode.md): toggling the REPL off for native harness tools, local code modes, custom harnesses, and A/B telemetry
- [Reusable modules](docs/modules.md): private drafts, `.agents/modules/<lang>/`, global `~/.agents/modules/<lang>/`, precedence, and reload rules
- [Rooms and collaboration](docs/rooms.md): multi-agent channels, hubs/subchannels, Room Env + watches, `ctx/*` frames, workspace pools, and Linux `systemd` supervision
- [Protocol v2](docs/protocol-v2.md): HTTP/1.1 and WebSocket control plane, sync cursors, idempotency, loopback TCP, and [`v2.schema.json`](docs/protocol/v2.schema.json)
- [Capability bindings and Monty SDK](docs/capability-bindings.md): shared host catalog, MCP projection, and guest bindings
- [Client protocol](docs/client-protocol.md): mounted helpers, previews, room documents, live capability updates
- [Context, sub-LM calls, and skills](docs/context-and-skills.md): `ctx/*`, `llm/ask`, `llm/map`, cross-harness skill delivery
- [Workspace pools](docs/workspace-pool.md): isolated Git and `jj` slot leases
- [Operations](docs/operations.md): switching languages, `systemd` supervision and rollback, parallel daemons, packaging
- [Skill projection](docs/skill-projection.md): language-aware `SKILL.md` generation
- Guest guides: [Janet](skills/repl/references/janet/index.md), [Lua](skills/repl/references/lua/index.md), [Monty](skills/repl/references/monty/index.md), [PsychoScript](skills/repl/references/psychoscript/index.md)

## Config

Config lookup order: `$CANT_CONFIG`, `$XDG_CONFIG_HOME/cant/config.json`, `~/.config/cant/config.json`.
Data directory lookup order: `$CANT_DATA_DIR`, `persistence.dataDir`, `$XDG_DATA_HOME/cant`, `~/.local/share/cant`.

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

## Security and limits

Guest runners execute in separate processes with cleared environments, resource limits, and timeouts, while host capabilities and delegated workers run with your user permissions. Cant is not a sandbox. Use it only with trusted projects and agents, and place OS isolation in a container or VM.

The `0600` Unix socket is a same-user admin interface. When `http.listen` is enabled, Cant refuses non-loopback bind addresses (`127.0.0.1` and `[::1]` only), requires `Content-Type: application/json` on `POST /v2/rpc` (`415` otherwise, to block browser simple-request CSRF), and validates `Origin` against `Host` on `GET /v2/ws` (`403` on mismatch). Private rooms scope what agents see through Cant, not what other processes under your OS user can read.

Per-client scoped capability tokens (`admin`, `ui`, `worker`, `adapter`) are planned next and documented in [docs/protocol-v2.md](docs/protocol-v2.md#deferred-scoped-capability-tokens). Non-loopback binds stay disabled until scoped tokens land.

## License

MIT ([LICENSE](LICENSE)). Redistributed binaries containing embedded runtimes must also include:

- [Janet 1.43.1 MIT license](third-party/janet/LICENSE) (`cant-janet-runner`)
- [Lua 5.4.9 MIT license](third-party/lua/LICENSE) (`cant-lua-runner`)
- [Monty 1.7.0 MIT license](third-party/monty/LICENSE), [CPython 3.14.10 license](third-party/monty/stdlib/LICENSE), and [modification notice](third-party/monty/stdlib/NOTICE) (`cant-monty-runner`)
