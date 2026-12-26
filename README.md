<img src="logo.png" alt="Cant" width="84" />

# Cant

A cross-harness, code-first runtime for coding agents.

Cant gives coding agents one shared code-mode environment on your machine. Agents write small programs against your files, processes, databases, terminals, and other agents in a persistent REPL, and keep live bindings across turns in Janet (the default), Monty (an embedded Python subset), or PsychoScript (JavaScript). Compatible definitions survive daemon restarts without replaying side effects.

The runtime runs as a local daemon over HTTP/1.1 and WebSocket (a Unix socket by default, plus an optional loopback TCP listener for Tailscale Serve or SSH). Connect it to Pi, Claude Code, Antigravity, Codex, stdio MCP, the CLI, or your own frontend. Alongside the REPL, Cant provides file-backed modules, multi-agent rooms, append-only context frames, background jobs, and isolated Git or `jj` worktree leases.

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
Harnesses (Pi, Claude Code, Antigravity, Codex)
```

## Install

Prebuilt tarballs for Linux (`x86_64`, `aarch64`) and macOS (`aarch64`) are published on [GitHub Releases](https://github.com/kitfre/cant/releases) for tagged versions. To build from source on Linux or macOS with Rust 1.98+:

```sh
cargo install --locked --git https://github.com/kitfre/cant.git cant
```

From a local checkout, run `cargo install --locked --path crates/cli` (or `cargo build --release --locked` and put `"$PWD/target/release"` first on `PATH`). Both `cargo install` and release tarballs include `cant`, `cant-janet-runner`, and `cant-monty-runner` from the same build. No system Python, Janet, or container runtime is required. The optional PsychoScript runner needs Bun and is built separately with `just build-psychoscript`.

Use Cant only with trusted projects and agents. Host operations run with your user permissions (see [Security and limits](#security-and-limits)).

## Walkthrough

`cant repl` starts the daemon on first use and opens a workspace keyed to the current directory. Anything you bind in one call stays in memory for the next call. Run `cant repl` with no arguments for an interactive prompt (`:vars`, `:history`, `:reset`), or pass `--session demo` for an isolated workspace.

### 1. Keep state between runs

Suppose you want to inspect the sections of this `README.md` file. The first command searches for level-two headings and saves the matches under the name `hits`. The second command reads the first matching line using the saved line number.

**Janet**

```sh
cant repl --language janet '(def hits (get (files/grep "^## " :path "README.md") :matches)) (length hits)'
cant repl --language janet '(def first-hit (get hits 0)) (get (files/read "README.md" :offset (get first-hit :line) :limit 1) :text)'
```

**Monty**

```sh
cant repl --language monty 'from cant import files
hits = files.grep("^## ", path="README.md").matches
len(hits)'
cant repl --language monty 'files.read("README.md", offset=hits[0].line, limit=1).text'
```

The first call prints the number of headings found. The second call prints `"## Install"`. Cant kept `hits` alive in the workspace between processes, so the second call did not search the file again.

When calling the `repl` tool from an agent, pass untrusted or multiline text through `inputs` so you never have to escape quotes into code: `(length (get inputs "label"))` in Janet, `len(inputs["label"])` in Monty.

#### Give it a try

- Print every heading text from the matches you already saved:
  `cant repl --language janet '(map |($ :text) hits)'`
- Introduce a typo: run `cant repl --language janet 'hitss'`, then run `cant repl --language janet '(length hits)'`. Cant reports the unknown symbol and keeps your earlier bindings intact.
- List the user bindings currently live in this workspace with `cant repl --op inspect --origin user`, or ask Janet what file operations exist with `cant repl --language janet '(doc "files/")'`.

### 2. Save a helper as a module

A binding in the REPL lives in that workspace. When a small helper turns out to be useful across sessions, save it as a module. Private drafts are ordinary `0600` files stored outside your checkout under `<Cant data dir>/modules/<scope>/`.

Save the heading search as a draft module named `headings`. Revision `0` creates a new draft; later saves pass the current revision. Module bodies compile in isolation with explicit top-level `defn` forms and docstrings.

```sh
cant repl --language janet '(def saved (modules/save "headings" "(defn find-headings \"Return level-two headings in path.\" [path]\n  (map (fn [m] (get m :text))\n       (get (files/grep \"^## \" :path path) :matches)))\n" 0)) (get saved :path)'
```

Saving writes the file and prints its path without running any code. Load it explicitly and call it:

```sh
cant repl --language janet '(import cant/headings) (headings/find-headings "README.md")'
```

You can edit that draft file in your own editor. Source changes on disk never reload behind your back. Once you have reviewed the edit, run `(reload cant/headings)`. If the edited file fails to compile, Cant keeps the last working version.

When a helper belongs in the repository, promote the reviewed revision with `(modules/promote "headings" (get saved :revision))`. Cant writes `.cant/modules/headings.janet` and removes the private draft. It never overwrites an existing file or creates a commit. Monty (`from cant import headings`) and PsychoScript (`import { headings } from "cant"`) follow the same flow in their own syntax.

### 3. Talk to the daemon over HTTP and WebSocket

Cant serves one HTTP/1.1 and WebSocket API ([Protocol v2](docs/protocol-v2.md)) over both its local Unix socket and an opt-in loopback TCP address. You can enable the TCP listener with `--listen`, `CANT_HTTP_LISTEN`, or `http.listen` in `config.json`.

```sh
# Start an isolated daemon with a loopback HTTP/WS listener alongside its Unix socket
cant daemon --listen 127.0.0.1:7420

# Probe health or run a typed RPC from curl or the CLI
curl -s http://127.0.0.1:7420/v2/health
curl -s http://127.0.0.1:7420/v2/rpc \
  -H 'Content-Type: application/json' \
  -d '{"type":"ping"}'
cant --url http://127.0.0.1:7420 status
```

The API has three endpoints:

| Endpoint | Purpose |
| --- | --- |
| `GET /v2/health` | Liveness, active guest/drivers, and current event-log frontier (`epoch`, `earliest_seq`, `latest_seq`) |
| `POST /v2/rpc` | Stateless JSON RPCs (`Content-Type: application/json`, fixed `Content-Length`, optional `Idempotency-Key`) |
| `GET /v2/ws` | RFC 6455 WebSocket for cursor-based `sync` / `event` replay, multiplexed RPCs, and adapter callbacks |

To reach the loopback listener from a phone or another machine, put it behind Tailscale Serve (`tailscale serve https / http://127.0.0.1:7420`) or an SSH tunnel.

## Quick reference

| Task | Janet | Monty |
| --- | --- | --- |
| Run a command | `(get (system/run ["git" "status" "--short"]) :exit-code)` | `system.run(["git", "status", "--short"]).exit_code` |
| Start a background job | `(jobs/start ["cargo" "check"])` | `jobs.start(["cargo", "check"])` |
| List active jobs | `(jobs/list :active-only true)` | `jobs.list(active_only=True)` |
| Find local peers | `(peers/list)` | `peers.list()` |
| Revisit submission 3 | `(results/get 3)` | `results.get(3)` |
| Recall the last result | `(results/last)` | `results.last()` |

Inspect the full capability catalog live with `cant repl --op search --query files`, `cant repl --op describe --name ...`, or `cant sdk catalog --language janet --markdown`.

## Runtimes and persistence

A daemon serves one default guest at a time (`"language"` in `config.json`, defaulting to `"janet"`). See [switching languages](docs/operations.md#switching-languages) to change it, or run a second daemon in a temporary directory.

Janet 1.43.1 is the default guest on Linux and macOS. It uses slash and kebab names, keyword options, macros, and `(doc)`. It works with the CLI, managed Pi, Antigravity, and `cant mcp --session demo`. See the [Janet guide](skills/repl/references/janet/index.md).

Monty 1.7.0 is an embedded Python subset with `from cant import ...` and frozen result records (`cant.to_wire(x)` converts a record to plain JSON). It is not CPython; file and process I/O go through Cant host calls. Standalone Pi, Pi one-shot workers, and the standalone Codex plugin use Monty. See the [Monty guide](skills/repl/references/monty/index.md).

PsychoScript is an optional JavaScript guest built with `just build-psychoscript` (which bundles Bun). It can run standalone or in [mixed mode](docs/psychoscript.md#opt-into-a-mixed-host) on a Janet host. On Linux with Rust and Bun 1.4+, `just guest-check` tests all three guests in isolated workspaces without a running daemon or model login.

Between turns, bindings and definitions stay live while captured output stays bounded (`output/*` searches large logs). Across daemon restarts, Janet and PsychoScript checkpoint definitions (Monty checkpoints with its bundled runner). Restores reload definitions without replaying side effects, history, permissions, or result IDs. If a runner upgrade invalidates an old checkpoint, Cant fails closed and tells the agent to run `op="reset"`. Reset and close clear live REPL bindings, history, and workspace pins. Private module files, room state, published documents, and `ctx/*` frames live separately and survive resets.

## Connect an agent

Any MCP client can talk to Cant over stdio with `cant mcp` (for Janet, pass `--session <name>` and `"language": "janet"` on each `repl` call).

- **Pi:** `pi install "$PWD/adapters/pi"` (set `CANT_BIN` if needed). Strict mode replaces built-in file, bash, and MCP tools with `repl`. Commands: `/repl`, `/jobs`, and `/cant [status|strict|hybrid|off|driver pi|agy]`. Extensions can contribute REPL providers via `cant:repl:collect:v1` ([`repl-providers.ts`](adapters/pi/src/repl-providers.ts)).
- **Claude Code:** `claude mcp add cant -- cant mcp --session demo` (pass `--language monty` against a Monty daemon).
- **Antigravity:** `mkdir -p ~/.gemini/config/plugins && ln -s "$PWD/adapters/antigravity" ~/.gemini/config/plugins/cant`. Start the Janet daemon first. Cant's `agy` workers run `agy acp --stdio` (`CANT_AGY_BIN` overrides `agy`) with permissions denied by default.
- **Codex:** See [`adapters/codex/`](adapters/codex/) for managed JavaScript and standalone Monty setup. Delegated workers run a private `codex app-server` (`CANT_CODEX_BIN` overrides `codex`).

## Rooms, workspaces, and Linux supervision

Sessions on the same daemon can discover peers (`peers/list`), talk in channels (`channels/*`), share CAS-guarded room state with watches (`room/*`), keep append-only context frames (`ctx/*` pin, fold, checkpoint, branch, auto-rotate), and lease isolated Git or `jj` worktrees (`workspaces/*`). Plain JSON values cross language switches. Published room functions stay scoped to the guest that published them.

For continuous local use on Linux, Cant ships `systemd` `Type=notify` units ([`cant.service`](docs/systemd/cant.service) and [`cant-rollback.service`](docs/systemd/cant-rollback.service)), a live SQLite and socket watchdog, `cant restart` / `(daemon/restart)`, and atomic live swaps with automatic rollback via `scripts/install-cant.py` (see [Operations](docs/operations.md#self-healing-systemd-supervision--live-swap-linux)).

## Documentation

- [Protocol v2](docs/protocol-v2.md): HTTP/1.1 and WebSocket control plane, sync cursors, idempotency, loopback TCP
- [Capability bindings and Monty SDK](docs/capability-bindings.md): shared host catalog and guest projection
- [Client protocol](docs/client-protocol.md): mounted helpers, previews, room documents, live capability updates
- [Context, sub-LM calls, and skills](docs/context-and-skills.md): `ctx/*`, `llm/ask`, `llm/map`, skill delivery
- [Operations](docs/operations.md): switching languages, `systemd` supervision and rollback, parallel daemons, packaging
- [Workspace pools](docs/workspace-pool.md): Git and `jj` slot leases
- [Skill projection](docs/skill-projection.md): language-aware `SKILL.md` generation
- Guest guides: [Janet](skills/repl/references/janet/index.md), [Monty](skills/repl/references/monty/index.md), [PsychoScript](skills/repl/references/psychoscript/index.md)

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
- [Monty 1.7.0 MIT license](third-party/monty/LICENSE), [CPython 3.14.10 license](third-party/monty/stdlib/LICENSE), and [modification notice](third-party/monty/stdlib/NOTICE) (`cant-monty-runner`)
