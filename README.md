<img src="logo.png" alt="Cant" width="84" />

# Cant

Cant is a persistent, serializable runtime environment for coding agents.

Instead of stateless tool calls that dump raw output back into the prompt on every turn, agents work inside a live REPL backed by a local daemon. Bindings, parsed data, and helper functions carry forward from turn to turn — and checkpoints can restore compatible definitions across restarts without replaying side effects.

Host capabilities are defined once in the daemon and projected idiomatically into swappable embedded runtimes. Cant ships with two guests out of the box: **Janet** (default, a fast Lisp with macros and native `(doc)`) and **Monty** (an embedded Python subset), with no external interpreter or container required. Connect it via the CLI, stdio MCP, or adapters for [Pi](#pi), [Antigravity](#antigravity), [Codex](#codex), and custom clients.

**What it gives you:**

- **Persistent, serializable REPL** — keep search hits, parsed files, and helpers live across turns; Janet and durable Monty can restore compatible definitions across restarts without replaying code.
- **Language-agnostic capability layer** — files, processes, HTTP, jobs, rooms, workspaces, sub-LM calls, and context tools share one host contract and project into whichever guest runtime is active.
- **Background jobs & multi-agent rooms** — run async commands, discover local peers, share reactive state (`room/*`), and publish read-on-demand room documents.
- **Pooled Git/jj workspaces** — lease isolated checkouts for parallel workers and land or discard changes cleanly.
- **Pure sub-LM fan-out (`llm/ask`, `llm/map`)** — classify, extract, or map/reduce chunks outside the main chat window.
- **Durable context frames (`ctx/*`)** — append-only turn/REPL history, pinning, folding, checkpoints, branching, and auto-rotation.
- **Client-mounted helpers & previews** — trusted local workbenches can mount domain helpers and capture structured private previews.

## Install

For a **first install** on Linux or macOS with Rust 1.98 or newer:

```sh
cargo install --locked --git https://github.com/kitfre/cant.git cant
```

From a local checkout, use `cargo install --locked --path crates/cli`. For an uninstalled release build, run `cargo build --release --locked` and put `"$PWD/target/release"` first on `PATH`. Keep `cant`, `cant-janet-runner`, and `cant-monty-runner` together from the same build. No system Python, Janet, or container runtime is needed.

**Upgrading a persistent daemon?** Don't replace the binaries with `cargo install` and restart. Existing checkpoints depend on the producing host and the exact runner. See [packaging](docs/operations.md#janet-packaging--replay-free-upgrades) and [guarded local upgrades](docs/operations.md#guarded-local-upgrade-linux) for preflight and backup instructions.

Use only [trusted projects and agents](#security--notes): host operations run with your user permissions.

## Quickstart

`cant repl` starts the daemon automatically on first use. Commands in the same directory share the default CLI session:

```sh
cant repl --language janet '(def timings [11 5 8]) (+ ;timings)'
cant repl --language janet '(filter |(> $ 7) timings)'
```

Expect `24`, then `@[11 8]`. Run `cant repl` with no code for an interactive prompt (`:vars`, `:history`, `:reset`), or pass `--session demo` for a separate workspace.

### Keeping data across turns

From this checkout's root, search once, hold the matches in the REPL, and read using the saved line number on the next turn:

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

Expect `1`, then `## Install`. For a `repl` **tool** call, pass literal strings in `inputs` instead of interpolating them into source (`(length (get inputs "label"))` in Janet or `len(inputs['label'])` in Monty); inputs last one submission.

Discover operations live with `(doc "files/")` / `(doc files/read)` in Janet, or via `cant repl --op search --query files`, `--op describe --name …`, and `--op inspect --origin user`:

| Task | Janet | Monty |
| --- | --- | --- |
| Run a command | `(get (system/run ["git" "status" "--short"]) :exit-code)` | `system.run(["git", "status", "--short"]).exit_code` |
| List active jobs | `(jobs/list :active-only true)` | `jobs.list(active_only=True)` |
| Find local peers | `(peers/list)` | `peers.list()` |
| Revisit submission 3 | `(results/get 3)` | `results.get(3)` |
| Recall the last result | `(results/last)` | `results.last()` |

## Runtimes

By default, a daemon serves one guest runtime at a time, chosen via `"language"` in config (omission defaults to `janet`). See [switching languages](docs/operations.md#switching-languages) to switch daemons or try Monty in an isolated temp directory.

For persistent JavaScript bindings, try the optional [PsychoScript guest](docs/psychoscript.md). Build it separately with `just build-psychoscript`; the runner bundles Bun. Use the standalone CLI or [enable mixed mode](docs/psychoscript.md#opt-into-a-mixed-host) on a Janet host for room REPLs and new managed sessions.

- **Janet (default, Linux & macOS):** Embedded Janet 1.43.1 with slash/kebab names, keyword options, macros, and native `(doc)`. Compatible definitions serialize into checkpoints and restore across restarts without replaying side effects. Supported by the CLI, managed interactive Pi, [Antigravity over MCP](#antigravity), and direct stdio `cant mcp --session demo` (standalone Pi, Pi one-shot workers, reverse Pi tools, and the standalone Codex plugin currently require Monty). See the [Janet guide](skills/repl/references/janet/index.md).
- **Monty (Python subset):** Embedded Monty 1.7.0 with prebound namespaces (`files`, `system`, …) and explicit `from cant import …` support. Known results are frozen records (`page.total_lines`, `cant.to_wire(page)` for raw wire JSON); open dicts keep exact keys. Monty is not CPython — use host operations for files, processes, and HTTP. See the [Monty guide](skills/repl/references/monty/index.md) and [capability bindings](docs/capability-bindings.md).

### Adding a tool or guest

Define an operation once in [the capability catalog](docs/capability-bindings.md). Run `cant sdk catalog --language janet --markdown` to see the generated reference. The offline catalog describes built-ins, not permissions. Use REPL discovery for the current session's tools, including client extensions.

From a checkout on Linux with Rust and Bun 1.4+, run `just guest-check` to check the catalog projections and exercise Janet, Monty and PsychoScript in isolated workspaces. This includes denied calls and cold restarts. No running daemon or model login is required.

### What survives?

- **Next submission:** bindings and definitions persist in the same session and directory. Recent results and captured output are bounded; use `output/*` to search large captured logs.
- **Runner or daemon restart:** Janet and PsychoScript require checkpoint storage. Monty uses checkpoints when the daemon pins the bundled runner and storage passes preflight. A nonempty `CANT_MONTY_RUNNER` override or a failed checkpoint preflight disables Monty checkpoints; the workspace starts fresh on restart.
- **What a checkpoint restores:** compatible bindings and definitions, not permissions, history, result IDs, or captured output. If a saved helper reports a retired binding, check the current tools and redefine it. Failed evaluations never roll back or replay external side effects.
- **Reset or close:** live state, history, and workspace pins are cleared. With persistence enabled, room data, published documents, `ctx/*` frames, and context briefs live separately in SQLite under retention limits.

## Connect an agent

For Janet or Monty, configure `cant mcp` as a stdio server with `cant` on `PATH` (for Janet, pass `--session <name>` and include `"language": "janet"` on each `repl` call).

For [managed JavaScript](docs/psychoscript.md#managed-javascript-sessions), Pi uses its native adapter, Antigravity uses the installed plugin, and Codex uses a private app-server configuration. Both JavaScript MCP bridges expose `repl` and session-scoped `jobs`; Antigravity also exposes `background`. Use live REPL discovery for tools provided by connected clients.

### Pi

Managed interactive Pi sessions use the adapter hub. Pi as a one-shot worker (`--driver pi`) requires Monty running without checkpoints.

```sh
pi install "$PWD/adapters/pi"
```

Set `CANT_BIN` before launching Pi if needed. Strict mode replaces built-in file, bash, and `mcp__*` tools with `repl`. Use `/repl` for the agent's workspace, `/jobs` for background work, and `/cant [status|strict|hybrid|off|driver pi|agy]` for mode/worker controls. Pi extensions can register REPL-only providers via the `cant:repl:collect:v1` event (see [`repl-providers.ts`](adapters/pi/src/repl-providers.ts)).

### Antigravity

```sh
mkdir -p ~/.gemini/config/plugins
ln -s "$PWD/adapters/antigravity" ~/.gemini/config/plugins/cant
```

Start the Janet daemon first and restart Antigravity after switching languages. Managed interactive sessions use the launching session's workspace; standalone sessions rely on the plugin's pre-tool hook for conversation ID and working directory. Cant's own `agy` workers launch a local `agy acp --stdio` session (`CANT_AGY_BIN` overrides `agy`) with permission requests denied by default.

### Codex

See the [Codex plugin](adapters/codex/) for managed JavaScript and the standalone Monty plugin’s hooks, statusline and `cant repl --attach` workflows. For Cant delegates, the daemon starts a private `codex app-server` (`CANT_CODEX_BIN` overrides `codex`).

## Background work & rooms

Use completion notifications instead of polling. Where enabled, start an async command in your live guest:

- Janet: `(jobs/start ["cargo" "check"])`. Monty: `jobs.start(["cargo", "check"])`. Inspect with `cant jobs`.
- PsychoScript in [Pi](skills/repl/references/psychoscript/jobs.md) or [Codex](adapters/codex/skills/cant-repl/references/psychoscript/jobs.md): `cant().background.start({script: "cargo", args: ["check"]})`.
- [PsychoScript in Antigravity](adapters/antigravity/skills/cant-repl/references/psychoscript/jobs.md): use the `background` MCP tool instead of starting commands in the REPL.

Sessions on the same daemon can discover peers (`peers/list`), open channels (`channels/*`), and share reactive room bindings (`room/*`). Plain JSON values remain readable across language switches; published room functions belong to the guest that published them. See the [Janet](skills/repl/references/janet/channels.md), [Monty](skills/repl/references/monty/channels.md) or [PsychoScript](skills/repl/references/psychoscript/channels.md) channel guides and the [workspace pool guide](docs/workspace-pool.md).

## Documentation

- [Capability bindings & Monty SDK](docs/capability-bindings.md) — `CapabilityMeta`, guest projection, dispatch, and `cant sdk stubs`
- [Client protocol](docs/client-protocol.md) — mounted preludes & private previews, published room documents, reply capabilities, and live capability changes
- [Context, sub-LM calls & skills](docs/context-and-skills.md) — `ctx/*` durable frames/checkpoints/auto-rotation, `llm/ask` & `llm/map`, and cross-harness skill delivery
- [Operations](docs/operations.md) — switching languages, isolated parallel daemons, and Janet release packaging / replay-free upgrades
- [Workspace pools](docs/workspace-pool.md) — pooled Git/jj slots and lifecycle operations
- [Skill projection](docs/skill-projection.md) — language-aware `SKILL.md` templates and bundle regeneration
- Guest REPL references: [Janet](skills/repl/references/janet/index.md) · [Monty](skills/repl/references/monty/index.md) · [PsychoScript](skills/repl/references/psychoscript/index.md)

## Config

Config lookup: `$CANT_CONFIG`, then `$XDG_CONFIG_HOME/cant/config.json`, then `~/.config/cant/config.json`. State directory: `$CANT_DATA_DIR`, then `persistence.dataDir`, then `$XDG_DATA_HOME/cant` or `~/.local/share/cant`.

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

- **Use Cant only with trusted projects and agents.** Guest runners execute in separate processes with cleared environments, private working directories, resource limits, and timeouts, but this is **not** an OS or filesystem sandbox — host capabilities and delegated workers run with your user permissions. OS sandboxing belongs at a higher layer (containers or VMs).
- **Local socket trust boundary:** The daemon's Unix socket (`0600`) is a same-user administrative interface. Private rooms scope what agents see through Cant (requiring explicit membership; making a room public exposes existing history and Room Env), but they are not encrypted or isolated against other processes running as your OS user.

## License

Cant is [MIT-licensed](LICENSE). When redistributing binaries containing the embedded runtimes, include:

- [Janet 1.43.1 MIT license](third-party/janet/LICENSE) for `cant-janet-runner`.
- [Monty 1.7.0 MIT license](third-party/monty/LICENSE), plus the [CPython 3.14.10 license](third-party/monty/stdlib/LICENSE) and [modification notice](third-party/monty/stdlib/NOTICE) for `cant-monty-runner`.
