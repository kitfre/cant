# Cant for Codex

This plugin connects Codex CLI to the [Cant workbench](../../README.md).
Use only the `cant-repl` guide matching the live tool.

## Managed JavaScript

On a [mixed host](../../docs/psychoscript.md#managed-javascript-sessions),
Cant launches Codex with a private `cant_managed` MCP server. It disables the
ordinary `cant` server for that launch, not the plugin hooks. The managed
workspace belongs to the launch, not the Codex thread. Omit `sessionId`,
`cwd` and `language`; don't configure `cant_managed` or try to attach to it.

Use the [PsychoScript guide](skills/cant-repl/references/psychoscript/index.md)
for `repl` and [jobs](skills/cant-repl/references/psychoscript/jobs.md).
Start commands inside the REPL with `cant().background.start({script, args})`;
use the `jobs` MCP tool to list, tail or cancel your own jobs. Use live
`search` and `describe` for client tools. Cant one-shot delegates are disabled.

## Standalone plugin

The bundled `.mcp.json` requires [Monty](skills/cant-repl/references/monty/index.md).
The default Janet daemon requires an explicit `--session` for direct MCP;
that is a different configuration from the thread-based plugin below.

- **`repl` and `jobs` MCP tools** (`cant mcp --disable agents --driver codex` over stdio) with persistent per-thread workspaces (`codex-<thread-id>`). Delegation stays on Codex's native subagents — each subagent thread automatically gets its own isolated Cant REPL workspace.
- **Custom Codex TUI statusline** (`ui://cant/statusline`) showing model, context usage, cwd, live Cant workspace generation (`repl gN`), and Pi-style running jobs badge (`▶ N jobs`).
- **Plugin-bundled lifecycle hooks** (`hooks/hooks.json`):
  - `PreToolUse`: enforces strict Cant mode (denying `Bash` and `apply_patch` with redirects to `repl`; toggle off via `CANT_STRICT=0` or `"strict": false` in `~/.config/cant/config.json`) and injects `cwd`/`sessionId` into `repl` calls (including Git worktrees and subagent threads).
  - `UserPromptSubmit` & `PostToolUse`: drains completed background job notices into `additionalContext`.
  - `Stop`: continues the turn automatically when an `active`-notify background job finishes.
- **`cant-repl` skill** pointing to the references for the live tool's language. Use only that language's examples.

## Install from a checkout

Follow the [Cant build instructions](../../README.md#install), including both native runners. If you built with `cargo build --release --locked`, put the checkout’s `target/release` on `PATH`; for a Cargo install, use Cargo's bin directory instead. From the checkout root:

```sh
codex plugin marketplace add "$PWD"
codex plugin add cant@cant-local
```

Start a new Codex session with `cant` still on `PATH`:

1. **Approve the bundled hooks once:** open `/hooks` in Codex CLI and trust the Cant plugin hooks. (To run in hybrid mode where `Bash` and `apply_patch` remain allowed, set `CANT_STRICT=0` or `"strict": false` in `~/.config/cant/config.json`.)
2. **Enable the Cant statusline:** open `/experimental` and enable **Custom status line** (or set `tui_extensions_statusline = true` under `[features]` in `~/.codex/config.toml`), restart Codex, then open `/statusline` → **Choose a status line provider** → **Cant**.
3. **Verify:** ask Codex to evaluate `2 + 3` in the Monty `repl`. Expect `5`. The footer shows the workspace generation and running jobs.

After [switching languages](../../docs/operations.md#switching-languages), restart Codex and its MCP server. Refresh the cached plugin from the current checkout after upgrades. An already running bridge is pinned to its original language, not the latest config file.

## Hide built-in tools with a Codex profile (`codex -p cant`)

Codex plugins cannot remove built-in tools from the model's tool catalog on their own. To hide Codex's shell and JS code-mode tools while the `PreToolUse` hook redirects `apply_patch`, create `~/.codex/cant.config.toml`:

```toml
[features]
shell_tool = false
code_mode = false
tui_extensions_statusline = true
```

Then start Codex with:

```sh
codex -p cant
```

## Companion terminal workflows (standalone plugin)

Because Codex CLI does not currently expose modal TUI overlays, use a split pane or Codex's integrated terminal to attach straight to the active Codex thread's live workspace and jobs:

```sh
cant repl --attach        # interactive REPL sharing Codex's live workspace (:vars, :history, :jobs, :reset)
cant jobs list --attach   # list jobs for the active Codex thread in this repo
```

Attachment matches active workspaces under the current directory or its ancestors, nearest root first. At the same root it prefers Codex. For a tie, check `cant workspaces` and add `--session ID` to either command. The REPL keeps the workspace’s disabled namespaces and worker driver. If your local settings disable additional namespaces, use a separate session instead.

Use `cant jobs tail "$id"` to inspect output after setting `id` to a listed job ID. To stop that job deliberately, use `cant jobs cancel "$id"`.

## Try a worker

The plugin disables Cant delegates. To run a real worker separately, sign in with `codex login` and use the terminal CLI for your active language (this sends a model request):

- Janet: `cant repl --language janet --driver codex '(agents/run "Reply with the word pong.")'`
- Monty: `cant repl --language monty --driver codex 'agents.run("Reply with the word pong.")'`

Workers run ephemeral turns without the outer Cant plugin. They use read-only sandboxing, disable shell tools and subagents, and reject explicit Cant capability lists (including `[]`) rather than treating them as prompt instructions. If the effective config contains another enabled MCP registration, the worker refuses to start a thread; use a worker configuration without external MCP servers. This policy is for the worker, not the outer Codex session.

## Verify discovery without changing your configuration

Run from the checkout root with a recent Codex CLI (tested with 0.171.0):

```sh
(
  set -eu
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  export HOME="$tmp" CODEX_HOME="$tmp/codex"
  mkdir "$CODEX_HOME"
  codex plugin marketplace add "$PWD"
  codex plugin list --marketplace cant-local --available --json
  codex plugin add cant@cant-local
  codex plugin list --marketplace cant-local --json
)
```

Look for `cant@cant-local` first under `available`, then under `installed` with `enabled: true`. Discovery does not require a running daemon.

## Packaging notes

This bundle uses Codex’s `.codex-plugin/plugin.json` + `.mcp.json` + `hooks/hooks.json` + `skills/` layout because Codex CLI 0.171.0 skips plugin-bundled hooks when a root Agent Plugins `plugin.json` is present. The [repo marketplace](../../.agents/plugins/marketplace.json) points to this directory. Codex caches the package without following external skill symlinks, so the bundled skills must be real Markdown files. Follow the [native generation and check instructions](../../docs/skill-projection.md#regenerating-the-checked-in-files) rather than copying Pi's tree directly: the bundled Codex tool profile disables delegates.
