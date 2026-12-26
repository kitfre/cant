# PsychoScript: persistent JavaScript in Cant

Experimental. Use the standalone CLI or opt into a mixed Janet host. See the
[PsychoScript REPL guide](../skills/repl/references/psychoscript/index.md)
for working examples. Cant uses the TypeScript implementation of
[PsychoScript 0.21.0](https://github.com/anomalyco/psychoscript/tree/v0.21.0),
not the Rust crate. A workspace keeps top-level declarations, closures and shared
objects across submissions. A compatible checkpoint restores the interpreter's
state, not a transcript of code to run again.

## Try it without switching your daemon

From the checkout root on Linux, with the usual Rust toolchain, `just` and Bun 1.4+
for the build, run `just build-psychoscript`. This builds `target/debug/cant` and
its standalone sibling `cant-psychoscript-runner`. Keep them together. Bun and
Node are not required on the machine running the binaries. The default Cargo
build does not install the JavaScript runner.

In an ordinary terminal outside a managed session, try the following. The demo
uses a separate socket **and** private data directory. It does not isolate host
permissions: only run code you trust.

```sh
(
  set -eu
  demo=$(mktemp -d /tmp/cant-ps.XXXXXXXX)
  mkdir -m 700 "$demo/data"
  export CANT_CONFIG="$demo/config.json" CANT_SOCKET="$demo/cant.sock" CANT_DATA_DIR="$demo/data"
  printf '%s\n' '{"language":"psychoscript"}' > "$CANT_CONFIG"
  printf 'Demo socket: %s\n' "$CANT_SOCKET"
  cant="$PWD/target/debug/cant"
  "$cant" repl --language psychoscript '
    const text = cant().files.read({path: "README.md"}).text
    const headings = () => text.split("\n").filter(line => line.startsWith("## "))
    headings().length'
  "$cant" shutdown
  "$cant" repl --language psychoscript 'headings().slice(0, 2)'
  "$cant" repl --op inspect --origin user
  "$cant" repl --op describe --name files.read
  "$cant" shutdown
  rm -r "$demo"
)
```

The second process can call `headings()` without reading the file again. Keep the
same session, working directory and data directory. `--language` checks the active
language; **config** selects it. If the example stops early, stop its daemon with
`target/debug/cant --socket /path/to/demo/cant.sock shutdown` before removing the
temporary directory. Never restart a shared daemon just to try this guest.

## Writing cells

- The last expression is the result. Top-level `let`, `const`, `var`, `function`
  and `class` persist automatically. Use `{ let scratch = … }` for local work.
  Assignment updates a captured `let`; redeclaring it in a later cell creates a
  new binding. Earlier closures keep the old binding. Retained data can include
  file contents, supplied `inputs` and other private information.
- `cant()` gives you this submission's tools. Call `cant().files.read({path})`
  inside a reusable helper, **not** `const read = cant().files.read` in an earlier
  cell. A saved tool expires even if a tool of the same name still exists.
  Results are data and can be kept. `inputs` is refreshed for each submission.
- Use `--op search --query files` and `--op describe --name files.read` to find
  signatures. Calls are synchronous. Use exact wire field names and JSON values;
  pass one object for options, one array for spread calls, one value for a scalar,
  and no arguments for zero-argument tools. There is no ambient Node/Bun API or
  npm loader inside the guest.
- Use `--op inspect --origin user` to list user bindings. A thrown exception does
  not roll back previous mutations or host effects. Check what happened before
  retrying. Use `--op reset` only to deliberately discard a workspace.

## How it fits

The Rust provider in `crates/lang-psychoscript` projects the visible Cant catalog.
The compiled runner in `runner/` speaks Cant's internal runner NDJSON protocol over
private pipes and uses the separate checkpoint socket for snapshot bytes.
PsychoScript's experimental session API owns the bindings. Cant owns workspace
identity, tool dispatch, checkpoint authentication, and inline/deferred saves.
The runner saves **between** submissions, never by resuming a pending host call.
A retained unresolved Promise or active `AbortSignal.timeout` keeps the workspace
live-only: settle it or drop references before shutdown. PsychoScript can reuse
cell identifiers after restore, so the runner checks these records at save and
restore against the pinned snapshot format. During live evaluation, both the
cell ID and the lifetime of each tool handle must match the active call.

Cant enforces process deadlines. The runner samples resident memory after
restore and between cells against `persistence.replLiveMemoryMb`; this is not
a hard heap limit. Avoid large allocations inside a cell.

Treat snapshots as private and build-specific. Keep the exact host and runner
binaries: rebuilding or upgrading can invalidate checkpoints. A live-only warning
means the latest state is not recoverable on restart. A lost workspace must not
be repaired by automatically replaying old cells. History and captured output
are not VM snapshots.

## Opt into a mixed host

For a private demo, use the separate socket and 0700 data directory above.
In addition to `just build-psychoscript`, build the Janet sibling with
`cargo build --locked --target-dir target -p cant --bin cant-janet-runner`.
Before starting the demo daemon, use this config **instead** of the standalone
one. Use `target/debug/cant ping` to start it and `target/debug/cant shutdown`
when finished, both inside that environment. This is not a sandbox:

```json
{"language":"janet","mixedGuests":true}
```

The primary must be Janet (also the default). Both runners must be executable
siblings of `cant`. Cant checks durable storage and pins both runners before
opening the store or asking a running daemon to stop on `cant restart`.
Installing both runners alone changes nothing. With `mixedGuests` absent or
false, only the configured primary runs and stored mixed preferences are ignored.
`"language":"psychoscript"` still selects standalone JavaScript, not mixed mode.

On a mixed host, ping, ordinary CLI REPLs, direct messages, helper scripts and
mounts stay on Janet. The default backend (initially Janet) applies to room
REPLs and new interactive sessions, including unbound sessions. A room can
override it. Changes persist without a restart, don't convert or delete
workspaces, and **never move existing sessions**. Each session keeps its guest
across restarts.

### Managed JavaScript sessions

Start a **new** interactive session after selecting PsychoScript for the room
or default. Cant binds its REPL to the driver, session and working directory
for that launch. Neither a request's `language` field nor a conversation or
thread ID selects the workspace. A stale or mismatched launch fails rather
than falling back to Janet or a standalone workspace.

- **Pi** uses its native adapter. Pi checks the guest's tool schema and reports
  a matching extension marker before Cant publishes the launch.
- **Antigravity** (`agy acp`) uses the installed [Cant plugin](../README.md#antigravity).
  Its MCP server must inherit the launch environment. Unlike standalone use,
  the managed session doesn't rely on the hook for its workspace.
- **Codex** (`codex app-server`) uses a private `cant_managed` MCP server.
  Cant disables the ordinary `cant` server for that process only, not the
  plugin hooks. Leave `cant_managed` to Cant; conflicting local settings can
  prevent startup.

Both managed MCP profiles expose `repl` and `jobs` for the launching session.
Omit `sessionId`, `cwd` and `language` on MCP requests. Both profiles disable
Cant one-shot delegates. Standalone `cant mcp` doesn't offer JavaScript. Use the
jobs guide for your driver:

- [Pi](../skills/repl/references/psychoscript/jobs.md) and
  [Codex](../adapters/codex/skills/cant-repl/references/psychoscript/jobs.md)
  start commands with `cant().background.start({script, args})`.
- [Antigravity](../adapters/antigravity/skills/cant-repl/references/psychoscript/jobs.md)
  uses its separate `background` MCP tool. Start commands with `op: "run"`;
  `op: "watch"` needs a job ID. Managed channel messages arrive as turns.

### Discovery and coordination

Use `op: "search"` and `op: "describe"` on the **live** REPL. A managed
session can call enabled global adapter tools, for example
`cant().project.actions("demo")` if a connected client provides that tool.
Reply tools may be valid only for the originating turn. A tool's presence
doesn't grant access to a project or room; check caller permissions and don't
reuse stale handles.

On a mixed host, authorized room REPLs and managed sessions can discover
[interactive sessions](../skills/repl/references/psychoscript/channels.md) and
use `cant().sessions.list()`. The list is **not confined to the current room**:
it includes unbound sessions and sessions in other channels the caller can
access. A room route alone doesn't provide managed adapters or reply tools.

Use the mounted source checkout by default; see the
[pool guide](../skills/pools/references/psychoscript/index.md)
for isolated work. Standalone JavaScript doesn't provide session management.
Share [JSON room values](../skills/repl/references/psychoscript/room-env.md)
with `cant().room.set({name, value})`. Prelude mounts, view previews and
published room functions aren't available in JavaScript.

### Local operator protocol

Use the daemon control socket, not an agent tool or the single-host
`set_guest_language` request. Supply the exact open channel ID (not its name),
then send the observed revision back with the same ID. For example:

```jsonl
{"type":"backend_settings","channel_id":"ch-7"}
{"type":"set_backend","channel_id":"ch-7","revision":"<observed revision>","change":{"kind":"channel","guest":"psychoscript"}}
```

Both return `type: backend_settings` with a `settings` object containing
`channel_id`, `revision`, `available`, `default`, `channel_override`, `route`
and non-stopped session `pins` (`session_id`, `guest`; null guest means unknown).
Set the channel's `guest` explicitly to `null` to inherit, or use
`{"kind":"default","guest":"janet"}` to change the default. With `channel_id`
null, only the default can be read or changed. On stale revision, read again
and reconfirm rather than retrying a write blindly.

The revision guards settings, not execution. Pass the entire observed route
epoch to `repl_room_v1` in `route: {channelId, epoch}`. The guest in
`mixed:v1:<guest>:<base UUID>:<route UUID>` is a hint; the daemon checks the
route and selects the guest. Changing effective backend invalidates old routes,
even after switching back. Changing only inheritance keeps the route valid.

Run `just test-psychoscript` for the TypeScript checks and opt-in pinned-runner
integration tests, in addition to `just ci` for the Rust workspace.
