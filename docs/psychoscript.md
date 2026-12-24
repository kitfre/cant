# PsychoScript: persistent JavaScript in Cant

Experimental, standalone CLI only. Cant uses the TypeScript implementation of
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
The compiled runner in `runner/` speaks Cant's existing NDJSON protocol over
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

This guest does not provide managed agents, MCP, client-mounted preludes or room
computations. It is not a sandbox for untrusted code. Run `just test-psychoscript`
for the TypeScript checks and the opt-in pinned-runner integration test, in
addition to `just ci` for the Rust workspace.
