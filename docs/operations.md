# Operations: Switching Languages & Janet Packaging

## Switching languages

In single-guest mode, the daemon runs `janet` (default), `monty`, or the optional [standalone `psychoscript` guest](psychoscript.md). Use lowercase IDs; `python` and `javascript` are program formats, not selectors. The steps below switch between Janet and Monty.

For [mixed mode](psychoscript.md#opt-into-a-mixed-host), keep `"language": "janet"` and enable `"mixedGuests": true`. Select PsychoScript for room REPLs and new [managed sessions](psychoscript.md#managed-javascript-sessions) without changing the primary. Disable mixed mode before switching to Monty.

1. Save anything you need from live sessions and finish running jobs first. Merge `"language": "monty"` (or `"janet"`) into the top-level config file (`$CANT_CONFIG` or `~/.config/cant/config.json`).
2. From a terminal with the intended binary and environment, run `cant restart --drain 30`. This replaces the daemon on that socket, waiting up to 30 seconds for admitted turns (work still running can be interrupted). Editing config alone doesn't switch a running daemon.
3. Check `cant ping` for `"languages": ["monty"]`, then verify with `cant repl --language monty '2 + 3'` (expect `5`). `cant repl --language janet` now rejects the mismatch — `--language` asserts the guest, it never changes one. Offline `cant skills render --language …` selects documentation only.
4. Reopen interactive terminals, restart MCP bridges and their clients, and reload Pi (`/reload`, or restart Pi for environment changes). Refresh cached plugins after upgrades. Clients pin the language for their lifetime — wait for fresh tool help and don't resend old source on a timeout or mismatch. In a managed room, refresh [skills and processes](context-and-skills.md#skills-catalog--cross-harness-delivery) too.

**Roll back** by setting `"language": "janet"`, restarting and refreshing clients the same way, then checking `cant repl --language janet '(+ 2 3)'`. Use the **new binaries** in both directions.

### Managed sessions and upgrades

New managed sessions keep the guest they started with. Switching the daemon does **not** convert them: sessions pinned to another guest stay paused until that guest is available again. Standalone REPL workspaces are separate.

**Before upgrading**, finish running work, stop clients that might auto-start Cant, and run `cant shutdown`. With Cant stopped, back up the entire private state directory, including its key. Never point old binaries at the upgraded database; restore the matching backup first if you need to downgrade.

Databases from before schema v28 did not record the managed guest. Normal startup leaves those sessions unpinned and paused. Cant never guesses from config, transcripts or checkpoints. If you're unsure of the original guest, leave the session paused.

With Cant stopped, check the socket and config. Enable persistence and set `language` to the guest you're confirming (`janet` or `monty`). If set, `CANT_CONFIG` must be a UTF-8 path to an existing file. **Explicitly set `CANT_DATA_DIR`** to the absolute UTF-8 path of the original state directory containing `cant.db` (not the backup), even if you normally use the default. Replace `/workspace/demo/state` below with that directory. Choose **one** foreground start:

- **One or more sessions**, for example `CANT_DATA_DIR=/workspace/demo/state cant daemon --adopt-legacy-guest janet --adopt-legacy-session sess_demo --adopt-legacy-session sess_next`. Repeat `--adopt-legacy-session` once per exact ID. Only those sessions are pinned. If any ID is missing, repeated or already pinned, startup fails and none of the requested pins are applied. Explicit IDs resolve conflicting checkpoint languages in favor of the guest you name without deleting or converting checkpoints.
- **Bulk**, for example `CANT_DATA_DIR=/workspace/demo/state cant daemon --adopt-legacy-guest monty`. Use this only if you're sure **all** eligible legacy sessions used that guest, including those with no checkpoints. Sessions that own a checkpoint for a different guest are skipped. For mixed histories, use explicit IDs instead.

Confirmation is permanent and happens during startup, before session recovery. It cannot change an existing pin. Omit both flags on subsequent normal starts; don't add them to a service definition.

### Private module files

Workspace drafts are ordinary UTF-8 files under `<Cant data dir>/modules/<opaque scope>/`, named `<name>.janet`, `<name>.py` or `<name>.js`. `(modules/directory)` in Janet, `modules.directory()` in Monty or `cant().modules.directory()` in PsychoScript creates the directory if needed and returns its absolute path as a string. Directory, save, discard and promote require `files.write`; read and list do not. Save, read and list report absolute file paths. Keep directories and files private (`0700` and `0600`), owned by the user running Cant, without symlinks or hard links.

You can read the files without Cant. For automatic rediscovery, back up and restore the entire Cant data directory together. On first directory creation or save, Cant records only a scope nonce in v29 `meta`—no module rows, names, paths, revisions or source.

Drafts survive upgrades, restores and REPL reset or close. Losing a scope leaves its files on disk; a new scope doesn't inherit them. Promoted files in the checkout's `.agents/modules/<lang>/` and global files in `~/.agents/modules/<lang>/` are outside this backup.

List omits malformed files. Inspect the directory directly for missing drafts or after an editor conflict. Avoid concurrent edits: Cant can't prevent writes through already-open file descriptors. After an external edit, restore or conflict, read the draft again: its revision is a fingerprint, not a counter.

Promotion creates the checkout file before removing the draft. If promotion fails, check the checkout and re-read any remaining draft before retrying. Edits never automatically load or reload code.

### Guarded local upgrade (Linux)

Use [upgrade-cant.py](../scripts/upgrade-cant.py) instead of installing over a persistent schema v29 deployment. It executes the **candidate**; review the build and rehearse cold starts on synthetic state first. A host pins only the single current `cant-janet-runner` (`CANT_BUILD_JANET_SHA256`) and `cant-monty-runner` (`CANT_BUILD_MONTY_SHA256`). When a host-only release keeps the same `cant-janet-runner` binary, set `CANT_BUILD_JANET_PRODUCERS` at build time so existing checkpoints remain readable. When `cant-janet-runner` itself changes, older checkpoints are rejected cleanly without silent replay and agents recover autonomously by calling `repl` with `op="reset"` (private module files under `<Cant data dir>/modules/` survive reset and upgrade).

1. Independently approve a JSON manifest with exactly two objects, `installed` and `candidate`. Each maps literal binary basenames to lowercase SHA-256 hex digests. Include `cant`, `cant-janet-runner`, `cant-monty-runner` and, where present, `cant-psychoscript-runner`. Any legacy `cant-janet-runner-previous*` binaries listed in `installed` are backed up and removed cleanly during `--apply` (and are rejected in `candidate`). The candidate directory must contain **only** its listed executables. Retain the SHA-256 of the exact manifest bytes separately, not computed from the files at upgrade time.
2. Finish work, disable all auto-starts and competing installers, then shut down Cant cleanly. Keep them stopped throughout. The script takes nonblocking exclusive locks on the bin directory and existing `cant.db.lock`. These are advisory: they cannot exclude e.g. `cargo install`. Use separate absolute, owned paths under trusted parents (no links); the state directory and backup parent must be `0700`. Use Python 3.11+ and a local filesystem supporting `renameat2`.
3. Preflight, then repeat with explicit apply and a **new** backup path. Example:

```sh
(
set -- --bin-dir /workspace/demo/bin --candidate-bin /workspace/demo/release/bin \
  --data-dir /workspace/demo/state --manifest /workspace/demo/upgrade.json \
  --expect-manifest "${REVIEWED_SHA256:?}"
python3 -I -B scripts/upgrade-cant.py "$@" &&
  python3 -I -B scripts/upgrade-cant.py "$@" --apply --backup /workspace/demo/private/before
)
```

Both runs stage and verify the binaries, check SQLite integrity (`user_version` 29–31, `quick_check`, `foreign_key_check`) on a private immutable copy of the database, and run `cant --version` on the staged candidate in a clean environment. Nonempty WAL or journal files block the operation; **do not delete them**.

Apply backs up all state (including blobs, private module files, and driver sessions) in `data/` and old managed executables (including any stale `cant-janet-runner-previous*` files) in `bin/` before switching. Keep this backup private. Each replacement is atomic, host last, followed by atomic removal of any stale `cant-janet-runner-previous*` binaries; the **set** is not crash-atomic. On a switch error the script attempts rollback and retains private staging (`.cant-upgrade-…`) for inspection. Keep clients stopped, preserve any displaced binaries, and check the complete set. After an interrupted switch or incomplete rollback, recover the matching full backup. Never run an older reader on newer state. The script does not start services, change config or adopt sessions. Start manually with the intended environment and verify health before reopening access.

### Self-healing systemd supervision & live swap (Linux)

For daily local upgrades under systemd (`Type=notify`), install [rollback-cant.py](../scripts/rollback-cant.py) to `~/.local/state/cant/ops/rollback-cant.py` (`install -d -m 700 ~/.local/state/cant/ops && install -m 700 scripts/rollback-cant.py ~/.local/state/cant/ops/rollback-cant.py`) and install [cant.service](systemd/cant.service) and [cant-rollback.service](systemd/cant-rollback.service) into `~/.config/systemd/user/`, then run `systemctl --user daemon-reload && systemctl --user enable --now cant.service`.

- `cant daemon` sends `READY=1` via `NOTIFY_SOCKET` only after binding its Unix socket, opening SQLite, pinning runners, and starting recovery, and sends `WATCHDOG=1` only after verifying both the SQLite actor (`SELECT 1`) and the Unix accept loop (`Ping`) respond.
- `cant restart` and `(daemon/restart)` drain active turns, send `STOPPING=1`, clean up the socket, and exit with code `75` (`SuccessExitStatus=75` + `RestartForceExitStatus=75`) so systemd launches the replacement binary cleanly inside `cant.service`'s cgroup. `cant shutdown` exits `0` so systemd keeps the service stopped.
- [install-cant.py](../scripts/install-cant.py) smoke-checks the candidate binaries, backs up the current binaries into a private `prev/` directory, writes a one-shot `pending.json` swap marker, atomically replaces the binaries (`os.replace`, `cant` last) while Cant is running, and runs `cant restart`.
- Once the new daemon signals `READY=1`, `ExecStartPost` runs `rollback-cant.py --mark-healthy` to clear `pending.json`. If the new binary crashes before `READY=1`, `OnFailure=cant-rollback.service` runs [rollback-cant.py](../scripts/rollback-cant.py), which consumes `pending.json` first (preventing infinite rollback loops if both builds fail), restores the verified `prev/` binaries atomically, and starts `cant.service` again.

### Trying Monty without changing your normal daemon

Run an isolated temporary daemon with its own `CANT_CONFIG`, `CANT_SOCKET`, and `CANT_DATA_DIR`:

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

For an interactive session, insert `cant repl` before `cant shutdown`. If the demo stops early, shut down its daemon with `cant --socket /path/to/demo/cant.sock shutdown` before deleting the temporary directory.

### Transport & HTTP/WebSocket access (Protocol v2)

Cant speaks [Protocol v2](protocol-v2.md) — unified HTTP/1.1 (`GET /v2/health`, `POST /v2/rpc`) and RFC 6455 WebSocket (`GET /v2/ws`) — over its default `0600` Unix domain socket, and optionally over a loopback TCP listener:

- **Enable loopback TCP:** set `http.listen = "127.0.0.1:7420"` in `config.json`, pass `cant daemon --listen 127.0.0.1:7420`, or set `CANT_HTTP_LISTEN=127.0.0.1:7420`.
- **Loopback-only safety guard:** until scoped capability tokens ship (tracked in [docs/protocol-v2.md](protocol-v2.md)), non-loopback addresses (such as `0.0.0.0`) are rejected at startup. For remote/phone clients today, tunnel over SSH (`ssh -L 7420:127.0.0.1:7420 ...`) or Tailscale Serve.
- **Target an HTTP daemon from the CLI:** pass `--url http://127.0.0.1:7420` or set `CANT_URL` for stateless RPC commands (`ping`, `status`, `peers`, `channels`, `say`, `storage`, `workspaces`, `jobs`). Local-only commands (`mcp`, `hook`, `pool`, `repl`, `shutdown`, `restart`) require the local Unix socket.

### Isolation, troubleshooting & custom clients

- **Parallel daemons:** Use `--socket PATH` or `CANT_SOCKET` to target a daemon. A different socket alone does **not** isolate durable state — give each daemon its own absolute `CANT_CONFIG`, `CANT_SOCKET`, and `CANT_DATA_DIR`. Working files and user permissions are still shared.
- **Troubleshooting:** Check `command -v cant` in the launching environment; use an absolute path if another installation shadows it. The daemon locates its sibling `cant-janet-runner` or `cant-monty-runner` beside `cant` (`CANT_MONTY_RUNNER` overrides Monty). An invalid `language` is an error, never a silent fallback. Reinstall missing or mismatched runners together. A reachable socket alone doesn't prove evaluation works; if a restart is slow, check `cant status` and the expected socket before issuing another command. Don't switch interpreters to recover a failed request.
- **Custom clients:** Expect a single supported ID in `Ping`'s `languages` reply. It identifies the primary, which may differ from the guest in a room or managed session. For room REPLs on mixed hosts, use the [observed route](psychoscript.md#local-operator-protocol). Carry the selected guest explicitly on workspace keys, including for inspection, reset, and close. If the route changes, reconnect and obtain fresh help rather than guessing a language or replaying a request.

## Janet packaging & replay-free upgrades

Plain `cargo install --locked --path crates/cli` (or `--git`) pins the sibling `cant-janet-runner` at runtime (via sealed `memfd` on Linux, and digest-checked sibling resolution on macOS), which is sufficient for a fresh local install. It does **not** authorize previous checkpoint producers.

For reproducible release packaging with a compile-time SHA-256 digest pin and replay-free upgrades across host updates:

- **Build:** Run [the package builder](../scripts/package-janet.py) from an approved clean checkout with a prefetched crates.io registry in an offline sandbox, retain the printed digest separately, and run [package acceptance](../scripts/test-package-janet.py) before installing all three binaries (`cant`, `cant-janet-runner`, `cant-monty-runner`) together. Keep the license notices.
- **Upgrade without replay:** Keep the installed release's full package directory and its independently recorded digest. For a compatible update, mount that directory read-only at `/previous`. Pass `--upgrade-from /previous --expect-previous DIGEST` to the builder and `--expect-previous DIGEST` to candidate acceptance. This carries forward the exact Janet runner and authorizes earlier releases in that package's lineage (up to 64) as checkpoint producers. Acceptance saves a definition with the old host, restores and updates it with the new one, then restarts again. Keep the new package and receipt for the next update. A fresh build does **not** import old workspaces. If compatibility checks fail, keep the old installation and backup; never reset just to try an upgrade.
- **Switch & backup:** Finish work first. With Cant stopped, back up the entire private state directory including its key. Use a pre-existing, owned `0700` directory (absolute `CANT_DATA_DIR`), merge `"language": "janet"` into config, start the packaged daemon, and verify `cant ping` and `(doc files/read)`. To roll back, restore the previous selector on the **new** binaries, not an older reader of the upgraded database.
- **Checkpoints & recovery:** Checkpoints are bounded (128 rows, at most 32 MiB). History, result IDs, and captured output are not restored. Heed live-only warnings. If state is lost, check external effects before explicitly discarding the workspace with `--op reset`. Treat definitions and backups as private data.
