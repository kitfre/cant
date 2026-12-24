# Operations: Switching Languages & Janet Packaging

## Switching languages

A daemon runs one guest runtime at a time: `janet` (default), `monty`, or the optional [standalone `psychoscript` guest](psychoscript.md). Use lowercase IDs; `python` and `javascript` are program formats, not selectors. The managed client instructions below apply to Janet and Monty.

1. Save anything you need from live sessions and finish running jobs first. Merge `"language": "monty"` (or `"janet"`) into the top-level config file (`$CANT_CONFIG` or `~/.config/cant/config.json`).
2. From a terminal with the intended binary and environment, run `cant restart --drain 30`. This replaces the daemon on that socket, waiting up to 30 seconds for admitted turns (work still running can be interrupted). Editing config alone doesn't switch a running daemon.
3. Check `cant ping` for `"languages": ["monty"]`, then verify with `cant repl --language monty '2 + 3'` (expect `5`). `cant repl --language janet` now rejects the mismatch — `--language` asserts the guest, it never changes one. Offline `cant skills render --language …` selects documentation only.
4. Reopen interactive terminals, restart MCP bridges and their clients, and reload Pi (`/reload`, or restart Pi for environment changes). Refresh cached plugins after upgrades. Clients pin the language for their lifetime — wait for fresh tool help and don't resend old source on a timeout or mismatch. In a managed room, refresh [skills and processes](context-and-skills.md#skills-catalog--cross-harness-delivery) too.

**Roll back** by setting `"language": "janet"`, restarting and refreshing clients the same way, then checking `cant repl --language janet '(+ 2 3)'`. Use the **new binaries** in both directions.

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

### Isolation, troubleshooting & custom clients

- **Parallel daemons:** Use `--socket PATH` or `CANT_SOCKET` to target a daemon. A different socket alone does **not** isolate durable state — give each daemon its own absolute `CANT_CONFIG`, `CANT_SOCKET`, and `CANT_DATA_DIR`. Working files and user permissions are still shared.
- **Troubleshooting:** Check `command -v cant` in the launching environment; use an absolute path if another installation shadows it. The daemon locates its sibling `cant-janet-runner` or `cant-monty-runner` beside `cant` (`CANT_MONTY_RUNNER` overrides Monty). An invalid `language` is an error, never a silent fallback. Reinstall missing or mismatched runners together. A reachable socket alone doesn't prove evaluation works; if a restart is slow, check `cant status` and the expected socket before issuing another command. Don't switch interpreters to recover a failed request.
- **Custom clients:** Require exactly one supported ID in `Ping`'s `languages` reply. Carry it explicitly on workspace keys, including for inspection, reset, and close. If the route changes, reconnect and obtain fresh help rather than guessing a language or replaying a request.

## Janet packaging & replay-free upgrades

Plain `cargo install --locked --path crates/cli` (or `--git`) pins the sibling `cant-janet-runner` at runtime (via sealed `memfd` on Linux, and digest-checked sibling resolution on macOS), which is all you need for normal local installs.

For reproducible release packaging with a compile-time SHA-256 digest pin and replay-free upgrades across host updates:

- **Build:** Run [the package builder](../scripts/package-janet.py) from an approved clean checkout with a prefetched crates.io registry in an offline sandbox, retain the printed digest separately, and run [package acceptance](../scripts/test-package-janet.py) before installing all three binaries (`cant`, `cant-janet-runner`, `cant-monty-runner`) together. Keep the license notices.
- **Upgrade without replay:** Keep the installed release's full package directory and its independently recorded digest. For a compatible update, mount that directory read-only at `/previous`. Pass `--upgrade-from /previous --expect-previous DIGEST` to the builder and `--expect-previous DIGEST` to candidate acceptance. This carries forward the exact Janet runner and authorizes earlier releases in that package's lineage (up to 64) as checkpoint producers. Acceptance saves a definition with the old host, restores and updates it with the new one, then restarts again. Keep the new package and receipt for the next update. A fresh build does **not** import old workspaces. If compatibility checks fail, keep the old installation and backup; never reset just to try an upgrade.
- **Switch & backup:** Finish work first. With Cant stopped, back up the entire private state directory including its key. Use a pre-existing, owned `0700` directory (absolute `CANT_DATA_DIR`), merge `"language": "janet"` into config, start the packaged daemon, and verify `cant ping` and `(doc files/read)`. To roll back, restore the previous selector on the **new** binaries, not an older reader of the v23 database.
- **Checkpoints & recovery:** Checkpoints are bounded (128 rows, at most 32 MiB). History, result IDs, and captured output are not restored. Heed live-only warnings. If state is lost, check external effects before explicitly discarding the workspace with `--op reset`. Treat definitions and backups as private data.
