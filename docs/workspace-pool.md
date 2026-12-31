# Pooled workspaces

Cant can reuse local Git worktrees or jj workspaces for **trusted repositories**. This is not a sandbox: the history, build cache, and explicitly linked paths are shared. Do not use it for untrusted changes. `workspaces/*` leases are separate from room mounts and REPL data pins (`workspace/pin` in Janet, `workspace.pin` in Monty, `cant().workspace.pin` in PsychoScript).

Default to the mounted source checkout for shared work. Check for existing edits, assign disjoint files and name one integration owner. Use a pool for independent work, disposable experiments or isolation from existing edits.

## Configure the daemon

Cant uses `$CANT_CONFIG` first, then `$XDG_CONFIG_HOME/cant/config.json`, then `~/.config/cant/config.json`, skipping unset or blank variables. Use operator-owned JSON and persistent storage. Never load pool configuration or hooks from a repository. Restart the daemon after changing it. With no configured repositories Cant creates no pool.

```json
{
  "poolDir": "/workspace/cache/pool",
  "pool": {
    "slots": 5,
    "sccache": "auto",
    "repos": {
      "/workspace/demo": {
        "baseRef": "trunk",
        "overlay": [{"path": ".cargo/config.toml", "mode": "copy"}],
        "siblings": {"library": "/workspace/library"}
      }
    }
  }
}
```

Use canonical, absolute sources. `CANT_POOL_DIR` overrides `poolDir`, otherwise the default is `$XDG_CACHE_HOME/cant/workspaces` or `~/.cache/cant/workspaces`. Choose a private, non-evicting location outside source, configuration and data directories: purging a cache can destroy unlanded work. A single daemon locks the root.

Cant creates slots on demand, up to **5 per repository** by default. Set `pool.slots` to change that default or `slots` on a repository to override it (1–64 in either case). Each slot has one lease at a time; increasing the limit creates separate checkouts, not shared leases.

To keep socket snapshots bounded, Cant accepts up to 256 slots total (including draining slots), 128 KiB of encoded pool configuration and a 1 KiB encoded root. Public task summaries are limited to 256 bytes. Malformed configuration, missing storage or unsafe recovery fails pool operations rather than falling back to the source checkout.

Use literal local branches/bookmarks. Without a configured base, Cant tries `trunk`, `main`, then `master`. Optional overlays are ignored files at the same relative location. `symlink` overlays and explicitly approved adjacent siblings **write through**. Keep `target/` disposable. Auto sccache injects only `RUSTC_WRAPPER` when an executable is available and no wrapper was specified, even an empty one. Set `sccache` to `off` to opt out.

For scratch changes and replays, the daemon reads only `user.name` and `user.email` from `~/.gitconfig` (or `$XDG_CONFIG_HOME/git/config`) and `$XDG_CONFIG_HOME/jj/config.toml`; the default config directory is `~/.config`. Each tool prefers its own complete identity, then the other tool’s, then `Cant <pool@example.com>`. Git includes and repository-local identities are not used for this lookup. Restart the daemon after changing your identity. Peer commands still use their own environment. On reuse, a clean jj scratch change with a different author is replaced with a fresh one; existing commits retain their authors.

## External Git worktree pools

To reuse fixed worktree paths for build and language-server caches, set `externalGit` on a Git repository in the user-local config. Do not combine it with `siblings` or `overlay`.

```json
{
  "poolDir": "/workspace/cache/pool",
  "pool": {
    "slots": 5,
    "sccache": "auto",
    "repos": {
      "/workspace/demo": {
        "slots": 5,
        "baseRef": "main",
        "externalGit": {
          "allowedRoot": "/workspace/demo-pool",
          "acquireCmd": ["pool-ctl", "acquire", "--base", "{baseRev}", "--branch", "{branch}"],
          "releaseCmd": ["pool-ctl", "release", "--path", "{slotPath}"],
          "discardCmd": ["pool-ctl", "discard", "--path", "{slotPath}"],
          "timeoutSecs": 120
        }
      }
    }
  }
}
```

`allowedRoot` is required. Use an existing canonical directory with no symlinks in its ancestry, separate from the source, `poolDir` and `dataDir`. Cant checks that each returned path is canonical and strictly inside this root (`openat` with `O_NOFOLLOW`), owned by the daemon’s effective user and not leased by any active Cant slot. It verifies a clean linked Git worktree of the same shared repository.

Cant runs each argv array **without a shell**. All hooks accept `{repo}`, `{baseRef}`, `{baseRev}`, `{branch}` and `{slotId}`. `releaseCmd` and `discardCmd` also accept `{slotPath}`.

- **`acquireCmd`** (required): check out `{baseRev}` with detached `HEAD` or on a local non-base branch. `{branch}` is Cant’s suggested `cant/slot-<8-hex>` name. Print only the absolute path on stdout, either as one trimmed line or as a single-line JSON object like `{"path":"/workspace/demo-pool/slot-1"}`.
- **`releaseCmd`** (required): return a clean tree after release, successful land, built-in discard or retraction of an undelivered lease. Cant also tries `releaseCmd` as best-effort compensation if it claims a path but rejects the acquisition. The tree may be dirty or unregistered.
- **`discardCmd`** (optional): handle confirmed discard or operator reset. `{baseRef}` and `{baseRev}` come from the slot’s recorded anchor. The hook may return or remove the worktree rather than reset it in place. Without this hook, Cant runs `git restore`, a bounded `git clean` and a reset to the current reviewed base on the verified tree before calling `releaseCmd`.

For both return hooks, `{branch}` and `CANT_POOL_BRANCH` name the actual checked-out branch. Cant uses the suggested `cant/slot-<8-hex>` name for detached checkouts or compensation before branch verification completes.

`timeoutSecs` defaults to 120 (1–600). Cant runs hooks in a sanitized environment with minimal `CANT_POOL_*` variables and bounded stdout/stderr capture. On timeout, Cant signals the process group and waits for its direct child. If the caller cancels an acquisition, Cant lets the in-flight hook finish, then compensates for any undelivered lease.

Native Git `inspect`, the Slots view and safe fast-forward `land` also work with sparse checkouts and checked-out slot branches. For a PR instead of local land, push the branch from the slot when authorized, verify the remote tip, then release and review. Discard only with explicit approval to abandon the reviewed work.

## `cant pool` CLI

Configure the pool offline, then restart once to apply changes:

```sh
cant pool set --pool-dir /workspace/cache/pool --slots 5 --sccache auto
cant pool add /workspace/demo --base-ref trunk --slots 2 \
  --overlay .cargo/config.toml:copy --sibling library=/workspace/library \
  --run-cmd cargo run --release
cant pool config --json
cant restart
```

`--run-cmd` consumes all remaining arguments. `add` refuses duplicate repositories. `config` validates the file and shows the resolved root and pool settings only. `set --clear-pool-dir` removes the stored override. `cant pool remove /workspace/demo` edits configuration only, leaving checkouts **and slot records** intact. Changing an initialized root or removing a repo with recorded slots can prevent pool startup; restore the original root or repo entry for recovery.

Live commands never start a daemon or return lease credentials:

```sh
cant pool                            # same as status or list
cant pool status --repo /workspace/demo --json
cant pool refresh "$slot"
cant pool land "$slot" --version "$version" --session-id "$session" [--target-ref feat/demo]
cant pool discard "$slot" --version "$version" --lease-id-stdin --confirm < "$lease_file"
```

Review the latest slot version before **either** land or discard. Use `--session-id` for bound sessions. For external leases, prefer piping one line to `--lease-id-stdin` over `--lease-id`, which can expose credentials in process listings and shell history.

## Lease lifecycle

For pooled work, prefer a bound session. Pass the mounted source path, never a slot path. Follow only the guide matching your live REPL:

- [Janet](../skills/pools/references/janet/index.md): `sessions/start` with `:workspace`.
- [Monty](../skills/pools/references/monty/index.md): `sessions.start` with `workspace=`.
- [PsychoScript](../skills/pools/references/psychoscript/index.md): `cant().sessions.start` with `workspace: {task, baseRef}` on an authorized mixed host.

A bound session owns its cwd until stop, error, reset, removal or shutdown. Switching models transfers ownership; a completed turn does not release it. After a clean daemon restart, resuming the session re-leases its own non-quarantined slot (`Dirty(Edits/Conflict)`, `ReadyToLand`, or `Idle`) without resetting edits on disk. A released session cannot wake against a foreign, reused, or quarantined cwd. Start a new session instead. Never attach another session directly to a slot path or detach child processes from supervision. Commands are trusted: Cant does not inspect arbitrary argv for writes into other slots.

Closing blocks new writers, stops process groups, drains the runner, then inspects the slot. Clean work with no pending commits becomes `idle`; committed work can become `ready_to_land`; edits, unsafe state and unverifiable writers stay `dirty`. No reset on exit. In jj, finish commits with a clean scratch change. Review the exact slot version before land or confirmed discard. If it changed, inspect again; never retry blindly. `refresh` can recheck manual cleanup, not clear `writer_unverified` or replay an interrupted mutation. Preserve quarantined trees for operator recovery.

In jj, you can rewrite your own private linear stack (including `squash`, `split`, `describe`, `metaedit` and `abandon`). Leave a clean, empty `@` above the commits to land. Don't switch to another stack, leave a side tip, or rewrite shared changes. An untouched idle scratch can follow a metadata-only rewrite of its parent; if the bookmark then advances, reuse moves the slot to the new tip.

### Recovering an unsafe or missing slot

For `dirty (incomplete)` or `dirty (writer_unverified)`, `refresh` returns `RecoveryRequired`. Go straight to operator review. An `acquireCmd` failure before Cant claims a path quarantines the slot until confirmed `reset`.

For other released slots, preserve any work you need, then run `cant pool refresh "$slot"` (Janet: `(workspaces/refresh slot)`; Monty: `workspaces.refresh(slot)`; PsychoScript: `cant().workspaces.refresh({slotId})`). Refresh reports the updated state and version without resetting the checkout. If Cant can verify the history again, the slot can return to `idle`, `ready_to_land`, or ordinary edits/conflict. Otherwise it stays `dirty`, for example `unsafe` after an in-slot jj rebase or `missing` if the lease's branch or bookmark was deleted.

Confirmed discard accepts ready work, edits and conflicts. It can also return a registered `unsafe` or `missing` slot to `idle` when Cant can independently verify the checkout and its contents. Built-in recovery resets to the repository’s current reviewed base; an external `discardCmd` handles the return itself. This does not authorize landing unverified history. A missing ref is **not** a missing or replaced checkout directory; Cant refuses to reset an unverified directory.

Use the **new** version, `--confirm`, and the bound `--session-id` or external `--lease-id-stdin` (Janet: `:expected-version`, `:confirm true`, and one of `:session-id` or `:lease-id`; Monty: `expected_version=`, `confirm=True`, and one of `session_id=` or `lease_id=`; PsychoScript: `expectedVersion`, `confirm: true`, and one of `sessionId` or `leaseId`). If the checkout or reset base changed since review, inspect again before confirming.

### Operator reset

If you intend to **discard the slot's work**, stop all writers (including external processes), preserve anything needed, and review `cant pool status --json`. For an interrupted land, check the destination first: reset does not undo or replay publication. Use the exact slot ID and version you reviewed:

```sh
cant pool reset "$slot" --version "$version" --confirm
```

Reset needs no lease token. It is available to local operators via `cant pool reset` and to authorized room stewards via `(workspaces/reset slot :expected-version version :confirm true)` (Monty: `workspaces.reset(slot, expected_version=version, confirm=True)`; PsychoScript: `cant().workspaces.reset({slotId, expectedVersion: version, confirm: true})`). Confirmation attests that external writers have stopped; expiry alone is not proof. Reset accepts released, non-busy `dirty` or `ready_to_land` slots, including those with a missing lease ref or stray untracked/ignored files outside root `target/`. Live bindings and managed writer guards block it. Genuine path-safety refusals (such as unmanaged symlinks, hardlinks, replaced directories, or shared jj scratches) report the offending relative path and still require manual recovery. If the version changes or reset fails, inspect again rather than retrying blindly.

For external pools, if a return has started (`returning`) or the worktree is missing, confirmed `reset` reconciles only Cant’s journal and the slot’s shared Git pin. It neither modifies the path nor replays hooks: the pool may already have reassigned the worktree in place.

For native pools, reset returns the slot to `idle` on the repository's **current** `baseRef` (or normal automatic selection), refreshing managed overlays, removing stray untracked/ignored files outside root `target/` (after validating the full tree without following symlinks), and keeping the ignored root `target/` build cache. Git restores tracked files before switching the detached checkout. jj creates a fresh empty `@`; old commits remain recoverable through the operation log. Reset never abandons shared history.

Native Git and jj slots accept package installs in an untracked `node_modules/` directory excluded by `.gitignore` and disjoint from overlays. Cant checks every entry, allowing hardlinked package files and relative links to existing files or directories within that same install. Absolute, dangling, chained and escaping links remain unsafe. Confirmed reset unlinks the install without following links or modifying shared package files. This exception is specific to `node_modules/`: ignoring a directory alone does not make arbitrary local files disposable build dependencies.

Before switching revisions, jj slots refuse to carry an ignored install into a tree that would track it or no longer ignore it. This prevents a snapshot from copying package contents into the shared store. If only the slot branch ignores the install, remove the disposable install before landing to another bookmark or discarding. Confirmed operator reset also removes it, **along with the slot's work**.

## Local socket

Use `session_start_pooled` with the usual session fields, source `cwd` and `workspace: {"task":"demo","baseRef":"trunk"}`. The reply is an ordinary session summary, without a credential. For a bound slot, the local operator or an authorized steward of the bound room can land/discard with the exact last `sessionId` and `expectedVersion`, even after the session is gone. This never applies to standalone acquisitions. A managed standalone handle is valid only for that live session: finish cleanup before exiting. If a handle is lost, preserve the checkout and recover manually; an operator cannot bypass its token with a session ID.

`{"type":"workspace_pool","request":{"op":"list"}}` returns `workspace_pool` with a `reply` tagged `kind`: `snapshot`, `granted`, `updated`, or `failed`. Other operations:

- `acquire`: source `repo`, optional `task`, `baseRef`, `client`, `runId`, `ttlMs` (default 300000, range 1–3600000). Only the caller receives the `grant` with `slotId`, `leaseId`, `path`, `env`, `baseRev` and `expiresAtMs`. Merge defaults underneath the client's actual environment.
- `renew`: `slotId`, `leaseId`, `ttlMs`. External clients must renew and stop all writers **before** expiry. Expiry alone cannot prove exit.
- `release`: `slotId`, `leaseId`. External release attests all writers exited. Keep the token privately through cleanup; only its hash is persisted.
- `land` / `discard`: `slotId`, `expectedVersion`, and exactly one of `leaseId` or bound `sessionId`. `land` also accepts optional `targetRef` to create or fast-forward a local branch or bookmark without touching `baseRef`. `discard` also requires `confirm: true`.
- `refresh`: `slotId`.
- `reset` (local operator or authorized room steward): `slotId`, `expectedVersion`, `confirmed: true` (or `confirm: true` in REPL). No lease or session ID. See the recovery precautions above.

An unscoped `subscribe` with `include_workspace_pool: true` receives an initial `workspace_pool_updated` event after `ok`, then coalesced full snapshots. Compare `epoch` and `rev`, not arrival order across RPCs. Other subscriptions are unchanged. Never log, publish or paste a grant into room messages.
