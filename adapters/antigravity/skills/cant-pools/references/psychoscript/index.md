# Cant workspace pools

Default to the mounted source checkout, even for several peers on one change. Check for existing human and peer edits first. Give peers disjoint sets of files and name one owner for integration, builds and tests.

Opt into a pool only for independent work, a disposable experiment or isolation from existing edits. Use `cant().workspaces` for exclusive checkouts of trusted repositories. A slot shares history and caches; it is **not a sandbox**. Room mounts and `cant().workspace.pin` pins are not leases.

## Configure the pool

Cant uses `$CANT_CONFIG` first, then `$XDG_CONFIG_HOME/cant/config.json`, then `~/.config/cant/config.json`, skipping unset or blank variables. Never use a repository file. Configure offline, validate, then restart the daemon to apply changes:

```sh
cant pool set --pool-dir /workspace/cache/pool --slots 5 --sccache auto
cant pool add /workspace/demo --base-ref main --slots 2 \
  --overlay .cargo/config.toml:copy --sibling library=/workspace/library \
  --run-cmd cargo run --release
cant pool config --json
cant restart
cant pool status --repo /workspace/demo --json
```

- Keep `poolDir` private, persistent and outside the source, data and config directories. `CANT_POOL_DIR` overrides it. `pool.slots` defaults to 5 (1–64 per repo, 256 total). `pool.sccache` accepts `auto` or `off`.
- Key `pool.repos` by canonical absolute source. Override `slots` and set `baseRef` to a local branch or bookmark (default search: `trunk`, `main`, `master`). `overlay` copies (`copy`, immutable), seeds (`seed`, rebuildable copy re-seeded on reset/recycle), or symlinks (`symlink`) ignored files; symlinks and adjacent `siblings` write through. Put `--run-cmd` last: remaining arguments form the repo’s `runCmd` array.
- `cant pool remove /workspace/demo` removes configuration only. Don't move an initialized root or remove a repo with recorded slots; this can block startup.

### External Git worktrees

For an existing Git worktree pool, set `externalGit` on the repo **instead of** `overlay` and `siblings`:

```json
{
  "allowedRoot": "/workspace/demo-pool",
  "acquireCmd": ["pool-ctl", "acquire", "--base", "{baseRev}", "--branch", "{branch}"],
  "releaseCmd": ["pool-ctl", "release", "--path", "{slotPath}"],
  "discardCmd": ["pool-ctl", "discard", "--path", "{slotPath}"],
  "timeoutSecs": 120
}
```

Use argv arrays, not shell strings. Hooks accept `{repo}`, `{slotId}`, `{baseRef}`, `{baseRev}` and `{branch}`; release and discard also accept `{slotPath}`.

`acquireCmd` must print just one absolute path or a single JSON line like `{"path":"/workspace/demo-pool/slot-1"}`. Return a clean linked worktree of the same repo at `{baseRev}`, detached or on a local non-base branch. It must be owned by the current user, unleased and strictly inside an existing symlink-free `allowedRoot` separate from the source, `poolDir` and `dataDir`.

`releaseCmd` normally returns a clean tree. Cant also tries it as best-effort compensation if it claims a path but rejects the acquisition, even for a dirty or unregistered tree. Optional `discardCmd` returns or removes abandoned worktrees; without it Cant resets the verified tree before calling `releaseCmd`.

For both return hooks, `{branch}` and `CANT_POOL_BRANCH` name the actual checked-out branch. Cant uses the suggested `cant/slot-<8-hex>` name for detached checkouts or compensation before branch verification completes.

`timeoutSecs` defaults to 120 (1–600). The lease and review steps below apply to both native and external pools.

## Choose one slot owner

**Bound session (preferred).** Pass the mounted source repo, not a slot path, to `cant().sessions.start` in an authorized room:

Check that session start and workspace acquisition are both enabled. Inspect `cant().workspaces.list({repo: "/workspace/demo"})` first. For an approved child:

```javascript
const channel = cant().room.list({}).channelId
const session = cant().sessions.start({driver: "pi", cwd: "/workspace/demo", channel,
  handle: "prototype", workspace: {task: "Try a new parser", baseRef: "main"}})
session.id
```

Stop the bound session to release the slot. An idle session still holds it. The local operator or authorized room steward uses the last bound session ID (`session.id`) for review actions, even after stop. Never start another session directly in the slot or detach writers.

**Standalone.** Keep the grant private; top-level variables can persist. A call such as `const grant = cant().workspaces.acquire({repo: "/workspace/demo", task: "Try a new parser"})` does not change cwd. Work in the granted path. Keep `grant.leaseId` private: **never log, paste or share it or the grant**. In a managed session `leaseId` is a session-local handle; finish cleanup before the session ends.

Only external operators can set `ttlMs` or renew with `cant().workspaces.renew({slotId, leaseId, ttlMs: 300000})` before expiry. Stop all writers before expiry or release. Call `cant().workspaces.release({slotId, leaseId})` with the granted `grant.slotId` and `grant.leaseId`. Keep the handle for review actions.

## Finish and review

- Never rebase a pooled slot off `baseRev`. In Git, make follow-up commits instead of `git commit --amend`. In jj, keep a private linear stack with a clean empty `@` on top.
- After release, inspect `cant().workspaces.list({})` (`repos[].slots[]`; use the reviewed slot’s `id` as `slotId` and `version` as `expectedVersion`) and review the changes and exact slot version. Clean slots without pending commits (or already merged onto `baseRef`) auto-reclaim to `idle`; edits stay `dirty`. For `ready_to_land`, use `cant().workspaces.land({slotId, sessionId: session.id, expectedVersion: version})` — or pass `targetRef: "feat/demo"` to create or fast-forward a local feature branch without touching `baseRef`. For standalone work replace `sessionId: session.id` with `leaseId: grant.leaseId`; never pass both.
- Discard only with explicit approval to abandon the reviewed work. Use `cant().workspaces.discard({slotId, sessionId: session.id, expectedVersion: version, confirm: true})` with the same owner rules. If the version changes, review again.
- For a PR instead of local land, push the branch from the slot when authorized, verify the remote tip, then release and review the slot before any approved discard.

## Recover a slot

Preserve needed work and check the slot state:

- `dirty (unsafe)` or `missing`: check history and the lease branch/bookmark. Run `cant().workspaces.refresh({slotId})` or `cant pool refresh "$slot"` to inspect without resetting, then review the new state and version. Confirmed discard can recover a verified checkout even with a missing ref. A missing or replaced native checkout directory needs manual recovery.
- `dirty (incomplete)` or `dirty (writer_unverified)`: `refresh` returns `RecoveryRequired`. Go straight to operator review for confirmed `reset`. Check the destination of an interrupted land and verify all writers have stopped, including external processes. Expiry alone is not proof.

An `acquireCmd` failure before Cant claims a path quarantines the slot until confirmed `reset`.

For a released, non-busy `dirty` or `ready_to_land` slot that cannot be discarded normally, an operator or authorized room steward can review the slot version and run `cant pool reset "$slot" --version "$version" --confirm` or `cant().workspaces.reset({slotId, expectedVersion: version, confirm: true})` **only** after all writers stop and loss of the slot’s work is approved. Confirmed reset removes stray untracked/ignored files outside root `target/` while preserving `target/` caches, needs no lease, and does not undo a land. If verification fails, inspect the reported offending path and preserve the tree for manual recovery; never retry blindly.

For external pools, if a return has started (`returning`) or the worktree is missing, confirmed `reset` reconciles only Cant’s journal and the slot’s shared Git pin. It neither modifies the path nor replays hooks: the pool may already have reassigned the worktree in place.
