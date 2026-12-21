---
name: cant-pools
description: Configure and operate Cant workspace pools (`~/.config/cant/config.json`, native Git/jj slots, external Git worktree pool hooks), run workspace lifecycle operations, recover dirty/missing slots, and follow pooled-slot hygiene.
---
<!--cant:skill-v1-->

# Cant workspace pools

Use <!--cant:slot namespace steel-->`workspaces/*`<!--cant:or monty-->`workspaces.*`<!--cant:or janet-->`workspaces/*`<!--cant:end--> for exclusive checkouts of trusted repositories. A slot shares history and caches; it is **not a sandbox**. Room mounts and <!--cant:slot pins steel-->Steel `workspace/*`<!--cant:or monty-->`workspace.pin`<!--cant:or janet-->`workspace/pin`<!--cant:end--> pins are not leases.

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
- Key `pool.repos` by canonical absolute source. Override `slots` and set `baseRef` to a local branch or bookmark (default search: `trunk`, `main`, `master`). `overlay` copies or symlinks ignored files; symlinks and adjacent `siblings` write through. Put `--run-cmd` last: remaining arguments form the repo’s `runCmd` array.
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

## Choose one owner

**Bound session (preferred).** Pass the mounted source repo, not a slot path, to <!--cant:slot start steel-->`sessions/start`<!--cant:or monty-->`sessions.start`<!--cant:or janet-->`sessions/start`<!--cant:end--> in an authorized room:

<!--cant:slot bound steel-->```scheme
(workspaces/list #:repo "/workspace/demo")
(sessions/start driver "/workspace/demo" #:channel room-id #:handle "review"
  #:workspace (obj (task "review") (baseRef "main")))
```<!--cant:or monty-->```python
workspaces.list(repo="/workspace/demo")
session = sessions.start(driver, "/workspace/demo", channel=channel_id, handle="review",
                         workspace={"task": "review", "baseRef": "main"})
```<!--cant:or janet-->```janet
(doc workspaces/list)
(doc sessions/start)
```

For an approved child session, use `"pi"`, the canonical absolute source path, `:channel` with the room ID and `:workspace` with the task. Check that both `sessions/start` and `workspaces/acquire` are enabled.<!--cant:end-->

Stop the session to release its cwd; finishing a turn does not release it. The local operator or authorized room steward uses the last bound <!--cant:slot sid steel-->`sessionId`<!--cant:or monty-->session ID (`session.id`)<!--cant:or janet-->session ID (`:id`)<!--cant:end--> for review actions, even after stop. Never start another session directly in the slot or detach writers.

**Standalone.** <!--cant:slot acquire steel-->`(define grant (workspaces/acquire "/workspace/demo" #:task "review"))`<!--cant:or monty-->`grant = workspaces.acquire("/workspace/demo", task="review")`<!--cant:or janet-->Check `(doc workspaces/acquire)` before requesting a lease. Do not print the grant or save it in a persistent binding. Acquiring a lease<!--cant:end--> does not change cwd. Work in the granted path. Keep <!--cant:slot secret steel-->`leaseId`<!--cant:or monty-->`grant.lease_id`<!--cant:or janet-->`:lease-id`<!--cant:end--> private: **never log, paste or share it or the grant**. In a managed session <!--cant:slot handle steel-->`leaseId`<!--cant:or monty-->the lease ID<!--cant:or janet-->`:lease-id`<!--cant:end--> is a session-local handle; finish cleanup before the session ends.

Only external operators can set <!--cant:slot ttl steel-->`#:ttl-ms`<!--cant:or monty-->`ttl_ms`<!--cant:or janet-->`:ttl-ms`<!--cant:end--> or renew with <!--cant:slot renew steel-->`(workspaces/renew slot #:lease-id lease #:ttl-ms 300000)`<!--cant:or monty-->`workspaces.renew(slot, lease_id=lease, ttl_ms=300000)`<!--cant:or janet-->`(workspaces/renew slot :lease-id lease :ttl-ms 300000)`<!--cant:end--> before expiry. Stop all writers before expiry or release. Call <!--cant:slot release steel-->`(workspaces/release slot #:lease-id lease)`<!--cant:or monty-->`workspaces.release(slot, lease_id=lease)`<!--cant:or janet-->`(workspaces/release slot :lease-id lease)`<!--cant:end--> with the granted <!--cant:slot grant steel-->`slotId` and `leaseId`<!--cant:or monty-->`grant.slot_id` and `grant.lease_id`<!--cant:or janet-->`:slot-id` and `:lease-id`<!--cant:end-->. Keep the handle for review actions.

## Finish and review

- Never rebase a pooled slot off `baseRev`. In Git, make follow-up commits instead of `git commit --amend`. In jj, keep a private linear stack with a clean empty `@` on top.
- After release, inspect <!--cant:slot list steel-->`(workspaces/list)`<!--cant:or monty-->`workspaces.list()`<!--cant:or janet-->`(workspaces/list)`<!--cant:end--> and review the changes and exact slot version. Clean slots without pending commits return to `idle`; edits stay `dirty`. For `ready_to_land`, use <!--cant:slot land steel-->`(workspaces/land slot #:session-id sid #:expected-version version)`<!--cant:or monty-->`workspaces.land(slot, session_id=sid, expected_version=version)`<!--cant:or janet-->`(workspaces/land slot :session-id sid :expected-version version)`<!--cant:end-->. For standalone work replace <!--cant:slot session steel-->`#:session-id sid`<!--cant:or monty-->`session_id=sid`<!--cant:or janet-->`:session-id sid`<!--cant:end--> with <!--cant:slot lease steel-->`#:lease-id lease`<!--cant:or monty-->`lease_id=lease`<!--cant:or janet-->`:lease-id lease`<!--cant:end-->; never pass both.
- To abandon reviewed work, use <!--cant:slot discard steel-->`(workspaces/discard slot #:session-id sid #:expected-version version #:confirm #t)`<!--cant:or monty-->`workspaces.discard(slot, session_id=sid, expected_version=version, confirm=True)`<!--cant:or janet-->`(workspaces/discard slot :session-id sid :expected-version version :confirm true)`<!--cant:end--> with the same owner rules. If the version changes, review again.
- For a PR instead of local land, push the branch from the slot when authorized, verify the remote tip, then release, review and discard.

## Recover a slot

Preserve needed work and check the slot state:

- `dirty (unsafe)` or `missing`: check history and the lease branch/bookmark. Run <!--cant:slot refresh steel-->`(workspaces/refresh slot)`<!--cant:or monty-->`workspaces.refresh(slot)`<!--cant:or janet-->`(workspaces/refresh slot)`<!--cant:end--> or `cant pool refresh "$slot"` to inspect without resetting, then review the new state and version. Confirmed discard can recover a verified checkout even with a missing ref. A missing or replaced native checkout directory needs manual recovery.
- `dirty (incomplete)` or `dirty (writer_unverified)`: `refresh` returns `RecoveryRequired`. Go straight to operator review for confirmed `reset`. Check the destination of an interrupted land and verify all writers have stopped, including external processes. Expiry alone is not proof.

An `acquireCmd` failure before Cant claims a path quarantines the slot until confirmed `reset`.

For a released, non-busy `dirty` slot that cannot be discarded normally, an operator can review `cant pool status --json` and run `cant pool reset "$slot" --version "$version" --confirm` **only** after all writers stop and loss of the slot’s work is approved. Reset needs no lease and does not undo a land. If verification fails, preserve the tree for manual recovery; never retry blindly.

For external pools, if a return has started (`returning`) or the worktree is missing, confirmed `reset` reconciles only Cant’s journal and the slot’s shared Git pin. It neither modifies the path nor replays hooks: the pool may already have reassigned the worktree in place.
