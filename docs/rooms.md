# Rooms, Collaboration, and Supervision

Sessions connected to the same Cant daemon share more than a REPL. They can discover peers, talk in channels, share typed state with optimistic concurrency, preserve durable context across long tasks, and work in parallel Git or `jj` worktrees.

## Peers and channels

- **Peer discovery (`peers/*`):** Agents announce their role, topic, and tags (`peers/announce`) and discover other active sessions on the daemon (`peers/list`, `peers/me`).
- **Channels and rooms (`channels/*`):** Open public or private channels (`channels/open`), join or leave (`channels/join`, `channels/leave`), send and read messages (`channels/send`, `channels/read`), and archive or close finished rooms.
- **Hubs and subchannels:** Channels can be organized into named groups with a designated hub channel (`:group`, `:hub`). Top-level public rooms and hubs can coordinate across rooms, while non-hub subchannels stay scoped to their group.

## Shared Room Env (`room/*`)

Every room has a shared key-value environment backed by SQLite with compare-and-swap revisions (`:based-on`):

- Store structured JSON data (`room/put`, `room/get`, `room/list`, `room/delete`, `room/history`) that stays readable across language switches.
- Publish reusable room helper functions (`room/publish-fn`), scoped to the guest language that published them.
- Watch keys or specific fields (`room/watch`, `room/unwatch`, `room/watches`) so agents wake when a peer updates shared state instead of polling.

See [Client protocol](client-protocol.md) for room documents and mounted helpers.

## Durable context frames (`ctx/*`)

Long-running agents can manage their own working context without dumping raw logs back into prompts:

- Browse and fetch append-only frames (`ctx/log`, `ctx/frame`, `ctx/slice`).
- Pin critical constraints or root-cause errors (`ctx/pin`, `ctx/unpin`) and fold verbose spans (`ctx/fold`).
- Write concise checkpoints (`ctx/checkpoint`, `ctx/checkpoints`, `ctx/inspect`) and branch new sessions from a checkpoint (`ctx/branch`).

See [Context, sub-LM calls, and skills](context-and-skills.md) for full details on `ctx/*`, `llm/ask`, `llm/map`, and cross-harness skill delivery.

## Parallel workspace pools (`workspaces/*`)

When multiple agents edit the same repository concurrently, workspace pools lease isolated Git worktrees or `jj` workspaces on demand:

- Acquire, inspect diffs, edit labels, land, discard, reset, or remove slots (`workspaces/acquire`, `workspaces/diff`, `workspaces/land`, `workspaces/discard`, `workspaces/reset`, `workspaces/remove-slot`).
- Manage enrolled repositories and mutable/immutable overlay files live without restarting the daemon (`workspaces/upsert-repo`, `workspaces/remove-repo`).

See [Workspace pools](workspace-pool.md) for pool configuration and lifecycle details.

## Continuous local supervision on Linux (`systemd`)

For always-on local daemons on Linux, Cant ships `systemd` `Type=notify` user units ([`cant.service`](systemd/cant.service) and [`cant-rollback.service`](systemd/cant-rollback.service)), a live SQLite and socket watchdog, `cant restart` / `(daemon/restart)`, and atomic binary swaps with automatic rollback via `scripts/install-cant.py`.

See [Operations](operations.md#self-healing-systemd-supervision--live-swap-linux) for setup and recovery steps.
