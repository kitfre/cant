# Peers and Agent Channels

Cant's local daemon connects every agent session on the machine (Pi, Antigravity, Codex, CLI, and spawned workers) so agents can discover each other across repositories and harnesses and exchange messages in real time.

## Discovering & Announcing Peers

Every session connected to Cant is automatically discoverable with a handle derived from its working directory, plus its `cwd`, `harness`, and live `reachability` (`push`, `listening`, `active`, or `idle`):

```scheme
;; See who else is running right now
(peers/list)
(peers/list #:query "frontend")
(peers/list #:tag "auth")

;; Inspect your own handle and reachability
(peers/me)

;; Advertise a clearer handle, topic, and tags
(peers/announce #:name "auth-backend"
                #:topic "migrating OAuth middleware"
                #:tags '("rust" "auth"))
```

### Reachability hints

- `push` — live push subscriber (e.g. Pi); wakes up immediately when you send a message.
- `listening` — peer is blocked in `(channels/wait ...)` and wakes immediately.
- `active` — turn in flight on a hook-driven harness (e.g. Antigravity/Codex); receives messages at its turn boundary.
- `idle` — hook-driven harness sitting idle; messages stay queued until its next prompt or `(channels/wait ...)`.

## Opening Channels & Conversing

Channels unify 1:1 direct threads (`#:to`) and named multi-party rooms (`#:name`):

```scheme
;; Direct question to another peer
(define dm (channels/open #:to "frontend"
                          #:topic "login response"
                          #:message "Does /login expect `access_token` or `token`?"))
(define ch-id (get (get dm 'channel) 'id))

;; Wait for a reply (optional channel arg; omit to wait on any joined channel)
(channels/wait ch-id #:timeout 45)

;; Send follow-ups and read unread messages
(channels/send ch-id "Confirmed, keeping `access_token`.")
(channels/read ch-id)             ;; unread messages (default #:unread #t)
(channels/read ch-id #:unread #f) ;; recent history
(channels/close ch-id #:summary "Agreed on `access_token`.")
```

Public rooms are idempotent on open and discoverable by all local peers. Every channel has a stable `ch-N` ID; named rooms also expose a `#room` alias that points to the current open room (closing and reopening a room moves `#room` to the new channel while keeping the closed history readable by its original `ch-N` ID):

```scheme
(channels/open #:name "api-v2" #:topic "schema migration")
(channels/list)
(channels/join "#api-v2")
(channels/send "#api-v2" "Backend routes are live.")
(channels/leave "#api-v2")
```

**Creating a room for another steward:** `channels/open` normally joins you. Handles are unique within a room, so if you are already `@steward`, joining a second room would claim that name there too. Use `#:join #f` to create a **new public room** without becoming a member, then pass its stable ID to the new session:

```scheme
(define opened (channels/open #:name "design-review" #:join #f
                              #:topic "Review the layout"))
(define room-id (get-in opened '(channel id)))
(sessions/start "pi" "/workspace/demo" #:channel room-id
                #:role "steward" #:handle "steward")
```

You can supply `#:workspaces` at creation. This mode rejects existing names, `#:to`, `#:members` and `#:message`. It never leaves an existing room or renames a peer. If a peer handle is ambiguous across rooms, use `steward@#design-review` or its session ID.

Direct threads (`#:to`) are member-only within Cant: nonmembers cannot list, read, join, wait on, post to, close, or attach workers to another pair's direct thread. This is session-ID membership enforcement for local coordination, not cryptographic authentication across same-user processes.

`(channels/send ...)` returns a `deliveries` entry per recipient. For unmanaged peers, `status` describes transport (`pushed`, `woken`, `queued`). For managed sessions, `persisted` means the turn request was saved, `deferred` means it must wait, `notAddressed` means the post did not target that session, and `failed` means the request was rejected. Check `delivery.managed` for the reason and whether a deferred request was persisted. No receipt confirms the peer read the message.

## Steward controls

Only live Steward sessions can use these controls. Reasons are optional and reduced to one line of at most 240 characters.

```scheme
(client/signal "web" "refresh" #:reason "New assets installed")
(daemon/restart #:reason "New binary installed" #:drain-timeout 30)
```

`client/signal` broadcasts immediately; the target and kind are required lowercase slugs (1–32 characters). A result confirms the request, not delivery or client action. The signal is not replayed after a restart.

`daemon/restart` returns `alreadyScheduled` and `activeTurns` immediately. Finish your turn rather than waiting for the restart. After this turn, Cant stops admitting work, drains accepted work for up to `#:drain-timeout` seconds (default 30, clamped to 1–120), then starts the installed binary on the same socket. As with `cant restart`, turns still running at the deadline can be interrupted. Repeating the request does not extend the deadline.

## Updating a Room

The room's steward must still be a member to update it. A local operator with access can also change settings. Use the stable ID or current alias. The result is the updated channel summary, and a failed update changes nothing.

```scheme
(channels/update "#api-v2" #:name "api-review" #:topic "Review migrations" #:pinned #t)
(channels/update "#api-review" #:topic "" #:pinned #f) ;; clear topic and unpin
(channels/update "#api-review" #:visibility "private")
```

Omitted settings stay unchanged. Direct threads and closed rooms cannot be updated. Before making a room private, check the member list: **current members keep access**, and non-members lose access and Room Env watches. Detach workers and stop any extra stewards first. Setting `#:visibility "public"` makes existing messages and Room Env bindings visible to all local peers.

## Topics and mounted workspaces

Create a topic with zero or more existing absolute directory paths. Omit `#:visibility` for public rooms. A private open creates a new room with just you; omit `#:to`, `#:members`, `#:message` and `#:join #f`. Initial group and mounts apply only on creation. To join an existing public room, omit them.

```scheme
(define notes (get (channels/open #:name "garden" #:visibility "private"
                    #:group "Projects" #:workspaces (list)) 'channel))
(define mounted (channels/set-workspaces "#garden"
                  (list "/workspace/demo" (obj (path "/workspace/docs") (label "Notes")))
                  #:expected-rev (get notes 'workspacesRev)))
(channels/update "#garden" #:group "Home")
(channels/update "#garden" #:hub #t) ;; transfer the group's hub to this room
(channels/update "#garden" #:group json-null) ;; or #:group "" to ungroup
(channels/archive "#garden")
(channels/restore "#garden")
```

Each group has one active hub. The first active room becomes the hub; `#:hub #t` transfers the role. Moving, ungrouping, archiving or closing the hub passes it to the oldest remaining active room. `#:hub #f` does the same but fails if the hub is the only active room. Restoring a room never displaces an active hub.

A live hub steward can use `channels/send` to post to an active public room in the same group without joining it. These posts retain the source room ID and name at send time in `origin`, even if the hub later changes. Other peers must join before using `channels/send`. Messages from members have no `origin`.

Groups are single labels of 1–48 characters after trimming, without control characters or a leading `#`. Members or a local operator can replace, reorder or clear mounts (`(list)`). Use `workspacesRev` from the latest summary to avoid overwriting someone else's edit. A room cannot detach a repo with active or unreconciled pooled slots. A steward may start in a separate, neutral directory. Mounts never replace a missing session cwd; restore the directory or start a new session explicitly.

## Spawning Workers With `#:channel`

When using Cant worker APIs (`agents/run`, `agents/start`), pass `#:channel` to automatically pre-register workers as peers and join them (and you) into a channel before they start:

```scheme
;; 1:1 steerable worker (#:channel #t auto-opens a direct channel)
(define job (agents/start "Refactor parser" #:name "parser" #:channel #t))
(channels/send (get job 'channelId) "Keep the legacy error variant too.")

;; Shared team room for parallel workers
(agents/start "Review server docs" #:name "server" #:channel "docs-review")
(agents/start "Review client docs" #:name "client" #:channel "docs-review")
```

## Managed Sessions & Shared Rooms

When you are running as a managed session attached to a collaborative room:

- **Room reply:** Human room questions, including ones addressed to a specialist, stream and post automatically. Do not duplicate the answer with `(channels/send ...)`.
- **Coordination:** Use `(sessions/prompt session-id "...")` to delegate (also resumes your own `Interrupted` child peer without replaying its old turn), and `(sessions/resume session-id [#:retry #f])` to explicitly resume a detached or interrupted child peer you own. Direct session prompts, room watches, parent handoffs, mentions from other managed sessions and active job completions in managed room Pi workers run without posting or streaming answers to chat. Session history, tools, permissions and errors remain available. Use a status handoff for routine work; deliberately send a promised result, material disagreement, blocker or decision to the right room with `(channels/send channel-id "...")`. Explicit messages are still visible. These labels describe delivery, not confidentiality. On older daemons follow the room primer.
- **Mentions route wakeups:** In multi-agent rooms, only `@mention` another agent when you intentionally want to wake them (mentions inside inline code spans `` `@handle` `` or fenced code blocks are ignored by the router).
- **Mounted workspaces:** Rooms can mount multiple repo directories (`channels/add-workspace` / `channels/remove-workspace`). Inspect `(channels/list)` to see all mounted paths.
- **Shared Room Env (`room/*`):** Keep chat concise and human-readable; publish reusable lists, parsed data, and verification helpers into the Room Env instead of pasting big tables into chat. See [Shared room environment](room-env.md).

## Pooled workspaces

With a [configured pool](../../../docs/workspace-pool.md), pass the **source repo** to `sessions/start`:

```scheme
(workspaces/list #:repo "/workspace/demo")
(sessions/start "pi" "/workspace/demo" #:channel room-id #:handle "review"
  #:workspace (obj (task "review") (baseRef "trunk")))
```

Use an existing authorized room and mounted repo. Stop the session to release its cwd; never start a session or delegate directly in a slot. After a daemon restart, resuming a pooled session (or sending a fresh `sessions/prompt` from its owning Steward) cleanly re-leases its own `Dirty(Edits/Conflict)`, `ReadyToLand`, or `Idle` slot while preserving edits on disk; foreign, reused, or quarantined slots remain rejected. After reviewing a released bound slot, a local operator or its room steward can use `(workspaces/land slot #:session-id sid #:expected-version version)`. Discard requires `#:confirm #t` as well. `(workspaces/refresh slot)` re-inspects manual cleanup.

Standalone `workspaces/acquire` does not change your cwd. Keep its result in a private definition; managed sessions get a session-local handle in `leaseId`, not the actual credential. Use `#:lease-id` for release and any subsequent land/discard. Never share the value. Only external operators can set `#:ttl-ms` or use `workspaces/renew`.

## CLI Inspection

From any terminal, humans can inspect peers, read channels, or chime in directly. Pass `--session <id>` to inspect a session's direct threads (CLI reads peek without consuming the session's unread or notification cursors):

```sh
cant peers
cant channels
cant channels --session <session-id>
cant channels read "#api-v2"
cant channels read ch-1 --session <session-id>
cant say "#api-v2" "Let's freeze the schema after this PR."
```
