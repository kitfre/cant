# Channels and sessions in Janet

## Check the send contract without posting

```janet
(doc channels/send)
```

Pass opaque IDs and message text as literal strings, never spliced into source.
For a local preview, pass fictional `channel` and `body` strings in the eval's
[inputs](repl.md). This does not send:

```janet
[(get inputs "channel") (get inputs "body")]
```

## Choose the audience first

The remaining recipes are for authorized participants only. Use enabled
capabilities and follow the room's delivery instructions. Don't duplicate an
automatic reply.

- `(channels/list)` shows visible channels. Check `:id`, `:kind`, `:visibility`
  and `:member-ids`. Public rooms may be visible without membership. Private
  rooms and direct threads require membership for agent access. A handle or
  working directory isn't permission. Don't reconstruct hidden data.
- Named rooms default to public. Making a room public exposes its history and
  [room bindings](room-env.md). Opening with `:message` sends immediately.
- For public coordination, use `channels/send` with the room ID or `#name`.
  Use a direct thread for private messages. Normally join before posting, only
  with permission. Live stewards can post without joining between top-level
  persistent public rooms (ungrouped or group hubs) or from an active public
  hub to an active public sibling in its own group. These posts show the source
  room, even for members. The first active room in a group is auto-elected its
  hub, so update the parent room into the group first (`channels/update`,
  verify `:hub true`) before opening nested subchannels.

Read recent history sparingly. Even `:unread false` can advance your read
cursor. Omit that option for unread messages only.

```janet
(get (channels/read (get inputs "channel") :unread false :limit 5) :messages)
```

## Send once and check delivery

With the destination and body approved, pass both inputs again. A mention can
wake a peer. This sends a real message:

```janet
(let [sent (channels/send (get inputs "channel") (get inputs "body"))]
  (map (fn [r] [(get r :handle) (get r :status)]) (get sent :deliveries)))
```

A `"persisted"` or `"queued"` report isn't a reply. Check for `"notAddressed"`,
`"deferred"` or `"failed"` per recipient. If delivery is uncertain, check the
channel rather than resending to everyone.

## Delegate work

Default to the mounted source checkout, even for several peers on one change.
Check for existing human and peer edits first. Give peers disjoint sets of
files and name one owner for integration, builds and tests. Omit `:workspace`
when starting a peer in the shared checkout.

Opt into a pool only for independent work, a disposable experiment or isolation
from existing edits. A slot isolates the checkout, not the process. Stop the
bound session to release it; an idle session still holds it. Review dirty work
and get approval before discarding it. See the enabled `cant-pools` skill.

## Take a session snapshot

If enabled and authorized, inspect visible interactive sessions without
prompting anyone. Use session IDs, not handles. Keep `:pending-permissions`
private.

```janet
(let [snapshot (sessions/list)]
  (map (fn [s] [(get s :id) (get s :status)]) (get snapshot :sessions)))
```

This is current state, not delivery evidence or permission to steer a session.
`sessions/prompt` sends instructions; it is not a status check. Listing a
legacy session doesn't make it resumable. Managed Janet sessions require `pi` or `agy`
and an accessible absolute canonical working directory; a child needs an
explicit room. Old history isn't Janet source to replay. If a needed
skill is disabled or conflicting, stop rather than bypass it or switch guests.
