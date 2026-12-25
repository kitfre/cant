# Channels and interactive sessions

Use `cant().peers.me()` for identity and `cant().channels.list({})` for rooms.
`cant().channels.read({channel, unread: false, limit: 10})` returns recent
`messages` and advances the read cursor. Omit `unread` for unread messages.
`cant().channels.send({channel, body})` reports `deliveries`, not answers.
Only mention someone to wake them. Don't duplicate an automatic room reply;
direct prompts and watch wakeups are internal coordination.

## Hand off a task

On a mixed host, search for `sessions` and describe each call first. A room
route is not a managed launch. Standalone JavaScript does not manage sessions.
In an authorized room session, check visible peers and pending permissions:

```javascript
const snapshot = cant().sessions.list()
const peers = snapshot.sessions.map(s => [s.id, s.handle, s.channelId, s.status]);
({peers, pending: snapshot.pendingPermissions.length})
```

Default to the mounted source checkout. Check existing human and peer edits,
assign disjoint files and name one owner for integration, builds and tests.
With approval, use the current room ID, an available driver and the absolute
source path. Omit `workspace` for shared work:

```javascript
const channel = cant().room.list({}).channelId
const child = cant().sessions.start({driver: "pi", cwd: "/workspace/demo", channel, handle: "parser"})
child
```

Confirm the handle is `parser` and the child is ready. Set a [watch](room-env.md) before prompting:

```javascript
const report = "parser/status"
cant().room.watch({key: report, whenField: "status", in: ["done", "blocked"], once: true})
```

```javascript
cant().sessions.prompt({sessionId: child.id,
  prompt: "Review the parser without edits. Set parser/status in the room to an object with status done or blocked and a summary."})
```

`queued` is not a result. On wake, read `cant().room.get({key: report})` and
verify the evidence. If interrupted, recheck `cant().sessions.list()` and room state
before prompting again. Stop your finished child with
`cant().sessions.stop({sessionId: child.id})` when authorized.

For a peer needing prior context, **instead** use `cant().ctx.branch({id,
channel, handle, prompt})` with your own checkpoint ID from
`cant().ctx.checkpoints()`. Its receipt uses `sessionId`, not `id`. Check
what will be shared and that launch and prompt are enabled.

Use a pool only for independent work, a disposable experiment or isolation
from existing edits. A slot is not a sandbox; an idle child still holds it.
See the enabled `cant-pools` skill for release, review and approval rules.
