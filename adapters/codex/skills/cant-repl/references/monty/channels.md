# Peers and channels

Use `peers.me()` for your handle and `peers.list(query="review")` to find local agents. Inspect joined rooms and mounted directories with `channels.list()`. Prefer the stable channel ID; a room name can point to a new channel after reopening.

## Direct conversation

Use a real authorized peer handle or session ID. Opening with `message` sends it immediately:

```python
dm = channels.open(to="reviewer", message="Can you check the sample output?")
thread = dm.channel.id
thread
```

Use `channels.read(thread)` for unread messages, `channels.read(thread, unread=False)` for history, or `channels.wait(thread, timeout=30)` to wait. Send follow-ups with `channels.send(thread, "Confirmed, thanks.")`. A delivery receipt is not proof the recipient read it.

## Shared rooms

- `channels.open(name="design-review")` opens or joins a **public** room. With `visibility="private"` create a new room with just yourself. Membership matters: a name or inherited channel hint alone doesn't grant access. Making a private room public exposes its existing history and bindings.
- In a managed room follow its delivery labels. A room reply posts automatically; don't duplicate it. Coordination turns stay internal unless you send explicitly. Mention a peer only to wake them. Use the [room environment](room-env.md) for reusable data and status handoffs.
- If authorized to manage a peer, use `sessions.prompt(session_id, inputs["task"])` with the session ID, not the handle. Resuming an interrupted peer with `sessions.resume(session_id)` is distinct from retrying a prior turn. Don't repeat effects blindly.

To inspect a single snapshot without prompting anyone:

```python
from cant import sessions, SessionStatus

snapshot = sessions.list()
running = [s.handle for s in snapshot.sessions if s.status == SessionStatus.RUNNING]
{"running": running, "pending": len(snapshot.pending_permissions)}
```

## Pooled workspaces

If authorized and configured, start a bound peer with the mounted **source** repository and current room ID, never an existing slot directory:

```python
sessions.start("pi", "/workspace/demo", channel=channel_id, handle="review",
               workspace={"task": "review", "baseRef": "trunk"})
```

Stopping the session releases its cwd; finishing a turn does not. Consult the enabled `cant-pools` skill for review and cleanup.
