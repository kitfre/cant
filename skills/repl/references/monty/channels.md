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

## Delegate work

Default to the mounted source checkout, even for several peers on one change. Check for existing human and peer edits first. Give peers disjoint sets of files and name one owner for integration, builds and tests. When authorized, start a peer with the mounted source path and current room ID:

```python
sessions.start("pi", "/workspace/demo", channel=channel_id, handle="parser")
```

Opt into a pool only for independent work, a disposable experiment or isolation from existing edits. For a slot, add `workspace` to the call above and keep the source path, never a slot directory. A slot isolates the checkout, not the process. Stop the bound session to release it; an idle session still holds it. Review dirty work and get approval before discarding it. See the enabled `cant-pools` skill.
