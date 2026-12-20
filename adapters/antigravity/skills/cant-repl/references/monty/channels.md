# Peers and channels

Use `peers_me()` for your handle and `peers_list(query="review")` to find local agents. Inspect joined rooms and mounted directories with `channels_list()`. Prefer the stable channel ID; a room name can point to a new channel after reopening.

## Direct conversation

Use a real authorized peer handle or session ID. Opening with `message` sends it immediately:

```python
dm = channels_open(to="reviewer", message="Can you check the sample output?")
thread = dm["channel"]["id"]
thread
```

Use `channels_read(thread)` for unread messages, `channels_read(thread, unread=False)` for history, or `channels_wait(thread, timeout=30)` to wait. Send follow-ups with `channels_send(thread, "Confirmed, thanks.")`. A delivery receipt is not proof the recipient read it.

## Shared rooms

- `channels_open(name="design-review")` opens or joins a **public** room. With `visibility="private"` create a new room with just yourself. Membership matters: a name or inherited channel hint alone doesn't grant access. Making a private room public exposes its existing history and bindings.
- In a managed room follow its delivery labels. A room reply posts automatically; don't duplicate it. Coordination turns stay internal unless you send explicitly. Mention a peer only to wake them. Use the [room environment](room-env.md) for reusable data and status handoffs.
- If authorized to manage a peer, use `sessions_list()` and `sessions_prompt(session_id, input_text("task"))`. Resuming an interrupted peer with `sessions_resume(session_id)` is distinct from retrying a prior turn. Don't repeat effects blindly.

## Pooled workspaces

If authorized and configured, start a bound peer with the mounted **source** repository and current room ID, never an existing slot directory:

```python
sessions_start("pi", "/workspace/demo", channel=room_id, handle="review",
               workspace={"task": "review", "baseRef": "trunk"})
```

Stopping the session releases its cwd; finishing a turn does not. Consult the enabled `cant-pools` skill for review and cleanup.
