# Shared room environment

Use an authorized room. Add `channel=channel_id` to select it explicitly. `room.list()` shows the compact manifest. A bare name checks your namespace before the shared `room/` namespace. Qualify a key when reading a particular peer.

## Publish data and watch changes

Personal namespace means ownership, not secrecy. Publish JSON, not credentials or live objects. Guard a new key with `based_on=0`:

```python
room.set("status", {"status": "active", "checked": 0}, based_on=0)
```

Before updating, read the existing binding and use its revision. `room.get` returns JSON even with `meta=True`; the write receipt from `room.set` is a record with `.key` and `.rev`. On a conflict or stale-read notice re-read and reconcile:

```python
current = room.get("status", meta=True)
room.set("status", {"status": "done", "checked": 3}, based_on=current["rev"])
```

Use `room.get("reviewer/status", default=None)` for an optional peer value. Idle agents need not poll for changes. To wake once on a future handoff:

```python
watch = room.watch("reviewer/status", when_field="status",
                   in_=["done", "blocked"], once=True, note="Review handoff")
watch.watch_id
```

Use `equals=0` instead of `in_` for a single numeric match. Inspect `room.watches()` or cancel a pending watch with `room.unwatch(watch.watch_id)`. Recheck current data on wake.

## Pinned room computation

When authorized to publish a shared function, store a self-contained Python function **expression** as source, not a live closure:

```python
room.set_fn("greet", "lambda state: {'message': state['label']}",
            params=["state"], shared=True, based_on=0)
```

Review `room.get("room/greet", meta=True)` and pin the exact shared key and its **binding** `rev` in a supporting client. A read isn't an invocation. Changed or missing pins fail. One-shot computation runs fresh with JSON input, no workspace globals, history or host calls. Return JSON data. When the client requests a shared data key, its value is at `state["data"]["value"]`. Switching guest doesn't translate stored functions; use only matching-language code. Shared JSON values remain data.

## Reading published room documents

Explicit members of an open, unarchived room can use `room.documents()` for metadata and `room.document("map", revision=1)` for a retained value. Omit `revision` for the latest. A private preview isn't a published document. These reads don't watch, publish or restore anything.
