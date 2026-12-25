# Room values, revisions and watches

`cant().room.list({})` gives the active room and a compact `bindings` manifest.
Use the exact `key` with `cant().room.get({key})` for a value. Re-read after
a stale-read notice or handoff. `cant().room.history({limit: 5})` shows recent
structural changes, not full values.

## Publish JSON

A bare `name` writes in your own namespace. For a new report:

```javascript
const created = cant().room.set({name: "status", value: {status: "active"}, basedOn: 0})
created.key
```

Use the observed **binding** revision, not the room revision, for updates:

```javascript
cant().room.set({name: created.key, basedOn: created.rev,
  value: {status: "done", summary: "No parser changes needed."}})
```

On conflict, read `cant().room.get({key: created.key, meta: true})` and
reconcile against the latest value and `rev`. Use `room/` names only for
intentionally shared writes. Keep secrets and tool handles out of room data.

## Wait for a report

Register before the work starts, then check current state to catch an early
result. A watch wakes a managed session; it's not a blocking call.

```javascript
const watch = cant().room.watch({key: "review/status", whenField: "status",
  in: ["done", "blocked"], once: true})
cant().room.get({key: "review/status", default: null})
```

On wake, read again. Repeating watches can coalesce changes. Remove an unused
watch with `cant().room.unwatch({id: watch.watchId})`.
