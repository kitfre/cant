# Results, recovery and context

- `results()` lists bounded retained results. For a listed submission ID such as `42`, use `result(42)` to fetch its data. `last_result()` gets the latest retained value, not necessarily the previous submission. Save important values by name before other evaluations displace them. A preview is not source code or durable storage.
- Where offered, `{"op":"inspect"}` and `{"op":"history"}` inspect known metadata and recent submissions without running code. Neither is a full namespace dump or a replay log. Don't shadow helper or capability names.
- An error may leave assignments and host effects in place. Check state before retrying. A lost runner can lose variables, results and captures; Cant doesn't rerun your code. Reset and close are destructive. A daemon restart or language change is not a way to migrate live code.

## Keep selected JSON data

```python
workspace_pin("progress", {"checked": ["README.md"]})
workspace_pins()["progress"]
```

Pins survive runner loss in this workspace, not reset, close or daemon exit. Remove a pin with `workspace_unpin("progress")`. Use `workspace_stats()` for lifetime usage. Avoid secrets and executable state.

## Durable context

Where enabled, use frame metadata to find an important request, constraint or error. Read only the pages you need:

```python
frames = ctx_log(limit=8)
[{"id": f["id"], "kind": f["kind"]} for f in frames]
```

Pass the chosen ID to `ctx_frame(frame_id)` for the body and `ctx_pin(frame_id)` to keep a critical frame. `ctx_slice(recent=4)` previews a projection. At a chapter break, record what changed, verification and outstanding risks:

```python
ctx_checkpoint(brief="Reviewed README headings; next check links.", rotate=False)
```

`rotate=False` requests a snapshot only. Omit it to request deferred rotation at an idle boundary. Find checkpoints with `ctx_checkpoints()` and inspect a selected ID with `ctx_inspect(checkpoint_id)`. Checkpoints are not executable REPL snapshots.
