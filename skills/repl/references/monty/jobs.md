# Background jobs in Pi

Use literal argv, not shell syntax. Start once; keep the receipt:

```python
build = jobs.start(["cargo", "test", "--workspace"])
build.id
```

The receipt is a snapshot, not a running object. Wait for completion instead of polling. Read the final result with `jobs.output(build.id)`. For diagnostics use `jobs.list(active_only=True)` or `jobs.tail(build.id)`. Stop an unneeded job with `jobs.cancel(build.id)`.

If authorized to delegate and the capability is enabled:

```python
review = agents.start("Check the README examples", name="docs")
review.id
```

Use `agents.result(review.id)` after completion. Reading a settled result or tail acknowledges its notification. In managed sessions, `notify="active"` can wake an idle session for an internal turn; `notify="passive"` waits for another evaluation. `notify="off"` leaves retrieval to you.
