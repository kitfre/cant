# Background jobs in Pi

Use literal argv, not shell syntax. Start once; keep the receipt:

```python
build = background_start("cargo", ["test", "--workspace"])
build["id"]
```

Wait for completion instead of polling. Read the final result with `background_output(build["id"])`. For diagnostics use `jobs_list(active_only=True)` or `jobs_tail(build["id"])`. Stop an unneeded job with `jobs_cancel(build["id"])`.

If authorized to delegate and the capability is enabled:

```python
review = agents_start("Check the README examples", name="docs")
review["id"]
```

Use `agents_result(review["id"])` after completion. Reading a settled result or tail acknowledges its notification. In managed sessions, `notify="active"` can wake an idle session for an internal turn; `notify="passive"` waits for another evaluation. `notify="off"` leaves retrieval to you.
