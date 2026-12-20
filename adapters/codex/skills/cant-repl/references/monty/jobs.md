# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

```python
build = jobs.start(["cargo", "test", "--workspace"])
build.id
```

Use completion notifications where supported instead of polling. For diagnostics or the final output:

```python
jobs.list(active_only=True)
jobs.tail(build.id)
jobs.output(build.id)
```

Only if no longer needed, cancel your job with `jobs.cancel(build.id)`.
