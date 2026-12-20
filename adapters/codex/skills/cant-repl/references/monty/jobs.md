# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

```python
build = background_start("cargo", ["test", "--workspace"])
build["id"]
```

Use completion notifications where supported instead of polling. For diagnostics or the final output:

```python
jobs_list(active_only=True)
jobs_tail(build["id"])
background_output(build["id"])
```

Only if no longer needed, cancel your job with `jobs_cancel(build["id"])`.
