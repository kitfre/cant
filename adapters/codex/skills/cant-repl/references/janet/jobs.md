# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

```janet
(def build (jobs/start ["cargo" "test" "--workspace"]))
(get build :id)
```

Use completion notifications where supported instead of polling. For diagnostics or the final output:

```janet
(jobs/list :active-only true)
(jobs/tail (get build :id))
(jobs/output (get build :id))
```

Only if no longer needed, cancel your job with `(jobs/cancel (get build :id))`.
