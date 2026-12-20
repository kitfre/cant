# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

```scheme
(define build (background/start "cargo" '("test" "--workspace")))
(get build 'id)
```

Use completion notifications where supported instead of polling. For diagnostics or the final output:

```scheme
(jobs/list #:active-only #t)
(jobs/tail (get build 'id))
(background/output (get build 'id))
```

Only if no longer needed, cancel your job with `(jobs/cancel (get build 'id))`.
