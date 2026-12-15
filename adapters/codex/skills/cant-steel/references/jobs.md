# Background jobs

Use a background job when a process should keep running after a submission returns:

```scheme
(define build (background/start "cargo" '("test" "--workspace")))
;; After completion, or when you need diagnostics:
(background/output (get build 'id))
```

The bundled Codex configuration disables `delegate/*` and `agents/*`. Use `jobs/*` to inspect and cancel your session’s jobs:

```scheme
(jobs/list)
(jobs/list #:active-only #t)
(jobs/tail (get build 'id))       ;; non-destructive status and output tail
(jobs/cancel (get build 'id))     ;; if no longer needed
```

Starting a job returns a receipt, not the result. Use completion notifications where supported instead of polling.
