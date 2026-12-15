# Background jobs and delegates

Use a background job when a process should keep running after a submission returns:

```scheme
(define build (background/start "cargo" '("test" "--workspace")))
;; After completion, or when you need diagnostics:
(background/output (get build 'id))
```

Use a delegate for a task that needs a coding agent rather than a single command:

```scheme
(define review (agents/start "Review the README examples for accuracy" #:name "docs"))
;; After completion:
(agents/result (get review 'id))
```

Use the unified `jobs/*` capabilities to inspect or cancel across background scripts and delegates in one place:

```scheme
(jobs/list)                       ;; all session jobs (active first)
(jobs/list #:active-only #t)      ;; only queued/running jobs
(jobs/list #:kind "delegate")     ;; filter by "script" or "delegate"
(jobs/tail (get review 'id))      ;; non-destructive status + live monitor/output tail
(jobs/cancel (get review 'id))    ;; cancel any job kind owned by this session
```

`jobs/list` and `jobs/tail` include `startedAtMs` and, once a job ends, `finishedAtMs` (Unix milliseconds). Use `elapsedMs` for duration: it follows a monotonic clock even when the wall clock changes. Older daemons may omit both timestamps.

Starting a job returns a receipt, not the result. Use completion notifications where supported instead of polling. `(agents/result id)` reads your session’s worker status and, on success, `text`, `data` and `usage`. No token is required, even with `#:notify "off"`. For a short foreground task, `agents/run` returns the answer directly.

Both calls prioritize structured `data` over `usage` and the text preview. `textTruncated` marks a shortened preview. If a structured field cannot fit in the reply, it is `null` with `dataOversize` or `usageOversize` set to true. Request a smaller answer in that case. A failed background job reports `error` and `errorTruncated`; `jobs/tail` includes the end of the error.

Both worker calls accept `#:input`, `#:output-schema`, `#:cwd`, `#:channel`, `#:driver` and `#:model`. Output schemas require a supporting driver such as Codex:

```scheme
(define schema (obj (type "object")
                    (properties (obj (summary (obj (type "string")))))
                    (required '("summary"))
                    (additionalProperties #f)))
(define check (agents/start "Summarize the supplied changes as JSON."
                            #:driver "codex"
                            #:input (obj (changes '("New docs")))
                            #:output-schema schema))
;; After completion:
(get (agents/result (get check 'id)) 'data)
```
