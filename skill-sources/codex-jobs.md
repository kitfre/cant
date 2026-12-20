---
name: cant-codex-jobs
description: Run and inspect background commands in the Codex profile.
---
<!--cant:skill-v1-->
# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

<!--cant:slot start steel-->```scheme
(define build (background/start "cargo" '("test" "--workspace")))
(get build 'id)
```<!--cant:or monty-->```python
build = background_start("cargo", ["test", "--workspace"])
build["id"]
```<!--cant:end-->

Use completion notifications where supported instead of polling. For diagnostics or the final output:

<!--cant:slot inspect steel-->```scheme
(jobs/list #:active-only #t)
(jobs/tail (get build 'id))
(background/output (get build 'id))
```<!--cant:or monty-->```python
jobs_list(active_only=True)
jobs_tail(build["id"])
background_output(build["id"])
```<!--cant:end-->

Only if no longer needed, cancel your job with <!--cant:slot cancel steel-->`(jobs/cancel (get build 'id))`<!--cant:or monty-->`jobs_cancel(build["id"])`<!--cant:end-->.
