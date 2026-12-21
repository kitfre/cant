---
name: cant-codex-jobs
description: Run and inspect background commands in the Codex profile.
---
<!--cant:skill-v1-->
# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

<!--cant:slot start janet-->```janet
(def build (jobs/start ["cargo" "test" "--workspace"]))
(get build :id)
```<!--cant:or monty-->```python
build = jobs.start(["cargo", "test", "--workspace"])
build.id
```<!--cant:end-->

Use completion notifications where supported instead of polling. For diagnostics or the final output:

<!--cant:slot inspect janet-->```janet
(jobs/list :active-only true)
(jobs/tail (get build :id))
(jobs/output (get build :id))
```<!--cant:or monty-->```python
jobs.list(active_only=True)
jobs.tail(build.id)
jobs.output(build.id)
```<!--cant:end-->

Only if no longer needed, cancel your job with <!--cant:slot cancel janet-->`(jobs/cancel (get build :id))`<!--cant:or monty-->`jobs.cancel(build.id)`<!--cant:end-->.
