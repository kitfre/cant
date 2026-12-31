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
```<!--cant:or psychoscript-->```javascript
const build = cant().background.start({script: "cargo", args: ["test", "--workspace"]})
build.id
```<!--cant:or lua-->```lua
build = background.start({script = "cargo", args = {"test", "--workspace"}})
return build.id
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
```<!--cant:or psychoscript-->```javascript
const active = cant().jobs.list({activeOnly: true})
const tail = cant().jobs.tail({id: build.id})
const output = cant().background.output({id: build.id});
({active, tail, output})
```

The tail is non-destructive; `background.output` advances the read cursor. Check `status`, `exitCode` and `truncated`.

The managed `jobs` MCP tool lists this session’s jobs with `{"op":"list","activeOnly":true}`. For `tail` or `cancel`, include the job `id`. Omit routing fields; the launch supplies the workspace. There is no separate `background` MCP tool in this profile.<!--cant:or lua-->```lua
local active = jobs.list({activeOnly = true})
local tail = jobs.tail({id = build.id})
local output = background.output({id = build.id});
return {active, tail, output}
```

The tail is non-destructive; `background.output` advances the read cursor. Check `status`, `exitCode` and `truncated`.

The managed `jobs` MCP tool lists this session’s jobs with `{"op":"list","activeOnly":true}`. For `tail` or `cancel`, include the job `id`. Omit routing fields; the launch supplies the workspace. There is no separate `background` MCP tool in this profile.<!--cant:end-->

Only if no longer needed, cancel your job with <!--cant:slot cancel janet-->`(jobs/cancel (get build :id))`<!--cant:or monty-->`jobs.cancel(build.id)`<!--cant:or psychoscript-->`cant().jobs.cancel({id: build.id})`<!--cant:or lua-->`jobs.cancel({id = build.id})`<!--cant:end-->.
