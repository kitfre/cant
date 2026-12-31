# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

```lua
build = background.start({script = "cargo", args = {"test", "--workspace"}})
return build.id
```

Use completion notifications where supported instead of polling. For diagnostics or the final output:

```lua
local active = jobs.list({activeOnly = true})
local tail = jobs.tail({id = build.id})
local output = background.output({id = build.id});
return {active, tail, output}
```

The tail is non-destructive; `background.output` advances the read cursor. Check `status`, `exitCode` and `truncated`.

The managed `jobs` MCP tool lists this session’s jobs with `{"op":"list","activeOnly":true}`. For `tail` or `cancel`, include the job `id`. Omit routing fields; the launch supplies the workspace. There is no separate `background` MCP tool in this profile.

Only if no longer needed, cancel your job with `jobs.cancel({id = build.id})`.
