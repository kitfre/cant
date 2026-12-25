# Background jobs in Codex

Start a long command with literal argv. The receipt contains a job ID, not the result:

```javascript
const build = cant().background.start({script: "cargo", args: ["test", "--workspace"]})
build.id
```

Use completion notifications where supported instead of polling. For diagnostics or the final output:

```javascript
const active = cant().jobs.list({activeOnly: true})
const tail = cant().jobs.tail({id: build.id})
const output = cant().background.output({id: build.id});
({active, tail, output})
```

The tail is non-destructive; `background.output` advances the read cursor. Check `status`, `exitCode` and `truncated`.

The managed `jobs` MCP tool lists this session’s jobs with `{"op":"list","activeOnly":true}`. For `tail` or `cancel`, include the job `id`. Omit routing fields; the launch supplies the workspace. There is no separate `background` MCP tool in this profile.

Only if no longer needed, cancel your job with `cant().jobs.cancel({id: build.id})`.
