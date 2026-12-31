---
name: cant-antigravity-jobs
description: Run and inspect background commands in the Antigravity profile.
---
<!--cant:skill-v1-->
# Background jobs in Antigravity

To run a long command, call the `background` MCP tool (`mcp_cant_cant_background`) with these arguments, **not** the `repl` tool:

```json
{"op": "run", "script": "cargo", "args": ["test", "--workspace"]}
```

Antigravity runs the call in the background and wakes the conversation with the final status and output tail. There is no need to poll. To inspect or stop a running command, use <!--cant:slot list janet-->`(jobs/list :active-only true)`<!--cant:or monty-->`jobs.list(active_only=True)`<!--cant:or psychoscript-->`cant().jobs.list({activeOnly: true})`<!--cant:or lua-->`jobs.list({activeOnly = true})`<!--cant:end--> in the REPL, then pass its job ID to <!--cant:slot inspect janet-->`jobs/tail` or `jobs/cancel` (check `(doc jobs/tail)` or `(doc jobs/cancel)` first). You can also use the `jobs` MCP tool with `op` set to `list`, `tail` or `cancel`. Cancel only your own authorized work<!--cant:or monty-->`jobs.tail` or `jobs.cancel`<!--cant:or psychoscript-->`cant().jobs.tail({id})` or `cant().jobs.cancel({id})`. Cancel only your own authorized work.

The plugin enables `background` with `--background-tool`. To wait for an existing job, use `op: "watch"` with its `id`. A watch without a job ID is invalid; managed room messages arrive as turns.

The separate `jobs` MCP tool lists this session’s jobs with `{"op":"list","activeOnly":true}`. For `tail` or `cancel`, include the job `id`. Omit routing fields; the launch supplies the workspace<!--cant:or lua-->`jobs.tail({id=id})` or `jobs.cancel({id=id})`. Cancel only your own authorized work.

The plugin enables `background` with `--background-tool`. To wait for an existing job, use `op = "watch"` with its `id`. A watch without a job ID is invalid; managed room messages arrive as turns.

The separate `jobs` MCP tool lists this session’s jobs with `{"op":"list","activeOnly":true}`. For `tail` or `cancel`, include the job `id`. Omit routing fields; the launch supplies the workspace<!--cant:end-->.

For work that needs another agent rather than a shell command, use Antigravity’s native `invoke_subagent` tool.
