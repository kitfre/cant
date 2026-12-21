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

Antigravity runs the call in the background and wakes the conversation with the final status and output tail. There is no need to poll. To inspect or stop a running command, use <!--cant:slot list steel-->`(jobs/list #:active-only #t)`<!--cant:or monty-->`jobs.list(active_only=True)`<!--cant:or janet-->`(jobs/list :active-only true)`<!--cant:end--> in the REPL, then pass its job ID to <!--cant:slot inspect steel-->`jobs/tail` or `jobs/cancel`<!--cant:or monty-->`jobs.tail` or `jobs.cancel`<!--cant:or janet-->`jobs/tail` or `jobs/cancel` (check `(doc jobs/tail)` or `(doc jobs/cancel)` first). You can also use the `jobs` MCP tool with `op` set to `list`, `tail` or `cancel`. Cancel only your own authorized work<!--cant:end-->.

For work that needs another agent rather than a shell command, use Antigravity’s native `invoke_subagent` tool.
