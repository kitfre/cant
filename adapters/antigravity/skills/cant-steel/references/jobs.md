# Background jobs in Antigravity

To run a long command, call the `background` MCP tool (`mcp_cant_cant_background`) with these arguments, **not** the `repl` tool:

```json
{"op": "run", "script": "cargo", "args": ["test", "--workspace"]}
```

Antigravity runs the call in the background and wakes the conversation with the final status and output tail. There is no need to poll. To inspect or stop a running command, use `(jobs/list #:active-only #t)` in the REPL, then pass its job ID to `jobs/tail` or `jobs/cancel`.

For work that needs another agent rather than a shell command, use Antigravity’s native `invoke_subagent` tool. The bundled configuration disables Cant’s `background/start`, `delegate/*`, and `agents/*` REPL bindings.
