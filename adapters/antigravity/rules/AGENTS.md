# Cant Steel REPL (Strict Mode)

You have a persistent Steel Scheme REPL via the `cant` MCP server (the eager `repl` tool, exposed as `mcp_cant_cant_repl` or via `call_mcp_tool`).

## Default to `cant` `repl`

- **Always use `cant` `repl` for repository work** — reading/searching/listing/editing/writing files (`files/read`, `files/read-many`, `files/grep`, `files/find`, `files/find-many`, `files/list`, `files/edit`, `files/write`, `files/replace`), running commands/builds/tests (`system/exec`, `system/pipeline`, `scripts/run`), and HTTP (`http/request`).
- **Use Antigravity's native subagents & workflows for delegation** — use `invoke_subagent`, `define_subagent`, `send_message`, `manage_subagents`, and `run_workflow` for delegated or parallel agent work. Each subagent automatically gets its own isolated Cant REPL session scoped to its conversation ID and worktree `cwd`.
- Direct workspace file/shell tools (`read_file`, `write_file`, `edit_file`, `run_command`) are blocked in strict mode (except Antigravity internal `.gemini/` schema/artifact/skill files and binary media).
- **Compound iterative work**: retain parsed files, search hits, and helpers in `define` bindings across turns; use `let` for one-off intermediates; return compact summaries rather than raw file dumps.
- **Analyze data in Steel**: `(->> rows (filter (lambda (r) (get r 'ok))) (group-by 'team) (map-values length))`. Use `sort-by`, `pluck`, `stats/describe`, `csv/parse` and `jsonl/parse`. Check `(results)`, `(shape (result 42))`, `page` and `table` before rerunning a truncated query. See `cant-steel` for recipes.
- **Background shell jobs**: use the eager `background` MCP tool (`mcp_cant_cant_background`, `op: "run"`) to start long-running builds, tests, or scripts — Antigravity runs it as a native background task and wakes you automatically with the result when it finishes (do not poll). Inspect or filter live output anytime with `(jobs/list)`, `(jobs/tail id)`, `(background/output id #:filter ...)`, `(jobs/cancel id)`, or the `jobs` MCP tool.
- **Cross-agent discovery & channels**: use `(peers/list)` / `(peers/announce #:name ... #:topic ...)` to find or advertise local agent sessions across repos and harnesses (Antigravity, Pi, Codex, CLI), and `(channels/open ...)`, `(channels/send ...)`, `(channels/read ...)`, `(channels/wait ...)` to ask questions or coordinate in rooms. To go idle and be woken automatically when a peer replies on a channel, call `mcp_cant_cant_background` with `op: "watch"`.
- For browsing, prefer `(grep pattern path #:context 2)`, `(excerpt path start end)` (inclusive line numbers), and `(ls path)` over shell commands. Batch with `parallel-calls`.
- For unfamiliar signatures, run `(capabilities/search "...")` or `(capabilities/describe 'files/read)` inside `repl`.
