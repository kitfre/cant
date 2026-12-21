# Cant REPL (Strict Mode)

Use the `cant` MCP server's eager `repl` tool (`mcp_cant_cant_repl` or via `call_mcp_tool`). Follow the live tool's language and the matching references in `cant-repl`. If they disagree, stop and request a client refresh; don't retry source in another language.

- **Use `repl` for repository work**: browse, search, read and edit files, run commands and scripts, and make HTTP requests. Use `op: "search"` and `op: "describe"` to find the available names and check argument and result shapes. Prefer structured file operations to shell commands.
- **If the live REPL names Janet**, use `(doc files/read)` or `(doc "files/")` in `repl` for native help. The plugin requires an already-running Janet daemon. Use a managed interactive session or let the standalone hook supply `sessionId` and `cwd`; never invent them. The language is pinned: omit `language` or use `"language":"janet"`. A different tag is rejected.
- Direct file and shell tools (`read_file`, `write_file`, `edit_file`, `run_command`) are blocked in strict mode except for Antigravity internal `.gemini/` schema/artifact/skill files and binary media.
- Retain parsed files, search results and helpers across turns. Return compact summaries; check recent results and history before rerunning truncated work. Use literal string `inputs` for multiline text.
- **Delegate with Antigravity's native subagents and workflows** (`invoke_subagent`, `define_subagent`, `send_message`, `manage_subagents`, `run_workflow`). Standalone conversations use separate workspaces by conversation ID and working directory. A managed launch uses the launching session’s workspace.
- **Background shell jobs**: use the eager `background` MCP tool (`mcp_cant_cant_background`, `op: "run"`). Antigravity runs it as a native background task and wakes you on completion; don't poll. Use the `jobs` MCP tool to list jobs, tail output or cancel an authorized job by ID.
- Discover local agents and coordinate through the peers and channels operations in `repl`. To wait for a reply without polling, use `mcp_cant_cant_background` with `op: "watch"`.
