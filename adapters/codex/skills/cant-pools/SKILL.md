---
name: cant-pools
description: Configure and operate Cant workspace pools (`~/.config/cant/config.json`, native Git/jj slots, external Git worktree pool hooks), run workspace lifecycle operations, recover dirty/missing slots, and follow pooled-slot hygiene.
---

Use `cant pool config --json` to inspect configuration and `cant pool status --json`
to check slots. A lease is exclusive, not a sandbox. Never share lease credentials.

Read **only** the guide matching the language named by the active Cant `repl` tool:

- `janet` (Janet) → [Janet guide](references/janet/index.md)
- `monty` (Monty) → [Monty guide](references/monty/index.md)
- `psychoscript` (PsychoScript) → [PsychoScript guide](references/psychoscript/index.md)
- `lua` (Lua) → [Lua guide](references/lua/index.md)

For sibling links in that guide, use the same `references/<language>/` directory
under this skill. Use only enabled operations.
If the language is missing, conflicting or stale, stop and check the connection.
Never guess from the harness, switch languages or retry code in another guest.
