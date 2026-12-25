# Cells, scoped skills and history

`op: "eval"` returns the last expression. Top-level declarations persist across
cells; use a block for scratch work. Reassign a `let` to update a closure’s
state. Redeclaring it later creates a new binding, leaving old closures alone.
Pass literal strings in the request’s `inputs` object, not as generated code.
`inputs` is fresh for each submission. Retained values can include private data.

Calls are synchronous. Use dotted names **without** `cant()` for `search` and
`describe`. In code, get fresh tools with `cant()` and match the signature:
exact JSON keys in one object (`{}` for all defaults), one array for spread,
one value for a scalar, or no arguments for `()`. There is no Node or Bun API.
Client tools can be specific to a managed launch or even the current reply.
Check live discovery again if the caller or turn changes.

## Find a skill

For the current session’s scoped catalog, call `cant().skills.list()`. Only
if the requested name is enabled, read its projected Markdown, for example
`cant().skills.read({name: "demo-guide"}).markdown`. Managed skills need not
have a path. For an explicitly enabled native package skill, use its supplied
absolute path with `cant().files.read({path}).text` and follow the matching
references. Never look up an offline copy to bypass a disabled, conflicting
or unavailable skill.

## Recover without replay

Send these as separate `repl` requests:

- `{"op":"inspect","origin":"user"}` lists user bindings. Return a saved value
  or a small slice of it in a new cell.
- `{"op":"history","limit":5}` lists retained submissions newest first. Page
  with `offset` using `nextOffset`. `{"op":"history","id":3}` retrieves source
  for submission 3, not its result or a snapshot. Source may be truncated.
- `cant().workspace.stats()` in a cell reports workspace and restart counters.
  Check live-only warnings before relying on state surviving a restart.

Exceptions do not undo earlier mutations, file writes or launches. Check the
actual state before retrying; don't replay history to restore lost bindings.
