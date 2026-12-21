# Cant REPL · Janet

Use this guide only if the active REPL advertises `janet`. If the guest and guide disagree, or the guide is missing, disabled or conflicting, stop and check the connection. Don't switch guests or fetch another copy. An older session may still have its launch-time guides.

## Read a few lines

In a workspace with a `README.md`, send this as `code` with `op=eval`:

```janet
(get (files/read "README.md" :limit 2) :text)
```

`files/read` returns a record. `get` selects just the text. To check the signature, fields and example without reading the file, evaluate:

```janet
(doc files/read)
```

Pass positional arguments first, then `:keyword value` pairs. Omit unused options rather than passing `nil`. Don't wrap the pairs in a map. Cant parses all forms before running them in order and returns the last value. A later error doesn't undo earlier effects.

## Choose a guide

- [REPL](repl.md) — find a binding, pass literal inputs, keep useful values and recover after a restart.
- [Files](files.md) — page through text, search, make a guarded edit or run a bounded command.
- [Channels](channels.md) — check membership and choose where a message goes.
- [Room environment](room-env.md) — share data deliberately and handle revision conflicts.
- [Jobs](jobs.md) — start authorized work, handle notifications and cancel the right job.
