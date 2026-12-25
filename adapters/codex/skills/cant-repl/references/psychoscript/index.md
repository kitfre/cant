# Cant REPL · PsychoScript

Use JavaScript only when the live `repl` names PsychoScript. The launch supplies
the workspace in managed sessions; don't add routing fields.

Send each example as a separate tool request. Discover a call before relying on it.

## Start small

```json
{"op":"search","query":"files"}
```

```json
{"op":"describe","name":"files.read"}
```

```json
{"op":"eval","code":"const readText = path => cant().files.read({path}).text; readText(inputs.path).slice(0, 200)","inputs":{"path":"README.md"}}
```

`readText` persists. Call `cant()` **inside** helpers: saved tool handles expire
at the end of the cell. Use only enabled operations in your current scope.

- [Cells, scoped skills and history](repl.md)
- [Read, edit and run commands](files.md)
- [Jobs and results](jobs.md)
- [Channels and interactive sessions](channels.md)
- [Room values, revisions and watches](room-env.md)
