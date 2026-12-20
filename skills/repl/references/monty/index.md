# Cant Monty REPL

Submit **Python** to the active `repl` tool with `op: "eval"`. Monty is a stateful subset, not a system interpreter. Use the tool's enabled functions for files, processes and network access; don't assume arbitrary imports, direct OS access, `eval`, `globals` or package installation.

## Start small

```python
readme = files_read("README.md", limit=20)
readme["text"]
```

Keep useful names across evaluations in this workspace. The last expression is the result; return slices and summaries, not entire trees:

```python
headings = [line for line in readme["text"].splitlines() if line.startswith("#")]
headings[:5]
```

- Use flat `snake_case` calls and options. Preserve **exact** JSON keys inside objects and in results (`ignore_case=True`, but `reply["limitReached"]`). Python keyword options take a trailing underscore, e.g. `in_`. Pass JSON data with string keys, not functions, cycles or non-finite numbers.
- Follow the live signature, including positional arguments. If available, use `{"op":"search","query":"files"}` and `{"op":"describe","name":"files_read"}` to check current bindings. Within an evaluation try `capabilities_search("files")`. Don't invent short aliases or assume a previous mount is still active.
- Put multiline text, prompts, patterns and JSON in top-level `inputs` as literal strings. `input_text` sees only this evaluation's inputs. Example tool request:

```json
{"op":"eval","code":"import json\nrows = json.loads(input_text('rows'))\n[r['id'] for r in rows if r['ok']]","inputs":{"rows":"[{\"id\":7,\"ok\":true}]"}}
```

## Recipes

- [Files and commands](files.md): search, exact edits, process output and network data.
- [Results, recovery and context](repl.md): `results()`, history, pins, checkpoints and rotation.
- [Jobs](jobs.md): launch once, get notified, inspect and cancel.
- [Peers and channels](channels.md): room etiquette, delivery and managed sessions.
- [Room environment](room-env.md): guarded updates, watches, documents and pinned functions.
