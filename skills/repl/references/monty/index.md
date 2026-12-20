# Cant Monty REPL

Submit **Python** to the active `repl` tool with `op: "eval"`. Monty is a stateful subset, not a system interpreter. Use the tool's enabled functions for files, processes and network access; don't assume arbitrary imports, direct OS access, `eval`, `globals` or package installation.

## Start small

```python
from cant import files

readme = files.read("README.md", limit=20)
readme.text
```

Keep useful names across evaluations in this workspace. The last expression is the result; return slices and summaries, not entire trees:

```python
headings = [line for line in readme.text.splitlines() if line.startswith("#")]
headings[:5]
```

- The enabled `cant` namespaces are already available; explicit imports also work. Check `{"op":"search","query":"files"}` or `{"op":"describe","name":"files.read"}`. In code try `capabilities.search("files").items`. Follow each entry’s `.binding` and `.signature`, not the wire name. Use keywords after `*`; Python keywords take a trailing underscore, e.g. `in_`.
- Read known results as frozen records with `snake_case` attributes. Check optional fields such as `readme.next_offset` for `None`. Open dictionaries keep exact keys. For wire data use `cant.to_wire(readme)["totalLines"]`, not the displayed preview. Pass JSON with string keys, not functions, cycles or non-finite numbers.
- Put multiline text, prompts, patterns and JSON in top-level `inputs` as literal strings. `inputs["rows"]` reads only this evaluation's inputs. Example tool request:

```json
{"op":"eval","code":"import json\nrows = json.loads(inputs['rows'])\n[r['id'] for r in rows if r['ok']]","inputs":{"rows":"[{\"id\":7,\"ok\":true}]"}}
```

## Recipes

- [Files and commands](files.md): search, exact edits, process output and network data.
- [Results, recovery and context](repl.md): `results.list()`, history, pins, checkpoints and rotation.
- [Jobs](jobs.md): launch once, get notified, inspect and cancel.
- [Peers and channels](channels.md): room etiquette, delivery and managed sessions.
- [Room environment](room-env.md): guarded updates, watches, documents and pinned functions.
