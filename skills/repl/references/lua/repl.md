# Lua submissions

Enter an expression or use explicit `return` in a chunk. Globals persist; locals do not. Use `inputs["key"]` for literal strings. Pass a table with exact wire keys, one value for `(value)`, an array for spread, or no arguments for `()`. Inside functions use `files.read{path=p}` directly: saved tool aliases expire after each turn.

Use `json.null` (also `cant.null`) and `json.array{}` for an empty JSON array. Do not mix integer and string keys. `json.encode` and `json.decode` are local; the host JSON namespace is `host_json`.

Search before importing. Review source, then `cant.import("demo")` binds the module; `cant.reload("demo")` replaces it only after validation. Use `modules.save` for private drafts; promote only with approval.
