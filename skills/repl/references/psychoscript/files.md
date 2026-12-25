# Files and commands

Start with `cant().files.list({})` or a focused search. Return a small result
rather than printing entire files:

```javascript
const hits = cant().files.grep({pattern: "parser", literal: true, glob: "*.md", limit: 10})
hits.matches
```

`cant().files.read({path})` returns exact UTF-8 text and `sha256` for files up
to 256 KiB. For larger files use `offset: 1, limit: 100` (lines), then follow
`nextOffset`. Inspect the target and existing edits first:

```javascript
const path = "README.md"
const before = cant().files.read({path})
before.text.slice(0, 500)
```

For an approved change, use unique, non-overlapping literal anchors:

```javascript
cant().files.edit({path, expectedSha256: before.sha256,
  edits: [{oldText: "## Example", newText: "## Usage"}]})
```

Re-read and reconcile on a mismatch. `files.write` creates a new file only;
`files.replace` requires complete read coverage and `expectedSha256`.

## Commands

Use literal argv, not a shell string. With `capture: true`, keep the result
and page any output artifact by **artifact ID**:

```javascript
const diff = cant().system.exec({command: "git", args: ["diff", "--stat"], capture: true});
[diff.exitCode, diff.timedOut, diff.stderr, diff.stdoutArtifact]
```

If present, `cant().output.lines({id: diff.stdoutArtifact.id, limit: 40})`
returns numbered lines. Use `output.search` with `literal` for focused reads.
See [jobs](jobs.md) for longer work.
