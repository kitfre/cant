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

## Request JSON over a Unix socket

Use only a trusted, authorized filesystem socket, never the Cant daemon. Paths
can be absolute or relative to the working directory. The host must allow
`unix.request`, `system.exec` and `http.request`.

```javascript
cant().unix.request({path: "demo.sock", value: {op: "status"},
  timeoutMs: 1000, maxBytes: 4096})
```

Pass a value, not pre-encoded text. Cant sends one compact JSON line and
returns the decoded JSON value of the first LF-terminated reply line.
Object keys keep their exact spelling; JSON null is `null`.

Optional integer limits: `timeoutMs` covers the whole call (default 5000 ms,
range 1–30000); `maxBytes` applies separately to each direction, excluding
LF (default 262144, range 1–262144). Cant never retries. If a timeout follows
a write, the peer may have acted. Check before repeating the request.
