# Repository files in Steel

Prefer structured file capabilities to shell commands for reading, searching, and editing text. Discover unfamiliar signatures with `(capabilities/describe 'files/read)`; native option keywords are kebab-case while result fields retain exact schema keys.

## Browse without shell pipelines

Use the short views when their corresponding `files/*` capabilities are enabled. They work directly in `parallel-calls`, keep input order, and display compactly both as results and with `print`. `op=describe` accepts `grep`, `excerpt` and `ls`.

```scheme
(define hits (grep "struct|enum" "src" "tests" #:glob "*.rs" #:context 2 #:limit 40))
(print hits)
(frequencies (pluck 'path hits))
```

- **`grep` instead of `rg -n … | head`** — ripgrep regex search with optional paths (default `.`; up to 16), `#:literal #t`, `#:ignore-case #t`, `#:glob`, and one global `#:limit` (default 200). Pass tricky regexes via `(grep (input 'pattern) "src")`. Each matching line yields one record: `path`, `line`, `column` (1-based characters), `text`, `limitReached`. No hits is `()`. `#:context` (0–20) adds `before`/`after` lists without counting them as hits; the preview merges overlaps (`│` hit, `·` context). Search skips binary, non-UTF-8 and >2 MiB files, clips long lines to 2,000 bytes and honors ignore files on directory walks. A limit notice means refine the query; paging cannot recover omitted hits. For the raw `{matches, limitReached}` record use `(files/grep pattern #:paths '("src" "tests"))`.
- **`excerpt` instead of `sed -n '20,60p'`** — `(excerpt "src/lib.rs" 20 60)` returns a `files/read` chunk with `path` and `requestedEnd`. Line numbers are 1-based and inclusive (up to 2,000 lines); numbering is display only. Use `get` with `'text` for exact content. Check `endLine` and `nextOffset` if the byte cap cuts the range short. Steel's `slice` operates on lists.
- **`ls` instead of a directory command** — `(ls)` or `(ls "src" #:depth 2 #:kind "files")` accepts `files/list` options and returns `path`, `entries`, `limitReached`. Use `(pluck 'path (get (ls "src") 'entries))` for paths.

## Search, batch, and read

Use `files/grep` (with optional `#:count-only #t` for per-file counts), `files/stats` (for text file, line, byte, and binary-file totals), and `files/list` for raw records, and `files/find` to discover paths by glob. Check `limitReached` before treating search results as exhaustive. Use `files/find-many` for several patterns sharing a root and `files/read-many` for bounded sets of small files; describe their live limits first. `map` does not make separate reads concurrent.

```scheme
(define files (files/read-many '("adapters/pi/package.json" "adapters/antigravity/plugin.json")))
(map (lambda (file)
       (obj (path (get file 'path))
            (value (json-parse (get file 'text)))))
     files)
```

`files/read` returns `.text` as the exact `text` field, plus coverage and version metadata, not a plain string. A whole-file read fails instead of truncating above its cap. `files/read-many` preserves path order, returns complete read metadata per file, and fails the whole batch if any file is unreadable or oversized. Successful batch reads establish coverage for guarded replacements.

For a large file, request chunks with `#:offset` and `#:limit`, follow `nextOffset` until absent, and verify the same `sha256` across every chunk. `complete` describes this read; `coverageComplete` tracks accumulated current-version coverage. Don't replace a file based on a partial or mixed-version read.

## Mutations and literal source

Choose the narrowest operation:

- `files/edit` applies unique, non-overlapping exact edits; a blanket whole-file read is not required. Include `#:expected-sha256` when the current version is known.
- `files/write` is create-only and fails if the path exists.
- `files/replace` requires complete current-version read coverage and a matching `#:expected-sha256`.

Supply long or syntax-sensitive content through top-level `inputs`, not embedded Scheme strings:

```scheme
(files/edit (input 'path)
  (list (replace-text (input 'old) (input 'new))))
```

`replace-text` constructs the existing exact edit record; it does not weaken matching or version checks. It already means replace **once**. `insert-before` and `insert-after` keep their anchor; `replace-between` replaces only the interior of two ordered, unique literal anchors. All edits resolve against the same original text and apply together or fail.

```scheme
(files/edit (input 'path)
  (list (insert-before (input 'anchor) (input 'block))
        (replace-between "/* begin */" "/* end */" (input 'body)))
  #:expected-sha256 (input 'sha256))
```

For hand-written blocks, Steel also supports raw multiline here strings. The first exact occurrence of the delimiter ends the literal **even mid-line**. Pick an absent, nonempty delimiter. A newline before the closing marker is retained. Prefer `inputs` for arbitrary data.

```scheme
(define literal #<<END_BLOCK
"quoted" \s+\d
END_BLOCK)
```

```scheme
(files/write (input 'path) (input 'content))
```

For a full replacement, first read and inspect the current file, then use its version hash with the authored replacement:

```scheme
(files/replace (input 'path) (input 'content)
  #:expected-sha256 (input 'sha256))
```

Keep parsing, filtering, and projection in Scheme and return compact evidence rather than full documents. See [Language and values](language.md) for exact fields, `let-fields`, and JSON-safe results.
