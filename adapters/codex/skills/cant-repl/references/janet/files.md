# Files and commands in Janet

## Read by line

Use workspace-relative paths. For UTF-8 text, `:offset` is a one-based line number and `:limit` is a line count (1–2000). Start small:

```janet
(let [page (files/read "README.md" :limit 1)]
  [(get page :text) (get page :complete) (get page :next-offset)])
```

If `:next-offset` is present, use its value as the next `:offset`. A chunk can stop early at 128 KiB. `:complete` describes this read; `:coverage-complete` tracks cumulative coverage for this file digest. Check `:sha256` across pages. If it changes, start the review over. Omitting both options requests the whole file (up to 256 KiB).

## Find the relevant lines

```janet
(let [hits (files/grep "# Build" :literal true :path "README.md" :limit 5)]
  [(get-in hits [:matches 0 :line]) (get hits :limit-reached)])
```

Use `:ignore-case true` for case-insensitive matching. Pass `:count-only true` (without `:context`) for exact per-file hit counts sorted by descending count then path (`:counts`, `:total-matches`, `:limit-reached`). Use `(files/stats "src")` (or `:paths [...]`) to count text files, lines, bytes and skipped binary files while respecting `.gitignore`. Narrow the search if it hits the limit. Read around a match before editing; matching lines may be clipped.

## Edit only with approval

**Mutation example.** For a small file, save the read with `(def reviewed (files/read "README.md"))`. Review the text and its digest together. Only then, if authorized, apply the change in the same workspace:

```janet
(files/edit "README.md"
  [{"oldText" "# Build" "newText" "# Build and test"}]
  :expected-sha256 (get reviewed :sha256))
```

Each literal anchor must be unique and edits must not overlap. The edit objects are JSON: keep the quoted keys. On a conflict, re-read and review the new version; don't just substitute a new digest. `files/write` creates only. `files/replace` needs complete read coverage and the matching digest.

## Run an approved command

**Command example.** `system/run` takes one nonempty argv sequence, not a shell string. Check the program and arguments before running it.

```janet
(let [r (system/run ["wc" "-l" "README.md"]
          :timeout-seconds 5 :max-output-bytes 1024)]
  [(get r :ok) (get r :stdout) (get r :stdout-truncated)])
```

The byte limit bounds the preview, not what a command can produce or write. Check `:exit-code`, `:timed-out` and stderr on failure. Avoid sensitive output; full streams may spill to files.
