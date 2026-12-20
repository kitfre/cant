# Processes and bounded output in Steel

Prefer literal argv: `system/exec` for an executable, `system/pipeline` for shell-free streaming between steps, and [scripts/run](scripts.md) when an executable script or inline source is the payload. Describe unfamiliar signatures first.

```scheme
(define reply (system/exec "git" '("status" "--short")
                 #:max-output-bytes 4096))
(if (and (get reply 'ok) (not (get reply 'stdoutTruncated)))
    (obj (status (get reply 'stdout)))
    reply)
```

Arguments are literal: shell syntax in argv is not evaluated.

For an owned pooled cwd (including subdirectories), Cant supervises `system/exec`, `scripts/run`, every pipeline step and background processes until group exit. Do not daemonize children. Auto sccache respects forwarded and per-call `RUSTC_WRAPPER` overrides, including `""`. See [pooled workspaces](channels.md#pooled-workspaces).

## Shell-free pipelines

```scheme
(system/pipeline
  (list
    (system/exec-step "git" '("ls-files"))
    (system/exec-step "wc" '("-l")))
  #:timeout-seconds 60)
```

`system/exec-step` takes a command and optional argv; `system/script-step` takes a script
descriptor and optional argv. Both accept `#:cwd` and `#:env` and only build data.
Use `scripts/file` or `scripts/inline` for a script step's descriptor. Execution happens
only at `system/pipeline`.

## Reading results

For `system/exec` and `scripts/run`, inspect `ok`, `exitCode`, and `timedOut`. Check `stdoutTruncated` and `stderrTruncated` before parsing bounded output. For a pipeline, `stdout` is the final stream; `steps` contains each step's exit code and diagnostics.

Process capabilities run on the host with your user permissions, not inside the Steel runner. For long-running commands see [Jobs](jobs.md).

## Keep logs for follow-up searches

`#:capture #t` on `system/exec` or `scripts/run` opts into separate workspace-local stdout/stderr artifacts, independent of the inline preview. Check `ok` first; failed commands can still have useful logs.

```scheme
(define build (system/exec "cargo" '("test") #:capture #t))
(define log-id (get-in build '(stdoutArtifact id)))
(output/search log-id "FAILED" #:limit 10)
(output/lines log-id #:offset 30 #:limit 15)
(get (output/tail log-id #:max-bytes 2048) 'text)
```

Use `stderrArtifact` for diagnostics. Each descriptor has `id`, `bytes`, `retainedBytes`, `truncated`. Inspect artifact truncation **and** page truncation. The newest 4 MiB per stream are retained; line numbers are one-based within the retained suffix. `output/search` is literal. Follow `nextOffset` until null for line pages; long lines can themselves be truncated. FIFO eviction after 32 streams or 16 MiB per workspace. IDs expire on generation loss, reset, close or daemon exit. No filesystem paths or automatic process replay.
