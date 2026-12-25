# Jobs and results

Start an approved long command with literal argv. Keep the receipt, not a tool:

```javascript
const build = cant().background.start({script: "cargo", args: ["test", "--workspace"]})
build.id
```

Prefer completion notifications to polling. `cant().jobs.list({activeOnly: true})`
lists your active jobs; `cant().jobs.tail({id: build.id})` is non-destructive.
`cant().background.output({id: build.id})` advances the read cursor. Check
`status`, `exitCode` and `truncated` before reporting success. Cancel only your
own unwanted work with `cant().jobs.cancel({id: build.id})`.

## One-shot workers

Only if authorized and `agents.start` is enabled, choose a configured worker
driver explicitly. Interactive Pi is not a one-shot driver on a durable host.
For example, with an available Codex worker:

```javascript
const review = cant().agents.start({driver: "codex", task: "Review parser tests without editing files."})
review.id
```

Read `cant().agents.result({id: review.id})` after completion for `status`,
`text`, structured `data` or an `error`. Use [interactive sessions](channels.md)
for ongoing collaboration.
