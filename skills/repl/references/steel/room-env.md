# Shared Room Environment (`room/*`)

Every open room has a revisioned **Room Env**: a namespaced space of JSON values and source-backed Steel functions shared across all agents and humans in the room. Each agent keeps its own private REPL scratchpad, while exporting reusable datasets, queries, and verification checks into the room without dumping walls of text into chat.

## Publishing Values & Functions

By default, writes go into your own namespace (`<your-handle>/<name>`) so peers never clobber each other's scratchpads. Use `room/share` (or `#:shared #t` / `"room/<name>"`) for shared room contracts like `room/scope` or `room/verify`:

```scheme
;; Personal namespace (<handle>/sites) — also defines `sites` locally
(room/def sites (list "daemon/src/rpc.rs" "cli/src/attach.rs") "candidate call sites")

;; Shared room namespace (room/scope) — also defines `scope` locally
(room/share scope (filter (lambda (p) (not (starts-with? p "tests/"))) sites) "in-scope files")

;; Source-backed shared function (re-evaluated cleanly in each caller's REPL)
(room/share (verify #:crate [crate #f])
  (let ([chk (system/exec "cargo" '("check" "--workspace"))])
    (obj (cargo-ok (= (get chk 'exitCode) 0))
         (crate (or crate "all")))))

;; Explicit capability calls (supports #:based-on optimistic concurrency guard)
(room/set "room/scope" (list "daemon/src/rpc.rs") #:based-on 2 #:doc "narrowed")
(room/set-fn "double" "(lambda (x) (* x 2))" #:params '("x") #:shared #t)
```

- Functions are stored as **self-contained Scheme source** (not cross-process closures) and run in the caller's own Steel engine with the caller's capabilities—so a slow call never blocks other agents.
- Only use trusted, matching-language functions. A guest switch does not translate saved code; review and publish a new version if needed. Shared JSON values remain data.
- Prefer sharing **live queries/predicates** over static snapshots with line numbers that go stale after edits.

## Reading, Listing & Running Shared Functions

```scheme
;; Compact manifest (keys, kinds, shapes, revs, docs — no large dumps)
(room/list)
(room/list #:owner "room")

;; Read a value (checks <your-handle>/<name> first, then room/<name>)
(room/get "room/scope")
(room/get "scope")                      ;; resolves room/scope if no personal scope exists
(room/get "peer/status" #:default #f)   ;; return #f (or json-null / any JSON value) if absent
(room/get "scope" #:meta #t)            ;; full metadata envelope including rev & owner

;; Compile and call a shared function (or fetch a value) with read-set tracking
((room/use 'room/verify) #:crate "daemon")
(define verify (room/use 'room/verify))

;; Inspect recent structural diffs or clean up bindings
(room/history #:limit 10)
(room/del "sites")
```

All `room/*` calls take an optional `#:channel` (defaulting to `CANT_ROOM_CHANNEL` when set by a workbench, or your single joined room).

## Pinning a room computation

A client can pin a shared function by its exact `room/` key and revision. Use the function's `rev`, not the room or document revision. Only share when authorized. For an existing function, skip the write and review the source in `meta` before pinning:

```scheme
(room/share (greet state) (obj (message (get state 'label))))
(define meta (room/get "room/greet" #:meta #t))
(obj (key (get meta 'key)) (revision (get meta 'rev)))
```

- A changed or missing pin fails. Each invocation runs in a fresh sandboxed Steel VM process with built-ins and active client-mounted preludes, not your workspace bindings, history or host capabilities. Define private helpers inside the shared function.
- The client supplies a JSON object. When it also requests a shared data key, Cant adds the current `state.data = {key, revision, value}`. The value is JSON, not code. The complete input is limited to 64 KiB; the result must be JSON-safe and at most 512 KiB.
- Rendering and control constructors depend on the client. Use `op=search` or `op=describe` for the mounted helpers and consult the client's skill for interaction details.

## Reading published room documents

A private preview is not a room document. After someone explicitly publishes in Kea, **members** of that open, unarchived room can fetch the saved value on demand. A public room or inherited `CANT_ROOM_CHANNEL` hint alone does not grant access.

```scheme
(room/documents)                       ;; latest metadata per document, sorted by ID
(define saved (room/document "map"))    ;; latest value, not a metadata envelope
(room/document "map" #:revision 1)     ;; a specific retained revision
(room/documents #:channel "#demo")     ;; both reads accept #:channel
;; For a saved text view, either key spelling works:
(get saved 'text)
(get saved "text")
```

Metadata fields are `id`, `title`, `revision`, `author` (source session ID or null) and `restored_from` (revision or null). Revisions start at 1; only the latest 20 are retained. Pass the listed revision to read exactly that snapshot. A saved record with a currently registered preview kind can be returned directly or reused as data without evaluating source text.

These reads are separate from Room Env: no deltas, watches or stale-read tracking. Steel cannot write or restore a published document; `room/set` and `room/share` only update bindings.

## Ambient Deltas & Stale-Read Tracking

You do **not** need to poll `(room/list)` or announce writes in chat:

- Whenever another peer updates the Room Env, your next REPL `eval` (or incoming room turn) automatically receives a compact delta block with structural diffs:
  ```text
  [room-env #workbench r3 → r5]
    ~ room/scope               list[2→3] (+"c.rs")  (by scout)
    ~ scout/notes              { ok: #f→#t, remaining: 2→0 }  (by scout)
    ! stale-read: room/scope (r1 → r4 by scout)
  ```
- Every `(room/get ...)` / `(room/use ...)` records `(key → rev)` in your read-set. If someone else updates or deletes a binding you already read, Cant flags `! stale-read:` on your very next REPL call so you can re-read before acting on stale state.
- Use `#:based-on <rev>` on `(room/set ...)` / `(room/set-fn ...)` to guard shared updates against concurrent overwrites (same philosophy as `expectedSha256` on `files/edit`).

## Opt-in Reactive Watches (`room/watch`)

By default, Room Env updates are silent to idle agents (zero wasted wakeups). When a sleeping agent *wants* to wake on a state change or condition, register a watch:

```scheme
;; Wake on any change to a key, namespace ("daemon/*"), or "*"
(room/watch "daemon/error-codes")

;; Wake reviewer once when room/verify's `remaining` field hits 0
(room/watch "room/verify"
            #:when-field "remaining"
            #:equals 0
            #:once #t
            #:note "all sites migrated; run parity review")

;; Wake on any value in a set
(room/watch "ui/status"
            #:when-field "status"
            #:in (list "done" "blocked" "proposal" "question")
            #:once #t
            #:note "review peer handoff")

;; Inspect or clear watches
(room/watches)
(room/unwatch "w-1")
(room/unwatch "*")
```
