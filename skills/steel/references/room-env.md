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
- Prefer sharing **live queries/predicates** over static snapshots with line numbers that go stale after edits.

## Reading, Listing & Running Shared Functions

```scheme
;; Compact manifest (keys, kinds, shapes, revs, docs — no large dumps)
(room/list)
(room/list #:owner "room")

;; Read a value (checks <your-handle>/<name> first, then room/<name>)
(room/get "room/scope")
(room/get "scope")          ;; resolves room/scope if no personal scope exists
(room/get "scope" #:meta #t) ;; full metadata envelope including rev & owner

;; Compile and call a shared function (or fetch a value) with read-set tracking
((room/use 'room/verify) #:crate "daemon")
(define verify (room/use 'room/verify))

;; Inspect recent structural diffs or clean up bindings
(room/history #:limit 10)
(room/del "sites")
```

All `room/*` calls take an optional `#:channel` (defaulting to `CANT_ROOM_CHANNEL` when set by a workbench, or your single joined room).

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

;; Wake on any value in a set (or use the steward/watch-peer! shorthand for peer status handoffs)
(room/watch "ui/status"
            #:when-field "status"
            #:in (list "done" "blocked" "proposal" "question")
            #:once #t
            #:note "review peer handoff")
(steward/watch-peer! "ui/status" "review peer handoff")

;; Inspect or clear watches
(room/watches)
(room/unwatch "w-1")
(room/unwatch "*")
```
