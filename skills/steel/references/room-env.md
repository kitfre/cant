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

## Pinning a Kea compute button

Use `#:compute` when a button needs to generate a new screen rather than adjust a meter or switch variants. Share a self-contained, one-argument function **only when authorized**. This example writes `room/brew`:

```scheme
(room/share (brew state)
  (let ([cups (get (get state 'meters) 'cups)])
    (view/column
      (view/progress "Cups" (min 8 (+ cups 1)) 8 #:id "cups")
      (view/button "Brew" #:id "brew" #:compute (get state 'binding)))))
```

To use an existing function, skip the write. Read `(define meta (room/get "room/brew" #:meta #t))` and inspect `meta` to confirm `kind` is `"fn"` and the source is the intended version. Pin that same record's `key` and `rev` (also returned by a successful share), **not** the current room revision or a document revision:

```scheme
(define pin (view/binding (get meta 'key) (get meta 'rev)))
(view/column
  (view/progress "Cups" 0 8 #:id "cups")
  (view/button "Brew" #:id "brew" #:compute pin))
```

- `view/binding` returns just `{key, revision}`, not a view. Use a literal `room/` prefix plus 1–64 ASCII letters, digits, `_` or `-`, and an exact integer revision from 1 to 9007199254740991. Never embed source or pass the metadata envelope. A compute button needs an ID and cannot also ask, adjust or navigate.
- Only explicit activation runs the pinned function. If it changes or disappears, review and repin deliberately. Unlike `room/use`, computation runs in a fresh Linux sandbox without host tools, Room Env reads, or REPL bindings. It fails closed on unsupported hosts and does not publish the result.
- Kea passes one active-screen record (≤64 KiB): `screen` (variant ID or null), `control` (button ID), `meters` and `toggles` (current named values, including defaults), `selected` (dataset IDs to row keys), and `binding`. Return one complete view (≤256 KiB) with the next values. Reuse `(get state 'binding)` directly to keep the same pin.

### Reusing a function with current room data

Pin the **code**, name the **input**. For example, suppose `room/recipes` and `room/drinks` each hold a JSON array of rows like `[{"name":"Mint tea"}]`. One function can display either list. The following **writes** `room/show-list` and requires authorization:

```scheme
(room/share (show-list state)
  (let ([input-data (get state 'data)])
    (view/column
      (view/table (get input-data 'value) #:columns '(name))
      (view/button "Refresh" #:id "refresh" #:compute (get state 'binding)
                   #:data (get input-data 'key)))))
```

Inspect `(define meta (room/get "room/show-list" #:meta #t))` as above, then use an ordinary local function to build both buttons. No helper registration is needed:

```scheme
(define pin (view/binding (get meta 'key) (get meta 'rev)))
(define (list-button label id key)
  (view/button label #:id id #:compute pin #:data key))
(view/column
  (list-button "Recipes" "recipes" "room/recipes")
  (list-button "Drinks" "drinks" "room/drinks"))
```

`list-button` runs in your REPL to construct records. It is **not** captured by `show-list`; put any helper needed at activation inside the shared function. Each activation of **Refresh** keeps the function pin and asks for the current value of the same key.

- `#:data` is optional and only valid with `#:compute`. Use a different key from the function, with the same strict `room/` syntax. No aliases, personal bindings, functions as data, documents or other rooms.
- Constructing or displaying a button reads nothing. On explicit activation, Cant checks access to the open room and resolves the pinned function and current shared value together. A missing or invalid input fails; it never falls back to running without data.
- Only Cant adds `state.data = {key, revision, value}`. `value` is JSON (even null), not source to evaluate. The 64 KiB compact JSON limit includes this entire record. Without `#:data`, the field is absent. The sandbox cannot query the room or call host tools.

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

Metadata fields are `id`, `title`, `revision`, `author` (source session ID or null) and `restored_from` (revision or null). Revisions start at 1; only the latest 20 are retained. Pass the listed revision to read exactly that snapshot. A saved `kea.view/v1` record can be returned directly as a view or reused as data without evaluating source text.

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
