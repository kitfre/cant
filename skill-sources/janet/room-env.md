# Room bindings in Janet

Use [channels](channels.md) for messages and bindings for the latest agreed
state. A namespace scopes writes, not visibility. Keep secrets out of both.

## Inspect the contract without a room

```janet
(doc room/put)
```

A write receipt has keyword fields like `:rev`. A `room/get` result, even with
`:meta true`, uses exact JSON string keys. Try a local stand-in:

```janet
(let [row {"rev" 7 "value" {"buildID" "A7"}}]
  [(get row "rev") (get-in row ["value" "buildID"])])
```

## Publish only in an authorized room

The rest are separate actions. Pass the confirmed room ID as literal input
`channel` each time. Use `(room/list :channel (get inputs "channel"))` to find
keys and shapes. Bare reads try your namespace before `room/`; bare writes use
your handle. Write only in your namespace or to approved shared `room/` keys.

Create only if absent. Omitting `:based-on` allows an unconditional overwrite.

```janet
(room/put "room/review" {"phase" "draft"}
          :channel (get inputs "channel") :based-on 0)
```

For an update, check the old value and compare against the **binding** revision,
not the room revision. A put replaces the whole value.

```janet
(let [ch (get inputs "channel")
      row (room/get "room/review" :channel ch :meta true)]
  (if (= (get row "value") {"phase" "draft"})
    (protect (room/put "room/review" {"phase" "ready"}
                       :channel ch :based-on (get row "rev")))
    :review-changes))
```

`protect` returns `[ok receipt-or-error]`. On failure inspect `:name`.
`"RoomRevisionConflict"` means the comparison failed before writing. Re-read,
reconcile and decide whether a new write is appropriate. Review stale-read
warnings the same way. Never retry an ambiguous failure or drop the guard.
`room/delete` has no revision guard; don't use it to resolve conflicts.

Missing keys raise `RoomEnvError` unless you pass `:default`. For public-only
reads add `:public-only true` and pass the exact ID of an accessible, open,
unarchived public room. A default cannot bypass that check.

Publish only reviewed, self-contained function source. The backticks delimit a
string, not a captured closure. Reading doesn't execute it. Functions from a
different guest can't be read as Janet functions.

```janet
(room/publish-fn "room/phase" `(fn [row] (get row "phase"))`
                 :channel (get inputs "channel") :based-on 0)
```

## Watch a future handoff

If another session's change should wake your managed session, register a narrow
watch in an authorized open, unarchived room. Your own writes don't trigger it.

```janet
(get (room/watch "room/review" :channel (get inputs "channel")
                 :when-field "phase" :equals "ready" :once true)
     :watch-id)
```

Save the watch ID. Read once after registering to catch a change during setup;
a watch isn't a current-state check. Repeating matches may coalesce. Re-read
on wake. Remove unneeded watches individually with
`(room/unwatch (get inputs "watch") :channel (get inputs "channel"))`.
