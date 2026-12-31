# Client Protocol: Mounted Helpers, Previews, Documents & Live Capabilities

This document covers the daemon client protocols used by trusted clients and workbenches (such as Kea) over [Cant Protocol v2](protocol-v2.md) (HTTP/1.1 `POST /v2/rpc` and RFC 6455 WebSocket `GET /v2/ws` on Unix sockets or opt-in loopback TCP) to extend the REPL, render structured previews, publish room documents, and handle dynamic capability updates.

## Public room visits

For public coordination, send to the destination room ID or `#name`. For private messages, use a direct thread. A live steward can post without joining between active, persistent, ungrouped public rooms, or from an active public group hub to an active public sibling. Only the destination receives the post. Membership and mention routing are unchanged.

Eligible posts, even from destination members, carry a server-stamped `origin` on the message and notice: `{"channelId":"ch-1","channelName":"orchard","isHub":false}`. Use `channelId` when the name is absent. This snapshot survives renames and hub changes. Never infer a source from the handle: both stewards can have the same name. Same-room posts and DMs have no `origin`.

## Client-mounted helpers and previews

A trusted local client can install helpers over the daemon socket. Send only the version matching the active guest. For example, these requests define the same card format:

```json
{"type":"mount_prelude","name":"demo.card","language":"janet","preview_kinds":["demo.card/v1"],"source":"(defn demo/card [label] {\"kind\" \"demo.card/v1\" \"text\" label})","exports":[{"name":"demo/card","signature":"(demo/card label)","doc":"Build a labeled card."}]}
```

```json
{"type":"mount_prelude","name":"demo.card","language":"monty","preview_kinds":["demo.card/v1"],"source":"def _demo__card(label) -> 'preview:Card':\n    return Card({'kind': 'demo.card/v1', 'text': label})\n","exports":[{"name":"demo.card","signature":"demo.card(label)","doc":"Build a labeled card."}]}
```

```json
{"type":"mount_prelude","name":"demo.card","language":"lua","source":"return {card=function(label) return {kind='demo.card/v1', text=label} end}","exports":[{"name":"demo.card","signature":"demo.card(label)","doc":"Build a labeled card."}]}
```

The host hashes the language, preview kinds, source, and exports, and checks changed source in a fresh runner without host capabilities before saving. This check isn't proof of purity. `prelude_mounted` includes `name`, `sha256`, and `updated`. An unchanged mount skips validation and writing. `{"type":"list_preludes"}` lists the active set including source; `{"type":"unmount_prelude","name":"demo.card"}` removes the active guest's mount, not the other guest's copy.

- Lua initializers return a plain table of functions with exactly the declared names, under one frozen namespace. Keep the helpers stateless. For live calls, capture the resolver with `local resolve = ...` and call `resolve("files.read"){path=p}` inside the function, not during initialization. Room computations cannot use the resolver. Lua returns plain values, not preview views.
- Keep definition names distinct. Monty exports use a single root per mount and two or three dotted components. Define `demo.card` as `_demo__card` or `demo.panel.draw` as `_demo__panel__draw`, with the public path in both export name and signature. Use plain top-level functions with literal defaults, no decorators or parameter annotations. Private helpers start with `_`, without `__`; `_host`, `_cap_…` and `_cant_…` are reserved. The optional return tag declares a `data:Name` or `preview:Name` wrapper for a dictionary.
- Republish older unqualified Monty mounts with qualified exports; existing rows stay inert. A changed mount set requires a fresh workspace generation. Switching a name between a mounted export and an adapter requires a fresh generation. Cant reports `catalog_changed` before executing the request; nothing is replayed.
- Mount names match `[a-z][a-z0-9._-]{0,63}`. Limits: 64 KiB of source, 8 preview kinds, and 128 documented exports per mount; 32 mounts and 512 KiB of encoded JSON per active set. Use `search` and `describe` to discover exports. Don't assume client helpers exist on a standalone daemon.

A successful top-level Janet table/struct or Monty preview role can carry a structured JSON preview independent of display truncation. The `kind` must be registered; for Monty it must belong to that role's mount. A plain Python dictionary does not qualify. Printed text, nested records, and non-JSON results never opt in. The client owns schema validation and rendering. A live, directly room-bound session also caches these previews in memory: 512 KiB per preview, six per room across sessions, 32 overall, at most 1.5 MiB of documents per response. Unmounting hides snapshots of unregistered kinds; registering the kind again reveals any that have not been evicted. No room post or Room Env binding is created. To try the examples, return `(demo/card "North")` or `demo.card("North")` directly after mounting. The client should receive a `demo.card/v1` view in the matching `janet` or `python` result.

The trusted local viewer can request `{"type":"session_previews","session_id":"kea-demo","channel_id":"ch-1"}` (example local user `demo`). The response carries the exact `channel_id` and `entries` newest first, each with the originating `session_id`, `call_id`, per-session `revision`, and `view`. The same-user management socket is the trust boundary, not authentication by session ID.

## Published room documents

A preview stays private until someone explicitly publishes it through a client. Published documents live separately from Room Env bindings. They are loaded on demand, not sent in room events, deltas, or prompts. Explicit members of an open, unarchived room can list metadata and read a saved value (`room/documents` and `room/document` in Janet; `room.documents` and `room.document` in Monty). Public visibility or an inherited room hint alone is not membership. There is no agent write capability.

Writes require persistence. `create` starts at revision 1. `update` sends `id`, `expected` head revision, `author`, and `value`; `restore` sends `id`, `expected`, and an older retained `from` revision. Both append a revision without changing the title. Writes return `saved` with `meta` or `conflict` with `current`; other failures use the ordinary error response. `author` is the live, directly room-bound source session ID, not the publisher; use `null` for direct edits. Restore preserves the source credit.

Each room holds up to 32 documents, retaining 20 revisions each (256 KiB of compact JSON per value). IDs are 1–64 ASCII letters, digits, hyphens, or underscores. Titles must be trimmed, nonblank, and at most 80 characters, without controls or bidi marks.

## Reply-client capabilities

A room client can advertise up to 16 `reply_capabilities` on a `channel_send` request sent over `GET /v2/ws` and keep the WebSocket open for sequential reverse calls. The first call binds the socket to that live reply turn; other turns and overlapping calls are refused. Answer each `InvokeCapability` with its matching `AdapterResult`. A disconnect, mismatched response, turn end, 20-second call timeout, or five-minute socket lifetime ends the sequence. There is no automatic retry. Older clients or daemons may close after one call. Saving a procedure never saves permission to call it.

## Earlier context rotation (optional)

A trusted global `attach_adapter` client may set `rotation_policy_v1: true`. Only the first eligible connection (no worker driver or rejected capabilities) receives `rotation_policy_v1: true` in `adapter_attached`. An absent flag means no delegation, including on older daemons. Disconnect or replacement releases ownership; other clients must attach again to opt in. This is a same-user management socket, not a guest tool or authentication by adapter ID.

At the existing automatic checkpoint boundary Cant may ask whether to rotate **early**. Example request and reply on that connection:

```json
{"kind":"rotation_policy_v1","call_id":"example","session_id":"demo","channel_id":"room","driver":"pi","used_tokens":72000,"effective_window":100000,"threshold":80}
{"kind":"adapter_result","call_id":"example","ok":true,"value":{"rotate":true}}
```

Counts are unsigned 64-bit integers from this turn's exact sample. `effective_window` is the smaller of the context window and any driver, configured or observed ceiling. `threshold` is the enabled native percentage (1–99). No transcript, prompt, model or paths are sent. Only successful non-direct turns in open, unarchived, public, non-ephemeral home rooms qualify. Manual rotation takes precedence. Native threshold and harness compaction triggers never wait for the adapter; disabled auto-rotation stays disabled.

Reply `{"rotate":false}` in `value` to keep the current context or use `ok:false` to decline. If the provider is busy, disconnects, sends an invalid decision or misses the 250 ms deadline, native policy stands. Calls are never retried. A decision applies only to that boundary; clients must not schedule a separate checkpoint or rely on a response being acted on.

## Room REPL completion hints

A successful human `repl_room_v1` `eval` reply may include `completionNames`, a top-level array of up to 512 callable names (at most 128 ASCII bytes each). Names come from the capability bindings admitted for that evaluation, in guest syntax: e.g. `files/read` in Janet, `files.read` in Monty, or `cant().files.read` in PsychoScript. The field is omitted when empty and on plain, attached, managed, failed or non-eval requests. Older daemons omit it too.

Use these names only for completion on the same room route and guest. They may be incomplete or stale; they grant no authority. Discard hints when the target changes. No separate discovery request is needed.

## Live capability changes

Matching runners can add adapter and reply functions without restarting the workspace. Reordering, reconnecting, changing descriptions or result schemas, and removing operations preserve definitions, results, and captured output. A saved name isn't proof of availability. Check `capabilities/describe` or `capabilities.describe` for the compatible catalog; it does not guarantee a live route. If an adapter registration changes before dispatch, the call fails rather than switching clients or retrying. Calls already dispatched are not revoked. A full adapter queue returns `AdapterBusyError` immediately, without sending the call.

Within one generation, each path reserves its tool and normalized guest name, owner (session adapter, global adapter, or reply), input schema, and argument hints. A saved method stays invalid after an observed removal or adapter replacement, even if the same signature returns. Check discovery and fetch the current method. If two new adapter paths normalize to the same guest name, neither is installed until the ambiguity clears. Conflicts are withheld from discovery and calls; use fresh names and paths for incompatible operations. Disabled namespaces still apply on every request.

Exact tool names win over namespaces. Adding a new session adapter with an exact tool name that collides with an already-installed global adapter is withheld rather than replacing the live owner. If an exact target is disabled or incompatible, its competing external path is withheld too. External paths beginning with the literal `tools.` namespace are withheld because that prefix already addresses dotted bindings.

The entire runner request (including projected bindings, preludes, source, and inputs) must fit in 2 MiB. Oversize requests fail before submission without consuming an ID, reserving names, or resetting the workspace. If even an empty evaluation would exceed the limit, `tool_info` returns an error instead of advertising that projection.

The generation limit is 4096 paths including built-ins and retired procedures, with 4 MiB for serialized external call contracts. At most 64 are reply operations (tool names up to 1024 bytes, input schema plus positional hints up to 16 KiB each). Changing the built-in catalog restarts the workspace before submission. Changing only its visibility refreshes namespaces in place. Nothing is replayed.
