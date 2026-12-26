# Cant Protocol v2 — Unified HTTP/1.1 + WebSocket Control Plane

Cant Protocol v2 replaces the legacy raw newline-delimited JSON (NDJSON) Unix-socket protocol with a single **HTTP/1.1 + RFC 6455 WebSocket** protocol served identically over:

1. **Local Unix domain socket** (default, `/run/user/<uid>/cant.sock` or `--socket` / `CANT_SOCKET`, mode `0600` owner-only)
2. **Opt-in TCP loopback listener** (`http.listen = "127.0.0.1:7420"` in `config.json`, `CANT_HTTP_LISTEN`, or `cant daemon --listen 127.0.0.1:7420`) for remote access via **Tailscale Serve**, WireGuard, or SSH port forwarding (e.g., phone apps, mobile web/PWAs, or remote Blood Kea clients)

This is a **hard cutover** with **no v1 NDJSON shims or backwards-compatibility layer**. Every Cant client (CLI, MCP bridge, hooks, Pi adapter, Blood Kea, mobile/web apps) speaks v2 directly.

---

## Design goals

1. **One transport, two listeners:** Identical HTTP/1.1 + WebSocket router on UDS and TCP. No translation bridge, no duplicated framing.
2. **Lossless reconnect via sequenced event cursor:** Every durable state-change event gets a monotonic `u64` sequence number scoped to a daemon `epoch`. Clients waking from sleep (mobile or terminal) reconnect with `since` + `epoch` and either receive exact missed deltas or an explicit `resync_required` signal before live tailing begins — eliminating initial-fetch vs. subscribe races.
3. **Safe retries via idempotency keys:** Mutating RPCs accept `Idempotency-Key` (HTTP header on `/v2/rpc`, `idempotency_key` field on `/v2/ws` requests) so flaky mobile/network retries never duplicate messages, prompts, or permission decisions.
4. **Multiplexed WebSocket:** One persistent WebSocket connection supports sequenced event sync, multiplexed `request`/`response` calls, and bidirectional daemon→client adapter callbacks (`attach_adapter`, `adapter_call`, `rotation_policy_v1`, `adapter_result`).
5. **Local-first safety:** UDS remains the zero-config, UID-authenticated local default (`0600`). The opt-in TCP listener refuses non-loopback bind addresses (`!ip.is_loopback()`) until scoped capability tokens are implemented.

---

## Deferred: Scoped Capability Tokens

**Explicitly deferred from this initial v2 cutover (future work):**

- **Bearer / capability tokens** (`Authorization: Bearer <token>` and short-lived single-use WebSocket tickets for browsers/PWAs).
- **Per-token capability scopes**, e.g.:
  - `admin` — full local control (implicit on UDS `0600`)
  - `ui` — rooms, messages, sessions, approvals, status, board/notes (no raw `repl` eval or `system/run`)
  - `worker` — single `session_id` + room + workspace lease (replacing `CANT_REPL_LAUNCH` / `CANT_WORKER_SESSION_ID` env plumbing)
  - `adapter` — declared extension hooks only (e.g., `rotation_policy_v1`, project tools)
- **Non-loopback / direct TLS binds.**

Until scoped tokens ship, `http.listen` is strictly restricted to loopback (`127.0.0.1` / `::1`) and intended to sit behind **Tailscale Serve** (`tailscale serve https / http://127.0.0.1:<port>`) or SSH tunneling.

---

## Endpoints

All HTTP endpoints use UTF-8 JSON (`Content-Type: application/json`) and **always emit fixed `Content-Length`** on every response (`200`, `400`, `403`, `404`, `405`, `409`, `413`, `415`, `500` — never `Transfer-Encoding: chunked`). The server honors `Connection: close` and accepts `Host: localhost` (or any valid `Host` header) on UDS. Maximum HTTP request body size is **16 MiB**.

### 1. `GET /v2/health`

Lightweight liveness, supervision, and sync-frontier probe (no side effects).

**Response (`200 OK`):**

```json
{
  "protocol": 2,
  "version": "0.1.0",
  "pid": 4242,
  "supervised": true,
  "languages": ["janet"],
  "drivers": ["agy", "codex"],
  "epoch": "e4f2c1a0-...",
  "earliest_seq": 1,
  "latest_seq": 128
}
```

### 2. `POST /v2/rpc`

Stateless one-shot typed RPC (`DaemonRequest` → `DaemonResponse`).

- **Headers:**
  - `Content-Type: application/json` (required)
  - `Idempotency-Key: <key>` (optional; 1–128 printable ASCII bytes, no whitespace)
- **Body:** JSON-encoded `DaemonRequest` (`{"type": "...", ...}`).
  - Note: streaming/connection-bound variants (`subscribe`, `attach_adapter`, `adapter_result`) are rejected on `/v2/rpc` with HTTP `400 Bad Request` — use `/v2/ws` instead.
- **Responses:**
  - `200 OK` — JSON-encoded `DaemonResponse` (including domain-level `{"type": "error", "message": "..."}` so clients have one uniform response decoder across `/v2/rpc` and `/v2/ws`).
  - `400 Bad Request` — malformed JSON, invalid `Idempotency-Key`, or WS-only request sent to `/v2/rpc` (`{"type": "error", "message": "..."}`).
  - `409 Conflict` — `Idempotency-Key` reused with a different request payload, or the same key is still in flight (`{"type": "error", "message": "..."}`).
  - `413 Payload Too Large` — request body exceeds 16 MiB.
  - `415 Unsupported Media Type` — missing or non-`application/json` `Content-Type` header (blocks browser simple-request CSRF on loopback TCP).

### 3. `GET /v2/ws`

Standard RFC 6455 WebSocket upgrade (`Upgrade: websocket`, `Connection: Upgrade`, `Sec-WebSocket-Key`, `Sec-WebSocket-Version: 13`).

- **Cross-Site WebSocket Hijacking (CSWSH) protection:** if an `Origin` header is present (sent by browsers), it must use `http` or `https` and match the request's `Host` header (host + port, normalizing default ports 80/443); otherwise the upgrade is rejected with `403 Forbidden` (fixed `Content-Length`). Native clients that omit `Origin` are permitted.

- All application messages are **single-frame UTF-8 Text frames** (`FIN=1`, `opcode=0x1`, unmasked server→client, masked client→server per RFC 6455) containing a single JSON object tagged by `"kind"` (`snake_case`).
- Server sends periodic RFC 6455 `Ping` keepalive frames (every **30 s**), responds to client `Ping` frames with `Pong`, and honors `Close` frames.
- Maximum WebSocket message size is **16 MiB**.

#### Client → Server frames (`WsClientFrame`)

1. **Start/update sequenced event sync (`sync`):**
   ```json
   {
     "kind": "sync",
     "epoch": "e4f2c1a0-...",
     "since": 120,
     "session_id": null,
     "include_channels": false,
     "include_channel_updates": true,
     "include_workspace_pool": false,
     "include_output": false
   }
   ```
   - `session_id`: optional string (omit or `null` for the unscoped workbench feed).
   - `epoch`: optional string (omit or `null` on cold connect).
   - `since`: optional `u64` (omit or `0` on cold connect).
   - **Cold connect** (`epoch` omitted/`null` and `since` omitted/`0`): emits **only** `{"kind":"synced","epoch":"...","seq":latest_seq}` (never `resync_required`, no historical replay) and starts live tailing.
   - **Warm reconnect** (`epoch` matches current daemon epoch, `since <= latest_seq`, and either the ring is empty with `since == latest_seq` or `since + 1 >= earliest_seq` — e.g., `since=0, earliest_seq=1` replays cleanly from `1`): replays every retained event with `seq > since` matching the filter, then emits `synced`, then streams live events.
   - **Out-of-window / restart** (`epoch` mismatches, OR `since > latest_seq`, OR `earliest_seq > 0 && since + 1 < earliest_seq`): emits `resync_required`, then `synced` at `latest_seq`, then streams live events.

2. **Multiplexed RPC request (`request`):**
   ```json
   {
     "kind": "request",
     "id": "req-1",
     "idempotency_key": "opt-client-uuid",
     "request": { "type": "channel_send", "target": "ch-1", "body": "hello" }
   }
   ```
   - Supports every `DaemonRequest` variant, **including `attach_adapter`**, which binds the adapter's lifetime to this WebSocket connection.
   - **No `sync` required:** a dedicated adapter connection (such as Blood Kea's `ProjectAdapter`) may send `request` (`attach_adapter`) on `/v2/ws` without ever sending `sync`, receiving zero chat/session event traffic.
   - Requests execute concurrently (except `attach_adapter`, which binds this connection's adapter slot) and reply with matching `"id"`.

3. **Adapter callback result (`adapter_result`):**
   ```json
   {
     "kind": "adapter_result",
     "call_id": "call-42",
     "ok": true,
     "value": { "rotate": false },
     "error": null
   }
   ```
   - Replies to an inbound `invoke_capability`, `run_worker`, or `rotation_policy_v1` frame from the daemon on this connection.

4. **Adapter worker progress (`adapter_worker_progress`):**
   ```json
   {
     "kind": "adapter_worker_progress",
     "call_id": "call-99",
     "chunk": "Running tests...\n"
   }
   ```

#### Server → Client frames (`WsServerFrame`)

1. **Response to a `request` (`response`):**
   ```json
   {
     "kind": "response",
     "id": "req-1",
     "response": { "type": "channel_sent", ... }
   }
   ```

2. **Sequenced or ephemeral event (`event`):**
   ```json
   {
     "kind": "event",
     "seq": 121,
     "event": { "event": "channel_message", ... }
   }
   ```
   - Every event — including `channel_deleted` (`{"event":"channel_deleted","channel_id":"..."}`) — uses this uniform `WsServerFrame::Event` envelope with **no** inner `"type":"event"` wrapper.
   - **Durable state events** (`channel_message`, `channel_updated`, `channel_deleted`, `session_updated`, `session_removed`, `session_reset`, `session_turn_completed`, `session_permission_requested`, `session_permission_resolved`, `session_activity`, `job_completed`, `client_signal`, `workspace_slot_updated`, etc.) carry a monotonic `u64` `"seq"` and are stored in a bounded replay ring (**4,096 events**).
   - **Ephemeral streaming events** (`session_delta`, `job_output`) omit `"seq"` and are **never stored in the replay ring**, so high-volume token streaming cannot evict durable state events or cause spurious `resync_required` transitions.

3. **Resync required (`resync_required`):**
   ```json
   {
     "kind": "resync_required",
     "epoch": "e4f2c1a0-...",
     "earliest_seq": 500,
     "latest_seq": 4595,
     "reason": "cursor_evicted"
   }
   ```
   - `reason`: `"epoch_changed"` | `"cursor_evicted"` | `"cursor_ahead"`.
   - Tells the client unambiguously to re-fetch snapshots (`list_channels`, `list_sessions`, active `channel_read`) and continue tailing from `synced.seq`.

4. **Sync boundary (`synced`):**
   ```json
   {
     "kind": "synced",
     "epoch": "e4f2c1a0-...",
     "seq": 128
   }
   ```
   - Emitted once after replay (or `resync_required`) completes and live streaming begins.

5. **Daemon → Client adapter tool invocation (`invoke_capability`):**
   ```json
   {
     "kind": "invoke_capability",
     "caller_session_id": "sess_demo",
     "call_id": "call-42",
     "tool_name": "project.check",
     "args": { "project": "cant" }
   }
   ```
   *(Also `run_worker` `{kind, call_id, spec}` and `cancel_worker` `{kind, call_id}` for worker-capable adapters.)*

6. **Daemon → Client early rotation policy query (`rotation_policy_v1`):**
   ```json
   {
     "kind": "rotation_policy_v1",
     "call_id": "rot-7",
     "session_id": "sess_demo",
     "channel_id": "ch-1",
     "driver": "pi",
     "used_tokens": 72000,
     "effective_window": 100000,
     "threshold": 80
   }
   ```

7. **Protocol/framing error (`error`):**
   ```json
   {
     "kind": "error",
     "id": "req-1",
     "message": "Invalid sync request"
   }
   ```

---

## Idempotency Semantics

- Keys are optional and client-generated (e.g., UUIDv4), max 128 printable ASCII bytes (no whitespace).
- Scoped to the running daemon process (`IdempotencyStore`: bounded LRU of **2,048 entries**, **10-minute TTL**).
- Keyed by `(key)` storing `(request_sha256, state: InFlight | Completed(response_json))`:
  - Same key + same canonical request bytes while `Completed` → returns the exact cached `DaemonResponse` without re-executing.
  - Same key + different request bytes → `409 Conflict` / `DaemonResponse::Error`.
  - Same key while `InFlight` → `409 Conflict` / `DaemonResponse::Error("Idempotency key already in flight")`.
  - Non-mutating reads and `DaemonResponse::Error` failures are not cached (or failed execution removes the in-flight entry so genuine transient errors can be retried with a fresh or same key).
- Applies identically to `POST /v2/rpc` (`Idempotency-Key` header) and `/v2/ws` `request` frames (`idempotency_key` field).

---

## Client Configuration & CLI Addressing

Clients resolve a `DaemonEndpoint`:
1. `--url <http://...>` or `CANT_URL` → HTTP/WS over TCP (`http://127.0.0.1:7420`, or `https://...` via Tailscale Serve / TLS reverse proxy)
2. `--socket <path>` or `CANT_SOCKET` → HTTP/WS over Unix domain socket (default `/run/user/<uid>/cant.sock`)

Daemon TCP listener configuration (`config.json` or CLI/env):
```json
{
  "http": {
    "listen": "127.0.0.1:7420"
  }
}
```
- Also configurable via `CANT_HTTP_LISTEN` or `cant daemon --listen 127.0.0.1:7420`.
- Non-loopback addresses (e.g., `0.0.0.0:7420`) are rejected at startup until scoped capability tokens are implemented.

---

## Hard Cutover Summary (What Is Removed)

- Raw NDJSON listener loop, `exchange_on_stream`, `write_response`, and NDJSON `subscribe` / `attach_adapter` framing are **deleted completely**.
- `DaemonRequest::{Subscribe, AdapterResult, AdapterWorkerProgress}` are replaced by WebSocket `WsClientFrame::{Sync, AdapterResult, AdapterWorkerProgress}`.
- `DaemonResponse::{Event, InvokeCapability, RunWorker, CancelWorker, RotationPolicyV1}` are replaced by `WsServerFrame::{Synced, Event, ResyncRequired, InvokeCapability, RunWorker, CancelWorker, RotationPolicyV1}`.
- `DaemonRequest::AttachAdapter` and `DaemonResponse::AdapterAttached` stay in the request/response enums and are invoked via `WsClientFrame::Request` on `/v2/ws`.
