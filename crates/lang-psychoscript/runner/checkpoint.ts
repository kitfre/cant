// Private v2 socket; see crates/protocol/src/runner/checkpoint.rs. The host owns
// the exchange deadlines and closes its write half after admission.
import { createHash } from "node:crypto";
import { closeSync, fstatSync, openSync, readSync, writeSync } from "node:fs";
import { isDeepStrictEqual } from "node:util";
import { Host, Runtime } from "psychoscript";
import psychoscriptPkg from "psychoscript/package.json" with { type: "json" };
import { MODULES_SNAPSHOT_SCHEMA } from "./modules.ts";

// Shared runner-side compatibility constants hashed into Offer.stamp.
export const IDLE_IMAGE_POLICY_VERSION = "cant-psychoscript-idle-v1";
export const WORKSPACE_LIMITS = { maxOutputBytes: 128 << 10, maxValueDepth: 96 } as const;

// Only runner-authored diagnostics may enter the private checkpoint report.
export class UnsupportedCheckpoint extends Error {}

const MAX_HEADER = 4096 - 2;
const MAX_BODY = 64 << 20;
const MAX_BODY_HARD = 256 << 20;

function check(valid: boolean): asserts valid {
  if (!valid) throw new Error("Invalid checkpoint exchange");
}

function read(fd: number, length: number): Buffer {
  const bytes = Buffer.allocUnsafe(length);
  for (let offset = 0; offset < length; ) {
    const n = readSync(fd, bytes, offset, length - offset, null);
    check(n > 0);
    offset += n;
  }
  return bytes;
}

function write(fd: number, bytes: Uint8Array) {
  for (let offset = 0; offset < bytes.length; ) {
    const n = writeSync(fd, bytes, offset, bytes.length - offset);
    check(n > 0);
    offset += n;
  }
}

function send(fd: number, header: object) {
  const bytes = Buffer.from(JSON.stringify(header));
  check(bytes.length <= MAX_HEADER);
  const prefix = Buffer.allocUnsafe(2);
  prefix.writeUInt16BE(bytes.length);
  write(fd, prefix);
  write(fd, bytes);
}

export function offerStamp(): Buffer {
  // Probe a fresh empty session from the exact Workspace host-global shape so
  // psychoscript's own format, opcode/builtin build ID, and host-global hash
  // are folded into Offer.stamp alongside our runner metadata/policy schemas.
  const probe = Runtime.make({
    globals: () => ({ cant: Host.fn(() => null) }),
    limits: WORKSPACE_LIMITS,
  }).experimental.session().save();
  const hasher = createHash("sha256");
  hasher.update("cant-psychoscript-image-v2\0");
  for (const part of [
    psychoscriptPkg.version,
    String(probe.format),
    probe.header.build,
    probe.header.hosts,
    MODULES_SNAPSHOT_SCHEMA,
    IDLE_IMAGE_POLICY_VERSION,
  ]) {
    hasher.update(part);
    hasher.update("\0");
  }
  return hasher.digest();
}

function offer() {
  // On Linux the launcher executes a sealed memfd, not the installed path.
  const fd = openSync(process.platform === "linux" ? "/proc/self/exe" : process.execPath, "r");
  const hash = createHash("sha256");
  try {
    const chunk = Buffer.allocUnsafe(128 << 10);
    for (;;) {
      const n = readSync(fd, chunk);
      if (!n) break;
      hash.update(chunk.subarray(0, n));
    }
  } finally {
    closeSync(fd);
  }
  const executable = hash.digest();
  const stamp = offerStamp();
  return { version: 2, executable: [...executable], stamp: [...stamp] };
}

function integer(value: unknown, min: number, max = Number.MAX_SAFE_INTEGER): number {
  check(typeof value === "number" && Number.isSafeInteger(value) && value >= min && value <= max);
  return value;
}

function receive(fd: number, identity: ReturnType<typeof offer>) {
  const size = read(fd, 2).readUInt16BE();
  check(size <= MAX_HEADER);
  const header = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(read(fd, size)));
  const launch = integer(header.launch, 1);
  const maxBody = integer(header.max_body ?? MAX_BODY, 1, MAX_BODY_HARD);
  const mounts = [...createHash("sha256").update("cant/janet/mounts/v1\0[]").digest()];
  let frontier = { attempt: 0, submission: 0, serial: 0 };
  let length = 0;
  if (header.start !== "Fresh") {
    const restore = header.start.Restore;
    length = integer(restore.length, 1, MAX_BODY_HARD);
    frontier = {
      attempt: integer(restore.frontier.attempt, 1),
      submission: integer(restore.frontier.submission, 0),
      serial: integer(restore.frontier.serial, 0, 0x7fffffff),
    };
  }
  check(isDeepStrictEqual(header, {
    launch, offer: identity, mounts_len: 2, mounts,
    start: length ? { Restore: { frontier, length } } : "Fresh",
    ...(header.max_body === undefined ? {} : { max_body: maxBody }),
  }));
  check(read(fd, 2).equals(Buffer.from("[]")));
  // A previously saved image may exceed today's configured *save* budget.
  const bytes = length ? read(fd, length) : undefined;
  check(readSync(fd, Buffer.alloc(1)) === 0);
  return { launch, mounts, frontier, maxBody, bytes };
}

export function admit(fd: number) {
  check(Number.isSafeInteger(fd) && fd >= 3);
  const socket = fstatSync(fd);
  check(socket.isSocket());
  for (const stdio of [0, 1, 2]) {
    const port = fstatSync(stdio);
    check(port.dev !== socket.dev || port.ino !== socket.ino);
  }
  const identity = offer();
  send(fd, identity);
  const { launch, mounts, frontier, maxBody, bytes } = receive(fd, identity);
  let accepted = false;
  let pending = false;
  return {
    bytes,
    // The VM constructor must have completed successfully before this ACK.
    accept() {
      check(!accepted);
      this.bytes = undefined;
      send(fd, { launch, mounts, frontier });
      accepted = true;
    },
    advance(submissionId?: number) {
      check(accepted);
      if (submissionId === undefined) return; // Read-only inspection.
      frontier.submission = integer(submissionId, frontier.submission + 1);
      // Deferred evals reuse the host's outstanding flight until reported.
      if (!pending) frontier.attempt = integer(frontier.attempt + 1, 1);
      pending = true;
    },
    report(runId: string, save: (maxBytes: number) => Uint8Array) {
      check(pending);
      pending = false;
      const header = { launch, run_id: runId, frontier };
      let image: Uint8Array | undefined;
      let approx_bytes = 0;
      let detail = "Cannot serialize PsychoScript workspace";
      try {
        image = save(maxBody);
        approx_bytes = image.byteLength;
      } catch (error) {
        if (error instanceof UnsupportedCheckpoint) detail = error.message;
        if (error instanceof RangeError) approx_bytes = maxBody + 1;
      }
      if (image && approx_bytes > 0 && approx_bytes <= maxBody) {
        send(fd, { ...header, outcome: { Image: { length: approx_bytes } }, approx_bytes });
        write(fd, image);
      } else {
        const issue = approx_bytes > maxBody
          ? { reason: "limit_bytes", limit_bytes: maxBody, approx_bytes }
          : { reason: "unsupported", detail };
        send(fd, { ...header, outcome: { Unavailable: issue }, approx_bytes });
      }
    },
  };
}
