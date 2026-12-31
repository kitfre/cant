// Private NDJSON pipes; the checkpoint socket has a separate binary protocol.
// Keep the limits and frame shapes in sync with cant-protocol/src/runner.rs.
import { readSync, writeSync } from "node:fs";
import { admit } from "./checkpoint.ts";
import { Workspace, type Execute } from "./vm.ts";

const MAX_FRAME = 2 << 20;
const MAX_SOURCE = 256 << 10;
const MAX_INPUTS = 256 << 10;

type Parent = Execute
  | { type: "shutdown" }
  | { type: "checkpoint"; runId: string }
  | { type: "tool_result"; runId: string; callId: string; ok: boolean;
      value?: unknown; error?: { name: string; message: string } };

function check(valid: boolean): asserts valid {
  if (!valid) throw new Error("Invalid runner exchange");
}

const input = Buffer.allocUnsafe(MAX_FRAME + 1);
const utf8 = new TextDecoder("utf-8", { fatal: true });
let buffered = 0;

function read(): Parent {
  let start = 0;
  for (;;) {
    const end = input.subarray(start, buffered).indexOf(10);
    if (end !== -1) {
      const newline = start + end;
      const frame = JSON.parse(utf8.decode(input.subarray(0, newline)));
      input.copyWithin(0, newline + 1, buffered);
      buffered -= newline + 1;
      return frame;
    }
    check(buffered < input.length);
    start = buffered;
    const n = readSync(0, input, buffered, input.length - buffered, null);
    check(n > 0);
    buffered += n;
  }
}

class FrameTooLarge extends RangeError {}

function send(frame: object) {
  const line = JSON.stringify(frame) + "\n";
  // Rust's reader counts the newline; its encoder checks before appending it.
  if (Buffer.byteLength(line) > MAX_FRAME) {
    throw new FrameTooLarge("Runner message exceeds 2 MiB");
  }
  const bytes = Buffer.from(line);
  for (let offset = 0; offset < bytes.length; ) {
    const n = writeSync(1, bytes, offset, bytes.length - offset);
    check(n > 0);
    offset += n;
  }
}

function fatal(message = "PsychoScript runner lost"): never {
  try {
    send({ type: "fatal", error: { name: "RunnerError", message } });
  } finally {
    process.exit(1);
  }
}

function calls(runId: string) {
  let sequence = 0;
  return (path: string[], args: unknown) => {
    // A broken exchange must never resume execution, even inside a guest
    // try/catch. An oversized request is recoverable: no bytes were sent.
    let failure;
    try {
      check(++sequence < 0xffffffff);
      const callId = String(sequence);
      send({ type: "tool_call", runId, callId, request: { kind: "path", path, args } });
      const reply = read();
      check(reply.type === "tool_result" && reply.runId === runId && reply.callId === callId);
      if (reply.ok === true && reply.error === undefined) return reply.value ?? null;
      check(reply.ok === false && reply.value === undefined &&
        typeof reply.error?.name === "string" && typeof reply.error.message === "string");
      failure = reply.error;
    } catch (error) {
      if (error instanceof FrameTooLarge) throw error;
      fatal();
    }
    throw Object.assign(new Error(failure.message), { name: failure.name });
  };
}

function submission(frame: Execute, stateless: boolean) {
  const { program, inputs, checkpoint, preludes } = frame;
  check(program.format === "javascript" && typeof program.source === "string" &&
    Buffer.byteLength(program.source) <= MAX_SOURCE);
  check(inputs !== null && typeof inputs === "object" && !Array.isArray(inputs) &&
    Object.values(inputs).every(v => typeof v === "string") &&
    Buffer.byteLength(JSON.stringify(inputs)) <= MAX_INPUTS);
  check(preludes === undefined || (Array.isArray(preludes) && preludes.length === 0));
  if (frame.modules !== undefined) {
    check(Array.isArray(frame.modules) && frame.modules.every(m =>
      typeof m.name === "string" && typeof m.source === "string" && (m.origin === "repo" || m.origin === "global" || m.origin === "workspace")));
  }
  check(checkpoint === undefined || checkpoint === "inline" || checkpoint === "deferred");
  const op = program.repl;
  check(op !== undefined);
  if (frame.scriptBindings !== undefined) {
    check(stateless && op.op === "eval" && op.returnJson === true && Array.isArray(frame.scriptBindings) &&
      frame.scriptBindings.length <= 32 &&
      Buffer.byteLength(JSON.stringify(frame.scriptBindings)) <= MAX_INPUTS);
    const seen = new Set<string>();
    for (const b of frame.scriptBindings) {
      check(b !== null && typeof b === "object" && !Array.isArray(b) &&
        typeof b.name === "string" && /^[a-z][a-z0-9_]{0,47}$/.test(b.name) &&
        b.name !== "inputs" && b.name !== "cant" && b.name !== "tools" && b.name !== "modules" &&
        !seen.has(b.name));
      seen.add(b.name);
    }
  }
  if (op.op === "eval") {
    const id = op.submissionId;
    check(typeof id === "number" && Number.isSafeInteger(id));
    check(op.returnJson === undefined || typeof op.returnJson === "boolean");
    return id;
  }
  check(op.op === "inspect" || op.op === "search" || op.op === "describe");
}

// Bun does not expose a hard heap cap. Sample the whole process between
// cells, collecting transient allocations before retiring a large workspace.
function checkMemory(limit: number) {
  if (process.memoryUsage.rss() <= limit) return;
  Bun.gc(true);
  if (process.memoryUsage.rss() > limit) fatal("PsychoScript runner exceeded live memory budget");
}

async function run() {
  const mb = Number(process.env.CANT_RUNNER_LIVE_MEMORY_MB ?? 512);
  check(Number.isInteger(mb) && mb >= 64 && mb <= 1024);
  const limit = mb * 1024 * 1024;
  const args = process.argv.slice(2);
  let fdNum: number | null = null;
  if (args.length === 1) {
    const fd = /^--checkpoint-fd=([1-9]\d*)$/.exec(args[0]);
    check(fd !== null && Number(fd[1]) >= 3);
    fdNum = Number(fd[1]);
  } else {
    check(args.length === 0);
  }
  send({ type: "ready", protocolVersion: 1, runner: {
    id: "psychoscript", programFormat: "javascript", submissionIds: true,
    additiveBindings: true, mountedPreludes: false, projectModules: true,
  } });
  const port = fdNum !== null ? admit(fdNum) : null;
  const workspace = new Workspace(port?.bytes);
  checkMemory(limit);
  if (port !== null) port.accept();
  const save = (limit: number) => workspace.save(limit);
  let lastRun = 0;
  for (;;) {
    const frame = read();
    if (frame.type === "shutdown") return;
    const { runId } = frame;
    const run = Number(runId.slice(1));
    check(Number.isSafeInteger(run) && run > lastRun && runId === `r${run}`);
    lastRun = run;
    if (frame.type === "checkpoint") {
      check(port !== null);
      port.report(runId, save);
      continue;
    }
    check(frame.type === "execute");
    const id = submission(frame, port === null);
    // Reject replay before executing anything, including host effects. The
    // updated frontier is only reported after a successful wire exchange.
    if (id !== undefined && port !== null) port.advance(id);
    const result = await workspace.execute(frame, id === undefined ? () => fatal() : calls(runId));
    checkMemory(limit);
    try {
      for (const { level, values } of result.logs ?? []) {
        send({ type: "console", runId, level, values });
      }
      const { ok, value, error } = result;
      check(ok === (error === undefined));
      send({ type: "complete", runId, ok, value, error });
    } catch (error) {
      if (!(error instanceof FrameTooLarge)) throw error;
      send({ type: "complete", runId, ok: false, error: { name: error.name, message: error.message } });
    }
    if (id !== undefined && port !== null && frame.checkpoint !== "deferred") port.report(runId, save);
  }
}

await run().catch(() => fatal());
