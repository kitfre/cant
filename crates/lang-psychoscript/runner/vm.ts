import { Host, Runtime, type Json, type Snapshot, fromBytes, toBytes } from "psychoscript";
import { Modules, type ModuleSource } from "./modules.ts";
import { IDLE_IMAGE_POLICY_VERSION, UnsupportedCheckpoint, WORKSPACE_LIMITS } from "./checkpoint.ts";

type Tool = {
  path: string[];
  name: string;
  signature: string;
  doc: string;
  kind: "none" | "object" | "value" | "spread";
};
type Query = {
  op: "inspect" | "describe" | "search";
  name?: string;
  query?: string;
  origin?: "user" | "all";
  offset?: number;
  limit?: number;
};
export type Execute = {
  type: "execute";
  runId: string;
  program: { format: string; source: string; repl?: Query | { op: "eval"; submissionId?: number; returnJson?: boolean } };
  inputs: Record<string, string>;
  scriptBindings?: Array<{ name: string; value: unknown }>;
  bindings: { apiPaths: string[][]; spreadApiPaths?: string[][]; languageBindings: Tool[] };
  checkpoint?: "inline" | "deferred";
  preludes?: unknown[];
  modules?: ModuleSource[];
};
type Call = (path: string[], args: unknown) => unknown;
type Reply = {
  ok: boolean;
  value?: unknown;
  error?: { name: string; message: string };
  logs?: { level: "log" | "warn"; values: unknown[] }[];
};

// The interpreter copies arguments before invoking Host.fn. Reject non-JSON
// copies rather than letting stringify silently coerce them on the host wire.
function checkJson(value: unknown): void {
  if (value === null || typeof value === "boolean") return;
  if (typeof value === "string" && value.isWellFormed()) return;
  if (typeof value === "number" && Number.isFinite(value) &&
      (!Number.isInteger(value) || Number.isSafeInteger(value))) return;
  if (Array.isArray(value)) {
    for (const item of value) checkJson(item);
    return;
  }
  if (typeof value === "object" &&
      [Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    for (const [key, item] of Object.entries(value)) {
      checkJson(key);
      checkJson(item);
    }
    return;
  }
  throw Host.fail("TypeError", "Expected JSON with safe integers and valid Unicode");
}

function argumentsFor(tool: Tool, args: readonly unknown[]) {
  if (tool.kind === "none" && args.length === 0) return {};
  const [arg] = args;
  if (args.length !== 1 || tool.kind === "none" ||
      (tool.kind === "spread" && !Array.isArray(arg)) ||
      (tool.kind === "object" && (!arg || typeof arg !== "object" || Array.isArray(arg)))) {
    throw Host.fail("TypeError", `Expected ${tool.signature}`);
  }
  checkJson(arg);
  return arg;
}

function inspect(session: Runtime.Session, tools: Tool[], op: Query, modules?: Modules): Reply {
  const userOnly = op.origin === "user" || (!op.origin && op.op === "inspect" && !op.name);
  const entries = [
    ...session.bindings().filter(b => !modules?.owns(b.name)).map(({ kind, preview, ...row }) => ({
      ...row, preview: preview.toWellFormed(), origin: "user", kind: "binding", declaration: kind, initialized: true,
    })),
    ...(userOnly ? [] : modules?.rows(op.op === "inspect") ?? []),
    ...(userOnly ? [] : tools.map(({ name, signature, doc }) => ({
      name, signature, doc, origin: "builtin", kind: "binding", type: "function", initialized: true,
      provenance: "capability-catalog",
    }))),
  ];
  if (op.name !== undefined) {
    const value = entries.find(row => row.name === op.name) ?? {
      name: op.name, kind: "missing", type: "unknown", initialized: false,
    };
    return { ok: true, value };
  }
  const query = op.query?.toLowerCase() ?? "";
  const matches = entries.filter(row => row.name.toLowerCase().includes(query) ||
    ("signature" in row && (row.signature.toLowerCase().includes(query) || row.doc.toLowerCase().includes(query))));
  matches.sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
  const offset = op.offset ?? 0;
  const items = matches.slice(offset, offset + Math.min(Math.max(op.limit ?? 20, 1), 50));
  const next = offset + items.length;
  const hasMore = next < matches.length;
  const hints = !userOnly && op.op === "search" && !query && !offset ? modules?.hints() : undefined;
  return { ok: true, value: { total: matches.length, items, hasMore, nextOffset: hasMore ? next : null, ...hints } };
}

// In PsychoScript 0.21.0 restoring a session restarts its cell tags. A delayed
// reaction could then run as a new submission. Reject these images both at
// save and before acknowledging restore. See format 6's snapshot/codec.js:
// PromiseObj.state is field 0, AbortSignalObj.timeoutAt is field 8.
// Keep synchronized with IDLE_IMAGE_POLICY_VERSION in checkpoint.ts.
const _idlePolicyCheck: string = IDLE_IMAGE_POLICY_VERSION;
void _idlePolicyCheck;
function idleImage(image: Snapshot): Snapshot {
  if (image.format !== 6) throw new Error("Unsupported PsychoScript snapshot format");
  for (const { t, f } of image.records) {
    if (t === "PromiseObj" && (!Array.isArray(f) || (f[0] !== "fulfilled" && f[0] !== "rejected"))) {
      throw new UnsupportedCheckpoint("Settle or release pending promises before saving");
    }
    if (t === "AbortSignalObj" && Array.isArray(f) && !f[0] && typeof f[8] === "number") {
      throw new UnsupportedCheckpoint("Release pending AbortSignal timers before saving");
    }
  }
  return image;
}

export class Workspace {
  readonly #session: Runtime.Session;
  #run!: Runtime.Run;
  #current?: { token: symbol; runId: string; tools: Tool[]; call: Call };

  constructor(bytes?: Uint8Array) {
    const runtime = Runtime.make({
      globals: run => {
        this.#run = run;
        return { cant: Host.fn((_, call) => this.#catalog(call)) };
      },
      limits: WORKSPACE_LIMITS,
    });
    this.#session = bytes === undefined
      ? runtime.experimental.session()
      : runtime.experimental.restore(idleImage(fromBytes(bytes) as Snapshot));
  }

  #active(call: Host.Call) {
    const turn = this.#current;
    // A reaction created by an earlier cell can wake while another eval runs.
    // The interpreter tags that work with the session ID, not this cell's ID.
    if (!turn || !call.key.startsWith(turn.runId + ":")) {
      throw Host.fail("RetiredTool", "No active submission");
    }
    return turn;
  }

  // Only the factory is a persistent global. Handles have no snapshot hooks
  // (lost on restore) and capture a token, never a prior dispatch callback.
  #handle(token: symbol, tool: Tool) {
    return Host.fn((args, call) => {
      const turn = this.#active(call);
      if (turn.token !== token) throw Host.fail("RetiredTool", "Tool expired; call cant() again");
      const arg = argumentsFor(tool, args);
      try {
        const value = turn.call(tool.path, arg);
        checkJson(value);
        return value;
      } catch (error) {
        if (error instanceof Error) throw Host.fail(error.name, error.message);
        throw error;
      }
    });
  }

  #catalog(call: Host.Call) {
    const { tools, token } = this.#active(call);
    const root = Object.create(null);
    for (const tool of tools) {
      let node = root;
      for (const key of tool.path.slice(0, -1)) node = node[key] ??= Object.create(null);
      node[tool.path.at(-1)!] = this.#handle(token, tool);
    }
    return root;
  }

  async execute(frame: Execute, call: Call): Promise<Reply> {
    const { program, bindings, inputs, runId } = frame;
    const op = program.repl!;
    const tools = bindings.languageBindings;
    if (this.#current || tools.length !== bindings.apiPaths.length ||
        tools.some((t, i) => t.name !== t.path.join(".") || t.name !== bindings.apiPaths[i].join("."))) {
      throw new Error("Invalid workspace execution");
    }
    let modules: Modules | undefined;
    let source = program.source;
    const importing = op.op === "eval" && source.includes("import");
    if (frame.modules?.length || this.#run.metadata || importing) {
      try {
        modules = new Modules(this.#session, this.#run, frame.modules ?? [], tools.map(t => t.name.split(".", 1)[0]));
        if (importing) source = await modules.prepare(source);
      } catch (error) {
        const message = error instanceof Error ? error.message.toWellFormed() : "Cannot import module";
        return { ok: false, error: { name: "ModuleError", message } };
      }
    }
    if (op.op !== "eval") return inspect(this.#session, tools, op, modules);
    this.#current = { token: Symbol(), runId, tools, call };
    try {
      const evalBindings: Record<string, Json> = Object.assign(Object.create(null), { inputs });
      if (frame.scriptBindings?.length) {
        const seen = new Set<string>();
        for (const item of frame.scriptBindings) {
          if (
            typeof item.name !== "string" ||
            !/^[a-z][a-z0-9_]{0,47}$/.test(item.name) ||
            seen.has(item.name) ||
            item.name === "inputs" ||
            item.name === "cant" ||
            item.name === "tools" ||
            item.name === "modules"
          ) {
            return { ok: false, error: { name: "InvalidRequest", message: `Invalid or duplicate script binding '${item.name}'` } };
          }
          seen.add(item.name);
          try {
            checkJson(item.value);
          } catch (error) {
            const message = error instanceof Error ? error.message.toWellFormed() : "Expected JSON-serializable binding value";
            return { ok: false, error: { name: "InvalidRequest", message: `Invalid value for script binding '${item.name}': ${message}` } };
          }
          evalBindings[item.name] = item.value as Json;
        }
      }
      const result = await this.#session.eval(source, { runId, bindings: evalBindings });
      const logs: Reply["logs"] = (result.logs ?? []).map(line => ({ level: "log", values: [line.toWellFormed()] }));
      if (!result.ok) {
        const { kind, message, location } = result.error;
        const at = location && !message.includes("\n    at ") ? ` (${location.line}:${location.column})` : "";
        return { ok: false, logs, error: { name: kind.toWellFormed(), message: message.toWellFormed() + at } };
      }
      if (op.returnJson) {
        if (result.truncated) {
          return { ok: false, logs, error: { name: "JsonValueError", message: "Script return value exceeded serialization limit" } };
        }
        const normalized = result.value === undefined ? null : result.value;
        try {
          checkJson(normalized);
          const encoded = JSON.stringify(normalized);
          if (Buffer.byteLength(encoded) > (1 << 20)) {
            return { ok: false, logs, error: { name: "JsonValueError", message: "Script JSON result exceeds 1048576-byte limit" } };
          }
        } catch (error) {
          const message = error instanceof Error ? error.message.toWellFormed() : "Expected JSON-serializable return value";
          return { ok: false, logs, error: { name: "JsonValueError", message } };
        }
        return { ok: true, logs, value: { kind: "javascript", json: normalized } };
      }
      const preview = JSON.stringify(result.value);
      return { ok: true, logs, value: { kind: "javascript", preview, truncated: !!result.truncated, ...modules?.hints() } };
    } finally {
      this.#current = undefined;
    }
  }

  save(maxBytes: number): Uint8Array {
    try {
      return toBytes(idleImage(this.#session.save({ maxBytes })));
    } catch (error) {
      if (error instanceof Runtime.SuspendError && error.message.includes("-byte limit")) {
        throw new RangeError("Snapshot exceeds checkpoint budget");
      }
      throw error;
    }
  }
}
