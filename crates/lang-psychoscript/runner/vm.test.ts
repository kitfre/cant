import { expect, test } from "bun:test";
import { Runtime, toBytes } from "psychoscript";
import { Workspace } from "./vm.ts";

const read = {
  path: ["files", "read"], name: "files.read", kind: "object" as const,
  signature: "cant().files.read({path})", doc: "Read a file.",
};

function fixture() {
  let vm = new Workspace();
  let turn = 0;
  const calls: unknown[] = [];
  async function cell(source: string, expected: unknown, inputs: Record<string, string> = {}) {
    const id = ++turn;
    const result = await vm.execute({
      type: "execute", runId: `r${id}`, inputs,
      program: { format: "javascript", source, repl: { op: "eval", submissionId: id } },
      bindings: { apiPaths: [read.path], languageBindings: [read] },
    }, (path, args) => {
      calls.push([id, path, args]);
      if ((args as {path: string}).path === "missing") throw new Error("not found");
      return { text: `turn ${id}` };
    });
    expect(result.error).toBeUndefined();
    expect(result.value).toEqual({ kind: "javascript", preview: JSON.stringify(expected), truncated: false });
  }
  return {
    calls, cell,
    restart() { vm = new Workspace(vm.save(1 << 20)); },
    save(limit: number) { return vm.save(limit); },
  };
}

test("bare declarations, aliases and closure identity survive redeclaration and restore", async () => {
  const { cell, restart, save } = fixture();
  await cell(`let x = {n: 0}; const alias = x; function inc() { return ++x.n }
    [x === alias, inc(), inputs.tag]`, [true, 1, "seed"], { tag: "seed" });
  await cell(`let x = {n: 10}; [inc(), alias.n, x.n, typeof inputs.tag]`, [2, 2, 10, "undefined"]);
  expect(() => save(1)).toThrow(RangeError);
  restart();
  await cell(`[inc(), alias.n, x.n, inputs.tag]`, [3, 3, 10, "new"], { tag: "new" });
});

test("stale tools cannot dispatch even with the same name; restore never replays effects", async () => {
  const { cell, calls, restart } = fixture();
  await cell(`
    const direct = cant().files.read;
    const nested = (() => { const f = cant().files.read; return () => f({path:"old"}) })();
    function fresh() { return cant().files.read({path:"demo"}).text }
    function blocked(f) { try { f(); return false } catch { return true } }
    fresh()`, "turn 1");
  const probe = `[blocked(() => direct({path:"old"})), blocked(nested), fresh()]`;
  await cell(probe, [true, true, "turn 2"]);
  restart();
  await cell(probe, [true, true, "turn 3"]);
  expect(calls).toEqual([1, 2, 3].map(id => [id, ["files", "read"], { path: "demo" }]));
});

test("ordinary host failures are catchable; unsafe integers never reach the host", async () => {
  const { cell, calls } = fixture();
  await cell(`function attempt(args) {
    try { cant().files.read(args); return false } catch (e) { return true }
  }
  [attempt({path:"missing"}), attempt({path:"demo", limit:9007199254740992})]`, [true, true]);
  expect(calls).toEqual([[1, ["files", "read"], { path: "missing" }]]);
});

test("a promise reaction from an earlier turn cannot borrow the next grant", async () => {
  const { cell, calls, save, restart } = fixture();
  await cell(`let release, blocked = 0;
    const captured = cant().files.read;
    const pending = new Promise(resolve => { release = resolve });
    pending.then(read => {
      try { cant().files.read({path:"late"}) } catch { blocked++ }
      try { read({path:"borrowed"}) } catch { blocked++ }
      try { captured({path:"captured"}) } catch { blocked++ }
    }); 0`, 0);
  expect(() => save(1 << 20)).toThrow(/pending promises/i);
  await cell(`release(cant().files.read); await Promise.resolve();
    [blocked, cant().files.read({path:"now"}).text]`, [3, "turn 2"]);
  expect(calls).toEqual([[2, ["files", "read"], { path: "now" }]]);
  restart();
  await cell("blocked", 3);
});

test("a retained timeout signal blocks a checkpoint", async () => {
  const { cell, save } = fixture();
  await cell("const signal = AbortSignal.timeout(60000); signal.aborted", false);
  expect(() => save(1 << 20)).toThrow(/signal|timer|timeout/i);
});

test("cold admission rejects a raw image with pending work before ACK", async () => {
  const session = Runtime.make().experimental.session();
  expect((await session.eval("const p = new Promise(() => {}); 0")).ok).toBe(true);
  const bytes = toBytes(session.save());
  expect(() => new Workspace(bytes)).toThrow(/pending/i);
});

test("returnJson returns bounded native JSON and rejects non-JSON values", async () => {
  const vm = new Workspace();
  const runJson = (source: string) => vm.execute({
    type: "execute", runId: "rj", inputs: { tag: "ok" },
    program: { format: "javascript", source, repl: { op: "eval", submissionId: 1, returnJson: true } },
    bindings: { apiPaths: [read.path], languageBindings: [read] },
  }, () => ({ text: "hello" }));

  const obj = await runJson(`({ run: true, reason: inputs.tag, items: [1, 2], text: cant().files.read({ path: "a" }).text })`);
  expect(obj.ok).toBe(true);
  expect(obj.value).toEqual({ kind: "javascript", json: { run: true, reason: "ok", items: [1, 2], text: "hello" } });

  const undef = await runJson(`undefined`);
  expect(undef.ok).toBe(true);
  expect(undef.value).toEqual({ kind: "javascript", json: null });

  const unsafeInt = await runJson(`9007199254740992`);
  expect(unsafeInt.ok).toBe(false);
  expect(unsafeInt.error?.name).toBe("JsonValueError");

  const withBindings = await vm.execute({
    type: "execute",
    runId: "rj2",
    inputs: { tag: "ok" },
    scriptBindings: [
      { name: "event", value: { title: "Release", data: { env: "prod" } } },
      { name: "data", value: { limit: 3 } },
    ],
    program: {
      format: "javascript",
      source: `({ title: event.title, env: event.data.env, limit: data.limit, tag: inputs.tag })`,
      repl: { op: "eval", submissionId: 2, returnJson: true },
    },
    bindings: { apiPaths: [read.path], languageBindings: [read] },
  }, () => ({ text: "hello" }));
  expect(withBindings.ok).toBe(true);
  expect(withBindings.value).toEqual({
    kind: "javascript",
    json: { title: "Release", env: "prod", limit: 3, tag: "ok" },
  });
});
