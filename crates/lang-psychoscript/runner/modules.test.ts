import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { Workspace, type Execute } from "./vm.ts";
import type { ModuleSource } from "./modules.ts";

const read = {
  path: ["files", "read"], name: "files.read", kind: "object" as const,
  signature: "cant().files.read({path})", doc: "Read a file.",
};
const parcel: ModuleSource = {
  name: "parcel", origin: "repo", source: `
    function label(id) { "Identify a parcel."; return "old-" + id }
    function contents(id) { "Read a parcel."; return cant().files.read({path: label(id)}).text }
  `,
};
const load = 'import { parcel } from "cant";';
const reload = 'import { parcel } from "cant" with {reload: "true"};';

function fixture() {
  let vm = new Workspace();
  let turn = 0;
  const calls: unknown[] = [];
  const state = {
    modules: [parcel], tools: [read], calls,
    restart() { vm = new Workspace(vm.save(1 << 20)); },
    run(source: string, repl: Execute["program"]["repl"] = { op: "eval" }) {
      return vm.execute({
        type: "execute", runId: `r${++turn}`, inputs: {}, modules: state.modules,
        program: { format: "javascript", source, repl },
        bindings: { apiPaths: state.tools.map(t => t.path), languageBindings: state.tools },
      }, (path, args) => { calls.push([path, args]); return { text: "box" }; });
    },
    async ok(source: string, expected: unknown) {
      const result = await state.run(source);
      expect(result.error).toBeUndefined();
      expect(result.value).toMatchObject({ preview: JSON.stringify(expected) });
    },
    async describe(name = "parcel.label") {
      return (await state.run("", { op: "describe", name })).value;
    },
  };
  return state;
}

test("discovery merges valid signatures before paging, without binding or running project code", async () => {
  const f = fixture();
  f.modules.push(
    { ...parcel, name: "global_box", origin: "global" },
    { ...parcel, name: "archive", origin: "workspace" },
    { ...parcel, name: "broken", source: parcel.source + 'cant().files.read({path:"bad"})' },
  );
  const hints = { projectNames: ["parcel"], globalNames: ["global_box"], workspaceNames: ["archive"] };
  expect((await f.run("typeof parcel")).value).toMatchObject({ ...hints, preview: '"undefined"' });
  expect((await f.run("", { op: "search" })).value).toMatchObject({ ...hints, total: 7 });
  const label = await f.describe();
  expect(label).toMatchObject({ name: "parcel.label", doc: "Identify a parcel.", signature: "parcel.label(id)",
    origin: "repo", provenance: "module", path: ".agents/modules/javascript/parcel.js", import: load.slice(0, -1), loaded: false,
    sha256: createHash("sha256").update(parcel.source).digest("hex") });
  expect(await f.describe("global_box.label")).toMatchObject({
    origin: "global", path: "~/.agents/modules/javascript/global_box.js",
  });
  expect(await f.describe("archive.label")).toMatchObject({ origin: "workspace", path: "workspace:archive" });
  expect((await f.run("", { op: "search", query: "identify", offset: 2, limit: 1 })).value)
    .toEqual({ items: [label], total: 3, hasMore: false, nextOffset: null });
  expect((await f.run("", { op: "search", origin: "user" })).value).toMatchObject({ total: 0 });
  expect((await f.run('import { broken } from "cant"')).ok).toBe(false);
  expect(f.calls).toEqual([]);
});

test("all origins may independently reach 32 modules and 256 KiB", async () => {
  const f = fixture();
  const sources = (origin: ModuleSource["origin"]) => Array.from({ length: 32 }, (_, i) => ({
    origin, name: `${origin}${i}`, source: parcel.source.padEnd(8192),
  }));
  f.modules = [...sources("repo"), ...sources("global"), ...sources("workspace")];
  const hints = {
    projectNames: sources("repo").map(m => m.name).sort(),
    globalNames: sources("global").map(m => m.name).sort(),
    workspaceNames: sources("workspace").map(m => m.name).sort(),
  };
  expect((await f.run("0")).value).toMatchObject(hints);
  expect((await f.run("", { op: "search" })).value).toMatchObject({ ...hints, total: 193 });
  f.modules[0].source += " ";
  expect(await f.describe("repo0.label")).toMatchObject({ kind: "missing" });
  f.modules.push({ ...parcel, origin: "workspace" });
  f.modules = f.modules.map(m => ({ ...m, source: parcel.source }));
  expect(await f.describe("workspace0.label")).toMatchObject({ kind: "missing" });
});

test("imported helpers and aliases restore without source, replay or old permissions", async () => {
  const f = fixture();
  await f.ok(`${load} const saved = parcel.contents; parcel.label(7)`, "old-7");
  await f.ok(load, null);
  expect(f.calls).toEqual([]);
  await f.ok("saved(3)", "box");
  f.modules = [];
  f.tools = [];
  f.restart();
  expect(await f.describe()).toMatchObject({ loaded: true, stale: true });
  await f.ok("parcel.label(8)", "old-8");
  expect((await f.run("saved(4)")).ok).toBe(false);
  expect((await f.run("parcel.contents(4)")).ok).toBe(false);
  expect(f.calls).toEqual([[read.path, { path: "old-3" }]]);
  f.tools = [read];
  await f.ok("saved(5)", "box");
  expect(f.calls.at(-1)).toEqual([read.path, { path: "old-5" }]);
});

test("reload is explicit, atomic and owner-checked, including across a restart", async () => {
  const f = fixture();
  expect((await f.run(reload)).ok).toBe(false);
  await f.ok(`${load} const old = parcel.label; 0`, 0);
  f.modules = [{ ...parcel, origin: "workspace", source: parcel.source.replace("old-", "new-") }];
  expect((await f.run(load)).ok).toBe(false);
  expect((await f.run(reload + "parcel.label(1)")).ok).toBe(false);
  expect(await f.describe()).toMatchObject({ loaded: true, stale: true, origin: "repo" });
  await f.ok("parcel.label(1)", "old-1");
  f.restart();
  await f.ok(reload, null);
  f.restart();
  await f.ok("[parcel.label(1), old(2)]", ["new-1", "old-2"]);
  expect(await f.describe()).toMatchObject({ loaded: true, origin: "workspace" });
  f.modules = [{ ...parcel, source: parcel.source + "function bad(a, a) { 'duplicate'; }" }];
  expect((await f.run(reload)).ok).toBe(false);
  await f.ok("parcel.label(3)", "new-3");
  f.modules = [parcel];
  expect((await f.run("const parcel = 42; parcel")).value).not.toHaveProperty("projectNames");
  f.restart();
  expect((await f.run(reload)).ok).toBe(false);
  expect((await f.run(load)).ok).toBe(false);
  expect(await f.describe()).toMatchObject({ kind: "missing" });
  await f.ok("parcel", 42);
});

test("duplicate sources fail before parsing, never fall back, and preserve last good", async () => {
  const f = fixture();
  await f.ok(load, null);
  f.modules.unshift({ ...parcel, origin: "workspace", source: "{" });
  expect((await f.run(reload)).error?.message).toMatch(/Ambiguous/);
  expect((await f.run(load)).error?.message).toMatch(/Ambiguous/);
  f.restart();
  await f.ok("parcel.label(9)", "old-9");
});

test("reject malformed declarations, globals, catalog roots and unsupported directives", async () => {
  const f = fixture();
  for (const source of ["function f() {}", "function f(a=0){'bad'}", "function f(){'doc'} function f(){'doc'}",
    "function f(){`bad`}", "function f(){'bad' + 'doc'}", "async function f(){'doc'}", "function* f(){'doc'}",
    "function f({x}){'bad'}", "export function f(){'doc'}", "(".repeat(20000)]) {
    f.modules = [{ ...parcel, source }];
    expect((await f.run(load)).ok).toBe(false);
  }
  for (const name of ["cant", "inputs", "console", "files", "modules", "tools", "require"]) {
    f.modules = [{ ...parcel, name }];
    expect(await f.describe(`${name}.label`)).toMatchObject({ kind: "missing" });
    expect((await f.run(`import { ${name} } from "cant"`)).ok).toBe(false);
  }
  f.modules = [parcel];
  for (const code of ['import {parcel as other} from "cant"', load + load, load + "const parcel = 5", '0;' + load]) {
    expect((await f.run(code)).ok).toBe(false);
  }
  await f.ok("typeof parcel", "undefined");
  await f.ok('import { URL } from "url"; typeof URL', "function");
});

test("a new catalog conflict after restore fails closed without discarding ownership", async () => {
  const f = fixture();
  await f.ok(load, null);
  f.restart();
  f.tools.push({ ...read, path: ["parcel", "label"], name: "parcel.label" });
  expect((await f.run("parcel.label(7)")).error?.message).toMatch(/conflicts/);
  expect((await f.run('cant().parcel.label({})')).error?.message).toMatch(/conflicts/);
  expect(f.calls).toEqual([]);
  f.tools.pop();
  await f.ok("parcel.label(7)", "old-7");
  await f.ok('import api from "cant"; api().files.read({path:"demo"}).text', "box");
});

test("load cannot invoke poisoned globals or capture user bindings", async () => {
  const f = fixture();
  await f.ok('const secret = 41; Object.freeze = () => cant().files.read({path:"bad"}); 0', 0);
  f.modules = [{ ...parcel, source: 'function peek(){ "Check capture."; return [typeof secret, typeof later] }' }];
  await f.ok(load, null);
  await f.ok("const later = 7; parcel.peek()", ["undefined", "undefined"]);
  expect(f.calls).toEqual([]);
});
