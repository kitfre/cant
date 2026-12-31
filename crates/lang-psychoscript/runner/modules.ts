import { createHash } from "node:crypto";
import { globalNames, parseProgram, type Runtime } from "psychoscript";

export type ModuleSource = { name: string; origin: "repo" | "global" | "workspace"; source: string };
type Module = {
  name: string;
  origin: ModuleSource["origin"];
  sha256: string;
  exports: { name: string; params: string[]; doc: string }[];
};
type Candidate = { info: Module; declaration: () => string };
export const MODULES_SNAPSHOT_SCHEMA = "cant-psychoscript-modules-v1";
type Loaded = Module & { cellId: string };

const reserved = new Set([...globalNames, "cant", "inputs", "tools", "modules", "arguments", "eval", "await", "yield"]);
const identifier = /^[a-zA-Z_$][a-zA-Z0-9_$]{0,63}$/;

// PS resolves unknown names dynamically against *future* session declarations.
// Bind non-global names to omitted parameters in the enclosing closure. The
// module's own declarations and function locals naturally take precedence.
function shadows(tree: unknown, exports: Module["exports"]) {
  const names = new Set<string>();
  function visit(node: unknown) {
    if (!node || typeof node !== "object") return;
    if ("type" in node && node.type === "Identifier" && "name" in node && typeof node.name === "string") {
      names.add(node.name);
      return;
    }
    for (const child of Object.values(node)) visit(child);
  }
  visit(tree);
  names.delete("cant");
  for (const e of exports) names.delete(e.name);
  // A property key may be a keyword rather than a legal parameter.
  return [...names].filter(n => !globalNames.has(n) && parseProgram(`(${n}) => 0`).ok);
}

// Only the guest parser ever sees project code. Discovery never creates a
// session or evaluates even the function declarations.
function parse({ name, origin, source }: ModuleSource): Candidate | undefined {
  if (Buffer.byteLength(source) > 64 << 10 || source.includes("\0")) return;
  const parsed = parseProgram(source);
  if (!parsed.ok || !parsed.program.body.length || parsed.program.body.length > 64) return;
  const exports: Module["exports"] = [];
  const declarations: string[] = [];
  for (const fn of parsed.program.body) {
    if (fn.type !== "FunctionDeclaration" || fn.async || fn.generator || !fn.id || fn.params.length > 32) return;
    const key = fn.id.name;
    if (!identifier.test(key) || reserved.has(key) || exports.some(e => e.name === key)) return;
    const params: string[] = [];
    for (const param of fn.params) {
      if (param.type !== "Identifier" || !identifier.test(param.name) || params.includes(param.name)) return;
      params.push(param.name);
    }
    const first = fn.body.body[0];
    if (first?.type !== "ExpressionStatement" || first.directive === undefined || first.expression.type !== "Literal") return;
    const doc = first.expression.value;
    if (typeof doc !== "string" || !doc.trim() || !doc.isWellFormed() || Buffer.byteLength(doc) > 4096) return;
    exports.push({ name: key, params, doc });
    declarations.push(source.slice(fn.start, fn.end));
  }
  // No call through mutable globals (even Object.freeze could have been
  // replaced). The only call during staging is the generated closure itself.
  const declaration = () => {
    const properties = exports.map(e => `get ${e.name}() { return ${e.name} }`);
    const parameters = shadows(parsed.program, exports);
    return `const ${name} = ((${parameters.join(",")}) => {\n${declarations.join("\n")}\nreturn {${properties.join(",")}};\n})(); 0`;
  };
  const sha256 = createHash("sha256").update(source).digest("hex");
  return { info: { name, origin, sha256, exports }, declaration };
}

function directive(source: string) {
  const parsed = parseProgram(source);
  if (!parsed.ok) return; // Preserve ordinary interpreter diagnostics.
  const { body } = parsed.program;
  const imports = body.filter(node => node.type === "ImportDeclaration" && node.source.value === "cant" &&
    node.specifiers.some(s => s.type === "ImportSpecifier"));
  if (!imports.length) return;
  const first = body[0];
  if (first.type !== "ImportDeclaration" || first !== imports[0] || imports.length !== 1 || first.specifiers.length !== 1) {
    throw new Error('Start the cell with one import { name } from "cant"');
  }
  const [spec] = first.specifiers;
  if (spec.type !== "ImportSpecifier" || spec.imported.type !== "Identifier" || spec.local.start !== spec.imported.start) {
    throw new Error("Module imports cannot be aliased");
  }
  const [attr] = first.attributes;
  if (attr && (first.attributes.length !== 1 || attr.key.type !== "Identifier" || attr.key.name !== "reload" ||
      attr.value.value !== "true" || body.length !== 1)) {
    throw new Error('Reload in a separate cell using with { reload: "true" }');
  }
  return { name: spec.local.name, reload: !!attr, rest: body.length === 1 ? "null" : source.slice(first.end) };
}

// A fresh view for one Execute. The only durable data here are the loaded
// signatures/owners in the session's host metadata (null on older images).
export class Modules {
  readonly #candidates = new Map<string, Candidate | string>();
  readonly #loaded = new Map<string, Loaded>();
  readonly #bindings: ReadonlyArray<Runtime.SessionBinding>;

  constructor(private readonly session: Runtime.Session, private readonly run: Runtime.Run,
              sources: ModuleSource[], roots: string[]) {
    this.#bindings = session.bindings();
    const occupied = new Map(this.#bindings.map(b => [b.name, b.cellId]));
    const blocked = new Set([...reserved, ...roots]);
    for (const item of (run.metadata ?? []) as Loaded[]) {
      // A subsequent user declaration, even another const, has a new cell.
      if (occupied.get(item.name) !== item.cellId) continue;
      // JS expressions differ, but the discovery path would be identical.
      if (blocked.has(item.name)) throw new Error(`Loaded module ${item.name} conflicts with the current catalog`);
      this.#loaded.set(item.name, item);
    }
    for (const origin of ["repo", "global", "workspace"]) {
      const group = sources.filter(s => s.origin === origin);
      if (group.length > 32 || group.reduce((n, s) => n + Buffer.byteLength(s.source), 0) > 256 << 10) return;
    }
    const names = new Set<string>();
    for (const { name } of sources) {
      if (names.has(name)) this.#candidates.set(name, "Ambiguous module: duplicate module sources exist");
      names.add(name);
    }
    for (const source of sources) {
      const { name } = source;
      if (this.#candidates.has(name)) continue;
      if (!/^[a-z][a-z0-9_]{0,47}$/.test(name) || blocked.has(name) ||
          (occupied.has(name) && !this.#loaded.has(name)) || !parseProgram(`"use strict"; const ${name} = 0`).ok) {
        this.#candidates.set(name, "Reserved or already bound module name");
        continue;
      }
      let candidate;
      try { candidate = parse(source); } catch { /* e.g. parser recursion limit */ }
      this.#candidates.set(name, candidate ?? "Expected only plain functions with positional parameters and a first string literal doc");
    }
  }

  hints() {
    const projectNames: string[] = [], globalModuleNames: string[] = [], workspaceNames: string[] = [];
    // An ordinary declaration later in this submission can occupy a candidate root.
    const current = new Map(this.session.bindings().map(b => [b.name, b.cellId]));
    for (const candidate of this.#candidates.values()) {
      if (typeof candidate === "string") continue;
      const { name, origin } = candidate.info;
      if (current.get(name) === this.#loaded.get(name)?.cellId) {
        (origin === "repo" ? projectNames : origin === "global" ? globalModuleNames : workspaceNames).push(name);
      }
    }
    return {
      ...(projectNames.length && { projectNames: projectNames.sort() }),
      ...(globalModuleNames.length && { globalNames: globalModuleNames.sort() }),
      ...(workspaceNames.length && { workspaceNames: workspaceNames.sort() }),
    };
  }

  owns(name: string) { return this.#loaded.has(name); }

  rows(inspect: boolean) {
    const names = new Set([...this.#candidates.keys(), ...this.#loaded.keys()]);
    return [...names].flatMap(module => {
      if (inspect && !this.owns(module)) return [];
      const candidate = this.#candidates.get(module);
      const available = typeof candidate === "string" ? undefined : candidate?.info;
      const loaded = this.#loaded.get(module);
      const info = loaded ?? available;
      if (!info) return [];
      const { sha256, origin } = info;
      return info.exports.map(e => ({
        name: `${module}.${e.name}`, signature: `${module}.${e.name}(${e.params.join(", ")})`, doc: e.doc,
        origin, module, provenance: "module", kind: "binding", type: "function", initialized: !!loaded, loaded: !!loaded,
        path: origin === "repo" ? `.agents/modules/javascript/${module}.js` : origin === "global" ? `~/.agents/modules/javascript/${module}.js` : `workspace:${module}`,
        import: `import { ${module} } from "cant"`, sha256,
        ...(loaded && (available?.sha256 !== sha256 || available.origin !== origin) &&
          { stale: true, availableSha256: available?.sha256 }),
      }));
    });
  }

  async prepare(source: string): Promise<string> {
    const request = directive(source);
    if (!request) return source;
    const { name, reload, rest } = request;
    const candidate = this.#candidates.get(name);
    if (!candidate || typeof candidate === "string") throw new Error(`${name}: ${candidate ?? "Module unavailable"}`);
    const loaded = this.#loaded.get(name);
    if (reload && !loaded) throw new Error(`${name}: import before reloading`);
    if (!reload && loaded) {
      if (loaded.sha256 !== candidate.info.sha256 || loaded.origin !== candidate.info.origin) {
        throw new Error(`${name}: source changed; reload explicitly`);
      }
      return rest;
    }
    // PS imports are cell-local. Publish one persistent const instead. During
    // this cell no tool grant is active. Hide user declarations of built-ins
    // from PS lexical resolution so it uses global lookup. Uninitialized
    // declarations roll back to the previous cell on compilation/eval failure.
    const bindings = Object.fromEntries(this.#bindings.filter(b => globalNames.has(b.name)).map(b => [b.name, null]));
    const result = await this.session.eval(candidate.declaration(), { bindings });
    if (!result.ok) throw new Error(result.error.message);
    const { cellId } = this.session.bindings().find(b => b.name === name)!;
    this.#loaded.set(name, { ...candidate.info, cellId });
    this.run.metadata = [...this.#loaded.values()];
    return rest;
  }
}
