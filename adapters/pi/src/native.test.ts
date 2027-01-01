import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import type { ExtensionAPI, ExtensionToolContext, ToolDefinition } from "@earendil-works/pi-coding-agent";
import { createCantPiExtension } from "./index.ts";
import { takeControl } from "./managed-client.ts";
import { installNative } from "./native.ts";

test("native launch requires a stamp and consumes it even on cwd mismatch", () => {
	assert.throws(() => takeControl({ CANT_REPL_GUEST: "native" }, "/workspace/demo"));
	const env = { CANT_WORKER: "1", CANT_WORKER_TURNS: "managed", CANT_WORKER_SESSION_ID: "sess_demo",
		CANT_SOCKET: "/workspace/demo/cant.sock", CANT_REPL_LAUNCH: "12345678-1234-4123-a456-123456789abc",
		CANT_REPL_GUEST: "native", CANT_MCP_CWD: "/workspace/other" };
	assert.throws(() => takeControl(env, "/workspace/demo"));
	assert.equal(env.CANT_REPL_LAUNCH, undefined);
});

test("failed initial discovery retires the native conversation", async t => {
	const dir = mkdtempSync(join(tmpdir(), "cant-native-"));
	t.after(() => rmSync(dir, { recursive: true, force: true }));
	const cwd = process.cwd();
	const hooks = new Map<string, (event: unknown, ctx: ExtensionToolContext) => Promise<unknown>>();
	const ctx = { mode: "rpc", cwd, sessionManager: { getSessionId: () => "demo", getSessionFile: () => join(dir, "session") } } as unknown as ExtensionToolContext;
	installNative({ on: hooks.set.bind(hooks) } as unknown as ExtensionAPI, { env: {
		CANT_WORKER: "1", CANT_WORKER_TURNS: "managed", CANT_WORKER_SESSION_ID: "sess_demo",
		CANT_SOCKET: join(dir, "missing.sock"), CANT_REPL_LAUNCH: "12345678-1234-4123-a456-123456789abc",
		CANT_REPL_GUEST: "native", CANT_MCP_CWD: cwd,
	} });
	await assert.rejects(hooks.get("session_start")!({ reason: "startup" }, ctx), /unavailable/);
	assert.deepEqual(await hooks.get("input")!({ source: "rpc" }, ctx), { action: "handled" });
});

test("native RPC preserves Pi tools and refreshes control tools under one launch", async t => {
	const dir = mkdtempSync(join(tmpdir(), "cant-native-"));
	const socket = join(dir, "daemon.sock");
	const cwd = process.cwd();
	const launch = "12345678-1234-4123-a456-123456789abc";
	const env = { CANT_WORKER: "1", CANT_WORKER_TURNS: "managed", CANT_WORKER_SESSION_ID: "sess_demo",
		CANT_SOCKET: socket, CANT_REPL_LAUNCH: launch, CANT_REPL_GUEST: "native", CANT_MCP_CWD: cwd };
	const calls: Record<string,unknown>[] = [];
	let names = ["cant_room", "ui_state", "read"];
	const server = createServer(async (req, res) => {
		let raw = "";
		for await (const chunk of req) raw += chunk;
		const msg = JSON.parse(raw);
		calls.push(msg);
		const reply = msg.type === "control_tools" ? { type: msg.type, tools: names.map(name => ({
			name, description: "Fixture", input_schema: { type: "object" },
		})) } : msg.tool === "cant_room" ? { type: msg.type, ok: true, value: 42 } : { type: msg.type, ok: false, error: "detached" };
		res.end(JSON.stringify(reply));
	});
	server.listen(socket);
	await once(server, "listening");
	t.after(() => { server.close(); rmSync(dir, { recursive: true, force: true }); });
	const hooks = new Map<string, (event: unknown, ctx: ExtensionToolContext) => unknown>();
	const native = ["read", "edit", "write", "bash", "codemode"];
	let active = [...native];
	const tools = new Map<string, ToolDefinition>();
	const commands: string[] = [];
	const pi = {
		on: hooks.set.bind(hooks), registerTool: (tool: ToolDefinition) => tools.set(tool.name, tool),
		getAllTools: () => [...native, ...tools.keys()].map(name => ({ name })),
		getActiveTools: () => active, setActiveTools: (names: string[]) => { active = names; },
		registerCommand: (name: string) => commands.push(name),
	} as unknown as ExtensionAPI;
	const ctx = { mode: "rpc", cwd, sessionManager: { getSessionId: () => "demo", getSessionFile: () => join(dir, "session") } } as unknown as ExtensionToolContext;
	await createCantPiExtension({ env, disabledNamespaces: ["jobs"] })(pi);
	assert.equal(env.CANT_REPL_LAUNCH, undefined);
	await hooks.get("session_start")!({ reason: "startup" }, ctx);
	assert.deepEqual(commands, ["cant-native-v1"]);
	assert.deepEqual([...tools.keys()], ["cant_room", "ui_state"]);
	assert.deepEqual(active, [...native, "cant_room", "ui_state"]);
	const invoke = async (name: string, args?: { action: string }) => tools.get(name)!.execute("call", args, undefined, undefined, ctx);
	const result = await invoke("cant_room", { action: "list" });
	assert.deepEqual(result.content, [{ type: "text", text: "42" }]);
	assert.equal(result.isError, false);
	const scope = { launch, cwd, session_id: "sess_demo", disabled_namespaces: ["jobs"] };
	assert.deepEqual(calls, [{ type: "control_tools", ...scope }, { type: "control_call", ...scope, tool: "cant_room", arguments: { action: "list" } }]);
	assert.equal((await invoke("ui_state")).isError, true);
	assert.deepEqual(calls.at(-1), { type: "control_call", ...scope, tool: "ui_state", arguments: {} });
	names = ["cant_room", "ui_read"];
	await hooks.get("input")!({ source: "rpc" }, ctx);
	assert.deepEqual(active, [...native, "cant_room", "ui_read"]);
	await assert.rejects(invoke("ui_state"), /Inactive/);
	server.close();
	await assert.rejects(invoke("cant_room"), /unavailable/);
});
