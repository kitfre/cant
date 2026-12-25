import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate } from "node:timers/promises";
import type { ExtensionAPI, ExtensionToolContext, ToolDefinition } from "@earendil-works/pi-coding-agent";
import type { ReplRequest } from "./client.ts";
import { collectForwardedEnv, createCantPiExtension, type CantPiOptions } from "./index.ts";
import type { ManagedClient } from "./managed-client.ts";
import { installManaged, managedClient } from "./managed.ts";

const cwd = "/workspace/demo";
const path = "/extensions/cant/index.ts";
const launch = () => ({
	CANT_WORKER: "1", CANT_WORKER_TURNS: "managed", CANT_WORKER_SESSION_ID: "worker-1",
	CANT_SOCKET: "/workspace/demo/daemon.sock", CANT_REPL_LAUNCH: "021fb6f1-087f-4a93-a29d-e50d2cfbd0e4",
});
const info = { name: "repl", description: "Janet (doc files/read)", inputSchema: {} };
const ok = { text: "42", isError: false, workspaceId: "ws", generation: 0, status: "ok" };
function gate() {
	let release!: () => void;
	const wait = new Promise<void>(resolve => { release = resolve; });
	return { wait, release };
}

function fixture(overrides: Partial<ManagedClient> = {}) {
	const transport = new AbortController();
	const requests: ReplRequest[] = [];
	const state = {
		active: ["read", "repl", "bash", "mcp__fixture"], attachments: 0,
		id: "pi-conversation", file: "/workspace/demo/session.jsonl", mode: "rpc", cwd,
		path, codeSource: "builtin", callable: true,
	};
	const client: ManagedClient = {
		guest: "janet", cwd, closed: transport.signal, close: () => transport.abort(),
		async negotiate() { return info; },
		async attach() { state.attachments++; },
		async repl(req) { requests.push(req); return ok; },
		...overrides,
	};
	const hooks = new Map<string, (event: unknown, ctx: ExtensionToolContext) => unknown>();
	const commands = new Map<string, string>();
	const tools: ToolDefinition[] = [];
	const pi = {
		on: hooks.set.bind(hooks),
		registerCommand(name: string, command: { description: string }) { commands.set(name, command.description); },
		registerTool(tool: ToolDefinition) { tools.push(tool); },
		getActiveTools: () => [...state.active],
		setActiveTools(names: string[]) { state.active = names; },
		getAllTools: () => [
			{ ...tools[0], sourceInfo: { path: state.path, source: "local" } },
			{ name: "codemode", sourceInfo: { path: "builtin:codemode", source: state.codeSource } },
		],
	} as unknown as ExtensionAPI;
	const ctx = {
		get mode() { return state.mode; }, get cwd() { return state.cwd; }, hasUI: true,
		sessionManager: { getSessionId: () => state.id, getSessionFile: () => state.file },
		get tools() { return state.callable ? [tools[0]] : []; },
	} as unknown as ExtensionToolContext;
	const emit = (name: string, event = {}) => hooks.get(name)!(event, ctx);
	const input = () => emit("input", { source: "rpc", text: "work" });
	const start = async (reason = "startup") => {
		await installManaged(pi, client, path);
		emit("session_start", { reason });
	};
	const prompt = (hiddenTools: string[] = []) => {
		const skill = (name: string) => ({ name, description: "Read a fixture.", filePath: `/skills/${name}/SKILL.md` });
		const systemPromptOptions = {
			selectedTools: [...state.active], hiddenTools, promptGuidelines: [] as string[], sections: {} as Record<string, string>,
			skills: [skill("demo"), { ...skill("manual"), disableModelInvocation: true }, skill("cant-repl")],
		};
		emit("before_agent_start", { messageType: "user", systemPromptOptions });
		return systemPromptOptions;
	};
	const preflight = (toolCallId: string, input: unknown, parentToolCallId?: string, toolName = "repl") =>
		emit("tool_call", { toolName, toolCallId, parentToolCallId, input }) as { block: boolean } | undefined;
	const run = (id: string, args: ReplRequest, signal?: AbortSignal) => tools[0]!.execute(id, args, signal, undefined, ctx);
	return { start, state, tools, commands, emit, input, prompt, preflight, run, requests, client };
}

test("await negotiation, then mark only after RPC startup; attach only on ordinary RPC input", async () => {
	const negotiation = gate(), ack = gate();
	let attaches = 0;
	const f = fixture({ async negotiate() { await negotiation.wait; return info; }, async attach() { attaches++; await ack.wait; } });
	const ready = f.start();
	assert.equal(f.tools.length, 0);
	assert.equal(f.commands.size, 0);
	negotiation.release();
	await ready;
	assert.deepEqual([...f.commands], [["cant-janet-v1", "Cant managed Janet v1"]]);
	assert.deepEqual(f.tools.map(tool => tool.description), [info.description]);
	assert.deepEqual(f.state.active, ["repl"]);
	const args = { op: "history" } as const;
	assert.ok(f.preflight("early", args)?.block);
	assert.deepEqual(await f.emit("input", { source: "extension", text: "work" }), { action: "handled" });
	assert.deepEqual(await f.emit("input", { source: "rpc", text: "  /cmd" }), { action: "handled" });
	assert.equal(attaches, 0);
	const pending = f.input();
	assert.equal(attaches, 1);
	assert.ok(f.preflight("before-ack", args)?.block);
	ack.release();
	assert.deepEqual(await pending, { action: "continue" });
	const prompt = f.prompt();
	assert.match(prompt.sections.skills!, /Use repl.*files\/read.*Janet/);
	assert.match(prompt.sections.skills!, /<name>demo<\/name>.*\/skills\/demo\/SKILL.md/s);
	assert.match(prompt.sections.skills!, /<name>cant-repl<\/name>.*\/skills\/cant-repl\/SKILL\.md/s);
	assert.doesNotMatch(prompt.sections.skills!, /manual/);
	assert.equal(f.preflight("after", args), undefined);
	await f.run("after", args);
	assert.deepEqual(f.requests, [args]);
});

test("PsychoScript marker, tool and skill reader match the launch, including codemode-only turns", async () => {
	const description = "Persistent PsychoScript JavaScript REPL. Example: cant().files.read({path: 'README.md'}).text";
	const f = fixture({ guest: "psychoscript", async negotiate() { return { ...info, description }; } });
	f.state.active.push("codemode");
	await f.start();
	assert.deepEqual([...f.commands], [["cant-psychoscript-v1", "Cant managed PsychoScript v1"]]);
	assert.equal(f.tools[0].label, "Cant PsychoScript REPL");
	assert.match(f.tools[0].promptSnippet!, /PsychoScript/);
	assert.equal(f.tools[0].description, description);
	await f.input();
	const prompt = f.prompt();
	assert.match(prompt.promptGuidelines[0], /shares the PsychoScript workspace/);
	assert.match(prompt.sections.skills, /Use repl.*cant\(\)\.files\.read\(\{path: ".*"\}\)\.text \(PsychoScript\)/);
	assert.doesNotMatch(prompt.sections.skills, /Janet|files\/read/);
	assert.ok(f.preflight("bad", { op: "reset", language: "janet" })?.block);
	f.emit("agent_settled");
	await f.input();
	assert.match(f.prompt(["repl"]).sections.skills, /tools\.repl.*cant\(\)\.files\.read/);
	assert.equal(f.state.attachments, 1);
});

test("unavailable, excluded or shadowed tools, wrong session and reload never publish the marker", async () => {
	const failed = fixture({ async negotiate() { throw new Error("schema"); } });
	await assert.rejects(failed.start(), /schema/);
	assert.equal(failed.tools.length, 0);
	assert.ok(failed.client.closed.aborted);
	for (const bad of [
		{ mode: "tui" }, { mode: "print" }, { file: "" }, { id: " " }, { cwd: "/workspace/elsewhere" },
		{ active: ["read"] }, { path: "/other/index.ts" }, { active: ["repl", "codemode"], codeSource: "local" },
	]) {
		const f = fixture();
		Object.assign(f.state, bad);
		await f.start();
		assert.ok(f.client.closed.aborted);
		assert.equal(f.commands.size, 0);
		assert.deepEqual(await f.input(), { action: "handled" });
		assert.equal(f.state.attachments, 0);
	}
	const reload = fixture();
	await reload.start("reload");
	assert.equal(reload.commands.size, 0);
});

test("late ACK cannot restore a changed or closed conversation", async () => {
	for (const change of ["id", "file", "cwd", "shutdown", "switch", "tree", "fork", "closed"]) {
		const ack = gate();
		const f = fixture({ async attach() { await ack.wait; } });
		await f.start();
		const pending = f.input();
		if (change === "id" || change === "file" || change === "cwd") f.state[change] += "-different";
		else {
			if (change === "closed") f.client.close();
			else if (change === "shutdown") f.emit("session_shutdown");
			else assert.deepEqual(f.emit(`session_before_${change}`), { cancel: true });
			assert.ok(f.client.closed.aborted);
		}
		ack.release();
		assert.deepEqual(await pending, { action: "handled" });
		assert.ok(f.client.closed.aborted);
		assert.ok(f.preflight("late", { op: "close" })?.block);
		assert.deepEqual(f.requests, []);
	}
});

test("direct and codemode-only prompts gate the actual nested calls, not just selected names", async () => {
	const f = fixture();
	f.state.active.push("codemode");
	await f.start();
	assert.equal(f.state.attachments, 0);
	assert.deepEqual(await Promise.all([f.input(), f.input()]), [{ action: "continue" }, { action: "handled" }]);
	assert.equal(f.state.attachments, 1);
	assert.match(f.prompt().promptGuidelines[0]!, /Prefer direct repl/);
	f.emit("agent_settled");
	assert.ok(f.preflight("late", { op: "reset" })?.block);
	assert.deepEqual(await f.input(), { action: "continue" });
	assert.equal(f.state.attachments, 1);
	assert.match(f.prompt(["repl"]).sections.skills!, /tools\.repl.*files\/read.*Janet/);
	const args = { op: "eval", code: "42" } as const;
	assert.ok(f.preflight("direct", args)?.block);
	assert.ok(f.preflight("script/1", args, "script")?.block);
	assert.equal(f.preflight("script", {}, undefined, "codemode"), undefined);
	for (const name of ["mcp__fixture", "read", "codemode", "tool_search"]) {
		assert.ok(f.preflight("script/2", {}, "script", name)?.block);
	}
	assert.equal(f.preflight("script/3", args, "script"), undefined);
	await f.run("script/3", args);
	assert.equal(f.preflight("script/stale", args, "script"), undefined);
	f.emit("tool_execution_end", { toolCallId: "script" });
	await assert.rejects(f.run("script/stale", args), /Inactive/);
	assert.ok(f.preflight("script/4", args, "script")?.block);
	assert.deepEqual(f.requests, [args]);
});

test("missing reader, unavailable callable, or changed selection cannot grant access", async () => {
	const f = fixture({ async negotiate() { return { ...info, description: "Janet" }; } });
	await f.start();
	await f.input();
	assert.equal(f.prompt().sections.skills, undefined);
	const args = { op: "close" } as const;
	assert.equal(f.preflight("a", args), undefined);
	f.state.callable = false;
	await assert.rejects(f.run("a", args), /Inactive/);
	f.state.active.push("read");
	assert.ok(f.preflight("b", args)?.block);
	assert.ok(f.client.closed.aborted);
	assert.deepEqual(f.requests, []);
});

test("reject cross-operation, routing and mutated arguments, and consume each approval once", async () => {
	const f = fixture();
	await f.start();
	await f.input();
	f.prompt();
	for (const bad of [
		{ op: "other" }, { op: "describe" }, { op: "history", limit: 51 }, { op: "eval" },
		{ op: "eval", code: "42", sessionId: "other" }, { op: "close", code: "42" },
	]) assert.ok(f.preflight("invalid", bad)?.block);
	const args = { op: "eval", code: "42", inputs: { key: "first" } } as const;
	assert.equal(f.preflight("a", args), undefined);
	await assert.rejects(f.run("a", { ...args, inputs: { key: "other" } }), /Unapproved/);
	await assert.rejects(f.run("a", args), /Unapproved/);
	assert.equal(f.preflight("b", args), undefined);
	f.state.id = "another";
	await assert.rejects(f.run("b", args), /Inactive/);
	assert.deepEqual(f.requests, []);
});

for (const outcome of ["serial", "queued abort", "in-flight abort", "changed file"]) {
	test(`parallel REPL calls: ${outcome}`, async () => {
		const first = gate();
		const calls: ReplRequest[] = [];
		const f = fixture({ async repl(req) { calls.push(req); await first.wait; return ok; } });
		await f.start();
		await f.input();
		f.prompt();
		const a = new AbortController(), b = new AbortController();
		const evaluate = { op: "eval", code: "1" } as const;
		const reset = { op: "reset" } as const;
		assert.equal(f.preflight("one", evaluate), undefined);
		assert.equal(f.preflight("two", reset), undefined);
		const pending = Promise.allSettled([f.run("one", evaluate, a.signal), f.run("two", reset, b.signal)]);
		await setImmediate();
		assert.deepEqual(calls, [evaluate]);
		if (outcome === "queued abort") b.abort();
		if (outcome === "changed file") f.state.file += "-other";
		if (outcome === "in-flight abort") {
			a.abort();
			assert.ok(f.client.closed.aborted);
		}
		first.release();
		const [one, two] = await pending;
		const retired = outcome === "in-flight abort" || outcome === "changed file";
		assert.equal(one.status, retired ? "rejected" : "fulfilled");
		assert.equal(two.status, outcome === "serial" ? "fulfilled" : "rejected");
		assert.equal(f.client.closed.aborted, retired);
		assert.deepEqual(calls, outcome === "serial" ? [evaluate, reset] : [evaluate]);
	});
}

test("managed options cannot switch endpoint, widen namespaces or select legacy behavior", () => {
	const unsupported: CantPiOptions[] = [
		{ socketPath: "/other" }, { defaultLanguage: "monty" }, { defaultMode: "hybrid" }, { defaultMode: "off" },
		{ disabledNamespaces: ["files"] }, { binaryPath: "other" }, { defaultDriver: "pi" }, { descriptionWaitMs: 5 },
	];
	for (const options of unsupported) {
		const env = launch();
		assert.throws(() => managedClient({ ...options, env }), /Unsupported/);
		assert.equal(Object.hasOwn(env, "CANT_REPL_LAUNCH"), false);
	}
	assert.throws(() => managedClient({ env: { ...launch(), CANT_REPL_GUEST: "psychoscript" }, defaultLanguage: "janet" }), /Unsupported/);
	assert.throws(() => managedClient({ env: launch(), defaultLanguage: "psychoscript" }), /Unsupported/);
	const env = launch();
	managedClient({ env, defaultLanguage: "janet", socketPath: env.CANT_SOCKET, defaultMode: "strict" }).close();
});

test("a consumed process stamp survives failed startup, options.env masking and reload; never forward it", () => {
	const pi = {} as ExtensionAPI;
	assert.deepEqual(collectForwardedEnv({
		...launch(), CANT_REPL_GUEST: "psychoscript", CANT_FORWARD_ENV: "CANT_REPL_LAUNCH,CANT_REPL_GUEST",
	}), {});
	assert.throws(() => createCantPiExtension({ defaultLanguage: "psychoscript", env: {} })(pi), /managed launch/);
	assert.throws(() => createCantPiExtension({ defaultLanguage: "janet", env: {} })(pi), /managed launch/);
	process.env.CANT_REPL_GUEST = "psychoscript";
	process.env.CANT_REPL_LAUNCH = "";
	assert.throws(() => createCantPiExtension({ env: {} })(pi), /override/);
	assert.equal(Object.hasOwn(process.env, "CANT_REPL_LAUNCH"), false);
	assert.equal(Object.hasOwn(process.env, "CANT_REPL_GUEST"), false);
	assert.throws(() => createCantPiExtension()(pi), /fresh process/);
	const env = launch();
	assert.throws(() => createCantPiExtension({ env })(pi), /fresh process/);
	assert.equal(Object.hasOwn(env, "CANT_REPL_LAUNCH"), false);
});
