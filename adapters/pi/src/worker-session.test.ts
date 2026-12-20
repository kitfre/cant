import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { setImmediate } from "node:timers/promises";
import type {
	BeforeAgentStartEvent,
	ExtensionAPI,
	ExtensionContext,
	ExtensionToolContext,
	ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { CantClient, type DaemonEvent, type SubscribeOptions, type WorkspaceKey } from "./client.ts";
import { collectForwardedEnv, createCantPiExtension, resolveSessionIdentity } from "./index.ts";
import { workerLoadout } from "./pi-bridge.ts";

test.beforeEach((t) => {
	if ("mock" in t) t.mock.method(CantClient.prototype, "ping", async () => ({ languages: ["steel"] }));
});

test("resolveSessionIdentity honors CANT_WORKER_SESSION_ID only when CANT_WORKER=1", () => {
	const worker = resolveSessionIdentity({ CANT_WORKER: "1", CANT_WORKER_SESSION_ID: "sess_abc123" });
	assert.deepEqual(worker, { sessionId: "sess_abc123", isWorker: true });

	const nonWorker = resolveSessionIdentity({ CANT_WORKER_SESSION_ID: "sess_abc123" });
	assert.equal(nonWorker.isWorker, false);
	assert.match(nonWorker.sessionId, /^pi-[0-9a-f-]{12}$/);
});

test("collectForwardedEnv forwards CANT_ROOM_CHANNEL", () => {
	const env = collectForwardedEnv({ CANT_ROOM_CHANNEL: "ch-7", UNRELATED: "nope" });
	assert.deepEqual(env, { CANT_ROOM_CHANNEL: "ch-7" });
});

test("before_agent_start awaits initial repl description refresh before Turn 1", async (t) => {
	let resolveInfo!: (description: string) => void;
	const infoPromise = new Promise<string>((resolve) => {
		resolveInfo = resolve;
	});
	const seenSessionIds: string[] = [];
	const subscribeOpts: (number | SubscribeOptions | undefined)[] = [];

	t.mock.method(CantClient.prototype, "attachAdapter", async (handlers: { sessionId: string }) => {
		seenSessionIds.push(handlers.sessionId);
		return { adapterId: "a1", updateCapabilities() {}, close() {} };
	});
	t.mock.method(
		CantClient.prototype,
		"subscribe",
		async (sid: string, _onEvent: (ev: DaemonEvent) => void, opts?: number | SubscribeOptions) => {
			seenSessionIds.push(sid);
			subscribeOpts.push(opts);
			return () => {};
		},
	);
	t.mock.method(CantClient.prototype, "toolInfo", async (opts?: { sessionId?: string }) => {
		if (opts?.sessionId) seenSessionIds.push(opts.sessionId);
		return { name: "repl", description: await infoPromise, inputSchema: {} };
	});

	let sessionStart: ((ev: unknown, ctx: ExtensionContext) => void) | undefined;
	let beforeStart: ((ev: BeforeAgentStartEvent, ctx: ExtensionContext) => Promise<void> | void) | undefined;
	let latestReplDesc = "";
	const pi = {
		registerCommand() {},
		registerTool(def: ToolDefinition) {
			if (def.name === "repl") latestReplDesc = def.description;
		},
		getActiveTools() {
			return ["repl"];
		},
		setActiveTools() {},
		sendMessage() {},
		on(name: string, handler: (...args: unknown[]) => unknown) {
			if (name === "session_start") sessionStart = handler as typeof sessionStart;
			if (name === "before_agent_start") beforeStart = handler as typeof beforeStart;
		},
	} as unknown as ExtensionAPI;

	createCantPiExtension({
		env: { CANT_WORKER: "1", CANT_WORKER_SESSION_ID: "sess_worker_42", CANT_ROOM_CHANNEL: "ch-1" },
		descriptionWaitMs: 500,
	})(pi);

	const ctx = { cwd: process.cwd(), hasUI: false, mode: "rpc" } as unknown as ExtensionContext;
	sessionStart?.({}, ctx);

	let finished = false;
	const startPromise = Promise.resolve(
		beforeStart?.(
			{
				type: "before_agent_start",
				messageType: "user",
				prompt: "hi",
				systemPrompt: "",
				systemPromptOptions: {
					cwd: process.cwd(),
					selectedTools: ["repl"],
					hiddenTools: [],
					toolSnippets: {},
					toolGuidelines: {},
					promptGuidelines: [],
					appendSystemPrompt: "",
					sections: {},
					contextFiles: [],
					skills: [],
				},
			},
			ctx,
		),
	).then(() => {
		finished = true;
	});

	await new Promise((r) => setTimeout(r, 15));
	assert.equal(finished, false, "before_agent_start should wait for toolInfo description refresh");

	resolveInfo("Full Steel capability catalog");
	await startPromise;
	assert.equal(finished, true);
	assert.equal(latestReplDesc, "Full Steel capability catalog");
	assert.deepEqual(seenSessionIds, ["sess_worker_42", "sess_worker_42", "sess_worker_42"]);
	assert.equal((subscribeOpts[0] as SubscribeOptions | undefined)?.includeChannelUpdates, false);
});

test("failed subscription warns once for the attached socket and retries without restarting Cant", async (t) => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	const socketPath = "/workspace/demo/room 'one'\n.sock";
	t.mock.method(CantClient.prototype, "attachAdapter", async () => ({
		adapterId: "demo", updateCapabilities() {}, close() {},
	}));
	t.mock.method(CantClient.prototype, "toolInfo", async () => ({ name: "repl", description: "Demo", inputSchema: {} }));
	const subscribe = t.mock.method(CantClient.prototype, "subscribe", async () => {
		throw new Error("Subscribe rejected");
	});
	const request = t.mock.method(CantClient.prototype, "request", async () => ({ type: "ok" }));
	const notify = t.mock.fn();
	let start!: (event: unknown, ctx: ExtensionContext) => void;
	createCantPiExtension({ socketPath, env: {} })({
		registerCommand() {}, registerTool() {}, getActiveTools: () => ["repl"], setActiveTools() {},
		on(name: string, handler: typeof start) {
			if (name === "session_start") start = handler;
		},
	} as unknown as ExtensionAPI);
	start({}, { cwd: "/workspace/demo", hasUI: true, mode: "rpc", ui: { notify, setStatus() {} } } as unknown as ExtensionContext);
	await setImmediate();
	assert.equal(notify.mock.callCount(), 1);
	const [message] = notify.mock.calls[0]!.arguments;
	assert.match(message, /notifications.*Subscribe rejected/);
	assert.ok(message.includes(JSON.stringify(socketPath)));
	assert.match(message, /cant --socket <path> restart.*\/reload.*discards shared jobs and REPL state/);
	t.mock.timers.tick(250);
	await setImmediate();
	assert.equal(subscribe.mock.callCount(), 2);
	assert.equal(notify.mock.callCount(), 1);
	assert.equal(request.mock.callCount(), 0);
});

const workerEnv = { CANT_WORKER: "1", CANT_WORKER_SESSION_ID: "sess_demo" };
const managedEnv = { ...workerEnv, CANT_WORKER_TURNS: "managed" };

async function jobSession(t: TestContext, env: NodeJS.ProcessEnv) {
	t.mock.method(CantClient.prototype, "attachAdapter", async () => ({
		adapterId: "demo", updateCapabilities() {}, close() {},
	}));
	t.mock.method(CantClient.prototype, "toolInfo", async () => ({ name: "repl", description: "Demo", inputSchema: {} }));
	const subscribe = t.mock.method(CantClient.prototype, "subscribe", async () => () => {});
	const listJobs = t.mock.method(CantClient.prototype, "listJobs", async () => []);
	const listChannels = t.mock.method(CantClient.prototype, "listChannels", async () => []);
	const request = t.mock.method(CantClient.prototype, "request", async () => ({ type: "ok" }));
	const sendMessage = t.mock.fn();
	let start!: (event: unknown, ctx: ExtensionContext) => void;
	createCantPiExtension({ env })({
		registerCommand() {},
		registerTool() {},
		getActiveTools: () => ["repl"],
		setActiveTools() {},
		sendMessage,
		on(name: string, handler: typeof start) {
			if (name === "session_start") start = handler;
		},
	} as unknown as ExtensionAPI);
	start({}, { cwd: "/workspace/demo", hasUI: false, mode: "rpc" } as ExtensionContext);
	await setImmediate();
	const [, emit, options] = subscribe.mock.calls[0]!.arguments;
	assert.ok(emit);
	if (env.CANT_WORKER === "1") {
		assert.equal((options as SubscribeOptions).includeChannelUpdates, false);
		assert.equal(listJobs.mock.callCount(), 0);
		assert.equal(listChannels.mock.callCount(), 0);
	}
	const complete = (notify: string) => emit({
		event: "job_completed",
		notice: { jobId: "bg-1", kind: "background", name: "check", status: "completed", summary: "Checks passed", notify, revision: "abc4567", logHint: '(jobs/tail "bg-1")' },
	});
	return { emit, complete, request, sendMessage };
}

test("ordinary workers ignore channel messages but still deliver Pi follow-ups without polling", async (t) => {
	const { emit, complete, sendMessage, request } = await jobSession(t, workerEnv);
	emit({
		event: "channel_message",
		notice: {
			channelId: "ch-1",
			channelName: "workbench",
			seq: 1,
			from: "human",
			fromHandle: "river",
			fromHarness: "emu",
			body: "hello",
			truncated: false,
			timestampMs: 1,
		},
	});
	assert.equal(sendMessage.mock.callCount(), 0);
	complete("active");
	assert.equal(request.mock.callCount(), 0);
	assert.equal(sendMessage.mock.callCount(), 1);
	assert.deepEqual(sendMessage.mock.calls[0]!.arguments[1], { triggerTurn: true, deliverAs: "followUp" });
});

test("managed workers leave both active and passive completions to cantd with or without a room", async (t) => {
	for (const env of [managedEnv, { ...managedEnv, CANT_ROOM_CHANNEL: "ch-demo" }]) {
		await t.test("CANT_ROOM_CHANNEL" in env ? "room member" : "roomless", async (sub) => {
			const { complete, request, sendMessage } = await jobSession(sub, env);
			complete("off");
			complete("active");
			complete("passive");
			await setImmediate();
			assert.equal(request.mock.callCount(), 0);
			assert.equal(sendMessage.mock.callCount(), 0);
		});
	}
});

test("standalone Pi pushes metadata without triggering a turn for passive jobs", async (t) => {
	const { complete, request, sendMessage } = await jobSession(t, {});
	complete("passive");
	assert.equal(request.mock.callCount(), 0);
	assert.equal(sendMessage.mock.callCount(), 1);
	assert.match(sendMessage.mock.calls[0]!.arguments[0].content, /rev abc4567 · \(jobs\/tail "bg-1"\)/);
	assert.deepEqual(sendMessage.mock.calls[0]!.arguments[1], { triggerTurn: false, deliverAs: "nextTurn" });
});

test("standalone Pi ignores an inherited managed-turn flag", async (t) => {
	const { complete, request, sendMessage } = await jobSession(t, { CANT_WORKER_TURNS: "managed" });
	complete("active");
	assert.equal(request.mock.callCount(), 0);
	assert.deepEqual(sendMessage.mock.calls[0]!.arguments[1], { triggerTurn: true, deliverAs: "followUp" });
});

test("Monty workers inherit SDK hints but not the parent operation list", async (t) => {
	const client = new CantClient({ expectedLanguage: "monty", autoSpawn: false });
	t.mock.method(client, "ping", async () => ({ languages: ["monty"] }));
	const code = "Use prebound namespaces or from cant import files";
	const inputs = "Read inputs['key']";
	t.mock.method(client, "toolInfo", async () => ({
		description: "Full REPL: history, reset, close",
		inputSchema: { properties: { code: { description: code }, inputs: { description: inputs } } },
	}));
	const { loadout } = await workerLoadout(client, { name: "demo", task: "report", cwd: "/workspace/demo" });
	const tool = loadout.customTools[0]!;
	assert.match(tool.description, /Monty.*search and describe/);
	assert.doesNotMatch(tool.description, /history|reset|close/);
	const { properties } = JSON.parse(JSON.stringify(tool.parameters));
	assert.deepEqual(properties.op.enum, ["eval", "inspect", "search", "describe"]);
	assert.equal(properties.code.description, code);
	assert.equal(properties.inputs.description, inputs);
});

for (const outcome of ["ready", "switched", "failed", "shutdown"]) {
	test(`delayed ToolInfo: ${outcome} with a pinned RPC guest`, async (t) => {
		let language = "monty";
		t.mock.method(CantClient.prototype, "ping", async () => ({ languages: [language], drivers: [] }));
		t.mock.method(CantClient.prototype, "attachAdapter", async () => ({ updateCapabilities() {}, close() {} }));
		t.mock.method(CantClient.prototype, "subscribe", async () => () => {});
		let publish!: () => void;
		const pending = new Promise<void>((resolve) => { publish = resolve; });
		const info = t.mock.method(CantClient.prototype, "toolInfo", async (options: { language: string }) => {
			await pending;
			if (outcome === "failed") throw new Error("no catalog");
			return {
				description: `Catalog for ${options.language}`,
				inputSchema: { properties: {
					code: { description: "Python subset", maxLength: 7 },
					inputs: { description: "Use inputs['key']" },
					language: { enum: [options.language] },
				} },
			};
		});
		const repl = t.mock.method(CantClient.prototype, "repl", async (key: WorkspaceKey) => {
			if (key.language !== language) throw new Error("Guest mismatch");
			return { text: "ok", isError: false, workspaceId: "demo", generation: 1, status: "ok" };
		});
		const hooks = new Map<string, (event: unknown, ctx: ExtensionContext) => void>();
		const commands = new Map<string, (args: string, ctx: ExtensionContext) => Promise<void>>();
		let tool!: ToolDefinition;
		createCantPiExtension({ env: workerEnv })({
			registerCommand(name: string, command: { handler: (args: string, ctx: ExtensionContext) => Promise<void> }) {
				commands.set(name, command.handler);
			},
			registerTool(def: ToolDefinition) { tool = def; },
			getActiveTools: () => ["repl"], setActiveTools() {},
			on: hooks.set.bind(hooks),
		} as unknown as ExtensionAPI);
		const initial = tool;
		assert.doesNotMatch(JSON.stringify(initial), /steel|scheme|monty|python|files\/read/i);
		const notify = t.mock.fn();
		const ctx = { cwd: "/workspace/demo", hasUI: true, mode: "rpc", ui: { notify, setStatus() {} } } as unknown as ExtensionToolContext;
		hooks.get("session_start")!({}, ctx);
		await setImmediate();
		assert.equal(tool, initial);
		assert.equal(info.mock.calls[0]!.arguments[0].language, "monty");
		await commands.get("repl")!("", ctx);
		assert.match(notify.mock.calls[0]!.arguments[0], /interactive terminal UI/);
		if (outcome === "switched") language = "steel";
		if (outcome === "shutdown") await hooks.get("session_shutdown")!({}, ctx);
		publish();
		await setImmediate();
		if (outcome !== "ready") {
			assert.equal(tool, initial);
			if (outcome === "switched") {
				assert.match(notify.mock.calls.at(-1)!.arguments[0], /expected monty.*steel/);
				await assert.rejects(tool.execute("eval", { op: "eval", code: "42" }, undefined, undefined, ctx), /Guest mismatch/);
				assert.equal(repl.mock.callCount(), 1);
				assert.equal(repl.mock.calls[0]!.arguments[0].language, "monty");
			}
			return;
		}
		assert.equal(tool.label, "Cant Monty REPL");
		assert.match(tool.promptSnippet!, /Monty/);
		assert.equal(tool.description, "Catalog for monty");
		const { properties } = JSON.parse(JSON.stringify(tool.parameters));
		assert.equal(properties.code.maxLength, 262_144);
		assert.equal(properties.code.description, "Python subset");
		assert.equal(properties.inputs.description, "Use inputs['key']");
		assert.equal(properties.language, undefined);
		for (const op of ["eval", "inspect", "history", "reset", "close"]) {
			await tool.execute(op, op === "eval" ? { op, code: "42" } : { op }, undefined, undefined, ctx);
		}
		const custom = async (factory: (...args: unknown[]) => { submit(source: string): Promise<void>; render(width: number): string[] }) => {
			const win = factory({ terminal: { rows: 30 }, requestRender() {} }, { fg: (_: string, s: string) => s }, { getKeys: () => [] }, () => {});
			await win.submit(":help");
			assert.match(win.render(90).join("\n"), /Enter Monty \(Python subset\)/);
			await win.submit("42");
		};
		await commands.get("repl")!("", { ...ctx, mode: "tui", ui: { ...ctx.ui, custom } } as unknown as ExtensionContext);
		assert.equal(repl.mock.callCount(), 6);
		for (const call of repl.mock.calls) {
			assert.equal(call.arguments[0].language, "monty");
			assert.equal(call.arguments[0].sessionId, workerEnv.CANT_WORKER_SESSION_ID);
		}
	});
}
