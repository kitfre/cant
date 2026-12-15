import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { setImmediate } from "node:timers/promises";
import type {
	BeforeAgentStartEvent,
	ExtensionAPI,
	ExtensionContext,
	ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { CantClient, type DaemonEvent, type SubscribeOptions } from "./client.ts";
import { collectForwardedEnv, createCantPiExtension, resolveSessionIdentity } from "./index.ts";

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
		notice: { jobId: "bg-1", kind: "background", name: "check", status: "completed", summary: "Checks passed", notify },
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

test("managed workers queue active completions through cantd and defer passive ones until the next turn", async (t) => {
	const { complete, request, sendMessage } = await jobSession(t, managedEnv);
	const content = "Cant background job completed:\n- [background bg-1] Checks passed";
	complete("off");
	assert.equal(request.mock.callCount(), 0);
	assert.equal(sendMessage.mock.callCount(), 0);
	complete("active");
	assert.equal(sendMessage.mock.callCount(), 0);
	assert.deepEqual(request.mock.calls[0]!.arguments, [
		{ type: "session_prompt", session_id: "sess_demo", prompt: content },
	]);
	complete("passive");
	assert.equal(request.mock.callCount(), 1);
	assert.equal(sendMessage.mock.callCount(), 1);
	assert.deepEqual(sendMessage.mock.calls[0]!.arguments, [
		{ customType: "cant-job-completion", content, display: true },
		{ triggerTurn: false, deliverAs: "nextTurn" },
	]);
});

test("a rejected managed completion never falls back to a Pi message", async (t) => {
	const { complete, request, sendMessage } = await jobSession(t, managedEnv);
	const error = t.mock.method(console, "error", () => {});
	request.mock.mockImplementation(async () => {
		throw new Error("Session stopped");
	});
	complete("active");
	await setImmediate();
	assert.equal(error.mock.callCount(), 1);
	assert.equal(sendMessage.mock.callCount(), 0);
});

test("standalone Pi ignores an inherited managed-turn flag", async (t) => {
	const { complete, request, sendMessage } = await jobSession(t, { CANT_WORKER_TURNS: "managed" });
	complete("active");
	assert.equal(request.mock.callCount(), 0);
	assert.deepEqual(sendMessage.mock.calls[0]!.arguments[1], { triggerTurn: true, deliverAs: "followUp" });
});
