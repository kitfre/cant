import assert from "node:assert/strict";
import test from "node:test";
import type {
	BeforeAgentStartEvent,
	ExtensionAPI,
	ExtensionContext,
	ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { CantClient, type DaemonEvent, type SubscribeOptions } from "./client.ts";
import { collectForwardedEnv, createCantPiExtension, resolveSessionIdentity } from "./index.ts";
import { registerJobsUi } from "./jobs-overlay.ts";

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

test("registerJobsUi workerMode ignores channel_message but delivers job_completed without polling", async () => {
	let capturedOnEvent: ((ev: DaemonEvent) => void) | undefined;
	let listJobsCalls = 0;
	let listChannelsCalls = 0;
	const sentMessages: unknown[] = [];

	const fakeClient = {
		async subscribe(_sid: string, onEvent: (ev: DaemonEvent) => void, opts?: SubscribeOptions) {
			assert.equal(opts?.includeChannelUpdates, false);
			capturedOnEvent = onEvent;
			return () => {};
		},
		async listJobs() {
			listJobsCalls += 1;
			return [];
		},
		async listChannels() {
			listChannelsCalls += 1;
			return [];
		},
	} as unknown as CantClient;

	const pi = {
		registerCommand() {},
		sendMessage(msg: unknown) {
			sentMessages.push(msg);
		},
	} as unknown as ExtensionAPI;

	const jobsUi = registerJobsUi(pi, fakeClient, "sess_w1", { workerMode: true });
	await jobsUi.startSubscription({ cwd: process.cwd(), hasUI: false } as unknown as ExtensionContext);

	assert.equal(listJobsCalls, 0);
	assert.equal(listChannelsCalls, 0);

	capturedOnEvent?.({
		event: "channel_message",
		notice: {
			channelId: "ch-1",
			channelName: "workbench",
			seq: 1,
			from: "human",
			fromHandle: "kitfre",
			fromHarness: "emu",
			body: "hello",
			truncated: false,
			timestampMs: 1,
		},
	} as unknown as DaemonEvent);
	assert.equal(sentMessages.length, 0, "workerMode must not double-deliver channel_message");

	capturedOnEvent?.({
		event: "job_completed",
		notice: {
			jobId: "bg-1",
			kind: "background",
			name: "cargo test",
			status: "completed",
			summary: "ok",
			notify: "active",
			elapsedMs: 100,
		},
	} as unknown as DaemonEvent);
	assert.equal(sentMessages.length, 1, "workerMode must still deliver job_completed");
	jobsUi.dispose();
});
