import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	createAgentSession, DefaultResourceLoader, SessionManager, SettingsManager,
	type ExtensionToolContext, type ToolLoadout,
} from "@earendil-works/pi-coding-agent";
import { CantClient, type AdapterHandlers, type ExternalCapabilitySpec, type WorkspaceKey } from "./client.ts";
import { extractMcpCapabilities, PiBridge, runPreparedWorker, sanitizeSegment, workerLoadout } from "./pi-bridge.ts";

function fakeLoadout(
	tools: Array<{ name: string; label: string; namespace?: string; callable?: boolean; parameters?: object }>,
): ToolLoadout {
	const registered = tools.map((t) => ({
		name: t.name,
		label: t.label,
		description: t.name,
		parameters: t.parameters ?? { type: "object", properties: {} },
	}));
	const callable = registered.filter((_, i) => tools[i]!.callable !== false);
	const nsMap = new Map(tools.map((t) => [t.name, t.namespace ? { name: t.namespace } : undefined]));
	return {
		registered,
		callable,
		getNamespace: (name: string) => nsMap.get(name),
	} as unknown as ToolLoadout;
}

test("sanitizeSegment produces valid runner binding segments without hyphens", () => {
	assert.equal(sanitizeSegment("agentic-review"), "agentic_review");
	assert.equal(sanitizeSegment("datadog-google-workspace"), "datadog_google_workspace");
	assert.equal(sanitizeSegment("123-tool.v1"), "_123_tool_v1");
	assert.equal(sanitizeSegment(""), "_");
});

test("extractMcpCapabilities sanitizes hyphenated server/tool names and disambiguates collisions", () => {
	const loadout = fakeLoadout([
		{
			name: "mcp__agentic_review__get_status",
			label: "agentic-review/get-status",
			namespace: "mcp__agentic_review",
		},
		{
			name: "mcp__agentic_review__get_status_alt",
			label: "agentic_review/get_status",
			namespace: "mcp__agentic_review",
		},
		{
			name: "list_mcp_resources",
			label: "list_mcp_resources",
		},
	]);

	const specs = extractMcpCapabilities(loadout);
	assert.deepEqual(
		specs.map((s) => [s.toolName, s.apiPath]),
		[
			["mcp__agentic_review__get_status", ["mcp", "agentic_review", "get_status"]],
			["mcp__agentic_review__get_status_alt", ["mcp", "agentic_review", "get_status_2"]],
			["list_mcp_resources", ["mcp", "resources", "list_mcp_resources"]],
		],
	);
});

test("attached MCP capabilities refresh on schema changes but not on identical loadouts", async () => {
	const updates: ExternalCapabilitySpec[][] = [];
	let notifications = 0;
	const fakeClient = {
		attachAdapter: async () => ({
			adapterId: "a1",
			updateCapabilities: (specs: ExternalCapabilitySpec[]) => updates.push(specs),
			close: () => {},
		}),
	} as unknown as CantClient;
	const bridge = new PiBridge(fakeClient, "s1", () => {
		notifications++;
	});

	const empty = fakeLoadout([]);
	const tool = { name: "mcp__demo__lookup", label: "demo/lookup", namespace: "mcp__demo" };

	// Before attach, nothing should trigger updates or notifications.
	bridge.observeLoadout(empty);
	assert.equal(updates.length, 0);
	assert.equal(notifications, 0);

	await bridge.attach();
	// Unchanged empty loadout after attach is a no-op.
	bridge.observeLoadout(empty);
	assert.equal(updates.length, 0);
	assert.equal(notifications, 0);

	// Adding an MCP server pushes capabilities and notifies once.
	bridge.observeLoadout(fakeLoadout([tool]));
	bridge.observeLoadout(fakeLoadout([tool]));
	assert.equal(updates.length, 1);
	assert.equal(notifications, 1);

	const parameters = { type: "object", properties: { query: { type: "string" } } };
	bridge.observeLoadout(fakeLoadout([{ ...tool, parameters }]));
	assert.deepEqual(updates.at(-1)?.[0]?.paramsSchema, parameters);
	assert.equal(notifications, 2);
});

test("a tool that stops being callable during attach is absent from the attached catalog", async () => {
	const tool = { name: "mcp__demo__lookup", label: "demo/lookup", namespace: "mcp__demo" };
	let catalog: string[] = [];
	const publish = (specs: ExternalCapabilitySpec[]) => { catalog = specs.map(s => s.toolName); };
	const client: Pick<CantClient, "attachAdapter"> = {
		attachAdapter: async ({ initialCapabilities = [] }) => {
			publish(initialCapabilities);
			assert.deepEqual(catalog, [tool.name]);
			// Pi changes the loadout before the daemon acknowledges the initial catalog.
			bridge.observeLoadout(fakeLoadout([{ ...tool, callable: false }]));
			return { adapterId: "demo", updateCapabilities: publish, close() {} };
		},
	};
	const bridge = new PiBridge(client as CantClient, "demo");
	bridge.observeLoadout(fakeLoadout([tool]));
	await bridge.attach();
	assert.deepEqual(catalog, []);
});

for (const reason of ["cancellation", "timeout"]) {
	test(`${reason} while subscribing cleans up without launching a stale worker prompt`, async (t) => {
		const controller = new AbortController();
		t.mock.timers.enable({ apis: ["setTimeout"] });
		const abort = t.mock.fn(async () => {});
		const prompt = t.mock.fn(async () => {});
		const dispose = t.mock.fn();
		const unsubscribe = t.mock.fn();
		const close = t.mock.fn(async () => ({ text: "", isError: false, workspaceId: "demo", generation: 2, status: "ok" }));
		const session = {
			abort, subscribe: () => () => {}, followUp: async () => "queued" as const, prompt, dispose,
		};
		const client = {
			subscribe: async () => {
				await Promise.resolve();
				if (reason === "timeout") t.mock.timers.tick(1000);
				else controller.abort();
				return unsubscribe;
			},
			repl: close,
		};
		const spec = { name: "demo", task: "report", cwd: "/workspace/demo", channels: ["ch-1"], timeoutSecs: 1 };
		await assert.rejects(
			runPreparedWorker(session, client, { sessionId: "worker", cwd: spec.cwd, language: "monty" }, spec, () => {}, controller.signal),
			{ name: reason === "timeout" ? "TimeoutError" : "AbortError" },
		);
		assert.equal(abort.mock.callCount(), 1);
		assert.equal(prompt.mock.callCount(), 0);
		assert.equal(unsubscribe.mock.callCount(), 1);
		assert.equal(dispose.mock.callCount(), 1);
		assert.equal(close.mock.callCount(), 1);
	});
}

test("reverse calls require a live TUI provider or a currently callable MCP tool", async (t) => {
	let invoke!: AdapterHandlers["onInvokeCapability"];
	const client = new CantClient();
	t.mock.method(client, "attachAdapter", async (handlers: AdapterHandlers) => {
		invoke = handlers.onInvokeCapability;
		return { updateCapabilities() {}, close() {} };
	});
	const bridge = new PiBridge(client, "demo");
	const spec = { toolName: "preview", apiPath: ["demo", "preview"], description: "Preview" };
	const mcp = { name: "mcp__demo__lookup", label: "demo/lookup", namespace: "mcp__demo" };
	const executeTool = t.mock.fn(async () => ({ result: { content: [], structuredContent: 42 } }));
	const context = { hasUI: true, tools: [mcp, { name: "preview" }, { name: "read" }], executeTool };
	bridge.setProviders([{ spec, invoke: async () => "rendered" }]);
	bridge.observeLoadout(fakeLoadout([mcp]));
	await bridge.attach();
	await assert.rejects(invoke("preview", {}), /active interactive/);
	bridge.setActiveEval({ ...context, mode: "rpc" } as unknown as ExtensionToolContext);
	await assert.rejects(invoke("preview", {}), /active interactive/);
	bridge.setActiveEval({ ...context, mode: "tui" } as unknown as ExtensionToolContext);
	assert.equal(await invoke("preview", {}), "rendered");
	assert.equal(await invoke(mcp.name, {}), 42);
	bridge.setProviders([]);
	bridge.observeLoadout(fakeLoadout([{ ...mcp, callable: false }]));
	for (const name of ["preview", "read", mcp.name]) await assert.rejects(invoke(name, {}), /not callable/);
	assert.equal(executeTool.mock.callCount(), 1);
	bridge.dispose();
});

for (const language of ["monty", "janet"] as const) {
	test(`SDK worker: reject nonempty ${language} leases before SDK setup`, async (t) => {
		const client = new CantClient({ expectedLanguage: language, autoSpawn: false });
		const ping = t.mock.method(CantClient.prototype, "ping", async () => ({ languages: [language] }));
		await client.language();
		let run!: NonNullable<AdapterHandlers["onRunWorker"]>;
		t.mock.method(client, "attachAdapter", async (handlers: AdapterHandlers) => {
			run = handlers.onRunWorker!;
			return { updateCapabilities() {}, close() {} };
		});
		const setup = t.mock.method(SettingsManager, "create", () => { throw new Error("Unexpected SDK setup"); });
		const bridge = new PiBridge(client, "demo");
		await bridge.attach();
		t.after(() => bridge.dispose());
		const spec = { name: "demo", task: "report", cwd: "/workspace/demo", capabilities: ["files.read"] };
		await assert.rejects(run(spec, () => {}, new AbortController().signal), /do not support nonempty capability leases/);
		assert.equal(setup.mock.callCount(), 0);
		assert.equal(ping.mock.callCount(), 1, "no worker connection after the parent pinned its guest");
	});

	test(`SDK worker: only scoped ${language} repl, matching eval and close keys`, async (t) => {
		const cwd = await mkdtemp(join(tmpdir(), "cant-worker-"));
		t.after(() => rm(cwd, { recursive: true, force: true }));
		const client = new CantClient({ expectedLanguage: language, autoSpawn: false });
		const spec = { sessionId: "worker", name: "demo", task: "report", cwd, channels: ["ch-1"] };
		t.mock.method(client, "ping", async () => ({ languages: [language] }));
		const info = t.mock.method(client, "toolInfo", async () => ({
			inputSchema: { properties: { code: { description: `${language} source` } } },
		}));
		const calls: [WorkspaceKey, string][] = [];
		t.mock.method(client, "repl", async (key: WorkspaceKey, { op }: { op: string }) => {
			calls.push([key, op]);
			return { text: "ok", isError: false };
		});
		const { key, loadout } = await workerLoadout(client, spec);
		assert.deepEqual(key, { sessionId: "worker", cwd, language, disabledNamespaces: ["agents", "background"] });
		assert.deepEqual(info.mock.calls[0]!.arguments[0], key);
		const settingsManager = SettingsManager.inMemory();
		const resourceLoader = new DefaultResourceLoader({ cwd, agentDir: cwd, settingsManager, noExtensions: true });
		await resourceLoader.reload();
		const create = (tools: typeof loadout) => createAgentSession({
			cwd, agentDir: cwd, resourceLoader, settingsManager, sessionManager: SessionManager.inMemory(cwd), ...tools,
		});
		const { session } = await create(loadout);
		t.after(() => session.dispose());
		assert.deepEqual(session.getActiveToolNames(), ["repl"]);
		const tool = session.agent.state.tools[0]!;
		assert.match(tool.description, new RegExp(language, "i"));
		const { properties } = JSON.parse(JSON.stringify(tool.parameters));
		assert.deepEqual(properties.op.enum, ["eval", "inspect", "search", "describe"]);
		assert.equal(properties.code.description, `${language} source`);
		const followUp = t.mock.fn(async (_message: string) => "queued" as const);
		await runPreparedWorker({
			abort: async () => {}, subscribe: () => () => {}, followUp, dispose() {},
			prompt: async () => { await tool.execute("eval", { op: "eval", code: "42" }); },
		}, {
			repl: client.repl.bind(client),
			subscribe: async (id, emit) => {
				assert.equal(id, key.sessionId);
				emit({ event: "channel_message", notice: { channelId: "ch-1", seq: 1, from: "demo", fromHandle: "demo", fromHarness: "pi", body: "hi", truncated: false, timestampMs: 1 } });
				return () => {};
			},
		}, key, spec, () => {}, new AbortController().signal);
		assert.deepEqual(calls, [[key, "eval"], [key, "close"]]);
		assert.match(followUp.mock.calls[0]!.arguments[0], /Reply in Cant channel ch-1/);
		const disabled = await create((await workerLoadout(client, { ...spec, capabilities: [] })).loadout);
		t.after(() => disabled.session.dispose());
		assert.deepEqual(disabled.session.getActiveToolNames(), []);
	});
}

test("PiBridge.attach omits legacy workerDriver='pi' on Janet daemons and keeps it for Monty", async () => {
	const seen: Array<string | undefined> = [];
	const fakeClient = {
		attachAdapter: async (handlers: AdapterHandlers) => {
			seen.push(handlers.workerDriver);
			return { adapterId: "a1", updateCapabilities() {}, close() {} };
		},
	} as unknown as CantClient;
	const bridge = new PiBridge(fakeClient, "standalone-pi");
	await bridge.attach("janet");
	await bridge.attach("monty");
	await bridge.attach();
	bridge.dispose();
	assert.deepEqual(seen, [undefined, "pi", "pi"]);
});
