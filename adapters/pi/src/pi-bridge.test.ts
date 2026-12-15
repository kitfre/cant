import assert from "node:assert/strict";
import { test } from "node:test";
import type { ToolLoadout } from "@earendil-works/pi-coding-agent";
import type { CantClient, ExternalCapabilitySpec } from "./client.ts";
import { extractMcpCapabilities, PiBridge, runPreparedWorker, sanitizeSegment } from "./pi-bridge.ts";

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
			abort, subscribe: () => () => {}, followUp: async () => {}, prompt, dispose,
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
			runPreparedWorker(session, client, "worker", spec, () => {}, controller.signal),
			{ name: reason === "timeout" ? "TimeoutError" : "AbortError" },
		);
		assert.equal(abort.mock.callCount(), 1);
		assert.equal(prompt.mock.callCount(), 0);
		assert.equal(unsubscribe.mock.callCount(), 1);
		assert.equal(dispose.mock.callCount(), 1);
		assert.equal(close.mock.callCount(), 1);
	});
}
