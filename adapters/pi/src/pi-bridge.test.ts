import assert from "node:assert/strict";
import { test } from "node:test";
import type { ToolLoadout } from "@earendil-works/pi-coding-agent";
import type { CantClient } from "./client.ts";
import { extractMcpCapabilities, PiBridge, sanitizeSegment } from "./pi-bridge.ts";

function fakeLoadout(
	tools: Array<{ name: string; label: string; namespace?: string; callable?: boolean }>,
): ToolLoadout {
	const registered = tools.map((t) => ({
		name: t.name,
		label: t.label,
		description: t.name,
		parameters: { type: "object", properties: {} },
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

test("PiBridge notifies onCapabilitiesChanged only when attached capabilities actually change", async () => {
	let updates = 0;
	let notifications = 0;
	const fakeClient = {
		attachAdapter: async () => ({
			adapterId: "a1",
			updateCapabilities: () => {
				updates++;
			},
			close: () => {},
		}),
	} as unknown as CantClient;
	const bridge = new PiBridge(fakeClient, "s1", () => {
		notifications++;
	});

	const empty = fakeLoadout([]);
	const withSlack = fakeLoadout([
		{ name: "mcp__slack__send", label: "slack/send", namespace: "mcp__slack" },
	]);

	// Before attach, nothing should trigger updates or notifications.
	bridge.observeLoadout(empty);
	assert.equal(updates, 0);
	assert.equal(notifications, 0);

	await bridge.attach();
	// Unchanged empty loadout after attach is a no-op.
	bridge.observeLoadout(empty);
	assert.equal(updates, 0);
	assert.equal(notifications, 0);

	// Adding an MCP server pushes capabilities and notifies once.
	bridge.observeLoadout(withSlack);
	bridge.observeLoadout(withSlack);
	assert.equal(updates, 1);
	assert.equal(notifications, 1);
});
