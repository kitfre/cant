import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setImmediate } from "node:timers/promises";
import {
	createAgentSession,
	createCodemodeExtension,
	DefaultResourceLoader,
	SessionManager,
	SettingsManager,
} from "@earendil-works/pi-coding-agent";
import { CantClient } from "./client.ts";
import { createCantPiExtension, type CantMode } from "./index.ts";

test("Pi codemode composes with Cant's refreshed description without changing active tools", async (t) => {
	const cases: [CantMode, "on" | "only", string[]][] = [
		["strict", "on", ["repl", "codemode"]],
		["strict", "on", ["codemode", "repl"]],
		["strict", "only", ["repl", "codemode"]],
		["off", "on", ["repl", "codemode"]],
	];
	for (const [cantMode, codemodeMode, order] of cases) {
		await t.test(`${cantMode}, ${codemodeMode}, ${order.join(" → ")}`, async (t) => {
			const cwd = await mkdtemp(join(tmpdir(), "cant-loadout-"));
			t.after(() => rm(cwd, { recursive: true, force: true }));
			let publish!: (description: string) => void;
			const description = new Promise<string>((resolve) => { publish = resolve; });
			t.mock.method(CantClient.prototype, "attachAdapter", async () => ({
				adapterId: "fixture", updateCapabilities() {}, close() {},
			}));
			t.mock.method(CantClient.prototype, "subscribe", async () => () => {});
			t.mock.method(CantClient.prototype, "listJobs", async () => []);
			t.mock.method(CantClient.prototype, "listChannels", async () => []);
			const toolInfo = t.mock.method(CantClient.prototype, "toolInfo", async () => ({
				name: "repl", description: await description, inputSchema: {},
			}));

			const settingsManager = SettingsManager.inMemory();
			const resourceLoader = new DefaultResourceLoader({
				cwd, agentDir: cwd, settingsManager, noExtensions: true,
				extensionFactories: [createCantPiExtension({ defaultMode: cantMode }), createCodemodeExtension({ mode: codemodeMode })],
			});
			await resourceLoader.reload();
			const { session } = await createAgentSession({
				cwd, agentDir: cwd, settingsManager, resourceLoader, sessionManager: SessionManager.inMemory(cwd),
				tools: ["read", ...order],
			});
			t.after(() => session.dispose());
			session.setActiveToolsByName([]);
			session.setActiveToolsByName(["read", ...order]);
			await session.bindExtensions({});
			const expected = cantMode === "off" ? ["read", "codemode"] : order;
			assert.deepEqual(session.getActiveToolNames(), expected);

			publish("Fixture catalog: (files/read path) and (files/list path).");
			await setImmediate();
			assert.equal(toolInfo.mock.callCount(), 1);
			assert.deepEqual(session.getActiveToolNames(), expected);
			const tools = Object.fromEntries(session.agent.state.tools.map((tool) => [tool.name, tool.description]));
			if (cantMode === "off") {
				assert.equal(tools.repl, undefined);
			} else if (codemodeMode === "only") {
				assert.match(tools.codemode!, /Fixture catalog:.*files\/list/);
			} else {
				assert.match(tools.repl!, /Fixture catalog:.*files\/list/);
				assert.match(tools.repl!, /Codemode: `tools\.repl/);
			}
		});
	}
});
