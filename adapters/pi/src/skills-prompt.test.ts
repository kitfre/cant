import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test, { type TestContext } from "node:test";
import { fileURLToPath } from "node:url";
import {
	loadSkillsFromDir,
	type BeforeAgentStartEvent,
	type BeforeAgentStartEventResult,
	type ExtensionAPI,
	type ExtensionContext,
	type ExtensionHandler,
	type Skill,
} from "@earendil-works/pi-coding-agent";
import { CantClient, type GuestId } from "./client.ts";
import { createCantPiExtension, type CantPiOptions } from "./index.ts";

const manifest = new URL("../package.json", import.meta.url);
const directories: string[] = JSON.parse(readFileSync(manifest, "utf8")).pi.skills;
const skills = directories.flatMap(path => loadSkillsFromDir({
	dir: fileURLToPath(new URL(path, manifest)), source: "test",
}).skills);
const router = skills.find(skill => skill.name === "cant-repl")!;
const explicitOnly = { ...router, name: "manual-only", disableModelInvocation: true };

test("Pi's native package discovers one REPL router, not separate guest skills", () => {
	assert.deepEqual(skills.map(skill => skill.name).sort(), ["cant-pools", "cant-repl"]);
});

async function preparePrompt(
	t: TestContext,
	options: CantPiOptions,
	selectedTools: string[],
	loadedSkills: Skill[],
	hiddenTools: string[] = [],
	language: GuestId = "janet",
) {
	t.mock.method(CantClient.prototype, "ping", async () => ({ languages: [language] }));
	t.mock.method(CantClient.prototype, "attachAdapter", async () => ({ updateCapabilities() {}, close() {} }));
	t.mock.method(CantClient.prototype, "subscribe", async () => () => {});
	t.mock.method(CantClient.prototype, "toolInfo", async () => ({ description: language, inputSchema: {} }));
	let start!: (event: unknown, ctx: ExtensionContext) => void;
	let beforeStart: ExtensionHandler<BeforeAgentStartEvent, BeforeAgentStartEventResult> | undefined;
	const pi = {
		registerCommand() {},
		registerTool() {},
		getActiveTools: () => [...selectedTools],
		setActiveTools() {},
		on(name: string, handler: typeof beforeStart) {
			if (name === "session_start") start = handler as unknown as typeof start;
			if (name === "before_agent_start") beforeStart = handler;
		},
	} as unknown as ExtensionAPI;
	createCantPiExtension({ ...options, env: { CANT_WORKER: "1" } })(pi);
	start({}, { cwd: process.cwd(), mode: "rpc", hasUI: false } as ExtensionContext);
	const systemPromptOptions: BeforeAgentStartEvent["systemPromptOptions"] = {
		cwd: process.cwd(),
		selectedTools: [...selectedTools],
		hiddenTools,
		toolSnippets: {},
		toolGuidelines: {},
		promptGuidelines: [],
		appendSystemPrompt: "",
		sections: {},
		contextFiles: [],
		skills: loadedSkills,
	};
	await beforeStart?.({
		type: "before_agent_start", messageType: "user", prompt: "test", systemPrompt: "", systemPromptOptions,
	}, {} as ExtensionContext);
	assert.deepEqual(systemPromptOptions.selectedTools, selectedTools);
	return systemPromptOptions;
}

test("strict mode advertises discovered skills through the REPL without adding direct tools", async (t) => {
	const { sections: { skills: section }, promptGuidelines } = await preparePrompt(t, {}, ["repl"], [router, explicitOnly]);
	assert.ok(section);
	assert.match(section, /repl.*files\/read/);
	assert.match(section, /<name>cant-repl<\/name>/);
	assert.ok(section.includes(router.filePath));
	assert.doesNotMatch(section, /manual-only/);
	assert.deepEqual(promptGuidelines, []);
});

test("with both tools declared, prefer direct repl and distinguish the two stores", async (t) => {
	const { promptGuidelines } = await preparePrompt(t, { defaultMode: "hybrid" }, ["repl", "codemode"], skills);
	assert.equal(promptGuidelines.length, 1);
	assert.match(promptGuidelines[0]!, /Prefer direct repl.*tools\.repl shares the Cant workspace; store\(\)\/load\(\) do not/);
});

test("codemode-only advertises skills through the hidden repl", async (t) => {
	const { sections: { skills: section }, promptGuidelines } = await preparePrompt(t, {}, ["repl", "codemode"], [router, explicitOnly], ["repl"], "monty");
	assert.ok(section);
	assert.match(section, /Pi codemode to call tools\.repl.*files\.read.*Monty/);
	assert.ok(section.includes(router.filePath));
	assert.doesNotMatch(section, /manual-only/);
	assert.deepEqual(promptGuidelines, []);
});

test("Cant leaves skills to Pi's readers and never names an unavailable reader", async (t) => {
	const cases: [CantPiOptions, string[], string[]][] = [
		[{ defaultMode: "hybrid" }, ["repl", "read", "bash"], []],
		[{ defaultMode: "hybrid" }, ["repl", "codemode", "read"], ["repl", "read"]],
		[{ defaultMode: "off" }, ["read"], []],
		[{}, ["repl"], ["repl"]],
		[{}, ["codemode"], []],
		[{ disabledNamespaces: ["files/read"] }, ["repl", "codemode"], ["repl"]],
	];
	for (const [options, selected, hidden] of cases) {
		assert.equal((await preparePrompt(t, options, selected, skills, hidden)).sections.skills, undefined);
	}
});

test("Monty advertises the dotted reader only if available", async (t) => {
	const active = await preparePrompt(t, {}, ["repl"], [router], [], "monty");
	assert.match(active.sections.skills!, /repl.*files\.read.*Monty/);
	const denied = await preparePrompt(t, { disabledNamespaces: ["files.read"] }, ["repl"], [router], [], "monty");
	assert.equal(denied.sections.skills, undefined);
});

test("no skills section is injected when every skill is explicit-only", async (t) => {
	assert.equal((await preparePrompt(t, {}, ["repl"], [explicitOnly])).sections.skills, undefined);
});
