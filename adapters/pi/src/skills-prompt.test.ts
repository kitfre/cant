import assert from "node:assert/strict";
import test from "node:test";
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
import { createCantPiExtension, type CantPiOptions } from "./index.ts";

const { skills } = loadSkillsFromDir({
	dir: fileURLToPath(new URL("../../../skills/steel/", import.meta.url)),
	source: "test",
});
const steel = skills[0]!;
const explicitOnly = { ...steel, name: "manual-only", disableModelInvocation: true };

async function preparePrompt(
	options: CantPiOptions,
	selectedTools: string[],
	loadedSkills: Skill[],
	hiddenTools: string[] = [],
) {
	let beforeStart: ExtensionHandler<BeforeAgentStartEvent, BeforeAgentStartEventResult> | undefined;
	const pi = {
		registerCommand() {},
		registerTool() {},
		on(name: string, handler: typeof beforeStart) {
			if (name === "before_agent_start") beforeStart = handler;
		},
	} as unknown as ExtensionAPI;
	createCantPiExtension(options)(pi);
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

test("strict mode advertises discovered skills through the REPL without adding direct tools", async () => {
	const { sections: { skills: section }, promptGuidelines } = await preparePrompt({}, ["repl"], [steel, explicitOnly]);
	assert.ok(section);
	assert.match(section, /repl.*files\/read/);
	assert.match(section, /<name>cant-steel<\/name>/);
	assert.ok(section.includes(steel.filePath));
	assert.doesNotMatch(section, /manual-only/);
	assert.deepEqual(promptGuidelines, []);
});

test("with both tools declared, prefer direct repl and distinguish the two stores", async () => {
	const { promptGuidelines } = await preparePrompt({ defaultMode: "hybrid" }, ["repl", "codemode"], skills);
	assert.equal(promptGuidelines.length, 1);
	assert.match(promptGuidelines[0]!, /Prefer direct repl.*tools\.repl shares the Steel workspace; store\(\)\/load\(\) do not/);
});

test("codemode-only advertises skills through the hidden repl", async () => {
	const { sections: { skills: section }, promptGuidelines } = await preparePrompt({}, ["repl", "codemode"], [steel, explicitOnly], ["repl"]);
	assert.ok(section);
	assert.match(section, /Pi codemode to call tools\.repl.*files\/read/);
	assert.ok(section.includes(steel.filePath));
	assert.doesNotMatch(section, /manual-only/);
	assert.deepEqual(promptGuidelines, []);
});

test("Cant leaves skills to Pi's readers and never names an unavailable reader", async () => {
	const cases: [CantPiOptions, string[], string[]][] = [
		[{ defaultMode: "hybrid" }, ["repl", "read", "bash"], []],
		[{ defaultMode: "hybrid" }, ["repl", "codemode", "read"], ["repl", "read"]],
		[{ defaultMode: "off" }, ["read"], []],
		[{}, ["repl"], ["repl"]],
		[{}, ["codemode"], []],
		[{ disabledNamespaces: ["files/read"] }, ["repl", "codemode"], ["repl"]],
	];
	for (const [options, selected, hidden] of cases) {
		assert.equal((await preparePrompt(options, selected, skills, hidden)).sections.skills, undefined);
	}
});

test("no skills section is injected when every skill is explicit-only", async () => {
	assert.equal((await preparePrompt({}, ["repl"], [explicitOnly])).sections.skills, undefined);
});
