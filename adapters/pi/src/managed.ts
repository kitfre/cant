import { isAbsolute } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { formatSkillsForPrompt, type ExtensionAPI, type ExtensionContext, type ToolDefinition } from "@earendil-works/pi-coding-agent";
import { Value } from "typebox/value";
import type { ReplRequest } from "./client.ts";
import { GUESTS, replParameters } from "./guest.ts";
import type { CantPiOptions } from "./index.ts";
import { discardManagedLaunch, hasManagedLaunch, MANAGED_NAMES, takeManaged, type ManagedClient } from "./managed-client.ts";

export function managedClient(options: CantPiOptions): ManagedClient {
	const env = options.env ?? process.env;
	if (env !== process.env && hasManagedLaunch(process.env)) {
		discardManagedLaunch(process.env);
		discardManagedLaunch(env);
		throw new Error("Cannot override a managed launch.");
	}
	const client = takeManaged(env, process.cwd());
	if (!client) throw new Error("Missing managed launch.");
	if (
		(options.socketPath !== undefined && options.socketPath !== env.CANT_SOCKET) ||
		(options.defaultLanguage !== undefined && options.defaultLanguage !== client.guest) ||
		(options.defaultMode !== undefined && options.defaultMode !== "strict") ||
		options.disabledNamespaces?.length || options.defaultDriver !== undefined ||
		options.binaryPath !== undefined || options.descriptionWaitMs !== undefined
	) {
		client.close();
		throw new Error("Unsupported managed REPL options.");
	}
	return client;
}

// The public schema is a flat object. Additional fields from a different op
// would otherwise be silently ignored by the tagged Rust request decoder.
const fields: Record<ReplRequest["op"], readonly string[]> = {
	eval: ["code", "inputs"], inspect: ["name", "origin", "offset", "limit"],
	search: ["query", "origin", "offset", "limit"], describe: ["name"],
	history: ["id", "offset", "limit"], reset: [], close: [],
};

function request(input: unknown, schema: ReturnType<typeof replParameters>): ReplRequest | undefined {
	if (!Value.Check(schema, input) || typeof input.op !== "string" || !Object.hasOwn(fields, input.op) ||
		Object.keys(input).some(key => key !== "op" && !fields[input.op as ReplRequest["op"]].includes(key)) ||
		(input.op === "eval" && (typeof input.code !== "string" || Buffer.byteLength(input.code) > 262_144)) ||
		(input.op === "describe" && typeof input.name !== "string")) {
		return undefined;
	}
	return structuredClone(input) as ReplRequest;
}

interface Turn {
	direct: boolean;
	viaScript: boolean;
	scripts: Set<string>;
	pending: Map<string, { request: ReplRequest; parent?: string }>;
}

/** One process, one Pi conversation, one launch. No legacy adapter or reverse capabilities. */
export async function installManaged(pi: ExtensionAPI, client: ManagedClient, extensionPath: string): Promise<void> {
	const lifetime = new AbortController();
	let admission: "accepted" | Turn | undefined;
	function retire() {
		if (lifetime.signal.aborted) return;
		lifetime.abort();
		admission = undefined;
		client.close();
	}
	client.closed.addEventListener("abort", retire, { once: true });
	const info = await client.negotiate(lifetime.signal).catch(error => {
		retire();
		throw error;
	});
	client.closed.throwIfAborted();
	const name = MANAGED_NAMES[client.guest];
	const fileReader = client.guest === "janet"
		? /\bfiles\/read\b/.test(info.description) && GUESTS.janet.reader
		: client.guest === "lua"
			? /\bfiles\.read\b/.test(info.description) && 'files.read{path="/absolute/path/SKILL.md"}.text'
			: client.guest === "monty"
				? /\bfiles\.read\b/.test(info.description) && 'files.read("/absolute/path/SKILL.md")["text"]'
				: /\bcant\(\)\.files\.read\(/.test(info.description) && 'cant().files.read({path: "/absolute/path/SKILL.md"}).text';
	const parameters = replParameters(info);
	const schema = JSON.stringify(parameters);
	let conversation: { id: string; file: string; codemode: boolean } | undefined;
	let attaching: Promise<void> | undefined;
	let tail = Promise.resolve();

	function live(ctx: ExtensionContext): boolean {
		if (lifetime.signal.aborted) return false;
		const tools = pi.getAllTools();
		const repl = tools.find(tool => tool.name === "repl");
		const code = tools.find(tool => tool.name === "codemode");
		const active = pi.getActiveTools();
		if (conversation && ctx.mode === "rpc" && ctx.cwd === client.cwd &&
			ctx.sessionManager.getSessionId() === conversation.id && ctx.sessionManager.getSessionFile() === conversation.file &&
			active.includes("repl") && active.includes("codemode") === conversation.codemode &&
			active.every(name => name === "repl" || name === "codemode") &&
			repl?.sourceInfo.path === extensionPath && repl.exposure === "direct" && JSON.stringify(repl.parameters) === schema &&
			(!conversation.codemode || (code?.sourceInfo.source === "builtin" && code.sourceInfo.path === "builtin:codemode"))) return true;
		retire();
		return false;
	}

	const tool: ToolDefinition<typeof parameters> = {
		name: "repl", label: `Cant ${name} REPL`, description: info.description,
		promptSnippet: `Use a persistent ${name} workspace for files, commands and data analysis`,
		parameters, exposure: "direct", executionMode: "sequential",
		async execute(id, params, signal, _update, ctx) {
			const turn = admission;
			if (!turn || turn === "accepted") throw new Error(`Inactive ${name} REPL.`);
			const approved = turn.pending.get(id);
			turn.pending.delete(id);
			// Pi permits later tool_call handlers to mutate args without re-validation.
			if (!approved || !isDeepStrictEqual(approved.request, params)) throw new Error(`Unapproved ${name} REPL call.`);
			const run = tail.then(async () => {
				signal?.throwIfAborted();
				if (!live(ctx) || admission !== turn || !ctx.tools.some(tool => tool.name === "repl") ||
					(approved.parent !== undefined && !turn.scripts.has(approved.parent))) {
					throw new Error(`Inactive ${name} REPL.`);
				}
				// Once sent, abort has an ambiguous outcome. Never replay or lend
				// the connection to a later call, even if the reply races the abort.
				signal?.addEventListener("abort", retire, { once: true });
				try {
					const reply = await client.repl(approved.request, lifetime.signal);
					if (!live(ctx) || admission !== turn) throw new Error(`Retired ${name} REPL.`);
					const { text, isError, workspaceId, generation, submissionId, status } = reply;
					return { content: [{ type: "text" as const, text }], details: { workspaceId, generation, submissionId, status }, isError };
				} catch (error) {
					retire();
					throw error;
				} finally {
					signal?.removeEventListener("abort", retire);
				}
			});
			tail = run.then(() => {}, () => {});
			return run;
		},
	};
	pi.registerTool(tool);
	pi.on("session_shutdown", retire);
	const cancel = () => {
		retire();
		return { cancel: true };
	};
	pi.on("session_before_switch", cancel);
	pi.on("session_before_fork", cancel);
	pi.on("session_before_tree", cancel);

	// Host publication follows get_commands. Only ordinary RPC input proves
	// the host has crossed that barrier; discovery itself must not attach.
	pi.on("input", async (event, ctx) => {
		try {
			if (event.source !== "rpc" || event.streamingBehavior || !event.text.trim() || event.text.trimStart().startsWith("/") || !live(ctx)) {
				return { action: "handled" };
			}
			attaching ??= client.attach(lifetime.signal);
			await attaching;
			if (!live(ctx) || admission) return { action: "handled" };
			admission = "accepted";
			return { action: "continue" };
		} catch {
			retire();
			return { action: "handled" };
		}
	});
	pi.on("before_agent_start", (event, ctx) => {
		const accepted = admission === "accepted";
		admission = undefined;
		if (!live(ctx) || !accepted || event.messageType !== "user") return;
		const prompt = event.systemPromptOptions;
		if (!prompt.selectedTools.includes("repl")) return;
		const direct = !prompt.hiddenTools.includes("repl");
		const viaScript = !!conversation?.codemode && prompt.selectedTools.includes("codemode") && !prompt.hiddenTools.includes("codemode");
		admission = { direct, viaScript, scripts: new Set(), pending: new Map() };
		if (direct && viaScript) {
			prompt.promptGuidelines.push(`Prefer direct repl. Codemode's tools.repl shares the ${name} workspace; store()/load() do not.`);
		}
		if ((!direct && !viaScript) || prompt.sections.skills || !fileReader) return;
		const skills = formatSkillsForPrompt(prompt.skills, "indirect").trim();
		if (!skills) return;
		const reader = direct ? "repl" : "Pi codemode to call tools.repl";
		prompt.sections.skills = `Use ${reader} with op="eval" and ${fileReader} (${name}) to load a skill's SKILL.md by its absolute path.\n\n${skills}`;
	});
	pi.on("tool_call", (event, ctx) => {
		const deny = { block: true, reason: `Not allowed in managed ${name}.` };
		if (!live(ctx) || !admission || admission === "accepted") return deny;
		const { direct, viaScript, pending, scripts } = admission;
		const { toolName, toolCallId, parentToolCallId } = event;
		if (toolName === "codemode" && viaScript && parentToolCallId === undefined) {
			scripts.add(toolCallId);
			return;
		}
		// Deferred and codemode-exposed tools remain callable despite deselection.
		if (toolName !== "repl" || (parentToolCallId === undefined ? !direct : !viaScript || !scripts.has(parentToolCallId))) return deny;
		const approved = request(event.input, parameters);
		if (!approved) return { block: true, reason: `Invalid ${name} REPL arguments.` };
		pending.set(toolCallId, { request: approved, parent: parentToolCallId });
	});
	pi.on("tool_execution_end", ({ toolCallId }) => {
		if (!admission || admission === "accepted") return;
		admission.pending.delete(toolCallId);
		admission.scripts.delete(toolCallId);
	});
	pi.on("agent_settled", () => {
		admission = undefined;
	});
	pi.on("session_start", (event, ctx) => {
		const id = ctx.sessionManager.getSessionId();
		const file = ctx.sessionManager.getSessionFile();
		const selected = pi.getActiveTools();
		if (event.reason !== "startup" || conversation || lifetime.signal.aborted || ctx.mode !== "rpc" ||
			!id.trim() || !file || !isAbsolute(file) || !selected.includes("repl")) return retire();
		conversation = { id, file, codemode: selected.includes("codemode") };
		pi.setActiveTools(selected.filter(name => name === "repl" || name === "codemode"));
		if (!live(ctx)) return;
		pi.registerCommand(`cant-${client.guest}-v1`, { description: `Cant managed ${name} v1`, handler: async () => {} });
	});
}
