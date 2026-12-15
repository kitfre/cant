import { randomUUID } from "node:crypto";
import { StringEnum } from "@earendil-works/pi-ai";
import {
	formatSkillsForPrompt,
	keyHint,
	type ExtensionAPI,
	type ExtensionContext,
	type ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { Text, type Component } from "@earendil-works/pi-tui";
import { Type } from "typebox";
import { CantClient, type ReplRequest } from "./client.ts";
import { registerJobsUi } from "./jobs-overlay.ts";
import { PiBridge } from "./pi-bridge.ts";
import { collectReplCapabilities } from "./repl-providers.ts";
import { cachedRender, renderCodeCall, terminalText } from "./rendering.ts";
import { registerReplOverlayCommand, ReplTranscript } from "./repl-overlay.ts";

export type CantMode = "strict" | "hybrid" | "off";

const REPLACED_DIRECT_TOOLS = new Set(["read", "write", "edit", "grep", "find", "ls", "bash"]);
const FORWARDED_ENV_PREFIXES = ["BEAVER_", "CARGO_", "SCCACHE_"];
const FORWARDED_ENV_KEYS = new Set([
	"CANT_ROOM_CHANNEL",
	"RUSTFLAGS",
	"RUSTC_WRAPPER",
	"RUSTC_WORKSPACE_WRAPPER",
	"GOCACHE",
	"GOMODCACHE",
	"GOPATH",
	"UV_CACHE_DIR",
	"PIP_CACHE_DIR",
	"VIRTUAL_ENV",
	"NPM_CONFIG_CACHE",
	"PNPM_HOME",
	"TMPDIR",
]);

export function collectForwardedEnv(source: NodeJS.ProcessEnv = process.env): Record<string, string> {
	const extra = new Set(
		(source.CANT_FORWARD_ENV ?? "")
			.split(",")
			.map((name) => name.trim())
			.filter(Boolean),
	);
	const forwarded: Record<string, string> = {};
	for (const [key, value] of Object.entries(source)) {
		if (key === "RUSTC_WRAPPER" && value !== undefined) {
			if (value === "" || value !== source.CANT_POOL_RUSTC_WRAPPER) forwarded[key] = value;
			continue;
		}
		if (!value || key === "CANT_POOL_RUSTC_WRAPPER") continue;
		if (
			FORWARDED_ENV_PREFIXES.some((prefix) => key.startsWith(prefix)) ||
			FORWARDED_ENV_KEYS.has(key) ||
			extra.has(key)
		) {
			forwarded[key] = value;
		}
	}
	return forwarded;
}

const REPL_PARAMETERS = Type.Object(
	{
		op: StringEnum(["eval", "inspect", "search", "describe", "history", "reset", "close"] as const),
		code: Type.Optional(Type.String({ maxLength: 262_144, description: "Required for eval: Steel Scheme expressions." })),
		inputs: Type.Optional(Type.Record(Type.String(), Type.String(), { description: "Eval-only literal strings; (input 'key)." })),
		name: Type.Optional(Type.String({ maxLength: 1024, description: "Binding name for inspect; required for describe." })),
		query: Type.Optional(Type.String({ maxLength: 4096, description: "Search text." })),
		origin: Type.Optional(StringEnum(["user", "all"] as const)),
		id: Type.Optional(Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER, description: "History submission id." })),
		offset: Type.Optional(Type.Integer({ minimum: 0, maximum: Number.MAX_SAFE_INTEGER })),
		limit: Type.Optional(Type.Integer({ minimum: 1, maximum: 50 })),
	},
	{ additionalProperties: false },
);

export interface CantPiOptions {
	socketPath?: string;
	binaryPath?: string;
	defaultMode?: CantMode;
	defaultLanguage?: string;
	defaultDriver?: "pi" | "agy" | string;
	disabledNamespaces?: string[];
	env?: NodeJS.ProcessEnv;
	descriptionWaitMs?: number;
}

export function resolveSessionIdentity(source: NodeJS.ProcessEnv = process.env): { sessionId: string; isWorker: boolean } {
	const isWorker = source.CANT_WORKER === "1";
	const workerSid = isWorker ? source.CANT_WORKER_SESSION_ID?.trim() : undefined;
	const sessionId = workerSid && workerSid.length > 0 ? workerSid : `pi-${randomUUID().slice(0, 12)}`;
	return { sessionId, isWorker };
}

export function createCantPiExtension(options: CantPiOptions = {}) {
	return (pi: ExtensionAPI) => {
		const envSource = options.env ?? process.env;
		const descriptionWaitMs = options.descriptionWaitMs ?? 1_500;
		const client = new CantClient({
			socketPath: options.socketPath,
			binaryPath: options.binaryPath,
		});
		const transcript = new ReplTranscript();
		const { sessionId, isWorker } = resolveSessionIdentity(envSource);
		let mode: CantMode = options.defaultMode ?? "strict";
		let language = options.defaultLanguage ?? "steel";
		let workerDriver = options.defaultDriver ?? "pi";
		const disabledNamespaces = options.disabledNamespaces ?? [];
		let startupTools: string[] | undefined;
		let connecting: Promise<void> | undefined;
		let descriptionReady: Promise<void> | undefined;

		const bridge = new PiBridge(client, sessionId, () => {
			void refreshDescription();
		});
		const jobsUi = registerJobsUi(pi, client, sessionId, {
			workerMode: isWorker && envSource.CANT_WORKER_TURNS === "managed" ? "managed" : isWorker,
		});

		const forwardedEnv = collectForwardedEnv(envSource);
		const workspaceKey = (cwd: string) => ({
			sessionId,
			cwd,
			language,
			disabledNamespaces,
			workerDriver,
			...(Object.keys(forwardedEnv).length > 0 ? { env: forwardedEnv } : {}),
		});

		const syncActiveTools = () => {
			if (!startupTools) return;
			const current = pi.getActiveTools();
			const base = [...new Set([...startupTools, ...current])];
			if (mode === "off") {
				pi.setActiveTools(base.filter((name) => name !== "repl"));
				return;
			}
			if (mode === "strict") {
				const filtered = base.filter((name) => !REPLACED_DIRECT_TOOLS.has(name) && !name.startsWith("mcp__"));
				if (!filtered.includes("repl")) filtered.push("repl");
				pi.setActiveTools(filtered);
				return;
			}
			// hybrid
			const hybrid = [...base];
			if (!hybrid.includes("repl")) hybrid.push("repl");
			pi.setActiveTools(hybrid);
		};

		const replOverlay = registerReplOverlayCommand(pi, {
			language: () => language,
			transcript,
			run: (request, ctx, signal) => client.repl(workspaceKey(ctx.cwd), request, signal),
		});

		let replTool: ToolDefinition<typeof REPL_PARAMETERS> = {
			name: "repl",
			label: "Cant Steel REPL",
			description: "A persistent Steel Scheme REPL hosted by the local cant daemon. Call with op='eval', 'inspect', 'search', 'describe', 'history', 'reset', or 'close'.",
			promptSnippet: "Use a persistent Steel workspace for files, commands and data analysis",
			promptGuidelines: [
				...(disabledNamespaces.some((ns) => /^files(?:[./](?:grep|read|list))?$/.test(ns.trim())) ? [] : [
					"Prefer (grep pattern path #:context 2 #:limit 30), (excerpt path start end) and (ls path) over rg, sed and ls shell pipelines. Batch with parallel-calls; grep returns a list of hits, excerpt uses inclusive line numbers.",
				]),
				"Keep parsed data and helpers across turns with define. Explore recent results via (results), (shape (result 42)), page and table instead of repeating work.",
				"Filter, group and summarize in Steel: (->> rows (filter (lambda (r) (get r 'ok))) (group-by 'team) (map-values length)). See cant-steel for sort-by, pluck, stats/describe, CSV/JSONL and output capture.",
				"Use background/start, delegate/start, and agents/start-flow for background work; completed jobs deliver notifications automatically — do not poll.",
				"Use peers/list, peers/announce, and channels/* (open, send, read, wait, join, close) to discover and converse with other local agents across repos/harnesses, or pass #:channel to delegate/start and agents/start* to join workers into a shared channel.",
				"Use (capabilities/search \"...\") or (capabilities/describe 'files/read) for unfamiliar capabilities.",
			],
			parameters: REPL_PARAMETERS,
			executionMode: "sequential",
			prepareLoadout: (loadout) => {
				bridge.observeLoadout(loadout);
				return undefined;
			},
			async execute(_toolCallId, params, signal, _onUpdate, ctx) {
				await connecting;
				signal?.throwIfAborted();
				bridge.setContext(ctx);
				bridge.setActiveEval(ctx, signal);
				const req = params as ReplRequest;
				try {
					const reply = await client.repl(workspaceKey(ctx.cwd), req, signal);
					transcript.record(req, reply, "agent");
					return {
						content: [{ type: "text", text: reply.text }],
						details: {
							workspaceId: reply.workspaceId,
							generation: reply.generation,
							submissionId: reply.submissionId,
							status: reply.status,
						},
						isError: reply.isError,
					};
				} finally {
					bridge.setActiveEval();
				}
			},
			renderCall(args, theme) {
				if (args.op === "eval") return renderCodeCall("repl eval", args.code ?? "", "scheme", theme);
				return cachedRender((width) => {
					const parts = ["repl", args.op ?? ""];
					if (args.name) parts.push(args.name);
					if (args.query !== undefined) parts.push(JSON.stringify(args.query));
					if (args.id !== undefined) parts.push(`#${args.id}`);
					for (const field of ["origin", "offset", "limit"] as const) {
						if (args[field] !== undefined) parts.push(`${field}=${args[field]}`);
					}
					return new Text(theme.fg("toolTitle", theme.bold(terminalText(parts.join(" ")))), 0, 0).render(width);
				});
			},
			renderResult(result, { isPartial, expanded }, theme): Component {
				return cachedRender((width) => {
					if (isPartial) return new Text(theme.fg("warning", "Cant REPL working…"), 0, 0).render(width);
					const text = result.content
						.filter((block) => block.type === "text")
						.map((block) => block.text)
						.join("\n");
					const lines = new Text(terminalText(text), 0, 0).render(width);
					if (expanded || lines.length <= 12) return lines;
					return [...lines.slice(0, 12), ...new Text(theme.fg("muted", keyHint("app.tools.expand", "show full output")), 0, 0).render(width)];
				});
			},
		};
		pi.registerTool(replTool);

		let refreshSeq = 0;
		const refreshDescription = async () => {
			const seq = ++refreshSeq;
			try {
				const { description } = await client.toolInfo({ language, disabledNamespaces, sessionId });
				if (seq !== refreshSeq || !description || description === replTool.description) return;
				// Publish the base description so codemode can decorate or embed it.
				// Pi may reactivate CLI-allowlisted tools when refreshing the registry.
				const active = new Set(pi.getActiveTools());
				replTool = { ...replTool, description };
				pi.registerTool(replTool);
				const refreshed = pi.getActiveTools();
				if (refreshed.length !== active.size || refreshed.some((name) => !active.has(name))) {
					pi.setActiveTools([...active]);
				}
			} catch {
				// Daemon might not be started yet; first call will auto-start it.
			}
		};

		const cantCommandHandler = async (args: string, ctx: ExtensionContext) => {
			bridge.setContext(ctx);
			jobsUi.bindContext(ctx);
			const [sub, arg] = args.trim().split(/\s+/).filter(Boolean);
			if (!sub || sub === "status") {
				try {
					const pong = await client.ping();
					ctx.ui.notify(
						`Cant v${pong.version} (pid ${pong.pid}) · mode=${mode} · lang=${language} · driver=${workerDriver} · drivers=[${pong.drivers.join(", ")}] · socket=${client.socketPath}`,
						"info",
					);
				} catch (err) {
					ctx.ui.notify(`Cant daemon unavailable: ${err instanceof Error ? err.message : String(err)}`, "error");
				}
				return;
			}
			if (sub === "strict" || sub === "hybrid" || sub === "off") {
				mode = sub;
				syncActiveTools();
				ctx.ui.notify(`Cant mode set to ${mode}.`, "info");
				return;
			}
			if (sub === "driver") {
				if (!arg) {
					ctx.ui.notify(`Active worker driver: ${workerDriver}. Usage: /cant driver pi|agy`, "info");
					return;
				}
				workerDriver = arg;
				ctx.ui.notify(`Cant worker driver set to ${workerDriver}.`, "info");
				return;
			}
			ctx.ui.notify("Usage: /cant [status|strict|hybrid|off|driver <pi|agy>]", "warning");
		};

		pi.registerCommand("cant", {
			description: "Inspect or configure Cant REPL mode and worker driver. Usage: /cant [status|strict|hybrid|off|driver <pi|agy>]",
			handler: cantCommandHandler,
		});
		pi.registerCommand("code-mode", {
			description: "Alias for /cant.",
			handler: cantCommandHandler,
		});

		const reportConnectionFailure = (ctx: ExtensionContext, problem: string, err: unknown) => {
			const reason = err instanceof Error ? err.message : String(err);
			const message = terminalText(
				`${problem}: ${reason}\nCant socket: ${JSON.stringify(client.socketPath)}. ` +
				"If Cant was updated, restart only that socket with cant --socket <path> restart, then /reload in Pi. " +
				"Restarting discards shared jobs and REPL state.",
			);
			if (ctx.hasUI) ctx.ui.notify(message, "error");
			else console.error("[cant-pi]", message);
		};

		const connectDaemon = async (ctx: ExtensionContext) => {
			await bridge.attach();
			const sub = jobsUi.startSubscription(ctx).catch((err) => {
				reportConnectionFailure(ctx, "Cant job and channel notifications unavailable (retrying)", err);
			});
			descriptionReady = refreshDescription();
			await Promise.all([descriptionReady, sub]);
		};

		pi.on("before_agent_start", async ({ systemPromptOptions: prompt }) => {
			if (mode === "off" || !prompt) return;
			// Wait briefly for initial daemon attach + repl tool description refresh so Turn 1
			// starts with the final tool schema and never busts the LLM KV prompt cache on Turn 2.
			const pending = descriptionReady ?? connecting;
			if (pending) {
				let timer: ReturnType<typeof setTimeout> | undefined;
				try {
					await Promise.race([
						pending,
						new Promise<void>((resolve) => {
							timer = setTimeout(resolve, descriptionWaitMs);
							timer.unref?.();
						}),
					]);
				} finally {
					if (timer) clearTimeout(timer);
				}
			}
			const selected = (name: string) => prompt.selectedTools.includes(name);
			const declared = (name: string) => selected(name) && !prompt.hiddenTools.includes(name);
			const directRepl = declared("repl");
			const codemode = declared("codemode");
			if (directRepl && codemode) {
				prompt.promptGuidelines.push(
					"Prefer direct repl for ongoing workspace work. Use Pi codemode for Pi-specific tools or JavaScript orchestration when useful. Codemode's tools.repl shares the Steel workspace; store()/load() do not.",
				);
			}

			// Pi handles skills when read or bash is selected, even behind codemode.
			if (prompt.sections.skills || selected("read") || selected("bash")) return;
			if (!selected("repl") || (!directRepl && !codemode)) return;
			if (disabledNamespaces.some((name) => ["files", "files.read"].includes(name.trim().replaceAll("/", ".")))) return;
			const skills = formatSkillsForPrompt(prompt.skills, "indirect").trim();
			if (!skills) return;
			const reader = directRepl ? "repl" : "Pi codemode to call tools.repl";
			prompt.sections.skills = `Use ${reader} with op="eval" and files/read to load a skill's SKILL.md by its absolute path.\n\n${skills}`;
		});

		pi.on("session_start", (_event, ctx) => {
			startupTools ??= pi.getActiveTools();
			bridge.setProviders(collectReplCapabilities(pi.events, ctx.mode === "tui" && ctx.hasUI));
			bridge.setContext(ctx);
			jobsUi.bindContext(ctx);
			syncActiveTools();
			// Connect asynchronously so daemon startup can never hang Pi's UI.
			connecting = connectDaemon(ctx).catch((err) => {
				reportConnectionFailure(ctx, "Cant connection failed", err);
			});
		});

		pi.on("session_shutdown", async () => {
			await replOverlay.close();
			jobsUi.dispose();
			bridge.dispose();
		});
	};
}

export default createCantPiExtension();
