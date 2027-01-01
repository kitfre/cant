import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import {
	formatSkillsForPrompt,
	keyHint,
	type ExtensionAPI,
	type ExtensionContext,
	type ToolDefinition,
} from "@earendil-works/pi-coding-agent";
import { Text, type Component } from "@earendil-works/pi-tui";
import { GUESTS, replParameters } from "./guest.ts";
import { CantClient, resolveCantBinary, type GuestId, type ReplRequest } from "./client.ts";
import { registerJobsUi } from "./jobs-overlay.ts";
import { discardManagedLaunch, hasManagedLaunch } from "./managed-client.ts";
import { installNative } from "./native.ts";
import { installManaged, managedClient } from "./managed.ts";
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
		if (!value || key === "CANT_POOL_RUSTC_WRAPPER" || key === "CANT_REPL_LAUNCH" || key === "CANT_REPL_GUEST") continue;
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

export interface CantPiOptions {
	socketPath?: string;
	binaryPath?: string;
	defaultMode?: CantMode;
	/** Optional assertion against the live daemon, never a fallback. */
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

// Reload may replace the whole extension module. Never reuse a consumed stamp,
// even if negotiation failed, and never turn that process into a legacy client.
// Keep the original symbol across adapter upgrades, including pre-pin Janet.
const consumed = Symbol.for("cant.pi.managedJanet.consumed");

export function createCantPiExtension(options: CantPiOptions = {}) {
	return (pi: ExtensionAPI) => {
		const envSource = options.env ?? process.env;
		if (Object.hasOwn(process, consumed)) {
			discardManagedLaunch(process.env);
			discardManagedLaunch(envSource);
			throw new Error("Managed REPL requires a fresh process.");
		}
		if (hasManagedLaunch(process.env) || hasManagedLaunch(envSource)) {
			Object.defineProperty(process, consumed, { value: true });
			if (envSource.CANT_REPL_GUEST === "native") return installNative(pi, options);
			const client = managedClient(options);
			return installManaged(pi, client, fileURLToPath(import.meta.url));
		}
		if (options.defaultLanguage === "janet" || options.defaultLanguage === "psychoscript" || options.defaultLanguage === "lua") {
			throw new Error("This guest requires a managed launch.");
		}
		const descriptionWaitMs = options.descriptionWaitMs ?? 1_500;
		const { sessionId, isWorker } = resolveSessionIdentity(envSource);
		const client = new CantClient({
			socketPath: options.socketPath,
			binaryPath: options.binaryPath ?? resolveCantBinary(envSource),
			expectedLanguage: options.defaultLanguage,
			autoSpawn: !isWorker,
		});
		const transcript = new ReplTranscript();
		let mode: CantMode = options.defaultMode ?? "strict";
		let language: GuestId | undefined;
		let sessionContext: ExtensionContext | undefined;
		let disposed = false;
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
		const workspaceKey = async (cwd: string) => ({
			sessionId,
			cwd,
			language: await client.language(),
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
			language: () => language && GUESTS[language].source,
			transcript,
			run: async (request, ctx, signal) => client.repl(await workspaceKey(ctx.cwd), request, signal),
		});

		let updatingTool = false;
		let replTool: ToolDefinition<ReturnType<typeof replParameters>> = {
			name: "repl",
			label: "Cant REPL",
			description: "A persistent local REPL. Wait for the Cant guest language before sending source.",
			promptSnippet: "Use a persistent Cant workspace for files, commands and data analysis",
			promptGuidelines: ["For repl jobs with completion notifications enabled, wait for delivery rather than polling."],
			parameters: replParameters(),
			executionMode: "sequential",
			prepareLoadout: (loadout) => {
				// Re-registering metadata can temporarily activate CLI-allowlisted direct tools.
				if (!updatingTool) bridge.observeLoadout(loadout);
				return undefined;
			},
			async execute(_toolCallId, params, signal, _onUpdate, ctx) {
				await connecting;
				signal?.throwIfAborted();
				bridge.setContext(ctx);
				bridge.setActiveEval(ctx, signal);
				const req = params as ReplRequest;
				try {
					const reply = await client.repl(await workspaceKey(ctx.cwd), req, signal);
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
				if (args.op === "eval") return renderCodeCall("repl eval", args.code ?? "", language && GUESTS[language].format, theme);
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
			if (!language || disposed) return;
			const seq = ++refreshSeq;
			try {
				const info = await client.toolInfo({ language, disabledNamespaces, sessionId });
				if (seq !== refreshSeq) return;
				// The socket can have been replaced while a previous daemon was replying.
				await client.checkedPing();
				if (seq !== refreshSeq || !info.description) return;
				const guest = GUESTS[language];
				// Preserve active tools even when Pi refreshes a CLI-allowlisted registry.
				const active = new Set(pi.getActiveTools());
				replTool = {
					...replTool,
					label: `Cant ${guest.name} REPL`,
					description: info.description,
					promptSnippet: `Use a persistent ${guest.source} workspace for files, commands and data analysis`,
					parameters: replParameters(info),
				};
				updatingTool = true;
				try {
					pi.registerTool(replTool);
					const refreshed = pi.getActiveTools();
					if (refreshed.length !== active.size || refreshed.some((name) => !active.has(name))) {
						pi.setActiveTools([...active]);
					}
				} finally {
					updatingTool = false;
				}
			} catch (err) {
				if (seq === refreshSeq && sessionContext) reportConnectionFailure(sessionContext, "Cant tool information unavailable", err);
			}
		};

		const cantCommandHandler = async (args: string, ctx: ExtensionContext) => {
			bridge.setContext(ctx);
			jobsUi.bindContext(ctx);
			const [sub, arg] = args.trim().split(/\s+/).filter(Boolean);
			if (!sub || sub === "status") {
				try {
					const pong = await client.checkedPing();
					ctx.ui.notify(
						terminalText(`Cant v${pong.version} (pid ${pong.pid}) · mode=${mode} · lang=${pong.language} · driver=${workerDriver} · drivers=[${pong.drivers.join(", ")}] · socket=${client.socketPath} · binary=${client.binaryPath}`),
						"info",
					);
				} catch (err) {
					ctx.ui.notify(terminalText(`Cant daemon unavailable: ${err instanceof Error ? err.message : String(err)}`), "error");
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
				`${problem}: ${reason}\nCant socket: ${JSON.stringify(client.socketPath)}, binary: ${JSON.stringify(client.binaryPath)}. ` +
				"If Cant was updated, restart only that socket with cant --socket <path> restart, then /reload in Pi. " +
				"Restarting discards shared jobs and REPL state.",
			);
			if (ctx.hasUI) ctx.ui.notify(message, "error");
			else console.error("[cant-pi]", message);
		};

		const connectDaemon = async (ctx: ExtensionContext) => {
			language = await client.language();
			if (disposed) return;
			await bridge.attach(language);
			if (disposed) {
				bridge.dispose();
				return;
			}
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
					"Prefer direct repl for ongoing workspace work. Use Pi codemode for Pi-specific tools or JavaScript orchestration when useful. Codemode's tools.repl shares the Cant workspace; store()/load() do not.",
				);
			}

			// Pi handles skills when read or bash is selected, even behind codemode.
			if (prompt.sections.skills || selected("read") || selected("bash")) return;
			if (!language || !selected("repl") || (!directRepl && !codemode)) return;
			if (disabledNamespaces.some((name) => ["files", "files.read"].includes(name.trim().replaceAll("/", ".")))) return;
			const skills = formatSkillsForPrompt(prompt.skills, "indirect").trim();
			if (!skills) return;
			const reader = directRepl ? "repl" : "Pi codemode to call tools.repl";
			prompt.sections.skills = `Use ${reader} with op="eval" and ${GUESTS[language].reader} (${GUESTS[language].source}) to load a skill's SKILL.md by its absolute path.\n\n${skills}`;
		});

		pi.on("session_start", (_event, ctx) => {
			sessionContext = ctx;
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
			disposed = true;
			refreshSeq++;
			await replOverlay.close();
			jobsUi.dispose();
			bridge.dispose();
		});
	};
}

export default createCantPiExtension();
