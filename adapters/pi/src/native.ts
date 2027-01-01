import { isAbsolute } from "node:path";
import type { ExtensionAPI, ExtensionContext, ToolDefinition } from "@earendil-works/pi-coding-agent";
import type { CantPiOptions } from "./index.ts";
import { discardManagedLaunch, hasManagedLaunch, takeControl } from "./managed-client.ts";

/** Keep the harness loadout intact. Control tools belong only to this RPC conversation. */
export function installNative(pi: ExtensionAPI, options: CantPiOptions) {
	const env = options.env ?? process.env;
	if ((env !== process.env && hasManagedLaunch(process.env)) ||
		(options.socketPath !== undefined && options.socketPath !== env.CANT_SOCKET) ||
		options.defaultLanguage || options.binaryPath || options.defaultDriver || options.defaultMode) {
		discardManagedLaunch(process.env);
		discardManagedLaunch(env);
		throw new Error("Cannot override a native launch.");
	}
	const cwd = process.cwd();
	const client = takeControl(env, cwd, options.disabledNamespaces);
	const registered = new Map<string, string>();
	let visible = new Set<string>();
	let conversation: { id: string; file: string } | undefined;
	function live(ctx: ExtensionContext) {
		return conversation && ctx.mode === "rpc" && ctx.cwd === cwd &&
			ctx.sessionManager.getSessionId() === conversation.id && ctx.sessionManager.getSessionFile() === conversation.file;
	}
	function retire() {
		conversation = undefined;
		client.close();
		return { cancel: true };
	}
	async function refresh() {
		const tools = await client.list();
		const existing = new Set(pi.getAllTools().map(tool => tool.name));
		const next = new Set<string>();
		for (const spec of tools) {
			const { name, description, parameters } = spec;
			if (name === "repl" || (existing.has(name) && !registered.has(name))) continue;
			next.add(name);
			const signature = JSON.stringify(spec);
			if (registered.get(name) === signature) continue;
			pi.registerTool({
				name, label: name, description, parameters: parameters as ToolDefinition["parameters"],
				async execute(_id, args, signal, _update, ctx) {
					if (!live(ctx) || !visible.has(name) || registered.get(name) !== signature) throw new Error("Inactive Cant control tool.");
					const { text, isError } = await client.call(name, args, signal);
					return { content: [{ type: "text", text }], details: {}, isError };
				},
			});
			registered.set(name, signature);
		}
		// Pi has no unregister. Disable detached tools and reject retained handles.
		const active = new Set(pi.getActiveTools());
		for (const name of visible) if (!next.has(name)) active.delete(name);
		for (const name of next) if (!visible.has(name)) active.add(name);
		visible = next;
		pi.setActiveTools([...active]);
	}
	pi.on("session_shutdown", () => { retire(); });
	pi.on("session_before_switch", retire);
	pi.on("session_before_fork", retire);
	pi.on("session_before_tree", retire);
	pi.on("session_start", async (event, ctx) => {
		const id = ctx.sessionManager.getSessionId();
		const file = ctx.sessionManager.getSessionFile();
		if (event.reason !== "startup" || conversation || !id || !file || !isAbsolute(file)) { retire(); return; }
		conversation = { id, file };
		if (!live(ctx)) { retire(); return; }
		try {
			await refresh();
		} catch (error) {
			retire();
			throw error;
		}
		pi.registerCommand("cant-native-v1", { description: "Cant managed Native v1", handler: async () => {} });
	});
	pi.on("input", async (event, ctx) => {
		if (!live(ctx) || event.source !== "rpc") return { action: "handled" };
		await refresh();
		return { action: "continue" };
	});
}
