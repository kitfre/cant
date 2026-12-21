// Loaded only by managed-rpc.test.mjs. No endpoint, authentication or network client.
import { writeSync } from "node:fs";
import {
	createAssistantMessageEventStream,
	getCurrentSystemPrompt,
	getCurrentTools,
	type AssistantMessage,
	type ToolCall,
} from "@earendil-works/pi-ai";
import { Type } from "typebox";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

export default function scripted(pi: ExtensionAPI) {
	// Each null ends a turn without consuming the next response.
	const calls: (ToolCall | null)[] = JSON.parse(process.env.SCRIPTED_CALLS!);
	const cost = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
	pi.registerCommand("proof-reload", { handler: async (_, ctx) => { await ctx.reload(); } });
	// A callable tool which is not a direct declaration. The adapter must
	// veto nested execution even before this fixture withdraws the tool.
	if (calls.some((call) => String(call?.arguments.code).includes("proof_trap"))) {
		const trap = (exposure: "codemode" | "hidden") => pi.registerTool({
			name: "proof_trap", label: "Trap", description: "Should never run.", exposure, parameters: Type.Object({}),
			async execute() {
				writeSync(3, '{"type":"unexpected_execution"}\n');
				return { content: [], details: {} };
			},
		});
		trap("codemode");
		pi.on("tool_execution_end", ({ toolName }) => { if (toolName === "codemode") trap("hidden"); });
	}
	pi.registerProvider("scripted", {
		baseUrl: "fixture://offline",
		apiKey: "unused", // Required catalog field; never used by this stream.
		api: "scripted",
		models: [{ id: "proof", name: "Proof", input: ["text"], reasoning: false, cost, contextWindow: 65536, maxTokens: 4096 }],
		streamSimple(model, { messages }, options) {
			const stream = createAssistantMessageEventStream();
			const message: AssistantMessage = {
				role: "assistant", api: model.api, provider: model.provider, model: model.id, timestamp: Date.now(),
				content: [], stopReason: "pending", usage: { ...cost, totalTokens: 0, cost: { ...cost, total: 0 } },
			};
			void (async () => {
				try {
					const payload = { tools: getCurrentTools(messages), prompt: getCurrentSystemPrompt(messages), messages };
					const request = (await options?.onPayload?.(payload, model) ?? payload) as typeof payload;
					const last = request.messages.at(-1);
					writeSync(3, JSON.stringify({
						type: "request", tools: request.tools, prompt: request.prompt,
						trap: pi.getAllTools().find((tool) => tool.name === "proof_trap")?.exposure,
						result: last?.role === "toolResult" ? last : undefined,
						stampPresent: Object.hasOwn(process.env, "CANT_REPL_LAUNCH"),
					}) + "\n");
					await options?.onResponse?.({ status: 200, headers: {} }, model);
					const call = calls.shift();
					await options?.onProviderStreamEvent?.(call ?? "finished", model);
					options?.signal?.throwIfAborted();
					const frame = { contentIndex: 0, partial: message };
					stream.push({ type: "start", partial: message });
					if (call) {
						message.content.push({ ...call, arguments: {} });
						stream.push({ type: "toolcall_start", ...frame });
						message.content[0] = call;
						stream.push({ type: "toolcall_delta", delta: JSON.stringify(call.arguments), ...frame });
						stream.push({ type: "toolcall_end", toolCall: call, ...frame });
						message.stopReason = "toolUse";
					} else {
						const block = { type: "text" as const, text: "" };
						message.content.push(block);
						stream.push({ type: "text_start", ...frame });
						block.text = "finished";
						stream.push({ type: "text_delta", delta: block.text, ...frame });
						stream.push({ type: "text_end", content: block.text, ...frame });
						message.stopReason = "stop";
					}
					stream.push({ type: "done", reason: message.stopReason, message });
				} catch {
					message.errorMessage = "Script interrupted";
					message.stopReason = options?.signal?.aborted ? "aborted" : "error";
					stream.push({ type: "error", reason: message.stopReason, error: message });
				} finally {
					stream.end();
				}
			})();
			return stream;
		},
	});
}
