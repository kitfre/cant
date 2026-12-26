import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { createConnection, type Socket } from "node:net";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { encodeHttpRpcRequest, HttpResponseParser, upgradeWebSocket, type WsConnection } from "./v2-wire.ts";

export type GuestId = "janet" | "monty";

export interface ToolInfo {
	name: string;
	description: string;
	inputSchema: {
		properties?: {
			language?: { enum?: string[] };
			code?: { description?: string };
			inputs?: { description?: string };
		};
	};
}

export type ReplOrigin = "user" | "all";

export type ReplRequest =
	| { op: "eval"; code: string; inputs?: Record<string, string> }
	| { op: "inspect"; name?: string; origin?: ReplOrigin; offset?: number; limit?: number }
	| { op: "search"; query?: string; origin?: ReplOrigin; offset?: number; limit?: number }
	| { op: "describe"; name: string }
	| { op: "history"; id?: number; offset?: number; limit?: number }
	| { op: "reset" }
	| { op: "close" };

export interface WorkspaceKey {
	sessionId: string;
	cwd: string;
	language: GuestId;
	disabledNamespaces?: string[];
	workerDriver?: string;
	env?: Record<string, string>;
}

export interface ReplToolResponse {
	text: string;
	isError: boolean;
	workspaceId: string;
	generation: number;
	submissionId?: number;
	status: string;
	rawValue?: unknown;
}

export interface JobSummary {
	id: string;
	kind: string;
	name: string;
	sessionId: string;
	status: string;
	elapsedMs: number;
	startedAtMs?: number;
	finishedAtMs?: number;
	summary: string;
}

export interface CompletionNotice {
	jobId: string;
	kind: string;
	name: string;
	status: string;
	notify: string;
	summary: string;
	exitCode?: number;
	logHint?: string;
	revision?: string;
	finishedAtMs?: number;
}

export type ChannelKind = "direct" | "room";

interface ReplyPosition {
	afterSeq: number;
	ordinal: number;
}

export interface ChannelMessage {
	replyPosition?: ReplyPosition;
	seq: number;
	channelId: string;
	from: string;
	fromHandle: string;
	body: string;
	timestampMs: number;
}

export interface ChannelSummary {
	id: string;
	kind: ChannelKind;
	name?: string;
	topic?: string;
	closed: boolean;
	summary?: string;
	members: string[];
	memberIds: string[];
	messageCount: number;
	unread: number;
}

export interface ChannelNotice {
	replyPosition?: ReplyPosition;
	channelId: string;
	channelName?: string;
	topic?: string;
	seq: number;
	from: string;
	fromHandle: string;
	fromHarness: string;
	body: string;
	truncated: boolean;
	timestampMs: number;
}

export type DaemonEvent =
	| { event: "job_updated"; job: JobSummary }
	| { event: "job_output"; id: string; chunk: string }
	| { event: "job_completed"; notice: CompletionNotice }
	| { event: "channel_message"; notice: ChannelNotice }
	| { event: "channel_updated"; channel: ChannelSummary; last_message?: ChannelMessage };

export interface ExternalCapabilitySpec {
	toolName: string;
	apiPath: string[];
	description: string;
	paramsSchema?: unknown;
	resultSchema?: unknown;
	positional?: string[];
}

export interface ExternalWorkerSpec {
	name: string;
	task: string;
	input?: unknown;
	cwd: string;
	model?: string;
	timeoutSecs?: number;
	outputSchema?: unknown;
	capabilities?: string[];
	sessionId?: string;
	channels?: string[];
}

export interface AdapterHandlers {
	sessionId: string;
	workerDriver?: string;
	initialCapabilities?: ExternalCapabilitySpec[];
	onInvokeCapability: (toolName: string, args: unknown) => Promise<unknown>;
	onRunWorker?: (
		spec: ExternalWorkerSpec,
		emitProgress: (chunk: string) => void,
		signal: AbortSignal,
	) => Promise<{ text: string; data?: unknown; usage?: unknown }>;
}

export interface AdapterHandle {
	adapterId: string;
	updateCapabilities(capabilities: ExternalCapabilitySpec[]): void;
	close(): void;
}

export interface SubscribeOptions {
	timeoutMs?: number;
	onClose?: () => void;
	includeChannelUpdates?: boolean;
}

export function defaultSocketPath(): string {
	const explicit = process.env.CANT_SOCKET?.trim();
	if (explicit) return explicit;
	if (process.platform === "darwin") {
		return join(homedir(), "Library", "Caches", "cant", "cant.sock");
	}
	const runtime = process.env.XDG_RUNTIME_DIR?.trim();
	if (runtime) return join(runtime, "cant.sock");
	const uid = typeof process.getuid === "function" ? process.getuid() : 0;
	return join(tmpdir(), `cant-${uid}.sock`);
}

export function resolveCantBinary(env = process.env): string {
	return env.CANT_BIN?.trim() || "cant";
}

function guestId(languages: unknown, socket: string, expected?: string): GuestId {
	const id = Array.isArray(languages) && languages.length === 1 ? languages[0] : undefined;
	if ((id !== "janet" && id !== "monty") || (expected !== undefined && expected !== id)) {
		throw new Error(`Cant socket ${socket}: expected ${expected ?? "one guest (janet or monty)"}, got ${JSON.stringify(languages)}. Check daemon configuration and /reload Pi.`);
	}
	return id;
}

function connectSocket(socketPath: string): Promise<Socket> {
	return new Promise((resolveSocket, reject) => {
		const socket = createConnection(socketPath);
		const onError = (err: Error) => {
			socket.removeListener("connect", onConnect);
			reject(err);
		};
		const onConnect = () => {
			socket.removeListener("error", onError);
			resolveSocket(socket);
		};
		socket.once("error", onError);
		socket.once("connect", onConnect);
	});
}

export class CantClient {
	readonly socketPath: string;
	readonly binaryPath: string;

	private readonly autoSpawn: boolean;
	private readonly expectedLanguage?: string;
	private pinned?: Promise<GuestId>;

	constructor(options?: { socketPath?: string; binaryPath?: string; autoSpawn?: boolean; expectedLanguage?: string }) {
		this.autoSpawn = options?.autoSpawn ?? true;
		this.expectedLanguage = options?.expectedLanguage;
		this.socketPath = options?.socketPath ?? defaultSocketPath();
		this.binaryPath = options?.binaryPath ?? resolveCantBinary();
	}

	async connectOrSpawn(): Promise<Socket> {
		try {
			return await connectSocket(this.socketPath);
		} catch (err) {
			if (!this.autoSpawn) throw err;
			const child = spawn(this.binaryPath, ["daemon", "--socket", this.socketPath], {
				detached: true,
				stdio: "ignore",
			});
			await new Promise<void>((resolve, reject) => {
				child.once("spawn", resolve);
				child.once("error", (err) => reject(new Error(`Cannot start ${this.binaryPath} on ${this.socketPath}: ${err.message}`)));
			});
			child.unref();
			for (let attempt = 0; attempt < 50; attempt++) {
				await new Promise((r) => setTimeout(r, 50));
				try {
					return await connectSocket(this.socketPath);
				} catch {
					// retry
				}
			}
			throw new Error(`Timed out waiting for ${this.binaryPath} daemon on ${this.socketPath}`);
		}
	}

	async request<T = any>(payload: Record<string, unknown>, signal?: AbortSignal): Promise<T> {
		if (signal?.aborted) throw new DOMException("Aborted", "AbortError");
		const socket = await this.connectOrSpawn();
		return new Promise<T>((resolveResp, rejectResp) => {
			if (signal?.aborted) {
				socket.destroy();
				return rejectResp(signal.reason);
			}
			let settled = false;
			const parser = new HttpResponseParser();
			const finish = (fn: () => void) => {
				if (settled) return;
				settled = true;
				signal?.removeEventListener("abort", onAbort);
				socket.destroy();
				fn();
			};
			const onAbort = () => finish(() => rejectResp(new DOMException("Aborted", "AbortError")));
			signal?.addEventListener("abort", onAbort, { once: true });
			socket.once("error", (err) => finish(() => rejectResp(err)));
			socket.once("close", () => finish(() => rejectResp(new Error("Cant daemon closed connection before replying."))));
			socket.on("data", (chunk: Buffer) => {
				try {
					const responses = parser.push(chunk);
					if (responses.length === 0) return;
					const resp = responses[0]!;
					const parsed = JSON.parse(resp.body.toString("utf8"));
					if (parsed?.type === "error") {
						finish(() => rejectResp(new Error(parsed.message ?? "Cant daemon error")));
					} else if (resp.status >= 400) {
						finish(() => rejectResp(new Error(`Cant daemon HTTP ${resp.status}`)));
					} else {
						finish(() => resolveResp(parsed as T));
					}
				} catch (err) {
					finish(() => rejectResp(err));
				}
			});
			const body = Buffer.from(JSON.stringify(payload), "utf8");
			socket.write(encodeHttpRpcRequest(body, false));
		});
	}

	async ping(): Promise<{ version: string; pid: number; languages: string[]; drivers: string[] }> {
		return this.request({ type: "ping" }, AbortSignal.timeout(5_000));
	}

	/** A failed negotiation also stays failed until reload: never replay code under another guest. */
	language(): Promise<GuestId> {
		return this.pinned ??= this.ping().then(({ languages }) => guestId(languages, this.socketPath, this.expectedLanguage));
	}

	async checkedPing() {
		const language = await this.language();
		const pong = await this.ping();
		guestId(pong.languages, this.socketPath, language);
		return { ...pong, language };
	}

	async toolInfo(options: { language: GuestId; disabledNamespaces?: string[]; sessionId?: string }): Promise<ToolInfo> {
		guestId([options.language], this.socketPath, await this.language());
		const res = await this.request<{ type: string; name: string; description: string; input_schema: ToolInfo["inputSchema"] }>({
			type: "tool_info",
			language: options.language,
			disabled_namespaces: options.disabledNamespaces ?? [],
			...(options.sessionId ? { session_id: options.sessionId } : {}),
		}, AbortSignal.timeout(5_000));
		guestId(res.input_schema?.properties?.language?.enum, this.socketPath, options.language);
		return { name: res.name, description: res.description, inputSchema: res.input_schema };
	}

	async repl(key: WorkspaceKey, request: ReplRequest, signal?: AbortSignal): Promise<ReplToolResponse> {
		guestId([key.language], this.socketPath, await this.language());
		const res = await this.request<{
			type: "repl";
			text: string;
			isError: boolean;
			workspaceId: string;
			generation: number;
			submissionId?: number;
			status: string;
			rawValue?: unknown;
		}>({ type: "repl", key, request }, signal);
		return {
			text: res.text,
			isError: res.isError,
			workspaceId: res.workspaceId,
			generation: res.generation,
			submissionId: res.submissionId,
			status: res.status,
			rawValue: res.rawValue,
		};
	}

	async listJobs(sessionId?: string): Promise<JobSummary[]> {
		const res = await this.request<{ type: "jobs"; jobs: JobSummary[] }>({
			type: "list_jobs",
			...(sessionId ? { session_id: sessionId } : {}),
		});
		return res.jobs ?? [];
	}

	async tailJob(id: string, maxBytes = 16384): Promise<{ id: string; kind: string; status: string; output: string }> {
		return this.request({ type: "job_tail", id, max_bytes: maxBytes });
	}

	async cancelJob(id: string): Promise<void> {
		await this.request({ type: "cancel_job", id });
	}

	async listChannels(sessionId?: string, includeClosed = false): Promise<ChannelSummary[]> {
		const res = await this.request<{ type: "channels"; channels: ChannelSummary[] }>({
			type: "list_channels",
			...(sessionId ? { session_id: sessionId } : {}),
			include_closed: includeClosed,
		});
		return res.channels ?? [];
	}

	async readChannel(
		channel: string,
		sessionId?: string,
		limit = 200,
	): Promise<{ channel: ChannelSummary; messages: ChannelMessage[] }> {
		const res = await this.request<{
			type: "channel_messages";
			channel: ChannelSummary;
			messages: ChannelMessage[];
		}>({
			type: "channel_read",
			channel,
			...(sessionId ? { session_id: sessionId } : {}),
			limit,
		});
		return { channel: res.channel, messages: res.messages ?? [] };
	}

	/** Opens a live event push stream (`Subscribe`) for job updates, output deltas, and completions. */
	async subscribe(
		sessionId: string,
		onEvent: (event: DaemonEvent) => void,
		opts: number | SubscribeOptions = 3_000,
	): Promise<() => void> {
		const timeoutMs = typeof opts === "number" ? opts : (opts.timeoutMs ?? 3_000);
		const onClose = typeof opts === "number" ? undefined : opts.onClose;
		const includeChannelUpdates = typeof opts === "number" ? false : (opts.includeChannelUpdates ?? false);
		const socket = await this.connectOrSpawn();
		let closed = false;
		let notifiedClose = false;
		let acked = false;
		const notifyClose = () => {
			if (closed || notifiedClose) return;
			notifiedClose = true;
			onClose?.();
		};

		let ws!: WsConnection;
		await new Promise<void>((resolveSub, rejectSub) => {
			const timer = setTimeout(() => {
				if (acked) return;
				acked = true;
				socket.destroy();
				rejectSub(new Error("Timed out waiting for cant daemon Sync ack."));
			}, timeoutMs);
			timer.unref();

			upgradeWebSocket(
				socket,
				{
					onText(text) {
						try {
							const msg = JSON.parse(text);
							if (!acked) {
								if (msg?.kind === "error") {
									clearTimeout(timer);
									acked = true;
									ws.destroy();
									rejectSub(new Error(msg.message ?? "Sync rejected by cant daemon."));
									return;
								}
								if (msg?.kind === "event" && msg.event) {
									onEvent(msg.event as DaemonEvent);
									return;
								}
								if (msg?.kind === "synced") {
									clearTimeout(timer);
									acked = true;
									ws.unref();
									resolveSub();
								}
								return;
							}
							if (msg?.kind === "event" && msg.event) {
								onEvent(msg.event as DaemonEvent);
							}
						} catch {
							// ignore malformed frame
						}
					},
					onError(err) {
						clearTimeout(timer);
						if (!acked) {
							acked = true;
							rejectSub(err);
						} else {
							notifyClose();
						}
					},
					onClose() {
						clearTimeout(timer);
						if (!acked) {
							acked = true;
							rejectSub(new Error("Cant daemon closed before Sync ack."));
						} else {
							notifyClose();
						}
					},
				},
				{ timeoutMs },
			)
				.then((conn) => {
					ws = conn;
					ws.sendText(
						JSON.stringify({
							kind: "sync",
							session_id: sessionId,
							include_channels: true,
							include_channel_updates: includeChannelUpdates,
							include_workspace_pool: true,
							include_output: true,
						}),
					);
				})
				.catch((err) => {
					clearTimeout(timer);
					if (!acked) {
						acked = true;
						rejectSub(err);
					}
				});
		});
		return () => {
			if (!closed) {
				closed = true;
				ws.destroy();
			}
		};
	}

	/** Opens a persistent bidirectional reverse-RPC WebSocket connection for external capabilities & workers. */
	async attachAdapter(handlers: AdapterHandlers, timeoutMs = 3_000): Promise<AdapterHandle> {
		const adapterId = `pi_${randomUUID().slice(0, 12)}`;
		const socket = await this.connectOrSpawn();
		const activeWorkers = new Map<string, AbortController>();
		let closed = false;
		let reqSeq = 0;
		let ws!: WsConnection;

		const send = (msg: Record<string, unknown>) => {
			if (!closed && ws) {
				ws.sendText(JSON.stringify(msg));
			}
		};

		await new Promise<void>((resolveAttach, rejectAttach) => {
			let attached = false;
			const timer = setTimeout(() => {
				if (attached) return;
				attached = true;
				closed = true;
				socket.destroy();
				rejectAttach(new Error("Timed out waiting for cant daemon AttachAdapter ack."));
			}, timeoutMs);
			timer.unref();

			const abortWorkers = () => {
				for (const ctrl of activeWorkers.values()) ctrl.abort();
				activeWorkers.clear();
			};

			upgradeWebSocket(
				socket,
				{
					onText(text) {
						let msg: any;
						try {
							msg = JSON.parse(text);
						} catch {
							return;
						}
						if (msg.kind === "error" && !attached) {
							clearTimeout(timer);
							attached = true;
							closed = true;
							ws.destroy();
							rejectAttach(new Error(msg.message ?? "AttachAdapter rejected by cant daemon."));
							return;
						}
						if (msg.kind === "response") {
							const resp = msg.response;
							if (resp?.type === "error" && !attached) {
								clearTimeout(timer);
								attached = true;
								closed = true;
								ws.destroy();
								rejectAttach(new Error(resp.message ?? "AttachAdapter rejected by cant daemon."));
								return;
							}
							if (resp?.type === "adapter_attached" && !attached) {
								clearTimeout(timer);
								attached = true;
								ws.unref();
								resolveAttach();
							}
							return;
						}
						if (msg.kind === "invoke_capability") {
							const callId: string = msg.call_id;
							void handlers
								.onInvokeCapability(msg.tool_name, msg.args)
								.then((value) => send({ kind: "adapter_result", call_id: callId, ok: true, value }))
								.catch((err) =>
									send({
										kind: "adapter_result",
										call_id: callId,
										ok: false,
										error: err instanceof Error ? err.message : String(err),
									}),
								);
							return;
						}
						if (msg.kind === "run_worker") {
							const callId: string = msg.call_id;
							if (!handlers.onRunWorker) {
								send({ kind: "adapter_result", call_id: callId, ok: false, error: "Adapter has no worker handler." });
								return;
							}
							const ctrl = new AbortController();
							activeWorkers.set(callId, ctrl);
							void handlers
								.onRunWorker(
									msg.spec as ExternalWorkerSpec,
									(chunk) => send({ kind: "adapter_worker_progress", call_id: callId, chunk }),
									ctrl.signal,
								)
								.then((value) => send({ kind: "adapter_result", call_id: callId, ok: true, value }))
								.catch((err) =>
									send({
										kind: "adapter_result",
										call_id: callId,
										ok: false,
										error: err instanceof Error ? err.message : String(err),
									}),
								)
								.finally(() => activeWorkers.delete(callId));
							return;
						}
						if (msg.kind === "cancel_worker") {
							activeWorkers.get(msg.call_id)?.abort();
						}
					},
					onError(err) {
						clearTimeout(timer);
						abortWorkers();
						if (!attached) {
							attached = true;
							closed = true;
							rejectAttach(err);
						}
					},
					onClose() {
						clearTimeout(timer);
						abortWorkers();
						if (!attached) {
							attached = true;
							closed = true;
							rejectAttach(new Error("Daemon closed before AttachAdapter ack."));
						}
					},
				},
				{ timeoutMs },
			)
				.then((conn) => {
					ws = conn;
					send({
						kind: "request",
						id: `req_${++reqSeq}`,
						request: {
							type: "attach_adapter",
							adapter_id: adapterId,
							session_id: handlers.sessionId,
							capabilities: handlers.initialCapabilities ?? [],
							...(handlers.workerDriver ? { worker_driver: handlers.workerDriver } : {}),
						},
					});
				})
				.catch((err) => {
					clearTimeout(timer);
					if (!attached) {
						attached = true;
						closed = true;
						rejectAttach(err);
					}
				});
		});

		return {
			adapterId,
			updateCapabilities(capabilities: ExternalCapabilitySpec[]) {
				send({
					kind: "request",
					id: `req_${++reqSeq}`,
					request: { type: "update_capabilities", capabilities },
				});
			},
			close() {
				if (closed) return;
				closed = true;
				for (const ctrl of activeWorkers.values()) ctrl.abort();
				activeWorkers.clear();
				ws.destroy();
			},
		};
	}
}
