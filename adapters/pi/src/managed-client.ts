import { randomUUID } from "node:crypto";
import { createConnection } from "node:net";
import { isAbsolute, resolve } from "node:path";
import type { ReplRequest, ReplToolResponse, ToolInfo } from "./client.ts";
import { encodeHttpRpcRequest, HttpResponseParser, upgradeWebSocket } from "./v2-wire.ts";

export const MANAGED_NAMES = { janet: "Janet", psychoscript: "PsychoScript", monty: "Monty", lua: "Lua" } as const;
export type ManagedGuest = keyof typeof MANAGED_NAMES;

// Unlike CantClient, this has no raw request, endpoint override, worker or spawn path.
export interface ManagedClient {
	readonly guest: ManagedGuest;
	readonly cwd: string;
	readonly closed: AbortSignal;
	negotiate(signal: AbortSignal): Promise<ToolInfo>;
	attach(signal: AbortSignal): Promise<void>;
	repl(request: ReplRequest, signal: AbortSignal): Promise<ReplToolResponse>;
	close(): void;
}

const MAX_FRAME = 2 * 1024 * 1024;
const MAX_SOURCE = 256 * 1024;
const TIMEOUT = 5_000;
const OPERANDS: Record<ReplRequest["op"], string[]> = {
	eval: ["code", "inputs"],
	inspect: ["name", "origin", "offset", "limit"],
	search: ["query", "origin", "offset", "limit"],
	describe: ["name"],
	history: ["id", "offset", "limit"],
	reset: [],
	close: [],
};
const OPS = Object.keys(OPERANDS);

type Fields = Record<string, unknown>;
function check(ok: unknown): asserts ok {
	if (!ok) throw new Error("Invalid managed REPL configuration or frame.");
}

function fields(value: unknown): Fields {
	check(value && typeof value === "object" && !Array.isArray(value));
	return value as Fields;
}

function nonblank(value: unknown): value is string {
	return typeof value === "string" && value.trim().length > 0;
}

function integer(value: unknown, min: number): value is number {
	return typeof value === "number" && Number.isSafeInteger(value) && value >= min;
}

function exact(value: unknown, expected: string[]): boolean {
	return Array.isArray(value) && value.length === expected.length && expected.every((v, i) => value[i] === v);
}

// Ping describes the primary guest, not the managed launch.
function pong(reply: Fields, guest: ManagedGuest) {
	const okLang = guest === "monty" || guest === "lua"
		? (exact(reply.languages, ["janet"]) || exact(reply.languages, [guest]))
		: exact(reply.languages, ["janet"]);
	check(reply.type === "pong" && okLang && nonblank(reply.version) && integer(reply.pid, 1));
	check(Array.isArray(reply.drivers) && reply.drivers.every(driver => nonblank(driver) && driver !== "pi"));
	return { pid: reply.pid, version: reply.version, language: (reply.languages as string[])[0] };
}

function toolInfo(reply: Fields, guest: ManagedGuest): ToolInfo {
	check(reply.type === "tool_info" && reply.name === "repl" && nonblank(reply.description));
	const schema = fields(reply.input_schema);
	check(schema.type === "object" && schema.additionalProperties === false && exact(schema.required, ["op"]));
	const props = fields(schema.properties);
	const op = fields(props.op), language = fields(props.language);
	check(op.type === "string" && exact(op.enum, OPS) && language.type === "string" && exact(language.enum, [guest]));
	const code = fields(props.code), inputs = fields(props.inputs);
	check(code.type === "string" && code.maxLength === MAX_SOURCE && nonblank(code.description));
	check(inputs.type === "object" && fields(inputs.additionalProperties).type === "string" && nonblank(inputs.description));
	// Pass wording to the local schema, never server-provided routing fields.
	return {
		name: reply.name,
		description: reply.description,
		inputSchema: { properties: {
			code: { description: code.description },
			inputs: { description: inputs.description },
		} },
	};
}

function replReply(reply: Fields): ReplToolResponse {
	const { type, text, isError, workspaceId, generation, submissionId, status, rawValue } = reply;
	check(type === "repl" && typeof text === "string" && typeof isError === "boolean" && nonblank(workspaceId));
	check(integer(generation, 0) && (submissionId === undefined || integer(submissionId, 1)) && nonblank(status));
	return { text, isError, workspaceId, generation, submissionId, status, rawValue };
}

// Snapshot once, before any await. Neither tool input nor a toJSON method can
// supply a workspace selector, an environment or an alternate operation.
function operation(request: ReplRequest): Fields {
	const body = Object.fromEntries(Object.entries(fields(request)));
	const { op, code, inputs, name, query, origin, id, offset, limit } = body;
	check(typeof op === "string" && OPS.includes(op));
	const allowed = OPERANDS[op as ReplRequest["op"]];
	check(Object.keys(body).every(key => key === "op" || allowed.includes(key)));
	if (op === "eval") check(typeof code === "string" && Buffer.byteLength(code) <= MAX_SOURCE);
	if (inputs !== undefined) {
		const copy = Object.fromEntries(Object.entries(fields(inputs)));
		check(Object.values(copy).every(v => typeof v === "string") && Buffer.byteLength(JSON.stringify(copy)) <= MAX_SOURCE);
		body.inputs = copy;
	}
	if (op === "describe" || name !== undefined) check(typeof name === "string" && [...name].length <= 1024);
	if (query !== undefined) check(typeof query === "string" && [...query].length <= 4096);
	if (origin !== undefined) check(origin === "user" || origin === "all");
	if (id !== undefined) check(integer(id, 1));
	if (offset !== undefined) check(integer(offset, 0));
	if (limit !== undefined) check(integer(limit, 1) && limit <= 50);
	return body;
}

// Exactly one outstanding reply per HTTP/1.1 keep-alive socket.
// Cancellation never retries a partial write.
function connectHttp(path: string, closed: AbortSignal, retire: () => void, keepAlive: boolean) {
	const socket = createConnection(path);
	const parser = new HttpResponseParser(MAX_FRAME);
	const decoder = new TextDecoder("utf-8", { fatal: true });
	let pending: { resolve: (reply: Fields) => void; reject: () => void } | undefined;
	let timer: NodeJS.Timeout | undefined;
	let disposed = false;

	function dispose() {
		disposed = true;
		closed.removeEventListener("abort", dispose);
		clearTimeout(timer);
		socket.destroy();
		pending?.reject();
		pending = undefined;
	}
	closed.addEventListener("abort", dispose, { once: true });
	const lost = () => { if (!disposed) retire(); };
	socket.on("error", lost).on("end", lost).on("close", lost);
	socket.on("data", (chunk: Buffer) => {
		try {
			check(pending);
			const responses = parser.push(chunk);
			check(responses.length <= 1 && (responses.length === 0 || parser.bufferedBytes === 0));
			if (responses.length === 0) {
				timer ??= setTimeout(retire, TIMEOUT);
				return;
			}
			const text = decoder.decode(responses[0]!.body);
			const reply = fields(JSON.parse(text));
			clearTimeout(timer);
			timer = undefined;
			pending.resolve(reply);
			pending = undefined;
		} catch {
			retire();
		}
	});

	function send(payload: Fields): Promise<Fields> {
		const body = Buffer.from(JSON.stringify(payload), "utf8");
		check(!pending && !closed.aborted && body.length <= MAX_FRAME);
		return new Promise((resolve, reject) => {
			pending = { resolve, reject };
			// Includes connection time. No timer while waiting for guest work.
			timer = setTimeout(retire, TIMEOUT);
			socket.write(encodeHttpRpcRequest(body, keepAlive), error => {
				if (error) lost();
				else if (pending?.resolve === resolve && parser.bufferedBytes === 0) {
					clearTimeout(timer);
					timer = undefined;
				}
			});
		});
	}
	return { send, dispose };
}

// Persistent RFC 6455 WebSocket for AttachManagedV1.
// The empty adapter has no legal inbound traffic after its single ACK.
function connectAdapterWs(path: string, closed: AbortSignal, retire: () => void) {
	const socket = createConnection(path);
	let pending: { resolve: (reply: Fields) => void; reject: () => void } | undefined;
	let disposed = false;

	function dispose() {
		disposed = true;
		closed.removeEventListener("abort", dispose);
		socket.destroy();
		pending?.reject();
		pending = undefined;
	}
	closed.addEventListener("abort", dispose, { once: true });
	const lost = () => { if (!disposed) retire(); };

	const ready = upgradeWebSocket(
		socket,
		{
			onText(text) {
				try {
					check(pending);
					const frame = fields(JSON.parse(text));
					check(frame.kind === "response" && frame.id === "attach");
					const reply = fields(frame.response);
					const cur = pending;
					pending = undefined;
					cur.resolve(reply);
				} catch {
					retire();
				}
			},
			onError() { lost(); },
			onClose() { lost(); },
		},
		{ maxFrameBytes: MAX_FRAME, timeoutMs: TIMEOUT },
	);
	ready.catch(() => lost());

	async function send(payload: Fields): Promise<Fields> {
		const envelope = JSON.stringify({ kind: "request", id: "attach", request: payload });
		check(!pending && !closed.aborted && Buffer.byteLength(envelope) <= MAX_FRAME);
		const ws = await ready;
		check(!closed.aborted);
		return new Promise((resolve, reject) => {
			pending = { resolve, reject };
			ws.sendText(envelope, error => {
				if (error) lost();
			});
		});
	}
	return { send, dispose };
}

function canonical(path: string | undefined, max: number): path is string {
	return !!path && isAbsolute(path) && resolve(path) === path && !path.includes("\0") && Buffer.byteLength(path) <= max;
}

export function hasManagedLaunch(env: NodeJS.ProcessEnv): boolean {
	return Object.hasOwn(env, "CANT_REPL_LAUNCH") || Object.hasOwn(env, "CANT_REPL_GUEST");
}

export function discardManagedLaunch(env: NodeJS.ProcessEnv) {
	delete env.CANT_REPL_LAUNCH;
	delete env.CANT_REPL_GUEST;
}

function takeLaunch(env: NodeJS.ProcessEnv, cwd: string) {
	const launch = Object.hasOwn(env, "CANT_REPL_LAUNCH") && env.CANT_REPL_LAUNCH;
	// Only pre-pin launches omit this field. Never infer a guest from Ping or tool_info.
	const guest = Object.hasOwn(env, "CANT_REPL_GUEST") ? env.CANT_REPL_GUEST : "janet";
	discardManagedLaunch(env);
	const { CANT_WORKER_SESSION_ID: sessionId, CANT_SOCKET: path } = env;
	check(launch && /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(launch));
	check(env.CANT_WORKER === "1" && env.CANT_WORKER_TURNS === "managed");
	check(nonblank(sessionId) && sessionId === sessionId.trim() && !sessionId.includes("\0") && Buffer.byteLength(sessionId) <= 512);
	// Linux sockaddr_un must fit including the terminator; never let Node truncate it.
	check(canonical(path, 107) && path !== "/" && canonical(cwd, 4096));
	return { sessionId, path, launch, guest };
}

// One short-lived socket per control operation. No spawn, raw request API,
// replay on disconnect or caller-provided routing fields.
export function takeControl(env: NodeJS.ProcessEnv, cwd: string, disabled: string[] = []) {
	const { sessionId, path, launch, guest } = takeLaunch(env, cwd);
	check(guest === "native" && env.CANT_MCP_CWD === cwd);
	const scope = { session_id: sessionId, cwd, launch, disabled_namespaces: [...disabled] };
	const lifetime = new AbortController();
	async function request(body: Fields, signal?: AbortSignal) {
		const cancel = new AbortController();
		const closed = AbortSignal.any([lifetime.signal, cancel.signal, ...(signal ? [signal] : [])]);
		closed.throwIfAborted();
		const wire = connectHttp(path, closed, () => cancel.abort(), false);
		try {
			const reply = await wire.send({ ...body, ...scope });
			check(reply.type === body.type && !JSON.stringify(reply).includes(launch));
			return reply;
		} catch {
			throw new Error("Cant control connection unavailable or launch retired.");
		} finally {
			wire.dispose();
		}
	}
	return {
		close: () => lifetime.abort(),
		async list() {
			const reply = await request({ type: "control_tools" }, AbortSignal.timeout(TIMEOUT));
			check(Array.isArray(reply.tools));
			return reply.tools.map(value => {
				const { name, description, input_schema } = fields(value);
				check(nonblank(name) && typeof description === "string");
				return { name, description, parameters: fields(input_schema) };
			});
		},
		async call(tool: string, args: unknown, signal?: AbortSignal) {
			const reply = await request({ type: "control_call", tool, arguments: structuredClone(args ?? {}) }, signal);
			check(typeof reply.ok === "boolean");
			return { isError: !reply.ok, text: reply.ok ? JSON.stringify(reply.value ?? null) : String(reply.error ?? "Cant control call failed") };
		},
	};
}

export function takeManaged(env: NodeJS.ProcessEnv, cwd: string): ManagedClient | undefined {
	if (!hasManagedLaunch(env)) return undefined;
	const { sessionId, path, launch, guest } = takeLaunch(env, cwd);
	check(guest === "janet" || guest === "psychoscript" || guest === "monty" || guest === "lua");
	const key = { sessionId, cwd, language: guest, workerDriver: "pi" };
	const lifetime = new AbortController();
	const closed = lifetime.signal;
	const close = () => lifetime.abort();
	type Phase = "new" | "negotiated" | "attached";
	let phase: Phase | "busy" = "new";

	const run = async <T>(expected: Phase, signal: AbortSignal, action: (send: (payload: Fields) => Promise<Fields>) => Promise<T>): Promise<T> => {
		let deadline: NodeJS.Timeout | undefined;
		try {
			check(phase === expected && !closed.aborted && !signal.aborted);
			phase = "busy";
			signal.addEventListener("abort", close, { once: true });
			if (expected !== "attached") deadline = setTimeout(close, TIMEOUT);
			const wire = expected === "negotiated"
				? connectAdapterWs(path, closed, close)
				: connectHttp(path, closed, close, expected === "new");
			const result = await action(async payload => {
				const reply = await wire.send(payload);
				check(!closed.aborted && !JSON.stringify(reply).includes(launch));
				return reply;
			});
			check(!closed.aborted);
			if (expected !== "negotiated") wire.dispose();
			phase = expected === "new" ? "negotiated" : "attached";
			return result;
		} catch {
			close();
			throw new Error(`Managed ${MANAGED_NAMES[guest]} connection failed or retired.`);
		} finally {
			clearTimeout(deadline);
			signal.removeEventListener("abort", close);
		}
	};

	const client: ManagedClient = {
		guest, cwd, closed, close,
		negotiate: signal => run("new", signal, async send => {
			const before = pong(await send({ type: "ping" }), guest);
			const info = toolInfo(await send({ type: "tool_info", language: guest, disabled_namespaces: [] }), guest);
			const after = pong(await send({ type: "ping" }), guest);
			check(before.pid === after.pid && before.version === after.version && before.language === after.language);
			return info;
		}),
		attach: signal => run("negotiated", signal, async send => {
			const adapterId = `pi_${randomUUID()}`;
			const ack = await send({
				type: "attach_managed_v1", session_id: sessionId, launch, adapter_id: adapterId,
				scope: "session", private_room_aware: false, capabilities: [],
			});
			check(ack.type === "adapter_attached" && ack.adapter_id === adapterId);
			check(ack.rejected_capabilities === undefined || exact(ack.rejected_capabilities, []));
		}),
		repl: (request, signal) => run("attached", signal, async send => replReply(await send({
			type: "repl_managed_v1", launch, key, request: operation(request),
		}))),
	};
	return Object.freeze(client);
}
