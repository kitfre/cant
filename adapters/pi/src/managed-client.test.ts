import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { test, type TestContext } from "node:test";
import type { ReplRequest } from "./client.ts";
import { takeManaged, type ManagedGuest } from "./managed-client.ts";
import { encodeWsFrame, wsAcceptKey } from "./v2-wire.ts";

const launch = "12345678-1234-4123-a456-123456789abc";
const sessionId = "sess_demo";
const cwd = "/workspace/demo";
const signal = new AbortController().signal;
const pong = { type: "pong", languages: ["janet"], pid: 42, version: "demo", drivers: [] };
const properties = {
	op: { type: "string", enum: ["eval", "inspect", "search", "describe", "history", "reset", "close"] },
	language: { type: "string", enum: ["janet"] },
	code: { type: "string", maxLength: 262144, description: "Janet forms" },
	inputs: { type: "object", additionalProperties: { type: "string" }, description: "Literal strings" },
	sessionId: { type: "string" }, cwd: { type: "string" },
};
const info = {
	type: "tool_info", name: "repl", description: "Janet REPL",
	input_schema: { type: "object", additionalProperties: false, required: ["op"], properties },
};
const response = { type: "repl", text: "résultat\u2028ok", isError: false, workspaceId: "workspace", generation: 0, status: "ok" };

function environment(path: string): NodeJS.ProcessEnv {
	return {
		CANT_WORKER: "1", CANT_WORKER_TURNS: "managed", CANT_SOCKET: path,
		CANT_WORKER_SESSION_ID: sessionId, CANT_REPL_LAUNCH: launch,
		CANT_FORWARD_ENV: "CANT_REPL_LAUNCH,CANT_ROOM_CHANNEL", CANT_ROOM_CHANNEL: "ignored-room",
	};
}

const httpReply = (value: unknown) => {
	const body = Buffer.from(JSON.stringify(value), "utf8");
	return Buffer.concat([
		Buffer.from(`HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n`, "utf8"),
		body,
	]);
};
const wsReply = (value: unknown) => encodeWsFrame(0x1, Buffer.from(JSON.stringify(value), "utf8"), false);
const wsAck = (value: unknown) => wsReply({ kind: "response", id: "attach", response: value });

// The fake peer never sends anything implicitly: tests control each barrier.
async function fixture(t: TestContext, guest?: ManagedGuest) {
	const dir = mkdtempSync(join(tmpdir(), "cj-"));
	const path = join(dir, "peer");
	const sockets = new Set<Socket>();
	const inbox = new PassThrough({ objectMode: true });
	const frames = inbox[Symbol.asyncIterator]();
	const seen: string[] = [];
	const server = createServer(socket => {
		sockets.add(socket);
		socket.on("error", () => {}).on("close", () => sockets.delete(socket));
		let buf: Buffer<ArrayBufferLike> = Buffer.alloc(0);
		let isWs = false;
		const parseWs = () => {
			for (;;) {
				if (buf.length < 2) return;
				const b1 = buf[1]!;
				const masked = (b1 & 0x80) !== 0;
				let len = b1 & 0x7f;
				let off = 2;
				if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
				else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
				const maskLen = masked ? 4 : 0;
				if (buf.length < off + maskLen + len) return;
				const payload = Buffer.from(buf.subarray(off + maskLen, off + maskLen + len));
				if (masked) {
					const mask = buf.subarray(off, off + 4);
					for (let i = 0; i < len; i++) payload[i] = payload[i]! ^ mask[i & 3]!;
				}
				const opcode = buf[0]! & 0x0f;
				buf = Buffer.from(buf.subarray(off + maskLen + len));
				if (opcode === 0x1) {
					const env = JSON.parse(payload.toString("utf8"));
					const message = env.kind === "request" ? env.request : env;
					seen.push(message.type);
					inbox.write({ socket, message });
				}
			}
		};
		socket.on("data", (chunk: Buffer) => {
			buf = buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([buf, chunk]);
			if (isWs) { parseWs(); return; }
			for (;;) {
				const idx = buf.indexOf(Buffer.from("\r\n\r\n"));
				if (idx < 0) return;
				const head = buf.subarray(0, idx).toString("latin1");
				if (head.startsWith("GET /v2/ws ")) {
					const key = /sec-websocket-key:\s*([^\r\n]+)/i.exec(head)?.[1]?.trim() ?? "";
					socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${wsAcceptKey(key)}\r\n\r\n`);
					buf = Buffer.from(buf.subarray(idx + 4));
					isWs = true;
					parseWs();
					return;
				}
				const cl = Number(/content-length:\s*(\d+)/i.exec(head)?.[1] ?? "0");
				if (buf.length < idx + 4 + cl) return;
				const body = buf.subarray(idx + 4, idx + 4 + cl).toString("utf8");
				buf = Buffer.from(buf.subarray(idx + 4 + cl));
				const message = JSON.parse(body);
				seen.push(message.type);
				inbox.write({ socket, message });
			}
		});
	});
	server.listen(path);
	await once(server, "listening");
	const env = environment(path);
	if (guest) env.CANT_REPL_GUEST = guest;
	const client = takeManaged(env, cwd)!;
	assert.equal(client.guest, guest ?? "janet");
	assert(!Object.hasOwn(env, "CANT_REPL_GUEST"));
	t.after(async () => {
		client.close();
		for (const socket of sockets) socket.destroy();
		inbox.destroy();
		await new Promise<void>(done => server.close(() => done()));
		rmSync(dir, { recursive: true, force: true });
	});
	assert(!Object.hasOwn(env, "CANT_REPL_LAUNCH"));
	Object.assign(env, { CANT_REPL_GUEST: "wrong", CANT_SOCKET: "/wrong", CANT_WORKER_SESSION_ID: "wrong", CANT_REPL_LAUNCH: "wrong" });
	async function next(type: string) {
		const { socket, message }: { socket: Socket; message: Record<string, unknown> } = (await frames.next()).value;
		assert.equal(message.type, type);
		return { socket, message };
	}
	async function negotiate() {
		const result = client.negotiate(signal);
		const first = await next("ping");
		assert.deepEqual(first.message, { type: "ping" });
		first.socket.write(httpReply(pong));
		const tool = await next("tool_info");
		assert.equal(tool.socket, first.socket);
		assert.deepEqual(tool.message, { type: "tool_info", language: guest ?? "janet", disabled_namespaces: [] });
		const metadata = structuredClone(info);
		metadata.input_schema.properties.language.enum = [guest ?? "janet"];
		tool.socket.write(httpReply(metadata));
		const last = await next("ping");
		assert.equal(last.socket, first.socket);
		last.socket.write(httpReply(pong));
		const schema = await result;
		assert.deepEqual(schema.inputSchema.properties, {
			code: { description: properties.code.description }, inputs: { description: properties.inputs.description },
		});
	}
	async function attach() {
		await negotiate();
		const done = client.attach(signal);
		const { socket, message } = await next("attach_managed_v1");
		assert.equal(typeof message.adapter_id, "string");
		assert.deepEqual(message, {
			type: "attach_managed_v1", session_id: sessionId, adapter_id: message.adapter_id,
			launch, scope: "session", private_room_aware: false, capabilities: [],
		});
		const ack = { type: "adapter_attached", adapter_id: message.adapter_id };
		return { socket, ack, done };
	}
	return { client, next, seen, attach, negotiate };
}

test("only absence selects legacy; malformed stamps are consumed synchronously", () => {
	assert.equal(takeManaged({ CANT_WORKER: "1" }, cwd), undefined);
	assert.throws(() => takeManaged({ CANT_REPL_GUEST: "psychoscript" }, cwd), /Invalid managed/);
	for (const invalid of [
		{ CANT_REPL_GUEST: "" }, { CANT_REPL_GUEST: "ruby" }, { CANT_REPL_GUEST: "js" }, { CANT_REPL_GUEST: "janet " },
		{ CANT_REPL_LAUNCH: "" }, { CANT_REPL_LAUNCH: "bad" }, { CANT_REPL_LAUNCH: launch.replace("4123", "1123") },
		{ CANT_WORKER_SESSION_ID: " " }, { CANT_WORKER_SESSION_ID: " visitor" }, { CANT_WORKER_TURNS: "" },
		{ CANT_WORKER: "0" }, { CANT_SOCKET: "" }, { CANT_SOCKET: "peer" }, { CANT_SOCKET: "/a/../b" },
		{ CANT_SOCKET: "/" + "x".repeat(107) }, { CANT_SOCKET: "/a\0b" },
	]) {
		const env = { ...environment("/demo.sock"), ...invalid };
		assert.throws(() => takeManaged(env, cwd), /Invalid managed/);
		assert(!Object.hasOwn(env, "CANT_REPL_GUEST"));
		assert(!Object.hasOwn(env, "CANT_REPL_LAUNCH"));
	}
	assert.throws(() => takeManaged(environment("/demo.sock"), "relative"));
});

test("bounded startup, private metadata, all operations stamped, split UTF-8 and absent optionals", async t => {
	const { client, next, seen, attach } = await fixture(t);
	assert.equal(client.cwd, cwd);
	assert(!JSON.stringify(client).includes(launch));
	const { socket, ack, done } = await attach();
	socket.write(wsAck(ack));
	await done;
	const requests: ReplRequest[] = [
		{ op: "eval", code: "(get inputs \"name\")", inputs: { name: "É", buildID: "A" } },
		{ op: "inspect", name: "a", origin: "user" }, { op: "search", query: "λ", origin: "all" },
		{ op: "describe", name: "files/read" }, { op: "history", id: 1, offset: 0, limit: 50 }, { op: "reset" }, { op: "close" },
	];
	for (const request of requests) {
		const pending = client.repl(request, signal);
		const call = await next("repl_managed_v1");
		assert.notEqual(call.socket, socket);
		assert.deepEqual(call.message, {
			type: "repl_managed_v1", launch, key: { sessionId, cwd, language: "janet", workerDriver: "pi" }, request,
		});
		const bytes = httpReply({ ...response, rawValue: false });
		const cut = bytes.indexOf("é") + 1;
		call.socket.write(bytes.subarray(0, cut));
		await new Promise<void>(resolve => setImmediate(resolve));
		call.socket.write(bytes.subarray(cut));
		const reply = await pending;
		assert.equal(reply.text, response.text);
		assert.equal(reply.rawValue, false);
	}
	client.close();
	assert(client.closed.aborted);
	assert.deepEqual(seen, ["ping", "tool_info", "ping", "attach_managed_v1", ...requests.map(() => "repl_managed_v1")]);
});

for (const [guest, code] of [
	["psychoscript", "cant().files.read({path: 'README.md'}).text"],
	["lua", "files.read{path='README.md'}.text"],
] as const) {
	test(`${guest} uses primary ping, static guest metadata, and a pinned key after attach`, async t => {
		const { client, attach, next } = await fixture(t, guest);
		const { socket, ack, done } = await attach();
		socket.write(wsAck(ack));
		await done;
		const request = { op: "eval", code } as const;
		const pending = client.repl(request, signal);
		const call = await next("repl_managed_v1");
		assert.deepEqual(call.message, {
			type: "repl_managed_v1", launch, key: { sessionId, cwd, language: guest, workerDriver: "pi" }, request,
		});
		call.socket.write(httpReply(response));
		await pending;
	});
}

test("a guest mismatch or ambiguous schema retires the launch before attachment", async t => {
	for (const guest of ["janet", "psychoscript", "lua"] as const) {
		const other = guest === "janet" ? "psychoscript" : "janet";
		for (const advertised of [[other], [guest, other], [guest, guest]]) {
			const { client, next, seen } = await fixture(t, guest);
			const failed = assert.rejects(client.negotiate(signal));
			(await next("ping")).socket.write(httpReply(pong));
			const wrong = structuredClone(info);
			wrong.input_schema.properties.language.enum = advertised;
			(await next("tool_info")).socket.write(httpReply(wrong));
			await failed;
			assert(client.closed.aborted);
			await assert.rejects(client.attach(signal));
			assert.deepEqual(seen, ["ping", "tool_info"]);
		}
	}
});

test("bad guest, unsafe driver, wrong schema or changed daemon cannot negotiate or retry", async t => {
	const wrongCode = { ...properties.code, type: "number" };
	for (const replies of [
		[{ ...pong, languages: ["monty"] }], [{ ...pong, drivers: ["pi"] }],
		[pong, { ...info, input_schema: { ...info.input_schema, properties: { ...properties, code: wrongCode } } }],
		[pong, info, { ...pong, pid: 7 }],
	]) {
		const { client, next, seen } = await fixture(t);
		const failed = assert.rejects(client.negotiate(signal));
		for (const reply of replies) (await next(reply.type === "pong" ? "ping" : "tool_info")).socket.write(httpReply(reply));
		await failed;
		assert(client.closed.aborted);
		await assert.rejects(client.negotiate(signal));
		assert.equal(seen.length, replies.length);
	}
});

test("reject early invoke, wrong or partial ACK, malformed, invalid UTF-8 and oversize", async t => {
	for (const invalid of [
		wsReply({ kind: "invoke_capability" }), wsAck({ type: "adapter_attached", adapter_id: "other" }),
		"rejected", "duplicate", encodeWsFrame(0x1, Buffer.from("{", "utf8"), false),
		encodeWsFrame(0x1, Buffer.from([0xff, 10]), false),
		encodeWsFrame(0x1, Buffer.alloc(2 * 1024 * 1024 + 1, 32), false),
	]) {
		const { attach, client, seen } = await fixture(t);
		const { socket, ack, done } = await attach();
		const failed = assert.rejects(done);
		socket.write(invalid === "rejected" ? wsAck({ ...ack, rejected_capabilities: [{}] }) :
			invalid === "duplicate" ? Buffer.concat([wsAck(ack), wsAck(ack)]) : invalid);
		await failed;
		await assert.rejects(client.repl({ op: "reset" }, signal));
		assert.equal(seen.length, 4);
	}
});

test("a single probe deadline, late ACK and no deadline on guest work", async t => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	const probing = await fixture(t);
	const expired = assert.rejects(probing.client.negotiate(signal));
	const ping = await probing.next("ping");
	t.mock.timers.tick(4900);
	ping.socket.write(httpReply(pong));
	await probing.next("tool_info");
	t.mock.timers.tick(101);
	await expired;
	const waiting = await fixture(t);
	const late = await waiting.attach();
	const failed = assert.rejects(late.done);
	t.mock.timers.tick(5001);
	late.socket.write(wsAck(late.ack));
	await failed;
	assert(waiting.client.closed.aborted);

	const { client, attach, next } = await fixture(t);
	const { socket, ack, done } = await attach();
	socket.write(wsAck({ ...ack, rejected_capabilities: [] }));
	await done;
	const result = client.repl({ op: "eval", code: "42" }, signal);
	const call = await next("repl_managed_v1");
	t.mock.timers.tick(60_000);
	call.socket.write(httpReply({ ...response, submissionId: 1 }));
	assert.equal((await result).submissionId, 1);
});

test("abort, adapter loss, callback or hostile reply retires every socket without replay or echoes", async t => {
	for (const fault of ["abort", "lost", "callback", "error", "wrong", "echo"]) {
		const { client, attach, next, seen } = await fixture(t);
		const { socket, ack, done } = await attach();
		socket.write(wsAck(ack));
		await done;
		const ctrl = new AbortController();
		const rejected = assert.rejects(client.repl({ op: "reset" }, ctrl.signal), {
			message: "Managed Janet connection failed or retired.",
		});
		const call = await next("repl_managed_v1");
		switch (fault) {
			case "abort": ctrl.abort(launch); break;
			case "lost": socket.destroy(); break;
			case "callback": socket.write(wsReply({ kind: "invoke_capability", tool_name: "demo" })); break;
			case "error": call.socket.write(httpReply({ type: "error", message: "CANT_REPL_LAUNCH cant-janet-v1" })); break;
			case "wrong": call.socket.write(httpReply({ ...response, isError: "no" })); break;
			case "echo": call.socket.write(httpReply({ ...response, text: launch })); break;
		}
		await rejected;
		assert(client.closed.aborted);
		await assert.rejects(client.repl({ op: "reset" }, signal));
		assert.equal(seen.length, 5);
	}
});

test("selectors in untrusted operation arguments never cross the wire", async t => {
	const { client, attach, seen } = await fixture(t);
	const { socket, ack, done } = await attach();
	socket.write(wsAck(ack));
	await done;
	const args = { op: "reset", sessionId: "other", env: environment("/other"), toJSON: () => ({ op: "close" }) } as const;
	await assert.rejects(client.repl(args, signal), /failed or retired/);
	assert.equal(seen.length, 4);
});
