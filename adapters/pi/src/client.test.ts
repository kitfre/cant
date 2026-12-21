import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { CantClient, resolveCantBinary, type DaemonEvent } from "./client.ts";
import { collectForwardedEnv } from "./index.ts";

test("binary selection honors explicit paths then PATH, without consulting checkout targets", async (t) => {
	assert.equal(resolveCantBinary({}), "cant");
	assert.equal(resolveCantBinary({ CANT_BIN: " /workspace/demo/cant " }), "/workspace/demo/cant");
	const dir = mkdtempSync(join(tmpdir(), "cant-missing-"));
	t.after(() => rmSync(dir, { recursive: true, force: true }));
	const options = { socketPath: join(dir, "demo.sock"), binaryPath: join(dir, "missing-cli") };
	await assert.rejects(new CantClient(options).ping(), /Cannot start .*missing-cli on .*demo\.sock/);
	await assert.rejects(new CantClient({ ...options, autoSpawn: false }).ping(), /connect ENOENT/);
});

test("pin exactly one known language and never silently renegotiate after a switch", async (t) => {
	for (const languages of [undefined, "steel", [], ["other"], ["steel", "monty"], ["monty", "monty"]]) {
		const client = new CantClient();
		t.mock.method(client, "ping", async () => ({ languages }));
		await assert.rejects(client.language(), /expected one guest/);
	}
	const client = new CantClient({ expectedLanguage: "monty" });
	let id = "monty";
	const ping = t.mock.method(client, "ping", async () => ({ languages: [id] }));
	assert.deepEqual(await Promise.all([client.language(), client.language()]), ["monty", "monty"]);
	assert.equal(ping.mock.callCount(), 1);
	id = "steel";
	await assert.rejects(client.checkedPing(), /expected monty.*steel.*reload/);
	assert.equal(await client.language(), "monty");
	await assert.rejects(client.repl({ sessionId: "demo", cwd: "/workspace/demo", language: "steel" }, { op: "close" }), /expected monty.*steel/);
	t.mock.method(client, "request", async () => ({ input_schema: { properties: { language: { enum: [id] } } } }));
	await assert.rejects(client.toolInfo({ language: "monty" }), /expected monty.*steel/);
});

test("attachAdapter rejects immediately when daemon returns an error frame (e.g. stale daemon)", async () => {
	const sock = join(tmpdir(), `cant-stale-test-${randomUUID().slice(0, 8)}.sock`);
	const server = createServer((conn) => {
		conn.once("data", () => {
			conn.write(`${JSON.stringify({ type: "error", message: "Invalid request: unknown variant `attach_adapter`" })}\n`);
		});
	});
	await new Promise<void>((resolve) => server.listen(sock, resolve));
	try {
		const client = new CantClient({ socketPath: sock });
		const raced = await Promise.race([
			client
				.attachAdapter({
					sessionId: "s1",
					onInvokeCapability: async () => null,
				})
				.then(() => "attached")
				.catch((err) => `rejected:${err instanceof Error ? err.message : String(err)}`),
			new Promise<string>((r) => setTimeout(() => r("HUNG"), 500)),
		]);
		assert.notEqual(raced, "HUNG", "attachAdapter hung on daemon error response!");
		assert.match(raced, /^rejected:/);
	} finally {
		server.close();
		rmSync(sock, { force: true });
	}
});

for (const outcome of ["rejected", "dropped", "unsubscribed"]) {
	test(`onClose reports only an unexpected loss of a live subscription: ${outcome}`, { timeout: 5_000 }, async (t) => {
		const dir = mkdtempSync(join(tmpdir(), "cant-sub-"));
		const socketPath = join(dir, "cant.sock");
		const server = createServer((conn) => {
			conn.once("data", () => {
				const reply = outcome === "rejected" ? { type: "error", message: "unavailable" } : { type: "ok" };
				conn.write(`${JSON.stringify(reply)}\n`);
				if (outcome === "dropped") conn.end();
			});
		});
		t.after(() => {
			server.close();
			rmSync(dir, { recursive: true, force: true });
		});
		await new Promise<void>((resolve) => server.listen(socketPath, resolve));
		const client = new CantClient({ socketPath });
		// Observe the client socket's close event rather than sleeping to infer callback delivery.
		const socket = await client.connectOrSpawn();
		t.after(() => { socket.destroy(); });
		client.connectOrSpawn = async () => socket;
		const closed = once(socket, "close");
		const onClose = t.mock.fn();
		const subscription = client.subscribe("s1", () => {}, { onClose });
		if (outcome === "rejected") {
			await assert.rejects(subscription, /unavailable/);
		} else {
			const unsubscribe = await subscription;
			if (outcome === "unsubscribed") unsubscribe();
		}
		await closed;
		assert.equal(onClose.mock.callCount(), outcome === "dropped" ? 1 : 0);
	});
}

test("CantClient reverse-RPC external capabilities, Pi worker driver, and live Subscribe events", async (t) => {
	const dir = mkdtempSync(join(tmpdir(), "cant-pi-"));
	const sock = join(dir, "cant.sock");
	// A private socket alone doesn't isolate the daemon's exclusive SQLite lock.
	const env = process.env;
	process.env = {
		...env,
		CANT_SOCKET: sock,
		CANT_DATA_DIR: join(dir, "data"),
		CANT_CONFIG: join(dir, "config.json"),
	};
	t.after(() => {
		process.env = env;
		rmSync(dir, { recursive: true, force: true });
	});
	const client = new CantClient();
	const sessionId = `pi-test-${randomUUID().slice(0, 8)}`;
	const cwd = process.cwd();

	try {
		const pong = await client.ping();
		assert.ok(pong.languages.includes("steel"));
		assert.ok(pong.drivers.includes("pi"));
		assert.ok(pong.drivers.includes("agy"));
		const info = await client.toolInfo({ language: await client.language(), sessionId });
		assert.match(info.inputSchema.properties?.code?.description ?? "", /Steel Scheme/);
		assert.match(info.inputSchema.properties?.inputs?.description ?? "", /\(input 'key\)/);

		const events: DaemonEvent[] = [];
		const unsub = await client.subscribe(sessionId, (ev) => events.push(ev));

		const adapter = await client.attachAdapter({
			sessionId,
			workerDriver: "pi",
			initialCapabilities: [
				{
					toolName: "mcp__demo__echo",
					apiPath: ["mcp", "demo", "echo"],
					description: "Echo a message back from the Pi adapter",
					paramsSchema: {
						type: "object",
						additionalProperties: false,
						required: ["msg"],
						properties: { msg: { type: "string" } },
					},
					steelPositional: ["msg"],
				},
			],
			async onInvokeCapability(toolName, args) {
				assert.equal(toolName, "mcp__demo__echo");
				const record = args as { msg: string };
				return { echoed: `pi:${record.msg}` };
			},
			async onRunWorker(spec, emitProgress) {
				if (spec.name === "bg-test") {
					assert.deepEqual(spec.input, { n: 7 });
					assert.deepEqual(spec.outputSchema, { type: "object" });
				}
				emitProgress(`working on ${spec.name}\n`);
				return {
					text: `done:${spec.task}`,
					data: { driver: "pi", ok: true },
				};
			},
		});

		try {
			// 1. Call Pi's reverse-RPC external MCP capability from from the Steel runner!
			const mcpReply = await client.repl(
				{ sessionId, cwd, language: "steel", workerDriver: "pi" },
				{ op: "eval", code: `(get (mcp/demo/echo "hello") 'echoed)` },
			);
			assert.equal(mcpReply.isError, false, mcpReply.text);
			assert.match(mcpReply.text, /pi:hello/);

			// 2. Call foreground agents/run routed to the attached "pi" worker driver!
			const runReply = await client.repl(
				{ sessionId, cwd, language: "steel", workerDriver: "pi" },
				{ op: "eval", code: `(get (get (agents/run "check-it") 'data) 'driver)` },
			);
			assert.equal(runReply.isError, false, runReply.text);
			assert.match(runReply.text, /pi/);

			// 3. Launch a background delegate via "pi" driver and verify Subscribe receives events!
			const delReply = await client.repl(
				{ sessionId, cwd, language: "steel", workerDriver: "pi" },
				{ op: "eval", code: `(define d (agents/start "bg-task" #:name "bg-test" #:input (obj (n 7)) #:output-schema (obj (type "object")))) (get d 'id)` },
			);
			assert.equal(delReply.isError, false, delReply.text);

			const delegate = (await client.listJobs(sessionId)).find((job) => job.name === "bg-test");
			assert.ok(delegate, "expected the background delegate in the session's job list");
			// Output and lifecycle events use separate queues; completion can arrive before progress.
			await t.waitFor(() => {
				assert.ok(events.some((e) => e.event === "job_updated" && e.job.id === delegate.id), "missing delegate update");
				assert.ok(events.some((e) => e.event === "job_output" && e.id === delegate.id), "missing delegate output");
				assert.ok(events.some((e) => e.event === "job_completed" && e.notice.jobId === delegate.id), "missing delegate completion");
			}, { timeout: 1_500 });

			const resReply = await client.repl(
				{ sessionId, cwd, language: "steel", workerDriver: "pi" },
				{ op: "eval", code: `(define answer (agents/result (get d 'id))) (list (get answer 'text) (get-in answer '(data driver)))` },
			);
			assert.equal(resReply.isError, false, resReply.text);
			assert.match(resReply.text, /done:bg-task/);
			assert.match(resReply.text, /pi/);
			assert.equal(delegate.kind, "delegate");
			assert.equal((await client.tailJob(delegate.id)).output, "done:bg-task");

			// 4. Verify session-forwarded env flows to system/exec and can be overridden per call.
			const envReply = await client.repl(
				{
					sessionId,
					cwd,
					language: "steel",
					workerDriver: "pi",
					env: { CARGO_TARGET_DIR: "/tmp/cant-session-target", BEAVER_WORKSPACE: "/repo/spindle" },
				},
				{
					op: "eval",
					code: `(list (get (system/exec "sh" '("-c" "printf '%s|%s' $CARGO_TARGET_DIR $BEAVER_WORKSPACE")) 'stdout) (get (system/exec "sh" '("-c" "printf '%s' $CARGO_TARGET_DIR") #:env (obj (CARGO_TARGET_DIR "/tmp/override"))) 'stdout))`,
				},
			);
			assert.equal(envReply.isError, false, envReply.text);
			assert.match(envReply.text, /\/tmp\/cant-session-target\|\/repo\/spindle/);
			assert.match(envReply.text, /\/tmp\/override/);
		} finally {
			adapter.close();
			unsub();
		}
	} finally {
		// Unlike client.request, CLI shutdown waits for teardown and never auto-spawns.
		execFileSync(client.binaryPath, ["--socket", sock, "shutdown"]);
	}
});

test("collectForwardedEnv omits slot defaults but preserves empty and custom wrappers", () => {
	const auto = { CANT_POOL_RUSTC_WRAPPER: "/bin/demo" };
	assert.deepEqual(collectForwardedEnv({ ...auto, RUSTC_WRAPPER: "/bin/demo" }), {});
	for (const wrapper of ["", "/bin/custom"]) {
		assert.deepEqual(collectForwardedEnv({ ...auto, RUSTC_WRAPPER: wrapper }), { RUSTC_WRAPPER: wrapper });
	}
});

test("collectForwardedEnv forwards cache/beaver and explicit CANT_FORWARD_ENV vars only", () => {
	const env = collectForwardedEnv({
		CARGO_TARGET_DIR: "/cache/target",
		BEAVER_WORKSPACE: "/repo/spindle",
		SCCACHE_DIR: "/cache/sccache",
		RUSTC_WRAPPER: "sccache",
		CANT_FORWARD_ENV: "MY_CACHE, EMPTY",
		MY_CACHE: "/cache/my",
		EMPTY: "",
		TERM: "xterm-256color",
		SSH_AUTH_SOCK: "/tmp/agent.sock",
	});
	assert.deepEqual(env, {
		CARGO_TARGET_DIR: "/cache/target",
		BEAVER_WORKSPACE: "/repo/spindle",
		SCCACHE_DIR: "/cache/sccache",
		RUSTC_WRAPPER: "sccache",
		MY_CACHE: "/cache/my",
	});
});
