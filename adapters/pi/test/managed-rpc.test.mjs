// Explicit offline gate (not the adapter's locked 1.6 unit tests):
// PI_TEST_MODULES=/absolute/path/to/node_modules node --test test/managed-rpc.test.mjs
// Point at a preinstalled 1.10.0 distribution, not the adapter's node_modules.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, existsSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";

const modules = process.env.PI_TEST_MODULES;
assert.equal(process.versions.node.split(".")[0], "24");
assert.ok(modules && isAbsolute(modules), "set PI_TEST_MODULES to an absolute node_modules path");
function installed(name, version) {
	const pkg = JSON.parse(readFileSync(join(modules, name, "package.json"), "utf8"));
	assert.equal(pkg.version, version, name);
	return pkg;
}
const pkg = "@earendil-works/pi-coding-agent";
const cli = join(modules, pkg, installed(pkg, "1.10.0").bin.pi);
for (const peer of ["pi-ai", "pi-agent-core", "pi-tui"]) installed(`@earendil-works/${peer}`, "1.10.0");
installed("typebox", "1.3.27");

const sessionId = "demo-worker";
const ops = ["eval", "inspect", "search", "describe", "history", "reset", "close"];
const info = {
	type: "tool_info", name: "repl", description: "Janet fixture workspace with files/read.",
	input_schema: {
		type: "object", additionalProperties: false, required: ["op"],
		properties: {
			op: { type: "string", enum: ops },
			code: { type: "string", maxLength: 262144, description: "Janet source from fixture." },
			inputs: { type: "object", additionalProperties: { type: "string" }, description: "Fixture literals." },
			name: { type: "string", maxLength: 1024 }, query: { type: "string", maxLength: 4096 },
			origin: { type: "string", enum: ["user", "all"] }, id: { type: "integer", minimum: 1 },
			offset: { type: "integer", minimum: 0 }, limit: { type: "integer", minimum: 1, maximum: 50 },
			sessionId: { type: "string" }, cwd: { type: "string" }, language: { type: "string", enum: ["janet"] },
		},
	},
};
const jsInfo = structuredClone(info);
jsInfo.description = "PsychoScript JavaScript fixture. Example: cant().files.read({path: 'README.md'}).text";
jsInfo.input_schema.properties.language.enum = ["psychoscript"];
jsInfo.input_schema.properties.code.description = "JavaScript source from fixture.";
jsInfo.input_schema.properties.inputs.description = "Read literal strings via inputs['key'].";
const pong = { type: "pong", pid: 100, version: "0.1.0", drivers: [], languages: ["janet"] };
const write = (stream, value) => stream.write(JSON.stringify(value) + "\n");
const direct = (args) => ({ type: "toolCall", id: randomUUID(), name: "repl", arguments: args });
const script = (code) => ({ ...direct({ code }), name: "codemode" });
const example = { op: "eval", code: "(+ 1 2)", inputs: { label: "café" } };

function stage(t, mode, guest) {
	const dir = mkdtempSync(join(tmpdir(), "rpc-"));
	t.after(() => rmSync(dir, { recursive: true, force: true }));
	const cwd = join(dir, "work");
	const agent = join(dir, "agent");
	const adapter = join(dir, "src", "index.ts");
	const fixture = join(dir, "scripted-provider.ts");
	const skill = join(dir, "demo", "SKILL.md");
	for (const path of [cwd, agent, join(dir, "demo"), join(dir, "src")]) mkdirSync(path);
	writeFileSync(skill, "---\nname: demo\ndescription: Demonstration recipe.\n---\nSynthetic skill.\n");
	writeFileSync(join(agent, "settings.json"), JSON.stringify({
		cacheWarming: "off", retry: { enabled: false }, compaction: { enabled: false }, codemode: { mode: mode ?? "on" },
	}));
	// Keep the repository's pinned peers out of resolution. Pi maps its own peers.
	copyFileSync(join(import.meta.dirname, "fixtures/scripted-provider.ts"), fixture);
	const src = join(import.meta.dirname, "../src");
	for (const file of readdirSync(src)) {
		if (file.endsWith(".ts") && !file.endsWith(".test.ts")) copyFileSync(join(src, file), join(dir, "src", file));
	}
	return { dir, cwd, agent, adapter, fixture, skill, mode, guest, file: join(dir, "session.jsonl") };
}

async function start(t, staged, calls, scenario = "ready") {
	const { dir, cwd, agent, adapter, fixture, skill, mode, file, guest } = staged;
	const language = guest ?? "janet";
	const name = language === "psychoscript" ? "PsychoScript" : "Janet";
	const socket = join(dir, "fake.sock");
	const launch = randomUUID();
	const badStartup = scenario === "schema" || scenario === "stall" || scenario === "wrong-guest";
	const change = new EventEmitter();
	const wire = [], rpc = [], requests = [];
	const sockets = new Set();
	function receive(stream, consume) {
		let pending = "";
		stream.setEncoding("utf8").on("data", (chunk) => {
			const lines = (pending + chunk).split("\n");
			pending = lines.pop();
			for (const line of lines) consume(JSON.parse(line));
			change.emit("event");
		});
	}
	const server = createServer((connection) => {
		sockets.add(connection);
		connection.on("close", () => { sockets.delete(connection); change.emit("event"); });
		receive(connection, (body) => wire.push({ body, connection }));
	});
	server.listen(socket);
	await once(server, "listening");
	const child = spawn(process.execPath, [cli, "--mode", "rpc", "--offline", "--no-approve", "--no-context-files",
		"--no-themes", "--no-prompt-templates", "--no-skills", "--skill", skill, "--no-extensions", "-e", fixture,
		...(scenario === "missing" ? [] : ["-e", adapter]), ...(mode ? ["-e", "builtin:codemode"] : []),
		"--agent-dir", agent, "--session", file, "--provider", "scripted", "--model", "proof",
		"--tools", mode ? "+repl,+codemode" : "+repl",
	], { cwd, stdio: ["pipe", "pipe", "pipe", "pipe"], env: {
		HOME: dir, TMPDIR: dir, XDG_CACHE_HOME: dir, XDG_CONFIG_HOME: dir, XDG_DATA_HOME: dir,
		XDG_RUNTIME_DIR: dir, XDG_STATE_HOME: dir, PI_OFFLINE: "1", SCRIPTED_CALLS: JSON.stringify(calls),
		CANT_SOCKET: socket, CANT_WORKER: "1", CANT_WORKER_TURNS: "managed", CANT_WORKER_SESSION_ID: sessionId,
		...(guest ? { CANT_REPL_GUEST: guest } : {}),
		CANT_REPL_LAUNCH: launch, CANT_FORWARD_ENV: "CANT_REPL_LAUNCH",
	} });
	const closed = once(child, "close");
	let stopped = false;
	t.after(async () => {
		if (!stopped) child.kill("SIGKILL");
		await closed;
		for (const s of sockets) s.destroy();
		if (server.listening) server.close();
	});
	child.on("close", () => { stopped = true; change.emit("event"); });
	let diagnostic = "";
	child.stderr.setEncoding("utf8").on("data", (chunk) => { diagnostic = (diagnostic + chunk).slice(-1200); });
	receive(child.stdout, (event) => rpc.push(event));
	receive(child.stdio[3], (request) => requests.push(request));
	async function wait(label, check, signal = AbortSignal.timeout(10000)) {
		while (!check()) {
			if ((stopped && !sockets.size) || signal.aborted) {
				const types = rpc.map((x) => x.command ?? x.type).slice(-10);
				assert.fail(`Waiting for ${label}; RPC ${types}; wire ${wire.map((x) => x.body.type)}; ${diagnostic}`);
			}
			await once(change, "event", { signal }).catch((err) => { if (!signal.aborted) throw err; });
		}
	}
	let cursor = 0;
	async function next(type) {
		await wait(type, () => wire.length > cursor);
		const packet = wire[cursor++];
		assert.equal(packet.body.type, type);
		if (type === "ping") assert.deepEqual(packet.body, { type });
		return packet;
	}
	const send = (id, type, data) => write(child.stdin, { id, type, ...data });
	async function response(id, command, deadline) {
		const find = () => rpc.find((e) => e.type === "response" && e.id === id);
		await wait(command, find, deadline);
		const event = find();
		assert.equal(event.command, command);
		assert.equal(event.success, true, event.error);
		return event.data;
	}
	async function stop() {
		child.stdin.end();
		await wait("EOF shutdown", () => stopped && !sockets.size);
		assert.deepEqual(await closed, [badStartup ? 1 : 0, null]);
		server.close();
		assert.equal(cursor, wire.length, "unrequested attach, worker, callback, close or retry");
		assert.ok(!JSON.stringify([rpc, requests, diagnostic, existsSync(file) && readFileSync(file, "utf8")]).includes(launch));
		assert.ok(requests.every((r) => r.type === "request" && !r.stampPresent));
	}
	const startup = AbortSignal.timeout(30000);
	send("init-1", "get_state");
	if (scenario !== "missing") {
		const { connection } = await next("ping");
		write(connection, pong);
		const query = await next("tool_info");
		assert.equal(query.connection, connection);
		assert.deepEqual(query.body, { type: "tool_info", language, disabled_namespaces: [] });
		await delay(75);
		assert.ok(!rpc.some((x) => x.id === "init-1"));
		assert.equal(wire.length, cursor);
		const metadata = structuredClone(language === "psychoscript" && scenario !== "wrong-guest" ? jsInfo : info);
		if (scenario === "schema") metadata.input_schema.properties.code.maxLength--;
		if (scenario !== "stall") write(connection, metadata);
		if (badStartup) {
			await wait("failed extension startup", () => stopped, startup);
			assert.match(diagnostic, new RegExp(`Failed to load extension.*Managed ${name}`));
			assert.equal(rpc.length, 0);
			assert.equal(requests.length, 0);
			return { stop };
		}
		assert.equal((await next("ping")).connection, connection);
		write(connection, pong);
	}
	const state = await response("init-1", "get_state", startup);
	assert.equal(state.sessionFile, file);
	assert.ok(state.sessionId.trim() && state.sessionId !== sessionId);
	assert.equal(state.model.provider, "scripted");
	assert.equal(state.model.id, "proof");
	send("commands-2", "get_commands");
	const { commands } = await response("commands-2", "get_commands", startup);
	const markers = commands.filter((c) => /^cant-(?:janet|psychoscript)-v1(?::|$)/.test(c.name));
	assert.equal(wire.length, cursor);
	assert.equal(requests.length, 0);
	if (scenario !== "ready") {
		assert.deepEqual(markers, []);
		return { stop };
	}
	assert.equal(markers.length, 1, diagnostic);
	const [marker] = markers;
	assert.equal(marker.name, `cant-${language}-v1`);
	assert.equal(marker.description, `Cant managed ${name} v1`);
	assert.equal(marker.source, "extension");
	assert.equal(marker.sourceInfo.source, "cli");
	assert.equal(marker.sourceInfo.scope, "temporary");
	assert.equal(marker.sourceInfo.origin, "top-level");
	assert.equal(marker.sourceInfo.path, adapter);

	const prompt = (id) => send(id, "prompt", { message: "Demonstrate the workspace." });
	async function attach(ack = "valid") {
		const deadline = AbortSignal.timeout(30000);
		prompt("turn-3");
		const { body, connection } = await next("attach_managed_v1");
		const { adapter_id } = body;
		assert.ok(adapter_id.trim() && !adapter_id.includes(launch));
		assert.deepEqual(body, {
			type: "attach_managed_v1", session_id: sessionId, adapter_id, launch, scope: "session",
			private_room_aware: false, capabilities: [],
		});
		await delay(75);
		assert.ok(!rpc.some((x) => x.id === "turn-3" || x.type === "agent_start"));
		assert.equal(wire.length, cursor);
		assert.equal(requests.length, 0);
		if (ack !== "late") write(connection, { type: "adapter_attached", adapter_id: ack === "valid" ? adapter_id : "other" });
		const { disposition } = await response("turn-3", "prompt", deadline);
		assert.equal(disposition, ack === "valid" ? "started" : "handled");
		if (ack === "late") {
			await wait("attachment closed", () => connection.destroyed);
			assert.equal(write(connection, { type: "adapter_attached", adapter_id }), false);
		}
		return connection;
	}
	async function operation(request) {
		const { body, connection } = await next("repl_managed_v1");
		assert.deepEqual(body, {
			type: "repl_managed_v1", launch, key: { sessionId, cwd, language, workerDriver: "pi" }, request,
		});
		const text = `receipt-${randomUUID()}`;
		const reply = () => write(connection, { type: "repl", text, isError: false, workspaceId: "demo", generation: 1, status: "ok" });
		return { text, reply };
	}
	let settledThrough = 0;
	async function settle(aborted = false) {
		const settled = () => rpc.slice(settledThrough).find((x) => x.type === "agent_settled");
		await wait("settled", settled);
		assert.equal(settled().aborted, aborted);
		const turn = rpc.slice(settledThrough).filter((x) => x.command === "prompt" || x.type === "agent_settled");
		assert.deepEqual(turn.map((x) => x.type), ["response", "agent_settled"]);
		settledThrough = rpc.indexOf(settled()) + 1;
	}
	async function retired(lateReply) {
		await wait("socket retirement", () => !sockets.size);
		if (lateReply) assert.equal(lateReply(), false);
		const count = requests.length;
		prompt("stale");
		assert.equal((await response("stale", "prompt")).disposition, "handled");
		await stop();
		assert.equal(requests.length, count);
	}
	return { attach, operation, settle, retired, stop, send, response, requests, rpc, state, launch };
}

function payload({ tools, prompt }, mode, metadata = info) {
	const names = tools.map((tool) => tool.name).sort();
	assert.deepEqual(names, mode === "only" ? ["codemode"] : mode ? ["codemode", "repl"] : ["repl"]);
	assert.ok(prompt.includes("Demonstration recipe"));
	if (metadata === jsInfo) {
		assert.match(prompt, /cant\(\)\.files\.read\(\{path: ".*"\}\)\.text \(PsychoScript\)/);
		assert.doesNotMatch(prompt, /Janet|files\/read/);
	} else assert.ok(prompt.includes("files/read (Janet)"));
	if (mode) assert.ok(prompt.includes("tools.repl"));
	if (mode === "only") {
		assert.ok(prompt.includes(metadata.description));
		return;
	}
	const { description, parameters } = tools.find((tool) => tool.name === "repl");
	assert.ok(description.includes(metadata.description));
	assert.equal(parameters.additionalProperties, false);
	assert.deepEqual(parameters.required, ["op"]);
	const p = parameters.properties;
	assert.deepEqual(Object.keys(p).sort(), ["code", "id", "inputs", "limit", "name", "offset", "op", "origin", "query"]);
	assert.deepEqual(p.op.enum, ops);
	assert.equal(p.code.maxLength, 262144);
	for (const name of ["code", "inputs"]) assert.equal(p[name].description, metadata.input_schema.properties[name].description);
}

for (const reason of ["missing", "schema", "stall"]) {
	test(`no marker: ${reason}`, async (t) => {
		const pi = await start(t, stage(t), [], reason);
		await pi.stop();
	});
}

test("PsychoScript refuses a Janet schema before startup", async (t) => {
	const pi = await start(t, stage(t, "on", "psychoscript"), [], "wrong-guest");
	await pi.stop();
});

test("PsychoScript marker, skill prompt, tool schema and attached call agree on the guest", async (t) => {
	const staged = stage(t, "on", "psychoscript");
	const request = { op: "eval", code: "cant().files.read({path: inputs.skill}).text", inputs: { skill: staged.skill } };
	const pi = await start(t, staged, [direct(request)]);
	await pi.attach();
	const { text, reply } = await pi.operation(request);
	reply();
	await pi.settle();
	await pi.stop();
	payload(pi.requests[0], "on", jsInfo);
	assert.ok(JSON.stringify(pi.requests[1].result.content).includes(text));
});

for (const ack of ["wrong", "late"]) {
	test(`no model request: ${ack} attach acknowledgement`, async (t) => {
		const pi = await start(t, stage(t), [direct(example)]);
		await pi.attach(ack);
		await pi.retired();
		assert.equal(pi.requests.length, 0);
	});
}

test("ready → prompt → attachment → direct tools → settle; EOF and fresh launch on same file", async (t) => {
	const staged = stage(t);
	const operations = [example, { op: "inspect", name: "x" }, { op: "search", query: "x" }, { op: "describe", name: "x" },
		{ op: "history", limit: 2 }, { op: "reset" }, { op: "close" }];
	const invalid = direct({ op: "reset", sessionId: "another" });
	const pi = await start(t, staged, [...operations.map(direct), invalid]);
	await pi.attach();
	const receipts = [];
	for (const request of operations) {
		const { text, reply } = await pi.operation(request);
		receipts.push(text);
		reply();
	}
	await pi.settle();
	await pi.stop();
	const order = pi.rpc.filter((e) => ["response", "agent_start", "agent_settled"].includes(e.type))
		.map((e) => e.data?.disposition ?? e.command ?? e.type);
	assert.deepEqual(order, ["get_state", "get_commands", "started", "agent_start", "agent_settled"]);
	t.diagnostic(order.join(" → "));
	assert.equal(pi.requests.length, operations.length + 2);
	payload(pi.requests[0]);
	for (const [index, text] of receipts.entries()) {
		const { result } = pi.requests[index + 1];
		assert.equal(result.toolName, "repl");
		assert.equal(result.isError, false);
		assert.ok(JSON.stringify(result.content).includes(text));
	}
	assert.equal(pi.requests.at(-1).result.isError, true);
	const resumed = await start(t, staged, [direct(example)]);
	assert.equal(resumed.state.sessionId, pi.state.sessionId);
	assert.notEqual(resumed.launch, pi.launch);
	assert.ok(resumed.state.messageCount > 0);
	await resumed.attach();
	(await resumed.operation(example)).reply();
	await resumed.settle();
	await resumed.stop();
});

test("a second accepted turn reuses only the same live attachment", async (t) => {
	const pi = await start(t, stage(t), [direct(example), null, direct({ op: "history" })]);
	await pi.attach();
	(await pi.operation(example)).reply();
	await pi.settle();
	pi.send("turn-4", "prompt", { message: "Show the history." });
	assert.equal((await pi.response("turn-4", "prompt")).disposition, "started");
	const history = await pi.operation({ op: "history" });
	history.reply();
	await pi.settle();
	await pi.stop();
	assert.ok(JSON.stringify(pi.requests.at(-1).result.content).includes(history.text));
});

const nested = script(`return await Promise.all([tools.repl(${JSON.stringify(example)}), tools.repl({op:"history"})]);`);
for (const mode of ["on", "only"]) {
	test(`codemode ${mode}: nested Janet calls return real wire replies`, async (t) => {
		const pi = await start(t, stage(t, mode), [nested]);
		await pi.attach();
		const a = await pi.operation(example);
		a.reply();
		const b = await pi.operation({ op: "history" });
		b.reply();
		await pi.settle();
		await pi.stop();
		payload(pi.requests[0], mode);
		assert.equal(pi.requests.length, 2);
		const { result } = pi.requests[1];
		assert.equal(result.toolName, "codemode");
		assert.equal(result.isError, false);
		for (const { text } of [a, b]) assert.ok(JSON.stringify(result.content).includes(text));
		const ends = pi.rpc.filter((x) => x.type === "tool_execution_end" && x.toolName === "repl");
		assert.deepEqual(ends.map((x) => x.parentToolCallId), [nested.id, nested.id]);
	});
}

test("abort while parallel nested calls are pending retires the launch and drops queued work", async (t) => {
	const pi = await start(t, stage(t, "only"), [nested]);
	await pi.attach();
	const pending = await pi.operation(example);
	pi.send("cancel", "abort");
	await pi.response("cancel", "abort");
	await pi.settle(true);
	await pi.retired(pending.reply);
});

for (const event of ["attachment loss", "unsolicited callback"]) {
	test(`${event} during eval: no provider, retry or late result`, async (t) => {
		const pi = await start(t, stage(t), [direct(example)]);
		const attachment = await pi.attach();
		const pending = await pi.operation(example);
		if (event === "attachment loss") attachment.destroy();
		else write(attachment, {
			type: "invoke_capability", caller_session_id: sessionId, call_id: "late", tool_name: "repl", args: { op: "reset" },
		});
		await pi.settle();
		await pi.retired(pending.reply);
		assert.equal(pi.requests[1].result.isError, true);
	});
}

test("script-callable tool is denied, then withdrawn without advertising capabilities", async (t) => {
	const pi = await start(t, stage(t, "only"), [script("return await tools.proof_trap({});"), direct(example)]);
	await pi.attach();
	await pi.settle();
	await pi.stop();
	assert.equal(pi.requests.length, 3);
	assert.equal(pi.requests[0].trap, "codemode");
	assert.equal(pi.requests[1].trap, "hidden");
	assert.equal(pi.requests[1].result.isError, true);
	assert.equal(pi.requests[2].result.isError, true, "a hidden repl cannot be called directly");
	assert.ok(pi.rpc.some((e) => e.type === "tool_execution_end" && e.toolName === "proof_trap" && e.isError));
});

for (const command of ["new_session", "fork"]) {
	test(`${command}: cancelled and retired, no stale reset or close`, async (t) => {
		const pi = await start(t, stage(t), [direct(example)]);
		await pi.attach();
		(await pi.operation(example)).reply();
		await pi.settle();
		pi.send("list", "get_fork_messages");
		const { messages } = await pi.response("list", "get_fork_messages");
		pi.send("switch", command, command === "fork" ? { entryId: messages[0].entryId } : {});
		assert.equal((await pi.response("switch", command)).cancelled, true);
		await pi.retired();
	});
}

test("extension reload cannot restore readiness or reattach", async (t) => {
	const pi = await start(t, stage(t), []);
	await pi.attach();
	await pi.settle();
	// Synthetic command, not a prompt the managed host may send.
	pi.send("reload", "prompt", { message: "/proof-reload" });
	assert.equal((await pi.response("reload", "prompt")).disposition, "handled");
	pi.send("after", "get_commands");
	const { commands } = await pi.response("after", "get_commands");
	assert.ok(!commands.some((x) => x.name.startsWith("cant-janet-v1")));
	await pi.stop();
	assert.equal(pi.requests.length, 1);
});
