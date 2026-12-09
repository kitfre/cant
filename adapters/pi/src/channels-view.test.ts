import assert from "node:assert/strict";
import test from "node:test";
import type { ExtensionAPI, ExtensionCommandContext, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { visibleWidth, type Component } from "@earendil-works/pi-tui";
import { assignPeerColors, formatFooterStatus } from "./channels-view.ts";
import type { CantClient, ChannelMessage, ChannelSummary, DaemonEvent, JobSummary } from "./client.ts";
import { registerJobsUi } from "./jobs-overlay.ts";

const flush = () => new Promise<void>((resolve) => setImmediate(resolve));

function makeChannel(overrides: Partial<ChannelSummary> = {}): ChannelSummary {
	return {
		id: "ch-1",
		kind: "room",
		name: "auth-review",
		topic: "token refresh race",
		closed: false,
		members: ["pi-main", "reviewer"],
		memberIds: ["pi-main", "worker-1"],
		messageCount: 2,
		unread: 0,
		...overrides,
	};
}

function makeMessage(overrides: Partial<ChannelMessage> = {}): ChannelMessage {
	return {
		seq: 1,
		channelId: "ch-1",
		from: "pi-main",
		fromHandle: "pi-main",
		body: "Can you inspect session.ts?",
		timestampMs: Date.UTC(2026, 0, 1, 14, 22, 3),
		...overrides,
	};
}

test("assignPeerColors gives current session accent and each other agent a distinct theme color", () => {
	const colors = assignPeerColors(
		"pi-main",
		["pi-main", "worker-1", "worker-2", "worker-3"],
		[makeMessage({ from: "worker-4", fromHandle: "tester" })],
	);
	assert.equal(colors.get("pi-main"), "accent");
	const peers = [colors.get("worker-1"), colors.get("worker-2"), colors.get("worker-3"), colors.get("worker-4")];
	assert.equal(new Set(peers).size, 4, "each peer in the room should receive a unique color");
	assert.ok(!peers.includes("accent"));
});

test("footer shows own open channels alongside jobs, ignores other sessions' rooms, and Down opens single channel", async () => {
	const down = "\x1b[B";
	let status: string | undefined;
	let panel: Component | undefined;
	let closePanel: (() => void) | undefined;
	let emit!: (ev: DaemonEvent) => void;
	const sentMessages: unknown[] = [];

	const ownRoom = makeChannel({ id: "ch-1", name: "review", messageCount: 3 });
	const otherRoom = makeChannel({
		id: "ch-2",
		name: "deploy",
		members: ["other-pi", "worker-9"],
		memberIds: ["other-pi", "worker-9"],
		messageCount: 5,
	});
	const runningJob: JobSummary = {
		sessionId: "pi-main",
		id: "ag-1",
		kind: "delegate",
		name: "reviewer",
		status: "running",
		summary: "",
		elapsedMs: 100,
	};

	const editor = {
		focused: true,
		getText: () => "",
		isShowingAutocomplete: () => false,
		handleInput: (_data: string) => {},
	};
	const theme = { fg: (_color: string, text: string) => text };
	const ctx = {
		mode: "tui",
		hasUI: true,
		ui: {
			theme,
			getEditorComponent: () => () => editor,
			setEditorComponent: (factory: (t: unknown) => unknown) => factory({ hasOverlay: () => false }),
			setStatus: (_key: string, value?: string) => {
				status = value;
			},
			custom: (factory: (tui: unknown, t: unknown, k: unknown, done: () => void) => Component) =>
				new Promise<void>((done) => {
					closePanel = done;
					panel = factory({ terminal: { rows: 18 }, requestRender() {} }, theme, {}, done);
				}),
		},
	} as unknown as ExtensionContext;

	const client = {
		listJobs: async () => [],
		listChannels: async () => [otherRoom],
		readChannel: async () => ({ channel: ownRoom, messages: [makeMessage()] }),
		subscribe: async (_sid: string, cb: typeof emit) => {
			emit = cb;
			return () => {};
		},
	};
	const pi = {
		registerCommand() {},
		sendMessage(msg: unknown) {
			sentMessages.push(msg);
		},
	} as unknown as ExtensionAPI;

	const ui = registerJobsUi(pi, client as unknown as CantClient, "pi-main");
	ui.bindContext(ctx);
	await ui.startSubscription(ctx);
	await flush();

	// Another session's room must NOT clutter this session's footer.
	assert.equal(status, undefined);

	// Own channel opens -> footer updates without triggering an LLM turn.
	emit({ event: "channel_updated", channel: ownRoom });
	assert.equal(status, "◈ #review (3) ↓");
	assert.equal(sentMessages.length, 0);

	// Active job joins -> footer combines both cleanly.
	emit({ event: "job_updated", job: runningJob });
	assert.equal(status, "▶ 1 job · ◈ #review (3) ↓");

	// Job finishes -> only channel remains; Down jumps straight into the single own channel when no other rooms are shown.
	emit({ event: "job_updated", job: { ...runningJob, status: "completed" } });
	assert.equal(status, "◈ #review (3) ↓");

	// Verify Down opens the Channels tab.
	editor.handleInput(down);
	assert.ok(panel, "Down should open the overlay when own channel is open");
	const rendered = panel!.render(88).join("\n");
	assert.match(rendered, /\[Channels \(2\)\]/);
	assert.match(rendered, /other local rooms/);
	closePanel?.();
	await flush();

	// Closing own channel clears the footer.
	emit({ event: "channel_updated", channel: { ...ownRoom, closed: true } });
	assert.equal(status, undefined);

	// Multi-channel formatting sanity check.
	assert.equal(
		formatFooterStatus(2, [ownRoom, makeChannel({ id: "ch-3", name: "ops" })]),
		"▶ 2 jobs · ◈ 2 channels ↓",
	);
	ui.dispose();
});

test("chatroom appends live updates, freezes when paused, switches rooms, and sanitizes narrow output", async (t) => {
	t.mock.timers.enable({ apis: ["setTimeout"] });
	let emit!: (ev: DaemonEvent) => void;
	let panel!: Component;
	const commands = new Map<string, (args: string, ctx: ExtensionCommandContext) => Promise<void>>();

	const ch1 = makeChannel({ id: "ch-1", name: "review", messageCount: 2 });
	const ch2 = makeChannel({
		id: "ch-2",
		name: "deploy",
		members: ["other-pi", "worker-2"],
		memberIds: ["other-pi", "worker-2"],
		messageCount: 1,
	});
	const closedCh = makeChannel({ id: "ch-3", name: "archive", closed: true, messageCount: 1 });

	let readCalls = 0;
	const messagesByChannel = new Map<string, ChannelMessage[]>([
		[
			"ch-1",
			Array.from({ length: 12 }, (_, i) =>
				makeMessage({
					seq: i + 1,
					from: i % 2 === 0 ? "pi-main" : "worker-1",
					fromHandle: i % 2 === 0 ? "pi-main" : "reviewer",
					body: `msg-${i + 1}`,
				}),
			),
		],
		[
			"ch-2",
			[
				makeMessage({
					seq: 1,
					channelId: "ch-2",
					from: "other-pi",
					fromHandle: "other-pi",
					body: "\x1b[31mdeploying\r\nnow",
				}),
			],
		],
	]);

	const colorTags: Array<{ color: string; text: string }> = [];
	const theme = {
		fg(color: string, text: string) {
			colorTags.push({ color, text });
			return text;
		},
	};
	const client = {
		listJobs: async () => [],
		listChannels: async (_sid?: string, includeClosed = false) =>
			includeClosed ? [ch1, ch2, closedCh] : [ch1, ch2],
		readChannel: async (id: string) => {
			readCalls++;
			const channel = id === "ch-2" ? ch2 : ch1;
			return { channel, messages: messagesByChannel.get(id) ?? [] };
		},
		subscribe: async (_sid: string, cb: typeof emit) => {
			emit = cb;
			return () => {};
		},
	};
	const pi = {
		registerCommand: (name: string, cmd: Parameters<ExtensionAPI["registerCommand"]>[1]) => {
			commands.set(name, cmd.handler);
		},
	} as unknown as ExtensionAPI;
	const ctx = {
		hasUI: true,
		ui: {
			theme,
			setStatus() {},
			custom: (factory: (tui: unknown, t: unknown, k: unknown, done: () => void) => Component) =>
				new Promise<void>((done) => {
					panel = factory({ terminal: { rows: 14 }, requestRender() {} }, theme, {}, done);
				}),
		},
	} as unknown as ExtensionCommandContext;

	const ui = registerJobsUi(pi, client as unknown as CantClient, "pi-main");
	t.after(() => ui.dispose());
	await ui.startSubscription(ctx);
	await flush();

	const closed = commands.get("channels")!("", ctx);
	await flush();

	// List shows own + other rooms, closed hidden until 'a' pressed.
	assert.doesNotMatch(panel.render(88).join("\n"), /#archive/);
	panel.handleInput!("a");
	await flush();
	assert.match(panel.render(88).join("\n"), /#archive/);
	panel.handleInput!("a");
	await flush();

	// Enter opens ch-1 chatroom.
	panel.handleInput!("\r");
	await flush();
	assert.equal(readCalls, 1);
	let rendered = panel.render(88).join("\n");
	assert.match(rendered, /#review \(ch-1\)/);
	assert.match(rendered, /msg-12/);
	assert.match(rendered, /Following/);

	// Verify distinct theme colors were used for pi-main vs reviewer.
	const piColor = colorTags.find((e) => e.text === "pi-main")?.color;
	const reviewerColor = colorTags.find((e) => e.text === "reviewer")?.color;
	assert.equal(piColor, "accent");
	assert.ok(reviewerColor && reviewerColor !== "accent");

	// Scroll up -> pauses viewport; live pushed message appends without an extra RPC read and flags New messages.
	panel.handleInput!("\x1b[A");
	const pausedView = panel.render(88);
	assert.match(pausedView.join("\n"), /Paused/);
	const liveMsg = makeMessage({ seq: 13, from: "worker-1", fromHandle: "reviewer", body: "live-msg-13" });
	emit({ event: "channel_updated", channel: { ...ch1, messageCount: 13 }, last_message: liveMsg });
	assert.equal(readCalls, 1, "sequential last_message should append in memory without re-fetching");
	const afterPushWhilePaused = panel.render(88).join("\n");
	assert.match(afterPushWhilePaused, /New messages/);
	assert.doesNotMatch(afterPushWhilePaused, /live-msg-13/);

	// End snaps back to live and reveals the new message.
	panel.handleInput!("\x1b[F");
	rendered = panel.render(88).join("\n");
	assert.match(rendered, /Following/);
	assert.match(rendered, /live-msg-13/);

	// Room navigation also works when the terminal reports punctuation as encoded keys.
	panel.handleInput!("\x1b[93u"); // Kitty CSI-u: ]
	await flush();
	assert.match(panel.render(88).join("\n"), /#deploy \(ch-2\)/);
	panel.handleInput!("\x1b[27;1;91~"); // xterm modifyOtherKeys: [
	await flush();
	assert.match(panel.render(88).join("\n"), /#review \(ch-1\)/);

	// ']' switches directly to ch-2; narrow render escapes control sequences cleanly.
	panel.handleInput!("]");
	await flush();
	const narrow = panel.render(24);
	assert.ok(narrow.every((line) => visibleWidth(line) === 24));
	assert.match(narrow.join("\n"), /\\u\{1b\}\[31mdeploying/);

	// Tab from list switches back to Jobs.
	panel.handleInput!("\x1b"); // leave room
	panel.handleInput!("\t"); // switch to Jobs tab
	assert.match(panel.render(88).join("\n"), /\[Jobs \(0\)\]/);

	panel.handleInput!("q");
	await closed;
});
