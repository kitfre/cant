import type { Theme, ThemeColor } from "@earendil-works/pi-coding-agent";
import { Text, truncateToWidth, visibleWidth } from "@earendil-works/pi-tui";
import type { CantClient, ChannelMessage, ChannelSummary } from "./client.ts";
import { terminalText } from "./rendering.ts";

const REFRESH_MS = 1_500;
const MESSAGE_LIMIT = 200;
const MAX_RETAINED_MESSAGES = 500;

const PEER_COLORS: readonly ThemeColor[] = [
	"success",
	"warning",
	"syntaxKeyword",
	"syntaxFunction",
	"syntaxType",
	"syntaxNumber",
	"customMessageLabel",
];

export function isOwnChannel(channel: Pick<ChannelSummary, "memberIds">, sessionId: string): boolean {
	return channel.memberIds.includes(sessionId);
}

export function channelLabel(channel: Pick<ChannelSummary, "id" | "name">): string {
	return channel.name ? `#${channel.name}` : channel.id;
}

export function sortChannelsForSession(
	channels: Iterable<ChannelSummary>,
	sessionId: string,
	includeClosed: boolean,
): { own: ChannelSummary[]; other: ChannelSummary[] } {
	const visible = [...channels].filter((ch) => includeClosed || !ch.closed);
	const cmp = (a: ChannelSummary, b: ChannelSummary) => {
		if (a.closed !== b.closed) return a.closed ? 1 : -1;
		return a.id.localeCompare(b.id);
	};
	const own: ChannelSummary[] = [];
	const other: ChannelSummary[] = [];
	for (const ch of visible) {
		if (isOwnChannel(ch, sessionId)) own.push(ch);
		else other.push(ch);
	}
	own.sort(cmp);
	other.sort(cmp);
	return { own, other };
}

export function formatFooterStatus(runningJobs: number, ownOpenChannels: readonly ChannelSummary[]): string | undefined {
	const parts: string[] = [];
	if (runningJobs > 0) {
		parts.push(`▶ ${runningJobs} job${runningJobs === 1 ? "" : "s"}`);
	}
	if (ownOpenChannels.length === 1) {
		const ch = ownOpenChannels[0]!;
		const label = ch.name ? `#${ch.name.slice(0, 20)}` : "1 channel";
		parts.push(ch.messageCount > 0 ? `◈ ${label} (${ch.messageCount})` : `◈ ${label}`);
	} else if (ownOpenChannels.length > 1) {
		parts.push(`◈ ${ownOpenChannels.length} channels`);
	}
	if (parts.length === 0) return undefined;
	return `${parts.join(" · ")} ↓`;
}

export function formatChannelListText(channels: readonly ChannelSummary[]): string {
	if (channels.length === 0) return "No channels.";
	return channels
		.map((ch) => {
			const status = ch.closed ? "closed" : "open";
			const topic = ch.topic ? ` — ${ch.topic}` : "";
			return `${ch.id}  ${channelLabel(ch)}  [${ch.kind}/${status}]  (${ch.members.join(", ")})  ${ch.messageCount} msgs${topic}`;
		})
		.join("\n");
}

export function assignPeerColors(
	sessionId: string,
	memberIds: readonly string[],
	messages: readonly ChannelMessage[] = [],
): Map<string, ThemeColor> {
	const colors = new Map<string, ThemeColor>();
	colors.set(sessionId, "accent");
	let next = 0;
	const register = (id: string) => {
		if (colors.has(id)) return;
		colors.set(id, PEER_COLORS[next % PEER_COLORS.length]!);
		next++;
	};
	for (const id of memberIds) register(id);
	for (const msg of messages) register(msg.from);
	return colors;
}

function formatClock(timestampMs: number): string {
	const d = new Date(timestampMs);
	if (Number.isNaN(d.getTime())) return "--:--:--";
	const pad = (n: number) => String(n).padStart(2, "0");
	return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function inlineText(text: string): string {
	return terminalText(text).replace(/[\n\t]/g, " ");
}

function boldIfAvailable(theme: Theme, text: string): string {
	return typeof theme.bold === "function" ? theme.bold(text) : text;
}

function renderMessagesToLines(
	messages: readonly ChannelMessage[],
	colors: Map<string, ThemeColor>,
	width: number,
	theme: Theme,
): string[] {
	if (messages.length === 0) {
		return [truncateToWidth(theme.fg("muted", "No messages yet."), width, "…")];
	}
	const bodyWidth = Math.max(1, width - 2);
	const lines: string[] = [];
	const text = new Text("", 0, 0);

	for (let i = 0; i < messages.length; i++) {
		const msg = messages[i]!;
		if (i > 0) lines.push("");
		const color = colors.get(msg.from) ?? "muted";
		const handle = inlineText(msg.fromHandle || msg.from);
		const header = `${theme.fg("dim", formatClock(msg.timestampMs))}  ${theme.fg(color, boldIfAvailable(theme, handle))}`;
		lines.push(truncateToWidth(header, width, "…"));

		text.setText(terminalText(msg.body));
		for (const bodyLine of text.render(bodyWidth)) {
			lines.push(truncateToWidth(`  ${bodyLine}`, width, ""));
		}
	}
	return lines;
}

export class ChannelRoom {
	channel: ChannelSummary;
	private messages?: ChannelMessage[];
	private error?: string;
	private version = 0;
	private paused?: { version: number; messages: ChannelMessage[]; offset: number };
	private rendered?: { version: number; messages: ChannelMessage[]; maxOffset: number };
	private timer?: ReturnType<typeof setTimeout>;
	private refreshing = false;
	private refreshQueued = false;
	private disposed = false;

	private readonly client: Pick<CantClient, "readChannel">;
	private readonly sessionId: string;
	private readonly requestRender: () => void;

	constructor(
		channel: ChannelSummary,
		client: Pick<CantClient, "readChannel">,
		sessionId: string,
		requestRender: () => void,
	) {
		this.channel = channel;
		this.client = client;
		this.sessionId = sessionId;
		this.requestRender = requestRender;
		void this.refresh();
	}

	onChannelUpdated(summary: ChannelSummary, lastMessage?: ChannelMessage): void {
		if (this.disposed || summary.id !== this.channel.id) return;
		this.channel = summary;
		if (lastMessage && lastMessage.channelId === this.channel.id && this.messages !== undefined) {
			const tail = this.messages[this.messages.length - 1];
			if (tail && lastMessage.seq <= tail.seq) {
				if (this.channel.closed) clearTimeout(this.timer);
				this.requestRender();
				return;
			}
			if (!tail || lastMessage.seq === tail.seq + 1) {
				this.messages = [...this.messages, lastMessage].slice(-MAX_RETAINED_MESSAGES);
				this.version++;
				if (this.channel.closed) clearTimeout(this.timer);
				this.requestRender();
				return;
			}
			// Sequence gap — re-fetch full window.
			void this.refresh();
			return;
		}
		if (this.channel.closed) clearTimeout(this.timer);
		if (this.messages === undefined || summary.messageCount > this.messages.length) {
			void this.refresh();
		} else {
			this.requestRender();
		}
	}

	private async refresh(): Promise<void> {
		if (this.disposed) return;
		clearTimeout(this.timer);
		if (this.refreshing) {
			this.refreshQueued = true;
			return;
		}
		if (typeof this.client.readChannel !== "function") return;
		this.refreshing = true;
		let changed = false;
		try {
			const res = await this.client.readChannel(this.channel.id, this.sessionId, MESSAGE_LIMIT);
			if (!this.disposed && !this.refreshQueued) {
				const prevLast = this.messages?.[this.messages.length - 1]?.seq;
				const nextLast = res.messages[res.messages.length - 1]?.seq;
				const messagesChanged =
					this.messages === undefined ||
					this.messages.length !== res.messages.length ||
					prevLast !== nextLast;
				const summaryChanged =
					this.channel.closed !== res.channel.closed ||
					this.channel.messageCount !== res.channel.messageCount ||
					this.channel.members.length !== res.channel.members.length ||
					this.channel.topic !== res.channel.topic;
				changed = messagesChanged || summaryChanged || this.error !== undefined;
				this.channel = res.channel;
				if (messagesChanged) {
					this.messages = res.messages;
					this.version++;
				}
				this.error = undefined;
			}
		} catch (err) {
			if (!this.disposed && !this.refreshQueued) {
				const error = terminalText(err instanceof Error ? err.message : String(err));
				changed = this.error !== error;
				this.error = error;
			}
		} finally {
			this.refreshing = false;
			if (!this.disposed) {
				if (this.refreshQueued) {
					this.refreshQueued = false;
					void this.refresh();
				} else {
					if (!this.channel.closed || this.error !== undefined) {
						this.timer = setTimeout(() => void this.refresh(), REFRESH_MS);
						this.timer.unref?.();
					}
					if (changed) this.requestRender();
				}
			}
		}
	}

	scrollBy(delta: number): void {
		const rendered = this.rendered;
		if (!rendered) return;
		if (!this.paused && delta > 0 && rendered.maxOffset > 0) {
			this.paused = { version: rendered.version, messages: rendered.messages, offset: 0 };
		}
		if (this.paused) {
			this.paused.offset = Math.max(0, Math.min(rendered.maxOffset, this.paused.offset + delta));
		}
	}

	follow(): void {
		this.paused = undefined;
	}

	renderHeader(width: number, theme: Theme): string {
		const status = this.channel.closed ? "closed" : "open";
		const statusColor: ThemeColor = this.channel.closed ? "muted" : "success";
		const colors = assignPeerColors(this.sessionId, this.channel.memberIds, this.messages);
		const memberList = this.channel.members
			.map((handle, idx) => {
				const id = this.channel.memberIds[idx] ?? handle;
				return theme.fg(colors.get(id) ?? "muted", inlineText(handle));
			})
			.join(theme.fg("dim", ", "));
		const topic = this.channel.topic ? ` · ${theme.fg("muted", inlineText(this.channel.topic))}` : "";
		const line = `${theme.fg(statusColor, status)} · ${memberList || theme.fg("muted", "no members")}${topic}`;
		return truncateToWidth(line, width, "…");
	}

	renderTitle(innerWidth: number): string {
		const label = inlineText(channelLabel(this.channel));
		const idSuffix = this.channel.name ? ` (${inlineText(this.channel.id)})` : "";
		const status = this.channel.closed ? "closed" : "open";
		const suffix = ` · ${status} `;
		const maxLabel = innerWidth - visibleWidth(suffix) - 1;
		if (maxLabel <= 0) return ` ${status} `;
		return ` ${truncateToWidth(`${label}${idSuffix}`, maxLabel, "…")}${suffix}`;
	}

	render(width: number, height: number, theme: Theme): string[] {
		const activeMessages = this.paused?.messages ?? this.messages;
		const activeVersion = this.paused?.version ?? this.version;
		if (activeMessages === undefined) {
			this.rendered = undefined;
			const placeholder = this.error === undefined ? "Loading messages…" : `Error: ${this.error}`;
			return [truncateToWidth(theme.fg(this.error ? "error" : "muted", placeholder), width, "…")];
		}

		const colors = assignPeerColors(this.sessionId, this.channel.memberIds, activeMessages);
		const lines = renderMessagesToLines(activeMessages, colors, width, theme);
		const maxOffset = Math.max(0, lines.length - height);
		this.rendered = { version: activeVersion, messages: activeMessages, maxOffset };
		if (this.paused) {
			this.paused.offset = Math.min(this.paused.offset, maxOffset);
		}
		const end = lines.length - (this.paused?.offset ?? 0);
		return lines.slice(Math.max(0, end - height), end);
	}

	footer(hasSiblings: boolean): string {
		const hasNew = this.paused !== undefined && this.paused.version !== this.version;
		const mode = this.paused
			? `Paused · End to follow${hasNew ? " · New messages" : ""}`
			: "Following · ↑/PgUp pause";
		const error = this.error === undefined ? "" : " · Refresh failed · retrying";
		const nav = hasSiblings ? " · [ ] switch room" : "";
		return `${mode}${error}${nav} · Esc back`;
	}

	dispose(): void {
		this.disposed = true;
		clearTimeout(this.timer);
	}
}
