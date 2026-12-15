import { CustomEditor, type ExtensionAPI, type ExtensionContext, type Theme } from "@earendil-works/pi-coding-agent";
import { isFocusable, matchesKey, truncateToWidth, visibleWidth, type Component, type TUI } from "@earendil-works/pi-tui";
import {
	ChannelRoom,
	channelLabel,
	formatChannelListText,
	formatFooterStatus,
	isOwnChannel,
	sortChannelsForSession,
} from "./channels-view.ts";
import type {
	CantClient,
	ChannelMessage,
	ChannelNotice,
	ChannelSummary,
	CompletionNotice,
	DaemonEvent,
	JobSummary,
} from "./client.ts";
import {
	collectExternalJobs,
	formatElapsed,
	formatJobBadge,
	formatJobListText,
	isActiveJob,
	JOBS_CHANGED_EVENT,
	JOBS_COLLECT_EVENT,
	mergeDisplayJobs,
	type CollectedExternalJob,
	type DisplayJob,
	type EventBusLike,
	type ExternalJobEntry,
	type ExternalJobProvider,
} from "./jobs-providers.ts";
import { JobTail } from "./jobs-tail.ts";
import { terminalText } from "./rendering.ts";

export {
	collectExternalJobs,
	JOBS_CHANGED_EVENT,
	JOBS_COLLECT_EVENT,
	type CollectedExternalJob,
	type ExternalJobEntry,
	type ExternalJobProvider,
};

const RECONNECT_INITIAL_MS = 250;
const RECONNECT_MAX_MS = 5_000;

type ActivityTab = "jobs" | "channels";

interface PanelOptions {
	initialTab: ActivityTab;
	initialChannelId?: string;
	autoEnterSingleChannel?: boolean;
	sessionId: string;
	client: Pick<CantClient, "readChannel">;
	getJobs: () => DisplayJob[];
	getChannels: (includeClosed: boolean) => { own: ChannelSummary[]; other: ChannelSummary[] };
	onRequestChannels: (includeClosed: boolean) => void;
	isRefreshing: () => boolean;
	done: () => void;
}

class JobsPanelComponent implements Component {
	private activeTab: ActivityTab;
	private selectedJob?: Pick<DisplayJob, "source" | "id">;
	private selectedChannelId?: string;
	private pendingChannelId?: string;
	private showClosedChannels = false;
	private tail?: JobTail;
	private room?: ChannelRoom;
	private disposed = false;

	private readonly tui: TUI;
	private readonly theme: Theme;
	private readonly opts: PanelOptions;

	constructor(tui: TUI, theme: Theme, opts: PanelOptions) {
		this.tui = tui;
		this.theme = theme;
		this.opts = opts;
		this.activeTab = opts.initialTab;

		if (opts.initialTab === "channels") {
			const all = this.flatChannels();
			if (opts.initialChannelId) {
				const target = opts.initialChannelId.replace(/^#/, "");
				const found = all.find((ch) => ch.id === opts.initialChannelId || ch.name === target);
				if (found) this.openRoom(found);
				else this.pendingChannelId = opts.initialChannelId;
			} else if (opts.autoEnterSingleChannel && all.length === 1) {
				this.openRoom(all[0]!);
			}
		}
	}

	private flatChannels(): ChannelSummary[] {
		const { own, other } = this.opts.getChannels(this.showClosedChannels);
		return [...own, ...other];
	}

	private openRoom(channel: ChannelSummary): void {
		this.closeRoom();
		this.selectedChannelId = channel.id;
		this.room = new ChannelRoom(channel, this.opts.client, this.opts.sessionId, () => {
			if (!this.disposed) this.tui.requestRender();
		});
	}

	private closeRoom(): void {
		this.room?.dispose();
		this.room = undefined;
	}

	private closeTail(): void {
		this.tail?.dispose();
		this.tail = undefined;
	}

	onJobUpdated(job: JobSummary): void {
		if (this.disposed) return;
		if (this.tail && this.tail.job.source === undefined && this.tail.job.id === job.id) {
			this.tail.updateStatus(job.status);
		} else if (!this.tail && !this.room) {
			this.tui.requestRender();
		}
	}

	onExternalJobsChanged(): void {
		if (this.disposed) return;
		const tail = this.tail;
		if (tail?.job.source !== undefined) {
			const job = this.opts.getJobs().find((j) => j.source === tail.job.source && j.id === tail.job.id);
			if (job) tail.updateExternalJob(job);
		}
		this.tui.requestRender();
	}

	onJobsRefreshed(): void {
		if (this.disposed) return;
		const tail = this.tail;
		if (tail) {
			const job = this.opts.getJobs().find((j) => j.source === tail.job.source && j.id === tail.job.id);
			if (job) {
				if (job.source !== undefined) tail.updateExternalJob(job);
				else if (job.status !== tail.status) tail.updateStatus(job.status);
			}
		}
		this.tui.requestRender();
	}

	onChannelUpdated(channel: ChannelSummary, lastMessage?: ChannelMessage): void {
		if (this.disposed) return;
		if (this.room && this.room.channel.id === channel.id) {
			this.room.onChannelUpdated(channel, lastMessage);
		} else if (!this.tail && !this.room) {
			this.tui.requestRender();
		}
	}

	onChannelsRefreshed(): void {
		if (this.disposed) return;
		if (this.room) {
			const updated = this.flatChannels().find((ch) => ch.id === this.room!.channel.id);
			if (updated) this.room.onChannelUpdated(updated);
		} else if (this.pendingChannelId && !this.tail && this.activeTab === "channels") {
			const raw = this.pendingChannelId;
			const target = raw.replace(/^#/, "");
			const found = this.flatChannels().find((ch) => ch.id === raw || ch.name === target);
			if (found) {
				this.pendingChannelId = undefined;
				this.openRoom(found);
			}
		}
		this.tui.requestRender();
	}

	dispose(): void {
		this.disposed = true;
		this.closeTail();
		this.closeRoom();
	}

	private get tailHeight(): number {
		return Math.max(1, Math.floor(this.tui.terminal.rows * 0.8) - 3);
	}

	private get roomBodyHeight(): number {
		return Math.max(1, Math.floor(this.tui.terminal.rows * 0.8) - 5);
	}

	private selectedJobIndex(jobs: DisplayJob[]): number {
		return jobs.findIndex((job) => job.id === this.selectedJob?.id && job.source === this.selectedJob?.source);
	}

	private selectedChannelIndex(channels: ChannelSummary[]): number {
		return channels.findIndex((ch) => ch.id === this.selectedChannelId);
	}

	private switchRoomBy(delta: number): void {
		if (!this.room) return;
		const channels = this.flatChannels();
		if (channels.length <= 1) return;
		const idx = channels.findIndex((ch) => ch.id === this.room!.channel.id);
		const nextIdx = idx < 0 ? 0 : (idx + delta + channels.length) % channels.length;
		this.openRoom(channels[nextIdx]!);
	}

	handleInput(data: string): void {
		if (this.disposed) return;

		const tail = this.tail;
		if (tail) {
			const page = Math.max(1, this.tailHeight - 1);
			if (matchesKey(data, "escape") || matchesKey(data, "q")) this.closeTail();
			else if (matchesKey(data, "up")) tail.scrollBy(1);
			else if (matchesKey(data, "down")) tail.scrollBy(-1);
			else if (matchesKey(data, "pageUp")) tail.scrollBy(page);
			else if (matchesKey(data, "pageDown")) tail.scrollBy(-page);
			else if (matchesKey(data, "end")) tail.follow();
			else if (matchesKey(data, "k") && isActiveJob(tail.status) && tail.job.cancel) {
				void tail.job.cancel().catch(() => undefined);
				return;
			} else return;
			this.tui.requestRender();
			return;
		}

		const room = this.room;
		if (room) {
			const page = Math.max(1, this.roomBodyHeight - 1);
			if (matchesKey(data, "escape") || matchesKey(data, "q")) this.closeRoom();
			else if (matchesKey(data, "up")) room.scrollBy(1);
			else if (matchesKey(data, "down")) room.scrollBy(-1);
			else if (matchesKey(data, "pageUp")) room.scrollBy(page);
			else if (matchesKey(data, "pageDown")) room.scrollBy(-page);
			else if (matchesKey(data, "end")) room.follow();
			else if (matchesKey(data, "[")) this.switchRoomBy(-1);
			else if (matchesKey(data, "]")) this.switchRoomBy(1);
			else return;
			this.tui.requestRender();
			return;
		}

		if (matchesKey(data, "escape") || matchesKey(data, "q")) {
			this.opts.done();
			return;
		}
		this.pendingChannelId = undefined;
		if (matchesKey(data, "tab")) {
			this.activeTab = this.activeTab === "jobs" ? "channels" : "jobs";
			if (this.activeTab === "channels") {
				this.opts.onRequestChannels(this.showClosedChannels);
			}
			this.tui.requestRender();
			return;
		}

		if (this.activeTab === "channels") {
			const channels = this.flatChannels();
			const index = this.selectedChannelIndex(channels);
			const selected = channels[index];
			if (matchesKey(data, "up") && channels.length > 0) {
				this.selectedChannelId = channels[(Math.max(0, index) - 1 + channels.length) % channels.length]!.id;
			} else if (matchesKey(data, "down") && channels.length > 0) {
				this.selectedChannelId = channels[(index + 1) % channels.length]!.id;
			} else if (matchesKey(data, "enter") && selected) {
				this.openRoom(selected);
			} else if (matchesKey(data, "a")) {
				this.showClosedChannels = !this.showClosedChannels;
				this.opts.onRequestChannels(this.showClosedChannels);
			}
			this.tui.requestRender();
			return;
		}

		const jobs = this.opts.getJobs();
		const index = this.selectedJobIndex(jobs);
		const job = jobs[index];
		if (matchesKey(data, "up") && jobs.length > 0) {
			this.selectedJob = jobs[(Math.max(0, index) - 1 + jobs.length) % jobs.length];
		} else if (matchesKey(data, "down") && jobs.length > 0) {
			this.selectedJob = jobs[(index + 1) % jobs.length];
		} else if (matchesKey(data, "enter") && job) {
			this.tail = new JobTail(job, () => this.tui.requestRender());
		} else if (matchesKey(data, "k") && job?.cancel) {
			void job.cancel().catch(() => undefined);
		}
		this.tui.requestRender();
	}

	invalidate(): void {
		// Re-rendered dynamically from live daemon state
	}

	render(width: number): string[] {
		const inner = Math.max(1, width - 2);
		const height = Math.max(8, Math.floor(this.tui.terminal.rows * 0.8));
		const frame = (text: string) => {
			const clipped = truncateToWidth(text, inner, "");
			return truncateToWidth(
				`${this.theme.fg("border", "│")}${clipped}${" ".repeat(Math.max(0, inner - visibleWidth(clipped)))}${this.theme.fg("border", "│")}`,
				width,
				"",
			);
		};
		const border = (text: string) => truncateToWidth(this.theme.fg("border", text), width, "");

		const top = (title: string) => {
			const clipped = truncateToWidth(title, inner, "…");
			const fill = "─".repeat(Math.max(0, inner - visibleWidth(clipped)));
			return truncateToWidth(
				`${this.theme.fg("border", "╭")}${clipped}${this.theme.fg("border", `${fill}╮`)}`,
				width,
				"",
			);
		};
		const bottom = border(`╰${"─".repeat(inner)}╯`);

		if (this.tail) {
			const { job, status } = this.tail;
			const inline = (text: string) => terminalText(text).replace(/[\n\t]/g, " ");
			const suffix = ` · ${inline(status)} `;
			const nameWidth = inner - visibleWidth(suffix) - 1;
			const title = nameWidth > 0
				? ` ${truncateToWidth(inline(job.name || job.id), nameWidth, "…")}${suffix}`
				: ` ${inline(status)} `;
			const tailHeight = this.tailHeight;
			const body = this.tail.render(inner, tailHeight);
			return [
				top(title),
				...body.map(frame),
				...Array<string>(tailHeight - body.length).fill(frame("")),
				frame(this.theme.fg("dim", this.tail.footer())),
				bottom,
			];
		}

		if (this.room) {
			const roomBodyHeight = this.roomBodyHeight;
			const body = this.room.render(inner, roomBodyHeight, this.theme);
			const siblings = this.flatChannels().length > 1;
			return [
				top(this.room.renderTitle(inner)),
				frame(this.room.renderHeader(inner, this.theme)),
				border(`├${"─".repeat(inner)}┤`),
				...body.map(frame),
				...Array<string>(Math.max(0, roomBodyHeight - body.length)).fill(frame("")),
				frame(this.theme.fg("dim", this.room.footer(siblings))),
				bottom,
			];
		}

		const jobs = this.opts.getJobs();
		const { own, other } = this.opts.getChannels(this.showClosedChannels);
		const channelTotal = own.length + other.length;
		const jobsLabel = `Jobs (${jobs.length})`;
		const channelsLabel = `Channels (${channelTotal})`;
		const headerTitle =
			this.activeTab === "jobs"
				? ` ${this.theme.fg("accent", `[${jobsLabel}]`)} · ${this.theme.fg("dim", channelsLabel)} `
				: ` ${this.theme.fg("dim", jobsLabel)} · ${this.theme.fg("accent", `[${channelsLabel}]`)} `;

		const bodyHeight = Math.max(1, height - 4);

		if (this.activeTab === "channels") {
			const all = [...own, ...other];
			const selectedIndex = Math.max(0, this.selectedChannelIndex(all));
			this.selectedChannelId = all[selectedIndex]?.id;

			let bodyLines: string[];
			if (all.length === 0) {
				bodyLines = [
					this.theme.fg(
						"muted",
						this.opts.isRefreshing()
							? "Loading channels…"
							: this.showClosedChannels
								? "No channels on this daemon yet."
								: "No open channels. Press 'a' to include closed channels.",
					),
				];
			} else {
				type Row = { kind: "divider"; text: string } | { kind: "channel"; channel: ChannelSummary; idx: number };
				const rows: Row[] = [];
				let idx = 0;
				for (const ch of own) rows.push({ kind: "channel", channel: ch, idx: idx++ });
				if (other.length > 0) {
					const label = own.length > 0 ? "── other local rooms " : "── local rooms (other sessions) ";
					rows.push({ kind: "divider", text: `${label}${"─".repeat(Math.max(0, inner - visibleWidth(label)))}` });
					for (const ch of other) rows.push({ kind: "channel", channel: ch, idx: idx++ });
				}

				const selectedRow = Math.max(0, rows.findIndex((r) => r.kind === "channel" && r.idx === selectedIndex));
				const firstVisible = Math.max(0, selectedRow - bodyHeight + 1);
				bodyLines = rows.slice(firstVisible, firstVisible + bodyHeight).map((row) => {
					if (row.kind === "divider") return truncateToWidth(this.theme.fg("dim", row.text), inner, "");
					const ch = row.channel;
					const marker = row.idx === selectedIndex ? this.theme.fg("accent", "▸ ") : "  ";
					const statusColor = ch.closed ? "muted" : "success";
					const statusText = (ch.closed ? "closed" : "open").padEnd(6);
					const label = terminalText(channelLabel(ch)).replace(/[\n\t]/g, " ");
					const kindTag = ch.kind === "direct" ? "dm  " : "room";
					const members = terminalText(ch.members.join(", ")).replace(/[\n\t]/g, " ");
					const msgs = `${ch.messageCount} msg${ch.messageCount === 1 ? "" : "s"}`.padStart(8);
					const topic = ch.topic ? `  ${this.theme.fg("dim", terminalText(ch.topic).replace(/[\n\t]/g, " "))}` : "";
					const line = `${marker}${label}  ${this.theme.fg(statusColor, statusText)}  ${this.theme.fg("dim", kindTag)}  ${msgs}  ${this.theme.fg("muted", `(${members})`)}${topic}`;
					return truncateToWidth(line, inner, "…");
				});
			}

			const closedHint = this.showClosedChannels ? "a hide closed" : "a show closed";
			return [
				top(headerTitle),
				...bodyLines.map(frame),
				frame(this.theme.fg("dim", `Tab jobs · ↑↓ navigate · Enter open chat · ${closedHint} · Esc/q close`)),
				bottom,
			];
		}

		const selectedIndex = Math.max(0, this.selectedJobIndex(jobs));
		this.selectedJob = jobs[selectedIndex];

		let bodyLines: string[];
		if (jobs.length === 0) {
			bodyLines = [
				this.theme.fg(
					"muted",
					this.opts.isRefreshing()
						? "Loading jobs…"
						: "No background scripts, delegates, agent flows, or automation runs yet.",
				),
			];
		} else {
			const firstVisible = Math.max(0, selectedIndex - bodyHeight + 1);
			bodyLines = jobs.slice(firstVisible, firstVisible + bodyHeight).map((job, idx) => {
				const marker = firstVisible + idx === selectedIndex ? this.theme.fg("accent", "▸ ") : "  ";
				const statusColor =
					isActiveJob(job.status)
						? "warning"
						: job.status === "succeeded" || job.status === "completed"
							? "success"
							: "error";
				const badge = formatJobBadge(job).padEnd(11);
				const line = `${marker}${job.id}  ${this.theme.fg(statusColor, job.status.padEnd(9))}  ${badge}  ${formatElapsed(job.elapsedMs).padStart(6)}  ${job.name}`;
				return truncateToWidth(line, inner, "…");
			});
		}

		return [
			top(headerTitle),
			...bodyLines.map(frame),
			frame(this.theme.fg("dim", "Tab channels · ↑↓ navigate · Enter tail output · k cancel · Esc/q close")),
			bottom,
		];
	}
}

export interface JobsUiOptions {
	/** Headless workers skip polling and receive channel messages through cantd. In managed mode it also schedules job turns. */
	workerMode?: boolean | "managed";
}

export function registerJobsUi(pi: ExtensionAPI, client: CantClient, sessionId: string, options: JobsUiOptions = {}) {
	const workerMode = options.workerMode ?? false;
	const jobsById = new Map<string, JobSummary>();
	const channelsById = new Map<string, ChannelSummary>();
	const activeRefreshTouched = new Set<Set<string>>();
	const activeChannelRefreshTouched = new Set<Set<string>>();
	let externalJobs: CollectedExternalJob[] = [];
	let uiCtx: ExtensionContext | undefined;
	let activePanel: JobsPanelComponent | undefined;
	let panelPending = false;
	let inFlightRefreshes = 0;
	let footerVisible = false;
	let installedEditorFactory: ReturnType<ExtensionContext["ui"]["getEditorComponent"]>;
	let unsubscribe: (() => void) | undefined;
	let subscriptionStarted = false;
	let subscribed = false;
	let subscribing = false;
	let reconnectDelayMs = RECONNECT_INITIAL_MS;
	let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
	let disposed = false;
	const events = (pi as unknown as { events?: EventBusLike }).events;

	const currentJobs = (): DisplayJob[] => mergeDisplayJobs(jobsById.values(), externalJobs, client);
	const currentChannels = (includeClosed: boolean) =>
		sortChannelsForSession(channelsById.values(), sessionId, includeClosed);
	const ownOpenChannels = (): ChannelSummary[] =>
		[...channelsById.values()]
			.filter((ch) => !ch.closed && isOwnChannel(ch, sessionId))
			.sort((a, b) => a.id.localeCompare(b.id));

	const runningJobCount = (): number =>
		[...jobsById.values()].filter((j) => isActiveJob(j.status)).length +
		externalJobs.filter((j) => isActiveJob(j.entry.status)).length;

	const updateFooter = () => {
		if (disposed || !uiCtx?.hasUI) return;
		const statusText = formatFooterStatus(runningJobCount(), ownOpenChannels());
		footerVisible = statusText !== undefined;
		uiCtx.ui.setStatus(
			"cant-jobs",
			statusText ? uiCtx.ui.theme.fg("accent", statusText) : undefined,
		);
	};

	const refreshCant = async () => {
		const touched = new Set<string>();
		activeRefreshTouched.add(touched);
		try {
			const list = await client.listJobs(sessionId);
			if (disposed) return;
			const liveOverrides = new Map<string, JobSummary>();
			for (const id of touched) {
				const live = jobsById.get(id);
				if (live) liveOverrides.set(id, live);
			}
			jobsById.clear();
			for (const j of list) {
				jobsById.set(j.id, liveOverrides.get(j.id) ?? j);
			}
			for (const [id, live] of liveOverrides) {
				if (!jobsById.has(id)) jobsById.set(id, live);
			}
			updateFooter();
			activePanel?.onJobsRefreshed();
		} catch {
			// ignore if daemon unavailable
		} finally {
			activeRefreshTouched.delete(touched);
		}
	};

	const refreshChannels = async (includeClosed = false) => {
		if (typeof client.listChannels !== "function") return;
		const touched = new Set<string>();
		activeChannelRefreshTouched.add(touched);
		try {
			const list = await client.listChannels(sessionId, includeClosed);
			if (disposed) return;
			const liveOverrides = new Map<string, ChannelSummary>();
			for (const id of touched) {
				const live = channelsById.get(id);
				if (live) liveOverrides.set(id, live);
			}
			if (includeClosed) {
				channelsById.clear();
			} else {
				// Preserve closed entries only if already cached; replace open set cleanly.
				for (const [id, existing] of channelsById) {
					if (!existing.closed) channelsById.delete(id);
				}
			}
			for (const ch of list) {
				channelsById.set(ch.id, liveOverrides.get(ch.id) ?? ch);
			}
			for (const [id, live] of liveOverrides) {
				channelsById.set(id, live);
			}
			updateFooter();
			activePanel?.onChannelsRefreshed();
		} catch {
			// ignore if daemon unavailable
		} finally {
			activeChannelRefreshTouched.delete(touched);
		}
	};

	const refreshExternal = async () => {
		const collected = await collectExternalJobs(events);
		if (disposed) return;
		externalJobs = collected;
		updateFooter();
		activePanel?.onExternalJobsChanged();
	};

	const trackRefresh = async (fn: () => Promise<void>) => {
		inFlightRefreshes++;
		try {
			await fn();
		} finally {
			inFlightRefreshes--;
			activePanel?.onJobsRefreshed();
			activePanel?.onChannelsRefreshed();
		}
	};

	const refreshAll = (includeClosedChannels = false) => trackRefresh(async () => {
		await Promise.allSettled([refreshCant(), refreshExternal(), refreshChannels(includeClosedChannels)]);
	});

	const unsubscribeExternal = events?.on(JOBS_CHANGED_EVENT, () => {
		void refreshExternal();
	});

	const deliverCompletion = (notice: CompletionNotice) => {
		if (notice.notify === "off") return;
		const content = `Cant background job completed:\n- [${notice.kind} ${notice.jobId}] ${notice.summary}`;
		const active = notice.notify === "active";
		if (workerMode === "managed" && active) {
			// A Pi follow-up could settle as part of a public room reply. Let cantd own the turn instead.
			void client.request({ type: "session_prompt", session_id: sessionId, prompt: content }).catch((err) => {
				console.error(`[cant-pi] Failed to queue completion for ${notice.jobId}:`, err);
			});
			return;
		}
		pi.sendMessage(
			{ customType: "cant-job-completion", content, display: true },
			{ triggerTurn: active, deliverAs: workerMode === "managed" ? "nextTurn" : "followUp" },
		);
	};

	const deliverChannelMessage = (notice: ChannelNotice) => {
		const label = notice.channelName ? `#${notice.channelName}` : notice.channelId;
		const topic = notice.topic ? ` (${notice.topic})` : "";
		const trunc = notice.truncated ? " [truncated]" : "";
		const content = [
			`[cant channel ${label}${topic} from ${notice.fromHandle}@${notice.fromHarness}]${trunc}`,
			notice.body,
			`Reply with: (channels/send "${notice.channelId}" "...")`,
		].join("\n");
		pi.sendMessage(
			{
				customType: "cant-channel",
				content,
				display: true,
				details: notice,
			},
			{ triggerTurn: true, deliverAs: "followUp" },
		);
	};

	const handleEvent = (ev: DaemonEvent) => {
		if (disposed) return;
		if (ev.event === "job_updated") {
			for (const touched of activeRefreshTouched) touched.add(ev.job.id);
			jobsById.set(ev.job.id, ev.job);
			updateFooter();
			activePanel?.onJobUpdated(ev.job);
		} else if (ev.event === "job_completed") {
			deliverCompletion(ev.notice);
		} else if (ev.event === "channel_message") {
			if (workerMode) return;
			deliverChannelMessage(ev.notice);
			// Fallback sync if connected to an older daemon that doesn't emit channel_updated.
			const cached = channelsById.get(ev.notice.channelId);
			if (!cached || cached.messageCount < ev.notice.seq) {
				void refreshChannels(false);
			}
		} else if (ev.event === "channel_updated") {
			if (workerMode) return;
			for (const touched of activeChannelRefreshTouched) touched.add(ev.channel.id);
			channelsById.set(ev.channel.id, ev.channel);
			updateFooter();
			activePanel?.onChannelUpdated(ev.channel, ev.last_message);
		}
	};

	const scheduleReconnect = () => {
		if (disposed || !subscriptionStarted || subscribed || subscribing || reconnectTimer || !uiCtx) return;
		const delay = reconnectDelayMs;
		reconnectDelayMs = Math.min(reconnectDelayMs * 2, RECONNECT_MAX_MS);
		reconnectTimer = setTimeout(() => {
			reconnectTimer = undefined;
			if (!disposed && uiCtx) void connectSubscription(uiCtx);
		}, delay);
		reconnectTimer.unref?.();
	};

	const connectSubscription = async (ctx: ExtensionContext) => {
		if (disposed || subscribing) return;
		const initial = !subscriptionStarted;
		subscriptionStarted = true;
		uiCtx = ctx;
		if (reconnectTimer) {
			clearTimeout(reconnectTimer);
			reconnectTimer = undefined;
		}
		subscribing = true;
		unsubscribe?.();
		unsubscribe = undefined;
		subscribed = false;
		try {
			const unsub = await client.subscribe(sessionId, handleEvent, {
				includeChannelUpdates: !workerMode,
				onClose: () => {
					subscribed = false;
					unsubscribe = undefined;
					scheduleReconnect();
				},
			});
			if (disposed) {
				unsub();
				return;
			}
			unsubscribe = unsub;
			subscribed = true;
			reconnectDelayMs = RECONNECT_INITIAL_MS;
			if (!workerMode) {
				void refreshExternal();
				void refreshChannels(false);
				await refreshCant();
			}
		} catch (err) {
			// Report startup failure once; timer and panel retries stay silent.
			if (initial && !disposed) throw err;
		} finally {
			subscribing = false;
			scheduleReconnect();
		}
	};

	const openPanel = (
		ctx: ExtensionContext,
		options: { tab?: ActivityTab; channelId?: string; autoEnterSingleChannel?: boolean } = {},
	): Promise<void> => {
		if (panelPending) return Promise.resolve();
		uiCtx = ctx;
		panelPending = true;

		const tab: ActivityTab =
			options.tab ??
			(runningJobCount() === 0 && ownOpenChannels().length > 0 ? "channels" : "jobs");

		if (!ctx.hasUI) {
			return refreshAll(false)
				.then(() => {
					if (disposed) return;
					if (tab === "channels") {
						const { own, other } = currentChannels(false);
						ctx.ui.notify(formatChannelListText([...own, ...other]), "info");
					} else {
						ctx.ui.notify(formatJobListText(currentJobs()), "info");
					}
				})
				.finally(() => {
					panelPending = false;
				});
		}

		// Kick off background refresh (and immediate reconnect if disconnected) without delaying overlay mount.
		if (subscriptionStarted && !subscribed && !subscribing) {
			reconnectDelayMs = RECONNECT_INITIAL_MS;
			void trackRefresh(() => connectSubscription(ctx));
		} else {
			void refreshAll(false);
		}

		return ctx.ui
			.custom<void>(
				(tui, theme, _keys, done) => {
					const panel = new JobsPanelComponent(tui, theme, {
						initialTab: tab,
						initialChannelId: options.channelId,
						autoEnterSingleChannel: options.autoEnterSingleChannel,
						sessionId,
						client,
						getJobs: currentJobs,
						getChannels: currentChannels,
						onRequestChannels: (includeClosed) => {
							void trackRefresh(() => refreshChannels(includeClosed));
						},
						isRefreshing: () => inFlightRefreshes > 0,
						done,
					});
					activePanel = panel;
					return panel;
				},
				{ overlay: true, overlayOptions: { width: "90%", maxHeight: "85%", anchor: "center" } },
			)
			.finally(() => {
				activePanel?.dispose();
				activePanel = undefined;
				panelPending = false;
			});
	};

	const installEditorHook = (ctx: ExtensionContext) => {
		if (ctx.mode !== "tui") return;
		const previous = ctx.ui.getEditorComponent();
		if (installedEditorFactory && previous === installedEditorFactory) return;
		const wrapped: NonNullable<typeof installedEditorFactory> = (tui, theme, keys) => {
			const editor = previous?.(tui, theme, keys) ?? new CustomEditor(tui, theme, keys, { embedWorkingStatus: true });
			const handleInput = editor.handleInput.bind(editor);
			// Custom editors need not expose autocomplete state. Leave Down alone if we can't tell.
			const eligible = () => footerVisible && isFocusable(editor) && editor.focused && !tui.hasOverlay()
				&& editor.getText() === "" && "isShowingAutocomplete" in editor
				&& typeof editor.isShowingAutocomplete === "function" && editor.isShowingAutocomplete() === false;
			editor.handleInput = (data) => {
				if (!matchesKey(data, "down") || panelPending || !eligible()) return handleInput(data);
				const autoEnterSingleChannel = runningJobCount() === 0 && ownOpenChannels().length === 1;
				void openPanel(ctx, { autoEnterSingleChannel }).catch((err) => ctx.ui.notify(`Cannot open panel: ${err}`, "error"));
			};
			return editor;
		};
		installedEditorFactory = wrapped;
		ctx.ui.setEditorComponent(wrapped);
	};

	const jobsCommandHandler = async (args: string, ctx: ExtensionContext) => {
		uiCtx = ctx;
		const [action, id] = args.trim().split(/\s+/).filter(Boolean);
		if (action === "cancel" || action === "kill") {
			if (!id) {
				ctx.ui.notify(`Usage: /jobs ${action} <id>`, "warning");
				return;
			}
			try {
				await refreshExternal();
				const ext = externalJobs.find((j) => j.entry.id === id);
				if (ext?.provider.cancel) {
					await ext.provider.cancel(id);
				} else {
					await client.cancelJob(id);
				}
				ctx.ui.notify(`Cancelled job ${id}.`, "info");
			} catch (err) {
				ctx.ui.notify(err instanceof Error ? err.message : String(err), "error");
			}
			return;
		}
		if (action === "tail" || action === "output" || action === "result") {
			if (!id) {
				ctx.ui.notify(`Usage: /jobs ${action} <id>`, "warning");
				return;
			}
			try {
				await refreshExternal();
				const ext = externalJobs.find((j) => j.entry.id === id);
				if (ext) {
					const output = await ext.provider.tail(id);
					ctx.ui.notify(`${ext.entry.id} (${ext.entry.source}:${ext.entry.kind}, ${ext.entry.status}):\n${output}`, "info");
				} else {
					const res = await client.tailJob(id, 16_384);
					ctx.ui.notify(`${res.id} (${res.kind}, ${res.status}):\n${res.output}`, "info");
				}
			} catch (err) {
				ctx.ui.notify(err instanceof Error ? err.message : String(err), "error");
			}
			return;
		}
		await openPanel(ctx, { tab: "jobs" });
	};

	const channelsCommandHandler = async (args: string, ctx: ExtensionContext) => {
		uiCtx = ctx;
		const [target] = args.trim().split(/\s+/).filter(Boolean);
		await openPanel(ctx, {
			tab: "channels",
			channelId: target,
			autoEnterSingleChannel: !target,
		});
	};

	pi.registerCommand("jobs", {
		description: "Inspect and manage Cant background scripts, delegates, agent flows, and external job providers. Usage: /jobs [tail|cancel] [id]",
		handler: jobsCommandHandler,
	});
	pi.registerCommand("delegates", {
		description: "Alias for /jobs.",
		handler: jobsCommandHandler,
	});
	pi.registerCommand("channels", {
		description: "Open the Cant agent channels & chatroom view. Usage: /channels [id|#room]",
		handler: channelsCommandHandler,
	});
	pi.registerCommand("chat", {
		description: "Alias for /channels.",
		handler: channelsCommandHandler,
	});

	return {
		bindContext(ctx: ExtensionContext) {
			if (disposed) return;
			uiCtx = ctx;
			installEditorHook(ctx);
			updateFooter();
			void refreshExternal();
		},
		async startSubscription(ctx: ExtensionContext) {
			if (disposed) return;
			reconnectDelayMs = RECONNECT_INITIAL_MS;
			await connectSubscription(ctx);
		},
		dispose() {
			disposed = true;
			uiCtx = undefined;
			footerVisible = false;
			installedEditorFactory = undefined;
			subscribed = false;
			subscribing = false;
			if (reconnectTimer) {
				clearTimeout(reconnectTimer);
				reconnectTimer = undefined;
			}
			unsubscribe?.();
			unsubscribe = undefined;
			unsubscribeExternal?.();
			activePanel?.dispose();
			activePanel = undefined;
		},
	};
}
