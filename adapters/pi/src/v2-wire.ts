import { createHash, randomBytes } from "node:crypto";
import type { Socket } from "node:net";

const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const HEADER_DELIM = Buffer.from("\r\n\r\n");
export const DEFAULT_MAX_V2_BYTES = 16 * 1024 * 1024;

export function wsAcceptKey(key: string): string {
	return createHash("sha1").update(key + WS_GUID).digest("base64");
}

export function encodeHttpRpcRequest(body: Buffer, keepAlive: boolean): Buffer {
	const head = Buffer.from(
		`POST /v2/rpc HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\nConnection: ${keepAlive ? "keep-alive" : "close"}\r\n\r\n`,
		"utf8",
	);
	return Buffer.concat([head, body]);
}

export interface ParsedHttpResponse {
	status: number;
	body: Buffer;
}

/** Incremental fixed Content-Length HTTP/1.1 response parser. */
export class HttpResponseParser {
	private buf: Buffer<ArrayBufferLike> = Buffer.alloc(0);
	private readonly maxBytes: number;
	private readonly maxHeaderBytes: number;

	constructor(maxBytes = DEFAULT_MAX_V2_BYTES, maxHeaderBytes = 16 * 1024) {
		this.maxBytes = maxBytes;
		this.maxHeaderBytes = maxHeaderBytes;
	}

	get bufferedBytes(): number {
		return this.buf.length;
	}

	push(chunk: Buffer): ParsedHttpResponse[] {
		this.buf = this.buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buf, chunk]);
		const out: ParsedHttpResponse[] = [];
		for (;;) {
			const idx = this.buf.indexOf(HEADER_DELIM);
			if (idx < 0) {
				if (this.buf.length > this.maxHeaderBytes) {
					throw new Error("HTTP response headers exceed limit");
				}
				break;
			}
			if (idx > this.maxHeaderBytes) {
				throw new Error("HTTP response headers exceed limit");
			}
			const headerText = this.buf.subarray(0, idx).toString("latin1");
			const lines = headerText.split("\r\n");
			const statusLine = lines[0] ?? "";
			const match = /^HTTP\/1\.[01]\s+(\d{3})\b/.exec(statusLine);
			if (!match) {
				throw new Error(`Invalid HTTP status line: ${statusLine}`);
			}
			const status = Number(match[1]);
			let contentLength: number | undefined;
			for (let i = 1; i < lines.length; i++) {
				const colon = lines[i]!.indexOf(":");
				if (colon <= 0) continue;
				const name = lines[i]!.slice(0, colon).trim().toLowerCase();
				const value = lines[i]!.slice(colon + 1).trim();
				if (name === "transfer-encoding") {
					throw new Error("Chunked Transfer-Encoding is not supported in Cant Protocol v2");
				}
				if (name === "content-length") {
					if (!/^\d+$/.test(value)) throw new Error(`Invalid Content-Length: ${value}`);
					const parsed = Number(value);
					if (contentLength !== undefined && contentLength !== parsed) {
						throw new Error("Conflicting Content-Length headers");
					}
					contentLength = parsed;
				}
			}
			if (contentLength === undefined) {
				throw new Error("Missing Content-Length header in HTTP response");
			}
			if (contentLength > this.maxBytes) {
				throw new Error("HTTP response body exceeds limit");
			}
			const bodyStart = idx + 4;
			const frameEnd = bodyStart + contentLength;
			if (this.buf.length < frameEnd) break;
			const body = Buffer.from(this.buf.subarray(bodyStart, frameEnd));
			this.buf = Buffer.from(this.buf.subarray(frameEnd));
			out.push({ status, body });
		}
		return out;
	}
}

export function encodeWsFrame(opcode: number, payload: Buffer, masked: boolean): Buffer {
	const len = payload.length;
	let headerLen = 2;
	if (len >= 126 && len <= 0xffff) headerLen += 2;
	else if (len > 0xffff) headerLen += 8;
	const maskLen = masked ? 4 : 0;
	const out = Buffer.allocUnsafe(headerLen + maskLen + len);
	out[0] = 0x80 | (opcode & 0x0f);
	const maskBit = masked ? 0x80 : 0;
	if (len < 126) {
		out[1] = maskBit | len;
	} else if (len <= 0xffff) {
		out[1] = maskBit | 126;
		out.writeUInt16BE(len, 2);
	} else {
		out[1] = maskBit | 127;
		out.writeBigUInt64BE(BigInt(len), 2);
	}
	if (masked) {
		const mask = randomBytes(4);
		mask.copy(out, headerLen);
		for (let i = 0; i < len; i++) {
			out[headerLen + 4 + i] = payload[i]! ^ mask[i & 3]!;
		}
	} else {
		payload.copy(out, headerLen);
	}
	return out;
}

export interface WsConnection {
	sendText(text: string, cb?: (err?: Error | null) => void): void;
	close(): void;
	destroy(): void;
	unref(): void;
}

export interface WsHandlers {
	onText: (text: string) => void;
	onClose: () => void;
	onError: (err: Error) => void;
}

/**
 * Perform an RFC 6455 client WebSocket upgrade on an already-connected UDS/TCP socket
 * for `GET /v2/ws` and return a framed UTF-8 JSON Text WebSocket handle.
 */
export function upgradeWebSocket(
	socket: Socket,
	handlers: WsHandlers,
	options?: { maxFrameBytes?: number; timeoutMs?: number },
): Promise<WsConnection> {
	const maxFrameBytes = options?.maxFrameBytes ?? DEFAULT_MAX_V2_BYTES;
	const key = randomBytes(16).toString("base64");
	const expectedAccept = wsAcceptKey(key);

	return new Promise<WsConnection>((resolveUpgrade, rejectUpgrade) => {
		let upgraded = false;
		let closed = false;
		let rawBuf: Buffer<ArrayBufferLike> = Buffer.alloc(0);
		let fragChunks: Buffer[] | undefined;
		let fragBytes = 0;
		const decoder = new TextDecoder("utf-8", { fatal: true });

		let timer: NodeJS.Timeout | undefined;
		if (options?.timeoutMs !== undefined) {
			timer = setTimeout(() => {
				if (!upgraded) {
					socket.destroy();
					rejectUpgrade(new Error("Timed out waiting for WebSocket upgrade"));
				}
			}, options.timeoutMs);
			timer.unref();
		}

		const fail = (err: Error) => {
			if (timer) clearTimeout(timer);
			if (!upgraded) {
				upgraded = true;
				socket.destroy();
				rejectUpgrade(err);
			} else if (!closed) {
				closed = true;
				socket.destroy();
				handlers.onError(err);
			}
		};

		const conn: WsConnection = {
			sendText(text: string, cb?: (err?: Error | null) => void) {
				if (closed || socket.destroyed) {
					cb?.(new Error("WebSocket is closed"));
					return;
				}
				const payload = Buffer.from(text, "utf8");
				if (payload.length > maxFrameBytes) {
					cb?.(new Error("Outbound WebSocket frame exceeds max size"));
					return;
				}
				socket.write(encodeWsFrame(0x1, payload, true), cb);
			},
			close() {
				if (closed) return;
				closed = true;
				if (!socket.destroyed) {
					try {
						socket.write(encodeWsFrame(0x8, Buffer.alloc(0), true));
					} catch {
						// ignore write errors during teardown
					}
					socket.end();
				}
			},
			destroy() {
				closed = true;
				socket.destroy();
			},
			unref() {
				socket.unref();
			},
		};

		const processWsFrames = () => {
			for (;;) {
				if (rawBuf.length < 2) return;
				const b0 = rawBuf[0]!;
				const b1 = rawBuf[1]!;
				const fin = (b0 & 0x80) !== 0;
				const rsv = b0 & 0x70;
				const opcode = b0 & 0x0f;
				const masked = (b1 & 0x80) !== 0;
				if (rsv !== 0) {
					fail(new Error("Non-zero RSV bits in WebSocket frame"));
					return;
				}
				if (masked) {
					fail(new Error("Server WebSocket frames must not be masked"));
					return;
				}
				let len = b1 & 0x7f;
				let offset = 2;
				if (len === 126) {
					if (rawBuf.length < 4) return;
					len = rawBuf.readUInt16BE(2);
					offset = 4;
				} else if (len === 127) {
					if (rawBuf.length < 10) return;
					const big = rawBuf.readBigUInt64BE(2);
					if (big > BigInt(maxFrameBytes)) {
						fail(new Error("WebSocket frame exceeds max size"));
						return;
					}
					len = Number(big);
					offset = 10;
				}
				if (len > maxFrameBytes) {
					fail(new Error("WebSocket frame exceeds max size"));
					return;
				}
				if (rawBuf.length < offset + len) return;
				const payload = Buffer.from(rawBuf.subarray(offset, offset + len));
				rawBuf = Buffer.from(rawBuf.subarray(offset + len));

				// Control frames (0x8..0xF) must not be fragmented and <= 125 bytes
				if (opcode >= 0x8) {
					if (!fin || len > 125) {
						fail(new Error("Invalid WebSocket control frame"));
						return;
					}
					if (opcode === 0x9) {
						// Ping -> Pong
						if (!closed && !socket.destroyed) {
							socket.write(encodeWsFrame(0xa, payload, true));
						}
						continue;
					}
					if (opcode === 0xa) {
						// Pong
						continue;
					}
					if (opcode === 0x8) {
						// Close
						if (!closed) {
							closed = true;
							if (!socket.destroyed) {
								try {
									socket.write(encodeWsFrame(0x8, Buffer.alloc(0), true));
								} catch {
									// ignore
								}
								socket.end();
							}
							handlers.onClose();
						}
						return;
					}
					fail(new Error(`Unsupported WebSocket control opcode 0x${opcode.toString(16)}`));
					return;
				}

				if (opcode === 0x1) {
					if (fragChunks !== undefined) {
						fail(new Error("Unexpected new Text frame during fragmented message"));
						return;
					}
					if (fin) {
						let text: string;
						try {
							text = decoder.decode(payload);
						} catch {
							fail(new Error("Invalid UTF-8 in WebSocket Text frame"));
							return;
						}
						handlers.onText(text);
					} else {
						fragChunks = [payload];
						fragBytes = payload.length;
					}
				} else if (opcode === 0x0) {
					if (fragChunks === undefined) {
						fail(new Error("Unexpected Continuation frame"));
						return;
					}
					fragBytes += payload.length;
					if (fragBytes > maxFrameBytes) {
						fail(new Error("Fragmented WebSocket message exceeds max size"));
						return;
					}
					fragChunks.push(payload);
					if (fin) {
						const full = Buffer.concat(fragChunks);
						fragChunks = undefined;
						fragBytes = 0;
						let text: string;
						try {
							text = decoder.decode(full);
						} catch {
							fail(new Error("Invalid UTF-8 in fragmented WebSocket Text frame"));
							return;
						}
						handlers.onText(text);
					}
				} else {
					fail(new Error(`Unsupported WebSocket data opcode 0x${opcode.toString(16)}`));
					return;
				}
			}
		};

		socket.on("data", (chunk: Buffer) => {
			if (closed) return;
			rawBuf = rawBuf.length === 0 ? Buffer.from(chunk) : Buffer.concat([rawBuf, chunk]);
			if (!upgraded) {
				const idx = rawBuf.indexOf(HEADER_DELIM);
				if (idx < 0) {
					if (rawBuf.length > 16 * 1024) {
						fail(new Error("WebSocket handshake headers exceed limit"));
					}
					return;
				}
				const headerText = rawBuf.subarray(0, idx).toString("latin1");
				rawBuf = Buffer.from(rawBuf.subarray(idx + 4));
				const lines = headerText.split("\r\n");
				const statusLine = lines[0] ?? "";
				if (!/^HTTP\/1\.1\s+101\b/.test(statusLine)) {
					fail(new Error(`WebSocket upgrade rejected: ${statusLine}`));
					return;
				}
				let accept: string | undefined;
				for (let i = 1; i < lines.length; i++) {
					const colon = lines[i]!.indexOf(":");
					if (colon <= 0) continue;
					const name = lines[i]!.slice(0, colon).trim().toLowerCase();
					if (name === "sec-websocket-accept") {
						accept = lines[i]!.slice(colon + 1).trim();
					}
				}
				if (accept !== expectedAccept) {
					fail(new Error("Invalid Sec-WebSocket-Accept header"));
					return;
				}
				if (timer) clearTimeout(timer);
				upgraded = true;
				resolveUpgrade(conn);
				if (rawBuf.length > 0) {
					queueMicrotask(processWsFrames);
				}
				return;
			}
			if (rawBuf.length > 0) {
				processWsFrames();
			}
		});

		socket.on("error", (err) => fail(err));
		socket.on("close", () => {
			if (timer) clearTimeout(timer);
			if (!upgraded) {
				upgraded = true;
				rejectUpgrade(new Error("Socket closed during WebSocket upgrade"));
			} else if (!closed) {
				closed = true;
				handlers.onClose();
			}
		});

		const handshake =
			`GET /v2/ws HTTP/1.1\r\n` +
			`Host: localhost\r\n` +
			`Upgrade: websocket\r\n` +
			`Connection: Upgrade\r\n` +
			`Sec-WebSocket-Key: ${key}\r\n` +
			`Sec-WebSocket-Version: 13\r\n\r\n`;
		socket.write(handshake, (err) => {
			if (err) fail(err);
		});
	});
}
