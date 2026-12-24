import { expect, test } from "bun:test";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createReadStream } from "node:fs";
import type { Duplex } from "node:stream";

const hash = createHash("sha256");
for await (const chunk of createReadStream(process.execPath)) hash.update(chunk);
const executable = hash.digest();
const offer = {
  version: 2,
  executable: [...executable],
  stamp: [...createHash("sha256").update("cant-psychoscript-image-v1\0").update(executable).digest()],
};
const mounts = [...createHash("sha256").update("cant/janet/mounts/v1\0[]").digest()];
const fresh = { launch: 7, offer, mounts_len: 2, mounts, start: "Fresh" };
const frontier = { attempt: 4, submission: 10, serial: 0 };
const restore = { ...fresh, start: { Restore: { frontier, length: 5 } }, max_body: 3 };

function frame(value: object) {
  const json = Buffer.from(JSON.stringify(value));
  const prefix = Buffer.alloc(2);
  prefix.writeUInt16BE(json.length);
  return Buffer.concat([prefix, json]);
}

// Run the blocking endpoint in another process with a real duplex fd. Assert
// the entire byte stream (including the absence of any unexpected ACK/body).
async function exchange(header: object, body: string, code = "", split = false) {
  const script = `
    import { admit } from "./checkpoint.ts";
    const port = admit(3);
    ${code}
  `;
  const child = spawn(process.execPath, ["-e", script], {
    cwd: import.meta.dir,
    stdio: ["ignore", "ignore", "pipe", "pipe"],
    timeout: 4000,
  });
  const socket = child.stdio[3] as Duplex;
  const chunks: Buffer[] = [];
  const closed = once(child, "close");
  socket.on("data", (chunk) => chunks.push(chunk));
  const request = Buffer.concat([frame(header), Buffer.from(body)]);
  if (split) {
    await once(socket, "data");
    socket.write(request.subarray(0, 1));
    await Bun.sleep(10);
    socket.write(request.subarray(1, -3));
    await Bun.sleep(10);
    socket.end(request.subarray(-3));
  } else {
    socket.end(request);
  }
  const [status] = await closed;
  return { status, bytes: Buffer.concat(chunks) };
}

test("split restore, deferred burst, inspection, save cap and recovery", async () => {
  const { status, bytes } = await exchange(restore, "[]image", `
    if (port.bytes.toString() !== "image") throw new Error();
    port.accept();
    port.advance(11);
    port.advance();
    port.advance(13);
    port.report("r4", max => Buffer.alloc(max + 1));
    port.advance(14);
    port.report("r5", () => Buffer.from("ok"));
  `, true);
  expect(status).toBe(0);
  expect(bytes).toEqual(Buffer.concat([
    frame(offer),
    frame({ launch: 7, mounts, frontier }),
    frame({
      launch: 7, run_id: "r4", frontier: { attempt: 5, submission: 13, serial: 0 },
      outcome: { Unavailable: { reason: "limit_bytes", limit_bytes: 3, approx_bytes: 4 } }, approx_bytes: 4,
    }),
    frame({
      launch: 7, run_id: "r5", frontier: { attempt: 6, submission: 14, serial: 0 },
      outcome: { Image: { length: 2 } }, approx_bytes: 2,
    }),
    Buffer.from("ok"),
  ]));
});

test("restore rejects replay; failed saves report live-only without exposing errors", async () => {
  const ack = frame({ launch: 7, mounts, frontier });
  const replay = await exchange(restore, "[]image", "port.accept(); port.advance(10)");
  expect(replay.status).toBe(1);
  expect(replay.bytes).toEqual(Buffer.concat([frame(offer), ack]));

  const save = await exchange(restore, "[]image", `
    port.accept();
    port.advance(11);
    port.report("r1", () => { throw new Error("user data") });
  `);
  expect(save.status).toBe(0);
  expect(save.bytes).toEqual(Buffer.concat([
    frame(offer), ack, frame({
      launch: 7, run_id: "r1", frontier: { attempt: 5, submission: 11, serial: 0 },
      outcome: { Unavailable: { reason: "unsupported", detail: "Cannot serialize PsychoScript workspace" } },
      approx_bytes: 0,
    }),
  ]));
});

test("inspection alone cannot produce an image", async () => {
  const { status, bytes } = await exchange(fresh, "[]", `
    port.accept();
    port.advance();
    port.report("r2", () => Buffer.from("no"));
  `);
  expect(status).toBe(1);
  expect(bytes).toEqual(Buffer.concat([
    frame(offer), frame({ launch: 7, mounts, frontier: { attempt: 0, submission: 0, serial: 0 } }),
  ]));
});

test("invalid admission or failed hydration never acknowledges", async () => {
  for (const [header, body] of [
    [{ ...fresh, mounts: offer.stamp }, "[]"],
    [{ ...fresh, offer: { ...offer, version: 1 } }, "[]"],
    [{ ...fresh, max_body: 0 }, "[]"],
    [fresh, "{}"],
    [restore, "[]trun"],
    [restore, "[]image!"],
  ] as const) {
    const { status, bytes } = await exchange(header, body, "port.accept()");
    expect(status).toBe(1);
    expect(bytes).toEqual(frame(offer));
  }
  const failed = await exchange(restore, "[]image", "throw new Error('restore failed')");
  expect(failed.status).toBe(1);
  expect(failed.bytes).toEqual(frame(offer));
});
