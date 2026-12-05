import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import {
  acquirePidLock, advanceCursorFile, assertPrivateDir, assertSecretFile, BotBusClient,
  parsePendingRanks, parseProgressInput, readCursorFile, resolvePeerConfig, type Letter, type PeerConfig, type SendInput,
} from "./botbus.ts";

const SEND_FIELDS = new Set(["to", "thread", "body", "key", "replyTo"]);
const SAFE_ID = /^[a-zA-Z0-9_.-]{1,128}$/;
const TOKEN = /^[A-Za-z0-9_-]{32,256}$/;
const CURSOR = /^(0|[1-9][0-9]{0,15})$/;
const PAGE_SIZE = 10;
const MAX_REQUEST = 128 * 1024;
const BUS_TIMEOUT = 5_000;

function digest(value: string): Buffer {
  return createHash("sha256").update(value).digest();
}

class RequestError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

function object(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function reply(res: ServerResponse, status: number, value: object): void {
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
  });
  res.end(JSON.stringify(value));
}

async function jsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  if (req.headers["content-type"]?.split(";")[0].trim().toLowerCase() !== "application/json") {
    throw new RequestError(415, "Expected application/json");
  }
  if (Number(req.headers["content-length"]) > MAX_REQUEST) {
    throw new RequestError(413, "Request is too large");
  }
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > MAX_REQUEST) throw new RequestError(413, "Request is too large");
    chunks.push(chunk);
  }
  let value: unknown;
  try { value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks))); }
  catch { throw new RequestError(400, "Invalid JSON"); }
  if (!object(value)) throw new RequestError(400, "Expected a JSON object");
  return value;
}

function sendInput(v: Record<string, unknown>, recipients: ReadonlySet<string>): SendInput {
  if (Object.keys(v).some((key) => !SEND_FIELDS.has(key))) {
    throw new RequestError(400, "Unexpected field");
  }
  const { to, thread, body, key, replyTo = null } = v;
  if (typeof to !== "string" || !recipients.has(to)) {
    throw new RequestError(403, "Recipient is not allowed");
  }
  if (typeof thread !== "string" || !SAFE_ID.test(thread) ||
      typeof body !== "string" || !body.trim() ||
      typeof key !== "string" || !SAFE_ID.test(key) ||
      (replyTo !== null && (typeof replyTo !== "string" || !SAFE_ID.test(replyTo)))) {
    throw new RequestError(400, "Invalid thread, body, key or replyTo");
  }
  return { to, thread, body, key, replyTo };
}

function signedReceipt(secret: string, peer: string, before: string | null, seq: string): string {
  const data = `${before ?? "0"}.${seq}`;
  const signature = createHmac("sha256", secret).update(`botbus-http-ack-v1:${peer}:${data}`).digest("base64url");
  return `${data}.${signature}`;
}

function readReceipt(secret: string, peer: string, receipt: unknown): { before: string; seq: string } {
  if (typeof receipt !== "string" || receipt.length > 80) throw new RequestError(400, "Invalid receipt");
  const [before, seq, signature, extra] = receipt.split(".");
  if (!before || !seq || !signature || extra !== undefined ||
      !CURSOR.test(before) || !CURSOR.test(seq) || !/^[A-Za-z0-9_-]{43}$/.test(signature) ||
      !Number.isSafeInteger(Number(before)) || !Number.isSafeInteger(Number(seq)) ||
      Number(seq) <= Number(before) ||
      !timingSafeEqual(Buffer.from(receipt), Buffer.from(signedReceipt(secret, peer, before, seq)))) {
    throw new RequestError(400, "Invalid receipt");
  }
  return { before, seq };
}

function queueReceipt(secret: string, peer: string, seq: string, id: string): string {
  const signature = createHmac("sha256", secret)
    .update(JSON.stringify(["botbus-http-queue-ack-v1", peer, seq, id])).digest("base64url");
  // The ID is base64url encoded because valid IDs can include dots.
  return "q." + seq + "." + Buffer.from(id).toString("base64url") + "." + signature;
}

function readQueueReceipt(secret: string, peer: string, receipt: string): { seq: string; id: string } {
  if (receipt.length > 240) throw new RequestError(400, "Invalid queue receipt");
  const [, seq, encoded, signature, extra] = receipt.split(".");
  if (extra !== undefined || !seq || !CURSOR.test(seq) ||
      !Number.isSafeInteger(Number(seq)) || Number(seq) < 1 ||
      !encoded || !/^[A-Za-z0-9_-]+$/.test(encoded) || !signature || !/^[A-Za-z0-9_-]{43}$/.test(signature)) {
    throw new RequestError(400, "Invalid queue receipt");
  }
  const id = Buffer.from(encoded, "base64url").toString("utf8");
  if (!SAFE_ID.test(id) || Buffer.from(id).toString("base64url") !== encoded ||
      !timingSafeEqual(Buffer.from(receipt), Buffer.from(queueReceipt(secret, peer, seq, id)))) {
    throw new RequestError(400, "Invalid queue receipt");
  }
  return { seq, id };
}

export async function startHttpGateway(config: PeerConfig, httpToken: string,
  allowedRecipients: readonly string[], port = 8787) {
  if (!SAFE_ID.test(config.peer) || !TOKEN.test(httpToken) || !TOKEN.test(config.token) || httpToken === config.token) {
    throw new Error("Use a non-observer BotBus peer and distinct, strong gateway and BotBus tokens");
  }
  if (!allowedRecipients.length || allowedRecipients.some((peer) => !SAFE_ID.test(peer))) {
    throw new Error("Set a nonempty allowlist of BotBus recipients");
  }
  const recipients = new Set(allowedRecipients);
  assertPrivateDir(config.home, "BotBus home");
  const cursor = join(config.home, `${config.peer}-http.cursor`);
  const lock = acquirePidLock(join(config.home, `${config.peer}-http.lock`), "BotBus HTTP gateway");
  const httpDigest = digest(httpToken);
  let inFlight = 0;

  async function connect(after?: string | null, onLetter?: (letter: Letter) => void, replayLimit?: number) {
    return BotBusClient.connect(config.peer, config.endpoint, { token: config.token, timeoutMs: BUS_TIMEOUT,
      after, onLetter, replayLimit });
  }

  async function inbox(ordered = false) {
    const after = readCursorFile(cursor);
    const letters: Letter[] = [];
    const bus = ordered
      ? await BotBusClient.connect(config.peer, config.endpoint, {
          token: config.token, timeoutMs: BUS_TIMEOUT, after, replayLimit: PAGE_SIZE, pending: true,
        })
      : await connect(after, (letter) => {
          if (letters.length < PAGE_SIZE) letters.push(letter);
        }, PAGE_SIZE);
    try {
      if (ordered) bus.onLetter(letter => letters.push(letter))();
      // Only replayed letters form a page. Never checkpoint live arrivals after the snapshot.
      let preceding = after;
      const page = letters.slice(0, bus.replayed).map((letter) => {
        const seq = String(letter.seq);
        const receipt = ordered ? queueReceipt(config.token, config.peer, seq, letter.id)
          : signedReceipt(config.token, config.peer, preceding, seq);
        preceding = seq;
        return {
          id: letter.id, ts: letter.ts, from: letter.from, to: letter.to, thread: letter.thread,
          replyTo: letter.replyTo, body: letter.body, seq: letter.seq, receipt,
        };
      });
      return { letters: page, hasMore: bus.replayHasMore || bus.replayed > page.length };
    } finally { bus.close(); }
  }

  async function handle(req: IncomingMessage, res: ServerResponse) {
    const auth = req.headers.authorization ?? "";
    if (!auth.startsWith("Bearer ") || !timingSafeEqual(httpDigest, digest(auth.slice(7)))) {
      req.resume();
      return reply(res, 401, { error: "Unauthorized" });
    }
    if (inFlight >= 4) {
      req.resume();
      return reply(res, 503, { error: "Gateway busy" });
    }
    inFlight++;
    try {
      if (req.method === "GET" && req.url === "/v1/inbox") return reply(res, 200, await inbox());
      if (req.method === "GET" && req.url === "/v1/inbox?order=queue") return reply(res, 200, await inbox(true));
      if (req.method === "POST" && req.url === "/v1/heartbeat") {
        req.resume();
        if (req.headers["transfer-encoding"] || (req.headers["content-length"] ?? "0") !== "0") {
          throw new RequestError(400, "A heartbeat has no request body");
        }
        const bus = await connect();
        try { return reply(res, 200, { lastHeartbeatAt: await bus.heartbeat(BUS_TIMEOUT) }); }
        finally { bus.close(); }
      }
      if (req.method === "GET" && req.url === "/v1/members") {
        const bus = await connect();
        try {
          const members = (await bus.members(BUS_TIMEOUT)).filter(({ id }) => recipients.has(id));
          return reply(res, 200, { members });
        } finally { bus.close(); }
      }
      const statusId = req.method === "GET" ? req.url?.match(/^\/v1\/status\/([a-zA-Z0-9_.-]{1,128})$/)?.[1] : undefined;
      if (statusId) {
        const bus = await connect();
        try {
          const status = await bus.messageStatus(statusId, BUS_TIMEOUT);
          return status ? reply(res, 200, status) : reply(res, 404, { error: "Not found" });
        } finally { bus.close(); }
      }
      const progressId = req.method === "POST" ? req.url?.match(/^\/v1\/status\/([a-zA-Z0-9_.-]{1,128})\/progress$/)?.[1] : undefined;
      if (progressId) {
        const body = await jsonBody(req);
        const input = parseProgressInput(body);
        if (!input || Object.keys(body).some(key => key !== "note" && key !== "percent")) {
          throw new RequestError(400, "Expected a note up to 1024 bytes and optional integer percent from 0 to 100");
        }
        const bus = await connect();
        try {
          const progress = await bus.reportProgress(progressId, input, BUS_TIMEOUT);
          return progress ? reply(res, 200, { progress }) : reply(res, 404, { error: "Not found" });
        } finally { bus.close(); }
      }
      if (req.method === "POST" && (req.url === "/v1/revoke" || req.url === "/v1/reorder")) {
        const body = await jsonBody(req);
        const id = body.id;
        const ranks = req.url === "/v1/reorder" ? parsePendingRanks(body.letters) : null;
        const payload = Object.keys(body).length !== 1 ? null :
          req.url === "/v1/revoke" ? typeof id === "string" && SAFE_ID.test(id) ? { id } : null :
          ranks ? { letters: ranks } : null;
        if (!payload) throw new RequestError(400, "Expected one letter ID or a valid batch of pending ranks");
        const bus = await connect();
        try {
          const result = await bus.controlPending(payload, BUS_TIMEOUT);
          if (result === "not_found") throw new RequestError(404, "Not found");
          if (result !== "ok") throw new RequestError(409, result === "mixed_recipients"
            ? "A batch must address one recipient" : "Letter is no longer pending");
          return reply(res, 200, req.url === "/v1/revoke" ? { revoked: true } : { reordered: true });
        } finally { bus.close(); }
      }
      if (req.method === "POST" && req.url === "/v1/ack") {
        const v = await jsonBody(req);
        if (Object.keys(v).length !== 1) throw new RequestError(400, "Expected only a receipt");
        if (typeof v.receipt === "string" && v.receipt.startsWith("q.")) {
          const { seq, id } = readQueueReceipt(config.token, config.peer, v.receipt);
          const bus = await connect();
          try {
            if (!await bus.confirm(seq, BUS_TIMEOUT, { id })) {
              throw new RequestError(409, "Letter no longer available; refresh the inbox");
            }
            // Per-letter receipts must never advance the legacy sequence cursor.
            return reply(res, 200, { acknowledged: true });
          } finally { bus.close(); }
        }
        const { before, seq } = readReceipt(config.token, config.peer, v.receipt);
        const current = readCursorFile(cursor) ?? "0";
        const applied = Number(current) >= Number(seq);
        if (!applied && current !== before) throw new RequestError(409, "Acknowledge earlier letters first");
        const bus = await connect();
        try {
          if (applied) {
            // Do not manufacture a durable ACK for an already-applied legacy cursor.
            if (bus.supportsPendingControl && !await bus.confirm(seq, BUS_TIMEOUT, { checkOnly: true })) {
              throw new RequestError(409, "Letter no longer available; refresh the inbox");
            }
            return reply(res, 200, { cursor: current });
          }
          // Record the receipt first. If the HTTP checkpoint write fails, retrying is safe.
          // Older daemons keep the previous local-only ACK behavior.
          if (bus.supportsConfirm && !await bus.confirm(seq, BUS_TIMEOUT)) {
            throw new RequestError(409, "Letter not found; refresh the inbox");
          }
        } finally { bus.close(); }
        // Overlapping requests can only have confirmed the same seq or advanced it safely.
        // advanceCursorFile rereads the current cursor and cannot rewind it.
        advanceCursorFile(cursor, seq);
        return reply(res, 200, { cursor: readCursorFile(cursor) });
      }
      if (req.method === "POST" && req.url === "/v1/send") {
        const input = sendInput(await jsonBody(req), recipients);
        const bus = await connect();
        try {
          const result = await bus.send(input, BUS_TIMEOUT);
          if (result.status === "rejected") {
            throw new RequestError(422, "BotBus refused the letter (check recipient, thread and replyTo)");
          }
          const { letter } = result;
          if (result.status === "duplicate" &&
              (letter.to !== input.to || letter.body !== input.body || letter.replyTo !== input.replyTo)) {
            throw new RequestError(409, "That key was already used for different content");
          }
          return reply(res, result.status === "stored" ? 201 : 200, {
            status: result.status, id: letter.id, seq: letter.seq, thread: letter.thread, to: letter.to,
          });
        } finally { bus.close(); }
      }
      req.resume();
      return reply(res, 404, { error: "Not found" });
    } catch (error) {
      // Don't send or log credentials, request bodies, file paths or errors from internal services.
      if (!res.headersSent && !res.destroyed) {
        if (error instanceof RequestError && error.status === 413) res.setHeader("connection", "close");
        reply(res, error instanceof RequestError ? error.status : 503,
          { error: error instanceof RequestError ? error.message : "BotBus or gateway state unavailable" });
      }
    } finally { inFlight--; }
  }

  const server = createServer({
    maxHeaderSize: 8 * 1024, requestTimeout: 10_000, headersTimeout: 5_000,
    keepAliveTimeout: 2_000, connectionsCheckingInterval: 1000,
  }, (req, res) => { void handle(req, res); });
  server.maxConnections = 32;
  server.maxRequestsPerSocket = 50;
  try {
    // Fail at startup rather than expose a gateway that cannot authenticate as its peer.
    const probe = await connect();
    probe.close();
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, "127.0.0.1", () => { server.off("error", reject); resolve(); });
    });
  } catch (error) {
    lock.release();
    throw error;
  }
  const address = server.address();
  let closing: Promise<void> | undefined;
  return {
    port: typeof address === "object" && address ? address.port : port,
    close() {
      closing ??= new Promise<void>((resolve, reject) => {
        server.close((error) => {
          try {
            lock.release();
            if (error) reject(error); else resolve();
          } catch (releaseError) { reject(releaseError); }
        });
      });
      return closing;
    },
  };
}

async function main() {
  const httpTokenFile = process.env.BOTBUS_HTTP_TOKEN_FILE;
  const busTokenFile = process.env.BOTBUS_TOKEN_FILE;
  if (!httpTokenFile || !busTokenFile) throw new Error("Set BOTBUS_HTTP_TOKEN_FILE and BOTBUS_TOKEN_FILE");
  assertSecretFile(httpTokenFile, "Gateway token file");
  assertSecretFile(busTokenFile, "BotBus token file");
  const config = resolvePeerConfig({ "token-file": busTokenFile });
  const port = Number(process.env.BOTBUS_HTTP_PORT ?? "8787");
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("Invalid BOTBUS_HTTP_PORT");
  const recipients = (process.env.BOTBUS_HTTP_RECIPIENTS ?? "").split(",").map((peer) => peer.trim()).filter(Boolean);
  const gateway = await startHttpGateway(config, readFileSync(httpTokenFile, "utf8").trim(), recipients, port);
  console.log(`BotBus HTTP gateway listening on 127.0.0.1:${gateway.port}`);
  const stop = () => {
    void gateway.close().catch(() => { console.error("BotBus HTTP gateway shutdown failed"); process.exitCode = 1; });
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(() => {
    console.error("BotBus HTTP gateway failed to start; verify the listener, peer registration, and private token files");
    process.exitCode = 1;
  });
}
