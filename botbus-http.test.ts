import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { BotBusKernel, defaultEndpoint, readCursorFile, type SendInput } from "./botbus.ts";
import { startHttpGateway } from "./botbus-http.ts";
import { createBotBusClient } from "./examples/http-client.mjs";
import { startHeartbeatReporter } from "./examples/extensions/heartbeat-reporter.mjs";
import { startProgressReporter } from "./examples/extensions/progress-reporter.mjs";

const token = () => randomBytes(32).toString("hex");

async function fixture(t: TestContext, extraPeers: Record<string, string> = {}) {
  const home = mkdtempSync(join(tmpdir(), "bb-http-"));
  const peerTokens: Record<string, string> = { dot: token(), muse: token(), orca: token(), other: token(), ...extraPeers };
  const endpoint = defaultEndpoint(home);
  const bus = new BotBusKernel({ baseDir: home, peerTokens });
  const running: Awaited<ReturnType<typeof startHttpGateway>>[] = [];
  t.after(async () => {
    try {
      for (const gateway of running.reverse()) await gateway.close();
      await bus.close();
    } finally { rmSync(home, { recursive: true, force: true }); }
  });
  await bus.start();

  async function launch(peer: keyof typeof peerTokens, httpToken: string, recipients: string[]) {
    const gateway = await startHttpGateway({ home, peer, endpoint, token: peerTokens[peer] }, httpToken, recipients, 0);
    running.push(gateway);
    async function request(path: string, body?: unknown, bearer?: string) {
      const auth = bearer === undefined ? httpToken : bearer;
      const headers: Record<string, string> = auth ? { authorization: `Bearer ${auth}` } : {};
      if (body !== undefined) headers["content-type"] = "application/json";
      const res = await fetch(`http://127.0.0.1:${gateway.port}${path}`, {
        method: body === undefined ? "GET" : "POST", headers,
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      return { status: res.status, body: await res.json(), cache: res.headers.get("cache-control") };
    }
    return { ...gateway, request };
  }

  async function post(from: keyof typeof peerTokens, input: SendInput) {
    const result = await bus.post(from, input);
    if (result.status !== "stored") throw new Error("Fixture could not store letter");
    return result.letter;
  }
  return { home, launch, bus, post, peerTokens };
}

test("generic gateway sends as its configured peer and replies to two allowed recipients", async (t) => {
  const f = await fixture(t);
  const { request } = await f.launch("dot", token(), ["muse", "orca"]);
  await f.post("other", { to: "muse", thread: "not-dot", body: "separate inbox" });
  const pings = [];
  for (const from of ["muse", "orca"] as const) {
    pings.push(await f.post(from, { to: "dot", thread: `hello-${from}`, body: "ping" }));
  }
  const inbox = await request("/v1/inbox");
  assert.equal(inbox.status, 200);
  assert.equal(inbox.cache, "no-store");
  assert.deepEqual(inbox.body.letters.map((letter: { from: string }) => letter.from), ["muse", "orca"]);
  for (const ping of pings) {
    const payload = { to: ping.from, thread: ping.thread, replyTo: ping.id, body: "pong", key: `reply-${ping.id}` };
    const sent = await request("/v1/send", payload);
    assert.equal(sent.status, 201);
    const [storedPing, storedReply] = f.bus.store.readThread(ping.thread);
    assert.equal(storedPing.id, ping.id);
    assert.deepEqual([storedReply.from, storedReply.to, storedReply.replyTo, storedReply.body],
      ["dot", ping.from, ping.id, "pong"]);
    const retry = await request("/v1/send", payload);
    assert.equal(retry.status, 200);
    assert.equal(retry.body.status, "duplicate");
    assert.equal(retry.body.id, sent.body.id);
    assert.equal((await request("/v1/send", { ...payload, body: "changed" })).status, 409);
    assert.equal(f.bus.store.readThread(ping.thread).length, 2);
  }
});

test("pages are bounded and receipts advance in order, surviving restart without dropping mail", async (t) => {
  const f = await fixture(t);
  const httpToken = token();
  let gateway = await f.launch("dot", httpToken, ["muse", "orca"]);
  const sent = [];
  for (let n = 0; n < 12; n++) {
    sent.push(await f.post("muse", { to: "dot", thread: "queue", body: `letter ${n}` }));
    await f.post("muse", { to: "other", thread: "other", body: "gap in global sequence" });
  }
  const page = (await gateway.request("/v1/inbox")).body;
  assert.deepEqual(page.letters.map((x: { seq: number }) => x.seq), sent.slice(0, 10).map(x => x.seq));
  assert.equal(page.hasMore, true);
  assert.equal(readCursorFile(join(f.home, "dot-http.cursor")), null);
  assert.equal((await gateway.request("/v1/ack", { receipt: page.letters[1].receipt })).status, 409);
  assert.equal((await gateway.request("/v1/ack", { receipt: page.letters[0].receipt + "!" })).status, 400);
  assert.equal((await gateway.request("/v1/ack", { receipt: page.letters[0].receipt })).status, 200);
  await gateway.close();
  gateway = await f.launch("dot", httpToken, ["muse", "orca"]);
  assert.equal((await gateway.request("/v1/ack", { receipt: page.letters[0].receipt })).status, 200);
  // Process the receipts already delivered by the previous instance.
  for (const letter of page.letters.slice(1)) {
    assert.equal((await gateway.request("/v1/ack", { receipt: letter.receipt })).status, 200);
  }
  const last = (await gateway.request("/v1/inbox")).body;
  assert.deepEqual(last.letters.map((x: { seq: number }) => x.seq), sent.slice(10).map(x => x.seq));
  assert.equal(last.hasMore, false);
  for (const letter of last.letters) await gateway.request("/v1/ack", { receipt: letter.receipt });
  assert.deepEqual((await gateway.request("/v1/inbox")).body, { letters: [], hasMore: false });
});

test("gateways isolate peers and reject unknown routes, spoofed identity and forbidden recipients", async (t) => {
  const f = await fixture(t);
  const dotToken = token(), otherToken = token();
  const dot = await f.launch("dot", dotToken, ["muse", "orca"]);
  const other = await f.launch("other", otherToken, ["orca"]);
  await assert.rejects(f.launch("dot", token(), ["muse"]), /holds/);
  await assert.rejects(f.launch("muse", f.peerTokens.muse, ["dot"]), /distinct/);
  await f.post("muse", { to: "dot", thread: "alpha", body: "only dot" });
  await f.post("orca", { to: "other", thread: "beta", body: "only other" });
  assert.equal((await dot.request("/v1/inbox", undefined, "")).status, 401);
  assert.equal((await dot.request("/v1/inbox", undefined, otherToken)).status, 401);
  assert.equal((await dot.request("/v1/inbox?peer=other")).status, 404);
  const dotMail = (await dot.request("/v1/inbox")).body.letters;
  const otherMail = (await other.request("/v1/inbox")).body.letters;
  assert.deepEqual(dotMail.map((l: { body: string }) => l.body), ["only dot"]);
  assert.deepEqual(otherMail.map((l: { body: string }) => l.body), ["only other"]);
  assert.equal((await other.request("/v1/ack", { receipt: dotMail[0].receipt })).status, 400);
  const message = { to: "orca", thread: "beta", body: "reply", key: "reply-beta" };
  assert.equal((await other.request("/v1/send", { ...message, from: "dot" })).status, 400);
  assert.equal((await other.request("/v1/send", { ...message, to: "muse" })).status, 403);
  assert.equal((await other.request("/v1/send", { ...message, body: "x".repeat(129 * 1024) })).status, 413);
  assert.equal((await other.request("/v1/send", message)).status, 201);
  assert.equal(f.bus.store.readThread("beta").at(-1)?.from, "other");
});

test("HTTP v1 reference client onboards an arbitrary peer using configuration only", async (t) => {
  const peer = "support-bot";
  const f = await fixture(t, { [peer]: token() });
  const senderBearer = token(), newPeerBearer = token();
  const sender = await f.launch("orca", senderBearer, [peer]);
  const newcomer = await f.launch(peer, newPeerBearer, ["orca"]);
  const senderOrigin = `http://127.0.0.1:${sender.port}`;
  const newcomerOrigin = `http://127.0.0.1:${newcomer.port}`;
  const existing = createBotBusClient(senderOrigin, senderBearer);
  let added = createBotBusClient(newcomerOrigin, newPeerBearer);
  await assert.rejects(createBotBusClient(newcomerOrigin, senderBearer).inbox(), { status: 401 });

  const sent = await existing.send({ to: peer, thread: "onboarding", body: "ping", key: "ping-1" });
  assert.equal(sent.status, "stored");
  const page = await added.inbox();
  assert.equal(page.hasMore, false);
  assert.equal(page.letters.length, 1);
  const [ping] = page.letters;
  assert.deepEqual([ping.id, ping.from, ping.to, ping.thread, ping.body, ping.replyTo],
    [sent.id, "orca", peer, "onboarding", "ping", null]);

  // Recreating the client without ACK models a worker crashing before checkpointing.
  added = createBotBusClient(newcomerOrigin, newPeerBearer);
  assert.equal((await added.inbox()).letters[0].id, ping.id);
  const payload = { to: ping.from, thread: ping.thread, body: "pong", key: `reply-${ping.id}`, replyTo: ping.id };
  const reply = await added.send(payload);
  const replayedReply = await added.send(payload);
  assert.deepEqual([replayedReply.status, replayedReply.id], ["duplicate", reply.id]);
  assert.deepEqual(await added.ack(ping.receipt), { cursor: String(ping.seq) });
  assert.deepEqual(await added.inbox(), { letters: [], hasMore: false });

  const replies = await existing.inbox();
  assert.equal(replies.letters.length, 1);
  const [pong] = replies.letters;
  assert.deepEqual([pong.id, pong.from, pong.to, pong.thread, pong.replyTo, pong.body],
    [reply.id, peer, "orca", ping.thread, ping.id, "pong"]);
  await existing.ack(pong.receipt);
  assert.deepEqual(await existing.inbox(), { letters: [], hasMore: false });
});

test("out-of-process inbox probe reports only its page size and does not advance the cursor", async (t) => {
  const peer = "inbox-probe";
  const f = await fixture(t, { [peer]: token() });
  const bearer = token();
  const gateway = await f.launch(peer, bearer, ["orca"]);
  const tokenFile = join(f.home, "probe-http.token");
  const probe = fileURLToPath(new URL("./examples/extensions/inbox-probe.mjs", import.meta.url));
  const run = () => promisify(execFile)(process.execPath, [probe], {
    env: {
      BOTBUS_HTTP_ORIGIN: `http://127.0.0.1:${gateway.port}`,
      BOTBUS_HTTP_TOKEN_FILE: tokenFile,
    },
    timeout: 5_000,
  });
  await f.post("orca", { to: "other", thread: "different-peer", body: "not visible" });
  await f.post("orca", { to: peer, thread: "probe-mail", body: "do not print this body" });
  writeFileSync(tokenFile, bearer, { mode: 0o600 });
  for (let n = 0; n < 2; n++) {
    const { stdout, stderr } = await run();
    assert.equal(stdout, '{"pageCount":1,"hasMore":false}\n');
    assert.equal(stderr, "");
  }
  assert.equal(readCursorFile(join(f.home, `${peer}-http.cursor`)), null);

  writeFileSync(tokenFile, token());
  await assert.rejects(run(), (err: { code: number, stdout: string, stderr: string }) =>
    err.code === 1 && err.stdout === "" && err.stderr === "Inbox probe failed (HTTP 401)\n");
  assert.equal(readCursorFile(join(f.home, `${peer}-http.cursor`)), null);
});

test("HTTP heartbeat updates only its authenticated peer and directory respects allowlists", async (t) => {
  const f = await fixture(t);
  const museBearer = token();
  const muse = await f.launch("muse", museBearer, ["dot"]);
  await f.launch("other", token(), ["dot"]);
  const bearer = token();
  const dot = await f.launch("dot", bearer, ["muse", "orca", "nonexistent"]);
  const client = createBotBusClient(`http://127.0.0.1:${dot.port}`, bearer);
  const museClient = createBotBusClient(`http://127.0.0.1:${muse.port}`, museBearer);
  const unseen = (id: string) => ({ id, lastHeartbeatAt: null, state: "unknown" });
  assert.equal((await dot.request("/v1/members", undefined, "")).status, 401);
  assert.equal((await dot.request("/v1/members?peer=other")).status, 404);
  assert.equal((await muse.request("/v1/heartbeat", { peer: "orca" }, "")).status, 401);
  assert.equal((await muse.request("/v1/heartbeat", { peer: "orca" })).status, 400);
  await museClient.inbox();
  assert.deepEqual(await client.members(), { members: [unseen("muse"), unseen("orca")] });
  const beat = await museClient.heartbeat();
  assert.equal(new Date(beat.lastHeartbeatAt).toISOString(), beat.lastHeartbeatAt);
  assert.deepEqual(await client.members(), { members: [
    { id: "muse", lastHeartbeatAt: beat.lastHeartbeatAt, state: "active" }, unseen("orca"),
  ] });
});

test("HTTP ACK publishes status before advancing; legacy cursors and failures do not assert delivery", async (t) => {
  const f = await fixture(t);
  const fromToken = token(), toToken = token();
  const from = await f.launch("orca", fromToken, ["muse"]);
  const to = await f.launch("muse", toToken, ["orca"]);
  const other = await f.launch("dot", token(), ["muse"]);
  const sender = createBotBusClient(`http://127.0.0.1:${from.port}`, fromToken);
  const old = await f.post("orca", { to: "muse", thread: "legacy", body: "old local cursor" });
  const cursor = join(f.home, "muse-http.cursor");
  writeFileSync(cursor, String(old.seq), { mode: 0o600 });
  const first = await sender.send({ to: "muse", thread: "delivery", body: "hello", key: "hello" });
  const second = await sender.send({ to: "muse", thread: "delivery", body: "another", key: "another" });
  const [one, two] = (await to.request("/v1/inbox")).body.letters;
  const firstStatus = { id: first.id, stored: true, acknowledged: null, replied: false };
  assert.deepEqual(await sender.status(first.id), firstStatus);
  assert.equal((await other.request("/v1/status/" + first.id)).status, 404);
  assert.equal((await from.request("/v1/status/" + first.id, undefined, "")).status, 401);
  assert.equal((await to.request("/v1/ack", { receipt: two.receipt })).status, 409);
  const retries = await Promise.all([to.request("/v1/ack", { receipt: one.receipt }),
    to.request("/v1/ack", { receipt: one.receipt })]);
  assert.deepEqual(retries.map(x => x.status), [200, 200]);
  assert.deepEqual(await sender.status(first.id), { ...firstStatus, acknowledged: true });
  assert.equal((await sender.status(old.id)).acknowledged, null);
  assert.equal(readCursorFile(cursor), String(first.seq));

  // Prevent a new append without changing existing in-memory confirmations.
  const journal = join(f.home, "acks.jsonl");
  rmSync(journal);
  mkdirSync(journal);
  assert.equal((await to.request("/v1/ack", { receipt: two.receipt })).status, 503);
  assert.equal((await sender.status(second.id)).acknowledged, null);
  assert.equal(readCursorFile(cursor), String(first.seq));
  assert.deepEqual((await to.request("/v1/inbox")).body.letters.map((x: { id: string }) => x.id), [second.id]);
});

test("HTTP progress is optional, scoped to the recipient, and separate from ACK", async (t) => {
  const f = await fixture(t);
  const senderToken = token(), recipientToken = token();
  const senderGateway = await f.launch("orca", senderToken, ["muse"]);
  const recipientGateway = await f.launch("muse", recipientToken, ["orca"]);
  const sender = createBotBusClient(`http://127.0.0.1:${senderGateway.port}`, senderToken);
  const recipient = createBotBusClient(`http://127.0.0.1:${recipientGateway.port}`, recipientToken);
  const msg = await sender.send({ to: "muse", thread: "progress", body: "long", key: "long" });
  const payload = { note: "Verification", percent: 50 };
  const route = "/v1/status/" + msg.id + "/progress";
  assert.equal((await recipientGateway.request(route, payload, "")).status, 401);
  assert.equal((await recipientGateway.request(route, { ...payload, from: "orca" })).status, 400);
  assert.equal((await recipientGateway.request(route, { ...payload, percent: 101 })).status, 400);
  await assert.rejects(sender.reportProgress(msg.id, payload), { status: 404 });
  assert.equal((await sender.status(msg.id)).progress, undefined);
  const { progress } = await recipient.reportProgress(msg.id, payload);
  assert.deepEqual(progress, { ...payload, updatedAt: progress.updatedAt });
  assert.equal(new Date(progress.updatedAt).toISOString(), progress.updatedAt);
  assert.deepEqual(await sender.status(msg.id), {
    id: msg.id, stored: true, acknowledged: null, replied: false, progress,
  });
  const [letter] = (await recipient.inbox()).letters;
  await recipient.ack(letter.receipt);
  assert.deepEqual(await sender.status(msg.id), {
    id: msg.id, stored: true, acknowledged: true, replied: false, progress,
  });
});

test("worker progress reporter starts immediately, retries with current facts, and stops", async () => {
  const calls: { id: string; note: string }[] = [];
  let observed!: () => void;
  const second = new Promise<void>(resolve => { observed = resolve; });
  let note = "Started";
  const reporter = startProgressReporter({
    async reportProgress(id: string, update: { note: string }) {
      calls.push({ id, note: update.note });
      if (calls.length === 1) {
        note = "Verifying";
        throw new Error("Temporary failure");
      }
      observed();
    },
  }, "letter-1", () => ({ note }), { intervalMs: 5 });
  assert.deepEqual(calls, [{ id: "letter-1", note: "Started" }]);
  const timeout = new AbortController();
  try {
    await Promise.race([second, delay(2_000, undefined, { signal: timeout.signal }).then(() => {
      throw new Error("Progress reporter did not retry");
    })]);
  } finally {
    timeout.abort();
    await reporter.stop();
  }
  assert.equal(reporter.lastError, null);
  await delay(20);
  assert.deepEqual(calls, [{ id: "letter-1", note: "Started" }, { id: "letter-1", note: "Verifying" }]);
});

test("progress and heartbeat intervals are independent configurable worker parameters", async () => {
  const previous = {
    progress: process.env.BOTBUS_PROGRESS_INTERVAL_MS,
    heartbeat: process.env.BOTBUS_HEARTBEAT_INTERVAL_MS,
  };
  process.env.BOTBUS_PROGRESS_INTERVAL_MS = "invalid";
  process.env.BOTBUS_HEARTBEAT_INTERVAL_MS = "0";
  const worker = {
    async heartbeat() {},
    async reportProgress() {},
  };
  try {
    assert.throws(() => startProgressReporter(worker, "test", () => ({ note: "Test" })),
      /BOTBUS_PROGRESS_INTERVAL_MS/);
    assert.throws(() => startHeartbeatReporter(worker), /BOTBUS_HEARTBEAT_INTERVAL_MS/);
    const progress = startProgressReporter(worker, "test", () => ({ note: "Test" }), { intervalMs: 17 });
    const heartbeat = startHeartbeatReporter(worker, { intervalMs: 23 });
    await Promise.all([progress.stop(), heartbeat.stop()]);
    process.env.BOTBUS_PROGRESS_INTERVAL_MS = "17";
    process.env.BOTBUS_HEARTBEAT_INTERVAL_MS = "23";
    await Promise.all([
      startProgressReporter(worker, "test", () => ({ note: "Test" })).stop(),
      startHeartbeatReporter(worker).stop(),
    ]);
  } finally {
    if (previous.progress === undefined) delete process.env.BOTBUS_PROGRESS_INTERVAL_MS;
    else process.env.BOTBUS_PROGRESS_INTERVAL_MS = previous.progress;
    if (previous.heartbeat === undefined) delete process.env.BOTBUS_HEARTBEAT_INTERVAL_MS;
    else process.env.BOTBUS_HEARTBEAT_INTERVAL_MS = previous.heartbeat;
  }
});
test("queue order is applied before pagination and higher ACKs cannot skip earlier mail", async (t) => {
  const f = await fixture(t);
  const muse = await f.launch("muse", token(), ["dot"]);
  const dot = await f.launch("dot", token(), ["muse"]);
  const other = await f.launch("other", token(), ["muse"]);
  const letters = [];
  for (let i = 0; i < 12; i++) {
    letters.push(await f.post("muse", { to: "dot", thread: "ranked", body: "n" + i }));
  }
  const last = letters.at(-1)!;
  assert.equal((await other.request("/v1/reorder", { letters: [{ id: last.id, rank: -20 }] })).status, 404);
  assert.equal((await muse.request("/v1/reorder", { letters: [{ id: last.id, rank: -20 }] })).status, 200);
  assert.equal((await muse.request("/v1/reorder", { letters: [{ id: last.id, rank: 1 }, { id: last.id, rank: 2 }] })).status, 400);
  const queue = async () => (await dot.request("/v1/inbox?order=queue")).body;
  const firstPage = await queue();
  assert.equal(firstPage.hasMore, true);
  assert.deepEqual(firstPage.letters.map((l: { id: string }) => l.id), [last.id, ...letters.slice(0, 9).map(l => l.id)]);
  const receipt = firstPage.letters[0].receipt;
  assert.equal((await other.request("/v1/ack", { receipt })).status, 400);
  assert.equal((await dot.request("/v1/ack", { receipt: receipt + "a" })).status, 400);
  assert.deepEqual((await dot.request("/v1/ack", { receipt })).body, { acknowledged: true });
  assert.deepEqual((await dot.request("/v1/ack", { receipt })).body, { acknowledged: true });
  assert.equal((await muse.request("/v1/revoke", { id: last.id })).status, 409);
  assert.equal(readCursorFile(join(f.home, "dot-http.cursor")), null);
  assert.deepEqual((await queue()).letters.map((l: { id: string }) => l.id), letters.slice(0, 10).map(l => l.id));
  assert.deepEqual((await dot.request("/v1/inbox")).body.letters.map((l: { id: string }) => l.id),
    letters.slice(0, 10).map(l => l.id)); // legacy order
});

test("revoke invalidates both receipts, even after the legacy cursor advances", async (t) => {
  const f = await fixture(t);
  const muse = await f.launch("muse", token(), ["dot"]);
  const dot = await f.launch("dot", token(), ["muse"]);
  const a = await f.post("muse", { to: "dot", thread: "withdraw", body: "old" });
  const b = await f.post("muse", { to: "dot", thread: "withdraw", body: "replacement" });
  const older = (await dot.request("/v1/inbox")).body.letters;
  const queued = (await dot.request("/v1/inbox?order=queue")).body.letters;
  assert.equal((await muse.request("/v1/revoke", { id: a.id })).status, 200);
  assert.equal((await muse.request("/v1/revoke", { id: a.id })).status, 200);
  assert.equal((await dot.request("/v1/ack", { receipt: queued[0].receipt })).status, 409);
  assert.equal((await dot.request("/v1/ack", { receipt: older[0].receipt })).status, 409);
  const remaining = (await dot.request("/v1/inbox")).body.letters;
  assert.deepEqual(remaining.map((l: { id: string }) => l.id), [b.id]);
  assert.equal((await dot.request("/v1/ack", { receipt: remaining[0].receipt })).status, 200);
  assert.equal((await dot.request("/v1/ack", { receipt: older[0].receipt })).status, 409);
  assert.deepEqual((await muse.request("/v1/status/" + a.id)).body,
    { id: a.id, stored: true, acknowledged: null, replied: false, revoked: true });
});

test("an ACK and a revoke racing on the same letter have exactly one winner", async (t) => {
  const f = await fixture(t);
  const muse = await f.launch("muse", token(), ["dot"]);
  const dot = await f.launch("dot", token(), ["muse"]);
  const letter = await f.post("muse", { to: "dot", thread: "race", body: "race" });
  const receipt = (await dot.request("/v1/inbox?order=queue")).body.letters[0].receipt;
  const [ack, revoke] = await Promise.all([
    dot.request("/v1/ack", { receipt }), muse.request("/v1/revoke", { id: letter.id }),
  ]);
  assert.deepEqual([ack.status, revoke.status].sort(), [200, 409]);
  const status = (await muse.request("/v1/status/" + letter.id)).body;
  assert.equal(status.acknowledged === true, ack.status === 200);
  assert.equal(status.revoked === true, revoke.status === 200);
});

test("Agent v1 replies on the original thread and retries without duplicating a result", async (t) => {
  const { runOnce } = await import("./examples/agents/reference-worker.mjs");
  const f = await fixture(t, { "sample-agent": token() });
  const senderBearer = token(), workerBearer = token();
  const senderGateway = await f.launch("orca", senderBearer, ["sample-agent"]);
  const workerGateway = await f.launch("sample-agent", workerBearer, ["orca"]);
  const sender = createBotBusClient(`http://127.0.0.1:${senderGateway.port}`, senderBearer);
  const worker = createBotBusClient(`http://127.0.0.1:${workerGateway.port}`, workerBearer);
  const opts = { peer: "sample-agent", trustedSenders: new Set(["orca"]) };
  const sent = await sender.send({
    to: "sample-agent", thread: "agent-e2e", key: "request-1",
    body: JSON.stringify({ protocol: "botbus.agent/v1", type: "request", action: "text.length", input: { text: "Hi 🌱" } }),
  });
  const interrupted = { ...worker, ack: async () => { throw new Error("interrupted before ACK"); } };
  await assert.rejects(runOnce(interrupted, opts), /interrupted before ACK/);
  assert.equal((await sender.status(sent.id)).acknowledged, null);
  assert.deepEqual(await runOnce(worker, opts), { processed: 1, blocked: false, hasMore: false });
  assert.deepEqual(await worker.inbox(), { letters: [], hasMore: false });
  assert.equal((await sender.status(sent.id)).acknowledged, true);
  const { letters } = await sender.inbox();
  assert.equal(letters.length, 1);
  assert.equal(letters[0].from, "sample-agent");
  assert.equal(letters[0].replyTo, sent.id);
  assert.equal(letters[0].thread, "agent-e2e");
  assert.deepEqual(JSON.parse(letters[0].body), {
    protocol: "botbus.agent/v1", type: "result", status: "ok", output: { codePoints: 4, utf8Bytes: 7 },
  });
});

test("Agent v1 handles unknown or malformed actions without executing text, and stops at untrusted mail", async (t) => {
  const { runOnce } = await import("./examples/agents/reference-worker.mjs");
  const f = await fixture(t);
  const bearer = token();
  const gateway = await f.launch("dot", bearer, ["muse", "other"]);
  const client = createBotBusClient(`http://127.0.0.1:${gateway.port}`, bearer);
  const opts = { peer: "dot", trustedSenders: new Set(["muse"]) };
  for (const [thread, action, extra] of [
    ["unknown-action", "network.connect", {}],
    ["unexpected-field", "ping", { from: "muse" }],
  ] as const) {
    await f.post("muse", {
      to: "dot", thread, body: JSON.stringify({ protocol: "botbus.agent/v1", type: "request", action, input: {}, ...extra }),
    });
  }
  const blocked = await f.post("other", {
    to: "dot", thread: "untrusted", body: JSON.stringify({ protocol: "botbus.agent/v1", type: "request", action: "ping", input: {} }),
  });
  await f.post("muse", { to: "dot", thread: "ordinary-letter", body: "ordinary mailbox text" });
  assert.deepEqual(await runOnce(client, opts), { processed: 2, blocked: true, hasMore: true });
  assert.equal(JSON.parse(f.bus.store.readThread("unknown-action")[1].body).status, "unsupported");
  assert.equal(JSON.parse(f.bus.store.readThread("unexpected-field")[1].body).status, "error");
  assert.equal(f.bus.store.readThread("untrusted").length, 1);
  assert.deepEqual((await client.inbox()).letters.map((l: { id: string }) => l.id).slice(0, 1), [blocked.id]);
});
