import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { BotBusKernel, defaultEndpoint, readCursorFile, type SendInput } from "./botbus.ts";
import { startHttpGateway } from "./botbus-http.ts";

const token = () => randomBytes(32).toString("hex");

async function fixture(t: TestContext) {
  const home = mkdtempSync(join(tmpdir(), "bb-http-"));
  const peerTokens = { dot: token(), muse: token(), orca: token(), other: token() };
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
