import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  BotBusClient, BotBusKernel, createFrame, createHitlGateExtension, encodeFrameLine,
  frameCursor, type BusExtension, type Frame,
} from "./botbus.ts";

function fixture(t: TestContext) {
  const baseDir = mkdtempSync(join(tmpdir(), "bb-"));
  const peerTokens: Record<string, string> = {};
  for (const peer of ["human", "orca", "muse", "*"]) peerTokens[peer] = randomBytes(32).toString("hex");
  const kernels: BotBusKernel[] = [];
  t.after(async () => {
    try { for (const bus of kernels) await bus.close(); }
    finally { rmSync(baseDir, { recursive: true, force: true }); }
  });
  return {
    baseDir, peerTokens,
    async start(extensions?: BusExtension[]) {
      const bus = new BotBusKernel({ baseDir, peerTokens, extensions });
      kernels.push(bus);
      await bus.start();
      return bus;
    },
    async connect(bus: BotBusKernel, peer: string, cursor: string | null = null) {
      const client = await BotBusClient.connect(peer, bus.endpoint, { token: peerTokens[peer], cursor });
      t.after(() => client.close());
      return client;
    },
  };
}

function send(fields: Partial<Frame> = {}): Frame {
  return createFrame({ from: "orca", to: "muse", op: "send", thread: "work", ...fields });
}

function watch(client: BotBusClient, predicate: (frame: Frame) => boolean): Promise<Frame> {
  return new Promise((resolve, reject) => {
    let unsubscribe: (() => void) | undefined;
    let seen = false;
    const timer = setTimeout(() => {
      unsubscribe?.();
      reject(new Error(`Timed out waiting for ${client.peerId}`));
    }, 1500);
    unsubscribe = client.onFrame((frame) => {
      if (seen || !predicate(frame)) return;
      seen = true;
      clearTimeout(timer);
      unsubscribe?.();
      resolve(frame);
    });
    if (seen) unsubscribe();
  });
}

async function barrier(client: BotBusClient): Promise<void> {
  const body = randomBytes(8).toString("hex");
  const observed = watch(client, (frame) => frame.thread === "barrier" && frame.body === body);
  // The default anti-loop policy allows bot-to-human and commands from human.
  if (client.peerId !== "human") throw new Error("This helper requires the operator");
  client.send("human", body, { thread: "barrier" });
  await observed;
}

test("cursor follows append order across threads and restart; first subscriber gets replay", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const first = send({ id: "f_900", thread: "z" });
  const late = send({ id: "f_100", thread: "a" });
  await bus.ingest(first);
  const client = await f.connect(bus, "muse");
  const cursor = frameCursor(await watch(client, (frame) => frame.id === first.id));
  client.close();
  await bus.ingest(late);
  await bus.close();
  bus = await f.start();
  const reconnected = await f.connect(bus, "muse", cursor);
  const replay: Frame[] = [];
  reconnected.onFrame((frame) => replay.push(frame))();
  assert.deepEqual(replay.map((frame) => [frame.id, frameCursor(frame)]), [[late.id, "2"]]);
  await assert.rejects(f.connect(bus, "muse", "9"), /ahead of this store/);
});

test("an append queued during an async sync hook arrives live after replay", { timeout: 5000 }, async (t) => {
  const f = fixture(t);
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const bus = await f.start([{
    name: "slow-sync",
    async onSync(_peer, _cursor, backlog) {
      entered.resolve();
      await release.promise;
      return backlog.reverse(); // Hooks may filter frames, but cannot change delivery order.
    },
  }]);
  const backlog = [send(), send()];
  for (const frame of backlog) await bus.ingest(frame);
  const connecting = f.connect(bus, "muse");
  await Promise.race([entered.promise, connecting.then(() => assert.fail("Sync did not wait"))]);
  const live = send();
  const publishing = bus.ingest(live);
  release.resolve();
  const client = await connecting;
  const seen: string[] = [];
  const received = Promise.withResolvers<void>();
  client.onFrame((frame) => {
    seen.push(frame.id);
    if (frame.id === live.id) received.resolve();
  });
  await Promise.all([publishing, received.promise]);
  assert.deepEqual(seen, [...backlog, live].map((frame) => frame.id));
});

test("duplicate IDs and thread-scoped idempotency keys are not appended or delivered twice", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const muse = await f.connect(bus, "muse");
  const seen: string[] = [];
  muse.onFrame((frame) => seen.push(frame.id));
  const first = send({ meta: { idempotencyKey: "job-1" } });
  const keyedRetry = send({ meta: { idempotencyKey: "job-1" } });
  const otherThread = send({ thread: "separate", meta: { idempotencyKey: "job-1" } });
  const delivered = watch(muse, (frame) => frame.id === otherThread.id);
  await Promise.all([first, first, keyedRetry, otherThread].map((frame) => bus.ingest(frame)));
  await delivered;
  assert.deepEqual(seen, [first.id, otherThread.id]);
  assert.deepEqual(bus.dag.readThread("work").map((frame) => frame.id), [first.id]);
  await bus.close();
  bus = await f.start();
  await bus.ingest(keyedRetry);
  await bus.ingest(first);
  assert.equal(bus.dag.latestCursor(), "2");
});

test("held task survives restart, retries reserve its key, and only the first decision takes effect", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const root = send({ from: "human", to: "orca" });
  await bus.ingest(root);
  const task = send({ parent: root.id, meta: { risk: "high", idempotencyKey: "needs-human" } });
  await bus.ingest(task);
  await bus.ingest(send({ ...task, id: "retry" }));
  assert.equal(bus.dag.deriveStatus(root.thread, root.id), "waiting_ask");
  assert.deepEqual(bus.dag.readThread(task.thread).map((frame) => frame.op), ["send", "ask"]);
  await bus.close();
  bus = await f.start();
  const human = await f.connect(bus, "human");
  const muse = await f.connect(bus, "muse");
  const ask = await watch(human, (frame) => frame.meta.kind === "approval");
  const invalid = watch(human, (frame) => frame.op === "sync" && !!frame.meta.error);
  human.send("orca", "allow in the future", { thread: task.thread, parent: ask.id });
  assert.match((await invalid).body, /must be allow or deny/);
  const approved = watch(muse, (frame) => frame.meta.approvedBy === "human");
  const decision = human.send("orca", "allow", { thread: task.thread, parent: ask.id });
  human.send("orca", "deny", { thread: task.thread, parent: ask.id });
  const delivered = await approved;
  await barrier(human);
  assert.equal(delivered.parent, decision.id);
  assert.equal(delivered.id.startsWith("approval_"), true);
  assert.equal(bus.dag.readThread(task.thread).length, 4);
  assert.equal(bus.dag.deriveStatus(root.thread, root.id), "running");
  await bus.close();
  bus = await f.start();
  assert.equal(bus.dag.readThread(task.thread).filter((frame) => frame.meta.approvedBy).length, 1);
});

test("recovers a committed decision whose outcome was not appended", async (t) => {
  const f = fixture(t);
  let bus = await f.start([{
    name: "fail-on-decision",
    afterAppend(frame) {
      if (frame.meta.approvalDecision) throw new Error("injected interruption after decision append");
    },
  }, createHitlGateExtension()]);
  const task = send({ meta: { risk: "high" } });
  await bus.ingest(task);
  const deny = send({ from: "human", to: "orca", parent: task.id, body: "deny" });
  await assert.rejects(bus.ingest(deny), /injected interruption/);
  assert.deepEqual(bus.dag.readThread(task.thread).map((frame) => frame.op), ["ask", "send"]);
  await bus.close();
  bus = await f.start();
  const outcome = bus.dag.readThread(task.thread).at(-1);
  assert.equal(outcome?.op, "done");
  assert.equal(outcome?.parent, deny.id);
  assert.equal(outcome?.meta.denied, true);
  await bus.close();
  bus = await f.start();
  assert.equal(bus.dag.readThread(task.thread).length, 3);
});

test("sockets authenticate before replay and cannot write as another peer or claim approval", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  await bus.ingest(send({ meta: { risk: "high" } }));
  await assert.rejects(
    BotBusClient.connect("human", bus.endpoint, { token: f.peerTokens.orca }), /authentication failed/,
  );
  const orca = await f.connect(bus, "orca");
  const senderError = watch(orca, (frame) => frame.op === "sync" && !!frame.meta.error);
  orca.emitRaw(send({ from: "human" }));
  assert.match((await senderError).body, /authenticated writer/);
  const reservedError = watch(orca, (frame) => frame.op === "sync" && !!frame.meta.error);
  orca.emitRaw(send({ meta: { risk: "high", approvedBy: "human" } }));
  assert.match((await reservedError).body, /reserved server fields/);
  const observer = await f.connect(bus, "*");
  const observerError = watch(observer, (frame) => frame.op === "sync" && !!frame.meta.error);
  observer.send("muse", "no writer role");
  assert.match((await observerError).body, /authenticated writer/);
  assert.equal(bus.dag.latestCursor(), "1");
});

test("only the assigned bot can mark a task completed", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const task = send({ from: "human" });
  await bus.ingest(task);
  const orca = await f.connect(bus, "orca");
  const reject = watch(orca, (frame) => frame.op === "sync" && !!frame.meta.error);
  orca.done("human", task.id, "not assigned", { thread: task.thread });
  assert.match((await reject).body, /assigned peer/);
  assert.equal(bus.dag.deriveStatus(task.thread, task.id), "running");
  const human = await f.connect(bus, "human");
  const muse = await f.connect(bus, "muse");
  const done = watch(human, (frame) => frame.op === "done");
  muse.done("human", task.id, "completed", { thread: task.thread });
  assert.equal((await done).from, "muse");
  assert.equal(bus.dag.deriveStatus(task.thread, task.id), "done");
});

test("a second kernel cannot write the same directory", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  await assert.rejects(f.start(), { code: "EEXIST" });
  await bus.ingest(send());
  assert.equal(bus.dag.latestCursor(), "1");
  await bus.close();
  assert.equal((await f.start()).dag.latestCursor(), "1");
});

test("legacy files get a stable cursor prefix without rewriting their contents", async (t) => {
  const f = fixture(t);
  const legacyDir = join(f.baseDir, "threads");
  mkdirSync(legacyDir);
  const before = encodeFrameLine(send({ thread: "z" }));
  const path = join(legacyDir, "z.jsonl");
  writeFileSync(path, before);
  let bus = await f.start();
  const newFrame = send({ thread: "a" });
  await bus.ingest(newFrame);
  await bus.close();
  bus = await f.start();
  assert.equal(readFileSync(path, "utf8"), before);
  assert.deepEqual(bus.dag.framesAfter("1").map((frame) => [frame.id, frameCursor(frame)]), [[newFrame.id, "2"]]);
});
