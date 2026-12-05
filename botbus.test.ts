import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { spawn } from "node:child_process";
import { appendFileSync, chmodSync, existsSync, lstatSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createConnection, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  AUTH_MAX_LINE_BYTES, BotBusClient, BotBusKernel, HEARTBEAT_TTL_MS, MAX_BODY_BYTES, MAX_CONNECTIONS, MAX_REFS, MAX_REF_BYTES,
  MAX_THREAD_FILES, UNAUTH_MAX_LINE_BYTES, UNAUTH_TIMEOUT_MS, keyedLetterId, lastHelloPath,
  type Letter, type SendInput,
} from "./botbus.ts";

function fixture(t: TestContext, maxThreadLetters?: number, heartbeatTtlMs?: number) {
  const baseDir = mkdtempSync(join(tmpdir(), "bb-"));
  const peerTokens: Record<string, string> = {};
  for (const peer of ["human", "orca", "muse", "jarvis", "*"]) peerTokens[peer] = randomBytes(32).toString("hex");
  const kernels: BotBusKernel[] = [];
  t.after(async () => {
    try { for (const bus of kernels) await bus.close(); }
    finally { rmSync(baseDir, { recursive: true, force: true }); }
  });
  return {
    baseDir, peerTokens,
    async start() {
      const bus = new BotBusKernel({ baseDir, peerTokens, maxThreadLetters, heartbeatTtlMs });
      kernels.push(bus);
      await bus.start();
      return bus;
    },
    async connect(bus: BotBusKernel, peer: string, after?: string | null) {
      const client = await BotBusClient.connect(peer, bus.endpoint, { token: peerTokens[peer], after });
      t.after(() => client.close());
      return client;
    },
  };
}

function letter(fields: Partial<SendInput> = {}): SendInput {
  return { to: "muse", thread: "work", body: "hello", ...fields };
}

async function stored(bus: BotBusKernel, from: string, input: SendInput): Promise<Letter> {
  const result = await bus.post(from, input);
  assert.notEqual(result.status, "rejected", result.status === "rejected" ? result.error : "");
  return (result as { letter: Letter }).letter;
}

function next(client: BotBusClient, predicate: (letter: Letter) => boolean = () => true): Promise<Letter> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { off(); reject(new Error(`Timed out waiting for ${client.peer}`)); }, 1500);
    let found = false;
    const off = client.onLetter((l) => {
      if (found || !predicate(l)) return;
      found = true;
      clearTimeout(timer);
      queueMicrotask(() => off());
      resolve(l);
    });
  });
}

test("send and reply: the bus writes id, ts, from and seq; a reply must name a letter in the same thread", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const human = await f.connect(bus, "human", null);
  const muse = await f.connect(bus, "muse", null);

  const arriving = next(muse);
  const sent = await human.send({ to: "muse", thread: "t1", body: "check CI", refs: ["git://repo#main"] });
  assert.equal(sent.status, "stored");
  const task = await arriving;
  assert.deepEqual(Object.keys(task), ["id", "ts", "from", "to", "thread", "replyTo", "body", "refs", "seq"]);
  assert.deepEqual({ ...task, id: "", ts: "" },
    { id: "", ts: "", from: "human", to: "muse", thread: "t1", replyTo: null, body: "check CI", refs: ["git://repo#main"], seq: 1 });

  const replied = next(human);
  assert.equal((await muse.send({ to: "human", thread: "t1", replyTo: task.id, body: "green" })).status, "stored");
  assert.equal((await replied).replyTo, task.id);

  for (const [input, error] of [
    [{ to: "human", thread: "t1", replyTo: "missing", body: "x" }, /existing letter in the same thread/],
    [{ to: "human", thread: "other", replyTo: task.id, body: "x" }, /existing letter in the same thread/],
    [{ to: "nobody", thread: "t1", body: "x" }, /Unknown recipient "nobody"/],
    [{ to: "*", thread: "t1", body: "x" }, /Unknown recipient/],
    [{ to: "human", thread: "../x", body: "x" }, /thread must be/],
  ] as const) {
    const result = await muse.send(input as SendInput);
    assert.equal(result.status, "rejected");
    assert.match((result as { error: string }).error, error);
  }
  const lines = readFileSync(join(f.baseDir, "threads", "t1.jsonl"), "utf8").trim().split("\n").map((l) => JSON.parse(l));
  assert.deepEqual(lines.map((l) => [l.from, l.seq, l.replyTo === task.id]), [["human", 1, false], ["muse", 2, true]]);
});

test("the inbox replays from the cursor after a restart, then delivers live on the same connection", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const a = await stored(bus, "human", letter({ thread: "a", body: "1" }));
  await stored(bus, "human", letter({ to: "orca", thread: "b", body: "not mine" }));
  const c = await stored(bus, "orca", letter({ thread: "b", body: "2" }));
  await bus.close();

  bus = await f.start();
  const fromStart = await f.connect(bus, "muse", null);
  assert.equal(fromStart.replayed, 2);
  assert.equal(fromStart.latest, "3");
  const seen: Letter[] = [];
  fromStart.onLetter((l) => seen.push(l));
  assert.deepEqual(seen.map((l) => [l.id, l.seq]), [[a.id, 1], [c.id, 3]]);

  const afterAck = await f.connect(bus, "muse", String(a.seq));
  assert.deepEqual(await next(afterAck), c);
  const live = next(afterAck, (l) => l.body === "3");
  await stored(bus, "human", letter({ thread: "a", body: "3" }));
  assert.equal((await live).seq, 4);

  await assert.rejects(f.connect(bus, "muse", "99"), /ahead of this store/);
  // Without `after` the connection only sends: no replay and no live letters.
  const sender = await f.connect(bus, "muse");
  assert.equal(sender.replayed, 0);
  const got: Letter[] = [];
  sender.onLetter((l) => got.push(l));
  await stored(bus, "human", letter({ thread: "a", body: "4" }));
  await sender.send(letter({ to: "human", thread: "a", body: "sync point" }));
  assert.deepEqual(got, []);
});

test("an idempotency key stores one letter per sender and thread; a retry returns the stored letter", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const muse = await f.connect(bus, "muse");
  const first = await muse.send(letter({ to: "orca", body: "report", key: "r-1" }));
  const retry = await muse.send(letter({ to: "orca", body: "report (retried)", key: "r-1" }));
  assert.equal(first.status, "stored");
  assert.equal(retry.status, "duplicate");
  assert.deepEqual((retry as { letter: Letter }).letter, (first as { letter: Letter }).letter);
  assert.equal((first as { letter: Letter }).letter.id, keyedLetterId("muse", "work", "r-1"));
  // Another thread, or another sender, is a different letter.
  assert.equal((await muse.send(letter({ to: "orca", thread: "w2", key: "r-1" }))).status, "stored");
  assert.equal((await bus.post("human", letter({ key: "r-1" }))).status, "stored");
  assert.equal(bus.store.latest, 3);
});

test("a thread refuses new letters once it holds the limit; retries of stored letters still answer", async (t) => {
  const f = fixture(t, 3);
  const bus = await f.start();
  const orca = await f.connect(bus, "orca");
  const keyed = await orca.send(letter({ key: "k" }));
  await orca.send(letter());
  await orca.send(letter());
  const full = await orca.send(letter());
  assert.equal(full.status, "rejected");
  assert.equal((full as { error: string }).error, 'Thread "work" is full (3 letters); start a new thread');
  assert.equal((await orca.send(letter({ key: "k" }))).status, "duplicate");
  assert.equal((keyed as { letter: Letter }).letter.seq, 1);
  assert.equal((await orca.send(letter({ thread: "work-2" }))).status, "stored");
  assert.throws(() => new BotBusKernel({ baseDir: f.baseDir, peerTokens: f.peerTokens, maxThreadLetters: 0 }), /positive integer/);
});

test("peers cannot impersonate others, write bus fields, or read without a token; `*` only observes", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  await assert.rejects(BotBusClient.connect("human", bus.endpoint, { token: f.peerTokens.muse, after: null }), /authentication failed/);
  await assert.rejects(BotBusClient.connect("ghost", bus.endpoint, { token: f.peerTokens.muse }), /authentication failed/);

  const muse = await f.connect(bus, "muse");
  const forged = await muse.send({ ...letter({ to: "orca" }), from: "human" } as SendInput);
  assert.equal(forged.status, "rejected");
  assert.match((forged as { error: string }).error, /Authenticated as muse; cannot send as another peer/);
  for (const field of ["seq", "id", "ts", "meta"]) {
    const result = await muse.send({ ...letter({ to: "orca" }), [field]: field === "meta" ? { kind: "x" } : 7 } as SendInput);
    assert.equal(result.status, "rejected");
    assert.match((result as { error: string }).error, new RegExp(`"${field}" is written by the bus`));
  }
  const extra = await muse.send({ ...letter({ to: "orca" }), op: "done" } as SendInput);
  assert.match((extra as { error: string }).error, /Unknown field "op"/);
  assert.equal(bus.store.latest, 0, "nothing was stored");

  const observer = await f.connect(bus, "*", null);
  const watched = next(observer);
  const sent = await muse.send(letter({ to: "orca" }));
  assert.equal((await watched).id, (sent as { letter: Letter }).letter.id);
  const refused = await observer.send(letter());
  assert.match((refused as { error: string }).error, /observer cannot send/);

  // A raw socket must say hello before anything else.
  const raw = createConnection(bus.endpoint);
  raw.write(`${JSON.stringify({ type: "send", ...letter() })}\n`);
  let answer = "";
  raw.on("data", (chunk) => { answer += chunk; });
  await new Promise<void>((res) => raw.once("close", () => res()));
  assert.match(answer, /Say hello first/);
});

test("botbus v1 logs load as letters: parent becomes replyTo, seq is kept, meta is information", async (t) => {
  const f = fixture(t);
  const threads = join(f.baseDir, "threads");
  mkdirSync(threads, { recursive: true });
  // The shapes the v1 bus wrote (ids, keys and meta as in a real log; bodies made up).
  const v1 = {
    "muse-hello-20261129": [
      { id: "k_2be1692f7abeddab81daee30e0f6f1a1", ts: "2026-11-29T09:00:00.000Z", thread: "muse-hello-20261129", parent: null,
        from: "muse", to: "orca", op: "send", body: "hello from muse", refs: [], meta: { idempotencyKey: "hello-1", hop: 1, seq: 1 } },
      { id: keyedLetterId("orca", "muse-hello-20261129", "reply-k_2be1692f7abeddab81daee30e0f6f1a1"), ts: "2026-11-29T09:01:00.000Z",
        thread: "muse-hello-20261129", parent: "k_2be1692f7abeddab81daee30e0f6f1a1", from: "orca", to: "muse", op: "done",
        body: "hi", refs: [], meta: { idempotencyKey: "reply-k_2be1692f7abeddab81daee30e0f6f1a1", seq: 4 } },
    ],
    "cancel-test-0730": [
      { id: "k_6383fd3bf5fe01e5c8bfdaf3d84dedb2", ts: "2026-11-30T07:30:00.000Z", thread: "cancel-test-0730", parent: null,
        from: "orca", to: "muse", op: "send", body: "task", refs: [], meta: { idempotencyKey: "ct-req", hop: 1, seq: 2 } },
      { id: "k_82115a8b749e631b38e654aa00000000", ts: "2026-11-30T07:31:00.000Z", thread: "cancel-test-0730",
        parent: "k_6383fd3bf5fe01e5c8bfdaf3d84dedb2", from: "muse", to: "orca", op: "done", body: "cancelled", refs: [],
        meta: { idempotencyKey: "auto-k_ed19", auto: "cancel", seq: 3,
          withdrawal: { v: 1, target: "k_6383fd3bf5fe01e5c8bfdaf3d84dedb2", cancel: "k_ed19445da333cb80d95fbc4355db5a99" } } },
    ],
  };
  const original: Record<string, string> = {};
  for (const [thread, frames] of Object.entries(v1)) {
    original[thread] = frames.map((frame) => `${JSON.stringify(frame)}\n`).join("");
    writeFileSync(join(threads, `${thread}.jsonl`), original[thread]);
  }

  const bus = await f.start();
  assert.equal(bus.store.latest, 4);
  const muse = await f.connect(bus, "muse", "2");
  const inbox: Letter[] = [];
  muse.onLetter((l) => inbox.push(l));
  assert.deepEqual(inbox, [{
    id: v1["muse-hello-20261129"][1].id, ts: "2026-11-29T09:01:00.000Z", from: "orca", to: "muse",
    thread: "muse-hello-20261129", replyTo: "k_2be1692f7abeddab81daee30e0f6f1a1", body: "hi",
    meta: { idempotencyKey: "reply-k_2be1692f7abeddab81daee30e0f6f1a1" }, seq: 4,
  }]);
  const orcaInbox = await f.connect(bus, "orca", null);
  const orcaLetters: Letter[] = [];
  orcaInbox.onLetter((l) => orcaLetters.push(l));
  // The v1 withdrawal stays on its done as information (the withdrawn task itself: see the next test).
  assert.deepEqual(orcaLetters.map((l) => [l.seq, l.meta?.auto]), [[1, undefined], [3, "cancel"]]);
  assert.equal(bus.store.get("k_6383fd3bf5fe01e5c8bfdaf3d84dedb2")?.to, "muse");

  // New letters continue the numbering; a reply to a v1 frame works; a retried v1 key is a duplicate.
  const reply = await muse.send({ to: "orca", thread: "cancel-test-0730", replyTo: "k_6383fd3bf5fe01e5c8bfdaf3d84dedb2", body: "ok" });
  assert.equal((reply as { letter: Letter }).letter.seq, 5);
  const orcaSender = await f.connect(bus, "orca");
  const retried = await orcaSender.send({ to: "muse", thread: "muse-hello-20261129", body: "hi again",
    key: "reply-k_2be1692f7abeddab81daee30e0f6f1a1" });
  assert.equal(retried.status, "duplicate");
  assert.equal((retried as { letter: Letter }).letter.seq, 4);

  await bus.close();
  const reloaded = await f.start();
  assert.equal(reloaded.store.latest, 5);
  assert.equal(readFileSync(join(threads, "muse-hello-20261129.jsonl"), "utf8"), original["muse-hello-20261129"], "old lines are never rewritten");
  const newLine = JSON.parse(readFileSync(join(threads, "cancel-test-0730.jsonl"), "utf8").trim().split("\n")[2]);
  assert.deepEqual(Object.keys(newLine), ["id", "ts", "from", "to", "thread", "replyTo", "body", "seq"]);
});

test("letters withdrawn under botbus v1 are never delivered again, from any cursor", async (t) => {
  const f = fixture(t);
  const threads = join(f.baseDir, "threads");
  mkdirSync(threads, { recursive: true });
  // As in the real log: orca's task, orca's cancel (parent: the task), and muse's auto `done`
  // (parent: the cancel) carrying the bus stamp meta.withdrawal.target = the task.
  const task = "k_6383fd3bf5fe01e5c8bfdaf3d84dedb2";
  const cancel = "k_ed19445da333cb80d95fbc4355db5a99";
  const frame = (seq: number, id: string, from: string, to: string, op: string, parent: string | null, meta: object = {}) =>
    ({ id, ts: "2026-11-30T07:30:00.000Z", thread: "cancel-test-0730", parent, from, to, op, body: `frame ${seq}`, refs: [],
      meta: { ...meta, seq } });
  const frames = [
    frame(1, task, "orca", "muse", "send", null, { idempotencyKey: "ct-req", hop: 1 }),
    frame(2, cancel, "orca", "muse", "send", task, { idempotencyKey: "ct-cancel", kind: "cancel", hop: 2 }),
    frame(3, "k_82115a8b749e631b38e654aa00000000", "muse", "orca", "done", cancel,
      { idempotencyKey: "auto-k_ed19", auto: "cancel", withdrawal: { v: 1, target: task, cancel } }),
    // Not withdrawals: a stamp on a send, and a done by a peer the target was not sent to.
    frame(4, "k_t2", "orca", "muse", "send", null),
    frame(5, "k_s5", "orca", "muse", "send", "k_t2", { withdrawal: { v: 1, target: "k_t2", cancel: "x" } }),
    frame(6, "k_d6", "human", "orca", "done", "k_t2", { withdrawal: { v: 1, target: "k_t2", cancel: "x" } }),
  ];
  writeFileSync(join(threads, "cancel-test-0730.jsonl"), frames.map((fr) => `${JSON.stringify(fr)}\n`).join(""));

  const bus = await f.start();
  assert.equal(bus.store.latest, 6);
  for (const after of [null, "0"]) {
    const muse = await f.connect(bus, "muse", after);
    const inbox: Letter[] = [];
    muse.onLetter((l) => inbox.push(l));
    assert.deepEqual(inbox.map((l) => l.seq), [2, 4, 5], "the withdrawn task (seq 1) is skipped");
  }
  const observer = await f.connect(bus, "*", null);
  const all: Letter[] = [];
  observer.onLetter((l) => all.push(l));
  assert.deepEqual(all.map((l) => l.seq), [2, 3, 4, 5, 6]);
  assert.equal(bus.store.get(task)?.seq, 1, "the withdrawn letter stays in the log and can still be replied to");
});

test("a corrupt log is refused at startup instead of renumbered", async (t) => {
  const f = fixture(t);
  const threads = join(f.baseDir, "threads");
  mkdirSync(threads, { recursive: true });
  const line = (seq: number, id = `m_${seq}`) => `${JSON.stringify({ id, ts: "", from: "human", to: "muse", thread: "x", replyTo: null, body: "", seq })}\n`;
  for (const [content, error] of [
    [line(1) + line(3), /not 1\.\.n/],
    [line(1) + line(2, "m_1"), /Duplicate stored letter ID/],
    [`${JSON.stringify({ id: "a", from: "h", to: "m", thread: "x", body: "" })}\n`, /has no seq/],
  ] as const) {
    writeFileSync(join(threads, "x.jsonl"), content);
    await assert.rejects(f.start(), error);
  }
});

test("a second kernel cannot write the same directory", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  await assert.rejects(f.start(), /Another botbus writer \(pid \d+\) holds/);
  await stored(bus, "human", letter());
  await bus.close();
  assert.equal((await f.start()).store.latest, 1);
});

const posixOnly = { skip: process.platform === "win32" ? "Unix sockets and kill -9" : false };

/** A process ID that existed and has exited (its socket, if any, left behind as after kill -9). */
function killedWriter(dir: string, socketPath?: string): Promise<number> {
  return new Promise((res, rej) => {
    const code = socketPath
      ? `require("net").createServer().listen(${JSON.stringify(socketPath)}, () => console.log("up"))`
      : `console.log("up")`;
    const child = spawn(process.execPath, ["-e", code], { cwd: dir, stdio: ["ignore", "pipe", "inherit"] });
    child.stdout.once("data", () => child.kill("SIGKILL"));
    child.once("error", rej);
    child.once("exit", () => res(child.pid!));
  });
}

function lockKernel(f: ReturnType<typeof fixture>, notes: string[]): BotBusKernel {
  return new BotBusKernel({ baseDir: f.baseDir, peerTokens: f.peerTokens, log: (m) => notes.push(m) });
}

test("serve clears a writer.lock and Unix socket left by a killed writer", posixOnly, async (t) => {
  const f = fixture(t);
  const sock = join(f.baseDir, "bus.sock");
  const pid = await killedWriter(f.baseDir, sock);
  writeFileSync(join(f.baseDir, "writer.lock"), `${pid}\n`);
  assert.equal(lstatSync(sock).isSocket(), true, "kill -9 leaves the socket file behind");
  const notes: string[] = [];
  const bus = lockKernel(f, notes);
  t.after(() => bus.close());
  const rival = lockKernel(f, []);
  t.after(() => rival.close());
  const [winner, loser] = await Promise.allSettled([bus.start(), rival.start()]);
  assert.equal(winner.status, "fulfilled");
  assert.equal(loser.status, "rejected");
  assert.equal(notes.length, 2);
  assert.match(notes[0], /removed stale socket .*bus\.sock/);
  assert.match(notes[1], new RegExp(`removed stale .*writer\\.lock left by pid ${pid}`));
  assert.match(readFileSync(join(f.baseDir, "writer.lock"), "utf8"), new RegExp(`^${process.pid}(?: |\\n)`));
  assert.equal(existsSync(join(f.baseDir, "writer.lock.break")), false);
  const client = await f.connect(bus, "muse", null);
  const arriving = next(client);
  await stored(bus, "human", letter());
  await arriving;
  await bus.close();
  assert.equal(existsSync(join(f.baseDir, "writer.lock")), false);
});

test("serve recognizes a reboot and a reused PID from Linux writer lock records",
  { skip: process.platform !== "linux" }, async (t) => {
    const f = fixture(t);
    const lock = join(f.baseDir, "writer.lock");
    const bootId = readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
    const otherBoot = bootId[0] === "0" ? `1${bootId.slice(1)}` : `0${bootId.slice(1)}`;
    const stat = readFileSync("/proc/self/stat", "utf8");
    const start = stat.slice(stat.lastIndexOf(")") + 1).trim().split(/\s+/)[19];
    const current = `${process.pid} ${bootId} ${start}\n`;
    writeFileSync(lock, current);
    await assert.rejects(lockKernel(f, []).start(), /Another botbus writer/);
    for (const record of [`${process.pid} ${otherBoot} ${start}\n`,
      `${process.pid} ${bootId} ${BigInt(start) + 1n}\n`]) {
      writeFileSync(lock, record);
      const bus = lockKernel(f, []);
      t.after(() => bus.close());
      await bus.start();
      assert.equal(readFileSync(lock, "utf8"), current);
      await bus.close();
    }
  });

test("stale recovery preserves replacement writer and break locks", posixOnly, async (t) => {
  const f = fixture(t);
  const lock = join(f.baseDir, "writer.lock");
  const sock = join(f.baseDir, "bus.sock");
  const pid = await killedWriter(f.baseDir, sock);
  writeFileSync(lock, `${pid}\n`);
  const bus = new BotBusKernel({
    baseDir: f.baseDir, peerTokens: f.peerTokens,
    log(message) {
      if (message.startsWith("removed stale socket")) {
        writeFileSync(lock, `${process.pid}\n`);
        writeFileSync(`${lock}.break`, "replacement\n");
      }
    },
  });
  t.after(() => bus.close());
  await assert.rejects(bus.start(), /Writer lock changed/);
  assert.equal(readFileSync(lock, "utf8"), `${process.pid}\n`);
  assert.equal(readFileSync(`${lock}.break`, "utf8"), "replacement\n");
});

test("serve refuses a lock held by a live process, including one it may not signal", async (t) => {
  const f = fixture(t);
  const lock = join(f.baseDir, "writer.lock");
  mkdirSync(f.baseDir, { recursive: true });
  // Our own PID is alive; PID 1 is alive and, unless we are root, answers EPERM.
  for (const pid of process.platform === "win32" ? [process.pid] : [process.pid, 1]) {
    writeFileSync(lock, `${pid}\n`);
    await assert.rejects(lockKernel(f, []).start(), new RegExp(`Another botbus writer \\(pid ${pid}\\) holds`));
    assert.equal(readFileSync(lock, "utf8"), `${pid}\n`, "a live lock is left alone");
  }
});

test("serve refuses a lock it cannot read as a PID instead of guessing", async (t) => {
  const f = fixture(t);
  mkdirSync(f.baseDir, { recursive: true });
  for (const content of ["", "garbage\n", "12 34\n", "-5\n", "4294967295\n"]) {
    writeFileSync(join(f.baseDir, "writer.lock"), content);
    await assert.rejects(lockKernel(f, []).start(), /does not hold a process ID/);
    assert.equal(readFileSync(join(f.baseDir, "writer.lock"), "utf8"), content);
  }
});

test("only one starter may clear a stale lock; a live listener on the socket is never unlinked", posixOnly, async (t) => {
  const f = fixture(t);
  const lock = join(f.baseDir, "writer.lock");
  const pid = await killedWriter(f.baseDir);
  writeFileSync(lock, `${pid}\n`);
  // Another starter holds the break lock: refuse rather than race it.
  writeFileSync(`${lock}.break`, "1\n");
  await assert.rejects(lockKernel(f, []).start(), /is clearing a stale lock/);
  assert.equal(readFileSync(lock, "utf8"), `${pid}\n`);
  rmSync(`${lock}.break`);

  // A process still listens on bus.sock without holding the lock: leave it and fail.
  const sock = join(f.baseDir, "bus.sock");
  const other = createServer();
  await new Promise<void>((res) => other.listen(sock, res));
  t.after(() => new Promise<void>((res) => other.close(() => res())));
  await assert.rejects(lockKernel(f, []).start(), /still accepting connections/);
  assert.equal(lstatSync(sock).isSocket(), true);
  assert.equal(readFileSync(lock, "utf8"), `${pid}\n`, "keep the stale lock so startup can retry recovery");
});

test("accept refuses oversized bodies, refs, and a full thread-file table", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const tooBig = await bus.post("human", letter({ body: "a".repeat(MAX_BODY_BYTES + 1) }));
  assert.equal(tooBig.status, "rejected");
  assert.match((tooBig as { error: string }).error, new RegExp(`body exceeds ${MAX_BODY_BYTES}`));
  const tooManyRefs = await bus.post("human", letter({ refs: Array.from({ length: MAX_REFS + 1 }, () => "r") }));
  assert.equal(tooManyRefs.status, "rejected");
  assert.match((tooManyRefs as { error: string }).error, new RegExp(`at most ${MAX_REFS} entries`));
  const longRef = await bus.post("human", letter({ refs: ["r".repeat(MAX_REF_BYTES + 1)] }));
  assert.equal(longRef.status, "rejected");
  assert.match((longRef as { error: string }).error, new RegExp(`at most ${MAX_REF_BYTES} bytes`));
  assert.equal((await bus.post("human", letter({ body: "ok", refs: Array.from({ length: MAX_REFS }, () => "r") }))).status, "stored");
  await bus.close();

  rmSync(join(f.baseDir, "threads"), { recursive: true, force: true });
  const threads = join(f.baseDir, "threads");
  mkdirSync(threads, { recursive: true });
  for (let seq = 1; seq <= MAX_THREAD_FILES; seq++) {
    writeFileSync(join(threads, `t${seq}.jsonl`),
      `${JSON.stringify({ id: `m_${seq}`, ts: "", from: "human", to: "muse", thread: `t${seq}`, replyTo: null, body: "", seq })}\n`);
  }
  const full = await f.start();
  const existing = await full.post("human", { to: "muse", thread: "t1", body: "still room in this thread" });
  assert.equal(existing.status, "stored");
  const fresh = await full.post("human", { to: "muse", thread: "new-thread", body: "no" });
  assert.equal(fresh.status, "rejected");
  assert.match((fresh as { error: string }).error, new RegExp(`${MAX_THREAD_FILES} thread files`));
  await full.close();
  writeFileSync(join(threads, `t${MAX_THREAD_FILES + 1}.jsonl`),
    `${JSON.stringify({ id: "m_overflow", ts: "", from: "human", to: "muse", thread: `t${MAX_THREAD_FILES + 1}`,
      replyTo: null, body: "", seq: MAX_THREAD_FILES + 1 })}\n`);
  await assert.rejects(f.start(), new RegExp(`More than ${MAX_THREAD_FILES} thread files`));
});

function connected(socket: ReturnType<typeof createConnection>): Promise<void> {
  return new Promise((res, rej) => {
    if (socket.destroyed) return rej(new Error("socket already destroyed"));
    if (socket.readyState === "open") return res();
    socket.once("connect", () => res());
    socket.once("error", rej);
  });
}

test("unauthenticated line length and connection count are hard limits; first line is not enqueued", async (t) => {
  const f = fixture(t);
  const notes: string[] = [];
  const bus = new BotBusKernel({ baseDir: f.baseDir, peerTokens: f.peerTokens, log: (m) => notes.push(m) });
  await bus.start();

  const oversized = createConnection(bus.endpoint);
  t.after(() => oversized.destroy());
  const closed = new Promise<void>((res) => oversized.once("close", () => res()));
  oversized.on("error", () => {});
  oversized.on("data", () => {});
  await connected(oversized);
  const posted = bus.post("human", letter({ thread: "live", body: "during-oversize" }));
  oversized.write(`${"x".repeat(UNAUTH_MAX_LINE_BYTES + 1)}\n`);
  await closed;
  const storedLetter = await posted;
  assert.equal(storedLetter.status, "stored", storedLetter.status === "rejected" ? storedLetter.error : "");
  assert.match(notes.join("\n"), /unauthenticated connection: line exceeds/);

  const sockets: ReturnType<typeof createConnection>[] = [];
  let extra: ReturnType<typeof createConnection> | undefined;
  try {
    for (let i = 0; i < MAX_CONNECTIONS; i++) {
      const s = createConnection(bus.endpoint);
      s.on("error", () => {});
      s.on("data", () => {});
      sockets.push(s);
      await connected(s);
    }
    extra = createConnection(bus.endpoint);
    extra.on("error", () => {});
    extra.on("data", () => {});
    const extraClosed = new Promise<void>((res) => extra!.once("close", () => res()));
    await extraClosed;
    assert.match(notes.join("\n"), new RegExp(`already ${MAX_CONNECTIONS} open`));
    const freed = new Promise<void>((res) => sockets[0]!.once("close", res));
    sockets[0]!.destroy();
    await freed;
    const muse = await BotBusClient.connect("muse", bus.endpoint, { token: f.peerTokens.muse });
    try {
      assert.equal((await muse.send(letter({ to: "orca", thread: "after-full", body: "ok" }))).status, "stored");
    } finally {
      muse.close();
    }
  } finally {
    extra?.destroy();
    for (const s of sockets) s.destroy();
    await bus.close();
  }
});

test("authenticated lines over the limit are destroyed; a legal send still fits", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const muse = await f.connect(bus, "muse");
  assert.equal((await muse.send(letter({ body: "x".repeat(3000) }))).status, "stored");
  const raw = createConnection(bus.endpoint);
  t.after(() => raw.destroy());
  raw.on("error", () => {});
  const ready = new Promise<void>((res) => {
    raw.on("data", (chunk: Buffer) => {
      if (chunk.toString().includes('"type":"ready"')) res();
    });
  });
  const closed = new Promise<void>((res) => raw.once("close", () => res()));
  await connected(raw);
  raw.write(`${JSON.stringify({ type: "hello", peer: "orca", token: f.peerTokens.orca })}\n`);
  await ready;
  raw.write(`${"x".repeat(AUTH_MAX_LINE_BYTES + 1)}\n`);
  await closed;
});

test("hello records last-hello without the token and does not hold enqueue across replay", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  await stored(bus, "human", letter({ thread: "backlog", body: "1" }));
  await stored(bus, "human", letter({ thread: "backlog", body: "2" }));
  const connecting = f.connect(bus, "muse", null);
  const concurrent = stored(bus, "human", letter({ thread: "live", body: "3" }));
  const [muse, live] = await Promise.all([connecting, concurrent]);
  assert.equal(live.body, "3");
  const seen: string[] = [];
  muse.onLetter((l) => seen.push(l.body));
  if (!seen.includes("3")) seen.push((await next(muse, (l) => l.body === "3")).body);
  assert.ok(seen.includes("1") && seen.includes("2") && seen.includes("3"));
  const path = lastHelloPath(f.baseDir, "muse");
  const recorded = JSON.parse(readFileSync(path, "utf8")) as { ts: string; after: string | null };
  assert.equal(recorded.after, null);
  assert.equal(typeof recorded.ts, "string");
  assert.match(recorded.ts, /^\d{4}-\d{2}-\d{2}T/);
  const text = readFileSync(path, "utf8");
  for (const token of Object.values(f.peerTokens)) assert.equal(text.includes(token), false);
  if (process.platform !== "win32") assert.equal(statSync(path).mode & 0o777, 0o600);
  const sender = await f.connect(bus, "orca");
  const sendOnly = JSON.parse(readFileSync(lastHelloPath(f.baseDir, "orca"), "utf8"));
  assert.equal(sendOnly.after, null);
  assert.equal(sender.replayed, 0);
});

test("serve refuses a data directory that is not chmod 0700", posixOnly, async (t) => {
  const f = fixture(t);
  chmodSync(f.baseDir, 0o755);
  await assert.rejects(f.start(), /must be chmod 0700/);
  chmodSync(f.baseDir, 0o700);
  const bus = await f.start();
  assert.equal((await bus.post("human", letter())).status, "stored");
});

test("unauthenticated sockets are dropped after UNAUTH_TIMEOUT_MS", { timeout: 10_000 }, async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const raw = createConnection(bus.endpoint);
  t.after(() => raw.destroy());
  const closed = new Promise<void>((res) => raw.once("close", () => res()));
  raw.on("error", () => {});
  const started = Date.now();
  await connected(raw);
  await closed;
  const elapsed = Date.now() - started;
  assert.ok(elapsed >= UNAUTH_TIMEOUT_MS - 200, `closed too fast (${elapsed}ms)`);
  assert.ok(elapsed < UNAUTH_TIMEOUT_MS + 2000, `closed too slowly (${elapsed}ms)`);
});

test("explicit heartbeat honors the configured timeout and ignores successful connection logs", async (t) => {
  const ttl = HEARTBEAT_TTL_MS * 2;
  const f = fixture(t, undefined, ttl);
  let now = 1_000;
  t.mock.method(performance, "now", () => now);
  let bus = await f.start();
  const muse = await f.connect(bus, "muse", null);
  const human = await f.connect(bus, "human");
  const observer = await f.connect(bus, "*");
  await assert.rejects(observer.members(), /observer/);
  await assert.rejects(observer.heartbeat(), /observer/);
  const unseen = (id: string) => ({ id, state: "unknown", lastHeartbeatAt: null });
  assert.ok(existsSync(lastHelloPath(f.baseDir, "muse")));
  assert.deepEqual(await human.members(), ["human", "jarvis", "muse", "orca"].map(unseen));
  const ts = await muse.heartbeat();
  assert.equal(new Date(ts).toISOString(), ts);
  assert.deepEqual((await human.members())[2], { id: "muse", state: "active", lastHeartbeatAt: ts });
  now += ttl - 1;
  assert.equal((await human.members())[2].state, "active");
  now++;
  assert.deepEqual((await human.members())[2], { id: "muse", state: "stale", lastHeartbeatAt: ts });
  await muse.heartbeat();
  assert.equal((await human.members())[2].state, "active");
  await bus.close();
  delete f.peerTokens.jarvis;
  bus = await f.start();
  const restarted = await f.connect(bus, "human");
  assert.deepEqual(await restarted.members(), ["human", "muse", "orca"].map(unseen));
});

test("message status is participant-only, resolves replies independently, and survives a torn ACK tail", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const first = await stored(bus, "human", letter({ to: "muse", thread: "status" }));
  const second = await stored(bus, "human", letter({ to: "muse", thread: "status" }));
  const sender = await f.connect(bus, "human");
  const recipient = await f.connect(bus, "muse", null);
  const unrelated = await f.connect(bus, "orca");
  const observer = await f.connect(bus, "*");
  const state = { id: first.id, stored: true, acknowledged: null, replied: false };
  assert.equal(recipient.replayed, 2);
  assert.deepEqual(await sender.messageStatus(first.id), state);
  assert.equal(await unrelated.messageStatus(first.id), null);
  assert.equal(await observer.messageStatus(first.id), null);
  assert.equal(await sender.confirm(String(first.seq)), false);
  assert.equal(await unrelated.confirm(String(first.seq)), false);
  await stored(bus, "orca", letter({ to: "human", thread: first.thread, replyTo: first.id }));
  assert.deepEqual(await sender.messageStatus(first.id), state);
  await stored(bus, "muse", letter({ to: "human", thread: first.thread, replyTo: first.id }));
  assert.deepEqual(await recipient.messageStatus(first.id), { ...state, replied: true });
  assert.equal(await recipient.confirm(String(first.seq)), true);
  assert.equal(await recipient.confirm(String(first.seq)), true);
  const journal = join(f.baseDir, "acks.jsonl");
  assert.equal(readFileSync(journal, "utf8").split("\n").filter(Boolean).length, 1);
  await bus.close();
  appendFileSync(journal, '["torn');
  bus = await f.start();
  const query = await f.connect(bus, "human");
  const reader = await f.connect(bus, "muse");
  assert.deepEqual(await query.messageStatus(first.id), { ...state, replied: true, acknowledged: true });
  assert.equal((await query.messageStatus(second.id))?.acknowledged, null);
  assert.equal(await reader.confirm(String(second.seq)), true);
  await bus.close();
  bus = await f.start();
  const again = await f.connect(bus, "human");
  assert.equal((await again.messageStatus(second.id))?.acknowledged, true);
});

test("optional progress comes from the recipient and the latest report survives restart", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const msg = await stored(bus, "human", letter({ to: "muse", thread: "long-work" }));
  const from = await f.connect(bus, "human");
  const to = await f.connect(bus, "muse");
  const unrelated = await f.connect(bus, "orca");
  const observer = await f.connect(bus, "*");
  assert.equal((await from.messageStatus(msg.id))?.progress, undefined);
  assert.equal(await from.reportProgress(msg.id, { note: "sender cannot report" }), null);
  assert.equal(await unrelated.reportProgress(msg.id, { note: "unrelated peer" }), null);
  assert.equal(await observer.reportProgress(msg.id, { note: "observer" }), null);
  await assert.rejects(to.reportProgress(msg.id, { note: "  " }), /needs a note/);
  await assert.rejects(to.reportProgress(msg.id, { note: "汉".repeat(350) }), /1024 bytes/);
  const first = await to.reportProgress(msg.id, { note: "Started", percent: 0 });
  assert.equal(first?.percent, 0);
  const latest = await to.reportProgress(msg.id, { note: "  Still verifying  " });
  assert.equal(latest?.note, "Still verifying");
  assert.equal(latest?.percent, undefined);
  assert.equal(await unrelated.messageStatus(msg.id), null);
  assert.deepEqual(await from.messageStatus(msg.id), {
    id: msg.id, stored: true, acknowledged: null, replied: false, progress: latest,
  });
  await bus.close();
  bus = await f.start();
  const restarted = await f.connect(bus, "human");
  assert.deepEqual((await restarted.messageStatus(msg.id))?.progress, latest);
  assert.equal((await restarted.messageStatus(msg.id))?.acknowledged, null);
});

test("snapshot replay bounds frames at the daemon and doesn't subscribe to live arrivals", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const letters: Letter[] = [];
  for (let n = 0; n < 5; n++) {
    await stored(bus, "human", { to: "orca", thread: "other", body: "sequence gap" });
    letters.push(await stored(bus, "human", { to: "muse", thread: "page", body: "message " + n }));
  }
  const frames: Letter[] = [];
  const options = { token: f.peerTokens.muse, replayLimit: 2 };
  const first = await BotBusClient.connect("muse", bus.endpoint, { ...options, after: null, onLetter: x => frames.push(x) });
  t.after(() => first.close());
  assert.equal(first.replayed, 2);
  assert.equal(first.replayHasMore, true);
  assert.deepEqual(frames.map(x => x.seq), letters.slice(0, 2).map(x => x.seq));
  letters.push(await stored(bus, "human", { to: "muse", thread: "page", body: "new after snapshot" }));
  await first.members(); // A response on the same socket orders any preceding frames.
  assert.equal(frames.length, 2);

  const tail = await BotBusClient.connect("muse", bus.endpoint, {
    ...options, after: String(letters[3].seq), onLetter: x => frames.push(x),
  });
  t.after(() => tail.close());
  assert.equal(tail.replayed, 2);
  assert.equal(tail.replayHasMore, false);
  assert.deepEqual(frames.slice(2).map(x => x.seq), letters.slice(4).map(x => x.seq));
  await assert.rejects(BotBusClient.connect("muse", bus.endpoint, { ...options, replayLimit: 101, after: null }), /replayLimit/);
  await assert.rejects(BotBusClient.connect("muse", bus.endpoint, options), /replayLimit/);
});

test("archiving refuses unconfirmed mail and preserves sequence, status, and idempotency across restarts", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const oldInput = { to: "muse", thread: "old", body: "archive me", key: "original" };
  const old = await stored(bus, "human", oldInput);
  const pending = await stored(bus, "human", { to: "muse", thread: "pending", body: "keep" });
  const recipient = await f.connect(bus, "muse");
  assert.equal(await recipient.confirm(String(old.seq)), true);
  const dir = f.baseDir;
  const operator = () => new BotBusKernel({ baseDir: dir, peerTokens: f.peerTokens });
  await assert.rejects(operator().moveThreadOffline("old"), /Another botbus writer/);
  await bus.close();
  await assert.rejects(operator().moveThreadOffline("pending"), /without recorded recipient confirmation/);
  await operator().moveThreadOffline("old");
  assert.equal(existsSync(join(dir, "threads", "old.jsonl")), false);
  assert.equal(existsSync(join(dir, "archive", "old.jsonl")), true);

  bus = await f.start();
  assert.equal(bus.store.threadCount, 1);
  assert.equal(bus.store.latest, pending.seq);
  assert.equal(bus.store.get(old.id)?.seq, old.seq);
  assert.deepEqual(bus.store.after(null, "muse").map(x => x.id), [pending.id]);
  assert.deepEqual(bus.store.after(String(old.seq), "muse").map(x => x.id), [pending.id]);
  assert.equal(bus.store.messageStatus("human", old.id)?.acknowledged, true);
  assert.equal((await bus.post("human", oldInput)).status, "duplicate");
  assert.equal((await bus.post("human", { ...oldInput, key: "another" })).status, "rejected");
  const fresh = await stored(bus, "human", { to: "muse", thread: "fresh", body: "new" });
  assert.equal(fresh.seq, pending.seq + 1);
  await bus.close();

  await operator().moveThreadOffline("old", true);
  bus = await f.start();
  assert.equal(bus.store.threadCount, 3);
  assert.deepEqual(bus.store.after(String(old.seq), "muse").map(x => x.id), [pending.id, fresh.id]);
});
test("pending edits persist across restart and never rewrite the sequence or letter log", async (t) => {
  const f = fixture(t);
  let bus = await f.start();
  const a = await stored(bus, "human", letter({ body: "first", key: "first" }));
  const b = await stored(bus, "human", letter({ body: "second" }));
  const c = await stored(bus, "orca", letter({ body: "other sender" }));
  const cross = await stored(bus, "human", letter({ to: "jarvis", body: "other recipient" }));
  const log = join(f.baseDir, "threads", "work.jsonl");
  const original = readFileSync(log, "utf8");
  const sender = await f.connect(bus, "human");
  const recipient = await f.connect(bus, "muse");
  assert.equal(await recipient.controlPending({ id: a.id }), "not_found");
  assert.equal(await sender.controlPending({ letters: [{ id: a.id, rank: -2 }, { id: c.id, rank: -3 }] }), "not_found");
  assert.equal(await sender.controlPending({ letters: [{ id: a.id, rank: -2 }, { id: cross.id, rank: -3 }] }), "mixed_recipients");
  assert.equal((await sender.messageStatus(a.id))?.queueRank, undefined);
  assert.equal(await sender.controlPending({ letters: [{ id: b.id, rank: -1 }] }), "ok");
  assert.equal(await sender.controlPending({ id: a.id }), "ok");
  assert.equal(await sender.controlPending({ id: a.id }), "ok");
  assert.equal(await recipient.confirm(String(a.seq)), false);
  assert.equal(readFileSync(log, "utf8"), original);
  assert.equal((await sender.send(letter({ body: "first", key: "first" }))).status, "duplicate");
  sender.close();
  recipient.close();
  await bus.close();

  // A partial control record cannot apply part of a batch or undo a tombstone.
  appendFileSync(join(f.baseDir, "acks.jsonl"), '\n["pending-order", [');
  bus = await f.start();
  assert.deepEqual(bus.store.after(null, "muse").map(l => l.id), [b.id, c.id]);
  assert.deepEqual(bus.store.pendingPage(null, "muse", 1).inbox.map(l => l.id), [b.id]);
  assert.equal(bus.store.pendingPage(null, "muse", 1).hasMore, true);
  assert.equal(bus.store.messageStatus("human", a.id)?.revoked, true);
  assert.equal(bus.store.messageStatus("muse", b.id)?.queueRank, -1);
  const reader = await f.connect(bus, "muse");
  assert.equal(await reader.confirm(String(b.seq)), true);
  assert.equal(bus.store.revoke("human", b.id), "not_pending");
  const replacement = await stored(bus, "human", letter({ body: "edited", key: "edited" }));
  assert.ok(replacement.seq > cross.seq);
  assert.notEqual(replacement.id, a.id);
});

test("native pending CLI reorders only pending mail and leaves the CLI cursor untouched", async (t) => {
  const f = fixture(t);
  const bus = await f.start();
  const a = await stored(bus, "human", letter({ body: "first" }));
  const b = await stored(bus, "human", letter({ body: "second" }));
  const cli = (peer: string, args: string[]) => new Promise<string>((resolve, reject) => {
    const p = spawn(process.execPath, ["botbus.ts", ...args], {
      env: { ...process.env, BOTBUS_HOME: f.baseDir, BOTBUS_ENDPOINT: bus.endpoint,
        BOTBUS_PEER: peer, BOTBUS_TOKEN: f.peerTokens[peer], BOTBUS_TOKEN_FILE: "" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let out = "", err = "";
    p.stdout.on("data", x => out += x);
    p.stderr.on("data", x => err += x);
    p.on("error", reject);
    p.on("close", code => code === 0 ? resolve(out) : reject(new Error(err)));
  });
  assert.deepEqual(JSON.parse(await cli("human", ["reorder", b.id + "=-1"])), { reordered: true });
  const page = JSON.parse(await cli("muse", ["pending", "--limit", "1"]));
  assert.deepEqual(page.letters.map((l: Letter) => l.id), [b.id]);
  assert.equal(page.hasMore, true);
  await cli("muse", ["confirm", String(b.seq)]);
  assert.deepEqual(JSON.parse(await cli("muse", ["pending"])).letters.map((l: Letter) => l.id), [a.id]);
  assert.deepEqual(JSON.parse(await cli("human", ["revoke", a.id])), { revoked: true });
  assert.equal(existsSync(join(f.baseDir, "cursors", "muse.cursor")), false);
});
