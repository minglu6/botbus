import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createConnection, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  BotBusClient, BotBusKernel, DEFAULT_QUIET_KINDS, advanceCursorFile, checkQuietKind, consumeFrames, createFrame,
  formatOrcaDelivery, frameCursor, orcaCliDeliver, OrcaChatGoneError, peerSend, readCursorFile, runOrcaBridge,
  startForwarder,
  type Frame, type OrcaDeliverTarget, type OrcaDelivery, type PeerConfig,
} from "./botbus.ts";

const SCRIPT = join(import.meta.dirname, "botbus.ts");
const posixOnly = { skip: process.platform === "win32" ? "POSIX file modes and shell scripts" : false };

async function freePort(): Promise<number> {
  const srv = createServer();
  await new Promise<void>((res) => srv.listen(0, "127.0.0.1", res));
  const port = (srv.address() as { port: number }).port;
  await new Promise<void>((res) => srv.close(() => res()));
  return port;
}

async function fixture(t: TestContext) {
  // Short base path: Unix socket paths are limited to ~104 bytes.
  const baseDir = mkdtempSync(join(tmpdir(), "bbp-"));
  const peerTokens: Record<string, string> = {};
  for (const peer of ["human", "orca", "muse"]) peerTokens[peer] = randomBytes(32).toString("hex");
  const tokenFile = join(baseDir, "muse.token");
  writeFileSync(tokenFile, `${peerTokens.muse}\n`, { mode: 0o600 });
  const peersFile = join(baseDir, "peers.json");
  writeFileSync(peersFile, JSON.stringify(peerTokens), { mode: 0o600 });
  const port = await freePort();
  const tcp = `tcp://127.0.0.1:${port}`;
  const bus = new BotBusKernel({ baseDir, peerTokens, extraEndpoints: [tcp] });
  await bus.start();
  t.after(async () => {
    try { await bus.close(); } finally { rmSync(baseDir, { recursive: true, force: true }); }
  });
  const config = (peer: string, endpoint = tcp): PeerConfig =>
    ({ peer, endpoint, token: peerTokens[peer], home: baseDir });
  return { baseDir, bus, tcp, port, peerTokens, tokenFile, peersFile, config };
}

function run(args: string[], env: Record<string, string>, stdin = ""): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((res, rej) => {
    const child = spawn(process.execPath, [SCRIPT, ...args], {
      env: { PATH: process.env.PATH ?? "", HOME: process.env.HOME ?? "", ...env },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.once("error", rej);
    child.once("close", (code) => res({ code: code ?? -1, stdout, stderr }));
    child.stdin.end(stdin);
  });
}

function lines(text: string): Frame[] {
  return text.split("\n").filter(Boolean).map((line) => JSON.parse(line) as Frame);
}

test("kernel listens on every endpoint; submit reports committed, held, not_appended and rejected", async (t) => {
  const f = await fixture(t);
  const viaTcp = await BotBusClient.connect("orca", f.tcp, { token: f.peerTokens.orca });
  t.after(() => viaTcp.close());
  const viaSocket = await BotBusClient.connect("human", f.bus.endpoint, { token: f.peerTokens.human });
  t.after(() => viaSocket.close());

  const root = createFrame({ from: "human", to: "orca", op: "send", thread: "w", body: "root" });
  assert.deepEqual(await viaSocket.submit(root), { status: "committed", id: root.id, seq: "1", op: "send", to: "orca" });

  const risky = createFrame({ from: "orca", to: "muse", op: "send", thread: "w", parent: root.id, meta: { risk: "high" } });
  const held = await viaTcp.submit(risky);
  assert.equal(held.status, "held");
  assert.equal(held.op, "ask");
  assert.equal(held.to, "human");

  const keyed = createFrame({ from: "orca", to: "human", op: "send", thread: "w", meta: { idempotencyKey: "k" } });
  assert.equal((await viaTcp.submit(keyed)).status, "committed");
  const sameKey = createFrame({ from: "orca", to: "human", op: "send", thread: "w", meta: { idempotencyKey: "k" } });
  assert.equal((await viaTcp.submit(sameKey)).status, "not_appended");
  assert.equal((await viaTcp.submit(keyed)).status, "committed", "a retry with the same ID reports the stored frame");

  const bad = createFrame({ from: "orca", to: "human", op: "done", thread: "w", parent: "missing" });
  const rejected = await viaTcp.submit(bad);
  assert.equal(rejected.status, "rejected");
  assert.match(rejected.error ?? "", /parent does not exist/);

  // The barrier only reports this peer's own frames.
  const { frames } = await viaTcp.barrier([root.id, keyed.id]);
  assert.equal(frames[root.id], null);
  assert.equal(frames[keyed.id]?.op, "send");
  // A replaying sync on an authenticated connection is still refused.
  const err = viaTcp.submit(createFrame({ from: "orca", to: "*", op: "sync", meta: { cursor: null } }));
  assert.equal((await err).status, "rejected");
});

test("CLI send/pull/ack over loopback TCP with a token file; the token is never printed", posixOnly, async (t) => {
  const f = await fixture(t);
  const human = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "human", BOTBUS_TOKEN_FILE: f.peersFile };
  const muse = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "muse", BOTBUS_ENDPOINT: f.tcp, BOTBUS_TOKEN_FILE: f.tokenFile };

  const sent = await run(["send", "--to", "muse", "--thread", "t1", "--body-file", "-"], human, "check CI\n");
  assert.equal(sent.code, 0, sent.stderr);
  const sentResult = JSON.parse(sent.stdout);
  assert.equal(sentResult.status, "committed");

  const peek = await run(["pull", "--once", "--no-advance"], muse);
  assert.equal(peek.code, 0, peek.stderr);
  const [task] = lines(peek.stdout);
  assert.equal(task.id, sentResult.id);
  assert.equal(task.body, "check CI\n");
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "muse.cursor")), null);

  const reply = ["send", "--op", "done", "--to", "human", "--thread", "t1", "--parent", task.id,
    "--idempotency-key", `reply-${task.id}`, "--body", "green"];
  const first = await run(reply, muse);
  const retry = await run(reply, muse);
  assert.equal(first.code, 0, first.stderr);
  assert.deepEqual(JSON.parse(retry.stdout), JSON.parse(first.stdout));
  assert.equal(f.bus.dag.readThread("t1").length, 2, "the retried reply is stored once");

  assert.equal((await run(["ack", frameCursor(task)], muse)).code, 0);
  const again = await run(["pull", "--once"], muse);
  assert.equal(again.stdout, "");

  const rejected = await run(["send", "--op", "done", "--to", "human", "--thread", "t1", "--parent", "nope", "--body", "x"], muse);
  assert.equal(rejected.code, 1);
  assert.equal(JSON.parse(rejected.stdout).status, "rejected");

  const onArgv = await run(["send", "--to", "human", "--body", "x", `--token=${f.peerTokens.muse}`], muse);
  assert.equal(onArgv.code, 1);
  assert.match(onArgv.stderr, /never accepted on the command line/);

  chmodSync(f.tokenFile, 0o644);
  const loose = await run(["pull", "--once"], muse);
  assert.equal(loose.code, 1);
  assert.match(loose.stderr, /chmod 600/);
  chmodSync(f.tokenFile, 0o600);

  const badToken = await run(["pull", "--once"], { ...muse, BOTBUS_TOKEN_FILE: "", BOTBUS_TOKEN: "x".repeat(64) });
  assert.equal(badToken.code, 1);
  assert.match(badToken.stderr, /authentication failed/);

  for (const out of [sent, peek, first, retry, again, rejected, onArgv, loose, badToken]) {
    for (const token of Object.values(f.peerTokens)) {
      assert.equal(out.stdout.includes(token) || out.stderr.includes(token), false, "token leaked to output");
    }
  }
});

test("pull --exec checkpoints only frames whose handler succeeded", posixOnly, async (t) => {
  const f = await fixture(t);
  const ids: string[] = [];
  for (const body of ["one", "two", "three"]) {
    const frame = createFrame({ from: "human", to: "muse", op: "send", thread: "x", body });
    ids.push(frame.id);
    await f.bus.ingest(frame);
  }
  const env = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "muse", BOTBUS_ENDPOINT: f.tcp, BOTBUS_TOKEN_FILE: f.tokenFile };
  const seen = join(f.baseDir, "seen.txt");
  // Fails on "two": "one" is checkpointed, "two" and "three" wait for the next run.
  const handler = `read line; echo "$BOTBUS_FRAME_ID" >> ${seen}; case "$line" in *'"two"'*) exit 3;; esac`;
  const failed = await run(["pull", "--once", "--exec", handler], env);
  assert.equal(failed.code, 1);
  assert.match(failed.stderr, /handler exited with 3/);
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "muse.cursor")), "1");
  const ok = await run(["pull", "--once", "--exec", `cat > /dev/null; echo "$BOTBUS_FRAME_ID" >> ${seen}`], env);
  assert.equal(ok.code, 0, ok.stderr);
  assert.deepEqual(readFileSync(seen, "utf8").trim().split("\n"), [ids[0], ids[1], ids[1], ids[2]]);
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "muse.cursor")), "3");
});

test("consumeFrames reconnects after a drop and resumes from the checkpoint", async (t) => {
  const f = await fixture(t);
  const cursorFile = join(f.baseDir, "c", "orca.cursor");
  const got: string[] = [];
  const controller = new AbortController();
  let failOnce = true;
  const second = Promise.withResolvers<void>();
  const running = consumeFrames({
    config: f.config("orca"), cursorFile, signal: controller.signal, retryDelayMs: 20,
    async handle(frame) {
      if (frame.body === "b" && failOnce) { failOnce = false; throw new Error("transient"); }
      got.push(frame.body);
      if (got.length === 3) second.resolve();
    },
  });
  await f.bus.ingest(createFrame({ from: "human", to: "orca", op: "send", thread: "r", body: "a" }));
  await f.bus.ingest(createFrame({ from: "human", to: "orca", op: "send", thread: "r", body: "b" }));
  await f.bus.ingest(createFrame({ from: "human", to: "orca", op: "send", thread: "r", body: "c" }));
  await second.promise;
  controller.abort();
  await running;
  assert.deepEqual(got, ["a", "b", "c"]);
  assert.equal(readCursorFile(cursorFile), "3");
  advanceCursorFile(cursorFile, "2");
  assert.equal(readCursorFile(cursorFile), "3", "the cursor never moves backward");
});

function delivered(): { deliver: (d: OrcaDelivery) => Promise<void>; calls: OrcaDelivery[]; failNext: number } {
  const state = {
    calls: [] as OrcaDelivery[],
    failNext: 0,
    async deliver(d: OrcaDelivery) {
      if (state.failNext > 0) { state.failNext -= 1; throw new Error("orca unavailable"); }
      state.calls.push(d);
    },
  };
  return state;
}

test("orca-bridge delivers send/ask as handoffs and done as status, after which it checkpoints", async (t) => {
  const f = await fixture(t);
  const task = createFrame({ from: "muse", to: "orca", op: "send", thread: "m1", body: "Review PR #7\nDetails..." });
  await f.bus.ingest(task);
  const question = createFrame({ from: "muse", to: "orca", op: "ask", thread: "m1", parent: task.id, body: "Which branch?" });
  await f.bus.ingest(question);
  const mine = createFrame({ from: "orca", to: "muse", op: "send", thread: "m2", body: "Summarise the doc" });
  await f.bus.ingest(mine);
  await f.bus.ingest(createFrame({ from: "muse", to: "orca", op: "done", thread: "m2", parent: mine.id, body: "Summary: ok" }));

  const orca = delivered();
  orca.failNext = 1;
  const cursorFile = join(f.baseDir, "cursors", "bridge.cursor");
  const dedupeFile = join(f.baseDir, "cursors", "bridge.delivered");
  const opts = {
    config: { ...f.config("orca"), tokenFile: "/secure/orca.token" }, deliver: orca.deliver, cursorFile, dedupeFile,
    once: true, replyHint: { script: "/opt/botbus/botbus.ts" },
  };
  await assert.rejects(runOrcaBridge(opts), /orca unavailable/);
  assert.equal(readCursorFile(cursorFile), null, "a failed delivery is not checkpointed");

  await runOrcaBridge(opts);
  assert.deepEqual(orca.calls.map((d) => [d.type, d.frame.id]), [
    ["handoff", task.id], ["handoff", question.id], ["status", orca.calls[2].frame.id],
  ]);
  const [handoff, ask, status] = orca.calls;
  assert.match(handoff.subject, /^botbus send from muse \[m1\]: Review PR #7$/);
  assert.match(handoff.body, /Review PR #7\nDetails\.\.\./);
  assert.match(handoff.body, new RegExp(`--op done --to muse --thread m1 --parent ${task.id} --idempotency-key reply-${task.id}`));
  assert.match(handoff.body, /BOTBUS_PEER=orca BOTBUS_ENDPOINT=tcp:\/\/127\.0\.0\.1:\d+ BOTBUS_TOKEN_FILE=\/secure\/orca\.token/);
  assert.match(handoff.body, /node \/opt\/botbus\/botbus\.ts send/);
  assert.match(ask.body, new RegExp(`--op send --to muse --thread m1 --parent ${question.id}`));
  assert.doesNotMatch(status.body, /How to reply|--parent/);
  for (const d of orca.calls) assert.equal(d.body.includes(f.peerTokens.orca), false);
  assert.equal(readCursorFile(cursorFile), "4");
  assert.deepEqual(readFileSync(dedupeFile, "utf8").trim().split("\n"), orca.calls.map((d) => d.frame.id));

  // Crash after delivery but before checkpoint: the dedupe log prevents a second post.
  writeFileSync(cursorFile, "0\n");
  await runOrcaBridge(opts);
  assert.equal(orca.calls.length, 3);
  assert.equal(readCursorFile(cursorFile), "4");
});

test("formatOrcaDelivery quotes peer-controlled IDs for the shell", () => {
  const frame = createFrame({ id: "x'; rm -rf ~; '", from: "muse", to: "orca", op: "send", thread: "t", body: "hi" });
  const { body } = formatOrcaDelivery({ ...frame, meta: { seq: 1 } }, { script: "/b.ts", endpoint: "/s", peer: "orca" });
  assert.match(body, /--parent 'x'\\''; rm -rf ~; '\\'''/);
  assert.match(body, /<path to the orca token file>/);
});

test("orcaCliDeliver runs orca orchestration send with the body on stdin and fails on a non-zero exit", posixOnly, async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "bbo-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const fake = join(dir, "orca");
  writeFileSync(fake, `#!/bin/sh
printf '%s\\n' "$@" > "${dir}/args"
cat > "${dir}/stdin"
if [ -n "$FAIL_ORCA" ]; then echo '{"ok":false,"error":{"code":"x"}}'; echo "error: no_active_sender_terminal" >&2; exit 1; fi
echo '{"ok":true,"result":{"messageId":"msg_1"}}'
`, { mode: 0o700 });
  const frame = createFrame({ from: "muse", to: "orca", op: "send", thread: "t", body: "hi" });
  const deliver = orcaCliDeliver({ bin: fake, bot: "Blitzcrank", from: "term_abc" });
  await deliver({ type: "handoff", subject: "S", body: "BODY", frame });
  assert.deepEqual(readFileSync(join(dir, "args"), "utf8").trim().split("\n"), [
    "orchestration", "send", "--to", "bot:Blitzcrank", "--type", "handoff", "--subject", "S",
    "--body-file", "-", "--json", "--chat", "new", "--full", "--from", "term_abc",
  ]);
  assert.equal(readFileSync(join(dir, "stdin"), "utf8"), "BODY");
  await deliver({ type: "status", subject: "S", body: "B", frame });
  assert.equal(readFileSync(join(dir, "args"), "utf8").includes("--chat"), false, "status goes to Home Chat");
  process.env.FAIL_ORCA = "1";
  try {
    await assert.rejects(deliver({ type: "handoff", subject: "S", body: "B", frame }), /no_active_sender_terminal/);
  } finally {
    delete process.env.FAIL_ORCA;
  }
});

test("orca-bridge CLI refuses to start without a sender terminal for orca", posixOnly, async (t) => {
  const f = await fixture(t);
  const out = await run(["orca-bridge", "--bot", "Blitzcrank", "--once"], {
    BOTBUS_HOME: f.baseDir, BOTBUS_TOKEN_FILE: f.peersFile,
  });
  assert.equal(out.code, 1);
  assert.match(out.stderr, /sender terminal/);
});

async function roundTripThrough(port: number, f: Awaited<ReturnType<typeof fixture>>): Promise<void> {
  await f.bus.ingest(createFrame({ from: "human", to: "muse", op: "send", thread: "fw", body: "via tunnel" }));
  const got: string[] = [];
  await consumeFrames({
    config: f.config("muse", `tcp://127.0.0.1:${port}`), cursorFile: join(f.baseDir, `fw-${port}.cursor`),
    once: true, async handle(frame) { got.push(frame.body); },
  });
  assert.deepEqual(got.slice(-1), ["via tunnel"]);
  const result = await peerSend(f.config("muse", `tcp://127.0.0.1:${port}`), { to: "human", thread: "fw", body: "ack" });
  assert.equal(result.status, "committed");
}

test("forward relays a loopback port through `tailscale nc`", posixOnly, async (t) => {
  const f = await fixture(t);
  const dir = mkdtempSync(join(tmpdir(), "bbf-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  // Stand-in for `tailscale [--socket=S] nc <host> <port>`: pipes stdio to the bus port.
  const relay = join(dir, "relay.mjs");
  writeFileSync(relay, `import { createConnection } from "node:net";
import { writeFileSync } from "node:fs";
writeFileSync(${JSON.stringify(join(dir, "argv"))}, JSON.stringify(process.argv.slice(2)));
const s = createConnection(${f.port}, "127.0.0.1");
process.stdin.pipe(s); s.pipe(process.stdout); s.on("close", () => process.exit(0));
`);
  const fake = join(dir, "tailscale");
  writeFileSync(fake, `#!/bin/sh\nexec "${process.execPath}" "${relay}" "$@"\n`, { mode: 0o700 });
  const fw = await startForwarder({
    listen: "127.0.0.1:0", target: "100.97.30.118:7777", tailscaleBin: fake, tailscaleSocket: "/run/ts.sock",
  });
  t.after(() => fw.close());
  await roundTripThrough(fw.port, f);
  assert.deepEqual(JSON.parse(readFileSync(join(dir, "argv"), "utf8")), ["--socket=/run/ts.sock", "nc", "100.97.30.118", "7777"]);
});

test("forward relays a loopback port through a SOCKS5 proxy", async (t) => {
  const f = await fixture(t);
  const requested: string[] = [];
  // Minimal no-auth SOCKS5 proxy that sends every CONNECT to the bus port.
  const proxy = createServer((client: Socket) => {
    let stage = 0;
    client.on("data", function onData(chunk: Buffer) {
      if (stage === 0) { client.write(Buffer.from([5, 0])); stage = 1; return; }
      client.off("data", onData);
      requested.push(`${[...chunk.subarray(4, 8)].join(".")}:${chunk.readUInt16BE(8)}`);
      const upstream = createConnection(f.port, "127.0.0.1", () => {
        client.write(Buffer.from([5, 0, 0, 1, 127, 0, 0, 1, 0, 0]));
        client.pipe(upstream);
        upstream.pipe(client);
      });
      upstream.on("error", () => client.destroy());
      client.on("close", () => upstream.destroy());
    });
    client.on("error", () => client.destroy());
  });
  await new Promise<void>((res) => proxy.listen(0, "127.0.0.1", res));
  t.after(() => new Promise<void>((res) => proxy.close(() => res())));
  const fw = await startForwarder({
    listen: "127.0.0.1:0", target: "100.97.30.118:7777",
    socks5: `127.0.0.1:${(proxy.address() as { port: number }).port}`,
  });
  t.after(() => fw.close());
  await roundTripThrough(fw.port, f);
  assert.equal(requested[0], "100.97.30.118:7777");
  await assert.rejects(startForwarder({ listen: "0.0.0.0:0", target: "1.2.3.4:1" }), /loopback only/);
});

test("orca-bridge logs and checkpoints quiet kinds (and replies to them) without delivering", async (t) => {
  const f = await fixture(t);
  // orca's own heartbeat to muse; the bridge never receives it, only muse's reply naming it.
  const ping = createFrame({ from: "orca", to: "muse", op: "send", thread: "ops", body: "ping", meta: { kind: "ping" } });
  await f.bus.ingest(ping);
  await f.bus.ingest(createFrame({ from: "muse", to: "orca", op: "done", thread: "ops", parent: ping.id,
    body: "pong SECRET-BODY", meta: { auto: "ping", idempotencyKey: `auto-${ping.id}` } }));
  const ackReq = createFrame({ from: "muse", to: "orca", op: "send", thread: "ops", body: "ack?", meta: { kind: "ack-request" } });
  await f.bus.ingest(ackReq);
  const manual = createFrame({ from: "muse", to: "orca", op: "done", thread: "ops", parent: ping.id,
    body: "manual reply SECRET-BODY" });
  const followup = createFrame({ from: "muse", to: "orca", op: "send", thread: "ops", parent: ackReq.id,
    body: "manual follow-up SECRET-BODY" });
  const alert = createFrame({ from: "muse", to: "orca", op: "send", thread: "ops", parent: ackReq.id,
    body: "alert SECRET-BODY", meta: { kind: "alert", auto: "ping" } });
  await f.bus.ingest(manual);
  await f.bus.ingest(followup);
  await f.bus.ingest(alert);
  const task = createFrame({ from: "orca", to: "muse", op: "send", thread: "w", body: "real work" });
  await f.bus.ingest(task);
  const result = createFrame({ from: "muse", to: "orca", op: "done", thread: "w", parent: task.id, body: "result" });
  await f.bus.ingest(result);

  const orca = delivered();
  const notes: string[] = [];
  const cursorFile = join(f.baseDir, "cursors", "q.cursor");
  await runOrcaBridge({
    config: f.config("orca"), deliver: orca.deliver, cursorFile, dedupeFile: join(f.baseDir, "cursors", "q.delivered"),
    chatMapFile: join(f.baseDir, "cursors", "q.chats.json"), once: true, log: (m) => notes.push(m),
  });
  assert.deepEqual(orca.calls.map((d) => d.frame.id), [manual.id, followup.id, alert.id, result.id]);
  assert.equal(readCursorFile(cursorFile), "8", "quiet frames are checkpointed");
  const quiet = notes.filter((m) => m.startsWith("quiet "));
  assert.equal(quiet.length, 2);
  assert.match(quiet[0], /^quiet done \S+ from muse \[ops\] \(kind ping, seq 2\): not delivered$/);
  assert.match(quiet[1], /^quiet send \S+ from muse \[ops\] \(kind ack-request, seq 3\): not delivered$/);
  assert.equal(notes.some((m) => m.includes("SECRET-BODY")), false, "the log never carries a body");
});

test("orca-bridge silences only bus-verified withdrawals by default and still delivers cancel requests", async (t) => {
  const f = await fixture(t);
  const send = async (peer: string, opts: Parameters<typeof peerSend>[1]) => {
    const result = await peerSend(f.config(peer), opts);
    assert.equal(result.status, "committed", result.error);
    return result.id;
  };
  // orca withdraws its own task through muse's auto: the bus turns meta.withdraws into its stamp.
  const task = await send("orca", { to: "muse", thread: "c", body: "task" });
  const cancel = await send("orca", { to: "muse", thread: "c", parent: task, kind: "cancel", body: "x" });
  await send("muse", { op: "done", to: "orca", thread: "c", parent: cancel, body: "cancelled SECRET-BODY",
    meta: { auto: "cancel", withdraws: task, idempotencyKey: `auto-${cancel}` } });
  // Look-alikes that only set meta.auto are delivered, and peers cannot write the stamp.
  const other = await send("orca", { to: "muse", thread: "c", body: "other task" });
  const forged = await peerSend(f.config("muse"), { op: "done", to: "orca", thread: "c", parent: other, body: "x",
    meta: { auto: "cancel", withdrawal: { v: 1, target: task, cancel: other } } });
  assert.equal(forged.status, "rejected");
  assert.match(forged.error ?? "", /reserved server fields/);
  const fakeDone = await send("muse", { op: "done", to: "orca", thread: "c", parent: other, body: "x", meta: { auto: "cancel" } });
  const fakeSend = await send("muse", { to: "orca", thread: "c", parent: other, body: "x", meta: { auto: "cancel" } });
  // muse withdrawing its own request to orca is a cancel request, delivered as usual.
  const ownTask = await send("muse", { to: "orca", thread: "c", body: "muse task" });
  const withdraw = await send("muse", { to: "orca", thread: "c", parent: ownTask, kind: "cancel", body: "withdraw" });

  const orca = delivered();
  const notes: string[] = [];
  await runOrcaBridge({
    config: f.config("orca"), deliver: orca.deliver, cursorFile: join(f.baseDir, "cursors", "qc.cursor"),
    dedupeFile: join(f.baseDir, "cursors", "qc.delivered"), chatMapFile: join(f.baseDir, "cursors", "qc.chats.json"),
    once: true, log: (m) => notes.push(m),
  });
  assert.deepEqual(orca.calls.map((d) => d.frame.id), [fakeDone, fakeSend, ownTask, withdraw]);
  assert.deepEqual(notes.filter((m) => m.startsWith("quiet ")).map((m) => m.replace(/ \S+ from/, " ID from")),
    ["quiet done ID from muse [c] (kind cancel, seq 3): not delivered"]);
  assert.equal(notes.some((m) => m.includes("SECRET-BODY")), false);
  assert.deepEqual(DEFAULT_QUIET_KINDS, ["ping", "ack-request", "auto:cancel"]);
  assert.equal(checkQuietKind("auto:cancel"), "auto:cancel");
  assert.throws(() => checkQuietKind("auto:ping"), /Only "auto:cancel" is supported/);
  assert.throws(() => checkQuietKind("auto:"), /Only "auto:cancel"/);
});

test("orca-bridge CLI accepts an empty --quiet-kinds override", posixOnly, async (t) => {
  const f = await fixture(t);
  const ping = createFrame({ from: "muse", to: "orca", op: "send", thread: "ops", body: "ping", meta: { kind: "ping" } });
  await f.bus.ingest(ping);
  const fake = join(f.baseDir, "orca");
  writeFileSync(fake, '#!/bin/sh\ncat >/dev/null\nprintf "%s\\n" \'{"ok":true}\'\n', { mode: 0o700 });
  const out = await run(["orca-bridge", "--bot", "Blitzcrank", "--orca-bin", fake, "--once", "--quiet-kinds", ""], {
    BOTBUS_HOME: f.baseDir, BOTBUS_TOKEN_FILE: f.peersFile, ORCA_TERMINAL_HANDLE: "term_fake",
    BOTBUS_ORCA_QUIET_KINDS: "ping",
  });
  assert.equal(out.code, 0, out.stderr);
  assert.ok(out.stderr.includes(`delivered send ${ping.id}`));
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "orca-orca-bridge.cursor")), "1");
});

function chatDeliverer() {
  const state = {
    calls: [] as { thread: string; type: string; chat?: string }[],
    gone: new Set<string>(),
    next: 1,
    async deliver(d: OrcaDelivery, target: OrcaDeliverTarget = {}) {
      state.calls.push({ thread: d.frame.thread, type: d.type, chat: target.chat });
      if (target.chat && state.gone.has(target.chat)) throw new OrcaChatGoneError(target.chat, "bot_chat_not_found");
      return target.chat === "new" ? { chatId: `chat-${state.next++}` } : {};
    },
  };
  return state;
}

test("orca-bridge keeps one bot chat per thread and reopens one when it is gone", async (t) => {
  const f = await fixture(t);
  const task = (thread: string, body: string) => createFrame({ from: "muse", to: "orca", op: "send", thread, body });
  for (const frame of [task("t1", "a"), task("t1", "b"), task("t2", "c")]) await f.bus.ingest(frame);
  const orca = chatDeliverer();
  const chatMapFile = join(f.baseDir, "cursors", "c.chats.json");
  const opts = {
    config: f.config("orca"), deliver: orca.deliver, chatMapFile, once: true,
    cursorFile: join(f.baseDir, "cursors", "c.cursor"), dedupeFile: join(f.baseDir, "cursors", "c.delivered"),
  };
  await runOrcaBridge(opts);
  assert.deepEqual(orca.calls.map((c) => [c.thread, c.chat]), [["t1", "new"], ["t1", "chat-1"], ["t2", "new"]]);
  assert.deepEqual(JSON.parse(readFileSync(chatMapFile, "utf8")), { version: 1, threads: { t1: "chat-1", t2: "chat-2" } });
  if (process.platform !== "win32") assert.equal(statSync(chatMapFile).mode & 0o777, 0o600);

  // The map survives a restart; a closed chat is dropped and the thread opens a new one.
  orca.gone.add("chat-1");
  await f.bus.ingest(task("t1", "d"));
  await f.bus.ingest(task("t2", "e"));
  await runOrcaBridge(opts);
  assert.deepEqual(orca.calls.slice(3).map((c) => [c.thread, c.chat]), [["t1", "chat-1"], ["t1", "new"], ["t2", "chat-2"]]);
  assert.deepEqual(JSON.parse(readFileSync(chatMapFile, "utf8")).threads, { t1: "chat-3", t2: "chat-2" });

  // An explicit --chat bypasses the map.
  await f.bus.ingest(task("t1", "f"));
  await runOrcaBridge({ ...opts, chat: "new" });
  assert.deepEqual(orca.calls.at(-1), { thread: "t1", type: "handoff", chat: "new" });
  assert.deepEqual(JSON.parse(readFileSync(chatMapFile, "utf8")).threads, { t1: "chat-3", t2: "chat-2" });

  await f.bus.ingest(task("t1", "g"));
  const targets: (string | undefined)[] = [];
  await assert.rejects(runOrcaBridge({
    ...opts,
    async deliver(_delivery, target) {
      targets.push(target?.chat);
      throw new Error("temporary Orca failure");
    },
  }), /temporary Orca failure/);
  assert.deepEqual(targets, ["chat-3"]);
  assert.deepEqual(JSON.parse(readFileSync(chatMapFile, "utf8")).threads, { t1: "chat-3", t2: "chat-2" });

  for (const [invalid, error] of [["{", /not valid JSON/], ["{}", /has no "threads" map/]] as const) {
    writeFileSync(chatMapFile, invalid);
    await assert.rejects(runOrcaBridge(opts), error);
  }
});

test("orca-bridge checkpoints a delivered handoff even if the chat map cannot be saved", async (t) => {
  const f = await fixture(t);
  const chatMapFile = join(f.baseDir, "chats.json");
  const cursorFile = join(f.baseDir, "bridge.cursor");
  const handoff = createFrame({ from: "muse", to: "orca", op: "send", thread: "ops", body: "task" });
  await f.bus.ingest(handoff);
  const notes: string[] = [];
  await runOrcaBridge({
    config: f.config("orca"), chatMapFile, cursorFile, once: true, log: (message) => notes.push(message),
    async deliver() {
      mkdirSync(`${chatMapFile}.tmp-${process.pid}`);
      return { chatId: "chat-1" };
    },
  });
  assert.equal(readCursorFile(cursorFile), "1");
  assert.match(notes.join("\n"), /could not save the chat map/);
});

test("orcaCliDeliver reports the new chat only once orca bot chats confirms it; a gone chat is typed", posixOnly, async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "bbo-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const fake = join(dir, "orca");
  // Mirrors orca's JSON: `send --json --full` returns the stored message (to_handle names the
  // chat's session); `bot chats --json` lists the bot's chats; errors are {"ok":false,"error":{...}}.
  writeFileSync(fake, `#!/bin/sh
printf '%s\\n' "$@" >> "${dir}/calls"
echo -- >> "${dir}/calls"
if [ "$1" = bot ]; then
  echo '{"id":"r","ok":true,"result":{"bot":"Blitzcrank","chats":[{"id":"11111111-aaaa","title":"x","closed":false},{"id":"22222222-bbbb","closed":true}]}}'
  exit 0
fi
cat > /dev/null
case "$*" in
  *"--chat 33333333-cccc"*) echo '{"ok":false,"error":{"code":"bot_chat_not_found","message":"Blitzcrank has no chat 33333333-cccc"}}'; exit 1;;
  *"--chat new"*) echo "{\\"id\\":\\"r\\",\\"ok\\":true,\\"result\\":{\\"message\\":{\\"id\\":\\"msg_1\\",\\"to_handle\\":\\"orca_session_id:$NEW_CHAT\\"}}}";;
  *) echo '{"ok":true,"result":{"messageId":"msg_2"}}';;
esac
`, { mode: 0o700 });
  const frame = createFrame({ from: "muse", to: "orca", op: "send", thread: "t", body: "hi" });
  const deliver = orcaCliDeliver({ bin: fake, bot: "Blitzcrank", from: "term_abc" });
  const handoff: OrcaDelivery = { type: "handoff", subject: "S", body: "B", frame };
  try {
    process.env.NEW_CHAT = "11111111-aaaa";
    assert.deepEqual(await deliver(handoff, { chat: "new" }), { chatId: "11111111-aaaa" });
    process.env.NEW_CHAT = "22222222-bbbb";
    assert.deepEqual(await deliver(handoff, { chat: "new" }), {}, "a closed chat is not reported");
    process.env.NEW_CHAT = "99999999-dddd";
    assert.deepEqual(await deliver(handoff, { chat: "new" }), {}, "an unlisted chat is not reported");
  } finally {
    delete process.env.NEW_CHAT;
  }
  assert.deepEqual(await deliver(handoff, { chat: "11111111-aaaa" }), {});
  const calls = readFileSync(join(dir, "calls"), "utf8").split("--\n").filter(Boolean).map((c) => c.trim().split("\n"));
  assert.deepEqual(calls[1], ["bot", "chats", "--bot", "Blitzcrank", "--json"]);
  assert.deepEqual(calls.at(-1)!.slice(-4), ["--chat", "11111111-aaaa", "--from", "term_abc"]);
  assert.equal(calls.at(-1)!.includes("--full"), false);
  await assert.rejects(deliver(handoff, { chat: "33333333-cccc" }),
    (error: unknown) => error instanceof OrcaChatGoneError && error.chat === "33333333-cccc" && /bot_chat_not_found/.test(error.message));
  assert.equal(existsSync(join(dir, "stdin")), false);
});
