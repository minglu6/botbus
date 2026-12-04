import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { createConnection, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import {
  BotBusKernel, acquirePidLock, advanceCursorFile, assertOrcaBin, consumeLetters, formatOrcaDelivery, orcaCliDeliver,
  OrcaChatGoneError, parseConnectCmd, peerSend, readCursorFile, runOrcaBridge, startForwarder,
  type Letter, type OrcaDelivery, type PeerConfig, type SendInput,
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
  for (const peer of ["human", "orca", "muse", "jarvis"]) peerTokens[peer] = randomBytes(32).toString("hex");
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
  const post = async (from: string, input: SendInput): Promise<Letter> => {
    const result = await bus.post(from, input);
    assert.equal(result.status, "stored");
    return (result as { letter: Letter }).letter;
  };
  return { baseDir, bus, tcp, port, peerTokens, tokenFile, peersFile, config, post };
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

function lines(text: string): Letter[] {
  return text.split("\n").filter(Boolean).map((line) => JSON.parse(line) as Letter);
}

test("CLI send / pull / reply / ack over loopback TCP with a token file; the token is never printed", posixOnly, async (t) => {
  const f = await fixture(t);
  const human = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "human", BOTBUS_TOKEN_FILE: f.peersFile };
  const muse = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "muse", BOTBUS_ENDPOINT: f.tcp, BOTBUS_TOKEN_FILE: f.tokenFile };

  const sent = await run(["send", "--to", "muse", "--thread", "t1", "--body-file", "-"], human, "check CI\n");
  assert.equal(sent.code, 0, sent.stderr);
  const sentResult = JSON.parse(sent.stdout);
  assert.deepEqual({ ...sentResult, id: "" }, { status: "stored", id: "", seq: 1, thread: "t1", to: "muse" });

  const peek = await run(["pull", "--once", "--no-advance"], muse);
  assert.equal(peek.code, 0, peek.stderr);
  const [letter] = lines(peek.stdout);
  assert.equal(letter.id, sentResult.id);
  assert.equal(letter.body, "check CI\n");
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "muse.cursor")), null);

  const reply = ["send", "--reply-to", letter.id, "--thread", "t1", "--to", "human",
    "--idempotency-key", `reply-${letter.id}`, "--body", "green"];
  const first = await run(reply, muse);
  const retry = await run(reply, muse);
  assert.equal(first.code, 0, first.stderr);
  assert.equal(JSON.parse(first.stdout).status, "stored");
  assert.deepEqual(JSON.parse(retry.stdout), { ...JSON.parse(first.stdout), status: "duplicate" });
  assert.match(retry.stderr, /DUPLICATE - --idempotency-key reply-\S+ already stored letter .*NOT sent/);
  assert.equal(first.stderr.includes("DUPLICATE"), false);
  assert.equal(f.bus.store.readThread("t1").length, 2, "the retried reply is stored once");

  assert.equal((await run(["ack", String(letter.seq)], muse)).code, 0);
  const again = await run(["pull", "--once"], muse);
  assert.equal(again.stdout, "");
  const humanInbox = await run(["pull", "--once"], { ...human, BOTBUS_ENDPOINT: f.tcp });
  assert.deepEqual(lines(humanInbox.stdout).map((l) => [l.from, l.replyTo, l.body]), [["muse", letter.id, "green"]]);
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "human.cursor")), "2");

  const rejected = await run(["send", "--reply-to", "nope", "--thread", "t1", "--to", "human", "--body", "x"], muse);
  assert.equal(rejected.code, 1);
  assert.deepEqual(JSON.parse(rejected.stdout), { status: "rejected", error: "replyTo must name an existing letter in the same thread" });
  const noThread = await run(["send", "--to", "human", "--body", "x"], muse);
  assert.match(noThread.stderr, /send needs --thread/);

  const onArgv = await run(["send", "--to", "human", "--thread", "t1", "--body", "x", `--token=${f.peerTokens.muse}`], muse);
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

  for (const out of [sent, peek, first, retry, again, humanInbox, rejected, noThread, onArgv, loose, badToken]) {
    for (const token of Object.values(f.peerTokens)) {
      assert.equal(out.stdout.includes(token) || out.stderr.includes(token), false, "token leaked to output");
    }
  }
});

test("consumeLetters reconnects after a failed handler and resumes from the cursor", async (t) => {
  const f = await fixture(t);
  const cursorFile = join(f.baseDir, "c", "orca.cursor");
  const got: string[] = [];
  const controller = new AbortController();
  let failOnce = true;
  const third = Promise.withResolvers<void>();
  const running = consumeLetters({
    config: f.config("orca"), cursorFile, signal: controller.signal, retryDelayMs: 20,
    async handle(letter) {
      if (letter.body === "b" && failOnce) { failOnce = false; throw new Error("transient"); }
      got.push(letter.body);
      if (got.length === 3) third.resolve();
    },
  });
  for (const body of ["a", "b", "c"]) await f.post("human", { to: "orca", thread: "r", body });
  await third.promise;
  controller.abort();
  await running;
  assert.deepEqual(got, ["a", "b", "c"]);
  assert.equal(readCursorFile(cursorFile), "3");
  advanceCursorFile(cursorFile, "2");
  assert.equal(readCursorFile(cursorFile), "3", "the cursor never moves backward");
});

function chatDeliverer() {
  const state = {
    calls: [] as { thread: string; chat: string; body: string }[],
    gone: new Set<string>(),
    failNext: 0,
    next: 1,
    async deliver(d: OrcaDelivery, chat: string) {
      if (state.failNext > 0) { state.failNext -= 1; throw new Error("orca unavailable"); }
      state.calls.push({ thread: d.letter.thread, chat, body: d.letter.body });
      if (state.gone.has(chat)) throw new OrcaChatGoneError(chat, "bot_chat_not_found");
      return chat === "new" ? { chatId: `chat-${state.next++}` } : {};
    },
  };
  return state;
}

test("orca-bridge puts each thread in one bot chat, reopens a gone chat, and moves the cursor only after delivery", async (t) => {
  const f = await fixture(t);
  for (const [thread, body] of [["t1", "a"], ["t1", "b"], ["t2", "c"]]) await f.post("muse", { to: "orca", thread, body });
  await f.post("muse", { to: "human", thread: "t1", body: "not for orca" });
  const orca = chatDeliverer();
  const cursors = join(f.baseDir, "cursors");
  const opts = { config: f.config("orca"), deliver: orca.deliver, once: true };
  await runOrcaBridge(opts);
  assert.deepEqual(orca.calls.map((c) => [c.thread, c.chat, c.body]), [["t1", "new", "a"], ["t1", "chat-1", "b"], ["t2", "new", "c"]]);
  const chatMapFile = join(cursors, "orca-orca-bridge.chats.json");
  assert.deepEqual(JSON.parse(readFileSync(chatMapFile, "utf8")), { version: 1, threads: { t1: "chat-1", t2: "chat-2" } });
  if (process.platform !== "win32") assert.equal(statSync(chatMapFile).mode & 0o777, 0o600);
  assert.equal(readCursorFile(join(cursors, "orca-orca-bridge.cursor")), "3");

  // The map survives a restart; a closed chat is dropped and the thread opens a new one.
  orca.gone.add("chat-1");
  await f.post("muse", { to: "orca", thread: "t1", body: "d" });
  await f.post("muse", { to: "orca", thread: "t2", body: "e" });
  await runOrcaBridge(opts);
  assert.deepEqual(orca.calls.slice(3).map((c) => [c.thread, c.chat]), [["t1", "chat-1"], ["t1", "new"], ["t2", "chat-2"]]);
  assert.deepEqual(JSON.parse(readFileSync(chatMapFile, "utf8")).threads, { t1: "chat-3", t2: "chat-2" });

  // A failed delivery leaves the cursor; the next run delivers it.
  await f.post("muse", { to: "orca", thread: "t2", body: "f" });
  orca.failNext = 1;
  await assert.rejects(runOrcaBridge(opts), /orca unavailable/);
  assert.equal(readCursorFile(join(cursors, "orca-orca-bridge.cursor")), "6");
  await runOrcaBridge(opts);
  assert.equal(orca.calls.at(-1)?.body, "f");
  assert.equal(readCursorFile(join(cursors, "orca-orca-bridge.cursor")), "7");

  // Delivered but not yet acknowledged (a crash in between): the ID is not delivered twice.
  writeFileSync(join(cursors, "orca-orca-bridge.cursor"), "6\n");
  const before = orca.calls.length;
  const notes: string[] = [];
  await runOrcaBridge({ ...opts, log: (m) => notes.push(m) });
  assert.equal(orca.calls.length, before);
  assert.match(notes.join("\n"), /already delivered/);
  assert.equal(readCursorFile(join(cursors, "orca-orca-bridge.cursor")), "7");

  for (const [invalid, error] of [["{", /not valid JSON/], ["{}", /has no "threads" map/]] as const) {
    writeFileSync(chatMapFile, invalid);
    await assert.rejects(runOrcaBridge(opts), error);
  }
});

test("orca-bridge moves the cursor after a delivery even if the chat map cannot be saved", async (t) => {
  const f = await fixture(t);
  const chatMapFile = join(f.baseDir, "chats.json");
  const cursorFile = join(f.baseDir, "bridge.cursor");
  await f.post("muse", { to: "orca", thread: "ops", body: "task" });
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

test("the delivery names the letter and gives the exact reply command, shell-quoted", async (t) => {
  const f = await fixture(t);
  const letter: Letter = {
    id: "x'; rm -rf ~; '", ts: "", from: "muse", to: "orca", thread: "t", replyTo: "m_1", body: "hi\nthere",
    meta: { kind: "ping" }, seq: 9,
  };
  const { subject, body } = formatOrcaDelivery(letter, { script: "/b.ts", endpoint: "/s", peer: "orca" });
  assert.equal(subject, "botbus reply from muse [t]: hi");
  assert.match(body, /send --reply-to 'x'\\''; rm -rf ~; '\\''' --thread t --to muse --idempotency-key 'reply-x'\\''; rm -rf ~; '\\'''/);
  assert.match(body, /<path to the orca token file>/);
  assert.match(body, /in reply to: m_1/);
  assert.match(body, /old botbus v1 meta \(information only\): \{"kind":"ping"\}/);
  assert.match(body, /-----\nhi\nthere\n-----/);

  // jarvis on another machine: the peer, endpoint and token file come from its own config.
  const sent = await f.post("muse", { to: "jarvis", thread: "j", body: "hello jarvis" });
  const calls: OrcaDelivery[] = [];
  await runOrcaBridge({
    config: { ...f.config("jarvis"), tokenFile: "/home/j/.botbus/jarvis.token" }, once: true,
    async deliver(d) { calls.push(d); return {}; },
  });
  assert.equal(calls.length, 1);
  assert.match(calls[0].body, new RegExp(`BOTBUS_PEER=jarvis BOTBUS_ENDPOINT=${f.tcp.replace(/[./]/g, "\\$&")} BOTBUS_TOKEN_FILE=/home/j/.botbus/jarvis.token`));
  assert.match(calls[0].body, new RegExp(`send --reply-to ${sent.id} --thread j --to muse`));
});

test("orcaCliDeliver sends a handoff into the chat, reports a new chat only once orca confirms it, and types a gone chat", posixOnly, async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "bbo-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const fake = join(dir, "orca");
  // Mirrors orca's JSON: `send --json --full` returns the stored message (to_handle names the
  // chat's session); `bot chats --json` lists the bot's chats; errors are {"ok":false,"error":{...}}.
  writeFileSync(fake, `#!/bin/sh
if [ "$1" = --help ]; then echo help; exit 0; fi
printf '%s\\n' "$@" >> "${dir}/calls"
echo -- >> "${dir}/calls"
if [ "$1" = bot ]; then
  echo '{"id":"r","ok":true,"result":{"bot":"Blitzcrank","chats":[{"id":"11111111-aaaa","title":"x","closed":false},{"id":"22222222-bbbb","closed":true}]}}'
  exit 0
fi
cat > "${dir}/stdin"
if [ -n "$FAIL_ORCA" ]; then echo '{"ok":false,"error":{"code":"x"}}'; echo "error: no_active_sender_terminal" >&2; exit 1; fi
case "$*" in
  *"--chat 33333333-cccc"*) echo '{"ok":false,"error":{"code":"bot_chat_not_found","message":"Blitzcrank has no chat 33333333-cccc"}}'; exit 1;;
  *"--chat new"*) echo "{\\"id\\":\\"r\\",\\"ok\\":true,\\"result\\":{\\"message\\":{\\"id\\":\\"msg_1\\",\\"to_handle\\":\\"orca_session_id:$NEW_CHAT\\"}}}";;
  *) echo '{"ok":true,"result":{"messageId":"msg_2"}}';;
esac
`, { mode: 0o700 });
  const letter: Letter = { id: "m_1", ts: "", from: "muse", to: "orca", thread: "t", replyTo: null, body: "hi", seq: 1 };
  const deliver = orcaCliDeliver({ bin: fake, bot: "Blitzcrank", from: "term_abc" });
  const handoff: OrcaDelivery = { subject: "S", body: "BODY", letter };
  try {
    process.env.NEW_CHAT = "11111111-aaaa";
    assert.deepEqual(await deliver(handoff, "new"), { chatId: "11111111-aaaa" });
    process.env.NEW_CHAT = "22222222-bbbb";
    assert.deepEqual(await deliver(handoff, "new"), {}, "a closed chat is not reported");
    process.env.NEW_CHAT = "99999999-dddd";
    assert.deepEqual(await deliver(handoff, "new"), {}, "an unlisted chat is not reported");
  } finally {
    delete process.env.NEW_CHAT;
  }
  assert.deepEqual(await deliver(handoff, "11111111-aaaa"), {});
  assert.equal(readFileSync(join(dir, "stdin"), "utf8"), "BODY");
  const calls = readFileSync(join(dir, "calls"), "utf8").split("--\n").filter(Boolean).map((c) => c.trim().split("\n"));
  assert.deepEqual(calls[0], [
    "orchestration", "send", "--to", "bot:Blitzcrank", "--type", "handoff", "--subject", "S",
    "--body-file", "-", "--json", "--chat", "new", "--full", "--from", "term_abc",
  ]);
  assert.deepEqual(calls[1], ["bot", "chats", "--bot", "Blitzcrank", "--json"]);
  assert.deepEqual(calls.at(-1)!.slice(-4), ["--chat", "11111111-aaaa", "--from", "term_abc"]);
  assert.equal(calls.at(-1)!.includes("--full"), false);
  await assert.rejects(deliver(handoff, "33333333-cccc"),
    (error: unknown) => error instanceof OrcaChatGoneError && error.chat === "33333333-cccc" && /bot_chat_not_found/.test(error.message));
  process.env.FAIL_ORCA = "1";
  try {
    await assert.rejects(deliver(handoff, "11111111-aaaa"), (error: unknown) =>
      !(error instanceof OrcaChatGoneError) && /no_active_sender_terminal/.test(String(error)));
  } finally {
    delete process.env.FAIL_ORCA;
  }
});

test("orca-bridge CLI refuses to start without a sender terminal", posixOnly, async (t) => {
  const f = await fixture(t);
  const dir = mkdtempSync(join(tmpdir(), "bbn-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const fake = join(dir, "orca");
  writeFileSync(fake, `#!/bin/sh\nif [ "$1" = --help ]; then echo help; exit 0; fi\nexit 0\n`, { mode: 0o700 });
  const out = await run(["orca-bridge", "--bot", "Blitzcrank", "--once", "--orca-bin", fake], {
    BOTBUS_HOME: f.baseDir, BOTBUS_TOKEN_FILE: f.peersFile,
  });
  assert.equal(out.code, 1);
  assert.match(out.stderr, /sender terminal/);
});

test("orca-bridge CLI delivers through --orca-bin as BOTBUS_PEER", posixOnly, async (t) => {
  const f = await fixture(t);
  const dir = mkdtempSync(join(tmpdir(), "bbb-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const fake = join(dir, "orca");
  writeFileSync(fake, `#!/bin/sh
if [ "$1" = --help ]; then echo help; exit 0; fi
printf '%s\\n' "$@" > "${dir}/args"
cat > "${dir}/stdin"
echo '{"ok":true,"result":{"message":{"id":"msg_1"}}}'
`, { mode: 0o700 });
  await f.post("muse", { to: "jarvis", thread: "j1", body: "for jarvis" });
  const out = await run(["orca-bridge", "--bot", "Jarvis", "--once", "--orca-bin", fake, "--orca-from", "term_x"], {
    BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "jarvis", BOTBUS_ENDPOINT: f.tcp, BOTBUS_TOKEN_FILE: f.peersFile,
  });
  assert.equal(out.code, 0, out.stderr);
  assert.match(readFileSync(join(dir, "args"), "utf8"), /^bot:Jarvis$/m);
  assert.match(readFileSync(join(dir, "stdin"), "utf8"), /for jarvis/);
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "jarvis-orca-bridge.cursor")), "1");
  assert.equal(out.stderr.includes(f.peerTokens.jarvis), false);
});

async function roundTripThrough(port: number, f: Awaited<ReturnType<typeof fixture>>): Promise<void> {
  await f.post("human", { to: "muse", thread: "fw", body: "via tunnel" });
  const got: string[] = [];
  await consumeLetters({
    config: f.config("muse", `tcp://127.0.0.1:${port}`), cursorFile: join(f.baseDir, `fw-${port}.cursor`),
    once: true, async handle(letter) { got.push(letter.body); },
  });
  assert.deepEqual(got.slice(-1), ["via tunnel"]);
  const result = await peerSend(f.config("muse", `tcp://127.0.0.1:${port}`), { to: "human", thread: "fw", body: "ack" });
  assert.equal(result.status, "stored");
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

test("forward relays through an HTTP CONNECT proxy", async (t) => {
  const f = await fixture(t);
  const requested: string[] = [];
  const proxy = createServer((client: Socket) => {
    let head = "";
    client.on("data", function onData(chunk: Buffer) {
      head += chunk.toString("latin1");
      if (!head.includes("\r\n\r\n")) return;
      client.off("data", onData);
      requested.push(head.split("\r\n")[0]);
      const upstream = createConnection(f.port, "127.0.0.1", () => {
        client.write("HTTP/1.1 200 Connection established\r\n\r\n");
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
    listen: "127.0.0.1:0", target: "100.97.30.118:7777", httpProxy: `127.0.0.1:${(proxy.address() as { port: number }).port}`,
  });
  t.after(() => fw.close());
  await roundTripThrough(fw.port, f);
  assert.equal(requested[0], "CONNECT 100.97.30.118:7777 HTTP/1.1");
  await assert.rejects(startForwarder({ listen: "127.0.0.1:0", target: "1.2.3.4:1", socks5: "127.0.0.1:1", httpProxy: "127.0.0.1:2" }),
    /Choose one/);

  // A refusing proxy, and one that hangs up without answering, both close the local connection.
  for (const answer of ["HTTP/1.1 407 Proxy Authentication Required\r\n\r\n", ""]) {
    const refusing = createServer((client: Socket) => {
      client.once("data", () => (answer ? client.end(answer) : client.destroy()));
      client.on("error", () => {});
    });
    await new Promise<void>((res) => refusing.listen(0, "127.0.0.1", res));
    t.after(() => new Promise<void>((res) => refusing.close(() => res())));
    const logs: string[] = [];
    const bad = await startForwarder({
      listen: "127.0.0.1:0", target: "100.97.30.118:7777", log: (m) => logs.push(m),
      httpProxy: `127.0.0.1:${(refusing.address() as { port: number }).port}`,
    });
    t.after(() => bad.close());
    const local = createConnection(bad.port, "127.0.0.1");
    local.on("error", () => {});
    await new Promise<void>((res) => local.once("close", () => res()));
    assert.match(logs.join("\n"), answer ? /refused CONNECT: HTTP\/1\.1 407/ : /closed the connection/);
  }
});

test("forward relays through a stdin/stdout connect command", posixOnly, async (t) => {
  const f = await fixture(t);
  const dir = mkdtempSync(join(tmpdir(), "bbc-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const relay = join(dir, "shim.mjs");
  writeFileSync(relay, `import { createConnection } from "node:net";
import { writeFileSync } from "node:fs";
writeFileSync(${JSON.stringify(join(dir, "argv"))}, JSON.stringify(process.argv.slice(2)));
const s = createConnection(${f.port}, "127.0.0.1");
process.stdin.pipe(s); s.pipe(process.stdout); s.on("close", () => process.exit(0));
`);
  const fw = await startForwarder({
    listen: "127.0.0.1:0", target: "100.97.30.118:7777", connectCmd: `"${process.execPath}" "${relay}" {host} {port}`,
  });
  t.after(() => fw.close());
  await roundTripThrough(fw.port, f);
  assert.deepEqual(JSON.parse(readFileSync(join(dir, "argv"), "utf8")), ["100.97.30.118", "7777"]);
});

test("connect-cmd is executable + argv, not a shell string", posixOnly, async (t) => {
  const parsed = parseConnectCmd(`"/usr/bin/shim" {host} {port}`, "100.97.30.118", 7777);
  assert.deepEqual(parsed, { bin: "/usr/bin/shim", args: ["100.97.30.118", "7777"] });
  const f = await fixture(t);
  const dir = mkdtempSync(join(tmpdir(), "bbcs-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const marker = join(dir, "pwned");
  const relay = join(dir, "shim.mjs");
  writeFileSync(relay, `import { createConnection } from "node:net";
import { writeFileSync } from "node:fs";
writeFileSync(${JSON.stringify(join(dir, "argv"))}, JSON.stringify(process.argv.slice(2)));
const s = createConnection(${f.port}, "127.0.0.1");
process.stdin.pipe(s); s.pipe(process.stdout); s.on("close", () => process.exit(0));
`);
  const fw = await startForwarder({
    listen: "127.0.0.1:0", target: "100.97.30.118:7777",
    connectCmd: `"${process.execPath}" "${relay}" {host} {port}; echo pwned > "${marker}"`,
  });
  t.after(() => fw.close());
  await roundTripThrough(fw.port, f);
  assert.equal(existsSync(marker), false, "shell metacharacters must not run");
  assert.deepEqual(JSON.parse(readFileSync(join(dir, "argv"), "utf8")),
    ["100.97.30.118", "7777;", "echo", "pwned", ">", marker]);
});

test("orca-bridge CLI exits if --orca-bin is missing or --help fails", posixOnly, async (t) => {
  const f = await fixture(t);
  const dir = mkdtempSync(join(tmpdir(), "bbh-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const missing = await run(
    ["orca-bridge", "--bot", "Blitzcrank", "--once", "--orca-bin", join(dir, "no-such"), "--orca-from", "term"],
    { BOTBUS_HOME: f.baseDir, BOTBUS_TOKEN_FILE: f.peersFile },
  );
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /not executable/);
  const bad = join(dir, "orca");
  writeFileSync(bad, "#!/bin/sh\nexit 7\n", { mode: 0o700 });
  const failed = await run(
    ["orca-bridge", "--bot", "Blitzcrank", "--once", "--orca-bin", bad, "--orca-from", "term"],
    { BOTBUS_HOME: f.baseDir, BOTBUS_TOKEN_FILE: f.peersFile },
  );
  assert.equal(failed.code, 1);
  assert.match(failed.stderr, /--help failed/);
  await assert.rejects(assertOrcaBin(bad), /--help failed/);
});

test("a second orca-bridge for the same peer is refused", async (t) => {
  const f = await fixture(t);
  await f.post("muse", { to: "orca", thread: "lock", body: "hold" });
  let releaseDeliver: () => void = () => {};
  const held = new Promise<void>((res) => { releaseDeliver = res; });
  const first = runOrcaBridge({
    config: f.config("orca"), once: true,
    async deliver() { await held; return {}; },
  });
  const lockFile = join(f.baseDir, "cursors", "orca-orca-bridge.lock");
  for (let i = 0; i < 50 && !existsSync(lockFile); i++) await new Promise((r) => setTimeout(r, 20));
  assert.equal(existsSync(lockFile), true);
  await assert.rejects(
    runOrcaBridge({ config: f.config("orca"), once: true, async deliver() { return {}; } }),
    /orca-bridge for peer orca/,
  );
  releaseDeliver();
  await first;
  writeFileSync(lockFile, "999999999\n", { mode: 0o600 });
  await runOrcaBridge({ config: f.config("orca"), once: true, async deliver() { return {}; } });
  writeFileSync(lockFile, "garbage\n", { mode: 0o600 });
  await assert.rejects(
    runOrcaBridge({ config: f.config("orca"), once: true, async deliver() { return {}; } }),
    /does not hold a process ID/,
  );
  const other = acquirePidLock(join(f.baseDir, "cursors", "other.lock"), "test");
  try {
    await assert.rejects(Promise.resolve().then(() => acquirePidLock(other.path, "test")), /holds/);
  } finally {
    other.release();
  }
});

test("serve refuses a world-readable data directory, peers.json, or token file", posixOnly, async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "bbs-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const peers = join(dir, "peers.json");
  writeFileSync(peers, JSON.stringify({ muse: randomBytes(32).toString("hex") }), { mode: 0o600 });
  chmodSync(dir, 0o755);
  const looseDir = await run(["serve", dir], {});
  assert.equal(looseDir.code, 1);
  assert.match(looseDir.stderr, /chmod 0700/);
  chmodSync(dir, 0o700);
  chmodSync(peers, 0o644);
  const loosePeers = await run(["serve", dir], {});
  assert.equal(loosePeers.code, 1);
  assert.match(loosePeers.stderr, /Peer credential file .*chmod 600/);
  chmodSync(peers, 0o600);
  const token = join(dir, "muse.token");
  writeFileSync(token, "x".repeat(64), { mode: 0o644 });
  const looseToken = await run(["serve", dir], {});
  assert.equal(looseToken.code, 1);
  assert.match(looseToken.stderr, /Token file .*chmod 600/);
});

test("CLI heartbeat and member directory require an explicit authenticated report", posixOnly, async (t) => {
  const f = await fixture(t);
  const env = { BOTBUS_PEER: "muse", BOTBUS_ENDPOINT: f.tcp, BOTBUS_TOKEN_FILE: f.tokenFile };
  const initial = await run(["members"], env);
  assert.equal(initial.code, 0, initial.stderr);
  const unseen = (id: string) => ({ id, lastHeartbeatAt: null, state: "unknown" });
  assert.deepEqual(JSON.parse(initial.stdout).members, ["human", "jarvis", "muse", "orca"].map(unseen));
  const heartbeat = await run(["heartbeat"], env);
  assert.equal(heartbeat.code, 0, heartbeat.stderr);
  const { lastHeartbeatAt } = JSON.parse(heartbeat.stdout);
  assert.equal(new Date(lastHeartbeatAt).toISOString(), lastHeartbeatAt);
  const after = await run(["members"], env);
  assert.equal(after.code, 0, after.stderr);
  assert.deepEqual(JSON.parse(after.stdout).members, [
    unseen("human"), unseen("jarvis"), { id: "muse", lastHeartbeatAt, state: "active" }, unseen("orca"),
  ]);
});

test("CLI confirm and status are explicit and do not replace the local ack command", posixOnly, async (t) => {
  const f = await fixture(t);
  const sender = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "orca", BOTBUS_TOKEN_FILE: f.peersFile };
  const recipient = { ...sender, BOTBUS_PEER: "muse" };
  const msg = await f.post("orca", { to: "muse", thread: "cli-status", body: "example" });
  const before = await run(["status", msg.id], sender);
  assert.equal(before.code, 0, before.stderr);
  assert.equal(JSON.parse(before.stdout).acknowledged, null);
  const confirmed = await run(["confirm", String(msg.seq)], recipient);
  assert.equal(confirmed.code, 0, confirmed.stderr);
  assert.deepEqual(JSON.parse(confirmed.stdout), { acknowledged: true });
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "muse.cursor")), null);
  const after = await run(["status", msg.id], sender);
  assert.deepEqual(JSON.parse(after.stdout), { id: msg.id, stored: true, acknowledged: true, replied: false });
});

test("CLI progress reports a note with optional percent without moving its cursor", posixOnly, async (t) => {
  const f = await fixture(t);
  const sender = { BOTBUS_HOME: f.baseDir, BOTBUS_PEER: "orca", BOTBUS_TOKEN_FILE: f.peersFile };
  const recipient = { ...sender, BOTBUS_PEER: "muse" };
  const msg = await f.post("orca", { to: "muse", thread: "cli-progress", body: "example" });
  const report = await run(["progress", msg.id, "--note", "Checking output", "--percent", "42"], recipient);
  assert.equal(report.code, 0, report.stderr);
  const { progress } = JSON.parse(report.stdout);
  assert.equal(progress.note, "Checking output");
  assert.equal(progress.percent, 42);
  assert.equal(readCursorFile(join(f.baseDir, "cursors", "muse.cursor")), null);
  const status = await run(["status", msg.id], sender);
  assert.equal(status.code, 0, status.stderr);
  assert.deepEqual(JSON.parse(status.stdout), { id: msg.id, stored: true, acknowledged: null, replied: false, progress });
});

test("archive and restore operator commands use the offline writer lock", posixOnly, async (t) => {
  const f = await fixture(t);
  const sent = await f.post("orca", { to: "muse", thread: "archive-cli", body: "retain this letter" });
  const env = { BOTBUS_HOME: f.baseDir };
  assert.equal((await run(["archive-thread", "archive-cli"], env)).code, 1);
  const confirm = await run(["confirm", String(sent.seq)], {
    ...env, BOTBUS_PEER: "muse", BOTBUS_TOKEN_FILE: f.tokenFile,
  });
  assert.equal(confirm.code, 0, confirm.stderr);
  await f.bus.close();
  const archived = await run(["archive-thread", "archive-cli"], env);
  assert.equal(archived.code, 0, archived.stderr);
  assert.deepEqual(JSON.parse(archived.stdout), { thread: "archive-cli", status: "archived" });
  const restored = await run(["restore-thread", "archive-cli"], env);
  assert.equal(restored.code, 0, restored.stderr);
  assert.deepEqual(JSON.parse(restored.stdout), { thread: "archive-cli", status: "restored" });
});
