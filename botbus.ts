#!/usr/bin/env node
/**
 * botbus.ts — Pi-Style Minimal JSONL Bot Communication Bus (Zero Dependencies)
 *
 * Design principles:
 *   1. Four primitives only: "send" | "ask" | "done" | "sync" over newline-delimited JSON (JSONL).
 *   2. Append-only causal DAG persisted directly as plain-text `threads/<thread>.jsonl` files.
 *   3. Cross-platform local transport via Node native `node:net` (Unix Domain Socket on macOS/Linux,
 *      Named Pipe on Windows, or `tcp://127.0.0.1:PORT`).
 *   4. Everything else (anti-loop guard, HITL approval gate, offline coalescing) lives in tiny Hooks.
 *
 * Runs with Node >= 22.18 native TypeScript, with zero third-party packages.
 */

import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import {
  appendFileSync,
  closeSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from "node:fs";
import { createConnection, createServer, type Server, type Socket } from "node:net";
import { homedir, tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";

// =============================================================================
// 1. Protocol & 4 Primitives
// =============================================================================

export type Op = "send" | "ask" | "done" | "sync";

export interface Frame {
  /** Time-sortable unique frame ID (`f_<hex_ms>_<seq>_<rand>`) */
  id: string;
  /** ISO-8601 UTC timestamp */
  ts: string;
  /** Conversation / workflow DAG file key (`[a-zA-Z0-9._-]+`) */
  thread: string;
  /** Causal parent frame ID in the same thread (`null` for root frames) */
  parent: string | null;
  /** Sender peer ID (e.g. "human", "orca", "muse") */
  from: string;
  /** Target peer ID (or "*" for control frames like "sync") */
  to: string;
  /** One of the 4 core primitives */
  op: Op;
  /** Plain-text / Markdown instruction, question, or summary */
  body: string;
  /** Artifact or workspace URIs (e.g. "git://repo#branch", "file://./diff.patch") */
  refs: string[];
  /** Open extension metadata (risk, idempotencyKey, coalesce, cursor, error, etc.) */
  meta: Record<string, unknown>;
}

const VALID_OPS = new Set<string>(["send", "ask", "done", "sync"]);
const SAFE_ID_RE = /^[a-zA-Z0-9._-]+$/;
const CURSOR_RE = /^(0|[1-9][0-9]*)$/;
const APPROVAL_RESULT_PREFIX = "approval_";
const SERVER_META = new Set(["seq", "approvedBy", "pendingApproval", "approvalDecision", "hop", "token"]);

function cursorNumber(cursor: string | null): number {
  if (cursor === null) return 0;
  if (!CURSOR_RE.test(cursor) || !Number.isSafeInteger(Number(cursor))) {
    throw new Error("Invalid cursor; use a server sequence or null to replay");
  }
  return Number(cursor);
}

function idempotencyKey(frame: Frame): string | undefined {
  const key = frame.meta.idempotencyKey;
  return typeof key === "string" && key ? key : undefined;
}

/** Checkpoint this value only after the application has handled the frame. */
export function frameCursor(frame: Frame): string {
  const seq = frame.meta.seq;
  if (frame.op === "sync" || typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) {
    throw new Error("Frame has no server sequence");
  }
  return String(seq);
}

let lastMs = 0;
let seqWithinMs = 0;

/** Generates a unique correlation ID. It is not a delivery cursor. */
export function nextFrameId(): string {
  const now = Date.now();
  if (now === lastMs) {
    seqWithinMs += 1;
  } else {
    lastMs = now;
    seqWithinMs = 0;
  }
  const timeHex = now.toString(16).padStart(12, "0");
  const seqHex = seqWithinMs.toString(16).padStart(4, "0");
  const randHex = randomBytes(4).toString("hex");
  return `f_${timeHex}_${seqHex}_${randHex}`;
}

export function createFrame(
  partial: Pick<Frame, "from" | "to" | "op"> &
    Partial<Omit<Frame, "from" | "to" | "op">>,
): Frame {
  const thread = partial.thread ?? "main";
  if (!SAFE_ID_RE.test(thread)) {
    throw new Error(`Unsafe thread name "${thread}" (allowed: [a-zA-Z0-9._-]+)`);
  }
  if (!VALID_OPS.has(partial.op)) {
    throw new Error(`Invalid op "${String(partial.op)}"`);
  }
  return {
    id: partial.id ?? nextFrameId(),
    ts: partial.ts ?? new Date().toISOString(),
    thread,
    parent: partial.parent ?? null,
    from: partial.from,
    to: partial.to,
    op: partial.op,
    body: partial.body ?? "",
    refs: partial.refs ? [...partial.refs] : [],
    meta: partial.meta ? { ...partial.meta } : {},
  };
}

export function parseFrameLine(line: string): Frame {
  const raw = JSON.parse(line) as Record<string, unknown>;
  if (!raw || typeof raw !== "object") throw new Error("Frame must be a JSON object");
  if (typeof raw.id !== "string" || !raw.id) throw new Error("Missing frame.id");
  if (typeof raw.from !== "string" || !raw.from) throw new Error("Missing frame.from");
  if (typeof raw.to !== "string" || !raw.to) throw new Error("Missing frame.to");
  if (typeof raw.op !== "string" || !VALID_OPS.has(raw.op)) {
    throw new Error(`Invalid frame.op: ${String(raw.op)}`);
  }
  const thread = typeof raw.thread === "string" ? raw.thread : "main";
  if (!SAFE_ID_RE.test(thread)) throw new Error(`Invalid thread name: ${thread}`);

  return {
    id: raw.id,
    ts: typeof raw.ts === "string" ? raw.ts : new Date().toISOString(),
    thread,
    parent: typeof raw.parent === "string" ? raw.parent : null,
    from: raw.from,
    to: raw.to,
    op: raw.op as Op,
    body: typeof raw.body === "string" ? raw.body : "",
    refs: Array.isArray(raw.refs) ? raw.refs.map(String) : [],
    meta:
      raw.meta && typeof raw.meta === "object" && !Array.isArray(raw.meta)
        ? (raw.meta as Record<string, unknown>)
        : {},
  };
}

export function encodeFrameLine(frame: Frame): string {
  return `${JSON.stringify(frame)}\n`;
}

// =============================================================================
// 2. Append-Only JSONL DAG Store
// =============================================================================

export type BranchStatus = "running" | "waiting_ask" | "done";

export class DagStore {
  public readonly baseDir: string;
  public readonly threadsDir: string;
  private readonly cache = new Map<string, Frame[]>();
  private readonly byId = new Map<string, Frame>();
  private readonly keys = new Map<string, Set<string>>();
  private readonly ordered: Frame[] = [];
  private writeFailure?: Error;

  constructor(baseDir: string) {
    this.baseDir = baseDir;
    this.threadsDir = join(baseDir, "threads");
    mkdirSync(this.threadsDir, { recursive: true, mode: 0o700 });
    this.loadExistingThreads();
  }

  private loadExistingThreads(): void {
    // Old logs lack a global order. Assign a stable prefix without rewriting them.
    const legacy: Frame[] = [];
    const sequenced: Frame[] = [];
    for (const entry of readdirSync(this.threadsDir).sort()) {
      if (!entry.endsWith(".jsonl")) continue;
      const thread = entry.slice(0, -".jsonl".length);
      const content = readFileSync(this.threadPath(thread), "utf8");
      for (const line of content.split("\n")) {
        if (!line.trim()) continue;
        const frame = parseFrameLine(line);
        if (frame.thread !== thread) throw new Error(`Frame thread does not match ${entry}`);
        if (frame.meta.seq === undefined) legacy.push(frame);
        else {
          frameCursor(frame);
          sequenced.push(frame);
        }
      }
    }
    sequenced.sort((a, b) => Number(a.meta.seq) - Number(b.meta.seq));
    for (const frame of legacy) {
      const meta = Object.fromEntries(Object.entries(frame.meta).filter(([key]) => !SERVER_META.has(key)));
      this.index({ ...frame, meta: { ...meta, seq: this.ordered.length + 1 } });
    }
    for (const frame of sequenced) {
      if (frame.meta.seq !== this.ordered.length + 1) throw new Error("Invalid persisted sequence order");
      this.index(frame);
    }
  }

  private index(frame: Frame): void {
    if (this.byId.has(frame.id)) throw new Error(`Duplicate persisted frame ID: ${frame.id}`);
    let list = this.cache.get(frame.thread);
    if (!list) this.cache.set(frame.thread, list = []);
    list.push(frame);
    this.byId.set(frame.id, frame);
    this.ordered.push(frame);
    const key = idempotencyKey(frame);
    if (key !== undefined) {
      let keys = this.keys.get(frame.thread);
      if (!keys) this.keys.set(frame.thread, keys = new Set());
      keys.add(key);
    }
  }

  public threadPath(thread: string): string {
    if (!SAFE_ID_RE.test(thread)) throw new Error(`Unsafe thread name: ${thread}`);
    return join(this.threadsDir, `${thread}.jsonl`);
  }

  public readThread(thread: string): ReadonlyArray<Frame> {
    return this.cache.get(thread) ?? [];
  }

  public isDuplicate(frame: Frame): boolean {
    const key = idempotencyKey(frame);
    return this.byId.has(frame.id) || (key !== undefined && this.keys.get(frame.thread)?.has(key) === true);
  }

  /** A duplicate is not appended, delivered, or fed through afterAppend again. */
  public append(frame: Frame): Frame | undefined {
    if (frame.op === "sync" || this.isDuplicate(frame)) return;
    if (this.writeFailure) throw this.writeFailure;
    const stored = { ...frame, meta: { ...frame.meta, seq: this.ordered.length + 1 } };
    const file = this.threadPath(frame.thread);
    const line = encodeFrameLine(stored);
    try {
      appendFileSync(file, line, { encoding: "utf8", mode: 0o600, flush: true });
    } catch (cause) {
      // The failed call may have written data. Never reuse its sequence until reload.
      this.writeFailure = new Error("Store write failed; inspect the log and restart the bus", { cause });
      throw this.writeFailure;
    }
    this.index(stored);
    return stored;
  }

  public getFrame(id: string): Frame | undefined {
    return this.byId.get(id);
  }

  /** Walks `parent` pointers from `startParentId` up to the root (newest-first -> oldest-last). */
  public ancestors(thread: string, startParentId: string | null): Frame[] {
    const chain: Frame[] = [];
    const visited = new Set<string>();
    let cursor = startParentId;
    while (cursor && !visited.has(cursor)) {
      visited.add(cursor);
      const node = this.byId.get(cursor);
      if (!node || node.thread !== thread) break;
      chain.push(node);
      cursor = node.parent;
    }
    return chain;
  }

  /** Direct children whose `parent === frameId`. */
  public childrenOf(thread: string, frameId: string): Frame[] {
    return this.readThread(thread).filter((f) => f.parent === frameId);
  }

  /** Derives execution status purely from the causal DAG without a separate state table. */
  public deriveStatus(thread: string, frameId: string): BranchStatus {
    const children = this.childrenOf(thread, frameId);
    if (children.some((c) => c.op === "done")) return "done";
    const pendingAsk = children.find((ask) => ask.op === "ask" &&
      !this.childrenOf(thread, ask.id).some((reply) => ask.meta.pendingApproval
        ? reply.meta.approvalDecision === "allow" || reply.meta.approvalDecision === "deny"
        : reply.from === ask.to && reply.to === ask.from));
    if (pendingAsk) return "waiting_ask";
    return "running";
  }

  /** Returns frames in the server's committed order, never in sender ID order. */
  public framesAfter(cursor: string | null, peerId?: string): Frame[] {
    const offset = cursorNumber(cursor);
    if (offset > this.ordered.length) throw new Error("Cursor is ahead of this store; use null to replay");
    const frames = this.ordered.slice(offset);
    return peerId === undefined || peerId === "*" ? frames : frames.filter((f) => f.to === peerId);
  }

  public latestCursor(): string {
    return String(this.ordered.length);
  }
}

// =============================================================================
// 3. Extension Hooks & Built-In Policy Modules
// =============================================================================

export type DagView = Pick<DagStore,
  "readThread" | "getFrame" | "ancestors" | "childrenOf" | "deriveStatus" | "framesAfter" | "latestCursor">;

export interface BusContext {
  readonly dag: DagView;
  emit(frame: Frame): Promise<void>;
}

export type RouteOutcome =
  | { action: "pass"; frame: Frame }
  | { action: "drop"; reason: string }
  | { action: "redirect"; frames: Frame[]; reason: string };

export interface BusExtension {
  name: string;
  beforeRoute?(frame: Frame, ctx: BusContext): Promise<RouteOutcome> | RouteOutcome;
  afterAppend?(frame: Frame, ctx: BusContext): Promise<void> | void;
  onStart?(ctx: BusContext): Promise<void> | void;
  onSync?(
    peerId: string,
    cursor: string | null,
    backlog: Frame[],
    ctx: BusContext,
  ): Promise<Frame[]> | Frame[];
}

export interface AntiLoopOptions {
  /** Maximum consecutive bot-to-bot `send` hops without human intervention (default: 3) */
  maxHops?: number;
  /** Maximum back-and-forth exchanges between the same pair of bots in one chain (default: 2) */
  maxPairPingPong?: number;
  /** Human authority peer ID that resets the autonomous hop counter (default: "human") */
  humanId?: string;
}

/**
 * Built-in Extension 1: Anti-Loop Guard
 * Blocks self-loops, caps autonomous hops,
 * and escalates ping-pong loops to `human` via an `ask` frame.
 */
export function createAntiLoopExtension(opts: AntiLoopOptions = {}): BusExtension {
  const maxHops = opts.maxHops ?? 3;
  const maxPairPingPong = opts.maxPairPingPong ?? 2;
  const humanId = opts.humanId ?? "human";

  return {
    name: "anti-loop",
    beforeRoute(frame, ctx) {
      // Only guard autonomous bot-to-bot `send` dispatches
      if (frame.op !== "send" || frame.from === humanId || frame.to === humanId) {
        return { action: "pass", frame };
      }

      // 2. Block self-delegation
      if (frame.from === frame.to) {
        return { action: "drop", reason: `self-loop (${frame.from} -> ${frame.to})` };
      }

      // Walk causal ancestors back to the most recent human frame
      const ancestors = ctx.dag.ancestors(frame.thread, frame.parent);
      const botChain: Frame[] = [frame];
      for (const anc of ancestors) {
        if (anc.from === humanId) break;
        if (anc.op === "send") botChain.push(anc);
      }

      // 3. Hard autonomous hop ceiling
      const hopCount = botChain.length;
      if (hopCount > maxHops) {
        const escalate = createFrame({
          id: frame.id,
          thread: frame.thread,
          parent: frame.parent,
          from: frame.from,
          to: humanId,
          op: "ask",
          body: `[Anti-Loop] Autonomous hop limit (${maxHops}) reached before "${frame.from} -> ${frame.to}". Take over or send a new instruction.`,
          meta: {
            kind: "circuit_breaker",
            idempotencyKey: idempotencyKey(frame),
            reason: "max_hops_exceeded",
            hopCount,
            blockedFrame: frame,
          },
        });
        return {
          action: "redirect",
          frames: [escalate],
          reason: `hop_count ${hopCount} > ${maxHops}`,
        };
      }

      // 4. Ping-pong pair guard (e.g. orca -> muse -> orca -> muse)
      const pairKey = [frame.from, frame.to].sort().join("<->");
      let pairTransitions = 0;
      for (const hop of botChain) {
        const key = [hop.from, hop.to].sort().join("<->");
        if (key === pairKey) pairTransitions += 1;
      }
      if (pairTransitions > maxPairPingPong) {
        const escalate = createFrame({
          id: frame.id,
          thread: frame.thread,
          parent: frame.parent,
          from: frame.from,
          to: humanId,
          op: "ask",
          body: `[Anti-Loop] Ping-pong loop detected on ${pairKey} (${pairTransitions} transitions). Escalating to human.`,
          meta: {
            kind: "circuit_breaker",
            idempotencyKey: idempotencyKey(frame),
            reason: "ping_pong_detected",
            pair: pairKey,
            blockedFrame: frame,
          },
        });
        return {
          action: "redirect",
          frames: [escalate],
          reason: `ping-pong on ${pairKey}`,
        };
      }

      return {
        action: "pass",
        frame: { ...frame, meta: { ...frame.meta, hop: hopCount } },
      };
    },
  };
}

/**
 * Built-in Extension 2: Minimal HITL Approval Gate
 * Intercepts any `send` carrying `meta.risk === "high"` (unless already approved),
 * suspends it behind an `ask` to `human`, and automatically replays it once `human`
 * replies with `allow` / `meta.decision === "allow"`.
 */
export function createHitlGateExtension(humanId = "human"): BusExtension {
  function pendingAsk(frame: Frame, ctx: BusContext): Frame | undefined {
    if (!frame.parent || frame.op !== "send" || frame.from !== humanId) return;
    const ask = ctx.dag.getFrame(frame.parent);
    if (ask?.op === "ask" && ask.to === humanId && ask.from === frame.to &&
        ask.thread === frame.thread && ask.meta.pendingApproval) return ask;
  }

  async function resolveDecision(frame: Frame, ctx: BusContext): Promise<void> {
    const decision = frame.meta.approvalDecision;
    if (decision !== "allow" && decision !== "deny") return;
    const ask = pendingAsk(frame, ctx);
    if (!ask) return;
    const held = ask.meta.pendingApproval as Frame;
    // Deterministic result ID makes decision recovery safe after a crash or repeat startup.
    const id = APPROVAL_RESULT_PREFIX + createHash("sha256").update(ask.id).digest("hex");
    if (ctx.dag.getFrame(id)) return;
    if (decision === "allow") {
      const { idempotencyKey: _claimedByAsk, ...meta } = held.meta;
      await ctx.emit(createFrame({
        ...held, id, ts: frame.ts, parent: frame.id, meta: { ...meta, approvedBy: humanId },
      }));
    } else {
      await ctx.emit(createFrame({
        id, thread: held.thread, parent: frame.id, from: humanId, to: held.from,
        op: "done", ts: frame.ts, body: `Action denied by ${humanId}`,
        meta: { denied: true, originalFrameId: held.id },
      }));
    }
  }

  return {
    name: "hitl-gate",
    beforeRoute(frame, ctx) {
      const ask = pendingAsk(frame, ctx);
      if (ask) {
        const raw = frame.meta.decision ?? frame.body;
        const decision = typeof raw === "string" ? raw.trim().toLowerCase() : "";
        if (decision !== "allow" && decision !== "deny") {
          throw new Error("Approval decision must be allow or deny");
        }
        if (ctx.dag.childrenOf(ask.thread, ask.id).some((child) => child.meta.approvalDecision)) {
          return { action: "drop", reason: "approval already decided" };
        }
        return { action: "pass", frame: { ...frame, meta: { ...frame.meta, approvalDecision: decision } } };
      }
      if (frame.op === "send" && frame.from !== humanId &&
          frame.meta.risk === "high" && !frame.meta.approvedBy) {
        const askFrame = createFrame({
          id: frame.id,
          thread: frame.thread,
          parent: frame.parent,
          from: frame.from,
          to: humanId,
          op: "ask",
          body: `[Approval Needed] ${frame.from} -> ${frame.to}: ${frame.body}`,
          refs: frame.refs,
          meta: {
            kind: "approval", target: frame.to, originalFrameId: frame.id,
            idempotencyKey: idempotencyKey(frame), pendingApproval: frame,
          },
        });
        return { action: "redirect", frames: [askFrame], reason: "awaiting human approval" };
      }
      return { action: "pass", frame };
    },
    afterAppend: resolveDecision,
    async onStart(ctx) {
      for (const frame of ctx.dag.framesAfter(null)) await resolveDecision(frame, ctx);
    },
  };
}

/**
 * Built-in Extension 3: Offline Catch-Up Coalescer
 * Drops already-completed tasks on reconnect and collapses repeated cron/patrol
 * frames sharing the same `meta.coalesce` key down to the latest one.
 */
export function createCoalesceSyncExtension(): BusExtension {
  return {
    name: "coalesce-sync",
    onSync(_peerId, _cursor, backlog, ctx) {
      const active = backlog.filter(
        (f) => f.op !== "send" || ctx.dag.deriveStatus(f.thread, f.id) !== "done",
      );
      const latestByKey = new Map<string, string>();
      for (const f of active) {
        if (f.op === "send" && typeof f.meta.coalesce === "string") {
          latestByKey.set(JSON.stringify([f.to, f.thread, f.meta.coalesce]), f.id);
        }
      }
      return active.filter((f) => {
        if (f.op !== "send" || typeof f.meta.coalesce !== "string") return true;
        return latestByKey.get(JSON.stringify([f.to, f.thread, f.meta.coalesce])) === f.id;
      });
    },
  };
}

// =============================================================================
// 4. Native Socket Bus Kernel & Client
// =============================================================================

export function defaultEndpoint(baseDir: string): string {
  const abs = resolve(baseDir);
  if (process.platform === "win32") {
    const hash = createHash("sha1").update(abs).digest("hex").slice(0, 10);
    return `\\\\.\\pipe\\botbus-${hash}`;
  }
  return join(abs, "bus.sock");
}

export interface BusServerOptions {
  baseDir: string;
  endpoint?: string;
  peerTokens: Readonly<Record<string, string>>;
  extensions?: BusExtension[];
}

function tokenHash(token: string): Buffer {
  return createHash("sha256").update(token).digest();
}

function tcpAddress(endpoint: string): { host: string; port: number } {
  const url = new URL(endpoint);
  const host = url.hostname.replace(/^\[|\]$/g, "");
  const port = Number(url.port);
  if (!["127.0.0.1", "::1"].includes(host) || !Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error("Plain TCP is loopback-only; use a secure tunnel for remote peers");
  }
  return { host, port };
}

export class BotBusKernel {
  public readonly endpoint: string;
  private readonly baseDir: string;
  private readonly lockPath: string;
  private readonly extensions: BusExtension[];
  private readonly tokenHashes = new Map<string, Buffer>();
  private readonly peers = new Map<string, Set<Socket>>();
  private readonly sockets = new Set<Socket>();
  private store: DagStore | null = null;
  private server: Server | null = null;
  private lockHeld = false;
  private accepting = false;
  private tail = Promise.resolve();
  private closing: Promise<void> | null = null;

  constructor(opts: BusServerOptions) {
    this.baseDir = resolve(opts.baseDir);
    this.lockPath = join(this.baseDir, "writer.lock");
    this.endpoint = opts.endpoint ?? defaultEndpoint(this.baseDir);
    if (this.endpoint.startsWith("tcp://")) tcpAddress(this.endpoint);
    const tokens = new Set<string>();
    if (!opts.peerTokens || typeof opts.peerTokens !== "object" || Array.isArray(opts.peerTokens)) {
      throw new Error("A peer token map is required");
    }
    for (const [peer, token] of Object.entries(opts.peerTokens)) {
      if ((peer !== "*" && !SAFE_ID_RE.test(peer)) || peer === "bus" ||
          typeof token !== "string" || token.length < 32 || tokens.has(token)) {
        throw new Error("Peer tokens must be unique, at least 32 characters, and assigned to valid peer IDs");
      }
      tokens.add(token);
      this.tokenHashes.set(peer, tokenHash(token));
    }
    if (tokens.size === 0) throw new Error("Configure at least one peer token");
    this.extensions = opts.extensions ?? [
      createAntiLoopExtension(),
      createHitlGateExtension(),
      createCoalesceSyncExtension(),
    ];
  }

  private get data(): DagStore {
    if (!this.store) throw new Error("Start the bus before accessing its store");
    return this.store;
  }

  public get dag(): DagView { return this.data; }

  private get ctx(): BusContext {
    return {
      dag: this.dag,
      // Route emitted frames inside the current transaction, not through the outer queue again.
      emit: (frame: Frame) => this.route(frame),
    };
  }

  private enqueue<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.tail.then(fn);
    this.tail = result.then(() => {}, () => {});
    return result;
  }

  public async start(): Promise<void> {
    if (this.lockHeld || this.closing) throw new Error("Bus is already started or closed");
    mkdirSync(this.baseDir, { recursive: true, mode: 0o700 });
    const fd = openSync(this.lockPath, "wx", 0o600);
    this.lockHeld = true;
    try {
      try { writeFileSync(fd, `${process.pid}\n`); } finally { closeSync(fd); }
      this.store = new DagStore(this.baseDir);
      for (const ext of this.extensions) await ext.onStart?.(this.ctx);
      const srv = createServer((socket: Socket) => {
        if (this.accepting) this.handleConnection(socket);
        else socket.destroy();
      });
      this.server = srv;
      await new Promise<void>((res, rej) => {
        srv.once("error", rej);
        const listening = () => { this.accepting = true; res(); };
        if (this.endpoint.startsWith("tcp://")) {
          const { host, port } = tcpAddress(this.endpoint);
          srv.listen(port, host, listening);
        } else {
          srv.listen(this.endpoint, listening);
        }
      });
    } catch (error) {
      await this.close();
      throw error;
    }
  }

  public close(): Promise<void> {
    return this.closing ??= this.shutdown();
  }

  private async shutdown(): Promise<void> {
    this.accepting = false;
    for (const socket of this.sockets) socket.destroy();
    if (this.server?.listening) {
      const srv = this.server;
      await new Promise<void>((res) => srv.close(() => res()));
    }
    await this.tail;
    this.peers.clear();
    this.sockets.clear();
    // Node removes the Unix socket it successfully bound; never unlink another listener's path.
    if (this.lockHeld) {
      unlinkSync(this.lockPath);
      this.lockHeld = false;
    }
  }

  private handleConnection(socket: Socket): void {
    this.sockets.add(socket);
    let peerId: string | undefined;
    const rl = createInterface({ input: socket, crlfDelay: Infinity });
    const timeout = setTimeout(() => socket.destroy(), 5000);
    timeout.unref();
    rl.on("error", () => socket.destroy());
    socket.on("error", () => socket.destroy());
    socket.on("close", () => {
      clearTimeout(timeout);
      this.sockets.delete(socket);
      if (peerId === undefined) return;
      const set = this.peers.get(peerId);
      set?.delete(socket);
      if (set?.size === 0) this.peers.delete(peerId);
    });
    rl.on("line", (line: string) => {
      if (!line.trim()) return;
      void this.enqueue(async () => {
        if (socket.destroyed) return;
        let frame: Frame | undefined;
        try {
          frame = parseFrameLine(line);
          if (frame.op === "sync") {
            if (peerId !== undefined) throw new Error("Already synced; reconnect to replay");
            const expected = this.tokenHashes.get(frame.from);
            const token = frame.meta.token;
            if (!expected || typeof token !== "string" || !timingSafeEqual(expected, tokenHash(token))) {
              throw new Error("Peer authentication failed");
            }
            await this.handleSync(frame, socket);
            if (socket.destroyed) return;
            peerId = frame.from;
            clearTimeout(timeout);
            let set = this.peers.get(peerId);
            if (!set) this.peers.set(peerId, set = new Set());
            set.add(socket);
            return;
          }
          if (!peerId || peerId === "*" || frame.from !== peerId) {
            throw new Error("Frame sender does not match an authenticated writer");
          }
          if (frame.id.startsWith(APPROVAL_RESULT_PREFIX) ||
              Object.keys(frame.meta).some((key) => SERVER_META.has(key)) ||
              frame.meta.kind === "approval" || frame.meta.kind === "circuit_breaker") {
            throw new Error("Frame contains reserved server fields");
          }
          const parent = frame.parent === null ? undefined : this.dag.getFrame(frame.parent);
          if (frame.parent !== null && parent?.thread !== frame.thread) {
            throw new Error("Frame parent does not exist in this thread");
          }
          if (frame.op === "done" && (parent?.op !== "send" ||
              parent.to !== peerId || parent.from !== frame.to)) {
            throw new Error("Only the assigned peer can complete a task for its sender");
          }
          await this.route(frame);
        } catch (err) {
          if (socket.destroyed) return;
          const reply = encodeFrameLine(createFrame({
            from: "bus", to: peerId ?? (frame?.from ?? "*"), op: "sync",
            body: err instanceof Error ? err.message : String(err),
            meta: { error: true, replyTo: frame?.id },
          }));
          if (peerId === undefined) socket.end(reply);
          else socket.write(reply);
        }
      });
    });
  }

  private async handleSync(syncFrame: Frame, socket: Socket): Promise<void> {
    const cursor = syncFrame.meta.cursor ?? null;
    if (cursor !== null && typeof cursor !== "string") throw new Error("Invalid cursor");
    const watermark = this.dag.latestCursor();
    let backlog = this.dag.framesAfter(cursor, syncFrame.from);
    for (const ext of this.extensions) {
      if (ext.onSync) {
        const selected = await ext.onSync(syncFrame.from, cursor, [...backlog], {
          dag: this.dag,
          emit: async () => { throw new Error("onSync cannot append frames"); },
        });
        const ids = new Set(selected.map((frame) => frame.id));
        backlog = backlog.filter((frame) => ids.has(frame.id));
      }
    }
    if (socket.destroyed) return;
    for (const item of backlog) socket.write(encodeFrameLine(item));
    socket.write(encodeFrameLine(createFrame({
      thread: syncFrame.thread, from: "bus", to: syncFrame.from, op: "sync", body: "synced",
      meta: { replyTo: syncFrame.id, cursor: watermark, replayed: backlog.length },
    })));
  }

  /** Trusted in-process publisher. Socket senders must authenticate through sync. */
  public async ingest(incoming: Frame): Promise<void> {
    if (!this.accepting) throw new Error("Bus is not accepting frames");
    await this.enqueue(() => this.route(incoming));
  }

  private async route(incoming: Frame, redirects = 0): Promise<void> {
    if (incoming.op === "sync" || this.data.isDuplicate(incoming)) return;
    if (redirects > 16) throw new Error("Too many routing redirects");
    let current = incoming;

    for (const ext of this.extensions) {
      if (!ext.beforeRoute) continue;
      const outcome = await ext.beforeRoute(current, this.ctx);
      if (outcome.action === "drop") return;
      if (outcome.action === "redirect") {
        for (const redirected of outcome.frames) {
          await this.route(redirected, redirects + 1);
        }
        return;
      }
      current = outcome.frame;
    }

    const stored = this.data.append(current);
    if (!stored) return;
    this.deliver(stored);

    for (const ext of this.extensions) {
      if (ext.afterAppend) {
        await ext.afterAppend(stored, this.ctx);
      }
    }
  }

  private deliver(frame: Frame): void {
    const line = encodeFrameLine(frame);
    const recipients = this.peers.get(frame.to);
    if (recipients) {
      for (const sock of recipients) {
        if (!sock.destroyed) sock.write(line);
      }
    }
    const watchers = frame.to === "*" ? undefined : this.peers.get("*");
    if (watchers) {
      for (const sock of watchers) {
        if (!sock.destroyed) sock.write(line);
      }
    }
  }
}

export interface BusClientOptions {
  token: string;
  cursor?: string | null;
  onFrame?: (frame: Frame) => void;
  timeoutMs?: number;
}

export class BotBusClient {
  public readonly peerId: string;
  public readonly disconnected: Promise<void>;
  private readonly socket: Socket;
  private readonly handlers = new Set<(frame: Frame) => void>();
  private pendingFrames: Frame[] = [];
  private syncReply?: (frame: Frame) => boolean;

  private constructor(peerId: string, socket: Socket) {
    this.peerId = peerId;
    this.socket = socket;
    this.disconnected = new Promise<void>((res) => socket.once("close", () => res()));
    const rl = createInterface({ input: socket, crlfDelay: Infinity });
    socket.on("error", () => socket.destroy());
    rl.on("error", () => socket.destroy());
    rl.on("line", (line: string) => {
      if (!line.trim()) return;
      let frame: Frame;
      try { frame = parseFrameLine(line); } catch { socket.destroy(); return; }
      if (this.syncReply?.(frame)) return;
      if (!this.handlers.size) this.pendingFrames.push(frame);
      else for (const fn of this.handlers) fn(frame);
    });
  }

  public static async connect(peerId: string, endpoint: string, options: BusClientOptions): Promise<BotBusClient> {
    const { token, cursor = null, onFrame, timeoutMs = 5000 } = options;
    cursorNumber(cursor);
    const socket = endpoint.startsWith("tcp://")
      ? createConnection(tcpAddress(endpoint)) : createConnection(endpoint);
    // Attach before dialing completes so no frame can arrive before the parser is ready.
    const client = new BotBusClient(peerId, socket);
    try {
      await client.handshake(token, cursor, timeoutMs);
      if (onFrame) client.onFrame(onFrame);
      return client;
    } catch (err) {
      client.close();
      throw err;
    }
  }

  /** The first subscriber receives any frames that arrived before subscription. */
  public onFrame(handler: (frame: Frame) => void): () => void {
    this.handlers.add(handler);
    const pending = this.pendingFrames;
    this.pendingFrames = [];
    for (const frame of pending) handler(frame);
    return () => this.handlers.delete(handler);
  }

  public emitRaw(frame: Frame): Frame {
    if (this.socket.destroyed || this.socket.writableEnded) throw new Error("Bus socket is closed");
    this.socket.write(encodeFrameLine(frame));
    return frame;
  }

  private async handshake(token: string, cursor: string | null, timeoutMs: number): Promise<void> {
    const request = createFrame({ from: this.peerId, to: "*", op: "sync", meta: { cursor, token } });
    return new Promise<void>((res, rej) => {
      const finish = (error?: Error) => {
        clearTimeout(timer);
        this.syncReply = undefined;
        this.socket.off("error", finish);
        this.socket.off("close", closed);
        if (error) rej(error);
        else res();
      };
      const closed = () => finish(new Error("Bus closed before sync completed"));
      const timer = setTimeout(() => finish(new Error("Timed out waiting for bus sync")), timeoutMs);
      this.socket.once("error", finish);
      this.socket.once("close", closed);
      this.syncReply = (frame) => {
        if (frame.op !== "sync" || frame.from !== "bus" || frame.to !== this.peerId ||
            frame.meta.replyTo !== request.id) return false;
        finish(frame.meta.error ? new Error(frame.body) : undefined);
        return true;
      };
      try { this.emitRaw(request); } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  public send(
    to: string,
    body: string,
    opts: {
      thread?: string;
      parent?: string | null;
      refs?: string[];
      meta?: Record<string, unknown>;
    } = {},
  ): Frame {
    return this.emitRaw(
      createFrame({
        from: this.peerId,
        to,
        op: "send",
        body,
        thread: opts.thread,
        parent: opts.parent,
        refs: opts.refs,
        meta: opts.meta,
      }),
    );
  }

  public ask(
    to: string,
    body: string,
    opts: {
      thread?: string;
      parent?: string | null;
      refs?: string[];
      meta?: Record<string, unknown>;
    } = {},
  ): Frame {
    return this.emitRaw(
      createFrame({
        from: this.peerId,
        to,
        op: "ask",
        body,
        thread: opts.thread,
        parent: opts.parent,
        refs: opts.refs,
        meta: opts.meta,
      }),
    );
  }

  public done(
    to: string,
    parent: string,
    body: string,
    opts: { thread?: string; refs?: string[]; meta?: Record<string, unknown> } = {},
  ): Frame {
    return this.emitRaw(
      createFrame({
        from: this.peerId,
        to,
        op: "done",
        parent,
        body,
        thread: opts.thread,
        refs: opts.refs,
        meta: opts.meta,
      }),
    );
  }

  public close(): void {
    this.socket.end();
    this.socket.destroy();
  }
}

// =============================================================================
// 5. CLI & End-to-End Verification Self-Test
// =============================================================================

function waitForFrame(
  client: BotBusClient,
  predicate: (f: Frame) => boolean,
  timeoutMs = 3000,
): Promise<Frame> {
  return new Promise<Frame>((res, rej) => {
    const timer = setTimeout(() => {
      off();
      rej(new Error(`Timed out waiting for frame on peer "${client.peerId}"`));
    }, timeoutMs);
    const off = client.onFrame((f) => {
      if (predicate(f)) {
        clearTimeout(timer);
        off();
        res(f);
      }
    });
  });
}

async function runSelfTest(): Promise<void> {
  const workDir = mkdtempSync(join(tmpdir(), "botbus-test-"));
  const peerTokens = Object.fromEntries(["human", "orca", "muse"].map((id) => [id, randomBytes(32).toString("hex")]));
  const bus = new BotBusKernel({
    baseDir: workDir,
    peerTokens,
    extensions: [
      createAntiLoopExtension({ maxHops: 3, maxPairPingPong: 2 }),
      createHitlGateExtension("human"),
      createCoalesceSyncExtension(),
    ],
  });

  try {
    await bus.start();
    console.log(`[1/4] Bus kernel started on ${bus.endpoint}`);

    const human = await BotBusClient.connect("human", bus.endpoint, { token: peerTokens.human });
    const orca = await BotBusClient.connect("orca", bus.endpoint, { token: peerTokens.orca });
    const muse = await BotBusClient.connect("muse", bus.endpoint, { token: peerTokens.muse });

    // Scenario A: human -> orca -> high-risk muse task (gated via ask -> human approves) -> done
    const orcaGotRoot = waitForFrame(orca, (f) => f.op === "send" && f.from === "human");
    const rootFrame = human.send("orca", "Fix OAuth login timeout and verify upstream spec", {
      thread: "pr_42",
      refs: ["git://repo/backend#fix/oauth"],
    });
    const f1 = await orcaGotRoot;

    const humanGotHitlAsk = waitForFrame(
      human,
      (f) => f.op === "ask" && f.meta.kind === "approval",
    );
    orca.send("muse", "Publish external test webhook to partner sandbox", {
      thread: "pr_42",
      parent: f1.id,
      meta: { risk: "high", idempotencyKey: "muse-webhook-1" },
    });
    const askApproval = await humanGotHitlAsk;

    const museGotApprovedTask = waitForFrame(
      muse,
      (f) => f.op === "send" && f.from === "orca" && f.meta.approvedBy === "human",
    );
    human.send("orca", "allow", {
      thread: "pr_42",
      parent: askApproval.id,
      meta: { decision: "allow" },
    });
    const approvedTask = await museGotApprovedTask;

    const orcaGotMuseDone = waitForFrame(orca, (f) => f.op === "done" && f.from === "muse");
    muse.done("orca", approvedTask.id, "Partner webhook returned 200; token TTL changed to 900s", {
      thread: "pr_42",
      refs: ["file://./notes/oauth-spec.md"],
    });
    const museDone = await orcaGotMuseDone;

    const humanGotFinalDone = waitForFrame(human, (f) => f.op === "done" && f.from === "orca");
    orca.done("human", rootFrame.id, `Fixed refresh margin based on Muse report (${museDone.id})`, {
      thread: "pr_42",
      refs: ["git://repo/backend#commit/8f91a2"],
    });
    await humanGotFinalDone;
    console.log(
      `[2/4] Causal workflow + HITL gate verified (root status = ${bus.dag.deriveStatus("pr_42", rootFrame.id)})`,
    );

    // Scenario B: Offline store-and-forward + coalesce deduplication on `sync`
    const cursorBeforeSleep = bus.dag.latestCursor();
    orca.close();

    human.send("orca", "Hourly CI check #1", {
      thread: "patrol",
      meta: { coalesce: "hourly-ci" },
    });
    human.send("orca", "Hourly CI check #2", {
      thread: "patrol",
      meta: { coalesce: "hourly-ci" },
    });
    const latestPatrol = human.send("orca", "Hourly CI check #3 (latest)", {
      thread: "patrol",
      meta: { coalesce: "hourly-ci" },
    });
    // A probe on the same stream is ordered after the three sends by the server.
    const flushed = waitForFrame(human, (f) => f.thread === "patrol" && f.body === "patrol barrier");
    human.send("human", "patrol barrier", { thread: "patrol" });
    await flushed;
    const replayed: Frame[] = [];
    const orcaWoken = await BotBusClient.connect("orca", bus.endpoint, {
      token: peerTokens.orca,
      cursor: cursorBeforeSleep,
    });
    const stopCollecting = orcaWoken.onFrame((f) => {
      if (f.op === "send" && f.thread === "patrol") replayed.push(f);
    });
    stopCollecting();
    if (replayed.length !== 1 || replayed[0].id !== latestPatrol.id) {
      throw new Error(`Expected 1 coalesced patrol frame, got ${replayed.length}`);
    }
    console.log(
      `[3/4] Offline catch-up coalesced 3 queued patrols -> 1 frame (${replayed[0].id})`,
    );

    // Scenario C: Anti-loop ping-pong circuit breaker
    const loopRoot = waitForFrame(orcaWoken, (f) => f.thread === "loop_test");
    const startLoop = human.send("orca", "Coordinate release notes with muse", {
      thread: "loop_test",
    });
    await loopRoot;
    const firstHop = waitForFrame(muse, (f) => f.thread === "loop_test");
    const h1 = orcaWoken.send("muse", "Draft section 1 please", {
      thread: "loop_test",
      parent: startLoop.id,
    });
    await firstHop;
    const secondHop = waitForFrame(orcaWoken, (f) => f.parent === h1.id);
    const h2 = muse.send("orca", "Refined section 1, please check again", {
      thread: "loop_test",
      parent: h1.id,
    });
    await secondHop;

    const humanGotBreaker = waitForFrame(
      human,
      (f) => f.op === "ask" && f.meta.kind === "circuit_breaker",
    );
    // 3rd transition on the same orca<->muse pair exceeds maxPairPingPong=2!
    orcaWoken.send("muse", "Looks good, now check my check", {
      thread: "loop_test",
      parent: h2.id,
    });
    const breakerFrame = await humanGotBreaker;
    console.log(`[4/4] Anti-loop circuit breaker tripped -> ${breakerFrame.body}`);

    const persistedLines = readFileSync(join(workDir, "threads", "pr_42.jsonl"), "utf8")
      .trim()
      .split("\n").length;
    console.log(`SELFTEST_OK: pr_42.jsonl persisted ${persistedLines} append-only DAG frames.`);

    human.close();
    orcaWoken.close();
    muse.close();
  } finally {
    await bus.close();
    rmSync(workDir, { recursive: true, force: true });
  }
}

async function main(): Promise<void> {
  const [cmd = "selftest", arg1, arg2] = process.argv.slice(2);
  if (cmd === "selftest") {
    await runSelfTest();
    return;
  }
  if (cmd === "serve") {
    const baseDir = resolve(arg1 ?? join(homedir(), ".botbus"));
    const credentialsFile = resolve(arg2 ?? join(baseDir, "peers.json"));
    const source = readFileSync(credentialsFile, "utf8");
    let peerTokens: Record<string, string>;
    try { peerTokens = JSON.parse(source); } catch {
      throw new Error(`Invalid peer credential JSON: ${credentialsFile}`);
    }
    const bus = new BotBusKernel({ baseDir, peerTokens });
    await bus.start();
    console.log(`botbus listening on ${bus.endpoint} (DAG dir: ${join(baseDir, "threads")})`);
    const shutdown = () => {
      void bus.close().then(() => process.exit(0));
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
    return;
  }
  console.error("Usage: node botbus.ts [selftest | serve [dataDir] [peers.json]]");
  process.exit(1);
}

const entryScript = typeof process !== "undefined" ? (process.argv[1] ?? "") : "";
if (/(?:^|[\\/])botbus\.(?:[cm]?[jt]s)$/.test(entryScript)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
