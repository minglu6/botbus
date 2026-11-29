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
 * Compatible with Node >= 22.6 native TypeScript (`node botbus.ts`), `tsc` (ESM or CommonJS),
 * `tsx`, Bun, and Deno — with zero third-party packages.
 */

import { createHash, randomBytes } from "node:crypto";
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  unlinkSync,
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

let lastMs = 0;
let seqWithinMs = 0;

/** Generates a strictly monotonic, lexicographically time-sortable ID. */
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

  constructor(baseDir: string) {
    this.baseDir = baseDir;
    this.threadsDir = join(baseDir, "threads");
    mkdirSync(this.threadsDir, { recursive: true });
    this.loadExistingThreads();
  }

  private loadExistingThreads(): void {
    for (const entry of readdirSync(this.threadsDir)) {
      if (!entry.endsWith(".jsonl")) continue;
      const thread = entry.slice(0, -".jsonl".length);
      this.readThread(thread);
    }
  }

  public threadPath(thread: string): string {
    if (!SAFE_ID_RE.test(thread)) throw new Error(`Unsafe thread name: ${thread}`);
    return join(this.threadsDir, `${thread}.jsonl`);
  }

  public readThread(thread: string): Frame[] {
    const cached = this.cache.get(thread);
    if (cached) return cached;

    const file = this.threadPath(thread);
    const frames: Frame[] = [];
    if (existsSync(file)) {
      const content = readFileSync(file, "utf8");
      for (const line of content.split("\n")) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        const frame = parseFrameLine(trimmed);
        frames.push(frame);
        this.byId.set(frame.id, frame);
      }
    }
    this.cache.set(thread, frames);
    return frames;
  }

  public append(frame: Frame): Frame {
    if (frame.op === "sync") return frame; // Ephemeral control primitive; not stored in thread DAG
    const list = this.readThread(frame.thread);
    const existing = this.byId.get(frame.id);
    if (existing) return existing;

    appendFileSync(this.threadPath(frame.thread), encodeFrameLine(frame), "utf8");
    list.push(frame);
    this.byId.set(frame.id, frame);
    return frame;
  }

  public getFrame(id: string): Frame | undefined {
    return this.byId.get(id);
  }

  /** Walks `parent` pointers from `startParentId` up to the root (newest-first -> oldest-last). */
  public ancestors(thread: string, startParentId: string | null): Frame[] {
    this.readThread(thread);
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
    const pendingAsk = children.find(
      (c) => c.op === "ask" && this.childrenOf(thread, c.id).length === 0,
    );
    if (pendingAsk) return "waiting_ask";
    return "running";
  }

  /** Returns all stored frames strictly after `cursor` (sorted by monotonic `id`) addressed to `peerId`. */
  public framesAfter(cursor: string | null, peerId?: string): Frame[] {
    const all: Frame[] = [];
    for (const frames of this.cache.values()) {
      for (const f of frames) {
        if (cursor && f.id <= cursor) continue;
        if (peerId && f.to !== peerId) continue;
        all.push(f);
      }
    }
    all.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    return all;
  }

  public latestFrameId(): string | null {
    let latest: string | null = null;
    for (const id of this.byId.keys()) {
      if (!latest || id > latest) latest = id;
    }
    return latest;
  }
}

// =============================================================================
// 3. Extension Hooks & Built-In Policy Modules
// =============================================================================

export interface BusContext {
  readonly dag: DagStore;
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
 * Built-in Extension 1: Hard Anti-Loop & Idempotency Guard
 * Blocks self-loops, deduplicates `meta.idempotencyKey`, caps autonomous hops,
 * and escalates ping-pong loops to `human` via an `ask` frame.
 */
export function createAntiLoopExtension(opts: AntiLoopOptions = {}): BusExtension {
  const maxHops = opts.maxHops ?? 3;
  const maxPairPingPong = opts.maxPairPingPong ?? 2;
  const humanId = opts.humanId ?? "human";

  return {
    name: "anti-loop",
    beforeRoute(frame, ctx) {
      // 1. Deduplicate by idempotencyKey within the thread
      const idemKey = frame.meta.idempotencyKey;
      if (typeof idemKey === "string" && idemKey.length > 0) {
        const dup = ctx.dag
          .readThread(frame.thread)
          .find((f) => f.meta.idempotencyKey === idemKey);
        if (dup) {
          return { action: "drop", reason: `duplicate idempotencyKey "${idemKey}"` };
        }
      }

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
          thread: frame.thread,
          parent: frame.parent,
          from: frame.from,
          to: humanId,
          op: "ask",
          body: `[Anti-Loop] Autonomous hop limit (${maxHops}) reached before "${frame.from} -> ${frame.to}". Approve continuation or take over.`,
          meta: {
            kind: "circuit_breaker",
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
          thread: frame.thread,
          parent: frame.parent,
          from: frame.from,
          to: humanId,
          op: "ask",
          body: `[Anti-Loop] Ping-pong loop detected on ${pairKey} (${pairTransitions} transitions). Escalating to human.`,
          meta: {
            kind: "circuit_breaker",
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
  const heldByAskId = new Map<string, Frame>();

  return {
    name: "hitl-gate",
    beforeRoute(frame) {
      if (
        frame.op === "send" &&
        frame.from !== humanId &&
        frame.meta.risk === "high" &&
        !frame.meta.approvedBy
      ) {
        const askFrame = createFrame({
          thread: frame.thread,
          parent: frame.parent,
          from: frame.from,
          to: humanId,
          op: "ask",
          body: `[Approval Needed] ${frame.from} -> ${frame.to}: ${frame.body}`,
          refs: frame.refs,
          meta: { kind: "approval", target: frame.to, originalFrameId: frame.id },
        });
        heldByAskId.set(askFrame.id, frame);
        return {
          action: "redirect",
          frames: [askFrame],
          reason: "high-risk action gated for human approval",
        };
      }
      return { action: "pass", frame };
    },
    async afterAppend(frame, ctx) {
      if (frame.from !== humanId || frame.op !== "send" || !frame.parent) return;
      const held = heldByAskId.get(frame.parent);
      if (!held) return;

      const decision = String(frame.meta.decision ?? frame.body)
        .trim()
        .toLowerCase();
      heldByAskId.delete(frame.parent);

      if (decision === "allow" || decision.startsWith("allow")) {
        const { idempotencyKey: _dropOrigIdem, ...restMeta } = held.meta;
        await ctx.emit(
          createFrame({
            ...held,
            id: nextFrameId(),
            ts: new Date().toISOString(),
            parent: frame.id,
            meta: { ...restMeta, approvedBy: humanId },
          }),
        );
      } else {
        await ctx.emit(
          createFrame({
            thread: held.thread,
            parent: frame.id,
            from: humanId,
            to: held.from,
            op: "done",
            body: `Action denied by ${humanId}: ${frame.body}`,
            meta: { denied: true, originalFrameId: held.id },
          }),
        );
      }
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
        if (typeof f.meta.coalesce === "string") {
          latestByKey.set(f.meta.coalesce, f.id);
        }
      }
      return active.filter((f) => {
        if (typeof f.meta.coalesce !== "string") return true;
        return latestByKey.get(f.meta.coalesce) === f.id;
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
  extensions?: BusExtension[];
}

export class BotBusKernel {
  public readonly dag: DagStore;
  public readonly endpoint: string;
  private readonly extensions: BusExtension[];
  private readonly peers = new Map<string, Set<Socket>>();
  private server: Server | null = null;

  constructor(opts: BusServerOptions) {
    mkdirSync(opts.baseDir, { recursive: true });
    this.dag = new DagStore(opts.baseDir);
    this.endpoint = opts.endpoint ?? defaultEndpoint(opts.baseDir);
    this.extensions = opts.extensions ?? [
      createAntiLoopExtension(),
      createHitlGateExtension(),
      createCoalesceSyncExtension(),
    ];
  }

  private get ctx(): BusContext {
    return {
      dag: this.dag,
      emit: (frame: Frame) => this.ingest(frame),
    };
  }

  public async start(): Promise<void> {
    if (
      process.platform !== "win32" &&
      !this.endpoint.startsWith("tcp://") &&
      existsSync(this.endpoint)
    ) {
      unlinkSync(this.endpoint);
    }

    const srv = createServer((socket: Socket) => this.handleConnection(socket));
    this.server = srv;

    await new Promise<void>((resolveListen, rejectListen) => {
      srv.once("error", rejectListen);
      if (this.endpoint.startsWith("tcp://")) {
        const url = new URL(this.endpoint);
        srv.listen(Number(url.port), url.hostname, () => resolveListen());
      } else {
        srv.listen(this.endpoint, () => resolveListen());
      }
    });
  }

  public async close(): Promise<void> {
    for (const sockets of this.peers.values()) {
      for (const s of sockets) s.destroy();
    }
    this.peers.clear();
    if (this.server) {
      const srv = this.server;
      this.server = null;
      await new Promise<void>((res) => srv.close(() => res()));
    }
    if (
      process.platform !== "win32" &&
      !this.endpoint.startsWith("tcp://") &&
      existsSync(this.endpoint)
    ) {
      try {
        unlinkSync(this.endpoint);
      } catch {
        // Ignore cleanup race
      }
    }
  }

  private handleConnection(socket: Socket): void {
    const boundPeers = new Set<string>();
    const rl = createInterface({ input: socket, crlfDelay: Infinity });

    rl.on("line", (line: string) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      void (async () => {
        try {
          const frame = parseFrameLine(trimmed);
          if (frame.op === "sync") {
            this.registerPeer(frame.from, socket, boundPeers);
            await this.handleSync(frame, socket);
            return;
          }
          await this.ingest(frame);
        } catch (err) {
          const errFrame = createFrame({
            from: "bus",
            to: "*",
            op: "sync",
            body: err instanceof Error ? err.message : String(err),
            meta: { error: true },
          });
          socket.write(encodeFrameLine(errFrame));
        }
      })();
    });

    const cleanup = () => {
      for (const peerId of boundPeers) {
        const set = this.peers.get(peerId);
        if (set) {
          set.delete(socket);
          if (set.size === 0) this.peers.delete(peerId);
        }
      }
    };
    socket.on("close", cleanup);
    socket.on("error", cleanup);
  }

  private registerPeer(peerId: string, socket: Socket, bound: Set<string>): void {
    bound.add(peerId);
    let set = this.peers.get(peerId);
    if (!set) {
      set = new Set();
      this.peers.set(peerId, set);
    }
    set.add(socket);
  }

  private async handleSync(syncFrame: Frame, socket: Socket): Promise<void> {
    const cursor =
      typeof syncFrame.meta.cursor === "string" ? syncFrame.meta.cursor : null;
    let backlog = this.dag.framesAfter(cursor, syncFrame.from);

    for (const ext of this.extensions) {
      if (ext.onSync) {
        backlog = await ext.onSync(syncFrame.from, cursor, backlog, this.ctx);
      }
    }

    for (const item of backlog) {
      socket.write(encodeFrameLine(item));
    }

    const ack = createFrame({
      thread: syncFrame.thread,
      from: "bus",
      to: syncFrame.from,
      op: "sync",
      body: "synced",
      meta: {
        cursor: this.dag.latestFrameId(),
        replayed: backlog.length,
      },
    });
    socket.write(encodeFrameLine(ack));
  }

  /** Core routing pipeline: `beforeRoute` hooks -> DAG append -> live delivery -> `afterAppend` hooks. */
  public async ingest(incoming: Frame): Promise<void> {
    let current = incoming;

    for (const ext of this.extensions) {
      if (!ext.beforeRoute) continue;
      const outcome = await ext.beforeRoute(current, this.ctx);
      if (outcome.action === "drop") return;
      if (outcome.action === "redirect") {
        for (const redirected of outcome.frames) {
          await this.ingest(redirected);
        }
        return;
      }
      current = outcome.frame;
    }

    const stored = this.dag.append(current);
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
    const watchers = this.peers.get("*");
    if (watchers) {
      for (const sock of watchers) {
        if (!sock.destroyed) sock.write(line);
      }
    }
  }
}

export class BotBusClient {
  public readonly peerId: string;
  private readonly socket: Socket;
  private readonly handlers = new Set<(frame: Frame) => void>();

  constructor(peerId: string, socket: Socket) {
    this.peerId = peerId;
    this.socket = socket;
    const rl = createInterface({ input: socket, crlfDelay: Infinity });
    rl.on("line", (line: string) => {
      const trimmed = line.trim();
      if (!trimmed) return;
      const frame = parseFrameLine(trimmed);
      for (const fn of this.handlers) fn(frame);
    });
  }

  public static async connect(
    peerId: string,
    endpoint: string,
    cursor: string | null = null,
    onBacklogFrame?: (frame: Frame) => void,
  ): Promise<BotBusClient> {
    const socket = await new Promise<Socket>((res, rej) => {
      const s = endpoint.startsWith("tcp://")
        ? (() => {
            const u = new URL(endpoint);
            return createConnection(
              { host: u.hostname, port: Number(u.port) },
              () => res(s),
            );
          })()
        : createConnection(endpoint, () => res(s));
      s.once("error", rej);
    });

    const client = new BotBusClient(peerId, socket);
    if (onBacklogFrame) client.onFrame(onBacklogFrame);
    await client.sync(cursor);
    return client;
  }

  public onFrame(handler: (frame: Frame) => void): () => void {
    this.handlers.add(handler);
    return () => this.handlers.delete(handler);
  }

  public emitRaw(frame: Frame): Frame {
    this.socket.write(encodeFrameLine(frame));
    return frame;
  }

  public async sync(cursor: string | null = null): Promise<Frame> {
    return new Promise<Frame>((res) => {
      const off = this.onFrame((f) => {
        if (f.op === "sync" && f.from === "bus" && f.to === this.peerId) {
          off();
          res(f);
        }
      });
      this.emitRaw(
        createFrame({
          from: this.peerId,
          to: "*",
          op: "sync",
          meta: cursor ? { cursor } : {},
        }),
      );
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
  const workDir = join(tmpdir(), `botbus-test-${process.pid}-${Date.now()}`);
  const bus = new BotBusKernel({
    baseDir: workDir,
    extensions: [
      createAntiLoopExtension({ maxHops: 3, maxPairPingPong: 2 }),
      createHitlGateExtension("human"),
      createCoalesceSyncExtension(),
    ],
  });

  try {
    await bus.start();
    console.log(`[1/4] Bus kernel started on ${bus.endpoint}`);

    const human = await BotBusClient.connect("human", bus.endpoint);
    const orca = await BotBusClient.connect("orca", bus.endpoint);
    const muse = await BotBusClient.connect("muse", bus.endpoint);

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
    const cursorBeforeSleep = bus.dag.latestFrameId();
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
    await new Promise((r) => setTimeout(r, 40));

    const replayed: Frame[] = [];
    const orcaWoken = await BotBusClient.connect(
      "orca",
      bus.endpoint,
      cursorBeforeSleep,
      (f) => {
        if (f.op === "send" && f.thread === "patrol") replayed.push(f);
      },
    );
    if (replayed.length !== 1 || replayed[0].id !== latestPatrol.id) {
      throw new Error(`Expected 1 coalesced patrol frame, got ${replayed.length}`);
    }
    console.log(
      `[3/4] Offline catch-up coalesced 3 queued patrols -> 1 frame (${replayed[0].id})`,
    );

    // Scenario C: Anti-loop ping-pong circuit breaker
    const startLoop = human.send("orca", "Coordinate release notes with muse", {
      thread: "loop_test",
    });
    await new Promise((r) => setTimeout(r, 30));

    const h1 = orcaWoken.send("muse", "Draft section 1 please", {
      thread: "loop_test",
      parent: startLoop.id,
    });
    await new Promise((r) => setTimeout(r, 30));

    const h2 = muse.send("orca", "Refined section 1, please check again", {
      thread: "loop_test",
      parent: h1.id,
    });
    await new Promise((r) => setTimeout(r, 30));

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

    const persistedLines = readFileSync(bus.dag.threadPath("pr_42"), "utf8")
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
  const [cmd = "selftest", arg1] = process.argv.slice(2);
  if (cmd === "selftest") {
    await runSelfTest();
    return;
  }
  if (cmd === "serve") {
    const baseDir = resolve(arg1 ?? join(homedir(), ".botbus"));
    const bus = new BotBusKernel({ baseDir });
    await bus.start();
    console.log(`botbus listening on ${bus.endpoint} (DAG dir: ${bus.dag.threadsDir})`);
    const shutdown = () => {
      void bus.close().then(() => process.exit(0));
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
    return;
  }
  console.error("Usage: node botbus.ts [selftest | serve [dataDir]]");
  process.exit(1);
}

const entryScript = typeof process !== "undefined" ? (process.argv[1] ?? "") : "";
if (/(?:^|[\\/])botbus\.(?:[cm]?[jt]s)$/.test(entryScript)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
