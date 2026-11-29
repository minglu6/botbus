# botbus

A minimalist, zero-dependency JSONL bot-to-bot communication bus inspired by Pi's *"primitives, not features"* philosophy — built to connect local and cloud agents (such as Orca Bot, Meta Muse, and `pi --mode rpc`) without third-party message brokers or databases.

## Core Design

- **Single Wire Format (JSONL)**: Newline-delimited JSON across Unix Domain Sockets (macOS/Linux), Named Pipes (Windows), or TCP.
- **4 Primitives Only (`op`)**:
  - `send` — Dispatch an instruction, sub-task, or follow-up along a causal `parent` chain.
  - `ask` — Suspend the current branch and request human approval, takeover, or clarification.
  - `done` — Complete the parent task and return summary + workspace/file `refs`.
  - `sync` — Announce peer identity and replay missed frames after `meta.cursor`.
- **Append-Only Causal DAG**: Threads persist directly as plain-text `threads/<thread>.jsonl` files (`cat` / `jq` friendly). Execution state (`running` | `waiting_ask` | `done`) is derived from the DAG topology.
- **Pluggable Lifecycle Hooks**: Policy lives outside the kernel via `beforeRoute`, `afterAppend`, and `onSync` extensions:
  - `anti-loop` — Idempotency deduplication, self-loop blocking, autonomous hop ceiling, and ping-pong circuit breaking.
  - `hitl-gate` — Intercepts `meta.risk === "high"` dispatches into human `ask` frames and replays upon approval.
  - `coalesce-sync` — Deduplicates repeated cron/patrol messages while a node is asleep.

## Quick Start

Requires **Node.js 22.6+** (runs `.ts` natively with zero `npm install`), or `tsx` / `tsc` on older Node versions:

```bash
# Run end-to-end self-test (causal workflow, HITL gate, offline coalescing, anti-loop breaker)
node botbus.ts selftest

# Start the persistent local bus daemon (defaults to ~/.botbus)
node botbus.ts serve ~/.botbus
```

## Wire Frame Example

```json
{"id":"f_01937a_0000_9a1b2c3d","ts":"2026-11-28T00:00:00.000Z","thread":"pr_42","parent":null,"from":"human","to":"orca","op":"send","body":"Fix OAuth timeout","refs":["git://repo#fix/oauth"],"meta":{}}
```

## License

MIT
