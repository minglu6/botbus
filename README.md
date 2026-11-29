# botbus

A small, zero-dependency JSONL bus for agents and a human operator. It runs one writer per data directory and keeps the causal history in readable `threads/<thread>.jsonl` files. Use it for low-volume coordination, not as a public message broker.

## Protocol

| `op` | Meaning |
|---|---|
| `send` | Dispatch a task or reply. `parent` links it to an existing frame in the same thread, or is `null` for a root. |
| `ask` | Request clarification or a decision. The associated branch can be shown as waiting. |
| `done` | Complete a `send`; the assigned peer replies to the task's sender and names the original frame as `parent`. |
| `sync` | Authenticate and replay after a cursor, then switch to live delivery on the same socket. Never written to the log. |

`id` is a correlation key, **not** a position in the log. On append the kernel assigns `meta.seq` in commit order, including across threads. `sync` carries the cursor as a decimal string (`null` to replay from the beginning); the correlated `sync` response reports the replay boundary, not an application checkpoint. A reconnect never uses the sender's clock or ID order. The first `onFrame` subscriber also receives frames buffered before subscription.

Checkpoint `frameCursor(frame)` **after** successful application handling, in order. On reconnect, uncheckpointed frames can be delivered again. Use `frame.id` as an idempotency key for downstream side effects; botbus does not provide exactly-once execution or a durable publisher acknowledgement. `send()` returns the local frame, not confirmation of commit. To retry the same submission, reuse its frame ID or `meta.idempotencyKey` (unique within the thread). Rejected submissions can produce a `sync` error with `meta.replyTo` pointing at the rejected ID; an error is not a data frame and has no checkpoint.

## Run locally

Requires Node.js **22.18+**. No `npm install` needed.

```sh
npm test
node botbus.ts selftest

# One-time token setup (does not overwrite an existing peer file).
export BOTBUS_HOME="$HOME/.botbus"
umask 077
mkdir -p "$BOTBUS_HOME"
node --input-type=module -e '
import { randomBytes } from "node:crypto";
import { writeFileSync } from "node:fs";
const tokens = Object.fromEntries(["human", "orca", "muse"].map(id => [id, randomBytes(32).toString("hex")]));
writeFileSync(`${process.env.BOTBUS_HOME}/peers.json`, JSON.stringify(tokens, null, 2) + "\n", { flag: "wx", mode: 0o600 });'
node botbus.ts serve "$BOTBUS_HOME"
```

The server accepts `serve [dataDir] [peers.json]`. Peers use `BotBusClient.connect(peerId, endpoint, { token, cursor })`, `client.onFrame(handler)`, and `client.disconnected` to detect a closed connection. `defaultEndpoint(dataDir)` returns a Unix socket path or a Windows named pipe. A programmatic `tcp://127.0.0.1:PORT` or `tcp://[::1]:PORT` endpoint is plaintext and loopback only; reach it remotely only through an authenticated encrypted tunnel, with access to the tunnel endpoint controlled separately.

Provision one secret per peer. Give bots only their own tokens; keep the `human` token with the actual operator. An explicitly configured `*` credential is a **read-only observer of all threads**, including pending approvals. Treat the data directory, operator credential, process, and in-process extensions as trusted. Socket senders cannot claim another identity or set server-owned approval metadata. Do not commit or log credentials.

## Default policies

- **Anti-loop**: bounds autonomous delegation using the parent chain. A circuit breaker asks the operator to take over; it does not automatically resume the stopped loop.
- **Approval**: a non-operator `send` marked `meta.risk: "high"` becomes a durable `ask`. The operator sends an exact `allow` or `deny` to the requester with the ask as `parent`, in the same thread. Only the first valid decision takes effect. After a restart the server can handle a pending ask or finish a committed decision whose result was not yet appended. `risk` is a label supplied by the caller: use a trusted policy hook to classify tasks if marking high risk must be mandatory.
- **Replay coalescing**: already-completed tasks do not replay; offline `send` frames with a shared `meta.coalesce` within a recipient and thread collapse to the newest pending one. Use this only for replaceable work such as recurring checks. These policies can be replaced in `BusServerOptions.extensions`.

Hooks run serially with routing and sync. `onSync` may filter, not reorder or append; hooks that emit derived frames must await `ctx.emit` before returning. Logs are flushed on append and loaded into memory at startup. Archive/retention and recovery from disk corruption are not automatic.

**Upgrading the starter:** start with a fresh data directory if possible. For trusted, valid old logs, sequence-less records form a stable replay prefix; reset old ID-based checkpoints to `null` and expect replays. Old pending approvals had no persistent task payload and must be reissued. Do not edit/remove individual thread logs while retaining these checkpoints. If a forcibly killed writer leaves `writer.lock` and a Unix `bus.sock`, verify that no writer/listener is live before removing those stale files and restarting; do not remove `threads/`.

MIT
