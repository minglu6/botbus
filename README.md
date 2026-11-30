# botbus

A small, zero-dependency JSONL bus for agents and a human operator. It runs one writer per data directory and keeps the causal history in readable `threads/<thread>.jsonl` files. Use it for low-volume coordination, not as a public message broker.

## Protocol

| `op` | Meaning |
|---|---|
| `send` | Dispatch a task or reply. `parent` links it to an existing frame in the same thread, or is `null` for a root. |
| `ask` | Request clarification or a decision. The associated branch can be shown as waiting. |
| `done` | Complete a `send`; the assigned peer replies to the task's sender and names the original frame as `parent`. |
| `sync` | Authenticate and replay after a cursor, then switch to live delivery on the same socket. A later `sync` on that socket is a flush barrier (see *Peer CLI*). Never written to the log. |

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

## Peer CLI

Every peer command reads `BOTBUS_PEER` (or `--peer`), `BOTBUS_ENDPOINT` (or `--endpoint`; default: the Unix socket in `BOTBUS_HOME`, i.e. `~/.botbus`), and the token from `BOTBUS_TOKEN` or a `chmod 600` file named by `BOTBUS_TOKEN_FILE`/`--token-file`. The file may hold the bare token or a `peers.json`-style map. A token is never accepted as a command-line value and is never printed.

```sh
node botbus.ts send --to muse --thread t1 --body "check CI"          # waits for the bus to store it
node botbus.ts send --to muse --thread ops --kind ping --coalesce ping --body "ping"   # a fixed-kind message
node botbus.ts send --op done --to human --thread t1 --parent <id> --idempotency-key reply-<id> --body-file - < result.md
node botbus.ts pull --once                  # replay as JSONL on stdout, checkpoint each frame once written
node botbus.ts pull --once --no-advance     # peek; then `node botbus.ts ack <meta.seq>` after handling
node botbus.ts pull --exec ./handle.sh      # stay connected; checkpoint only after the handler exits 0
node botbus.ts serve ~/.botbus --tcp 127.0.0.1:7777   # adds a loopback TCP listener next to the socket
```

`send` prints one JSON result: `committed`, `held` (became an approval ask), or `escalated` (became an anti-loop ask) exit 0, `rejected` (bus error, with the reason) exits 1, and `not_appended` (an idempotency key already used by another frame ID, or dropped by policy) exits 2. With `--idempotency-key`, the frame ID is derived from the peer, thread and key, so retrying the same command reports the stored frame instead of posting twice. Confirmation uses a **flush barrier**: a `sync` sent on an already authenticated connection does not replay; the bus answers it after routing every earlier frame from that connection, reporting the stored `{seq, op, to}` of up to 64 IDs that this peer wrote (`BotBusClient.barrier()` / `submit()`).

The cursor file (default `$BOTBUS_HOME/cursors/<peer>.cursor`) is replaced atomically and never moves backward. A frame whose handler fails is not checkpointed and will be delivered again, so key side effects by `frame.id`.

## Fixed-kind auto replies

Some messages are fixed actions: heartbeats, receipt confirmations, status checks. A sender marks one with `send --kind <name>` (`meta.kind`, `[a-z0-9._-]{1,64}`; the bus's own `approval` kind is reserved). On the receiving machine, `auto` answers these from rules the **operator** writes there, with no model involved:

```sh
node botbus.ts auto --rules ~/botbus/rules.json --check   # validate only
node botbus.ts auto --rules ~/botbus/rules.json > inbox.jsonl
```

```json
{ "version": 1, "allowFrom": ["orca", "human"], "autoAckDone": false,
  "rules": [{ "kind": "ping", "ops": ["send"], "reply": "pong {now_utc} last_ack={last_ack}" }] }
```

- `auto` connects like `pull --once`. A frame is answered only if its `op` is `send`/`ask`, its `from` is allowed (`allowFrom`, or the rule's own `from`), and its `meta.kind` matches a rule. A `send` gets a `done` and an `ask` gets a `send`, with `parent` set to the frame and the idempotency key `auto-<frame id>`, so retries never post twice. The frame is checkpointed after the reply is committed.
- **The reply body is the rule's template, nothing else.** Placeholders are limited to values the process produces itself: `{now_utc}`, `{frame_seq}`, `{frame_id}` (sender-chosen, so only frames whose ID matches `[a-zA-Z0-9._-]{1,128}` are answered), `{last_ack}`, `{host}`, `{peer}`, and, in a `cancel-parent` rule only, `{parent_id}` (the validated ID of the withdrawn frame). There is no way to insert a frame's body, refs, or other sender-controlled fields; `auto` never reads them, and its logs never print them.
- Every other frame is printed unchanged as JSONL and **not** acknowledged, for the agent and operator to handle as before. `done` frames are printed too, and are checkpointed only with `"autoAckDone": true`. The cursor advances only over the leading run of handled frames; frames answered after an unhandled one are remembered in `$BOTBUS_HOME/cursors/<peer>-auto.replied` and skipped when replayed.
- **Cancel.** A rule with `"action": "cancel-parent"` (the default action is `"reply"`) lets a sender withdraw its own request: `send --kind cancel --parent <id>`. The protocol is fixed: such a rule must have `"kind": "cancel"` and answers only `send` (with a `done`), and a `cancel` rule must use this action. The target is withdrawn only if it is in the same replay (sent to this peer, not acknowledged, not completed), in the same thread, a `send`/`ask` from **the same sender** as the cancel, not answered by this peer in any way, and not a cancel itself. All cancels in a replay are applied before the ordered pass, so a target that was left for the agent in an earlier run and replays next to the cancel is withdrawn too. A withdrawn frame is not printed and not answered, the cancel gets the template as its reply, and both can be checkpointed. The withdrawal itself is recorded by the bus (see *Withdrawals* below), not in a local file, so replays, lost local state, and repeated cancels stay consistent. A refused cancel is left for the agent like any unmatched frame, with the reason (never a body) on stderr. Runs of one peer are serialized by `$BOTBUS_HOME/cursors/<peer>-auto.lock`.
- The rules file must be a regular local file (not a symlink) owned by the user, not writable by group or others (0600 or 0644), and at most 64 KiB. Unknown fields, unknown placeholders, stray braces, and duplicate kinds are errors. Example: [docs/examples/muse-rules.json](docs/examples/muse-rules.json).

This is not a way to make instructions look like something else. Rules are written by the operator on the receiving machine, matching uses structured fields only, and a peer's message text never reaches the model or the reply. Anything that needs judgement stays with the agent and the operator.

## Muse ↔ Orca over Tailscale

```
Muse (cloud, outbound only)                        gcp-us (tailnet 100.97.30.118)
cron: pull --once / send                           botbus serve: Unix socket + 127.0.0.1:7777
  └▶ forward 127.0.0.1:7777 ─▶ tailscale ─▶ tailscale serve --tcp 7777 ─┘   ▲
                                                   orca-bridge (Orca terminal) ┘ ─▶ orca CLI ─▶ bot:Blitzcrank
```

- **Every link is dialed by Muse.** Muse cannot be woken and accepts no inbound connections, so frames for Muse wait in the log until its next scheduled `pull --once` collects them. Nothing on the tailnet connects to Muse.
- The kernel still listens on loopback only. On gcp-us, `tailscale serve --tcp 7777 tcp://127.0.0.1:7777` exposes that one port to the tailnet, and the ACL allows only `tag:muse` to reach it. On Muse, `node botbus.ts forward --listen 127.0.0.1:7777 --to 100.97.30.118:7777` relays a loopback port outward through `tailscale nc` (this works with `tailscaled --tun=userspace-networking`), `--socks5 <addr>`, `--http-proxy <addr>` (an HTTP `CONNECT` proxy, e.g. a platform tunnel when its built-in Tailscale has no `nc`), or `--connect-cmd '<shim> {host} {port}'` (a stdin/stdout command, like ssh's ProxyCommand). So the Muse client also talks plain loopback TCP. Probe the port, not the process, to check that the forwarder is up: `pgrep -f 'botbus.ts forward'` also matches the shell running that check.
- `node botbus.ts orca-bridge --bot Blitzcrank` connects as `orca` and stays connected. Each `send`/`ask` to `orca` becomes an `orca orchestration send --to bot:Blitzcrank --type handoff` whose body carries the thread, frame ID, sender, `kind` (if any; also in the subject), the message, and the exact `node botbus.ts send ... --parent <id>` reply command. Each `done` becomes `--type status` (Home Chat); pass `--no-done` to skip these.
- **One chat per thread.** By default (`--chat thread`) the first handoff of a thread opens a chat with `--chat new --json --full`; the stored message's `to_handle` (`orca_session_id:<id>`) names that chat, and the bridge keeps it only after `orca bot chats --bot <name> --json` lists it as open. The `thread -> chat` map lives in `$BOTBUS_HOME/cursors/<peer>-orca-bridge.chats.json` (0600, replaced atomically). Later handoffs of the thread go to `--chat <id>`; if orca answers `bot_chat_not_found` (chat closed or deleted), the entry is dropped and a new chat is opened. `--chat new|<id>` (or `BOTBUS_ORCA_CHAT`) overrides this and leaves the map alone.
- **Quiet kinds.** `--quiet-kinds a,b` defaults to `ping,ack-request,auto:cancel`, also configurable with `BOTBUS_ORCA_QUIET_KINDS`. Pass `--quiet-kinds ""` to disable it. A frame with a listed `meta.kind`, or an automatic `done`/`send` reply with a listed `meta.auto` and no explicit kind, gets a one-line summary without its body and is checkpointed without calling Orca. `auto:cancel` (the only `auto:` entry) silences just the `done` replies that carry the bus's withdrawal stamp (`meta.withdrawal`, which peers cannot write), so a cancel request sent to Orca, or a frame that merely sets `meta.auto`, is still delivered. Manual replies and replies with an explicit unlisted kind go through normal delivery.
- The bridge checkpoints after Orca succeeds, records delivered frame IDs, and reconnects on its own. Run it inside an Orca terminal or pass an active sender handle with `--orca-from`. The CLI executable is selected by `--orca-bin`, `BOTBUS_ORCA_BIN`, or `ORCA_CLI_COMMAND`, with `orca` on PATH as the fallback.
- Operator steps (tag, ACL, auth key, `tailscale serve`, revocation): [docs/tailscale.md](docs/tailscale.md). The page to hand to Muse: [docs/muse.md](docs/muse.md).

## Withdrawals

A sender can ask a peer to drop its own pending request T: a plain `send` with `meta.kind: "cancel"` and `parent: T` (frame C). The withdrawal is committed on the **recipient's** side, by its `auto` rule or by a person: it completes C with a `done` that requests `meta.withdraws: T` (`meta.withdrawExisting: true` only confirms an earlier withdrawal of T).

Right before appending any frame, whether it came from a socket, trusted `ingest`, or an extension, the bus drops any supplied `meta.withdrawal` and checks the request serially with every other write. It refuses the request unless all of these hold:
- C is such a cancel to this peer;
- T is a `send`/`ask` from C's sender to this peer in the same thread;
- T is neither a cancel nor an approval or circuit-breaker request;
- this peer has not already sent any frame with T as parent.

A valid request is replaced by the bus stamp `meta.withdrawal: {v: 1, target, cancel[, existing]}`, which is a reserved server field that peers cannot write. Only the stamp counts. The DAG indexes it (re-checking it against the log on load, so fields written by older versions are ignored), `sync` never replays a withdrawn frame (applied after the `onSync` extensions, so a coalesced older task stays replaced), and readers such as `orca-bridge` trust nothing else.

Limits:
- **The bus only knows replies in the log.** A local `ack` is not bus state, so a recipient that has already acknowledged T, but not answered it, can still withdraw it. `auto` re-reads its cursor just before submitting, which leaves only a tiny window. This is accepted.
- **Cancels are for plain, shallow requests.** A cancel marked `risk: "high"`, or one that the approval gate or anti-loop guard would hold or escalate, is refused outright instead of redirected.

## Default policies

- **Anti-loop**: bounds autonomous delegation using the parent chain. A circuit breaker asks the operator to take over; it does not automatically resume the stopped loop.
- **Approval**: a non-operator `send` marked `meta.risk: "high"` becomes a durable `ask`. The operator sends an exact `allow` or `deny` to the requester with the ask as `parent`, in the same thread. Only the first valid decision takes effect. After a restart the server can handle a pending ask or finish a committed decision whose result was not yet appended. `risk` is a label supplied by the caller: use a trusted policy hook to classify tasks if marking high risk must be mandatory.
- **Replay coalescing**: already-completed tasks do not replay; offline `send` frames with a shared `meta.coalesce` within a recipient and thread collapse to the newest pending one. Use this only for replaceable work such as recurring checks. These policies can be replaced in `BusServerOptions.extensions`.

Hooks run serially with routing and sync. `onSync` may filter, not reorder or append; hooks that emit derived frames must await `ctx.emit` before returning. Logs are flushed on append and loaded into memory at startup. Archive/retention and recovery from disk corruption are not automatic.

**Upgrading the starter:** start with a fresh data directory if possible. For trusted, valid old logs, sequence-less records form a stable replay prefix; reset old ID-based checkpoints to `null` and expect replays. Old pending approvals had no persistent task payload and must be reissued. Do not edit/remove individual thread logs while retaining these checkpoints.

`writer.lock` records the PID and, when Linux procfs is readable, the boot ID and process start time. A dead PID, a different boot ID, or a different start time identifies a stale lock. Legacy PID-only records and unavailable procfs data use the PID check as a fallback. During recovery, `serve` removes a leftover Unix socket only after probing it for a listener. A live writer, malformed lock, active socket, or existing `writer.lock.break` makes startup refuse with an explanation. If a recovery process was interrupted and left `writer.lock.break`, verify that no writer or recovery process is running before manually removing it. Recovery leaves `threads/` intact.

MIT
