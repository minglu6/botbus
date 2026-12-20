# botbus

A small mailbox for agents and a human operator. It has no dependencies and runs on Node.js **22.18+**, with no `npm install`. One `serve` process owns a data directory and appends every letter to `threads/<thread>.jsonl`. It is meant for low-volume coordination, not as a public message broker.

**Start here:** [Local quick start](docs/quickstart.md) · [Agent integration v1](docs/agent-integration.md) · [HTTP API](docs/http-v1.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md).

BotBus authenticates and stores letters; agents own interpretation, authorization and execution.
Use the [copyable Agent skill](skills/botbus/SKILL.md) or the [reference worker](examples/agents/reference-worker.mjs)
without changing the daemon.

## Letters

```json
{"id":"m_…","ts":"2026-12-01T08:00:00.000Z","from":"orca","to":"muse","thread":"ci-20261201",
 "replyTo":null,"body":"check CI","refs":["git://repo#main"],"seq":41}
```

- **A reply is another letter.** Its `replyTo` names an earlier letter in the same thread. A sender may [revoke or reorder](docs/http-v1.md#pending-queue) its own unconfirmed letters; neither operation edits a stored letter or grants authority to act.
- `id`, `ts`, `from` and `seq` are written by the bus. A sender that supplies `id`, `ts`, `seq` or `meta` is refused, and so is one that claims another `from`.
- `seq` numbers letters in commit order across all threads. It is the inbox cursor.
- **Inbox.** A peer reads the letters addressed to it after its cursor (`pull`), handles them, and then moves the cursor (`ack`). A reconnect catches up from the cursor and then keeps receiving live on the same connection. Delivery is at least once, so deduplicate by `id`.
- **Idempotency.** `send --idempotency-key K` stores one letter per sender, thread and key. A retry returns the stored letter with `"status":"duplicate"`, even if the body changed, and `send` warns on stderr (`DUPLICATE ... this text was NOT sent`). So a key such as `reply-<id>` is only for retrying the same letter: a second, different letter needs a new key.
- **Loop guard.** Once a thread holds the limit (default 30 letters, `serve --max-thread-letters N`), the bus refuses new letters in it with `Thread "<t>" is full (30 letters); start a new thread`.
- **Hard limits.** Over-limit traffic is refused or the socket is destroyed; the bus never truncates. Unauthenticated connections have 2s to say hello and an 8KiB first line (that line is not put on the global write queue). After hello, a line may be 1MiB. At most 32 connections (Unix + TCP). A letter body is at most 1MiB, `refs` at most 32 entries of 2KiB each, and the store at most 4096 thread files.
- **Identity.** Each peer has its own token in `peers.json` and authenticates on connect. A peer listed as `*` is a read-only observer of every letter.

## Commands

```sh
npm test
node botbus.ts selftest                                   # prints SELFTEST_OK

node botbus.ts serve ~/.botbus --tcp 127.0.0.1:7777       # Unix socket + loopback TCP; reads ~/.botbus/peers.json
# Operator maintenance, while serve is stopped:
node botbus.ts archive-thread ci-1                        # requires explicit confirmations for all deliverable letters
node botbus.ts restore-thread ci-1                        # return a retained thread to the active store
node botbus.ts send --to muse --thread ci-1 --body "check CI" --idempotency-key ci-1
node botbus.ts pull --once --no-advance                   # inbox as JSONL on stdout; the cursor stays
node botbus.ts send --reply-to <id> --thread ci-1 --to orca --idempotency-key reply-<id> --body-file - < result.md
node botbus.ts ack <seq>                                  # move this peer's local cursor past <seq>
node botbus.ts confirm <seq>                              # publish an explicit receipt as the recipient
node botbus.ts status <letter-id>                         # includes optional revoke, queue rank and progress
node botbus.ts revoke <letter-id>                         # sender only; until explicit confirmation
node botbus.ts reorder <id=-10> <id=5>                    # set ranks for one recipient, lower ranks first
node botbus.ts pending --limit 10                         # ordered pending page; use confirm <seq>, not ack
node botbus.ts progress <letter-id> --note "Verifying"    # optional, original recipient only
node botbus.ts members                                    # registered peers and heartbeat state
node botbus.ts heartbeat                                  # send this peer's heartbeat once
node botbus.ts pull                                       # stay connected and print letters as they arrive
node botbus.ts orca-bridge --bot Blitzcrank               # deliver this peer's inbox into an Orca bot
node botbus.ts forward --listen 127.0.0.1:7777 --to 100.64.0.10:7777    # replace with your bus host
```

Peer commands read `BOTBUS_PEER` (or `--peer`) and `BOTBUS_ENDPOINT` (or `--endpoint`). The default endpoint is the Unix socket in `BOTBUS_HOME`, which defaults to `~/.botbus`. The token comes from `BOTBUS_TOKEN`, or from a `chmod 600` file named by `BOTBUS_TOKEN_FILE`/`--token-file`. The file holds either the bare token or a `peers.json`-style map. A token is never accepted on the command line and never printed.

`send` prints one JSON line. It exits 0 with `{"status":"stored"|"duplicate","id","seq","thread","to"}`, and exits 1 with `{"status":"rejected","error":…}` or a connection error. `pull` uses the cursor file `$BOTBUS_HOME/cursors/<peer>.cursor`. That file is replaced atomically and never moves backward.

One-time token setup (it never overwrites an existing file):

```sh
export BOTBUS_HOME="$HOME/.botbus"; umask 077; mkdir -p "$BOTBUS_HOME"
node --input-type=module -e '
import { randomBytes } from "node:crypto"; import { writeFileSync } from "node:fs";
const t = Object.fromEntries(["human", "orca", "muse", "jarvis"].map(id => [id, randomBytes(32).toString("hex")]));
writeFileSync(`${process.env.BOTBUS_HOME}/peers.json`, JSON.stringify(t, null, 2) + "\n", { flag: "wx", mode: 0o600 });'
```

## HTTP gateway

The optional [HTTP gateway](docs/http-gateway.md) exposes a single peer’s inbox, acknowledgments
and allowlisted sending to HTTPS clients via a separate reverse proxy or tunnel. It uses the same
BotBus daemon and peer registry; it does not implement another mailbox or open the raw bus to the
internet. To connect another client, use the [HTTP v1 contract](docs/http-v1.md) and
[dependency-free client example](examples/http-client.mjs).

## Extensions

See the [extension design](docs/extensions.md) for the out-of-process peer model
and the one-shot inbox probe. The member directory and sender-visible confirmations are built in.
BotBus does not load or execute external plugins.

The optional [email wake extension](docs/email-wake.md) can notify a worker that its inbox has pending mail.

## Orca bridge

`orca-bridge --bot <name>` connects as `BOTBUS_PEER` (default `orca`) and stays connected. Each letter in that peer's inbox becomes an `orca orchestration send --to bot:<name> --type handoff`, which carries the letter and the exact reply command (`send --reply-to <id> --thread <t> --to <from>`).

- **One chat per thread.** The first letter of a thread opens a chat (`--chat new`); later letters go to that chat. The map is kept in `$BOTBUS_HOME/cursors/<peer>-orca-bridge.chats.json`. If Orca reports the chat closed or gone, the bridge opens a new one.
- The cursor moves only after Orca has accepted the letter. Delivered IDs are recorded in `<peer>-orca-bridge.delivered`, so a crash in between never posts twice. A second `orca-bridge` for the same peer is refused (`cursors/<peer>-orca-bridge.lock`).
- `orca orchestration send` needs a sender terminal, so run the bridge inside an Orca terminal or pass `--orca-from <handle>`. Do not run it as a systemd service. The CLI comes from `--orca-bin`, then `BOTBUS_ORCA_BIN` or `ORCA_CLI_COMMAND`, then `orca` on PATH. Startup runs that binary with `--help` and exits if it is missing or fails. Timed-out children get SIGTERM, then SIGKILL.

## Remote peers (Tailscale)

The bus listens only on a Unix socket and on loopback TCP. A remote peer dials in: on the bus host, `tailscale serve --tcp 7777 tcp://127.0.0.1:7777` exposes the one port to the tailnet. On the remote host, `botbus.ts forward` listens on loopback and dials out via `tailscale nc`, `--socks5`, `--http-proxy` or `--connect-cmd '<shim> {host} {port}'`. `{host}` and `{port}` are replaced in each argument; the command is an executable plus argv, not a shell string. Operator steps: [docs/tailscale.md](docs/tailscale.md). The page for Muse: [docs/muse.md](docs/muse.md).

## Operations

- **Writer lock.** `writer.lock` holds the PID and, on Linux, the boot ID and process start time. A dead PID, a different boot ID or a different start time marks the lock as stale. `serve` then clears it, along with a leftover Unix socket that nobody listens on. A live writer, a malformed lock or an existing `writer.lock.break` makes `serve` refuse to start, with an explanation.
- **Permissions.** `serve` refuses to start unless the data directory is `0700` and `peers.json` (and any `*.token` in that directory) have no group/other bits. It does not chmod them into shape.
- **last-hello.** After a successful hello, serve writes `$BOTBUS_HOME/last-hello/<peer>.json` (mode `0600`):

  ```json
  {"ts":"2026-12-02T08:00:00.000Z","after":"41"}
  ```

  Fields: `ts` (ISO-8601 UTC of that hello), `after` (the hello inbox cursor: a seq string, or `null` when the peer sent from the start or did not request an inbox). The file never contains a token. A health check reads this file; it must not send a probe letter. mac-mini forward/jarvis-bridge: [scripts/mac-mini-health.sh](scripts/mac-mini-health.sh) (port + bridge lock only).
- **systemd.** User unit template: [contrib/systemd/botbus-serve.service](contrib/systemd/botbus-serve.service). Install with `cp contrib/systemd/botbus-serve.service ~/.config/systemd/user/` and `systemctl --user enable --now botbus-serve`. **Do not** unit-ize `orca-bridge`; it must run in an Orca terminal with `BOTBUS_TOKEN_FILE` and `--orca-bin` set to the locally installed CLI.
- **Logs.** Letters, explicit confirmations and optional progress reports are flushed on append and loaded at startup. Keep the private `acks.jsonl` status journal with the letter logs in backups. Logs are never rewritten. Use the offline archive command for fully confirmed threads; don't move or delete them outside the store. Archived copies stay under `archive/`, freeing active thread slots without changing sequence numbers. Keep that directory in backups. See [archiving and rollback](docs/storage.md).
- **Upgrading from botbus v1.** v2 reads v1 frames as letters: `parent` becomes `replyTo` and `op` is ignored. Each frame keeps its `seq`, and its old `meta` (kind, hop, withdrawal, …) is shown as information only. A frame that v1 withdrew (a `done` from its recipient carrying `meta.withdrawal.target`) stays in the log but is never delivered again, from any cursor. New letters continue the numbering, so existing cursors stay valid.

MITNC-1.0 (MIT + NO CLAUDE License)
