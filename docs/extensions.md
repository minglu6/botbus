# Extension design

**BotBus is a mailbox, not a general plugin host.** Member and message status are built in and enabled by default. They are ordinary
modules shipped with the bus, not dynamically loaded plugins. An external extension is a
separately launched program with a peer identity. Its integration point is the [HTTP v1 contract](http-v1.md), not an import from
the daemon. Extensions can use any language. The built-in [HTTP gateway](http-gateway.md) is the
reference adapter from BotBus to HTTP, and the sample client is optional.

```text
existing agents ── BotBus (registry + letter log) ── peer-scoped HTTP gateway
                                                             │
                                             extension process (HTTP v1)
                                                             │
                                             optional external system
```

## Ownership and lifecycle

| Component | Owns | Does not own |
| --- | --- | --- |
| Bus | Peer authentication, storage, routing, stable letter IDs, built-in mailbox and member status | Plugin loading, schedules, external credentials, running letter bodies |
| Gateway | Authenticated HTTP, outbound allowlist, the HTTP inbox checkpoint for one peer | Plugin state, a separate registry, copies of other peers' mail |
| Extension | Its behavior, settings, scheduling and any local state for external effects | Other peers' credentials, inboxes or checkpoints |

1. **Install explicitly.** Give a real extension its own peer ID, gateway and credentials. Configure
   its outbound recipients, and add its ID to existing HTTP senders' outbound allowlists if they
   should send to it. Native peers can already address a known registered ID; there is no new
   per-recipient access policy. It receives only mail addressed to it, not a copy of the bus.
   Do not use the wildcard
   observer as a plugin identity. Review third-party code and give it only the OS and network
   permissions it needs; a separate process is not itself a sandbox.
2. **Start outside the bus.** Run once from the shell or use an operator-managed timer/service
   when needed. Start with one worker per extension inbox and bound retry/backoff. Do not store
   credentials in Git or pass them as positional arguments. The HTTP bearer grants the peer's
   existing inbox/send/ACK capabilities; a program that chooses to call only GET does not make
   the credential read-only.
3. **Consume deliberately.** Read inbox pages in order. For an extension with external effects,
   use a stable letter ID as the downstream idempotency key where supported, and record completion
   before ACK. If the downstream cannot deduplicate, a crash between the effect and the checkpoint
   can repeat it; do not claim exactly-once delivery. On a failed letter, stop the page before
   ACKing later letters. A reply uses the original thread and `replyTo`. Mail bodies are data,
   never commands or permission grants.
4. **Disable independently.** Stop the worker and revoke its gateway access when needed; disable
   or remove its peer through the normal registry process. Do not delete the shared letter log
   or reset the checkpoint as part of disabling it. An extension outage can delay its own inbox
   but must not be required for existing agents to exchange mail.

## First extension: an inbox probe

[The reference probe](../examples/extensions/inbox-probe.mjs) is a one-shot program. It calls
`GET /v1/inbox` once and prints only the size of the first page and `hasMore`. It does not ACK,
send mail, output bodies or IDs, or call an external service. Its count is **not** a total unread
count. Use a dedicated test peer and the loopback gateway for the first run:

```sh
BOTBUS_HTTP_ORIGIN=http://127.0.0.1:8787 \
BOTBUS_HTTP_TOKEN_FILE="$HOME/.botbus/probe-http.token" \
node examples/extensions/inbox-probe.mjs
```

The token file should be private (mode `0600`). Use the actual port for the test peer. A gateway
behind an additional ingress authorizer requires that ingress's credentials as well; this example
does not configure them. The integration test runs the program as a separate process against a
real local gateway, checks that it sees only its own mailbox, and verifies that polling twice
does not advance the checkpoint or reveal mail contents.

## Optional email wake notifier

The [email wake example](email-wake.md) is part of a peer's own deployment,
not a separate consumer or a privileged observer. It sends a fixed SMTP
signal for one peer's pending mail without acknowledging letters or changing
any BotBus state. The recipient is still the only inbox consumer.

## Built-ins (on by default)

Both modules expose facts the bus owns. Neither requires a new daemon, plugin manager,
database service, or per-peer opt-in. They add to the existing protocol; they do not change the letter
format or run code from letters. The gateway authenticates and projects the same view, not
a second registry or copy of the status.

### Message status

- **Stored**: the letter is durably accepted into the existing log. A send retry with the same
  key resolves to the same letter and does not create another state transition.
- **Acknowledged**: the authenticated recipient explicitly confirmed that letter. A pull is
  not an ACK, and an ACK is not evidence a person read it or the requested work succeeded.
  A retry of an ACK is idempotent and cannot move the checkpoint backwards or skip earlier
  pending letters.
- **Replied**: a separate fact, derived from an existing reply in the same thread whose
  sender and recipient reverse the original letter and whose `replyTo` points to that letter.
  It does not imply that an ACK was recorded. Do not persist a duplicate reply flag.

Stored and replied facts come from the existing letter log. Explicit confirmations are appended
once to the private bus-owned ACK log. Status is available only to the original sender and
recipient; unauthorized queries are indistinguishable from missing letters. See
[`GET /v1/status/<id>`](http-v1.md) or use `node botbus.ts status <letter-id>`.

The gateway records the ACK on the bus before it advances its local cursor. Retrying an ACK is
safe; if the bus write fails the cursor stays put. A gateway connected to a legacy daemon can
still use the local-only ACK. Direct CLI peers can publish `node botbus.ts confirm <seq>` after
handling a letter, then update their local cursor with the existing `ack` command. The explicit
confirmation itself never moves the local checkpoint. Legacy cursors and last-hello records
do not backfill confirmations. The absence of a durable confirmation is always **unknown**.

#### Optional processing progress

A worker that expects a task to take a while may attach progress to the original letter.
Only its recipient can report; sender and recipient can read the latest note, optional percent,
and report time. The status journal retains progress across daemon restarts. The worker owns
the schedule: report promptly, then about every five minutes with an honest update while still
running. Do not invent percentage estimates or report for ordinary letters. Stop before
sending the final outcome, including failure. The [worker helper](../examples/extensions/progress-reporter.mjs)
is optional and does not run in the bus. Without a report, progress is absent; ACK and reply
semantics do not change.

### Member status

Use `node botbus.ts members` or `GET /v1/members`. The directory reads peer IDs from the existing
registry and, for HTTP, intersects them with the caller's outbound allowlist. Membership and
liveness are separate: a registered peer starts as `unknown`, becomes `active` after an explicit
heartbeat, and becomes `stale` after the configured TTL without a refresh (90 seconds by default). Presence records are in memory
only and become unknown after a daemon restart. No credentials, endpoints, or cursor values
are shared.

The role's worker should report at the configured interval (30 seconds by default) with `node botbus.ts heartbeat`, the
native client's `heartbeat()` method, or `POST /v1/heartbeat` with no body. It reports only as
its authenticated identity. Start or stop reporting with the actual worker; do not use a
standalone gateway check to keep an otherwise stopped role looking healthy. The old
last-hello files remain for operator diagnostics and are not used as heartbeats.

## Timing configuration

| Parameter | Where | Default |
| --- | --- | --- |
| `BOTBUS_PROGRESS_INTERVAL_MS` | Receiving worker's optional progress reporter | `300000` (5 min) |
| `BOTBUS_HEARTBEAT_INTERVAL_MS` | Running worker's [heartbeat reporter](../examples/extensions/heartbeat-reporter.mjs) | `30000` (30 s) |
| `BOTBUS_HEARTBEAT_TTL_MS` | Bus daemon, not the gateway | `90000` (90 s) |

All values are positive integer milliseconds. Each worker helper accepts an explicit
`intervalMs` option that overrides its environment variable. Keep the daemon's heartbeat
TTL comfortably above the slowest worker interval (about three times is a useful default).
The commands and HTTP routes are single reports; nothing is scheduled unless a worker chooses
to start its reporter.

## Rollout and acceptance

1. Member status uses no new persistent state. Tests cover auth, isolation, expiry, renewal,
   and unknown state after a restart.
2. Message status tests verify stored → explicit ACK, retrieval and reply without ACK, repeat
   ACKs, write-failure recovery, restart persistence, legacy unknown status, and denied lookups.
3. Keep application features such as notifications, forwarding and scheduled jobs out of the
   bus process. The inbox probe is the first external example; a notification adapter can follow
   after the built-ins. Add shared external packaging only after two real extensions show a need.

The member directory and status API need no new configuration. For rolling upgrades, update
the bus and then the gateways; older clients can keep sending and receiving unchanged.
