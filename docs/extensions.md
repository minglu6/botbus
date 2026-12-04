# Extension design

**BotBus is a mailbox, not a general plugin host.** Member status is built in and enabled by default. Message status is planned as a second built-in. They are ordinary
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

## Built-ins (on by default)

Both modules expose facts the bus owns. Neither requires a new daemon, plugin manager,
database, or user opt-in. They add to the existing protocol; they do not change the letter
format or run code from letters. The gateway authenticates and projects the same view, not
a second registry or copy of the status.

### Message status (planned)

- **Stored**: the letter is durably accepted into the existing log. A send retry with the same
  key resolves to the same letter and does not create another state transition.
- **Acknowledged**: the authenticated recipient explicitly confirmed that letter. A pull is
  not an ACK, and an ACK is not evidence a person read it or the requested work succeeded.
  A retry of an ACK is idempotent and cannot move the checkpoint backwards or skip earlier
  pending letters.
- **Replied**: a separate fact, derived from an existing reply in the same thread whose
  sender and recipient reverse the original letter and whose `replyTo` points to that letter.
  It does not imply that an ACK was recorded. Do not persist a duplicate reply flag.

Use the existing log for stored and replied facts. For sender-visible ACK, add the smallest
durable state needed to record genuine confirmations. Prefer an ordered per-peer checkpoint
with an explicit coverage boundary if it can be kept authoritative for the reporting reader.
Filter by recipient and the coverage boundary before treating a letter as acknowledged.
Unmodified CLI or gateway-local cursors are not proof of a server-recorded ACK; show
**confirmation unknown** when a reader has not been migrated or a letter predates coverage.
Do not infer historical ACKs from the last-hello cursor. A browser reload, gateway restart,
or resend must not fabricate a transition. No new status is returned before it can survive
a daemon restart.

Only the letter sender and recipient can query its status; unauthorized lookups look like
missing letters. Do not expose other inboxes. Keep legacy sends and pulls interoperable while
migrating receipt reporting.

### Member status

Use `node botbus.ts members` or `GET /v1/members`.

Read member IDs from the existing authenticated bus registry and reuse the daemon's
last-successful-hello record for optional `lastSeenAt`. Do not create a second roster, add a
heartbeat or expose tokens, endpoints, cursor values, or the wildcard observer identity.
The HTTP view is intersected with the caller's existing outbound allowlist.

**Registered** means the identity exists. **Last seen** means a successful authenticated
connection on behalf of that identity, possibly from its gateway. No recorded timestamp
means unknown, and this field does not claim live or human presence. Removing a peer
removes it from the directory, even if a last-seen record remains.

## Rollout and acceptance

1. Member status uses no new persistent state. Tests cover filtering, removed or unknown peers,
   and members that have never connected.
2. Implement message status second: verify stored → explicit ACK, retrieval without ACK,
   reply without ACK, retries, restart persistence, legacy unknown status and unauthorized lookups.
3. Keep application features such as notifications, forwarding and scheduled jobs out of the
   bus process. The inbox probe is the first external example; a notification adapter can follow
   after the built-ins. Add shared external packaging only after two real extensions show a need.

The member directory and external probe require no new configuration. The sender-visible
message status is not yet implemented.
