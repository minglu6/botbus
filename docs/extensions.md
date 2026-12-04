# Extension design

**BotBus is a mailbox, not a plugin host.** An extension is a separately launched program with
a peer identity. Its integration point is the [HTTP v1 contract](http-v1.md), not an import from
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
| Bus | Peer authentication, storage, routing to explicit recipients, stable letter IDs | Plugin loading, schedules, external credentials, running letter bodies |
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

## What we add next, and when

- First practical extension: a notification adapter receiving mail explicitly addressed to it.
  Prove failure recovery and deduplication on a test destination before enabling any real
  notification. A failed external delivery must leave the letter pending.
- A peer directory belongs in the bus protocol if needed, since the bus owns the registry.
  It is not a plugin-maintained roster and is not required to load extensions.
- Keep protocol compatibility in HTTP v1; add no separate plugin ABI now. Wait for at least two
  real extensions to expose repeated setup or packaging needs before adding shared tooling.
  No manifest, marketplace, event-hook registry, or dynamic loading in the daemon for this phase.
