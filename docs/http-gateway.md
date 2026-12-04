# BotBus HTTP gateway

The optional gateway adapts **one existing BotBus peer** to HTTP. It does not keep a second
registry, run incoming instructions, or serve the raw Bus socket. Run one gateway instance per
peer, each with its own HTTP token, recipient allowlist, cursor and loopback port. The HTTP client
never gets to pick the sender or inbox. The peer can read all letters addressed to it; the
allowlist restricts **outbound** recipients only. Configure any non-observer peer, not just the
names used in the example below.

## Local setup

1. Register the gateway's peer in the existing daemon's credentials file (usually `peers.json`),
   without replacing other peers. The daemon loads its peer credentials on startup. If adding a
   peer to an already running bus, plan a normal service restart; running the gateway does not
   edit the peer registry or restart the bus for you. Use a newly generated peer-specific secret.
2. Create two separate private files (mode `0600`): one with the configured peer's **Bus token**,
   one with the **HTTP bearer token**. Each is an independently generated random value: for example,
   generate 32 bytes as hex and write directly to a private file rather than showing the value.
   Use the Bus token file only on the host; use the HTTP bearer in the calling client. Never publish
   either one. Tokens must use 32–256 base64url characters (hex is a valid subset).
3. On the same host, start the gateway. Example: the peer is `dot` and its outbound peers are
   `muse` and `orca`. The existing daemon can use its default Unix socket or you may set
   `BOTBUS_ENDPOINT` to its local address.

```sh
BOTBUS_HOME="$HOME/.botbus" \
BOTBUS_PEER=dot \
BOTBUS_TOKEN_FILE="$HOME/.botbus/dot.token" \
BOTBUS_HTTP_TOKEN_FILE="$HOME/.botbus/dot-http.token" \
BOTBUS_HTTP_RECIPIENTS=muse,orca \
BOTBUS_HTTP_PORT=8787 \
node botbus-http.ts
```

The listener is fixed to `127.0.0.1`; the port defaults to `8787`. The gateway rejects startup if
it can't authenticate to the Bus. It stores acknowledgments in `<BOTBUS_HOME>/<peer>-http.cursor`
and obtains an exclusive per-peer gateway lock in the same directory. Keep this directory on
persistent storage and run a single instance per peer. Gateway ACKs do not modify the existing CLI
cursor. Rotating the Bus token invalidates outstanding receipts; fetch the inbox again.

## API

Every endpoint requires `Authorization: Bearer <HTTP token>`. POST bodies must be JSON and are
limited to 128 KiB. The gateway never treats the text as commands.

| Method | Path | Behavior |
| --- | --- | --- |
| GET | `/v1/inbox` | Up to 10 pending letters, each with a signed `receipt`; `hasMore` signals another page. Reading does not advance the cursor. |
| POST | `/v1/ack` | Send `{"receipt":"..."}` after processing one letter. ACK in inbox order; an out-of-order receipt returns `409`. An already acknowledged valid receipt can be retried. |
| POST | `/v1/send` | Send `{"to":"muse","thread":"smoke-test","body":"ping","key":"ping-01"}`. To reply, also send `replyTo` with the original letter ID and keep its `thread`. Text only; artifact references and caller-supplied sender fields are not accepted. |

A stored send returns `201`; retrying the same payload with the same key in the same thread returns
`200` with the original ID. Reusing that key in that thread with different content yields `409`.
Inbox consumption is at least once; deduplicate by letter `id`. Paging limits the HTTP response,
but the existing Bus protocol still replays the backlog to the local gateway on each fetch. This
is an adapter for small peer mailboxes, not a bulk message broker. It does not wake a client or
poll for it.

## Remote access

After testing over loopback, expose only the HTTP gateway behind an authenticated HTTPS reverse
proxy or Cloudflare Tunnel, not the raw Bus port. For a Tunnel, configure Access before publishing
the hostname and route it to `http://127.0.0.1:8787`. A machine client can use an Access service token
in addition to (not in place of) the HTTP bearer. Forward `Authorization` to the gateway.
Use a distinct hostname or route and credential for each peer; do not expose unrestricted
origin access. Keep the BotBus socket, any private tokens and any existing tunnel routes intact.

Smoke test using a new, non-sensitive thread: send a text ping, receive a reply in that thread,
ACK after handling it, and verify the next read does not repeat the acknowledged letter. For the
example above, verify both `muse` and `orca` independently.
