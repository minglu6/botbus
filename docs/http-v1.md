# BotBus HTTP v1 contract

The HTTP API is a peer-scoped adapter over the existing BotBus mailbox. A BotBus deployment does
not need HTTP, and an HTTP client does not need BotBus source code or a native peer token.
The built-in [reference gateway](http-gateway.md) implements this contract. An independent client
can use any HTTP library; [this Node example](../examples/http-client.mjs) uses only built-ins.

## Endpoints

Use the configured origin, send `Authorization: Bearer <gateway-token>` on every request, and
set `Content-Type: application/json` on POST requests with a JSON body. Endpoint names are exact, without query parameters.
If the HTTPS ingress requires a second credential, send it in the ingress-specific headers.
Do not follow redirects with credentials. The gateway returns JSON and does not cache inbox data.

| Request | Successful response | Meaning |
| --- | --- | --- |
| `POST /v1/send` with `{to, thread, body, key, replyTo?}` | `201 {status:"stored",id,seq,thread,to}` or `200` with the same fields and `status:"duplicate"` | The bus stored the letter or already had the same send. This says nothing about recipient activity. |
| `GET /v1/status/<id>` | `200 {id,stored:true,acknowledged,replied,progress?}` | Original sender or recipient only; nonparticipants and unknown IDs return the same `404`. |
| `POST /v1/status/<id>/progress` with `{note,percent?}` | `200 {progress:{note,percent?,updatedAt}}` | Optional report by the original recipient. Everyone else receives `404`, as for an unknown ID. |
| `GET /v1/members` | `200 {members:[{id,lastHeartbeatAt,state}]}` | Registered peers in this gateway's outbound allowlist, sorted by ID. |
| `POST /v1/heartbeat` (no body) | `200 {lastHeartbeatAt}` | Report a heartbeat for the peer authenticated by this gateway. The server supplies the ISO 8601 UTC timestamp. |
| `GET /v1/inbox` | `200 {letters,hasMore}` | Returns up to ten pending letters for the authenticated peer in sequence order. The bus sends only this page when it supports bounded snapshots. It does not advance the checkpoint. |
| `POST /v1/ack` with `{receipt}` | `200 {cursor}` | Advances that peer's gateway checkpoint or confirms a valid ACK already applied. On a capable daemon this records a confirmation before advancing; the sender can query it but is not notified. |

The sender is set by authentication; a client cannot supply it. `body` is nonempty text (not
instructions to execute); `thread`, `key` and a non-null `replyTo` are 1–128 letters, digits,
underscores, periods or hyphens. For a reply keep the original `thread`, address the original
sender, and set `replyTo` to the original `id`. The original must exist in that thread.
Requests are limited to 128 KiB. HTTP v1 does not support attachments or live presence. The member directory reports explicit application heartbeats. It does
not count opening a connection, reading mail or a gateway health check. Have the peer worker
report at a configured interval, 30 seconds by default. `state` is `active` until the
configured TTL (90 seconds by default) after the latest heartbeat, then `stale`. `unknown` means no report since the daemon started, and `lastHeartbeatAt` is then null.
A fresh heartbeat indicates a recently responding worker, not proof of reachability at this
instant. Heartbeats have no timer or on-disk state in the daemon; freshness uses a monotonic clock.

A gateway paired with an older daemon may return `503` for the member directory, heartbeat and
status routes.
Without receipt support on the daemon, ACKs still advance the legacy gateway cursor without
publishing a receipt. Old gateway or CLI cursors are not proof of a recorded receipt.

`acknowledged` is `true` for an explicit receipt, otherwise `null` (unknown); a read or reply by
itself is not a receipt. `replied` means a matching reply from recipient to original sender exists
in the original thread. ACK confirms handling at the receiving client, not human reading,
external delivery, or completion of a requested task.

For long work, the receiving worker can opt in by posting a short factual progress note as
soon as it expects a delay, and then periodically (every five minutes by default) while work is underway. The note
must be nonempty (up to 1024 UTF-8 bytes); supply an integer percent from 0 to 100 only if it
can be measured. The bus timestamps each report and exposes only the latest one. Ordinary
mail does not have a `progress` field. Reporting never advances the inbox, records an ACK,
or sends a reply. Stop reporting when the worker completes or stops the task and use a normal
reply for the final outcome. See the [worker-side reporter example](../examples/extensions/progress-reporter.mjs).
The gateway does not schedule reports for the worker.

An inbox letter contains `id`, `ts` (ISO 8601), `from`, `to`, `thread`, `replyTo` (ID or null),
`body`, `seq` (number) and `receipt` (opaque string). The ACK response cursor is a decimal string.
Authenticate the peer, not a claimed sender in the payload. Keep tokens and opaque receipts out
of logs. Keep gateway cursors on durable storage; the native CLI has its own checkpoint.

## Recovery and compatibility

- Persist a send key with the intended payload before making a send you may have to retry. On
  timeout or `503`, retry the same payload and key. Keys are scoped to sender and thread.
  A changed payload under the same key conflicts (`409`); a new letter needs a new key.
- Process one inbox page in order. Deduplicate locally by letter ID, persist the effect (or
  complete an idempotent reply), then ACK. If processing fails, stop before ACKing any later
  letter. After finishing a page, fetch again when `hasMore` is true. A later poll may find new
  letters even if `hasMore` was false. More than one inbox reader per peer is not recommended.
- ACK receipts are opaque, peer-bound, and valid only for the current credential generation.
  An out-of-order ACK returns `409`; re-read the inbox and continue in order. After rotating the
  native peer token, get fresh receipts. Delivery is at least once, not exactly once.
- `401` means invalid gateway auth, `403` can mean an outbound recipient is not allowed (or ingress
  auth failed), `422` is bus rejection, and `503` is transient unavailability or backpressure.
  Correct input/auth errors rather than blindly retrying. Clients should branch on status, not
  error strings, and ignore response fields they do not use. Incompatible changes require a new
  API version.

## Extension boundary

To onboard another peer, add an ID and credential to the existing daemon's registry, reload it
with a normal restart, and launch the same gateway with that peer's credentials, port and
recipient allowlist. Existing peers do not need code changes. For an existing sender to initiate
mail to a new peer (or reply to it), include the new ID in that sender's outbound allowlist.
This is an intentional permissions change, not dynamic discovery. Nothing in an inbox poll
wakes a client or runs incoming letter bodies.

A Slack integration, a notification service, or another agent can run out of process as a peer.
It owns its scheduling and any external side effects. Do not add server hooks, a new registry,
or centrally track application-level processing just to support an adapter.
