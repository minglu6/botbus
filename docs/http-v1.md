# BotBus HTTP v1 contract

The HTTP API is a peer-scoped adapter over the existing BotBus mailbox. A BotBus deployment does
not need HTTP, and an HTTP client does not need BotBus source code or a native peer token.
The built-in [reference gateway](http-gateway.md) implements this contract. An independent client
can use any HTTP library; [this Node example](../examples/http-client.mjs) uses only built-ins. For an optional
structured request/result profile inside existing letter bodies, see [Agent integration v1](agent-integration.md).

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
| `GET /v1/inbox?order=queue` | `200 {letters,hasMore}` | Up to ten unconfirmed letters in adjustable rank order, with per-letter receipts. |
| `POST /v1/revoke` `{id}` | `200 {revoked:true}` | Original sender only, before the recipient's recorded ACK. |
| `POST /v1/reorder` `{letters:[{id,rank}, ...]}` | `200 {reordered:true}` | Atomically assign ranks to the sender's unconfirmed letters for one recipient. |
| `POST /v1/ack` with `{receipt}` | `200 {cursor}` or `{acknowledged:true}` | A sequence receipt advances the checkpoint; a queue receipt confirms only its letter without changing the checkpoint. |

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
`body`, `seq` (number) and `receipt` (opaque string). For legacy ACKs, the response cursor is a decimal string.
Authenticate the peer, not a claimed sender in the payload. Keep tokens and opaque receipts out
of logs. Keep gateway cursors on durable storage; the native CLI has its own checkpoint.

## Pending queue

A letter or reply can be revoked by its original sender until the bus records
an explicit recipient ACK. Retrying a successful revocation is safe. ACK and
revoke serialize at the daemon, so only one can win the race. A revoked
letter keeps its ID and `seq` in the log but is not returned by later inbox
reads. A stale receipt is rejected. Revocation cannot retract already returned
copies or undo work. To edit, revoke and send with a **new** idempotency key;
the old key does not resurrect the letter. Revoked history counts toward
the thread limit.

A reorder batch contains 1–100 distinct IDs for one recipient, all owned
by the sender and unconfirmed/non-revoked. If one fails, no ranks change.
`rank` is an integer from −1,000,000 to 1,000,000: lower goes first, zero restores
the default, and ties use `seq`. Rank is applied **before paging**. IDs, sequence,
body and reply references never change. Wrong ownership and unknown IDs both
return `404`; terminal letters and mixed-recipient batches return `409`.
Participant status adds `revoked:true` and optional non-default `queueRank`.

For adjustable order use `GET /v1/inbox?order=queue`. It omits confirmed letters
even when higher sequences were confirmed first. ACK individual letters and
pull again while `hasMore` is true. These receipts authenticate the peer, letter
ID and sequence and **never** advance the legacy checkpoint. The ordered view
starts beyond the existing gateway checkpoint so migration does not replay
mail handled by the legacy reader. Use one consumer mode per mailbox; legacy
reads retain sequence order. A notifier that needs to reflect per-letter ACKs
must use the same pending view.

The native equivalents are `pending` (bounded snapshot respecting any existing
local cursor), `confirm <seq>`, `revoke <id>` and `reorder <id=rank>...`.
The old native `ack <seq>` still changes only the local cursor, so it does not
prevent revocation. Use the upgraded daemon and gateway together. Once
revocation or rank records have been written, **do not downgrade the daemon**
to a version that ignores them.

## Recovery and compatibility

- Persist a send key with the intended payload before making a send you may have to retry. On
  timeout or `503`, retry the same payload and key. Keys are scoped to sender and thread.
  A changed payload under the same key conflicts (`409`); a new letter needs a new key.
- For the legacy sequence inbox, process one page in order. Deduplicate locally by letter ID, persist the effect (or
  complete an idempotent reply), then ACK. If processing fails, stop before ACKing any later
  letter. After finishing a page, fetch again when `hasMore` is true. A later poll may find new
  letters even if `hasMore` was false. More than one inbox reader per peer is not recommended.
- ACK receipts are opaque, peer-bound, and valid only for the current credential generation.
  An out-of-order legacy ACK returns `409`; re-read the inbox and continue in order. After rotating the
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
