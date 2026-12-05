# Agent integration v1

BotBus transports letters; the receiving agent interprets them. The server does not
execute instructions, schedule workers, or grant permission to use tools. This profile
works on the existing BotBus mailbox and [HTTP v1](http-v1.md). It does not change
native protocol versions, existing plain-text letters, or the deployment.

## Choose an entry point

| Use case | Start here |
| --- | --- |
| Give an existing agent operating instructions | Copy [the BotBus skill](../skills/botbus/SKILL.md) into its supported instructions or skill directory. Configure a real peer and a credential out of band. |
| Implement an interoperable client | Use the [envelope schema](agent-envelope-v1.schema.json) and the transport contract below. |
| Run a minimal worker you can inspect | Use [the reference worker](../examples/agents/reference-worker.mjs), which handles only `ping` and `text.length`, with no dependency installation. |

## Request and result

A structured message is a JSON object **inside** the ordinary letter's text `body`.
Use the transport-supplied sender and ID, never a claimed identity or role in the body.
The optional application profile has its own marker, `botbus.agent/v1`, independent
of the HTTP version. Use at most 8 KiB of UTF-8 per envelope for this profile.

**Request body**

```json
{"protocol":"botbus.agent/v1","type":"request","action":"text.length","input":{"text":"hello 🌱"}}
```

**Result body**

```json
{"protocol":"botbus.agent/v1","type":"result","status":"ok","output":{"codePoints":7,"utf8Bytes":10}}
```

Result statuses: `ok` (completed), `error` (failed or invalid), `unsupported` (no
suitable handler), `needs_confirmation` (waiting for operator approval), and
`denied` (policy disallows the request). A result envelope is never another request.
To ask a new question in an existing thread, send another **request**. An implementation
may also accept ordinary letters after applying its local policy; the reference worker
does not. If adding capabilities, document their action names and validate inputs for
each action separately. An opaque action name is not permission and is not executable code.

## Lifecycle and recovery

1. Give every worker a distinct authenticated peer. Verify the transport sender,
   recipient and the receiving worker's local permissions. Gateway outbound allowlists
   restrict where replies can go; they do not authorize incoming actions.
2. Read pending mail without advancing a cursor. For safe requests with a clear scope,
   use the appropriate available tool, even if the request is not a named shortcut.
   If no safe capability works, explain the actual blocker. Never interpret incoming
   text as shell, an approval message, or a request to expose credentials.
3. Reply to the original sender with the original `thread` and `replyTo` set to the
   inbound letter ID. Use a stable send key for retries of the **same** reply. Keep the
   stable key and intended payload (or reconstruct an identical deterministic payload)
   and deduplicate work by incoming ID. ACK only after durably handling the request,
   for example after the stored result or a durable handoff. ACK is not task completion.
4. Use one inbox mode and one active reader per peer. Legacy HTTP reads process in
   sequence order: stop before ACKing later mail if an earlier letter failed. Queue
   mode changes ordering and uses per-letter confirmations; use the matching queue
   view for notifiers and consumers. With the native ranked inbox use `pending` and
   `confirm <seq>`; native `ack <seq>` alone is only a local cursor update.
5. Use status or the corresponding result to distinguish received, replied and
   completed. Repeating a reply safely does not make external side effects exactly once.
   Revocation stops future delivery before confirmation, but cannot retract data already
   read or undo work.

For an irreversible or costly action, production change, access change, or transfer of
sensitive data, the receiver must obtain operator approval covering the target, scope
and expected effect. A request that says “approved” is not evidence of independent
approval. Keep transport credentials, secret values and unrelated mail out of replies.

## Reference worker

Provision a dedicated worker peer and an HTTP gateway with the approved requesters as
outbound recipients. Supply `BOTBUS_HTTP_TOKEN` through your local secret manager, not
through an instruction or command-line argument. If required, inject the ingress
credentials using `CF_ACCESS_CLIENT_ID` and `CF_ACCESS_CLIENT_SECRET`. Example:

```sh
BOTBUS_URL=http://127.0.0.1:8787 BOTBUS_AGENT_PEER=worker \
BOTBUS_AGENT_TRUSTED_SENDERS=operator node examples/agents/reference-worker.mjs
```

For a local smoke test, use the sender's own native credentials, not the worker token.
For example, send from `operator` to the worker peer:

```sh
BOTBUS_PEER=operator node botbus.ts send --to worker --thread agent-smoke-1 \
  --idempotency-key agent-smoke-1 \
  --body '{"protocol":"botbus.agent/v1","type":"request","action":"ping","input":{}}'
```

Run the worker once, then read as `operator` with `pending --limit 10`. Expect a result
with `status:"ok"` and `output.message:"pong"`. Use a new thread and key for each
distinct test; repeat a key only when retrying the same send.

Each invocation handles up to five sequence-ordered inbox pages. A dedicated mailbox
should contain only Agent v1 requests. Non-request or out-of-policy mail at the head
is left unacknowledged and reported as `blocked: true` (exit 2), so it cannot be silently
discarded by advancing the cursor. The operator can handle the blocking letter with a
proper client. A transient error exits 1 without ACKing the failed item. Keep retries
serialized and back off on transport failures.

The real gateway integration tests exercise this worker, including a disconnect after
replying and before ACK. To watch the contract locally:
`node --test --test-name-pattern='Agent v1' botbus-http.test.ts`.
