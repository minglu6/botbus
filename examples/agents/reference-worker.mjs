import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";
import { createBotBusClient } from "../http-client.mjs";

const PROTOCOL = "botbus.agent/v1";
const MAX_BODY = 8 * 1024;
const ID = /^[A-Za-z0-9_.-]{1,128}$/;
const ACTION = /^[a-z][a-z0-9._-]{0,63}$/;
const object = (value) => value !== null && typeof value === "object" && !Array.isArray(value);
const keys = (value, expected) => object(value) && Object.keys(value).length === expected.length &&
  expected.every((key) => Object.hasOwn(value, key));

function parseRequest(body) {
  if (typeof body !== "string" || Buffer.byteLength(body) > MAX_BODY) return null;
  let message;
  try { message = JSON.parse(body); } catch { return null; }
  if (!object(message) || message.protocol !== PROTOCOL || message.type !== "request") return null;
  if (!keys(message, ["protocol", "type", "action", "input"]) ||
      typeof message.action !== "string" || !ACTION.test(message.action) || !object(message.input)) return {};
  return message;
}

function outcome(request) {
  const error = (code) => ({ status: "error", output: { code } });
  switch (request.action) {
    case "ping":
      return keys(request.input, []) ? { status: "ok", output: { message: "pong" } } : error("invalid_input");
    case "text.length": {
      const input = request.input;
      if (!keys(input, ["text"]) || typeof input.text !== "string" || Buffer.byteLength(input.text) > 4096) {
        return error("invalid_input");
      }
      return { status: "ok", output: { codePoints: Array.from(input.text).length, utf8Bytes: Buffer.byteLength(input.text) } };
    }
    case undefined:
      return error("invalid_request");
    default:
      return { status: "unsupported", output: { code: "action_not_supported" } };
  }
}

/**
 * Process a dedicated request mailbox. Sender policy comes from the operator,
 * not from a letter, and the only reference actions are pure computations.
 */
export async function runOnce(client, { peer, trustedSenders }) {
  if (typeof peer !== "string" || !ID.test(peer) || !(trustedSenders instanceof Set) ||
      trustedSenders.size === 0 || [...trustedSenders].some((id) => typeof id !== "string" || !ID.test(id) || id === peer)) {
    throw new Error("Configure the worker identity and trusted senders");
  }
  let processed = 0;
  for (let page = 0; page < 5; page++) {
    const batch = await client.inbox();
    if (!Array.isArray(batch.letters) || batch.letters.length > 10 || typeof batch.hasMore !== "boolean" ||
        (batch.hasMore && batch.letters.length === 0)) throw new Error("Invalid inbox response");
    for (const letter of batch.letters) {
      const request = parseRequest(letter?.body);
      if (!request || letter.to !== peer || !trustedSenders.has(letter.from) ||
          typeof letter.id !== "string" || !ID.test(letter.id) ||
          typeof letter.thread !== "string" || !ID.test(letter.thread) ||
          typeof letter.receipt !== "string" || !letter.receipt) {
        return { processed, blocked: true, hasMore: true };
      }
      const result = { protocol: PROTOCOL, type: "result", ...outcome(request) };
      const key = "agent-v1-" + createHash("sha256").update(letter.id).digest("hex");
      const sent = await client.send({
        to: letter.from, thread: letter.thread, replyTo: letter.id, key, body: JSON.stringify(result),
      });
      if (!["stored", "duplicate"].includes(sent?.status)) throw new Error("BotBus result not stored");
      const ack = await client.ack(letter.receipt);
      if (typeof ack?.cursor !== "string" || !/^\d+$/.test(ack.cursor)) throw new Error("BotBus ACK not recorded");
      processed++;
    }
    if (!batch.hasMore) return { processed, blocked: false, hasMore: false };
  }
  return { processed, blocked: false, hasMore: true };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const env = process.env;
    const opts = {
      peer: env.BOTBUS_AGENT_PEER,
      trustedSenders: new Set((env.BOTBUS_AGENT_TRUSTED_SENDERS ?? "").split(",").map((s) => s.trim()).filter(Boolean)),
    };
    const accessId = env.CF_ACCESS_CLIENT_ID;
    const accessSecret = env.CF_ACCESS_CLIENT_SECRET;
    if (Boolean(accessId) !== Boolean(accessSecret)) throw new Error("Supply both ingress credentials or neither");
    const extraHeaders = accessId ? { "CF-Access-Client-Id": accessId, "CF-Access-Client-Secret": accessSecret } : {};
    const result = await runOnce(createBotBusClient(env.BOTBUS_URL, env.BOTBUS_HTTP_TOKEN, extraHeaders), opts);
    console.log(JSON.stringify(result));
    if (result.blocked) process.exitCode = 2;
  } catch (error) {
    // Avoid dumping server messages, URLs, environment, or credentials.
    console.error(error?.status ? `BotBus request failed (HTTP ${error.status})` : "Worker failed; check configuration and gateway availability.");
    process.exitCode = 1;
  }
}
