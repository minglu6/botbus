// One-shot diagnostics: intentionally never sends or ACKs.
import { readFile } from "node:fs/promises";
import { createBotBusClient } from "../http-client.mjs";

async function main() {
  const { BOTBUS_HTTP_ORIGIN: origin, BOTBUS_HTTP_TOKEN_FILE: tokenFile } = process.env;
  if (!origin || !tokenFile) {
    throw new Error("Set BOTBUS_HTTP_ORIGIN and BOTBUS_HTTP_TOKEN_FILE");
  }
  const client = createBotBusClient(origin, (await readFile(tokenFile, "utf8")).trim());
  const { letters, hasMore } = await client.inbox();
  console.log(JSON.stringify({ pageCount: letters.length, hasMore }));
}

main().catch((error) => {
  // No tokens, URLs, filenames, or upstream response bodies in diagnostics.
  console.error(error.status ? `Inbox probe failed (HTTP ${error.status})` :
    "Inbox probe failed; check the origin, private token file, and gateway availability");
  process.exitCode = 1;
});
