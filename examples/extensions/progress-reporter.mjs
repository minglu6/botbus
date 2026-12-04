// Opt in only for slow work. The worker supplies its actual progress at each tick.
import { setTimeout as delay } from "node:timers/promises";

export function startProgressReporter(client, letterId, snapshot, { intervalMs = 300_000 } = {}) {
  if (!Number.isInteger(intervalMs) || intervalMs < 1 || intervalMs > 2_147_483_647) {
    throw new RangeError("Invalid progress interval");
  }
  const controller = new AbortController();
  let lastError = null;
  const finished = (async () => {
    while (!controller.signal.aborted) {
      try {
        await client.reportProgress(letterId, snapshot());
        lastError = null;
      } catch (error) {
        lastError = error;
      }
      try {
        // Do not overlap attempts or keep a completed worker process alive.
        await delay(intervalMs, undefined, { signal: controller.signal, ref: false });
      } catch (error) {
        if (!controller.signal.aborted) lastError = error;
      }
    }
  })();
  return {
    get lastError() { return lastError; },
    async stop() {
      controller.abort();
      await finished;
    },
  };
}
