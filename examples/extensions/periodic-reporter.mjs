import { setTimeout as delay } from "node:timers/promises";

export function startPeriodicReporter(report, intervalMs, parameter) {
  if (!Number.isInteger(intervalMs) || intervalMs < 1 || intervalMs > 2_147_483_647) {
    throw new RangeError(parameter + " must be a positive integer in milliseconds");
  }
  const controller = new AbortController();
  let lastError = null;
  const finished = (async () => {
    while (!controller.signal.aborted) {
      try {
        await report();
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
