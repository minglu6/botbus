// Opt in only for slow work. The worker supplies actual progress at each tick.
import { startPeriodicReporter } from "./periodic-reporter.mjs";

export function startProgressReporter(client, letterId, snapshot, { intervalMs } = {}) {
  const env = process.env.BOTBUS_PROGRESS_INTERVAL_MS;
  return startPeriodicReporter(
    () => client.reportProgress(letterId, snapshot()),
    intervalMs ?? (env === undefined ? 300_000 : Number(env)),
    "BOTBUS_PROGRESS_INTERVAL_MS",
  );
}
