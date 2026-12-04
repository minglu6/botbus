// Start and stop with the actual role worker, not a gateway health check.
import { startPeriodicReporter } from "./periodic-reporter.mjs";

export function startHeartbeatReporter(client, { intervalMs } = {}) {
  const env = process.env.BOTBUS_HEARTBEAT_INTERVAL_MS;
  return startPeriodicReporter(
    () => client.heartbeat(),
    intervalMs ?? (env === undefined ? 30_000 : Number(env)),
    "BOTBUS_HEARTBEAT_INTERVAL_MS",
  );
}
