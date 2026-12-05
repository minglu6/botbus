// Minimal HTTP v1 client. Works with any conforming HTTP gateway.
export function createBotBusClient(origin, token, extraHeaders = {}) {
  const base = new URL(origin);
  const loopback = base.protocol === "http:" && base.hostname === "127.0.0.1";
  if ((!loopback && base.protocol !== "https:") || base.username || base.password ||
      base.pathname !== "/" || base.search || base.hash) {
    throw new Error("Use an HTTPS origin (or http://127.0.0.1 for local development)");
  }
  if (!token) throw new Error("A BotBus HTTP bearer token is required");

  async function request(path, payload, method = payload === undefined ? "GET" : "POST") {
    const headers = new Headers(extraHeaders);
    headers.set("authorization", `Bearer ${token}`);
    if (payload !== undefined) headers.set("content-type", "application/json");
    const response = await fetch(new URL(path, base), {
      method,
      headers, redirect: "error", signal: AbortSignal.timeout(15_000),
      body: payload === undefined ? undefined : JSON.stringify(payload),
    });
    if (!response.ok) {
      // Don't include non-BotBus response bodies (e.g. from the reverse proxy).
      throw Object.assign(new Error(`BotBus HTTP ${response.status}`), { status: response.status });
    }
    return response.json();
  }

  return {
    inbox: () => request("/v1/inbox"),
    pending: () => request("/v1/inbox?order=queue"),
    revoke: (id) => request("/v1/revoke", { id }),
    reorder: (letters) => request("/v1/reorder", { letters }),
    members: () => request("/v1/members"),
    heartbeat: () => request("/v1/heartbeat", undefined, "POST"),
    status: (id) => request("/v1/status/" + encodeURIComponent(id)),
    reportProgress: (id, progress) => request("/v1/status/" + encodeURIComponent(id) + "/progress", progress),
    send: (letter) => request("/v1/send", letter),
    ack: (receipt) => request("/v1/ack", { receipt }),
  };
}
