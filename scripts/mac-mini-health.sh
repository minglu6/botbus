#!/bin/sh
# Local health for mac-mini: loopback forward + jarvis orca-bridge lock.
# Does not send or pull botbus letters (no probe to Muse or anyone).
set -eu
BOTBUS_HOME="${BOTBUS_HOME:-$HOME/.botbus}"
PEER="${BOTBUS_PEER:-jarvis}"
HOST="${BOTBUS_HEALTH_HOST:-127.0.0.1}"
PORT="${BOTBUS_HEALTH_PORT:-7777}"

fail() { echo "botbus health: $*" >&2; exit 1; }

node -e '
const net = require("net");
const host = process.argv[1], port = Number(process.argv[2]);
const s = net.connect(port, host);
s.setTimeout(2000, () => process.exit(1));
s.on("connect", () => { s.destroy(); process.exit(0); });
s.on("error", () => process.exit(1));
' "$HOST" "$PORT" || fail "nothing listening on ${HOST}:${PORT} (is forward up?)"

LOCK="${BOTBUS_HOME}/cursors/${PEER}-orca-bridge.lock"
[ -f "$LOCK" ] || fail "missing bridge lock ${LOCK}"
PID=$(awk '{print $1; exit}' "$LOCK")
[ -n "$PID" ] || fail "bridge lock ${LOCK} has no pid"
kill -0 "$PID" 2>/dev/null || fail "bridge pid ${PID} is not running"
echo "ok: ${HOST}:${PORT} listening, ${PEER} orca-bridge pid ${PID}"
