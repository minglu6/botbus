# Quick start: two local peers

Use Node.js 22.18 or later. Run this demo from the repository root. It uses a temporary
mailbox and a Unix socket; it does not use the network or your existing mailbox.

```bash
bash <<'BOTBUS_DEMO'
set -euo pipefail
umask 077
export BOTBUS_HOME="$(mktemp -d "${TMPDIR:-/tmp}/bb-demo.XXXXXX")"
unset BOTBUS_ENDPOINT BOTBUS_TOKEN
export BOTBUS_TOKEN_FILE="$BOTBUS_HOME/peers.json"
node --input-type=module -e '
import { randomBytes } from "node:crypto";
import { writeFileSync } from "node:fs";
const peers = Object.fromEntries(["operator", "worker"].map(id => [id, randomBytes(32).toString("hex")]));
writeFileSync(process.env.BOTBUS_TOKEN_FILE, JSON.stringify(peers), { flag: "wx", mode: 0o600 });'
node botbus.ts serve "$BOTBUS_HOME" &
bus_pid=$!
trap 'kill "$bus_pid" 2>/dev/null || true; wait "$bus_pid" 2>/dev/null || true; rm -rf -- "$BOTBUS_HOME"' EXIT
for i in {1..100}; do
  if BOTBUS_PEER=operator node botbus.ts members >/dev/null 2>&1; then break; fi
  sleep 0.05
done

sent=$(BOTBUS_PEER=operator node botbus.ts send --to worker --thread hello --body ping --idempotency-key ping-1)
id=$(printf '%s' "$sent" | node --input-type=module -e 'console.log(JSON.parse((await import("node:fs")).readFileSync(0, "utf8")).id)')
seq=$(printf '%s' "$sent" | node --input-type=module -e 'console.log(JSON.parse((await import("node:fs")).readFileSync(0, "utf8")).seq)')
BOTBUS_PEER=worker node botbus.ts pending --limit 1
BOTBUS_PEER=worker node botbus.ts send --to operator --thread hello --reply-to "$id" --body pong --idempotency-key pong-1
BOTBUS_PEER=worker node botbus.ts confirm "$seq"
BOTBUS_PEER=operator node botbus.ts status "$id"
BOTBUS_PEER=operator node botbus.ts pending --limit 1
BOTBUS_DEMO
```

You should see a reply in the same thread and a status with both `acknowledged: true`
and `replied: true`. The temporary mailbox is removed on exit.

Next: [HTTP gateway](http-gateway.md), [Agent integration v1](agent-integration.md),
or [storage and rollback](storage.md).
