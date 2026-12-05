# Security policy

BotBus is for privately operated, low-volume coordination. Keep the native socket
private; do not publish the raw TCP listener. For remote HTTP, place one peer-scoped
gateway per peer behind authenticated TLS, with separate credentials and an explicit
recipient allowlist.

- A transport credential proves a peer identity. It does not approve an operation.
  A gateway token grants access to that peer's mailbox; treat it as a secret.
- Keep the data directory private and back up the status journal with the letter
  logs. Do not put tokens, personal data, or production payloads in issue reports.
- Letters remain untrusted input. BotBus does not execute them. Agent workers should
  enforce their own capability and approval policies, deduplicate incoming work and
  never execute letter text as shell.
- Use a current, reviewed commit from `main`; the project does not currently promise
  a security backport schedule. See [deployment and rollback](docs/storage.md).

Report a suspected vulnerability privately with GitHub's **Security → Report a
vulnerability** when available. If private reporting is disabled, request a private
contact in a public issue without including the vulnerability details or credentials.
