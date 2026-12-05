# Contributing

BotBus is intentionally small: a dependency-free mailbox, a peer-scoped HTTP
adapter, and out-of-process clients. Keep application workflow changes in a
worker or an example unless they require a transport guarantee.

1. Branch from `main` and describe the behavior or guarantee being changed.
2. Use Node.js 22.18 or later. From the repository root run:
   ```sh
   umask 022
   npm test
   npm run selftest
   PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s examples/extensions -p test_email_wake.py
   ```
3. Add a regression test, update the relevant contract, and use generated test
   credentials and loopback endpoints. Do not include real addresses, tokens,
   mailboxes, or host paths. Schema changes must describe compatibility; do not
   silently change the meaning of an existing protocol version.

For a vulnerability, follow [SECURITY.md](SECURITY.md) instead of filing a public
issue with incident details.
