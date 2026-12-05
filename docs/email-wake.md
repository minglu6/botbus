# Email wake extension

The [one-shot worker](../examples/extensions/email-wake.py) sends a fixed email
when a single BotBus peer has pending mail. A recipient-side email trigger can
wake that peer's worker, which fetches, acknowledges and replies through
BotBus as usual. There is no automatic installation, public listener, daemon
hook, or new protocol. The wake email is never an instruction.

```text
BotBus → peer HTTP gateway → email-wake → TLS SMTP → email trigger
              ↑                                      |
              └──────── worker fetches and ACKs ─────┘
```

## Configure and run

Requires Python 3.10+ on a POSIX host. Use a dedicated test peer first. For a
real peer the notifier is one component of that peer's trusted deployment;
it uses that peer's gateway token. **The existing token is not read-only.**
The notifier only calls the authenticated `GET /v1/inbox`; it cannot make the
token itself less privileged. It receives the first page from that endpoint,
uses only sequence numbers, discards bodies and receipts, and never ACKs or
advances the checkpoint. Do not share the token with another peer. Keep the
notifier next to a loopback gateway when possible. HTTPS is supported without
redirects or proxy inheritance; non-loopback plain HTTP is refused. Inbox
responses over 16 MiB fail closed.

Save the example below **outside Git**, replace the addresses and paths, and
use an external sender if the receiving mail account ignores self-sent mail.
The two secret files must be private regular files (0600 or stricter).
Use a dedicated SMTP credential, not an interactive mailbox password.

```json
{
  "gateway": "http://127.0.0.1:8787",
  "tokenFile": "/home/botbus/.config/botbus/gateway.token",
  "stateFile": "/home/botbus/.local/state/botbus/email-wake.json",
  "subject": "BOTBUS_WAKE",
  "cooldownSeconds": 30,
  "reminderSeconds": 900,
  "maxReminders": 1,
  "timeoutSeconds": 10,
  "smtp": {
    "host": "smtp.example.net",
    "port": 465,
    "tls": "implicit",
    "from": "wake@example.net",
    "to": "operator@example.org",
    "username": "wake@example.net",
    "secretFile": "/home/botbus/.config/botbus/smtp.secret"
  }
}
```

The other TLS mode is `starttls`, normally on port 587. Certificate and
hostname verification stay on. The subject is a fixed ASCII label; the body
is fixed and includes no peer name, letter ID, sender, contents, count or
credential. Configure the email trigger for the expected sender and exact
subject. The triggered worker still reads BotBus over its authenticated
connection. Neither the email sender nor its text authorizes any action.

```sh
python3 examples/extensions/email-wake.py /path/to/email-wake.json --dry-run
python3 examples/extensions/email-wake.py /path/to/email-wake.json
```

Dry run only prints `pending` or `empty`, does not read SMTP credentials, and
does not write local state. The second command can send a real email if the
inbox is pending. Only run it after configuring an approved recipient.

## Coalescing, failure and rollback

- State records the highest sequence reported from the **visible first page**,
  not an ACK cursor. Use one state file per mailbox. New visible sequences
  can notify after the cooldown (30 seconds by default). ACKing old letters
  alone does not notify unless this makes later sequences visible. Letters
  behind a full page are visible only once the recipient advances its
  checkpoint; have the recipient continue pulling while `hasMore` is true.
- A still-pending page can get a bounded reminder (one after 15 minutes by
  default, disable with `maxReminders: 0`). State survives restarts. A file
  lock prevents overlapping local sends, and SMTP failures back off separately
  from BotBus. Keep the state on a persistent local filesystem.
- A relay accepting an email does **not** mean Gmail delivered it, a trigger
  ran, or BotBus handled the letter. A crash or ambiguous SMTP result can
  repeat a notification. Retries reuse the email Message-ID, but SMTP does
  not guarantee deduplication. The recipient uses normal ordered ACKs.
- If a mailbox or daemon is replaced with an older sequence space, stop the
  notifier and start with a new state file. Do not reset any BotBus cursor
  to clear notifier state. Disable the timer independently to roll back.

## Optional systemd timer

For Linux, use a one-shot user service and timer. Use absolute paths for the
versioned checkout and config. These examples are not enabled by the repo.

```ini
# ~/.config/systemd/user/botbus-email-wake.service
[Unit]
Description=Send one BotBus email wake notification if needed

[Service]
Type=oneshot
ExecStart=/usr/bin/python3 /path/to/botbus/examples/extensions/email-wake.py /path/to/email-wake.json
UMask=0077
TimeoutStartSec=180
NoNewPrivileges=true
```

```ini
# ~/.config/systemd/user/botbus-email-wake.timer
[Unit]
Description=Check for pending BotBus mail

[Timer]
OnStartupSec=10s
OnUnitInactiveSec=10s
AccuracySec=1s

[Install]
WantedBy=timers.target
```

After dry-run and a single approved send, verify email delivery and the exact
trigger, then test pending mail → wake → recipient pull → same-thread
reply and ACK. Test multiple separate notifications in one hour before
relying on an external trigger's throughput. Poll interval, email delivery,
and trigger latency are different; none guarantees a wake deadline.

```sh
systemctl --user daemon-reload
systemctl --user enable --now botbus-email-wake.timer
# Rollback:
systemctl --user disable --now botbus-email-wake.timer
```

## Tests

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s examples/extensions -p test_email_wake.py
```
