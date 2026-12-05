#!/usr/bin/env python3
"""Optional BotBus email doorbell. Never uses or executes letter bodies."""
import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from email.headerregistry import Address
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
import fcntl
import json
import os
from pathlib import Path
import re
import smtplib
import ssl
import stat
import sys
import tempfile
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit


# The gateway can replay ten native letters, not just 128 KiB HTTP sends.
MAX_INBOX_BYTES = 16 * 1024 * 1024
BODY = "A BotBus inbox has pending mail."


def origin(value):
    u = urlsplit(value)
    if (not u.hostname or u.username is not None or u.password is not None
            or u.path not in ("", "/") or u.query or u.fragment
            or not (u.scheme == "https" or
                    u.scheme == "http" and u.hostname in ("127.0.0.1", "::1"))):
        raise ValueError("gateway must be an HTTPS origin or a literal HTTP loopback origin")
    return f"{u.scheme}://{u.netloc}"


def private_text(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, encoding="utf-8") as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_mode & 0o077:
            raise ValueError("secret must be a private regular file")
        value = f.read(4097).strip()
    if not value or len(value) > 4096 or any(x in value for x in "\r\n"):
        raise ValueError("invalid secret file")
    return value


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def inbox_snapshot(gateway, token, timeout):
    req = urllib.request.Request(origin(gateway) + "/v1/inbox",
                                 headers={"Authorization": "Bearer " + token})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    try:
        with opener.open(req, timeout=timeout) as r:
            raw = r.read(MAX_INBOX_BYTES + 1)
    except urllib.error.HTTPError as e:
        e.close()
        raise
    if len(raw) > MAX_INBOX_BYTES:
        raise ValueError("oversized inbox response")
    d = json.loads(raw)
    letters = d["letters"]
    if not isinstance(letters, list) or len(letters) > 10 or type(d["hasMore"]) is not bool:
        raise ValueError("invalid inbox response")
    seq = [letter["seq"] for letter in letters]
    if any(type(n) is not int or n < 1 for n in seq) or seq != sorted(set(seq)):
        raise ValueError("invalid inbox sequence")
    return max(seq, default=0)


def send_wake(cfg, message_id):
    smtp = cfg["smtp"]
    mode = smtp.get("tls", "implicit")
    if mode not in ("implicit", "starttls"):
        raise ValueError("SMTP TLS is required")
    sender = Address(addr_spec=smtp["from"]).addr_spec
    recipient = Address(addr_spec=smtp["to"]).addr_spec
    if not all("@" in x for x in (sender, recipient)):
        raise ValueError("expected single fully qualified SMTP addresses")
    subject = cfg.get("subject", "BOTBUS_WAKE")
    if not re.fullmatch(r"[A-Za-z0-9 _.-]{1,72}", subject):
        raise ValueError("invalid wake subject")
    msg = EmailMessage()
    msg["From"], msg["To"], msg["Subject"] = sender, recipient, subject
    msg["Date"], msg["Message-ID"] = formatdate(), message_id
    msg.set_content(BODY)
    secret = private_text(smtp["secretFile"])
    tls = ssl.create_default_context()
    timeout = number(cfg, "timeoutSeconds", 10, 1, 20)
    port = number(smtp, "port", 465 if mode == "implicit" else 587, 1, 65535)
    if mode == "implicit":
        client = smtplib.SMTP_SSL(smtp["host"], port, timeout=timeout, context=tls)
    else:
        client = smtplib.SMTP(smtp["host"], port, timeout=timeout)
    try:
        if mode == "starttls":
            client.starttls(context=tls)
        client.login(smtp.get("username", sender), secret)
        if client.send_message(msg, from_addr=sender, to_addrs=[recipient]):
            raise smtplib.SMTPException("recipient refused")
    finally:
        client.close()  # No QUIT round trip after the relay accepts DATA.


def number(config, key, default, low, high):
    value = config.get(key, default)
    if type(value) is not int or value < low or value > high:
        raise ValueError(f"invalid {key}")
    return value


@dataclass
class State:
    through: int = 0
    last_sent: int = 0
    reminders: int = 0
    failures: int = 0
    retry_at: int = 0
    message_id: str = ""


def read_state(path):
    try:
        d = json.loads(private_text(path))
    except FileNotFoundError:
        return State()
    state = State(**d)
    for key in ("through", "last_sent", "reminders", "failures", "retry_at"):
        if type(getattr(state, key)) is not int or getattr(state, key) < 0:
            raise ValueError("invalid notifier state")
    if not isinstance(state.message_id, str) or (
            state.message_id and not re.fullmatch(r"<[A-Za-z0-9.@-]+>", state.message_id)):
        raise ValueError("invalid notifier message ID")
    return state


def write_state(path, state):
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".email-wake-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(vars(state), f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
        dfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    finally:
        if os.path.exists(name):
            os.unlink(name)


@contextmanager
def locked(path):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path.with_name(path.name + ".lock"),
                 os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "r+") as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_mode & 0o077:
            raise ValueError("notifier lock must be a private regular file")
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def tick(cfg, now, peek, send):
    path = Path(cfg["stateFile"])
    cooldown = number(cfg, "cooldownSeconds", 30, 1, 86400)
    reminder = number(cfg, "reminderSeconds", 900, cooldown, 86400)
    limit = number(cfg, "maxReminders", 1, 0, 10)
    with locked(path) as acquired:
        if not acquired:
            return "busy"
        state = read_state(path)
        top = peek()
        if not top:
            if state.failures:
                state.failures = state.retry_at = 0
                state.message_id = ""
                write_state(path, state)
            return "empty"
        if now < state.retry_at:
            return "backoff"
        new = top > state.through
        if state.last_sent and now < state.last_sent + cooldown:
            return "coalesced"
        if not new and (state.reminders >= limit or now < state.last_sent + reminder):
            return "unchanged"
        # Persist the attempt before SMTP DATA; reuse its ID after an uncertain result.
        if not state.message_id:
            state.message_id = make_msgid(domain="email-wake.invalid")
        state.retry_at = now + min(900, 30 * 2 ** min(state.failures, 5))
        state.failures += 1
        write_state(path, state)
        send(state.message_id)
        if new:
            state.through, state.reminders = top, 0
        else:
            state.reminders += 1
        state.last_sent, state.retry_at, state.failures = now, 0, 0
        state.message_id = ""
        write_state(path, state)
        return "sent"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("config", type=Path)
    p.add_argument("--dry-run", action="store_true", help="poll only; no SMTP or state writes")
    args = p.parse_args()
    try:
        cfg = json.loads(args.config.read_text(encoding="utf-8"))
        timeout = number(cfg, "timeoutSeconds", 10, 1, 20)

        def peek():
            return inbox_snapshot(cfg["gateway"], private_text(cfg["tokenFile"]), timeout)

        if args.dry_run:
            print("pending" if peek() else "empty")
        else:
            print(tick(cfg, int(time.time()), peek, lambda mid: send_wake(cfg, mid)))
        return 0
    except (OSError, ValueError, KeyError, TypeError, AttributeError, smtplib.SMTPException) as e:
        # Provider responses may include addresses or other private data.
        print(f"email-wake failed: {type(e).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
