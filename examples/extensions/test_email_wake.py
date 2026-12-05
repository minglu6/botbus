"""Tests for the optional email doorbell. No external SMTP or BotBus service."""
from contextlib import redirect_stdout
import importlib.util
import io
import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import smtplib
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

path = Path(__file__).parent / "email-wake.py"
spec = importlib.util.spec_from_file_location("email_wake_extension", path)
wake = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = wake
spec.loader.exec_module(wake)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.requests.append((self.path, self.headers.get("Authorization")))
        if self.server.redirect:
            self.send_response(302)
            self.send_header("Location", "/unexpected")
            self.end_headers()
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(self.server.response).encode())

    def log_message(self, *args):
        pass


class EmailWakeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.cfg = {"stateFile": str(self.dir / "state.json"), "cooldownSeconds": 10,
                    "reminderSeconds": 30, "maxReminders": 1}
        self.sent = []

    def tick(self, now, top, send=None):
        return wake.tick(self.cfg, now, lambda: top, send or self.sent.append)

    def test_empty_never_sends(self):
        self.assertEqual(self.tick(100, 0), "empty")
        self.assertEqual(self.sent, [])

    def test_coalesces_and_persists_without_waking_on_ack_only(self):
        self.assertEqual(self.tick(100, 12), "sent")
        self.assertEqual(self.tick(106, 15), "coalesced")
        self.assertEqual(self.tick(108, 16), "coalesced")
        self.assertEqual(self.tick(110, 16), "sent")
        self.assertEqual(self.tick(120, 16), "unchanged")
        self.assertEqual(self.tick(120, 0), "empty")
        self.assertEqual(len(self.sent), 2)
        self.assertEqual(wake.read_state(Path(self.cfg["stateFile"])).through, 16)

    def test_reminder_is_bounded(self):
        self.assertEqual(self.tick(100, 12), "sent")
        self.assertEqual(self.tick(129, 12), "unchanged")
        self.assertEqual(self.tick(130, 12), "sent")
        self.assertEqual(self.tick(900, 12), "unchanged")
        self.assertEqual(self.tick(901, 13), "sent")
        self.assertEqual(self.tick(931, 13), "sent")
        self.assertEqual(len(self.sent), 4)

    def test_retry_backoff_reuses_id_even_when_later_letter_arrives(self):
        def fail(mid):
            self.sent.append(mid)
            raise smtplib.SMTPServerDisconnected("private response")
        with self.assertRaises(smtplib.SMTPServerDisconnected):
            self.tick(100, 12, fail)
        self.assertEqual(self.tick(129, 13), "backoff")
        with self.assertRaises(smtplib.SMTPServerDisconnected):
            self.tick(130, 13, fail)
        self.assertEqual(self.tick(189, 14), "backoff")
        self.assertEqual(self.tick(190, 14), "sent")
        self.assertEqual(len(self.sent), 3)
        self.assertEqual(len(set(self.sent)), 1)
        self.assertEqual(wake.read_state(Path(self.cfg["stateFile"])).through, 14)

    def test_concurrent_invocation_and_bad_state_fail_closed(self):
        state = Path(self.cfg["stateFile"])
        with wake.locked(state):
            self.assertEqual(self.tick(100, 12), "busy")
        state.touch(mode=0o600)
        state.write_text("bad state")
        with self.assertRaises(ValueError):
            self.tick(110, 13)
        self.assertFalse(self.sent)

    def http(self):
        server = HTTPServer(("127.0.0.1", 0), Handler)
        server.requests = []
        server.redirect = False
        server.response = {"letters": [{"seq": 3, "body": "private", "receipt": "opaque"}],
                           "hasMore": True}
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server, f"http://127.0.0.1:{server.server_port}"

    def test_real_http_probe_no_redirects(self):
        server, base = self.http()
        self.assertEqual(wake.inbox_snapshot(base, "test-key", 2), 3)
        self.assertEqual(server.requests, [("/v1/inbox", "Bearer test-key")])
        server.redirect = True
        with self.assertRaises(OSError):
            wake.inbox_snapshot(base, "test-key", 2)
        self.assertEqual(len(server.requests), 2)
        self.assertEqual(server.requests[-1][0], "/v1/inbox")
        for url in ("http://example.com", "https://a:b@example.com", base + "/path"):
            with self.assertRaises(ValueError):
                wake.origin(url)

    def test_inbox_supports_pages_larger_than_http_send_limit(self):
        server, base = self.http()
        server.response["letters"] = [
            {"seq": n, "body": "x" * (900 * 1024)} for n in range(1, 4)
        ]
        self.assertEqual(wake.inbox_snapshot(base, "test-key", 2), 3)

    def test_invalid_inbox_fails_closed(self):
        server, base = self.http()
        for seq in ([3, 2], [4, 4], [False], ["2"]):
            server.response["letters"] = [{"seq": n} for n in seq]
            with self.assertRaises(ValueError):
                wake.inbox_snapshot(base, "test-key", 2)

    def test_cli_dry_run_no_state_or_smtp_credentials(self):
        server, base = self.http()
        secret = self.dir / "token"
        secret.touch(mode=0o600)
        secret.write_text("test-key")
        cfg = self.dir / "cfg.json"
        cfg.write_text(json.dumps(dict(self.cfg, gateway=base, tokenFile=str(secret))))
        out = io.StringIO()
        with redirect_stdout(out), patch.object(sys, "argv", ["email-wake", str(cfg), "--dry-run"]):
            self.assertEqual(wake.main(), 0)
        self.assertEqual(out.getvalue(), "pending\n")
        self.assertFalse(Path(self.cfg["stateFile"]).exists())
        self.assertFalse((self.dir / "state.json.lock").exists())

    def test_full_single_run_uses_only_inbox_and_deduplicates(self):
        server, base = self.http()
        server.response["letters"] = [
            {"seq": 4, "body": "do not transmit this payload", "receipt": "private-receipt"}
        ]
        token, password, config = (self.dir / name for name in ("token", "password", "config"))
        for p, value in ((token, "gateway-test-secret"), (password, "mail-test-secret")):
            p.touch(mode=0o600)
            p.write_text(value)
        config.write_text(json.dumps(dict(
            self.cfg, gateway=base, tokenFile=str(token), maxReminders=0,
            smtp={"host": "relay.example.test", "from": "wake@example.test",
                  "to": "owner@example.test", "secretFile": str(password)},
        )))
        out = io.StringIO()
        with redirect_stdout(out), patch.object(sys, "argv", ["email-wake", str(config)]), \
                patch.object(wake.smtplib, "SMTP_SSL") as cls:
            relay = cls.return_value
            relay.send_message.return_value = {}
            self.assertEqual(wake.main(), 0)
            self.assertEqual(wake.main(), 0)
            self.assertEqual(relay.send_message.call_count, 1)
            wire = relay.send_message.call_args.args[0].as_string()
        self.assertEqual(server.requests, [("/v1/inbox", "Bearer gateway-test-secret")] * 2)
        self.assertNotIn("do not transmit", wire)
        self.assertNotIn("private-receipt", wire)
        self.assertNotIn("test-secret", wire)
        self.assertEqual(out.getvalue(), "sent\ncoalesced\n")

    def test_smtp_envelope_and_fixed_content(self):
        secret = self.dir / "secret"
        secret.touch(mode=0o600)
        secret.write_text("test-only")
        base = {"smtp": {"host": "relay.example.test", "from": "notifier@example.test",
                         "to": "owner@example.test", "secretFile": str(secret)}}
        with patch.object(wake.smtplib, "SMTP_SSL") as cls:
            smtp = cls.return_value
            smtp.send_message.return_value = {}
            wake.send_wake(base, "<one@email-wake.invalid>")
            smtp.login.assert_called_once_with("notifier@example.test", "test-only")
            args, kw = smtp.send_message.call_args
            self.assertEqual(kw, {"from_addr": "notifier@example.test",
                                  "to_addrs": ["owner@example.test"]})
            self.assertEqual(args[0].get_content().strip(), wake.BODY)
            self.assertEqual(args[0]["Subject"], "BOTBUS_WAKE")
            self.assertEqual(args[0]["Message-ID"], "<one@email-wake.invalid>")
            self.assertNotIn("test-only", args[0].as_string())
            self.assertTrue(cls.call_args.kwargs["context"].check_hostname)
            smtp.close.assert_called_once()
        with patch.object(wake.smtplib, "SMTP") as cls:
            smtp = cls.return_value
            smtp.send_message.return_value = {}
            base["smtp"]["tls"] = "starttls"
            wake.send_wake(base, "<two@email-wake.invalid>")
            self.assertEqual([c[0] for c in smtp.method_calls],
                             ["starttls", "login", "send_message", "close"])
        secret.chmod(0o644)
        with self.assertRaises(ValueError):
            wake.send_wake(base, "<three@email-wake.invalid>")


if __name__ == "__main__":
    unittest.main()
