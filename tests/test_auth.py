from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import json
import os
import stat
import unittest
from unittest.mock import patch

from cloudcli_autoresume import auth
from cloudcli_autoresume.__main__ import _client, main
from cloudcli_autoresume.cloudcli import CloudCLIClient, CloudCLIError
from cloudcli_autoresume.config import Config, ConfigError
from cloudcli_autoresume.notify import NoticeDeliveryUnknown, send_wechat

_INITIAL = "fixture.header.signature"
_RENEWED = "refreshed.fixture.signature"


class AuthTest(unittest.TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.directory / "private" / "cloudcli.jwt"
        self.enterContext(patch.object(auth, "DEFAULT_TOKEN_FILE", self.path))
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.requests = []
        self.login_success = True
        self.expired = False
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def reply(self, code, payload, **headers):
                body = json.dumps(payload).encode()
                self.send_response(code)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                received = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.requests.append((self.path, received))
                if owner.login_success:
                    self.reply(200, {"success": True, "token": _INITIAL})
                else:
                    self.reply(401, {"message": "should-not-be-shown"})

            def do_GET(self):
                token = self.headers.get("Authorization")
                owner.requests.append((self.path, token))
                if owner.expired:
                    self.reply(401, {"message": "should-not-be-shown"}, **{"X-Auth-Error": "session-expired"})
                elif self.path == "/api/auth/user":
                    self.reply(200, {"user": {"id": 7}}, **{"X-Refreshed-Token": _RENEWED})
                else:
                    self.reply(200, {"success": True, "data": {"sessions": []}})

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.base = f"http://127.0.0.1:{server.server_port}"

    def test_interactive_login_and_failure_leave_credentials_private(self):
        config = self.directory / "config.json"
        config.write_text(json.dumps({"cloudcli_url": self.base}))
        output = StringIO()
        with patch("builtins.input", return_value="fixture-user"), patch.object(
                auth, "getpass", return_value="fixture-password"), redirect_stdout(output):
            self.assertEqual(main(["--config", str(config), "login"]), 0)
        self.assertEqual(self.requests, [
            ("/api/auth/login", {"username": "fixture-user", "password": "fixture-password"}),
        ])
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(self.path.parent.stat().st_mode), 0o700)
        self.assertEqual(self.path.read_text().strip(), _INITIAL)
        self.assertNotIn(_INITIAL, output.getvalue())
        self.assertNotIn("fixture-password", output.getvalue())

        self.login_success = False
        client = CloudCLIClient(self.base)
        with patch("builtins.input", return_value="fixture-user"), patch.object(
                auth, "getpass", return_value="bad-password"):
            with self.assertRaisesRegex(CloudCLIError, "HTTP 401") as failure:
                auth.interactive_login(client, self.base)
        self.assertNotIn("should-not-be-shown", str(failure.exception))
        self.assertEqual(self.path.read_text().strip(), _INITIAL)

    def test_official_renewal_header_updates_next_request_and_private_file(self):
        auth.save_token(self.path, _INITIAL)
        client = _client(Config(cloudcli_url=self.base))
        self.assertTrue(client.check()["authenticated"])
        self.assertEqual(self.requests, [
            ("/api/auth/user", f"Bearer {_INITIAL}"),
            ("/api/providers/sessions/running", f"Bearer {_RENEWED}"),
        ])
        self.assertEqual(self.path.read_text().strip(), _RENEWED)
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)
        self.assertEqual(auth.user_credential(), (_RENEWED, self.path))

    def test_expired_auth_has_relogin_signal_and_does_not_replace_file(self):
        auth.save_token(self.path, _INITIAL)
        self.expired = True
        with self.assertRaisesRegex(CloudCLIError, "expired; run login") as failure:
            _client(Config(cloudcli_url=self.base)).check()
        self.assertEqual(failure.exception.status, 401)
        self.assertEqual(self.path.read_text().strip(), _INITIAL)

    def test_previous_login_is_not_overwritten_and_symlinks_are_rejected(self):
        auth.save_token(self.path, _INITIAL)
        auth.save_token(self.path, _RENEWED, previous="some.other.value")
        self.assertEqual(self.path.read_text().strip(), _INITIAL)
        linked = self.path.with_name("linked")
        linked.symlink_to(self.path)
        with self.assertRaises(ConfigError):
            auth.save_token(linked, _RENEWED)
        self.assertEqual(self.path.read_text().strip(), _INITIAL)

    def test_remote_login_is_rejected_before_interactive_prompt(self):
        client = CloudCLIClient("https://example.test")
        with patch("builtins.input") as prompt, self.assertRaises(ConfigError):
            auth.interactive_login(client, "https://example.test")
        prompt.assert_not_called()
        with self.assertRaises(CloudCLIError):
            client.login("fixture-user", "fixture-password")

    def test_webhook_reuses_existing_switch_and_masks_delivery_error(self):
        config = self.directory / "wxpush.json"
        marker = self.directory / "sent"
        hook = self.directory / "hook.py"
        hook.write_text(
            "from pathlib import Path\n"
            f"CONFIG = Path({str(config)!r})\n"
            "def send_wxpush(title, content):\n"
            "    if title == 'fail':\n"
            "        raise ValueError('should-not-be-shown')\n"
            f"    Path({str(marker)!r}).write_text(title + '|' + content)\n"
        )
        config.write_text('{"enabled":false}')
        self.assertFalse(send_wechat("test", "message", hook_path=hook))
        self.assertFalse(marker.exists())
        config.write_text('{"enabled":true}')
        self.assertTrue(send_wechat("test", "message", hook_path=hook))
        self.assertEqual(marker.read_text(), "test|message")
        with self.assertRaisesRegex(NoticeDeliveryUnknown, "^wechat_delivery_unconfirmed$"):
            send_wechat("fail", "message", hook_path=hook)
