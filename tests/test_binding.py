import base64
from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cloudcli_autoresume.providers.base import Session
from cloudcli_autoresume.providers.binding import (
    CodexBinding,
    _argv_matches,
    _file_version,
    _identity_ref,
    _rollout_bucket,
    _Unverified,
)


class CodexBindingTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.home = self.directory / ".codex"
        self.home.mkdir()
        self.project = self.directory / "workspace"
        self.project.mkdir()
        self.auth = self.home / "auth.json"
        self.write_auth("workspace-a", "user-a")
        self.attestation = self.directory / "binding.json"
        self.binary = self.directory / "codex"
        self.binary.touch()
        self.generation = ["boot", 3, 1, [1, 2, 3, 4]]
        self.binding = CodexBinding(self.attestation, self.auth, str(self.binary))
        self.metadata = {
            "version": 1, "origin": self.binding.cloudcli_url,
            "project": str(self.project), "model": "gpt-model", "bucket": "codex",
            "codex_home": str(self.home), "service": self.generation, "binary": str(self.binary),
            "binary_version": _file_version(self.binary),
            "identity_ref": _identity_ref(("workspace-a", "user-a", "plus")),
            "account_ref": "local-" + "b" * 24,
            "captured_at": 1000,
            "config_version": None,
        }
        self.attestation.write_text(json.dumps(self.metadata))
        self.attestation.chmod(0o600)
        self.start_patch("binding._service", return_value=({"HOME": str(self.directory)}, self.generation))
        self.start_patch("codex._probe_binary", return_value=self.binary)
        self.response = {
            "accountId": "workspace-a", "rateLimits": {"limitId": "codex", "planType": "plus"},
            "rateLimitsByLimitId": {"codex": {}},
        }

    def start_patch(self, name, **kwargs):
        patcher = patch("cloudcli_autoresume.providers." + name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def write_auth(self, workspace, user):
        claims = {"iss": "https://auth.openai.com", "https://api.openai.com/auth": {
            "chatgpt_account_id": workspace, "chatgpt_user_id": user, "chatgpt_plan_type": "plus",
        }}
        payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
        token = f"synthetic.{payload}.signature"
        self.auth.write_text(json.dumps({
            "auth_mode": "chatgpt", "tokens": {
                "account_id": workspace, "id_token": token, "access_token": token,
            },
        }))
        self.auth.chmod(0o600)

    def check(self):
        return self.binding.check("gpt-model", project_path=str(self.project))

    def test_exact_project_model_and_server_meter(self):
        scope = self.check()
        self.assertIsNotNone(scope)
        self.assertEqual(scope, self.binding.check_quota(self.response))
        self.assertNotIn("workspace-a", repr(scope))
        self.assertIsNone(self.binding.check("different-model", project_path=str(self.project)))
        self.assertIsNone(self.binding.check("gpt-model", project_path=str(self.directory)))
        self.assertIsNone(self.binding.check_quota({**self.response, "accountId": "different"}))
        self.assertIsNone(self.binding.check_quota({"rateLimits": self.response["rateLimits"]}))
        self.assertIsNone(self.binding.check_quota({**self.response, "rateLimitsByLimitId": {"other": {}}}))

    def test_auth_user_change_inside_same_workspace_invalidates(self):
        self.write_auth("workspace-a", "user-b")
        self.assertIsNone(self.check())
        self.assertIsNone(self.binding.check_quota(self.response))

    def test_historical_turn_and_different_creator_are_unbound(self):
        self.assertIsNone(self.binding.check("gpt-model", project_path=str(self.project), turn_started_at=999))
        self.assertIsNone(self.binding.check(
            "gpt-model", project_path=str(self.project), creator_matches=lambda *_: False,
        ))
        self.assertEqual(self.check(), self.binding.check(
            "gpt-model", project_path=str(self.project), turn_started_at=1001,
            creator_matches=lambda account, user: (account, user) == ("workspace-a", "user-a"),
        ))

    def test_missing_host_evidence_and_project_override_leave_unbound(self):
        config = self.project / ".codex" / "config.toml"
        config.parent.mkdir()
        config.write_text('model_provider = "other"\n')
        self.assertIsNone(self.check())
        config.unlink()
        self.start_patch("binding._service", side_effect=PermissionError)
        self.assertIsNone(self.check())

    def test_changed_generation_and_public_attestation_leave_unbound(self):
        self.start_patch("binding._service", return_value=({"HOME": str(self.directory)}, ["boot", 3, 2]))
        self.assertIsNone(self.check())
        self.attestation.chmod(0o644)
        self.assertIsNone(self.check())

    def test_sdk_argv_rejects_provider_override_and_wrong_resume(self):
        argv = [str(self.binary), "exec", "--experimental-json", "--model", "gpt-model",
                "--cd", str(self.project), "--config", 'model_reasoning_effort="high"', "resume", "thread-a"]
        self.assertTrue(_argv_matches(argv, "gpt-model", self.project, "thread-a"))
        self.assertFalse(_argv_matches(argv, "gpt-model", self.project, "thread-b"))
        self.assertFalse(_argv_matches(argv + ["--config", 'model_provider="other"'],
                                       "gpt-model", self.project, "thread-a"))

    def test_rollout_requires_current_model_meter_and_creator(self):
        stamp = "2026-12-01T00:00:00.000+00:00"
        unix_ms = int(datetime.fromisoformat(stamp).timestamp() * 1000)
        prefix = f"{unix_ms:012x}"
        thread = f"{prefix[:8]}-{prefix[8:]}-7000-8000-000000000000"
        session = Session("app", "codex", "project", "Project", str(self.project),
                          "Session", thread, model="gpt-model", archived=False)
        path = self.home / "sessions" / "2026" / "12" / "01" / f"rollout-fixture-{thread}.jsonl"
        path.parent.mkdir(parents=True)

        def frame(frame_type, **payload):
            return {"timestamp": stamp, "type": frame_type, "payload": payload}

        frames = [
            frame("session_meta", id=thread, cwd=str(self.project), originator="codex_sdk_ts",
                  model_provider="openai", creator_account_id="workspace-a", creator_user_id="user-a"),
            frame("event_msg", type="task_started", turn_id="turn-a"),
            frame("turn_context", turn_id="turn-a", model="gpt-model"),
            frame("event_msg", type="token_count", rate_limits={"limit_id": "codex", "plan_type": "plus"}),
        ]
        path.write_text("".join(json.dumps(item) + "\n" for item in frames))
        args = (self.home, session)
        self.assertEqual(_rollout_bucket(*args, 0, ("workspace-a", "user-a", "plus")), "codex")
        with self.assertRaisesRegex(_Unverified, "runtime_rollout_identity_unverified"):
            _rollout_bucket(*args, 0, ("workspace-a", "other-user", "plus"))
        with self.assertRaisesRegex(_Unverified, "runtime_model_bucket_unverified"):
            _rollout_bucket(*args, 1800000000000, ("workspace-a", "user-a", "plus"))
