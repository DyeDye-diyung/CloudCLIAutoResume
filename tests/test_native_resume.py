import json
import unittest
from dataclasses import replace
from unittest.mock import Mock

from cloudcli_autoresume.cloudcli import CloudCLIClient
from cloudcli_autoresume.providers.base import Session


class NativeResumeTest(unittest.TestCase):
    def setUp(self):
        self.client = CloudCLIClient("http://127.0.0.1:3001", token="synthetic-jwt")
        self.session = Session(
            app_id="app-id", provider="codex", project_id="project-id",
            project_name="Project", project_path="/synthetic/project", title="Session",
            provider_id="native-id", model="synthetic-model", effort="low",
            permission_mode="default", latest_turn_id="previous-id", settings_verified=True,
            effective_options={
                "approval_policy": "on-request",
                "sandbox_policy": {"type": "workspace-write"},
            },
            running=False, archived=False, background_active=False,
        )
        self.model = {
            "value": self.session.model, "isCustom": False,
            "effort": {"values": [{"value": "low"}]},
        }
        self.socket = Mock()
        self.client._open_socket = Mock(return_value=self.socket)
        self.client._session = Mock(return_value=self.session)
        self.client._running = Mock(return_value={})
        self.client._get = Mock(return_value={"version": "1.37.11"})
        self.client._data = Mock(return_value={
            "provider": "codex", "models": {"OPTIONS": [self.model]},
        })

    def test_single_native_send_with_receipt_and_exact_options(self):
        self.socket.recv.side_effect = [
            json.dumps({"kind": "session_upserted", "sessionId": "app-id", "provider": "codex"}),
            json.dumps({"kind": "text", "sessionId": "other-id", "provider": "codex", "seq": 1}),
            json.dumps({"kind": "text", "sessionId": "app-id", "provider": "codex", "seq": 1}),
        ]
        receipt = self.client.send_resume(self.session, "synthetic-body")
        self.assertEqual(receipt.status, "accepted")
        self.assertNotIn("synthetic-body", repr(receipt))
        self.socket.send.assert_called_once()
        self.socket.close.assert_called_once()
        self.assertEqual(json.loads(self.socket.send.call_args.args[0]), {
            "type": "chat.send", "sessionId": "app-id", "content": "synthetic-body",
            "options": {"model": "synthetic-model", "effort": "low", "permissionMode": "default"},
        })

    def test_changed_exact_mapping_or_settings_blocks_send(self):
        for changed in (
            replace(self.session, provider_id="changed-thread"),
            replace(self.session, project_id="changed-project"),
            replace(self.session, project_path="/changed"),
            replace(self.session, effort="high"),
            replace(self.session, permission_mode="acceptEdits"),
            replace(self.session, archived=True),
        ):
            with self.subTest(changed=changed):
                self.client._session.return_value = changed
                self.assertEqual(self.client.send_resume(self.session, "continue").status, "not_sent")
        self.socket.send.assert_not_called()

    def test_native_options_keep_model_and_each_explicit_effort_without_fallback(self):
        self.socket.recv.return_value = json.dumps({
            "kind": "text", "sessionId": self.session.app_id, "provider": "codex", "seq": 1,
        })
        for effort in ("high", "medium", "low"):
            with self.subTest(effort=effort):
                session = replace(self.session, model=f"model-{effort}", effort=effort)
                self.model.update(value=session.model, effort={"values": [{"value": effort}]})
                self.client._session.return_value = session
                self.assertEqual(self.client.send_resume(session, "continue").status, "accepted")
                options = json.loads(self.socket.send.call_args.args[0])["options"]
                self.assertEqual(options, {"model": session.model, "effort": effort, "permissionMode": "default"})
        self.socket.send.reset_mock()
        for changed in (replace(session, effort=None), replace(session, provider="gemini"),
                        replace(session, model="unknown")):
            self.assertEqual(self.client.send_resume(changed, "continue").status, "not_sent")
        self.socket.send.assert_not_called()

    def test_fresh_preflight_rejects_invalid_permission_effort_and_version(self):
        invalid = replace(self.session, permission_mode="bypassPermissions")
        self.assertEqual(self.client.send_resume(invalid, "continue").status, "not_sent")
        self.model["effort"] = {"values": [{"value": "high"}]}
        self.assertEqual(self.client.send_resume(self.session, "continue").status, "not_sent")
        self.client._get.return_value = {"version": "1.37.12"}
        self.assertEqual(self.client.send_resume(self.session, "continue").status, "not_sent")
        self.client._open_socket.assert_not_called()

    def test_run_arriving_before_send_is_left_untouched(self):
        self.client._running.return_value = {self.session.app_id: object()}
        self.assertEqual(self.client.send_resume(self.session, "continue").status, "conflict")
        self.socket.send.assert_not_called()

    def test_manual_turn_between_preflights_stops_send(self):
        check = Mock(return_value=False)
        receipt = self.client.send_resume(self.session, "continue", verify_turn=check)
        check.assert_called_once_with(self.session)
        self.assertEqual(receipt.reason, "cloudcli_resume_turn_or_scope_changed")
        self.socket.send.assert_not_called()

    def test_native_conflict_and_unknown_delivery_are_distinct(self):
        self.socket.recv.side_effect = [
            json.dumps({
                "kind": "protocol_error", "sessionId": "app-id",
                "code": "RUN_IN_PROGRESS", "error": "do-not-disclose",
            }),
            TimeoutError("do-not-disclose"),
        ]
        first = self.client.send_resume(self.session, "continue")
        second = self.client.send_resume(self.session, "continue")
        self.assertEqual((first.status, second.status), ("conflict", "ambiguous"))
        self.assertEqual(self.socket.send.call_count, 2)
        self.assertNotIn("do-not-disclose", repr((first, second)))

    def test_bypass_permissions_native_send_on_1_37_13_and_profile_mismatch_rejection(self):
        self.client._get.return_value = {"version": "1.37.13"}
        bypass_session = replace(
            self.session,
            effort="xhigh",
            permission_mode="bypassPermissions",
            effective_options={
                "approval_policy": "never",
                "approvals_reviewer": "user",
                "sandbox_policy": {"type": "danger-full-access"},
                "permission_profile": {"type": "disabled"},
                "file_system_sandbox_policy": None,
            },
        )
        self.model["effort"] = {"values": [{"value": "xhigh"}]}
        self.client._session.return_value = bypass_session
        self.socket.recv.return_value = json.dumps({
            "kind": "text", "sessionId": "app-id", "provider": "codex", "seq": 1,
        })
        receipt = self.client.send_resume(bypass_session, "resume-unrestricted")
        self.assertEqual(receipt.status, "accepted")
        sent = json.loads(self.socket.send.call_args.args[0])
        self.assertEqual(sent["options"], {
            "model": "synthetic-model", "effort": "xhigh", "permissionMode": "bypassPermissions",
        })

        # Normal workspace-write session cannot smuggle disabled permission_profile.
        self.socket.send.reset_mock()
        bad_normal = replace(
            self.session,
            effective_options={
                "approval_policy": "on-request",
                "approvals_reviewer": "user",
                "sandbox_policy": {"type": "workspace-write"},
                "permission_profile": {"type": "disabled"},
                "file_system_sandbox_policy": None,
            },
        )
        self.client._session.return_value = bad_normal
        self.assertEqual(self.client.send_resume(bad_normal, "continue").status, "not_sent")
        self.socket.send.assert_not_called()
