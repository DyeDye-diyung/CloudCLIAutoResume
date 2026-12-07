from dataclasses import replace
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace

from cloudcli_autoresume import antigravity
from cloudcli_autoresume.cloudcli import CloudCLIError
from cloudcli_autoresume.config import Config, ConfigError
from cloudcli_autoresume.notify import deliver_due
from cloudcli_autoresume.providers.antigravity import (
    AntigravityAdapter, EVIDENCE_GAPS, confirm_resume, inspect_native, inspect_session, send_resume,
)
from cloudcli_autoresume.providers.base import Interruption, MeterScope, RunEvent, Session
from cloudcli_autoresume.scheduler import Scheduler
from cloudcli_autoresume.state import StateStore


def quota_frame(now, *, five_hour=0.0, weekly=0.0):
    def bucket(identifier, window, fraction, reset):
        return {"id": identifier, "window": window, "remainingFraction": fraction,
                "resetTime": datetime.fromtimestamp(now + reset, UTC).isoformat()}

    return {"success": True, "data": {
        "partitioning": "model-family", "updatedAt": datetime.fromtimestamp(now, UTC).isoformat(),
        "groups": [
            {"name": "unused group label", "buckets": [
                bucket("gemini-5h", "5h", five_hour, 18000),
                bucket("gemini-weekly", "weekly", weekly, 604800),
            ]},
            {"name": "other model family", "buckets": [
                bucket("3p-5h", "5h", 1.0, 18000),
                bucket("3p-weekly", "weekly", 0.8, 604800),
            ]},
        ],
    }}


def model_catalog(*, custom=False):
    return {"provider":"antigravity", "models":{"OPTIONS":[
        {"value":"gemini-4-neon", "isCustom":custom, "effort":{"values":[{"value":"high"}]}},
    ]}}


class AntigravityEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.now = 1780000000
        self.client = Mock()
        self.adapter = AntigravityAdapter(self.client, clock=lambda: self.now)
        self.session = Session("app", "antigravity", "project", "project", "/test/project", "app",
                               provider_id="11111111-1111-1111-1111-111111111111")

    def test_refresh_tracks_early_quota_changes_and_requires_both_matching_windows(self):
        self.client._get.return_value = quota_frame(self.now)
        first = self.adapter.read_quota()
        self.assertEqual(first.status, "observed")
        self.assertEqual({window.duration_minutes for window in first.windows}, {300, 10080})
        self.assertEqual(first.windows[0].used_percent, 100)
        self.assertEqual(first.windows[1].used_percent, 100)
        scope = MeterScope("antigravity", "gemini")
        original = replace(self.session, scope=scope)
        limit = Interruption("quota", ("gemini-5h", "gemini-weekly"), source="operator_attested", confirmed=True)
        self.now += 60
        self.client._get.return_value = quota_frame(self.now, five_hour=1.0)
        early = self.adapter.read_quota()
        self.assertLess(early.observed_at, first.windows[0].resets_at)
        self.assertEqual(early.windows[0].used_percent, 0)
        self.assertEqual(early.windows[1].used_percent, 100)
        self.adapter.snapshot = early
        wait = self.adapter.decide_readiness(limit, self.adapter.read_quota(scope), original, self.now)
        self.assertEqual(wait.status, "wait")
        self.assertEqual(wait.next_check_at, early.windows[1].resets_at)
        self.now += 60
        self.client._get.return_value = quota_frame(self.now, five_hour=1.0, weekly=1.0)
        self.adapter.snapshot = self.adapter.read_quota()
        current = self.adapter.read_quota(scope)
        self.assertEqual(current.status, "available")
        self.assertEqual(current.scope, scope)
        self.assertEqual(self.adapter.decide_readiness(limit, current, original, self.now).status, "ready")
        wrong = self.adapter.read_quota(MeterScope("antigravity", "3p"))
        self.assertEqual(self.adapter.decide_readiness(limit, wrong, original, self.now).status, "retry")
        self.assertNotIn("unused group label", repr(current))
        self.client._get.assert_called_with("/api/providers/quota?provider=antigravity&refresh=true", timeout=35)

    def test_rejects_partial_duplicate_stale_or_unauthenticated_quota(self):
        frame = quota_frame(self.now)
        frame["data"]["groups"][0]["buckets"].pop()
        self.client._get.return_value = frame
        self.assertEqual(self.adapter.read_quota().reason, "antigravity_quota_windows_unverified")
        frame = quota_frame(self.now)
        frame["data"]["groups"][0]["buckets"][0]["id"] = "3p-5h"
        self.client._get.return_value = frame
        self.assertEqual(self.adapter.read_quota().status, "unknown")
        self.client._get.return_value = quota_frame(self.now - 999)
        self.assertEqual(self.adapter.read_quota().reason, "antigravity_quota_snapshot_stale")
        self.client._get.side_effect = CloudCLIError("untrusted message", 401)
        snapshot = self.adapter.read_quota()
        self.assertEqual(snapshot.status, "auth_required")
        self.assertNotIn("untrusted message", repr(snapshot))

    def test_zero_epoch_is_missing_reset_time(self):
        frame = quota_frame(self.now)
        frame["data"]["groups"][1]["buckets"][0]["resetTime"] = "1970-01-01T00:00:00Z"
        self.client._get.return_value = frame
        snapshot = self.adapter.read_quota()
        self.assertEqual(snapshot.status, "observed")
        self.assertIsNone(snapshot.windows[2].resets_at)
        self.assertIsNotNone(snapshot.windows[0].resets_at)

    def test_bare_rate_limit_and_successful_quota_do_not_attest_a_turn(self):
        event = RunEvent(self.session, "failed", self.now, coverage_complete=True,
                         run_id="gateway-run", turn_id="unverified-turn", error_code="429")
        self.assertFalse(self.adapter.classify_terminal(event).confirmed)
        self.assertFalse(self.adapter.classify_terminal(replace(event, confirmed=True)).resumable)
        self.assertEqual(self.adapter.validate_resume(self.session).status, "attention")

    def test_exact_native_mapping_does_not_claim_terminal_reason_or_settings(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            with sqlite3.connect(root / "conversation_summaries.db") as connection:
                connection.execute("CREATE TABLE conversation_summaries (conversation_id, workspace_uris, "
                                   "last_user_input_step_index, not_fully_idle, killed, app_data_dir, preview)")
                connection.execute("INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?)",
                                   (self.session.provider_id, json.dumps(["file:///test/project"]),
                                    17, 0, 0, root.name, "non-exported test prompt"))
            evidence = inspect_native(root, self.session)
            self.assertEqual(evidence, {"mapping": "matched", "native_user_step": 17,
                                        "native_active": False, "native_killed": False})
            self.assertEqual(inspect_native(root, replace(self.session, project_path="/elsewhere"))["mapping"],
                             "native_workspace_or_session_unverified")
            self.assertNotEqual(inspect_native(root, replace(self.session, provider_id="../../other"))["mapping"],
                                "matched")

            log = root / "brain" / self.session.provider_id / ".system_generated/logs/transcript.jsonl"
            log.parent.mkdir(parents=True)
            rows = [
                {"type":"USER_INPUT", "step_index":17, "content":"synthetic withheld input"},
                {"type":"PLANNER_RESPONSE", "step_index":18, "model":"gemini-4-neon-high"},
            ]
            log.write_text("".join(json.dumps(row) + "\n" for row in rows))
            self.client.session_state.return_value = self.session
            self.client._data.return_value = {
                "sessionId": self.session.app_id, "provider": "antigravity", "source": "session",
                "model": "gemini-4-neon", "effort": "high", "permissionMode": "acceptEdits",
            }
            result = inspect_session(self.client, SimpleNamespace(native_root=root), self.session.app_id)
            self.assertEqual(result["native_model"], "gemini-4-neon-high")
            self.assertEqual(result["stored_options"]["permissionMode"], "acceptEdits")
            self.assertNotIn("synthetic withheld input", repr(result))
            with log.open("a") as stream:
                stream.write(json.dumps({"type":"USER_INPUT", "step_index":19}) + "\n")
            result = inspect_session(self.client, SimpleNamespace(native_root=root), self.session.app_id)
            self.assertIsNone(result["native_model"])
            self.client._data.return_value["source"] = "default"
            result = inspect_session(self.client, SimpleNamespace(native_root=root), self.session.app_id)
            self.assertNotIn("stored_options", result)

    def test_operator_attestation_queues_exact_turn_and_reconciles_one_ambiguous_send(self):
        with TemporaryDirectory() as directory:
            store = StateStore(Path(directory))
            scope = MeterScope("antigravity", "gemini")
            original = replace(self.session, scope=scope, latest_turn_id="agy:thread:17", latest_status="failed",
                               settings_verified=True, model="gemini-4-neon", effort="high",
                               permission_mode="acceptEdits", running=False, archived=False, background_active=False,
                               effective_options={"native_model":"gemini-4-neon-high", "native_step":17})
            event = RunEvent(original, "failed", self.now, run_id=original.latest_turn_id,
                             turn_id=original.latest_turn_id, coverage_complete=True,
                             error_code="operator_attested_quota", confirmed=True,
                             bucket_ids=("gemini-5h", "gemini-weekly"))
            read_session = Mock(return_value=original)
            scheduler = Scheduler(store, Config(), {"antigravity": self.adapter}, read_session, clock=lambda: self.now)
            with store.edit() as state:
                task = scheduler.record_manual_interruption(state, event)
                task_id = task["task_id"]
                self.assertEqual(task["interruption"]["source"], "operator_attested")
                self.assertIsNone(scheduler.record_manual_interruption(state, event))
            self.client._get.return_value = quota_frame(self.now, five_hour=1.0, weekly=1.0)
            self.adapter.snapshot = self.adapter.read_quota()
            scheduler.tick()
            sender = Mock(side_effect=OSError)
            self.assertIsNotNone(scheduler.dispatch_next(lambda _: True, sender))
            self.assertIsNone(scheduler.dispatch_next(lambda _: True, sender))
            sender.assert_called_once()
            self.assertEqual(store.read()["tasks"][task_id]["status"], "dispatching")
            self.now += 1
            scheduler.confirm_dispatches(lambda *_: self.now)
            self.assertEqual(store.read()["tasks"][task_id]["status"], "resumed")

    def test_sender_uses_one_exact_gateway_receipt_and_never_falls_back(self):
        facts = {"status":"verified", "strict_resume":True}
        runtime = Mock()
        runtime.inspect.return_value = facts
        target = replace(self.session, model="gemini-4-neon", effort="high", permission_mode="acceptEdits",
                         effective_options={"native_model":"gemini-4-neon-high", "native_step":17})
        request = "a" * 32
        message = "synthetic\n\n[CloudCLIAutoResume:" + request + "]"
        self.client._data.return_value = model_catalog()
        socket = self.client._open_socket.return_value
        socket.recv.return_value = json.dumps({"kind":"strict_resume_accepted","sessionId":target.app_id,
                                                "requestId":request,"nativeId":target.provider_id,"runId":"fork-run"})
        with patch("cloudcli_autoresume.providers.antigravity.resume_target", return_value=target):
            self.assertEqual(send_resume(self.client, runtime, None, facts, target, message, 1).status, "accepted")
        socket.send.assert_called_once()
        self.client._data.return_value = model_catalog(custom=True)
        self.assertEqual(send_resume(self.client, runtime, None, facts, target, message, 1).status, "not_sent")
        socket.send.assert_called_once()
        runtime.inspect.return_value = {"status":"verified","strict_resume":False}
        self.assertEqual(send_resume(self.client, runtime, None, facts, target, message, 1).status, "not_sent")
        socket.send.assert_called_once()

    def test_native_confirmation_uses_immediate_successor_and_actual_model(self):
        target = replace(self.session, effective_options={"native_model":"gemini-4-neon-high","native_step":17})
        self.client.session_state.return_value = target
        message = "synthetic\n\n[CloudCLIAutoResume:" + "a"*32 + "]"
        rows = [
            {"type":"USER_INPUT","step_index":17},
            {"type":"USER_INPUT","step_index":20,"content":message,
             "created_at":datetime.fromtimestamp(self.now, UTC).isoformat()},
            {"type":"PLANNER_RESPONSE","step_index":21,"model":"gemini-4-neon-high"},
        ]
        with (patch("cloudcli_autoresume.providers.antigravity.inspect_native", return_value={"mapping":"matched"}),
              patch("cloudcli_autoresume.providers.antigravity._native_entries", return_value=rows)):
            self.assertEqual(confirm_resume(self.client, Mock(), target, self.now, message), self.now)
            rows[2]["model"] = "different-model"
            self.assertEqual(confirm_resume(self.client, Mock(), target, self.now, message),
                             "antigravity_native_model_changed")
            rows.insert(1, {"type":"USER_INPUT","step_index":18,"content":"manual takeover"})
            self.assertIsNone(confirm_resume(self.client, Mock(), target, self.now, message))


class AntigravityInstanceTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.main_store = StateStore(Path(directory.name))
        self.store = antigravity.fork_store(self.main_store)
        self.config = Config()
        self.facts = {
            "status": "verified", "identity": ["known installation"], "process": ["boot", 100, 17],
            "fork_version": "2.29.1", "agy_version": "1.5.25",
            "fork_generation": [1], "agy_generation": [2],
        }

    def record(self, facts):
        with self.store.edit() as state:
            return antigravity.record_runtime(state, facts, 1, live_notice=True)

    def test_isolated_state_and_same_install_process_and_program_changes(self):
        with self.main_store.edit() as state:
            state["auto_since"] = 1
            state["cursors"] = {"origin": "production", "runs": {"shared-app-id": {}}}
            state["tasks"]["production-intent"] = {"status": "dispatching", "dispatch": {"request_id": "once"}}
        before = self.main_store.read()
        self.assertEqual(self.record(self.facts), "initial_discovery")
        restarted = {**self.facts, "process": ["boot", 101, 24]}
        self.assertEqual(self.record(restarted), "fork_restarted")
        self.assertEqual(self.store.read()["notification_outbox"], {})
        agy = {**restarted, "agy_generation": [3], "agy_version": "1.5.26"}
        self.assertEqual(self.record(agy), "agy_changed")
        self.assertEqual(self.record(agy), "verified")
        sink = Mock(return_value=True)
        deliver_due(self.store, sink, 2, 3, 60, "UTC", live=True)
        deliver_due(self.store, sink, 2, 3, 60, "UTC", live=True)
        sink.assert_called_once()
        self.assertIn("agy_changed", sink.call_args.args[0])
        fork = {**agy, "fork_generation": [2]}
        self.assertEqual(self.record(fork), "fork_changed")
        both = {**fork, "fork_generation": [3], "agy_generation": [4], "agy_version": "1.5.27"}
        self.assertEqual(self.record(both), "fork_and_agy_changed")
        state = antigravity.fork_store(self.main_store).read()
        self.assertFalse(antigravity._runtime_diagnostic(state, both)["auto_ready"])
        self.assertEqual(state["fork_runtime"], both)
        self.assertEqual(self.main_store.read(), before)

    def test_new_instance_or_incompatible_contract_never_replaces_observed_identity(self):
        self.record(self.facts)
        with self.store.edit() as state:
            state["tasks"]["unresolved"] = {"status": "accepted", "dispatch": {"request_id": "once"}}
        changed = {**self.facts, "identity": ["new instance, state directory or agy path"]}
        self.assertEqual(self.record(changed), "instance_identity_changed")
        incompatible = {"status": "fork_or_agy_contract_unverified", "fork_version": "3.0.0"}
        self.assertEqual(self.record(incompatible), incompatible["status"])
        state = self.store.read()
        diagnostic = antigravity._runtime_diagnostic(state, incompatible)
        self.assertTrue(diagnostic["instance_quarantined"])
        self.assertEqual(diagnostic["meter_policy"], "model_family")
        self.assertFalse(diagnostic["auto_ready"])
        self.assertEqual(state["fork_runtime"], self.facts)
        self.assertEqual(state["tasks"]["unresolved"]["dispatch"]["request_id"], "once")

    def test_mark_requires_the_current_native_step_and_never_writes_production(self):
        client = Mock()
        client._authenticated_user.return_value = 1
        client._data.return_value = model_catalog()
        client._get.return_value = quota_frame(antigravity.time.time(), five_hour=1.0, weekly=1.0)
        target = Session(
            "app", "antigravity", "project", "project", "/test/project", "app",
            provider_id="11111111-1111-1111-1111-111111111111", model="gemini-4-neon", effort="high",
            permission_mode="acceptEdits", scope=MeterScope("antigravity", "gemini"),
            effective_options={"native_model":"gemini-4-neon-high","native_step":17},
            latest_turn_id="agy:thread:17", latest_status="failed",
            running=False, archived=False, background_active=False, settings_verified=True,
        )
        with (patch.object(antigravity, "fork_client", return_value=client),
              patch.object(antigravity.ForkRuntime, "inspect", return_value=self.facts),
              patch.object(antigravity, "resume_target", return_value=target)):
            with self.assertRaisesRegex(ConfigError, "turn_or_settings_unverified"):
                antigravity.mark_interruption(self.config, self.store, "app", 16)
            task_id = antigravity.mark_interruption(self.config, self.store, "app", 17)
            with self.assertRaisesRegex(ConfigError, "already_marked"):
                antigravity.mark_interruption(self.config, self.store, "app", 17)
        task = self.store.read()["tasks"][task_id]
        self.assertEqual(task["session"]["scope"], {"provider":"antigravity","meter":"gemini"})
        self.assertEqual(task["status"], "waiting_quota")
        self.assertFalse(self.main_store.path.exists())

    def test_fork_credential_never_falls_back_to_production_or_environment(self):
        token_file = self.store.directory.parent / "antigravity.jwt"
        env = {"CLOUDCLI_USER_TOKEN": "prod.fake.jwt", "CLOUDCLI_ANTIGRAVITY_USER_TOKEN_FILE": "/other"}
        with patch.dict("os.environ", env), patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file):
            self.assertIsNone(antigravity.fork_client(self.config, authenticated=True)._user_token)
            token_file.touch(mode=0o600)
            token_file.write_text("fork.fake.jwt\n")
            self.assertEqual(antigravity.fork_client(self.config, authenticated=True)._user_token, "fork.fake.jwt")
            token_file.chmod(0o644)
            with self.assertRaises(ConfigError):
                antigravity.fork_client(self.config, authenticated=True)
